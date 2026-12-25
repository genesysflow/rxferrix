<script lang="ts">
  import type { LogEntry, ScheduledJob } from "../lib/api.js";
  import { fetchLogs, fetchTrace } from "../lib/admin.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatDuration, formatTime } from "../lib/format.js";
  import { layoutTrace } from "../lib/trace.js";
  import TraceView from "./TraceView.svelte";

  /**
   * Where a scheduled job came from and how its runs went, from the execution log: the execution that scheduled it
   * (its trace on a click), then one row per attempt with where its time went (its trace on a click). Reloaded when
   * the job's state or attempts change.
   */
  let { job }: { job: ScheduledJob } = $props();
  const ctx = dashboardContext();

  let runs = $state.raw<LogEntry[] | null>(null);
  let scheduler = $state<LogEntry | null | undefined>(undefined);
  let error = $state<string | null>(null);
  let open = $state<number | null>(null);

  /**
   * `load` until `complete` says it got everything, a few times over about 15 s: the job's state is published before
   * the execution log has written the run (or the scheduling call) it reflects.
   */
  function untilComplete<T>(load: () => Promise<T>, complete: (r: T) => boolean, show: (r: T) => void, fail: (e: unknown) => void) {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const attempt = (n: number) => {
      load().then(
        (r) => {
          if (stopped) return;
          if (complete(r) || n >= 5) show(r);
          else timer = setTimeout(() => attempt(n + 1), 500 * 2 ** n);
        },
        (e) => {
          if (!stopped) fail(e);
        },
      );
    };
    attempt(0);
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }

  $effect(() => {
    const [id, attempts, state] = [job._id, job.attempts, job.state];
    // Attempts that have ended (an action's current one is still running): each has its log entry.
    const ended = state === "inProgress" ? attempts - 1 : attempts;
    return untilComplete(
      () => fetchLogs(ctx.auth, { jobId: id, limit: 50 }),
      (entries) => entries.length >= ended,
      (entries) => (runs = [...entries].reverse()),
      (e) => (error = e instanceof Error ? e.message : String(e)),
    );
  });

  $effect(() => {
    const origin = job.originSpan;
    if (!origin) {
      scheduler = null;
      return;
    }
    const find = (entries: LogEntry[]) => entries.find((e) => e.spanId === origin.spanId) ?? null;
    return untilComplete(
      () => fetchTrace(ctx.auth, origin.traceId, origin.spanId),
      (entries) => find(entries) !== null,
      (entries) => (scheduler = find(entries)),
      () => (scheduler = null),
    );
  });

  const longest = $derived(Math.max(1, ...(runs ?? []).map((r) => layoutTrace(r).totalUs)));
  const firstLine = (s: string) => s.split("\n", 1)[0]!;
  /** The phases in one order on every run's bar, so the runs compare. */
  const ORDER = ["self", "db", "call", "step", "commit", "wait"];
  const ordered = (run: LogEntry) => [...layoutTrace(run).breakdown].sort((a, b) => ORDER.indexOf(a.phase) - ORDER.indexOf(b.phase));
  function toggle(id: number) {
    open = open === id ? null : id;
  }
</script>

<div class="lineage" data-testid="job-runs">
  <div class="chain" aria-label="Chain">
    <span class="faint">Scheduled by</span>
    {#if scheduler}
      <button class="chip" aria-expanded={open === scheduler.id} onclick={() => toggle(scheduler!.id)}>
        <span class="badge {scheduler.kind}">{scheduler.kind}</span><span class="mono">{scheduler.path}</span>
        <span class="faint">{formatDuration((scheduler.waitUs ?? 0) + scheduler.durationUs)}</span>
      </button>
    {:else}
      <span class="chip static mono">{job.origin ?? "unknown"}</span>
      {#if job.originSpan && scheduler === null}<span class="faint small">(its log entry is gone)</span>{/if}
    {/if}
    <span class="arrow" aria-hidden="true">→</span>
    <span class="chip static current"><span class="badge">job</span><span class="mono">{job.path}</span></span>
    {#if job.onComplete}
      <span class="arrow" aria-hidden="true">→ on complete →</span>
      <span class="chip static"><span class="badge mutation">mutation</span><span class="mono">{job.onComplete.path}</span></span>
    {/if}
  </div>
  {#if scheduler && open === scheduler.id}
    <div class="trace-box"><TraceView entry={scheduler} /></div>
  {/if}

  <h3>Runs</h3>
  {#if error}
    <p class="error-text">{error}</p>
  {:else if runs === null}
    <p class="faint">Loading…</p>
  {:else if runs.length === 0}
    <p class="faint">{job.attempts ? "Its runs are no longer in the execution log." : "Not run yet."}</p>
  {:else}
    <ul class="runs">
      {#each runs as run, i (run.id)}
        {@const t = layoutTrace(run)}
        {@const shown = t.breakdown.reduce((s, x) => s + x.us, 0)}
        <li>
          <button class="run" aria-expanded={open === run.id} onclick={() => toggle(run.id)}>
            <span class="what">
              <strong>Attempt {i + 1}</strong> <span class="badge {run.outcome}">{run.outcome}</span>
              <span class="mono faint">{formatTime(run.timestamp)}</span>
            </span>
            <span class="bar" style:width="{Math.max(2, (t.totalUs / longest) * 100)}%" title={t.breakdown.map((s) => `${s.label} ${formatDuration(s.us)}`).join(", ")}>
              {#each ordered(run) as s (s.phase)}
                <span class="seg {s.phase}" style:flex-grow={shown ? s.us / shown : 1}></span>
              {/each}
            </span>
            <span class="took">{formatDuration(t.totalUs)}</span>
          </button>
          {#if run.error}<p class="note error-text">{firstLine(run.error)}</p>{/if}
          {#if open === run.id}<div class="trace-box"><TraceView entry={run} /></div>{/if}
        </li>
      {/each}
    </ul>
    <ul class="legend">
      {#each [["self", "In the function"], ["db", "Database"], ["call", "Nested calls"], ["step", "Timed steps"], ["commit", "Commit"], ["wait", "Waiting for the writer"]] as [cls, label] (cls)}
        {#if runs.some((r) => layoutTrace(r).breakdown.some((s) => s.phase === cls))}
          <li><span class="swatch {cls}"></span>{label}</li>
        {/if}
      {/each}
    </ul>
  {/if}
</div>

<style>
  .lineage {
    margin-top: 14px;
  }
  .chain {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    font-size: 13px;
    margin-bottom: 10px;
  }
  .chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 3px 10px;
    border: 1px solid var(--border);
    border-radius: 999px;
    background: var(--panel);
    font-size: 13px;
  }
  button.chip:hover {
    background: var(--panel-2);
  }
  .chip.current {
    border-color: var(--accent);
    background: var(--accent-soft);
  }
  .arrow {
    color: var(--faint);
  }
  .small {
    font-size: 12px;
  }
  .trace-box {
    margin: 6px 0 12px;
  }
  h3 {
    margin: 4px 0 6px;
  }
  .runs {
    list-style: none;
    margin: 0;
    padding: 10px 14px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
  }
  .runs li + li {
    border-top: 1px solid var(--border);
  }
  .run {
    display: grid;
    grid-template-columns: minmax(180px, 260px) minmax(0, 1fr) 70px;
    gap: 12px;
    align-items: center;
    width: 100%;
    padding: 8px 0;
    border: 0;
    background: transparent;
    text-align: left;
  }
  .run:hover {
    background: var(--panel-2);
  }
  .what {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 8px;
    align-items: center;
  }
  .bar {
    display: flex;
    gap: 1px;
    height: 12px;
    border-radius: 3px;
    overflow: hidden;
  }
  .seg {
    flex-basis: 0;
    min-width: 1px;
  }
  .took {
    text-align: right;
    font-size: 12.5px;
    font-variant-numeric: tabular-nums;
  }
  .note {
    margin: 0 0 8px;
    font-size: 12.5px;
  }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 16px;
    list-style: none;
    margin: 8px 0 0;
    padding: 0;
    font-size: 12px;
    color: var(--muted);
  }
  .legend li {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .swatch {
    width: 10px;
    height: 10px;
    border-radius: 2px;
  }
  .self {
    background: var(--border-strong);
  }
  .db {
    background: var(--series-1);
  }
  .call {
    background: var(--trace-calls);
  }
  .step {
    background: var(--trace-step);
  }
  .commit {
    background: var(--series-3);
  }
  .wait {
    background: var(--series-2);
  }
  @media (max-width: 760px) {
    .run {
      grid-template-columns: 1fr 70px;
    }
    .bar {
      grid-column: 1 / -1;
      grid-row: 2;
    }
  }
</style>
