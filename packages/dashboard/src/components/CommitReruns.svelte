<script lang="ts">
  import type { CommitReruns, LogEntry, Rerun } from "../lib/api.js";
  import { fetchReruns } from "../lib/admin.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatDuration, formatSpan } from "../lib/format.js";
  import { niceSpan, summarize, timelineRows, wastedReruns } from "../lib/reruns.js";

  /**
   * The subscription queries a committed mutation made run again: a summary, each rerun on a timeline from the commit,
   * a table, and a query that reruns often for nothing. From the subscription manager's memory of recent reruns.
   */
  let { entry }: { entry: LogEntry } = $props();
  const ctx = dashboardContext();

  let data = $state<CommitReruns | null>(null);
  let error = $state<string | null>(null);
  /** Bumped to fetch again: reruns are recorded as they finish, after the commit. */
  let attempt = $state(0);

  $effect(() => {
    const ts = entry.commitTs;
    void attempt;
    if (ts == null) return;
    let stopped = false;
    fetchReruns(ctx.auth, ts).then(
      (c) => {
        if (stopped) return;
        data = c;
        error = null;
      },
      (e) => {
        if (!stopped) error = e instanceof Error ? e.message : String(e);
      },
    );
    return () => {
      stopped = true;
    };
  });

  const summary = $derived(data ? summarize(data) : null);
  const rows = $derived(data ? timelineRows(data.reruns) : []);
  const span = $derived(niceSpan(Math.max(0, ...rows.map((r) => r.finishedUs))));
  const ticks = $derived([0, 0.25, 0.5, 0.75, 1].map((f) => f * span));
  const wasted = $derived(data ? wastedReruns(data) : null);
  const pct = (us: number) => `${Math.min(100, Math.max(0, (us / span) * 100))}%`;
  const result = (r: Rerun) => (r.failed ? "failed" : r.changed ? "changed" : "unchanged");
  const args = (s: string) => (s === "{}" || s === "[]" ? "" : s);
  function describe(r: Rerun): string {
    return [
      `${r.path} ${args(r.args)}`.trim(),
      `queued ${formatDuration(r.queuedUs)} after the commit`,
      `ran from +${formatDuration(r.startedUs)} to +${formatDuration(r.finishedUs)}`,
      r.runs > 1 ? `${r.runs} runs (invalidated again while it ran)` : "",
      `result ${result(r)}, ${r.subscribers} subscriber${r.subscribers === 1 ? "" : "s"}`,
    ]
      .filter(Boolean)
      .join("\n");
  }
</script>

<div class="reruns" data-testid="reruns">
  {#if error}
    <p class="error-text">{error}</p>
  {:else if !data || !summary}
    <p class="faint">Loading…</p>
  {:else if data.reruns.length === 0}
    <p class="faint">
      {data.partial || data.total
        ? "Its reruns are no longer kept: only the last 5000 are."
        : "No reruns recorded for it: no query that clients watched read what it wrote, its reruns are still running, or it committed before the server last started."}
    </p>
    <button class="small" onclick={() => attempt++}>Refresh</button>
  {:else}
    <ul class="stats" aria-label="Summary">
      <li>committed <strong class="mono">ts {data.ts}</strong></li>
      <li><strong>{summary.queries}</strong> {summary.queries === 1 ? "query" : "queries"} reran</li>
      <li><strong>{summary.updated}</strong> subscription{summary.updated === 1 ? "" : "s"} sent a new result</li>
      <li><strong>{formatDuration(summary.workUs)}</strong> of rerun work</li>
      <li>last done <strong>{formatDuration(summary.lastUs)}</strong> after the commit</li>
    </ul>
    {#if data.partial || data.total > data.reruns.length}
      <p class="faint small">
        Showing {data.reruns.length} of {data.total}{data.partial ? ": older reruns made room for newer ones" : ""}.
      </p>
    {/if}

    <h3>After the commit</h3>
    <div class="timeline" role="img" aria-label="When each query reran after the commit">
      <div class="row axis" aria-hidden="true">
        <span></span>
        <span class="track">
          {#each ticks as t, i (i)}
            <span class="tick" style:left={pct(t)} class:first={i === 0} class:last={i === ticks.length - 1}>{i === 0 ? "commit" : `+${formatDuration(t)}`}</span>
          {/each}
        </span>
        <span></span>
      </div>
      {#each rows as r, i (i)}
        <div class="row" title={describe(r)}>
          <span class="name mono">{r.path}</span>
          <span class="track">
            <span class="commit" aria-hidden="true"></span>
            <span class="queued" style:left={pct(r.queuedUs)} style:width={pct(Math.max(0, r.startedUs - r.queuedUs))}></span>
            <span
              class="bar {result(r)}"
              style:left={pct(r.startedUs)}
              style:width="max(3px, {pct(Math.max(0, r.finishedUs - r.startedUs))})"
            ></span>
          </span>
          <span class="subs faint">{r.subscribers} {r.changed ? "updated" : "skipped"}</span>
        </div>
      {/each}
      {#if data.reruns.length > rows.length}
        <p class="faint small">The {rows.length} slowest of {data.reruns.length} reruns.</p>
      {/if}
    </div>
    <ul class="legend">
      <li><span class="swatch queued-swatch"></span>Queued</li>
      <li><span class="swatch changed"></span>Rerun, result changed</li>
      <li><span class="swatch unchanged"></span>Rerun, result unchanged</li>
      {#if data.reruns.some((r) => r.failed)}<li><span class="swatch failed"></span>Rerun failed</li>{/if}
    </ul>

    <table class="grid compact">
      <thead>
        <tr><th>Query</th><th>Args</th><th class="num">Subscribers</th><th class="num">Rerun</th><th>Result</th><th>Invalidated by a write to</th></tr>
      </thead>
      <tbody>
        {#each data.reruns as r, i (i)}
          <tr>
            <td class="mono">{r.path}</td>
            <td class="mono faint args" title={r.args}>{args(r.args)}</td>
            <td class="num">{r.subscribers}</td>
            <td class="num">
              {formatDuration(r.finishedUs - r.startedUs)}{#if r.runs > 1}<span class="faint"> · {r.runs} runs</span>{/if}
            </td>
            <td><span class="badge {r.failed ? 'serverError' : r.changed ? 'success' : ''}">{result(r)}</span></td>
            <td class="mono">{r.index}</td>
          </tr>
        {/each}
      </tbody>
    </table>

    {#if wasted}
      <div class="insight" data-testid="wasted-reruns">
        <span>
          <strong class="mono">{wasted.path}</strong> reran {wasted.reruns} times in the last {formatSpan(data.historyMs)}, and its result
          changed {wasted.changed === 0 ? "none of those times" : wasted.changed === 1 ? "once" : `${wasted.changed} times`}.
        </span>
        <span class="faint">
          Writes to <span class="mono">{wasted.index}</span> invalidate it whether or not they change its result: a narrower read (an index on
          what it filters by) would let them skip it.
        </span>
      </div>
    {/if}
    <p class="faint small note">
      A query is credited to the first commit that invalidated it; one already rerunning for an earlier commit is credited to that one.
    </p>
  {/if}
</div>

<style>
  .reruns {
    font-size: 13px;
  }
  .stats {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 18px;
    list-style: none;
    margin: 0 0 10px;
    padding: 0;
    color: var(--muted);
  }
  .stats strong {
    color: var(--text);
    font-weight: 600;
  }
  .small {
    font-size: 12px;
  }
  h3 {
    margin: 12px 0 6px;
  }
  .timeline {
    padding: 8px 14px 10px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
  }
  .row {
    display: grid;
    grid-template-columns: minmax(120px, 220px) minmax(0, 1fr) 90px;
    gap: 12px;
    align-items: center;
  }
  .axis .track {
    height: 16px;
  }
  .tick {
    position: absolute;
    transform: translateX(-50%);
    font-size: 11px;
    color: var(--faint);
    font-variant-numeric: tabular-nums;
  }
  .tick.first {
    transform: none;
  }
  .tick.last {
    transform: translateX(-100%);
  }
  .row {
    padding: 3px 0;
  }
  .name {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .track {
    position: relative;
    height: 14px;
  }
  .commit {
    position: absolute;
    left: 0;
    top: -3px;
    bottom: -3px;
    width: 2px;
    background: var(--text);
  }
  .queued {
    position: absolute;
    top: 6px;
    height: 2px;
    background: var(--border-strong);
  }
  .bar {
    position: absolute;
    top: 1px;
    height: 12px;
    border-radius: 3px;
  }
  .changed {
    background: var(--series-1);
  }
  .unchanged {
    background: var(--border-strong);
  }
  .failed {
    background: var(--err);
  }
  .subs {
    font-size: 12px;
    text-align: right;
    white-space: nowrap;
  }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 16px;
    list-style: none;
    margin: 8px 0 12px;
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
  .queued-swatch {
    height: 2px;
    background: var(--border-strong);
  }
  .compact :global(td),
  .compact :global(th) {
    padding: 6px 10px;
  }
  .num {
    text-align: right;
    font-variant-numeric: tabular-nums;
  }
  .args {
    max-width: 260px;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .insight {
    display: flex;
    flex-direction: column;
    gap: 4px;
    margin-top: 12px;
    padding: 8px 10px;
    border-radius: 6px;
    background: var(--warn-soft);
    font-size: 12.5px;
  }
  .note {
    margin: 10px 0 0;
  }
  @media (max-width: 760px) {
    .row {
      grid-template-columns: 1fr 70px;
    }
    .track {
      grid-column: 1 / -1;
      grid-row: 2;
    }
    .axis > span:not(.track) {
      display: none;
    }
  }
</style>
