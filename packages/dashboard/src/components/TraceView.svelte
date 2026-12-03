<script lang="ts">
  import type { LogEntry } from "../lib/api.js";
  import { fetchTrace } from "../lib/admin.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatDuration, prettyArgs } from "../lib/format.js";
  import { hasTrace, layoutTrace, ticks, type TraceRow } from "../lib/trace.js";
  import TraceView from "./TraceView.svelte";

  /**
   * An execution's trace: where its time went (one bar), its timeline (the execution, a mutation's writer wait and
   * commit, its nested calls and timed steps) and the selected row's details. A nested call's own log entry (args,
   * error, log lines) is loaded when it is selected, and its own trace can be shown below.
   */
  let { entry }: { entry: LogEntry } = $props();
  const ctx = dashboardContext();

  const layout = $derived(layoutTrace(entry));
  const tickList = $derived(ticks(layout.totalUs));
  const shown = $derived(layout.breakdown.reduce((sum, s) => sum + s.us, 0));
  let selectedKey = $state<string | null>(null);
  /** The selected nested call's own trace is shown. */
  let nestedOpen = $state(false);
  const selected = $derived(layout.rows.find((r) => r.key === selectedKey) ?? null);

  /** The other executions of this trace, loaded on first need. */
  let others = $state<LogEntry[] | null>(null);
  let othersError = $state<string | null>(null);
  let loading = false;
  async function loadOthers() {
    if (loading || others || !entry.traceId) return;
    loading = true;
    try {
      others = await fetchTrace(ctx.auth, entry.traceId, entry.spanId);
    } catch (e) {
      othersError = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }
  const callEntry = $derived.by(() => {
    const span = selected?.step?.spanId;
    return span && others ? others.find((e) => e.spanId === span) : undefined;
  });
  $effect(() => {
    if (selected?.step?.spanId) void loadOthers();
  });

  const pct = (us: number) => (layout.totalUs > 0 ? (us / layout.totalUs) * 100 : 0);
  const share = (us: number) => {
    const p = shown > 0 ? (us / shown) * 100 : 0;
    return p < 1 ? "<1%" : `${Math.round(p)}%`;
  };
  const KIND_TEXT: Record<TraceRow["kind"], string> = {
    query: "query",
    mutation: "mutation",
    action: "action",
    step: "timed step",
    wait: "waiting for the writer",
    commit: "commit",
  };
  function barClass(r: TraceRow): string {
    return r.phase === "call" ? `call ${r.kind}` : r.phase;
  }
  function select(r: TraceRow) {
    selectedKey = selectedKey === r.key ? null : r.key;
    nestedOpen = false;
  }
</script>

<div class="trace" data-testid="trace">
  <section class="main">
    <div class="head">
      <h3>Where the time went</h3>
      <span class="faint total">{formatDuration(layout.totalUs)}{entry.waitUs ? " from the call, writer wait included" : ""}</span>
    </div>
    <div class="breakdown" role="img" aria-label={layout.breakdown.map((s) => `${s.label} ${formatDuration(s.us)}`).join(", ")}>
      {#each layout.breakdown as s (s.phase)}
        <span class="seg {s.phase}" style:width="{shown > 0 ? (s.us / shown) * 100 : 0}%" title="{s.label} {formatDuration(s.us)}"></span>
      {/each}
    </div>
    <ul class="legend">
      {#each layout.breakdown as s (s.phase)}
        <li><span class="swatch {s.phase}"></span>{s.label} <strong>{formatDuration(s.us)}</strong> <span class="faint">{share(s.us)}</span></li>
      {/each}
    </ul>

    <div class="grid axis" aria-hidden="true">
      <span></span>
      <span class="ticks">
        {#each tickList as tick (tick)}
          <span class="tick" style:left="{pct(tick)}%">{formatDuration(tick)}</span>
        {/each}
      </span>
      <span class="took">Took</span>
    </div>
    <ul class="rows">
      {#each layout.rows as r (r.key)}
        <li>
          <button class="grid row" class:selected={r.key === selectedKey} aria-pressed={r.key === selectedKey} onclick={() => select(r)}>
            <span class="label depth{r.depth}" class:mono={r.kind !== "wait" && r.kind !== "commit"} title={r.label}>
              {r.label}
              {#if r.step?.outcome && r.step.outcome !== "success"}<span class="badge {r.step.outcome}">{r.step.outcome}</span>{/if}
            </span>
            <span class="lane">
              <span class="bar {barClass(r)}" style:left="{pct(r.startUs)}%" style:width="max({pct(r.durationUs)}%, 2px)"></span>
            </span>
            <span class="took">{formatDuration(r.durationUs)}</span>
          </button>
        </li>
      {/each}
    </ul>
    {#if entry.stepsDropped}
      <p class="faint note">{entry.stepsDropped} more step(s) not recorded (limit per execution).</p>
    {/if}
    {#if !entry.steps?.length}
      <p class="faint note">Time spent waiting on other services shows here when the function times it with <code>log::step</code>.</p>
    {/if}
  </section>

  {#if selected}
    <aside class="detail" aria-label="Selected">
      <h3>{KIND_TEXT[selected.kind]}</h3>
      <div class="mono name">{selected.label}</div>
      <dl>
        <dt>Starts</dt><dd>+{formatDuration(selected.startUs)}</dd>
        <dt>Took</dt><dd>{formatDuration(selected.durationUs)}</dd>
        {#if selected.step?.outcome}<dt>Outcome</dt><dd><span class="badge {selected.step.outcome}">{selected.step.outcome}</span></dd>{/if}
        {#if selected.step?.waitUs !== undefined}<dt>Writer wait</dt><dd>{formatDuration(selected.step.waitUs)}</dd>{/if}
        {#if selected.step?.commitUs !== undefined}<dt>Commit</dt><dd>{formatDuration(selected.step.commitUs)}</dd>{/if}
        {#if selected.key === "self" && entry.dbUs !== undefined}<dt>In the database</dt><dd>{formatDuration(entry.dbUs)}</dd>{/if}
        {#if selected.key === "self" && entry.spanId}<dt>Span</dt><dd class="mono">{entry.spanId}</dd>{/if}
      </dl>
      {#if selected.step?.spanId}
        {#if callEntry}
          {#if callEntry.error}<h3>Error</h3><pre class="error-text">{callEntry.error}</pre>{/if}
          <h3>Args{callEntry.argsTruncated ? " (truncated)" : ""}</h3>
          <pre>{prettyArgs(callEntry.args)}</pre>
          {#if callEntry.logLines.length}<h3>Log lines</h3><pre>{callEntry.logLines.join("\n")}</pre>{/if}
          {#if hasTrace(callEntry)}
            <button class="small" aria-expanded={nestedOpen} onclick={() => (nestedOpen = !nestedOpen)}>
              {nestedOpen ? "Hide its trace" : "Show its trace"}
            </button>
          {/if}
        {:else if othersError}
          <p class="error-text">{othersError}</p>
        {:else if others}
          <p class="faint">Its log entry is gone (trimmed or dropped).</p>
        {:else}
          <p class="faint">Loading its log entry…</p>
        {/if}
      {/if}
    </aside>
  {/if}
  {#if nestedOpen && callEntry}
    <section class="nested" aria-label="Trace of {callEntry.path}">
      <h3>Trace of <span class="mono">{callEntry.path}</span></h3>
      <TraceView entry={callEntry} />
    </section>
  {/if}
</div>

<style>
  .trace {
    --trace-self: var(--border-strong);
    display: flex;
    flex-wrap: wrap;
    gap: 16px;
    align-items: flex-start;
  }
  .main {
    flex: 999 1 520px;
    min-width: 0;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px 14px;
  }
  .nested {
    flex: 1 1 100%;
    min-width: 0;
  }
  .nested > h3 {
    margin: 0 0 8px;
  }
  .detail {
    flex: 1 1 240px;
    min-width: 0;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px 14px;
  }
  .detail h3:first-child {
    margin-top: 0;
  }
  .detail .name {
    font-weight: 600;
    overflow-wrap: anywhere;
    margin-bottom: 8px;
  }
  .detail pre {
    max-height: 200px;
    overflow: auto;
  }
  dl {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: 2px 12px;
    margin: 0;
    font-size: 12.5px;
  }
  dt {
    color: var(--muted);
  }
  dd {
    margin: 0;
  }
  .head {
    display: flex;
    align-items: baseline;
    gap: 10px;
    flex-wrap: wrap;
    margin-bottom: 8px;
  }
  .head h3 {
    margin: 0;
  }
  .total {
    font-size: 12.5px;
  }
  .breakdown {
    display: flex;
    gap: 1px;
    height: 14px;
    border-radius: 4px;
    overflow: hidden;
  }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 16px;
    list-style: none;
    margin: 8px 0 14px;
    padding: 0;
    font-size: 12.5px;
    color: var(--muted);
  }
  .legend li {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .legend strong {
    color: var(--text);
    font-weight: 600;
    font-variant-numeric: tabular-nums;
  }
  .swatch {
    width: 10px;
    height: 10px;
    border-radius: 2px;
  }
  .grid {
    display: grid;
    grid-template-columns: minmax(120px, 240px) minmax(0, 1fr) 64px;
    align-items: center;
    gap: 0 8px;
  }
  .axis {
    font-size: 11.5px;
    color: var(--faint);
    border-bottom: 1px solid var(--border);
    padding-bottom: 4px;
  }
  .ticks {
    position: relative;
    height: 16px;
  }
  .tick {
    position: absolute;
    transform: translateX(-50%);
    white-space: nowrap;
  }
  .tick:first-child {
    transform: none;
  }
  .took {
    text-align: right;
    font-size: 12.5px;
    font-variant-numeric: tabular-nums;
  }
  .rows {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  button.row {
    width: 100%;
    min-height: 28px;
    padding: 2px 4px;
    border: 0;
    border-radius: 4px;
    background: transparent;
    text-align: left;
    white-space: normal;
  }
  button.row:hover:not(:disabled) {
    background: var(--panel-2);
  }
  button.row.selected,
  button.row.selected:hover:not(:disabled) {
    background: var(--selected);
  }
  .label {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    min-width: 0;
  }
  .label .badge {
    margin-left: 6px;
  }
  .depth1 {
    padding-left: 16px;
  }
  .depth2 {
    padding-left: 32px;
    color: var(--muted);
  }
  .lane {
    position: relative;
    height: 12px;
  }
  .bar {
    position: absolute;
    top: 0;
    height: 12px;
    border-radius: 3px;
  }
  .self {
    background: var(--trace-self);
  }
  .wait {
    background: var(--series-2);
  }
  .commit {
    background: var(--series-3);
  }
  .step {
    background: var(--trace-step);
  }
  .db {
    background: var(--series-1);
  }
  .call {
    background: color-mix(in srgb, var(--series-1) 30%, var(--panel));
    box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--series-1) 55%, var(--panel));
  }
  .call.mutation {
    background: color-mix(in srgb, var(--accent) 22%, var(--panel));
    box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--accent) 50%, var(--panel));
  }
  .call.action {
    background: color-mix(in srgb, var(--warn) 25%, var(--panel));
    box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--warn) 55%, var(--panel));
  }
  .seg.call,
  .swatch.call {
    background: var(--trace-calls);
    box-shadow: none;
  }
  .note {
    font-size: 12px;
    margin: 8px 0 0;
  }
  @media (max-width: 760px) {
    .grid {
      grid-template-columns: 110px minmax(0, 1fr) 56px;
    }
  }
</style>
