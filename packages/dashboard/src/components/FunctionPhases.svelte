<script lang="ts">
  import type { PhaseSeries, Phases, WriterHolder } from "../lib/api.js";
  import { fetchPhases, fetchWriterHolders } from "../lib/admin.js";
  import { axisMs, barBox, hhmm, niceTicks, rangeWindow, stackSegments } from "../lib/chart.js";
  import { poll } from "../lib/clock.svelte.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatDuration, errorText } from "../lib/format.js";
  import { href, link } from "../lib/router.svelte.js";
  import ChartFrame from "./ChartFrame.svelte";
  import { fillPhaseBuckets, mainDifference, NO_PHASES, shownPhases, totalUs, waitSpike, type PhaseKey } from "../lib/phases.js";

  /**
   * Where one function's time goes, from the execution log: the average call per time bucket split into phases (or
   * the average of each bucket's slowest 5%), a writer-wait spike and what held the writer then, and a typical call
   * against a slow one on one scale. Refreshes every 10s.
   */
  let {
    path,
    rangeMs,
    bucketMs,
    rangeLabel,
    excludeBackground,
  }: { path: string; rangeMs: number; bucketMs: number; rangeLabel: string; excludeBackground: boolean } = $props();
  const ctx = dashboardContext();

  let series = $state<PhaseSeries | null>(null);
  let error = $state<string | null>(null);
  let stat = $state<"avg" | "slow">("avg");

  $effect(() => {
    const [p, r, b, bg] = [path, rangeMs, bucketMs, excludeBackground];
    series = null;
    error = null;
    return poll(10_000, async (stopped) => {
      try {
        const { since, until } = rangeWindow(r, b, Date.now());
        const s = await fetchPhases(ctx.auth, { path: p, bucket: b, since, until, excludeBackground: bg });
        if (!stopped()) {
          series = s;
          error = null;
        }
      } catch (e) {
        if (!stopped()) error = errorText(e);
      }
    });
  });

  const buckets = $derived(series ? fillPhaseBuckets(series) : []);
  const shown = $derived(series ? shownPhases(series) : []);
  const spike = $derived(series ? waitSpike(buckets, series.bucket) : null);
  const diff = $derived(series ? mainDifference(series.typical, series.slow) : null);

  /** What held the writer during the spike, loaded when the spike moves. */
  let holders = $state<WriterHolder[] | null>(null);
  let holdersKey = "";
  $effect(() => {
    const s = spike;
    if (!s) {
      holders = null;
      holdersKey = "";
      return;
    }
    const key = `${s.from}-${s.to}`;
    if (key === holdersKey) return;
    holdersKey = key;
    fetchWriterHolders(ctx.auth, s.from, s.to, 3).then(
      (h) => {
        if (holdersKey === key) holders = h;
      },
      () => {
        if (holdersKey === key) holders = [];
      },
    );
  });

  // The chart.
  const value = (b: (typeof buckets)[number]): Phases | null => (stat === "avg" ? b.avg : b.slow);
  const maxMs = $derived(Math.max(0, ...buckets.map((b) => totalUs(value(b) ?? NO_PHASES) / 1000)));
  const ticks = $derived(niceTicks(maxMs || 1, 4));
  const segments = (p: Phases) => shown.map((ph) => ({ key: ph.cls, n: p[ph.key] / 1000 }));

  // Typical against slow, on the slow call's scale.
  const compareMax = $derived(series ? Math.max(totalUs(series.slow), totalUs(series.typical), 1) : 1);
  const compare = $derived(
    series
      ? [
          { label: "Typical call", p: series.typical, title: "the executions around the median" },
          { label: "Slowest 5%", p: series.slow, title: "the average of the slowest 5%" },
        ]
      : [],
  );
  const DOING: Record<PhaseKey, string> = {
    ownUs: "in the function",
    dbUs: "in the database",
    callsUs: "in nested calls",
    stepsUs: "in timed steps",
    commitUs: "committing",
    waitUs: "waiting for the writer",
  };
  const ratio = (a: number, b: number) => (b > 0 ? `${a / b >= 10 ? Math.round(a / b) : (a / b).toFixed(1)}x` : "");
</script>

<section class="phases" aria-label="Where the time goes" data-testid="phases">
  <div class="head">
    <h3>Where the time goes</h3>
    <span class="faint sub">
      {stat === "avg" ? "average call" : "average of the slowest 5% of calls"}, by phase, per {series && series.bucket >= 3_600_000
        ? `${series.bucket / 3_600_000}-hour`
        : `${bucketMs / 60_000}-minute`} bucket
    </span>
    <span class="spacer"></span>
    <div class="segmented" role="group" aria-label="Statistic">
      <button class:active={stat === "avg"} aria-pressed={stat === "avg"} onclick={() => (stat = "avg")}>Average</button>
      <button class:active={stat === "slow"} aria-pressed={stat === "slow"} onclick={() => (stat = "slow")}>Slowest 5%</button>
    </div>
  </div>
  {#if error}
    <div class="alert" role="alert">{error}</div>
  {:else if !series}
    <p class="faint">Loading…</p>
  {:else if series.calls === 0}
    <p class="faint empty">No calls with their phases recorded in the last {rangeLabel}.</p>
  {:else}
    <div class="panel">
      <ul class="legend">
        {#each shown as ph (ph.key)}
          <li><span class="swatch {ph.cls}"></span>{ph.label}</li>
        {/each}
      </ul>
      <ChartFrame points={buckets} step={series.bucket} {ticks} format={axisMs} label="Time by phase per bucket" height={200} left={52} tooltipHalf={110}>
        {#snippet marks({ x, y })}
          {#if spike}
            <rect class="spike" x={x(spike.from)} width={Math.max(2, x(spike.to) - x(spike.from))} y={y(ticks.at(-1) ?? 1)} height={y(0) - y(ticks.at(-1) ?? 1)} />
          {/if}
          {#each buckets as b (b.t)}
            {@const v = value(b)}
            {#if v}
              {#each stackSegments(y(0), y(0) - y(1), segments(v), 1) as seg (seg.key)}
                <rect class="bar {seg.key}" {...barBox(x, b.t, series!.bucket)} y={seg.y} height={seg.height} />
              {/each}
            {/if}
          {/each}
        {/snippet}
        {#snippet tooltip(i)}
          {@const b = buckets[i]!}
          {@const v = value(b)}
          <div class="when">{hhmm(b.t)} – {hhmm(b.t + series!.bucket)} · {b.calls} calls</div>
          {#if v}
            {#each [...shown].reverse() as ph (ph.key)}
              {#if v[ph.key] > 0}
                <div class="tip-row"><span class="swatch {ph.cls}"></span>{ph.label} <strong>{formatDuration(v[ph.key])}</strong></div>
              {/if}
            {/each}
            <div class="tip-row total">Total <strong>{formatDuration(totalUs(v))}</strong></div>
          {:else}
            <div class="faint">No calls</div>
          {/if}
        {/snippet}
      </ChartFrame>

      {#if spike}
        <div class="insight" data-testid="writer-spike">
          <span>
            <strong>Waiting for the writer</strong> rose from {formatDuration(spike.usualUs)} to {formatDuration(spike.peakUs)} on average between
            {hhmm(spike.from)} and {hhmm(spike.to)}.
          </span>
          {#if holders && holders.length}
            <span class="faint">
              Held the writer longest then:
              {#each holders as h, i (h.path)}{i ? ", " : ""}<a class="mono" href={href("functions", [], { fn: h.path })} onclick={link}>{h.path}</a>
                ({h.calls} {h.calls === 1 ? "call" : "calls"}, {formatDuration(h.totalUs)} in all, p95 {formatDuration(h.p95Us)}{h.backgroundCalls ? `, ${h.backgroundCalls} from scheduled jobs` : ""}){/each}.
            </span>
          {/if}
        </div>
      {/if}
    </div>

    <div class="panel">
      <h4>Typical and slow calls</h4>
      {#each compare as c (c.label)}
        <div class="cmp" title={c.title}>
          <span>{c.label}</span>
          <span class="cmp-bar" style:width="{(totalUs(c.p) / compareMax) * 100}%">
            {#each shown as ph (ph.key)}
              {#if c.p[ph.key] > 0}
                <span class="seg {ph.cls}" style:flex-grow={c.p[ph.key]} title="{ph.label} {formatDuration(c.p[ph.key])}"></span>
              {/if}
            {/each}
          </span>
          <span class="took">{formatDuration(totalUs(c.p))}</span>
        </div>
      {/each}
      {#if diff}
        <p class="faint note">
          The slowest calls spend {diff.typicalUs > 0 ? `${ratio(diff.slowUs, diff.typicalUs)} longer` : "more time"}
          {DOING[diff.key]}
          ({formatDuration(diff.slowUs)} against {formatDuration(diff.typicalUs)}).{diff.alone ? " Everything else takes about the same time." : ""}
        </p>
      {/if}
      <details>
        <summary>Values</summary>
        <table class="values">
          <thead><tr><th>Phase</th><th>Typical call</th><th>Slowest 5%</th></tr></thead>
          <tbody>
            {#each shown as ph (ph.key)}
              <tr><td>{ph.label}</td><td>{formatDuration(series.typical[ph.key])}</td><td>{formatDuration(series.slow[ph.key])}</td></tr>
            {/each}
            <tr><td>Total</td><td>{formatDuration(totalUs(series.typical))}</td><td>{formatDuration(totalUs(series.slow))}</td></tr>
          </tbody>
        </table>
      </details>
      <p class="faint note">
        {series.calls} calls (median {formatDuration(series.p50Us)}, p95 {formatDuration(series.p95Us)} from the call to the end). "In the function"
        is what is left: the function's own code, decoding its args and encoding its result. "Database" includes decoding the documents it reads. Calls from before this version have no phases and are left out.
      </p>
    </div>
  {/if}
</section>

<style>
  .head {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
    margin: 18px 0 6px;
  }
  .head h3 {
    margin: 0;
  }
  .sub {
    font-size: 12.5px;
  }
  .panel {
    padding: 12px 14px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    margin-bottom: 12px;
  }
  .panel h4 {
    margin: 0 0 8px;
    font-size: 13px;
  }
  .legend {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 16px;
    list-style: none;
    margin: 0 0 8px;
    padding: 0;
    font-size: 12.5px;
    color: var(--muted);
  }
  .legend li,
  .tip-row {
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .swatch {
    width: 10px;
    height: 10px;
    border-radius: 2px;
    flex: none;
  }
  .spike {
    fill: color-mix(in srgb, var(--series-2) 10%, transparent);
  }
  .own {
    background: var(--border-strong);
    fill: var(--border-strong);
  }
  .db {
    background: var(--series-1);
    fill: var(--series-1);
  }
  .calls {
    background: var(--trace-calls);
    fill: var(--trace-calls);
  }
  .steps {
    background: var(--trace-step);
    fill: var(--trace-step);
  }
  .commit {
    background: var(--series-3);
    fill: var(--series-3);
  }
  .wait {
    background: var(--series-2);
    fill: var(--series-2);
  }
  .tip-row strong {
    margin-left: auto;
    padding-left: 10px;
  }
  .tip-row.total {
    border-top: 1px solid var(--border);
    margin-top: 3px;
    padding-top: 3px;
  }
  .when {
    color: var(--muted);
  }
  .insight {
    display: flex;
    flex-direction: column;
    gap: 4px;
    margin-top: 10px;
    padding: 8px 10px;
    border-radius: 6px;
    background: var(--warn-soft);
    font-size: 12.5px;
  }
  .cmp {
    display: grid;
    grid-template-columns: 100px minmax(0, 1fr) 70px;
    gap: 12px;
    align-items: center;
    padding: 4px 0;
    font-size: 12.5px;
  }
  .cmp-bar {
    display: flex;
    gap: 1px;
    height: 14px;
    min-width: 2px;
    border-radius: 3px;
    overflow: hidden;
  }
  .cmp-bar .seg {
    flex-basis: 0;
    min-width: 1px;
  }
  .took {
    text-align: right;
    font-variant-numeric: tabular-nums;
  }
  .note {
    font-size: 12px;
    margin: 8px 0 0;
  }
  details {
    margin-top: 8px;
    font-size: 12.5px;
  }
  .values {
    margin-top: 6px;
    border-collapse: collapse;
    font-variant-numeric: tabular-nums;
  }
  .values th,
  .values td {
    text-align: left;
    padding: 3px 14px 3px 0;
    border-bottom: 1px solid var(--border);
  }
  .empty {
    margin: 0 0 8px;
  }
</style>
