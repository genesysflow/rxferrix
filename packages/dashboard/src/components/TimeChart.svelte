<script lang="ts">
  import { axisMs, barBox, hhmm, linePath, niceTicks, stackSegments, type ChartPoint } from "../lib/chart.js";
  import ChartFrame from "./ChartFrame.svelte";

  /**
   * A small SVG time chart over filled buckets (lib/chart.ts): `latency` draws p50 and p95 lines (ms; gaps where a
   * bucket had no calls), `volume` draws calls per bucket as bars with the user errors, then the server errors, stacked on
   * top. Hovering shows a
   * crosshair and one tooltip with every value of that bucket.
   */
  let {
    points,
    bucket,
    variant,
    label,
    height = 180,
  }: { points: ChartPoint[]; bucket: number; variant: "latency" | "volume"; label: string; height?: number } = $props();

  const max = $derived(
    variant === "latency"
      ? Math.max(0, ...points.map((p) => p.p95 ?? 0))
      : Math.max(0, ...points.map((p) => p.calls)),
  );
  const ticks = $derived(niceTicks(max || (variant === "latency" ? 1 : 4), 4, variant === "volume"));
  function fmtValue(v: number): string {
    if (variant === "volume") return Number.isInteger(v) ? String(v) : v.toFixed(1);
    return axisMs(v);
  }

  function ms(v: number | null): string {
    if (v === null) return "—";
    return v >= 1000 ? `${(v / 1000).toFixed(2)} s` : v >= 10 ? `${v.toFixed(0)} ms` : `${v.toFixed(2)} ms`;
  }

  function clock(t: number) {
    const d = new Date(t);
    const pad = (n: number) => String(n).padStart(2, "0");
    return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${hhmm(t)}`;
  }
</script>

<figure class="chart" data-testid={`chart-${variant}`}>
  <figcaption>
    <span class="title">{label}</span>
    <span class="legend">
      {#if variant === "latency"}
        <span class="key"><span class="swatch line s1"></span>p50</span>
        <span class="key"><span class="swatch line s2"></span>p95</span>
      {:else}
        <span class="key"><span class="swatch s1"></span>calls</span>
        <span class="key"><span class="swatch warn"></span>user errors</span>
        <span class="key"><span class="swatch err"></span>server errors</span>
      {/if}
    </span>
  </figcaption>
  <ChartFrame {points} step={bucket} {ticks} format={fmtValue} {label} {height} left={48}>
    {#snippet marks({ x, y, cx })}
      {#if variant === "volume"}
        {#each points as p (p.t)}
          {#if p.calls > 0}
            {@const ok = p.calls - p.errors}
            <!-- Stacked from the bottom: successful calls, user errors, server errors; a 1px gap between segments. -->
            {#each stackSegments(y(0), y(0) - y(1), [{ key: "s1", n: ok }, { key: "warn", n: p.userErrors }, { key: "err", n: p.serverErrors }]) as seg (seg.key)}
              <rect class="bar {seg.key}" {...barBox(x, p.t, bucket)} y={seg.y} height={seg.height} />
            {/each}
          {/if}
        {/each}
      {:else}
        <path class="series s2" d={linePath(points, (p) => p.p95, cx, y)} />
        <path class="series s1" d={linePath(points, (p) => p.p50, cx, y)} />
        {#each points as p, i (p.t)}
          <!-- Isolated buckets (no neighbors) would be invisible as a line: draw a dot. -->
          {#if p.p50 !== null && (points[i - 1]?.p50 ?? null) === null && (points[i + 1]?.p50 ?? null) === null}
            <circle class="dot s2" cx={cx(p.t)} cy={y(p.p95 ?? 0)} r="2.5" />
            <circle class="dot s1" cx={cx(p.t)} cy={y(p.p50)} r="2.5" />
          {/if}
        {/each}
      {/if}
    {/snippet}
    {#snippet front({ y, cx }, i)}
      {@const p = points[i]!}
      {#if variant === "latency" && p.p50 !== null}
        <circle class="mark s2" cx={cx(p.t)} cy={y(p.p95 ?? 0)} r="4" />
        <circle class="mark s1" cx={cx(p.t)} cy={y(p.p50)} r="4" />
      {/if}
    {/snippet}
    {#snippet tooltip(i)}
      {@const p = points[i]!}
      <div class="when">{clock(p.t)} – {hhmm(p.t + bucket)}</div>
      <div>
        <strong>{p.calls}</strong> calls{#if p.userErrors}, <strong class="warn-text">{p.userErrors}</strong> user errors{/if}{#if p.serverErrors},
          <strong class="error-text">{p.serverErrors}</strong> server errors{/if}
      </div>
      <div><strong>{ms(p.p50)}</strong> p50 · <strong>{ms(p.p95)}</strong> p95</div>
    {/snippet}
  </ChartFrame>
</figure>

<style>
  .chart {
    margin: 0;
    min-width: 0;
  }
  figcaption {
    display: flex;
    align-items: center;
    gap: 12px;
    font-size: 12.5px;
    margin-bottom: 4px;
  }
  .title {
    font-weight: 600;
  }
  .legend {
    display: inline-flex;
    gap: 12px;
    color: var(--muted);
  }
  .key {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }
  .swatch {
    width: 10px;
    height: 10px;
    border-radius: 2px;
  }
  .swatch.line {
    height: 2px;
    border-radius: 1px;
  }
  .swatch.s1 {
    background: var(--series-1);
  }
  .swatch.s2 {
    background: var(--series-2);
  }
  .swatch.err {
    background: var(--err);
  }
  .swatch.warn {
    background: var(--warn);
  }
  .series {
    fill: none;
    stroke-width: 2;
    stroke-linejoin: round;
    stroke-linecap: round;
  }
  .series.s1 {
    stroke: var(--series-1);
  }
  .series.s2 {
    stroke: var(--series-2);
  }
  .bar.s1,
  .dot.s1,
  .mark.s1 {
    fill: var(--series-1);
  }
  .dot.s2,
  .mark.s2 {
    fill: var(--series-2);
  }
  .mark {
    stroke: var(--panel);
    stroke-width: 2;
  }
  .bar.err {
    fill: var(--err);
  }
  .bar.warn {
    fill: var(--warn);
  }
  .when {
    color: var(--muted);
  }
</style>
