<script lang="ts" module>
  export interface Series {
    label: string;
    /** A CSS color (a `--series-n` variable). */
    color: string;
    /** One value per time; null breaks the line. */
    values: (number | null)[];
  }
</script>

<script lang="ts">
  import { hhmm, linePath, niceTicks } from "../lib/chart.js";
  import ChartFrame from "./ChartFrame.svelte";

  /**
   * A small SVG line chart over time for the overview's cards: one line per series on one y axis, gridlines, time
   * labels, a legend below (two or more series), and a crosshair with one tooltip listing every series on hover.
   * `step` is the bucket width (ms) when each time starts a bucket (the value is drawn at its middle), 0 for samples.
   */
  let {
    times,
    series,
    step = 0,
    format = (v: number) => String(v),
    height = 140,
    min = 1,
    max,
    whole = false,
    label,
    empty = "No data yet.",
  }: {
    times: number[];
    series: Series[];
    step?: number;
    format?: (v: number) => string;
    height?: number;
    /** The y axis reaches at least this. */
    min?: number;
    /** …and at most this (100 for a percentage). */
    max?: number;
    /** The values are counts: whole-number axis steps. */
    whole?: boolean;
    label: string;
    empty?: string;
  } = $props();

  const pts = $derived(times.map((t, i) => ({ t, i })));
  /** Every value null (nothing to measure in the window): the empty message, not a bare axis. */
  const blank = $derived(series.every((s) => s.values.every((v) => v === null)));
  const peak = $derived(Math.max(min, ...series.flatMap((s) => s.values.map((v) => v ?? 0))));
  const ticks = $derived(niceTicks(max === undefined ? peak : Math.min(peak, max), 4, whole));

  function clock(t: number) {
    return step ? hhmm(t) : `${hhmm(t)}:${String(new Date(t).getSeconds()).padStart(2, "0")}`;
  }
</script>

<figure class="chart">
  {#if times.length < 2 || blank}
    <div class="empty faint" style:height={`${height}px`}>{empty}</div>
  {:else}
    <ChartFrame points={pts} {step} {ticks} {format} {label} {height} left={44} roundTimes tooltipBeside>
      {#snippet marks({ y, cx })}
        {#each series as s (s.label)}
          <path class="series" d={linePath<{ t: number; i: number }>(pts, (p) => s.values[p.i] ?? null, cx, y)} style:stroke={s.color} />
          {#each s.values as v, i (i)}
            <!-- Isolated values (no neighbors) would be invisible as a line: draw a dot. -->
            {#if v !== null && (s.values[i - 1] ?? null) === null && (s.values[i + 1] ?? null) === null}
              <circle class="mark" cx={cx(times[i]!)} cy={y(v)} r="3.5" style:fill={s.color} />
            {/if}
          {/each}
        {/each}
      {/snippet}
      {#snippet front({ y, cx }, i)}
        {#each series as s (s.label)}
          {@const v = s.values[i] ?? null}
          {#if v !== null}<circle class="mark" cx={cx(times[i]!)} cy={y(v)} r="4" style:fill={s.color} />{/if}
        {/each}
      {/snippet}
      {#snippet tooltip(i)}
        <div class="when">{clock(times[i]!)}{#if step} – {clock(times[i]! + step)}{/if}</div>
        {#each series as s (s.label)}
          {@const v = s.values[i] ?? null}
          <div class="value"><span class="swatch" style:background={s.color}></span>{s.label}<strong>{v === null ? "—" : format(v)}</strong></div>
        {/each}
      {/snippet}
    </ChartFrame>
  {/if}
  {#if series.length > 1}
    <figcaption>
      {#each series as s (s.label)}
        <span class="key"><span class="swatch" style:background={s.color}></span>{s.label}</span>
      {/each}
    </figcaption>
  {/if}
</figure>

<style>
  .chart {
    margin: 0;
    min-width: 0;
  }
  .empty {
    display: grid;
    place-items: center;
    font-size: 12.5px;
    border: 1px dashed var(--border);
    border-radius: 6px;
  }
  .series {
    fill: none;
    stroke-width: 2;
    stroke-linejoin: round;
    stroke-linecap: round;
  }
  .mark {
    stroke: var(--panel);
    stroke-width: 2;
  }
  figcaption {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 14px;
    margin-top: 8px;
    font-size: 12px;
    color: var(--muted);
  }
  .key {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .swatch {
    width: 10px;
    height: 2px;
    border-radius: 1px;
    flex: none;
  }
  .value {
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .value strong {
    margin-left: auto;
    padding-left: 12px;
  }
  .when {
    color: var(--muted);
  }
</style>
