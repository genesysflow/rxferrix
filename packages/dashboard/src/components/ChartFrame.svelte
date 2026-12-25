<script lang="ts" module>
  /** What a chart's marks are drawn with: the scales, and `cx`, the x of a bucket's middle (or a sample). */
  export interface Plot {
    x: (t: number) => number;
    y: (v: number) => number;
    cx: (t: number) => number;
    width: number;
  }
</script>

<script lang="ts">
  import type { Snippet } from "svelte";
  import { evenTicks, nearestIndex, scale, timeLabel, timeTicks } from "../lib/chart.js";

  /**
   * What the dashboard's time charts share: the axes with their gridlines, and on hover a crosshair at the nearest
   * point and a tooltip. The chart draws its own marks between them.
   */
  let {
    points,
    step,
    ticks,
    format,
    label,
    height,
    left,
    roundTimes = false,
    tooltipBeside = false,
    tooltipHalf = 90,
    marks,
    front,
    tooltip,
  }: {
    points: { t: number }[];
    /** The bucket width (ms) when each point starts a bucket, 0 for samples. */
    step: number;
    /** The y axis' ticks, from 0 to its top. */
    ticks: number[];
    format: (v: number) => string;
    label: string;
    height: number;
    /** Room for the y axis' labels. */
    left: number;
    /** Time labels at round times; else evenly spaced from edge to edge. */
    roundTimes?: boolean;
    /** The tooltip goes beside the crosshair, on the side with more room, so it covers as little as possible; else it
     *  is centered on it, `tooltipHalf` px from the edges at least. */
    tooltipBeside?: boolean;
    tooltipHalf?: number;
    marks: Snippet<[Plot]>;
    /** Marks over the crosshair, for the hovered point. */
    front?: Snippet<[Plot, number]>;
    tooltip: Snippet<[number]>;
  } = $props();

  let width = $state(600);
  let hover = $state<number | null>(null);
  const M = $derived({ top: 10, right: 16, bottom: 22, left });

  const t0 = $derived(points[0]?.t ?? 0);
  const t1 = $derived((points.at(-1)?.t ?? 0) + step);
  const x = $derived(scale(t0, t1, M.left, Math.max(M.left + 10, width - M.right)));
  const y = $derived(scale(0, ticks.at(-1) ?? 1, height - M.bottom, M.top));
  const plot = $derived<Plot>({ x, y, cx: (t) => x(t + step / 2), width });
  /** Round times skip any that would hang over the plot's edges. */
  const xTicks = $derived(
    roundTimes
      ? timeTicks(t0, t1, Math.max(2, Math.floor((width - M.left - M.right) / 80))).filter(
          (t) => x(t) >= M.left + 22 && x(t) <= width - M.right - 22,
        )
      : evenTicks(t0, t1, Math.max(2, Math.min(6, Math.floor(width / 110)))),
  );
  /** The points can change under a resting pointer. */
  const hovered = $derived(hover !== null && hover < points.length ? hover : null);

  function onmove(e: PointerEvent) {
    const px = e.clientX - (e.currentTarget as SVGSVGElement).getBoundingClientRect().left;
    hover = px < M.left || px > width - M.right ? null : nearestIndex(points, px, x, step);
  }
  const anchor = (i: number) => (roundTimes ? "middle" : i === 0 ? "start" : i === xTicks.length - 1 ? "end" : "middle");
</script>

<div class="frame" bind:clientWidth={width}>
  <svg {width} {height} role="img" aria-label={label} onpointermove={onmove} onpointerleave={() => (hover = null)}>
    {#each ticks as t (t)}
      <line class="grid" x1={M.left} x2={width - M.right} y1={y(t)} y2={y(t)} />
      <text class="axis" x={M.left - 6} y={y(t)} text-anchor="end" dominant-baseline="middle">{format(t)}</text>
    {/each}
    {#each xTicks as t, i (i)}
      {#if roundTimes}<line class="baseline" x1={x(t)} x2={x(t)} y1={y(0)} y2={y(0) + 3} />{/if}
      <text class="axis" x={x(t)} y={height - 6} text-anchor={anchor(i)}>{timeLabel(t, t1 - t0)}</text>
    {/each}
    <line class="baseline" x1={M.left} x2={width - M.right} y1={y(0)} y2={y(0)} />
    {@render marks(plot)}
    {#if hovered !== null}
      {@const hx = plot.cx(points[hovered]!.t)}
      <line class="crosshair" x1={hx} x2={hx} y1={M.top} y2={height - M.bottom} />
      {@render front?.(plot, hovered)}
    {/if}
  </svg>
  {#if hovered !== null}
    {@const hx = plot.cx(points[hovered]!.t)}
    {@const before = tooltipBeside && hx >= width / 2}
    <div
      class="tooltip"
      class:centered={!tooltipBeside}
      style:left={before ? undefined : `${tooltipBeside ? hx + 12 : Math.min(Math.max(hx, tooltipHalf), width - tooltipHalf)}px`}
      style:right={before ? `${width - hx + 12}px` : undefined}
      role="status"
    >
      {@render tooltip(hovered)}
    </div>
  {/if}
</div>

<style>
  .frame {
    position: relative;
    min-width: 0;
  }
  svg {
    display: block;
    touch-action: none;
  }
  .grid {
    stroke: var(--border);
  }
  .baseline {
    stroke: var(--border-strong);
  }
  .axis {
    fill: var(--muted);
    font-size: 11px;
    font-family: var(--sans);
    font-variant-numeric: tabular-nums;
  }
  .crosshair {
    stroke: var(--muted);
    stroke-dasharray: 3 3;
    pointer-events: none;
  }
  .tooltip {
    position: absolute;
    top: 4px;
    width: max-content;
    background: var(--panel);
    border: 1px solid var(--border-strong);
    box-shadow: var(--shadow);
    border-radius: 6px;
    padding: 6px 9px;
    font-size: 12px;
    pointer-events: none;
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
    z-index: 2;
  }
  .centered {
    transform: translateX(-50%);
  }
</style>
