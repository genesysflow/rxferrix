/**
 * The Functions page's "where the time goes" (unit-tested in test/phases.test.ts): one function's average call split
 * into phases per time bucket, a writer-wait spike to explain, and a typical call against a slow one.
 */
import type { PhasePoint, Phases, PhaseSeries } from "./api.js";

export type PhaseKey = keyof Phases;

/** The phases, in stacking order (bottom up) and legend order; each keeps its colour whatever is shown. */
export const PHASES: readonly { key: PhaseKey; label: string; cls: string }[] = [
  { key: "ownUs", label: "In the function", cls: "own" },
  { key: "dbUs", label: "Database", cls: "db" },
  { key: "callsUs", label: "Nested calls", cls: "calls" },
  { key: "stepsUs", label: "Timed steps", cls: "steps" },
  { key: "commitUs", label: "Commit", cls: "commit" },
  { key: "waitUs", label: "Waiting for the writer", cls: "wait" },
];

export const NO_PHASES: Phases = { waitUs: 0, commitUs: 0, dbUs: 0, callsUs: 0, stepsUs: 0, ownUs: 0 };

export function totalUs(p: Phases): number {
  return p.waitUs + p.commitUs + p.dbUs + p.callsUs + p.stepsUs + p.ownUs;
}

/** The phases that are ever non-zero in `series` (so the legend lists only what the chart can show). */
export function shownPhases(series: PhaseSeries): typeof PHASES {
  const all = [series.typical, series.slow, ...series.points.flatMap((p) => [p.avg, p.slow])];
  return PHASES.filter((ph) => all.some((p) => p[ph.key] > 0));
}

export interface PhaseBucket {
  t: number;
  calls: number;
  /** null for a bucket without executions. */
  avg: Phases | null;
  slow: Phases | null;
}

/** Every bucket from `series.since` up to `series.until`, oldest first; at most `maxBuckets`. */
export function fillPhaseBuckets(series: PhaseSeries, maxBuckets = 2000): PhaseBucket[] {
  const { bucket, since, until } = series;
  if (!(bucket > 0) || !(until > since)) return [];
  const byT = new Map<number, PhasePoint>(series.points.map((p) => [p.t, p]));
  const out: PhaseBucket[] = [];
  for (let t = since; t < until && out.length < maxBuckets; t += bucket) {
    const p = byT.get(t);
    out.push(p ? { t, calls: p.calls, avg: p.avg, slow: p.slow } : { t, calls: 0, avg: null, slow: null });
  }
  return out;
}

export interface WaitSpike {
  /** The first spiking bucket's start, and the end of the last one (ms since the epoch). */
  from: number;
  to: number;
  /** The usual average wait (the median bucket's), and the highest one in the spike, µs. */
  usualUs: number;
  peakUs: number;
}

/**
 * The run of buckets around the highest average writer wait, if it stands out: at least `minUs` (5 ms) and four
 * times the median bucket's. Its neighbours belong to it while they stand out too.
 */
export function waitSpike(buckets: readonly PhaseBucket[], bucketMs: number, minUs = 5000): WaitSpike | null {
  const waits = buckets.map((b) => b.avg?.waitUs ?? null);
  const present = waits.filter((w): w is number => w !== null).sort((a, b) => a - b);
  if (present.length < 3) return null;
  const usualUs = present[Math.floor((present.length - 1) / 2)]!;
  const threshold = Math.max(minUs, usualUs * 4);
  let peak = -1;
  waits.forEach((w, i) => {
    if (w !== null && w >= threshold && (peak < 0 || w > waits[peak]!)) peak = i;
  });
  if (peak < 0) return null;
  // Empty buckets don't end the run: the function wasn't called then, which says nothing about the writer.
  const stands = (i: number) => waits[i] === null || waits[i]! >= threshold;
  let first = peak;
  while (first > 0 && stands(first - 1)) first--;
  let last = peak;
  while (last < waits.length - 1 && stands(last + 1)) last++;
  while (waits[first] === null) first++;
  while (waits[last] === null) last--;
  return { from: buckets[first]!.t, to: buckets[last]!.t + bucketMs, usualUs, peakUs: waits[peak]! };
}

export interface Difference {
  key: PhaseKey;
  label: string;
  typicalUs: number;
  slowUs: number;
  /** Whether the rest of the phases add up to much less than this one's difference. */
  alone: boolean;
}

/** The phase that makes the slow calls slow: the largest difference between the slow calls and the typical ones. */
export function mainDifference(typical: Phases, slow: Phases): Difference | null {
  const diffs = PHASES.map((ph) => ({ ph, d: slow[ph.key] - typical[ph.key] })).sort((a, b) => b.d - a.d);
  const top = diffs[0];
  if (!top || top.d <= 0) return null;
  const rest = diffs.slice(1).reduce((sum, x) => sum + Math.abs(x.d), 0);
  return {
    key: top.ph.key,
    label: top.ph.label,
    typicalUs: typical[top.ph.key],
    slowUs: slow[top.ph.key],
    alone: rest * 4 <= top.d,
  };
}
