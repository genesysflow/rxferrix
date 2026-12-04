/**
 * The Logs page's "what a mutation reran" (unit-tested in test/reruns.test.ts): a summary of the reruns one commit
 * caused, their timeline after the commit, and a query worth a look (one that reruns often for nothing).
 */
import type { CommitReruns, QueryHistory, Rerun } from "./api.js";

export interface RerunSummary {
  /** Reruns credited to the commit (more than listed past the cap). */
  queries: number;
  /** Subscriptions sent a new result: the subscribers of the reruns whose result changed. */
  updated: number;
  /** Of the listed reruns, those whose result was the same as before. */
  unchanged: number;
  /** The time the listed reruns' last runs took, together, µs. */
  workUs: number;
  /** When the last one ended, µs after the commit. */
  lastUs: number;
}

export function summarize(c: CommitReruns): RerunSummary {
  let updated = 0;
  let unchanged = 0;
  let workUs = 0;
  let lastUs = 0;
  for (const r of c.reruns) {
    if (r.changed) updated += r.subscribers;
    else unchanged++;
    workUs += Math.max(0, r.finishedUs - r.startedUs);
    lastUs = Math.max(lastUs, r.finishedUs);
  }
  return { queries: Math.max(c.total, c.reruns.length), updated, unchanged, workUs, lastUs };
}

/** A round span for the timeline's axis, at least `us`: 1, 2 or 5 times a power of ten (µs). */
export function niceSpan(us: number): number {
  if (!(us > 0)) return 1000;
  const p = 10 ** Math.floor(Math.log10(us));
  for (const m of [1, 2, 5, 10]) if (m * p >= us) return m * p;
  return 10 * p;
}

/** The reruns to draw on the timeline, in the order they started; at most `max`, the slowest kept. */
export function timelineRows(reruns: readonly Rerun[], max = 15): Rerun[] {
  const kept = reruns.length <= max ? reruns : [...reruns].sort((a, b) => b.finishedUs - a.finishedUs).slice(0, max);
  return [...kept].sort((a, b) => a.startedUs - b.startedUs || a.path.localeCompare(b.path));
}

export interface Wasted extends QueryHistory {
  /** The index whose writes invalidated it in this commit. */
  index: string;
}

/**
 * The query of this commit that reruns most often for nothing: at least `minReruns` reruns kept, and its result
 * changed in at most a quarter of them.
 */
export function wastedReruns(c: CommitReruns, minReruns = 5): Wasted | null {
  const best = c.history.find((h) => h.reruns >= minReruns && h.changed * 4 <= h.reruns);
  if (!best) return null;
  const rerun = c.reruns.find((r) => r.path === best.path && r.args === best.args);
  return { ...best, index: rerun?.index ?? "" };
}
