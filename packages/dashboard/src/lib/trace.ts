import type { LogEntry, TraceStep } from "./api.js";

/**
 * An execution's trace laid out for the Logs view: one row per part of the timeline, and where the time went. The
 * timeline starts when the execution was called: a mutation first waits for the writer (`waitUs`, not part of its
 * `durationUs`), then runs, its commit last.
 */

/** What a part of the timeline was spent on (its colour). */
export type Phase = "wait" | "commit" | "step" | "call" | "db" | "self";

export interface TraceRow {
  key: string;
  label: string;
  /** What the row is: a function kind, a timed step, the writer wait or a commit. */
  kind: TraceStep["kind"] | "wait" | "commit";
  /** 0: the execution itself (and its own writer wait), 1: its steps and commit, 2: a nested mutation's wait and commit. */
  depth: number;
  /** µs from the start of the timeline. */
  startUs: number;
  durationUs: number;
  phase: Phase;
  /** The step the row shows (nested calls and timed steps). */
  step?: TraceStep;
}

export interface Segment {
  phase: Phase;
  label: string;
  us: number;
}

export interface TraceLayout {
  /** The whole timeline: writer wait plus duration. */
  totalUs: number;
  rows: TraceRow[];
  /** Where the time went, largest first; sums to `totalUs` unless steps ran concurrently. */
  breakdown: Segment[];
}

const LABELS: Record<Phase, string> = {
  step: "Timed steps",
  call: "Nested calls",
  wait: "Waiting for the writer",
  commit: "Commit",
  db: "Database",
  self: "In the function",
};

/** The nested calls of an execution (its steps that are function calls). */
export function nestedCalls(entry: LogEntry): TraceStep[] {
  return (entry.steps ?? []).filter((s) => s.kind !== "step");
}

/** Whether an execution has anything to show beyond its own duration. */
export function hasTrace(entry: LogEntry): boolean {
  return (entry.steps?.length ?? 0) > 0 || !!entry.waitUs || !!entry.commitUs || !!entry.dbUs;
}

/** Total length of the union of `[start, end)` intervals. */
export function unionUs(intervals: [number, number][]): number {
  const sorted = intervals.filter(([a, b]) => b > a).sort((x, y) => x[0] - y[0]);
  let total = 0;
  let end = -Infinity;
  let start = 0;
  for (const [a, b] of sorted) {
    if (a > end) {
      if (end > -Infinity) total += end - start;
      start = a;
      end = b;
    } else if (b > end) {
      end = b;
    }
  }
  if (end > -Infinity) total += end - start;
  return total;
}

export function layoutTrace(entry: LogEntry): TraceLayout {
  const offset = entry.waitUs ?? 0;
  const totalUs = offset + entry.durationUs;
  const rows: TraceRow[] = [];
  const spans: Record<Phase, [number, number][]> = { wait: [], commit: [], step: [], call: [], db: [], self: [] };

  if (offset > 0) {
    rows.push({ key: "wait", label: "waiting for the writer", kind: "wait", depth: 0, startUs: 0, durationUs: offset, phase: "wait" });
    spans.wait.push([0, offset]);
  }
  rows.push({ key: "self", label: entry.path, kind: entry.kind, depth: 0, startUs: offset, durationUs: entry.durationUs, phase: "self" });

  const steps = [...(entry.steps ?? [])].sort((a, b) => a.startUs - b.startUs);
  steps.forEach((step, i) => {
    const start = offset + step.startUs;
    const end = start + step.durationUs;
    const phase: Phase = step.kind === "step" ? "step" : "call";
    rows.push({ key: `step${i}`, label: step.name, kind: step.kind, depth: 1, startUs: start, durationUs: step.durationUs, phase, step });
    const wait = Math.min(step.waitUs ?? 0, step.durationUs);
    const commit = Math.min(step.commitUs ?? 0, step.durationUs - wait);
    if (wait > 0) {
      rows.push({ key: `step${i}wait`, label: "waiting for the writer", kind: "wait", depth: 2, startUs: start, durationUs: wait, phase: "wait" });
      spans.wait.push([start, start + wait]);
    }
    if (commit > 0) {
      rows.push({ key: `step${i}commit`, label: "commit", kind: "commit", depth: 2, startUs: end - commit, durationUs: commit, phase: "commit" });
      spans.commit.push([end - commit, end]);
    }
    spans[phase].push([start + wait, end - commit]);
  });

  if (entry.commitUs) {
    const commit = Math.min(entry.commitUs, entry.durationUs);
    rows.push({ key: "commit", label: "commit", kind: "commit", depth: 1, startUs: totalUs - commit, durationUs: commit, phase: "commit" });
    spans.commit.push([totalUs - commit, totalUs]);
  }

  // The database time is a total, not an interval: it comes out of the time not covered by anything else (a step
  // timed around a database call would otherwise count it twice).
  const rest = Math.max(0, totalUs - unionUs(Object.values(spans).flat()));
  const db = Math.min(entry.dbUs ?? 0, rest);
  // Overlapping phases count once, for the first of them in this order: concurrent calls and steps never add up to
  // more than the time they cover.
  const covered: [number, number][] = [];
  let before = 0;
  const breakdown: Segment[] = (["wait", "commit", "call", "step"] as const)
    .map((phase): Segment => {
      covered.push(...spans[phase]);
      const upTo = unionUs(covered);
      const us = upTo - before;
      before = upTo;
      return { phase, label: LABELS[phase], us };
    })
    .concat([
      { phase: "db", label: LABELS.db, us: db },
      { phase: "self", label: LABELS.self, us: rest - db },
    ])
    .filter((s) => s.us > 0)
    .sort((a, b) => b.us - a.us);
  return { totalUs, rows, breakdown };
}

/** Evenly spaced tick values (µs) for a timeline of `totalUs`, at a round step: about `count` of them. */
export function ticks(totalUs: number, count = 5): number[] {
  if (totalUs <= 0) return [0];
  const raw = totalUs / count;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * pow).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let t = 0; t <= totalUs; t += step) out.push(t);
  return out;
}
