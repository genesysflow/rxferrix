import { describe, expect, it } from "vitest";
import type { CommitReruns, Rerun } from "../src/lib/api.js";
import { niceSpan, summarize, timelineRows, wastedReruns } from "../src/lib/reruns.js";

const rerun = (over: Partial<Rerun>): Rerun => ({
  path: "orders:get",
  args: "{}",
  index: "orders.by_id",
  subscribers: 1,
  changed: true,
  failed: false,
  runs: 1,
  queuedUs: 100,
  startedUs: 400,
  finishedUs: 2200,
  ...over,
});

const commit = (reruns: Rerun[], over: Partial<CommitReruns> = {}): CommitReruns => ({
  ts: 42,
  total: reruns.length,
  partial: false,
  reruns,
  history: [],
  historyMs: 60_000,
  ...over,
});

describe("reruns", () => {
  it("sums up what a commit reran", () => {
    const c = commit([
      rerun({ subscribers: 2 }),
      rerun({ path: "orders:listRecent", subscribers: 38, startedUs: 500, finishedUs: 14_700 }),
      rerun({ path: "orders:countByStatus", subscribers: 5, changed: false, startedUs: 2300, finishedUs: 5400 }),
    ]);
    expect(summarize(c)).toEqual({ queries: 3, updated: 40, unchanged: 1, workUs: 1800 + 14_200 + 3100, lastUs: 14_700 });
    expect(summarize(commit([], { total: 250 })).queries).toBe(250);
  });

  it("scales the axis and keeps the slowest rows", () => {
    expect([0, 1, 999, 1000, 1001, 14_700, 20_001, 60_000].map(niceSpan)).toEqual([1000, 1, 1000, 1000, 2000, 20_000, 50_000, 100_000]);
    const many = Array.from({ length: 20 }, (_, i) => rerun({ path: `q${i}`, startedUs: 20 - i, finishedUs: 100 + i }));
    const rows = timelineRows(many, 5);
    expect(rows.map((r) => r.path)).toEqual(["q19", "q18", "q17", "q16", "q15"]);
  });

  it("points at a query that reruns for nothing", () => {
    const c = commit([rerun({ path: "orders:countByStatus", changed: false, index: "orders.by_creation_time" }), rerun({})], {
      history: [
        { path: "orders:countByStatus", args: "{}", reruns: 212, changed: 9 },
        { path: "orders:get", args: "{}", reruns: 3, changed: 3 },
      ],
    });
    expect(wastedReruns(c)).toEqual({ path: "orders:countByStatus", args: "{}", reruns: 212, changed: 9, index: "orders.by_creation_time" });
    expect(wastedReruns(commit([rerun({})], { history: [{ path: "orders:get", args: "{}", reruns: 50, changed: 20 }] }))).toBeNull();
    expect(wastedReruns(commit([rerun({})], { history: [{ path: "orders:get", args: "{}", reruns: 4, changed: 0 }] }))).toBeNull();
  });
});
