import { describe, expect, it } from "vitest";
import type { LogEntry } from "../src/lib/api.js";
import { hasTrace, layoutTrace, nestedCalls, ticks, unionUs } from "../src/lib/trace.js";

const base: LogEntry = {
  id: 1,
  timestamp: 0,
  path: "orders:checkout",
  kind: "action",
  identity: null,
  durationUs: 842_000,
  outcome: "success",
  error: null,
  logLines: [],
  args: "{}",
  argsTruncated: false,
};

describe("trace layout", () => {
  it("unions overlapping intervals", () => {
    expect(unionUs([])).toBe(0);
    expect(unionUs([[0, 10], [5, 15], [20, 30], [30, 30]])).toBe(25);
    expect(unionUs([[20, 30], [0, 100]])).toBe(100);
  });

  it("splits an action's time between its steps, nested calls and itself", () => {
    const entry: LogEntry = {
      ...base,
      steps: [
        { kind: "query", name: "orders:get", startUs: 4_000, durationUs: 12_000, outcome: "success", spanId: 2 },
        { kind: "step", name: "POST api.stripe.com", startUs: 22_000, durationUs: 612_000 },
        {
          kind: "mutation",
          name: "orders:markPaid",
          startUs: 640_000,
          durationUs: 152_000,
          waitUs: 122_000,
          commitUs: 4_000,
          outcome: "success",
          spanId: 3,
        },
      ],
    };
    const t = layoutTrace(entry);
    expect(t.totalUs).toBe(842_000);
    expect(t.rows.map((r) => [r.label, r.depth, r.startUs])).toEqual([
      ["orders:checkout", 0, 0],
      ["orders:get", 1, 4_000],
      ["POST api.stripe.com", 1, 22_000],
      ["orders:markPaid", 1, 640_000],
      ["waiting for the writer", 2, 640_000],
      ["commit", 2, 788_000],
    ]);
    expect(Object.fromEntries(t.breakdown.map((s) => [s.phase, s.us]))).toEqual({
      step: 612_000,
      wait: 122_000,
      self: 842_000 - 612_000 - 122_000 - 4_000 - 12_000 - 26_000,
      call: 12_000 + 26_000,
      commit: 4_000,
    });
    expect(t.breakdown[0]!.phase).toBe("step");
    expect(nestedCalls(entry).map((s) => s.name)).toEqual(["orders:get", "orders:markPaid"]);
    expect(hasTrace(entry) && !hasTrace(base)).toBe(true);
  });

  it("puts a mutation's writer wait before it and its commit at its end", () => {
    const t = layoutTrace({ ...base, kind: "mutation", durationUs: 30, waitUs: 100, commitUs: 10 });
    expect(t.totalUs).toBe(130);
    expect(t.rows.map((r) => [r.kind, r.startUs, r.durationUs])).toEqual([
      ["wait", 0, 100],
      ["mutation", 100, 30],
      ["commit", 120, 10],
    ]);
    expect(t.breakdown.map((s) => [s.phase, s.us])).toEqual([
      ["wait", 100],
      ["self", 20],
      ["commit", 10],
    ]);
  });

  it("takes the database time out of the function's own time", () => {
    const t = layoutTrace({ ...base, kind: "mutation", durationUs: 100, waitUs: 50, commitUs: 10, dbUs: 60 });
    expect(Object.fromEntries(t.breakdown.map((s) => [s.phase, s.us]))).toEqual({ wait: 50, commit: 10, db: 60, self: 30 });
    // Never more than what is left once the rest is counted.
    const capped = layoutTrace({ ...base, durationUs: 100, dbUs: 500, steps: [{ kind: "step", name: "a", startUs: 0, durationUs: 80 }] });
    expect(Object.fromEntries(capped.breakdown.map((s) => [s.phase, s.us]))).toEqual({ step: 80, db: 20 });
    expect(hasTrace({ ...base, dbUs: 5 })).toBe(true);
  });

  it("counts concurrent steps once", () => {
    const t = layoutTrace({
      ...base,
      durationUs: 100,
      steps: [
        { kind: "step", name: "a", startUs: 0, durationUs: 60 },
        { kind: "step", name: "b", startUs: 10, durationUs: 60 },
      ],
    });
    expect(t.breakdown).toEqual([
      { phase: "step", label: "Timed steps", us: 70 },
      { phase: "self", label: "In the function", us: 30 },
    ]);
  });

  it("counts a step inside a call as the call's time", () => {
    const t = layoutTrace({
      ...base,
      durationUs: 100,
      steps: [
        { kind: "query", name: "q", startUs: 0, durationUs: 50, spanId: 2 },
        { kind: "step", name: "s", startUs: 20, durationUs: 50 },
      ],
    });
    expect(Object.fromEntries(t.breakdown.map((s) => [s.phase, s.us]))).toEqual({ call: 50, step: 20, self: 30 });
    expect(t.rows).toHaveLength(3);
  });

  it("picks round ticks", () => {
    expect(ticks(842_000)).toEqual([0, 200_000, 400_000, 600_000, 800_000]);
    expect(ticks(0)).toEqual([0]);
    expect(ticks(130, 4)).toEqual([0, 50, 100]);
  });
});
