import { describe, expect, it } from "vitest";
import type { PhaseSeries, Phases } from "../src/lib/api.js";
import { fillPhaseBuckets, mainDifference, NO_PHASES, shownPhases, totalUs, waitSpike, type PhaseBucket } from "../src/lib/phases.js";

const p = (over: Partial<Phases>): Phases => ({ ...NO_PHASES, ...over });

const series = (points: PhaseSeries["points"]): PhaseSeries => ({
  path: "orders:pay",
  bucket: 60_000,
  since: 0,
  until: 300_000,
  calls: points.reduce((n, x) => n + x.calls, 0),
  p50Us: 0,
  p95Us: 0,
  typical: p({ ownUs: 4 }),
  slow: p({ ownUs: 5 }),
  points,
});

describe("phases", () => {
  it("fills every bucket and lists only the phases that show", () => {
    const s = series([{ t: 60_000, calls: 2, avg: p({ ownUs: 4, dbUs: 6, waitUs: 2 }), slow: p({ ownUs: 5, waitUs: 9 }) }]);
    const b = fillPhaseBuckets(s);
    expect(b.map((x) => [x.t, x.calls, x.avg === null])).toEqual([
      [0, 0, true],
      [60_000, 2, false],
      [120_000, 0, true],
      [180_000, 0, true],
      [240_000, 0, true],
    ]);
    expect(shownPhases(s).map((ph) => ph.key)).toEqual(["ownUs", "dbUs", "waitUs"]);
    expect(totalUs(p({ ownUs: 1, dbUs: 2, callsUs: 3, stepsUs: 4, commitUs: 5, waitUs: 6 }))).toBe(21);
  });

  it("finds the run of buckets where the writer wait stood out", () => {
    const bucket = (t: number, waitUs: number | null): PhaseBucket => ({
      t,
      calls: waitUs === null ? 0 : 1,
      avg: waitUs === null ? null : p({ waitUs }),
      slow: null,
    });
    const waits = [2000, 3000, 2000, 95_000, null, 118_000, 104_000, 4000, 3000];
    const buckets = waits.map((w, i) => bucket(i * 60_000, w));
    expect(waitSpike(buckets, 60_000)).toEqual({ from: 180_000, to: 420_000, usualUs: 3000, peakUs: 118_000 });
    // Below the absolute floor, or not four times the usual: nothing to explain.
    expect(waitSpike(waits.map((w, i) => bucket(i * 60_000, w === null ? null : w / 100)), 60_000)).toBeNull();
    expect(waitSpike([2, 3, 10].map((w, i) => bucket(i, w * 1000)), 1)).toBeNull();
    expect(waitSpike([bucket(0, 50_000)], 1)).toBeNull();
  });

  it("names what makes the slow calls slow", () => {
    const d = mainDifference(p({ ownUs: 4000, dbUs: 6000, waitUs: 2000 }), p({ ownUs: 5000, dbUs: 9000, waitUs: 194_000 }));
    expect(d).toEqual({ key: "waitUs", label: "Waiting for the writer", typicalUs: 2000, slowUs: 194_000, alone: true });
    expect(mainDifference(p({ dbUs: 10 }), p({ dbUs: 30, ownUs: 15 }))?.alone).toBe(false);
    expect(mainDifference(p({ ownUs: 5 }), p({ ownUs: 5 }))).toBeNull();
  });
});
