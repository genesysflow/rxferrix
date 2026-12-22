import { afterEach, beforeEach, expect, it, vi } from "vitest";

// Counts the deep comparisons made through the module's export (jsonEqual's own recursion isn't counted).
const deepCompared = vi.hoisted(() => ({ arrays: [] as number[] }));
vi.mock("../src/canonical.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/canonical.js")>();
  return {
    ...actual,
    jsonEqual: (a: unknown, b: unknown) => {
      if (Array.isArray(a)) deepCompared.arrays.push(a.length);
      return actual.jsonEqual(a, b);
    },
  };
});

import { RxFerrixClient, makeFunctionReference, type PaginationOpts, type PaginationResult } from "../src/index.js";
import { FakeServer, flushMicrotasks } from "../src/testing.js";

type Item = { _id: string };
const list = makeFunctionReference<"query", { paginationOpts: PaginationOpts }, PaginationResult<Item>>("query", "items:list");
const page = (from: number, n: number, continueCursor: string): PaginationResult<Item> => ({
  page: Array.from({ length: n }, (_, i) => ({ _id: `i${from + i}` })),
  isDone: false,
  continueCursor,
});
const update = (queryId: number, value: unknown) => ({ type: "QueryUpdated" as const, queryId, value, logLines: [] });

let server: FakeServer;
let client: RxFerrixClient;

beforeEach(async () => {
  server = new FakeServer();
  client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
  server.open();
  await flushMicrotasks();
});

afterEach(() => client.close());

it("compares pages by identity on updates, not every loaded item", async () => {
  const q = client.paginatedQuery(list, {}, { initialNumItems: 100 });
  q.subscribe(() => {});
  await flushMicrotasks();
  server.transition({ querySet: 1, ts: 1 }, [update(0, page(0, 100, "c1"))]);
  q.getCurrent().loadMore(100);
  await flushMicrotasks();
  server.transition({ querySet: 2, ts: 2 }, [update(1, page(0, 100, "c1")), update(2, page(100, 100, "c2"))]);
  await flushMicrotasks();
  expect(q.getCurrent().results).toHaveLength(200);
  const firstItem = q.getCurrent().results[0];

  deepCompared.arrays.length = 0;
  for (let ts = 3; ts < 13; ts++) server.transition({ ts }, [update(2, page(100, 101 + ts, "c2"))]);
  expect(q.getCurrent().results).toHaveLength(213);
  expect(q.getCurrent().results[0]).toBe(firstItem);
  // No comparison walks the whole result list.
  expect(deepCompared.arrays.filter((n) => n >= 200)).toEqual([]);
});
