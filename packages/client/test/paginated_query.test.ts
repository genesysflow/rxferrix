import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import {
  RxFerrixClient,
  getAllPages,
  insertAtTop,
  makeFunctionReference,
  type Id,
  type PaginatedQuery,
  type PaginatedQueryArgs,
  type PaginatedQueryItem,
  type PaginationOpts,
  type PaginationResult,
  type PaginationStatus,
} from "../src/index.js";
import type { ClientMessage } from "../src/protocol.js";
import { FakeServer, flushMicrotasks } from "../src/testing.js";

type Message = { _id: Id<"messages">; body: string };

const api = {
  messages: {
    list: makeFunctionReference<
      "query",
      { channel: string; paginationOpts: PaginationOpts },
      PaginationResult<Message>
    >("query", "messages:list"),
    send: makeFunctionReference<"mutation", { channel: string; body: string }, Id<"messages">>(
      "mutation",
      "messages:send",
    ),
    count: makeFunctionReference<"query", Record<string, never>, number>("query", "messages:count"),
  },
};

const m = (id: string): Message => ({ _id: id as Id<"messages">, body: `body ${id}` });
const page = (ids: string[], continueCursor: string, isDone = false): PaginationResult<Message> => ({
  page: ids.map(m),
  isDone,
  continueCursor,
});
const ids = (q: PaginatedQuery<Message>) => q.getCurrent().results.map((r) => r._id);

let server: FakeServer;
let client: RxFerrixClient;

beforeEach(async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
  server = new FakeServer();
  client = new RxFerrixClient("http://localhost:3210", {
    webSocketConstructor: server.WebSocket,
    unsavedChangesWarning: false,
  });
  server.open();
  await flushMicrotasks();
  server.drain();
});

afterEach(() => {
  client.close();
  vi.useRealTimers();
});

/** The modifications of every ModifyQuerySet sent since the last call. */
async function sentModifications(): Promise<unknown[]> {
  await flushMicrotasks();
  return server
    .drain()
    .filter((msg): msg is Extract<ClientMessage, { type: "ModifyQuerySet" }> => msg.type === "ModifyQuerySet")
    .flatMap((msg) => msg.modifications);
}

function update(queryId: number, value: unknown) {
  return { type: "QueryUpdated" as const, queryId, value, logLines: [] };
}

/** A paginated query on channel "a" with 2 items per first page, subscribed, with page 0 (query 0) loaded. */
async function loadedFirstPage() {
  const q = client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 2 });
  const statuses: PaginationStatus[] = [];
  const unsubscribe = q.subscribe(() => statuses.push(q.getCurrent().status));
  expect(await sentModifications()).toEqual([
    {
      type: "Add",
      queryId: 0,
      udfPath: "messages:list",
      args: { channel: "a", paginationOpts: { numItems: 2, cursor: null } },
    },
  ]);
  server.transition({ querySet: 1, ts: 1 }, [update(0, page(["m1", "m2"], "c1"))]);
  return { q, statuses, unsubscribe };
}

describe("paginatedQuery", () => {
  it("starts with LoadingFirstPage and an empty, stable result", () => {
    const q = client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 2 });
    const first = q.getCurrent();
    expect(first).toMatchObject({ results: [], status: "LoadingFirstPage", isLoading: true, error: undefined });
    expect(q.getCurrent()).toBe(first);
    expect(first.loadMore(5)).toBe(false);
  });

  it("walks pages, pinning each page to the cursor its successor starts at", async () => {
    const { q, statuses } = await loadedFirstPage();
    expect(q.getCurrent()).toMatchObject({ status: "CanLoadMore", isLoading: false });
    expect(ids(q)).toEqual(["m1", "m2"]);

    expect(q.getCurrent().loadMore(3)).toBe(true);
    expect(q.getCurrent().status).toBe("LoadingMore");
    expect(ids(q)).toEqual(["m1", "m2"]);
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 1,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 2, cursor: null, endCursor: "c1" } },
      },
      {
        type: "Add",
        queryId: 2,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 3, cursor: "c1" } },
      },
    ]);
    // A second loadMore while the last page is loading does nothing.
    expect(q.getCurrent().loadMore(3)).toBe(false);

    // Page 1 arrives before the pinned copy of page 0: page 0 still shows the unpinned subscription.
    server.transition({ querySet: 2, ts: 1 }, [update(2, page(["m3", "m4", "m5"], "c2"))]);
    expect(ids(q)).toEqual(["m1", "m2", "m3", "m4", "m5"]);
    expect(q.getCurrent().status).toBe("CanLoadMore");
    server.transition({ ts: 2 }, [update(1, page(["m1", "m2"], "c1"))]);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 0 }]);

    q.getCurrent().loadMore(10);
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 3,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 3, cursor: "c1", endCursor: "c2" } },
      },
      {
        type: "Add",
        queryId: 4,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 10, cursor: "c2" } },
      },
    ]);
    server.transition({ querySet: 3, ts: 2 }, [
      update(3, page(["m3", "m4", "m5"], "c2")),
      update(4, page(["m6"], "end", true)),
    ]);
    expect(ids(q)).toEqual(["m1", "m2", "m3", "m4", "m5", "m6"]);
    expect(q.getCurrent()).toMatchObject({ status: "Exhausted", isLoading: false });
    expect(q.getCurrent().loadMore(1)).toBe(false);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 2 }]);
    expect(statuses).toEqual(["CanLoadMore", "LoadingMore", "CanLoadMore", "LoadingMore", "Exhausted"]);

    // The last page is not pinned: new items after it show up there and it can load more again.
    server.transition({ ts: 3 }, [update(4, page(["m6", "m7"], "c3"))]);
    expect(ids(q)).toEqual(["m1", "m2", "m3", "m4", "m5", "m6", "m7"]);
    expect(q.getCurrent().status).toBe("CanLoadMore");
  });

  it("keeps the unpinned page until the pinned one arrives, without a loading flash", async () => {
    const { q, statuses } = await loadedFirstPage();
    const snapshots: string[][] = [];
    q.subscribe(() => snapshots.push(ids(q)));
    q.getCurrent().loadMore(2);
    await sentModifications(); // 1 = pinned page 0, 2 = page 1
    server.transition({ querySet: 2, ts: 1 }, [update(2, page(["m3", "m4"], "c2"))]);

    // An insert at the top: the unpinned page 0 shifts (m2 falls off its end), so m2 is briefly missing.
    server.transition({ ts: 2 }, [update(0, page(["m0", "m1"], "c0"))]);
    expect(ids(q)).toEqual(["m0", "m1", "m3", "m4"]);
    // The pinned page has every item up to the boundary.
    server.transition({ ts: 2 }, [update(1, page(["m0", "m1", "m2"], "c1"))]);
    expect(ids(q)).toEqual(["m0", "m1", "m2", "m3", "m4"]);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 0 }]);
    // Later updates of the unpinned query (in flight when it was removed) are ignored.
    server.transition({ ts: 3 }, [update(0, page(["x"], "cx"))]);
    expect(ids(q)).toEqual(["m0", "m1", "m2", "m3", "m4"]);

    expect(statuses).toEqual(["CanLoadMore", "LoadingMore", "CanLoadMore", "CanLoadMore", "CanLoadMore"]);
    expect(snapshots).toEqual([
      ["m1", "m2"],
      ["m1", "m2", "m3", "m4"],
      ["m0", "m1", "m3", "m4"],
      ["m0", "m1", "m2", "m3", "m4"],
    ]);
  });

  it("keeps showing results across a reconnect and re-adds every page", async () => {
    const { q } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "e", true))]);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 0 }]);
    const before = q.getCurrent();
    expect(before).toMatchObject({ status: "Exhausted" });

    server.close(1006, "network");
    expect(q.getCurrent()).toBe(before);
    vi.advanceTimersByTime(20_000);
    server.open();
    expect(q.getCurrent()).toBe(before);
    const resent = (await sentModifications()) as { type: string; queryId: number; args: unknown }[];
    expect(resent.map((x) => [x.type, x.queryId])).toEqual([
      ["Add", 1],
      ["Add", 2],
    ]);
    expect(resent[0]!.args).toEqual({ channel: "a", paginationOpts: { numItems: 2, cursor: null, endCursor: "c1" } });

    server.transition({ querySet: 1, ts: 5 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3", "m4"], "e", true))]);
    expect(ids(q)).toEqual(["m1", "m2", "m3", "m4"]);
  });

  it("unsubscribing drops every page; a new paginated query (new args) starts from the first page", async () => {
    const { q, unsubscribe } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    unsubscribe();
    expect(await sentModifications()).toEqual([
      { type: "Remove", queryId: 0 },
      { type: "Remove", queryId: 1 },
      { type: "Remove", queryId: 2 },
    ]);

    // Args change = a new paginated query.
    const other = client.paginatedQuery(api.messages.list, { channel: "b" }, { initialNumItems: 5 });
    const stop = other.subscribe(() => {});
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 3,
        udfPath: "messages:list",
        args: { channel: "b", paginationOpts: { numItems: 5, cursor: null } },
      },
    ]);
    expect(other.getCurrent().status).toBe("LoadingFirstPage");
    stop();

    // Resubscribing the first one picks up where it was (same cursors).
    q.subscribe(() => {});
    const readded = (await sentModifications()) as { type: string; args: { paginationOpts: unknown } }[];
    expect(readded.filter((x) => x.type === "Add").map((x) => x.args.paginationOpts)).toEqual([
      { numItems: 2, cursor: null },
      { numItems: 2, cursor: null, endCursor: "c1" },
      { numItems: 2, cursor: "c1" },
    ]);
  });

  it("manages paginationOpts itself and validates numItems", async () => {
    expect(() => client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 0 })).toThrow(
      /initialNumItems/,
    );
    const q = client.paginatedQuery(
      api.messages.list,
      { channel: "a", paginationOpts: { numItems: 99, cursor: "zzz" } } as never,
      { initialNumItems: 1 },
    );
    q.subscribe(() => {});
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 0,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 1, cursor: null } },
      },
    ]);
    server.transition({ querySet: 1, ts: 1 }, [update(0, page(["m1"], "c1"))]);
    expect(() => q.getCurrent().loadMore(1.5)).toThrow(/loadMore/);
  });

  it("keeps a copy of its args: changing the caller's object doesn't reach later pages", async () => {
    const search = makeFunctionReference<
      "query",
      { filter: { channel: string }; paginationOpts: PaginationOpts },
      PaginationResult<Message>
    >("query", "messages:search");
    const filter = { channel: "a" };
    const q = client.paginatedQuery(search, { filter }, { initialNumItems: 1 });
    q.subscribe(() => {});
    await sentModifications();
    server.transition({ querySet: 1, ts: 1 }, [update(0, page(["m1"], "c1"))]);
    filter.channel = "b";
    q.getCurrent().loadMore(1);
    const mods = (await sentModifications()) as { type: string; args?: { filter: { channel: string } } }[];
    expect(mods.filter((x) => x.type === "Add").map((x) => x.args?.filter.channel)).toEqual(["a", "a"]);
  });

  it("surfaces a failed page as an error", async () => {
    const { q } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [
      { type: "QueryFailed", queryId: 2, errorMessage: "paginate: cursor does not belong", errorData: null, logLines: [] },
    ]);
    const current = q.getCurrent();
    expect(current.error?.message).toBe("paginate: cursor does not belong");
    expect(current.isLoading).toBe(false);
    expect(current.results.map((r) => r._id)).toEqual(["m1", "m2"]);
    expect(current.loadMore(1)).toBe(false);
  });
});

describe("paginatedQuery downloads", () => {
  const hashed = (queryId: number, value: unknown, hash: string) => ({ ...update(queryId, value), hash });
  const unchanged = (queryId: number) => ({ type: "QueryUpdated" as const, queryId, unchanged: true as const });
  const have = async () => (await sentModifications()).map((a) => (a as { have?: string }).have);

  /** Page 0 (query 0) came with the hash `h0`, then `loadMore`: 1 = pinned page 0, 2 = page 1. */
  async function loadingMore() {
    const q = client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 2 });
    q.subscribe(() => {});
    await sentModifications();
    server.transition({ querySet: 1, ts: 1 }, [hashed(0, page(["m1", "m2"], "c1"), "h0")]);
    q.getCurrent().loadMore(2);
    return q;
  }

  it("says which result the pinned page probably has, and takes it from there", async () => {
    const q = await loadingMore();
    expect(await have()).toEqual(["h0", undefined]);
    const shown = q.getCurrent();
    // Only the server can say that it is the result: until then, nothing is shown for the pinned page.
    server.transition({ querySet: 2, ts: 1 }, [unchanged(1)]);
    expect(q.getCurrent()).toBe(shown);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 0 }]);
    server.transition({ querySet: 3, ts: 1 }, [hashed(2, page(["m3", "m4"], "c2"), "h2")]);
    expect(ids(q)).toEqual(["m1", "m2", "m3", "m4"]);
    expect(q.getCurrent().results[0]).toBe(shown.results[0]);

    // What follows is a change to it.
    server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 1, diff: { $o: { p: { page: { $a: [1, -1] } } } }, hash: "h3" }]);
    expect(ids(q)).toEqual(["m1", "m3", "m4"]);
    q.getCurrent().loadMore(2);
    expect(await have()).toEqual(["h2", undefined]);
  });

  it("takes the page as it was when it said so, whatever became of it since", async () => {
    const q = await loadingMore();
    expect(await have()).toEqual(["h0", undefined]);
    server.transition({ ts: 2 }, [hashed(0, page(["m0", "m1"], "c0"), "h9")]);
    expect(ids(q)).toEqual(["m0", "m1"]);
    server.transition({ querySet: 2, ts: 3 }, [unchanged(1), update(2, page(["m3"], "c2"))]);
    expect(ids(q)).toEqual(["m1", "m2", "m3"]);
  });

  it("gets the pinned page if it isn't the same", async () => {
    const q = await loadingMore();
    const first = q.getCurrent().results[0];
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [
      hashed(1, page(["m1", "m1b", "m2"], "c1"), "h1"),
      update(2, page(["m3"], "c2")),
    ]);
    expect(ids(q)).toEqual(["m1", "m1b", "m2", "m3"]);
    expect(q.getCurrent().results[0]).toBe(first);
  });

  it("says so again on a new connection, unless the client's results may be wrong", async () => {
    const q = await loadingMore();
    const reopen = async () => {
      vi.advanceTimersByTime(20_000);
      server.open();
      return have();
    };
    await sentModifications();
    server.close(1012, "service restart");
    expect(await reopen()).toEqual(["h0", "h0", undefined]);
    // Nothing is known of page 1 that could be unchanged.
    server.transition({ querySet: 1, ts: 2 }, [unchanged(0), unchanged(2)]);
    expect(await reopen()).toEqual([undefined, undefined, undefined]);
    server.transition({ querySet: 1, ts: 3 }, [
      update(0, page(["m1", "m2"], "c1")),
      update(1, page(["m1", "m2"], "c1")),
      update(2, page(["m3"], "c2")),
    ]);
    expect(ids(q)).toEqual(["m1", "m2", "m3"]);
  });

  it("doesn't take an optimistic update for the page", async () => {
    const q = client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 2 });
    q.subscribe(() => {});
    await sentModifications();
    server.transition({ querySet: 1, ts: 1 }, [hashed(0, page(["m1", "m2"], "c1"), "h0")]);
    void client
      .mutation(api.messages.send, { channel: "a", body: "new" }, {
        optimisticUpdate: (store) =>
          insertAtTop({ paginatedQuery: api.messages.list, argsToMatch: { channel: "a" }, localQueryStore: store, item: m("new") }),
      })
      .catch(() => {});
    expect(ids(q)).toEqual(["new", "m1", "m2"]);
    q.getCurrent().loadMore(2);
    await flushMicrotasks();
    const sent = server.drain().find((msg) => msg.type === "Mutation");
    server.transition({ querySet: 2, ts: 1 }, [unchanged(1), update(2, page(["m3"], "c2"))]);
    expect(ids(q)).toEqual(["new", "m1", "m2", "m3"]);
    server.push({ type: "MutationResponse", requestId: sent!.requestId, success: false, errorMessage: "no", logLines: [] });
    expect(ids(q)).toEqual(["m1", "m2", "m3"]);
  });
});

describe("paginatedQuery resets", () => {
  /** Page 0 pinned (query 1, ["m1", "m2"] up to c1) and page 1 (query 2, ["m3"] up to c2), both loaded. */
  async function twoPages() {
    const loaded = await loadedFirstPage();
    loaded.q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "c2"))]);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 0 }]);
    return loaded;
  }

  it("starts over from the first page when the server says a pinned cursor is invalid_cursor", async () => {
    const { q } = await twoPages();
    // E.g. the index changed under the cursors (a migration, a new deploy).
    server.transition({ ts: 3 }, [
      { type: "QueryFailed", queryId: 1, errorMessage: "stale cursor", errorData: { code: "invalid_cursor" }, logLines: [] },
    ]);
    expect(q.getCurrent()).toMatchObject({ status: "LoadingFirstPage", error: undefined, results: [] });
    expect(await sentModifications()).toEqual([
      { type: "Remove", queryId: 1 },
      { type: "Remove", queryId: 2 },
      {
        type: "Add",
        queryId: 3,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 2, cursor: null } },
      },
    ]);
    server.transition({ querySet: 3, ts: 3 }, [update(3, page(["m0", "m1"], "c0"))]);
    expect(ids(q)).toEqual(["m0", "m1"]);
    expect(q.getCurrent().status).toBe("CanLoadMore");
  });

  it("shows invalid_cursor as an error when the first page has no cursor to blame (no reset loop)", async () => {
    const q = client.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 2 });
    q.subscribe(() => {});
    await sentModifications();
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryFailed", queryId: 0, errorMessage: "odd", errorData: { code: "invalid_cursor" }, logLines: [] },
    ]);
    expect(q.getCurrent().error?.code).toBe("invalid_cursor");
    expect(await sentModifications()).toEqual([]);
  });

  it("reset() starts over from the first page", async () => {
    const { q } = await twoPages();
    q.getCurrent().reset();
    expect(q.getCurrent()).toMatchObject({ status: "LoadingFirstPage", results: [] });
    const mods = (await sentModifications()) as { type: string; args?: { paginationOpts: unknown } }[];
    expect(mods.map((x) => x.args?.paginationOpts ?? x.type)).toEqual(["Remove", "Remove", { numItems: 2, cursor: null }]);
  });
});

describe("paginatedQuery page splits", () => {
  it("splits a pinned page that grew past twice its size into two pinned pages, without a visible change", async () => {
    const { q, statuses } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "c2"))]);
    await sentModifications();

    // Newest first: new items land in page 0, which is pinned and keeps growing.
    server.transition({ ts: 3 }, [update(1, page(["n1", "n2", "n3", "m1"], "c1"))]);
    expect(await sentModifications()).toEqual([]); // 4 items: not past twice its size (2) yet
    server.transition({ ts: 4 }, [update(1, page(["n0", "n1", "n2", "n3", "m1"], "c1"))]);
    // A probe from the page's start finds where its first `size` items end.
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 3,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 2, cursor: null } },
      },
    ]);
    server.transition({ querySet: 3, ts: 4 }, [update(3, page(["n0", "n1"], "x"))]);
    expect(await sentModifications()).toEqual([
      {
        type: "Add",
        queryId: 4,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 2, cursor: null, endCursor: "x" } },
      },
      {
        type: "Add",
        queryId: 5,
        udfPath: "messages:list",
        args: { channel: "a", paginationOpts: { numItems: 2, cursor: "x", endCursor: "c1" } },
      },
    ]);
    const before = q.getCurrent();
    server.transition({ querySet: 4, ts: 4 }, [update(4, page(["n0", "n1"], "x"))]);
    expect(q.getCurrent()).toBe(before); // one half isn't enough to swap
    server.transition({ ts: 4 }, [update(5, page(["n2", "n3", "m1"], "c1"))]);
    expect(q.getCurrent()).toBe(before); // same items: no new snapshot
    expect(await sentModifications()).toEqual([
      { type: "Remove", queryId: 1 },
      { type: "Remove", queryId: 3 },
    ]);
    // The halves are live pages now.
    server.transition({ ts: 5 }, [update(4, page(["n", "n0", "n1"], "x"))]);
    expect(ids(q)).toEqual(["n", "n0", "n1", "n2", "n3", "m1", "m3"]);
    expect(statuses.at(-1)).toBe("CanLoadMore");
  });

  it("gives up a split the probe can't place, and doesn't retry until the page doubles again", async () => {
    const { q } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "c2"))]);
    await sentModifications();
    server.transition({ ts: 3 }, [update(1, page(["n0", "n1", "n2", "n3", "m1"], "c1"))]);
    await sentModifications(); // probe = query 3
    // The probe ended at the page's own end (sparse matches): nothing to split at.
    server.transition({ querySet: 3, ts: 3 }, [update(3, page(["n0", "n1"], "c1"))]);
    expect(await sentModifications()).toEqual([{ type: "Remove", queryId: 3 }]);
    server.transition({ ts: 4 }, [update(1, page(["n0", "n1", "n2", "n3", "m1", "m2"], "c1"))]);
    expect(await sentModifications()).toEqual([]);
    expect(ids(q)).toEqual(["n0", "n1", "n2", "n3", "m1", "m2", "m3"]);
  });
});

describe("paginatedQuery page splits at the client's limits", () => {
  it("shows the page's update and drops the split when its probe can't be watched", async () => {
    const { q } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "c2"))]);
    await sentModifications();
    // The list's two pages and 1022 other queries: the client's whole budget of live queries.
    const others = Array.from({ length: 1022 }, (_, i) => client.watchQuery(api.messages.count, { i } as never).onUpdate(() => {}));
    await sentModifications();
    let notified = 0;
    q.subscribe(() => notified++);

    // Page 0 grows past twice its size; the probe that would split it is one query too many.
    server.transition({ ts: 3 }, [update(1, page(["n0", "n1", "n2", "n3", "m1"], "c1"))]);
    expect(ids(q)).toEqual(["n0", "n1", "n2", "n3", "m1", "m3"]);
    expect(notified).toBeGreaterThan(0);
    expect(await sentModifications()).toEqual([]);
    // Later updates still come through, and no split is retried until the page doubles again.
    server.transition({ ts: 4 }, [update(1, page(["n", "n0", "n1", "n2", "n3", "m1"], "c1"))]);
    expect(ids(q)).toEqual(["n", "n0", "n1", "n2", "n3", "m1", "m3"]);
    expect(notified).toBeGreaterThan(1);
    expect(await sentModifications()).toEqual([]);
    for (const unsubscribe of others) unsubscribe();
  });
});

describe("optimistic updates on paginated queries", () => {
  it("getAllQueries / getAllPages list every page; insertAtTop prepends to the first page", async () => {
    const { q } = await loadedFirstPage();
    q.getCurrent().loadMore(2);
    await sentModifications();
    server.transition({ querySet: 2, ts: 2 }, [update(1, page(["m1", "m2"], "c1")), update(2, page(["m3"], "e", true))]);
    // Another channel's list, which must not be touched.
    const other = client.paginatedQuery(api.messages.list, { channel: "b" }, { initialNumItems: 2 });
    other.subscribe(() => {});
    await sentModifications();
    server.transition({ querySet: 3, ts: 2 }, [update(3, page(["b1"], "e", true))]);

    let seen: unknown[] = [];
    const send = client.mutation(
      api.messages.send,
      { channel: "a", body: "hi" },
      {
        optimisticUpdate: (store, args) => {
          seen = store.getAllQueries(api.messages.list).map((x) => x.args.paginationOpts);
          expect(getAllPages(store, api.messages.list, { channel: "a" }).map((p) => p.value.page.length)).toEqual([
            2, 1,
          ]);
          insertAtTop({
            paginatedQuery: api.messages.list,
            argsToMatch: { channel: args.channel },
            localQueryStore: store,
            item: { _id: "optimistic" as Id<"messages">, body: args.body },
          });
        },
      },
    );
    expect(seen).toEqual([
      { numItems: 2, cursor: null, endCursor: "c1" },
      { numItems: 2, cursor: "c1" },
      { numItems: 2, cursor: null },
    ]);
    expect(ids(q)).toEqual(["optimistic", "m1", "m2", "m3"]);
    expect(other.getCurrent().results.map((r) => r._id)).toEqual(["b1"]);

    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "real", ts: 3, logLines: [] });
    server.transition({ ts: 3 }, [update(1, page(["real", "m1", "m2"], "c1"))]);
    await expect(send).resolves.toBe("real");
    expect(ids(q)).toEqual(["real", "m1", "m2", "m3"]);
  });
});

describe("types", () => {
  it("infers the item type and requires the args without paginationOpts", () => {
    expectTypeOf<PaginatedQueryItem<typeof api.messages.list>>().toEqualTypeOf<Message>();
    expectTypeOf<PaginatedQueryArgs<typeof api.messages.list>>().toEqualTypeOf<{ channel: string }>();
    const _check = (c: RxFerrixClient) => {
      const q = c.paginatedQuery(api.messages.list, { channel: "a" }, { initialNumItems: 1 });
      expectTypeOf(q.getCurrent().results).toEqualTypeOf<Message[]>();
      // @ts-expect-error missing `channel`
      c.paginatedQuery(api.messages.list, {}, { initialNumItems: 1 });
      // @ts-expect-error not a paginated query
      c.paginatedQuery(api.messages.count, {}, { initialNumItems: 1 });
      // @ts-expect-error initialNumItems is required
      c.paginatedQuery(api.messages.list, { channel: "a" }, {});
    };
    void _check;
  });
});
