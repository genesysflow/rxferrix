import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  CONNECTION_LOST,
  RxFerrixClient,
  RxFerrixError,
  type RxFerrixClientOptions,
  makeFunctionReference,
  type ConnectionState,
  type Id,
} from "../src/index.js";
import { MAX_LIVE_QUERIES } from "../src/client.js";
import { CLIENT_VERSION, type ClientMessage } from "../src/protocol.js";
import { CONNECT_TIMEOUT_MS } from "../src/web_socket_manager.js";
import { FakeServer, flushMicrotasks } from "../src/testing.js";

type Todo = { _id: Id<"todos">; text: string };

const api = {
  todos: {
    list: makeFunctionReference<"query", { done?: boolean | null }, Todo[]>("query", "todos:list"),
    get: makeFunctionReference<"query", { id: string }, Todo | null>("query", "todos:get"),
    count: makeFunctionReference<"query", Record<string, never>, number>("query", "todos:count"),
    add: makeFunctionReference<"mutation", { text: string }, Id<"todos">>("mutation", "todos:add"),
  },
  ai: {
    summarize: makeFunctionReference<"action", { text: string }, string>("action", "ai:summarize"),
  },
};

let server: FakeServer;
let client: RxFerrixClient;

function newClient(): RxFerrixClient {
  return new RxFerrixClient("http://localhost:3210", {
    webSocketConstructor: server.WebSocket,
    unsavedChangesWarning: false,
  });
}

/** Opens the socket and returns the messages of the handshake (Connect, ...). */
async function openAndDrain(): Promise<ClientMessage[]> {
  server.open();
  await flushMicrotasks();
  return server.drain();
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
  server = new FakeServer();
  client = newClient();
});

afterEach(() => {
  client.close();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("connection", () => {
  it("derives the sync URL from the http base URL", () => {
    expect(server.socket.url).toBe("ws://localhost:3210/api/sync");
    const c = new RxFerrixClient("https://example.com/base/", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    expect(server.socket.url).toBe("wss://example.com/base/api/sync");
    c.close();
  });

  it("sends Connect first and then one ModifyQuerySet for queries watched before the socket opened", async () => {
    const watch = client.watchQuery(api.todos.list, { done: false });
    watch.onUpdate(() => {});
    await flushMicrotasks(); // socket not open yet: nothing can be sent
    expect(server.sent).toEqual([]);

    const sent = await openAndDrain();
    expect(sent).toEqual([
      {
        type: "Connect",
        sessionId: client.sessionId,
        connectionCount: 0,
        lastCloseReason: null,
        clientVersion: CLIENT_VERSION,
        features: ["diffs", "hashes"],
      },
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [{ type: "Add", queryId: 0, udfPath: "todos:list", args: { done: false } }],
      },
    ]);
    expect(client.connectionState().isWebSocketConnected).toBe(true);
  });

  it("sends ModifyQuerySet for queries watched after the socket opened", async () => {
    await openAndDrain();
    client.watchQuery(api.todos.count).onUpdate(() => {});
    expect(server.sent).toEqual([]); // batched to the end of the tick
    await flushMicrotasks();
    expect(server.drain()).toEqual([
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [{ type: "Add", queryId: 0, udfPath: "todos:count", args: {} }],
      },
    ]);
  });

  it("answers Ping with Pong", async () => {
    await openAndDrain();
    server.push({ type: "Ping" });
    expect(server.drain()).toEqual([{ type: "Pong" }]);
  });

  it("reconnects after 30s of server silence", async () => {
    await openAndDrain();
    vi.advanceTimersByTime(29_000);
    server.push({ type: "Ping" }); // resets the watchdog
    vi.advanceTimersByTime(29_000);
    expect(server.sockets).toHaveLength(1);
    vi.advanceTimersByTime(2_000);
    expect(server.sockets[0]!.closedByClient).toBe(true);
    vi.advanceTimersByTime(20_000); // backoff
    expect(server.sockets).toHaveLength(2);
    const sent = await openAndDrain();
    expect(sent[0]).toMatchObject({ type: "Connect", connectionCount: 1, lastCloseReason: "ServerInactivity" });
  });

  it("reconnects with backoff after the server closes the socket", async () => {
    await openAndDrain();
    server.close();
    expect(client.connectionState().isWebSocketConnected).toBe(false);
    expect(server.sockets).toHaveLength(1);
    vi.advanceTimersByTime(20_000);
    expect(server.sockets).toHaveLength(2);
  });

  it("reconnects at once after a service restart (1012), however many retries came before", async () => {
    await openAndDrain();
    // A few failed attempts grow the backoff...
    for (let i = 0; i < 4; i++) {
      server.close(1006, "network");
      vi.advanceTimersByTime(20_000);
      await openAndDrain();
    }
    expect(server.sockets).toHaveLength(5);
    // ...but a server restarting (or handing over to a new process) is back right away: under 250 ms.
    server.close(1012, "service restart");
    vi.advanceTimersByTime(250);
    expect(server.sockets).toHaveLength(6);
  });

  it("drops a socket that never opens and retries", async () => {
    // The client is constructed in beforeEach; its socket sits in "connecting" (a black-holed connect).
    vi.advanceTimersByTime(CONNECT_TIMEOUT_MS - 1);
    expect(server.sockets).toHaveLength(1);
    expect(server.sockets[0]!.closedByClient).toBe(false);
    vi.advanceTimersByTime(1);
    expect(server.sockets[0]!.closedByClient).toBe(true);
    vi.advanceTimersByTime(20_000); // backoff
    expect(server.sockets).toHaveLength(2);
    const sent = await openAndDrain();
    expect(sent[0]).toMatchObject({ type: "Connect", connectionCount: 1, lastCloseReason: "ConnectTimeout" });
  });

  it("notifies connection state subscribers", async () => {
    const states: ConnectionState[] = [];
    client.subscribeToConnectionState((s) => states.push(s));
    await openAndDrain();
    expect(states.at(-1)?.isWebSocketConnected).toBe(true);
    expect(client.connectionState()).toBe(states.at(-1));
    void client.mutation(api.todos.add, { text: "x" }).catch(() => {});
    expect(client.connectionState().hasInflightRequests).toBe(true);
    expect(client.connectionState().inflightMutations).toBe(1);
  });
});

describe("lazy connection", () => {
  function lazyClient(lazy: FakeServer, options: Partial<RxFerrixClientOptions> = {}): RxFerrixClient {
    return new RxFerrixClient("http://localhost:3210", {
      webSocketConstructor: lazy.WebSocket,
      unsavedChangesWarning: false,
      ...options,
    });
  }

  it("opens no socket until the first subscription", async () => {
    const lazy = new FakeServer({ connect: "lazy" });
    const c = lazyClient(lazy);
    const watch = c.watchQuery(api.todos.count); // a watch alone (a render) sends nothing
    await flushMicrotasks();
    expect(lazy.sockets).toHaveLength(0);
    expect(c.connectionState()).toMatchObject({ isWebSocketConnected: false, hasEverConnected: false });
    watch.onUpdate(() => {});
    expect(lazy.sockets).toHaveLength(1);
    lazy.open();
    await flushMicrotasks();
    expect(lazy.drain().map((m) => m.type)).toEqual(["Connect", "ModifyQuerySet"]);
    c.close();
  });

  it("opens the socket for a mutation, an action, or a token to confirm, but not for no token", async () => {
    for (const start of [
      (c: RxFerrixClient) => void c.mutation(api.todos.add, { text: "x" }).catch(() => {}),
      (c: RxFerrixClient) => void c.action(api.ai.summarize, { text: "x" }).catch(() => {}),
    ]) {
      const lazy = new FakeServer({ connect: "lazy" });
      const c = lazyClient(lazy);
      start(c);
      expect(lazy.sockets).toHaveLength(1);
      c.close();
    }
    const lazy = new FakeServer({ connect: "lazy" });
    const anonymous = lazyClient(lazy);
    const onChange = vi.fn();
    anonymous.setAuth(async () => null, onChange);
    await flushMicrotasks();
    expect(lazy.sockets).toHaveLength(0);
    expect(onChange).toHaveBeenCalledWith(false);
    anonymous.close();

    const signedIn = lazyClient(lazy);
    signedIn.setAuth(async () => "tok", onChange);
    await flushMicrotasks();
    expect(lazy.sockets).toHaveLength(1);
    lazy.open();
    await flushMicrotasks();
    expect(lazy.drain()).toMatchObject([{ type: "Connect" }, { type: "Authenticate", token: "tok" }]);
    lazy.transition({ identity: 1, ts: 1 });
    expect(onChange).toHaveBeenLastCalledWith(true);
    signedIn.close();
  });

  it("connects in the constructor with connect: eager", () => {
    const lazy = new FakeServer({ connect: "lazy" });
    const c = lazyClient(lazy, { connect: "eager" });
    expect(lazy.sockets).toHaveLength(1);
    c.close();
  });

  it("can be created without a WebSocket (server-side rendering), and fails only when it needs one", async () => {
    vi.stubGlobal("WebSocket", undefined);
    try {
      const c = new RxFerrixClient("http://localhost:3210", { unsavedChangesWarning: false });
      const watch = c.watchQuery(api.todos.count);
      expect(watch.localQueryState()).toEqual({ status: "loading" });
      expect(() => watch.onUpdate(() => {})).toThrow(/no global WebSocket/);
      await expect(c.mutation(api.todos.add, { text: "x" })).rejects.toThrow(/no global WebSocket/);
      c.close();
      expect(() => new RxFerrixClient("http://localhost:3210", { connect: "eager" })).toThrow(/no global WebSocket/);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe("query set", () => {
  it("dedups identical queries (canonical args) and removes the query when the last watcher leaves", async () => {
    await openAndDrain();
    const a = client.watchQuery(api.todos.get, { id: "1" });
    const b = client.watchQuery(api.todos.get, { id: "1" });
    const unsubA = a.onUpdate(() => {});
    const unsubB = b.onUpdate(() => {});
    const unsubC = client
      .watchQuery(makeFunctionReference<"query", { x: number; y: { b: 1; a: 2 } }, unknown>("query", "m:q"), {
        y: { b: 1, a: 2 },
        x: 1,
      })
      .onUpdate(() => {});
    const unsubD = client
      .watchQuery(makeFunctionReference<"query", { x: number; y: { a: 2; b: 1 } }, unknown>("query", "m:q"), {
        x: 1,
        y: { a: 2, b: 1 },
      })
      .onUpdate(() => {});
    await flushMicrotasks();
    const [mqs] = server.drain();
    expect(mqs).toMatchObject({ type: "ModifyQuerySet", baseVersion: 0, newVersion: 1 });
    expect((mqs as Extract<ClientMessage, { type: "ModifyQuerySet" }>).modifications).toEqual([
      { type: "Add", queryId: 0, udfPath: "todos:get", args: { id: "1" } },
      { type: "Add", queryId: 1, udfPath: "m:q", args: { y: { b: 1, a: 2 }, x: 1 } },
    ]);

    unsubA();
    unsubC();
    await flushMicrotasks();
    expect(server.drain()).toEqual([]); // still watched by b and d

    unsubB();
    unsubB(); // idempotent
    await flushMicrotasks();
    expect(server.drain()).toEqual([
      { type: "ModifyQuerySet", baseVersion: 1, newVersion: 2, modifications: [{ type: "Remove", queryId: 0 }] },
    ]);

    // Re-watching after removal allocates a fresh queryId (ids are never reused).
    client.watchQuery(api.todos.get, { id: "1" }).onUpdate(() => {});
    unsubD();
    await flushMicrotasks();
    expect(server.drain()).toEqual([
      {
        type: "ModifyQuerySet",
        baseVersion: 2,
        newVersion: 3,
        // Removes first: the server caps what is live after each step.
        modifications: [
          { type: "Remove", queryId: 1 },
          { type: "Add", queryId: 2, udfPath: "todos:get", args: { id: "1" } },
        ],
      },
    ]);
  });

  it("batches all changes made in one tick into a single ModifyQuerySet", async () => {
    await openAndDrain();
    client.watchQuery(api.todos.list, {}).onUpdate(() => {});
    client.watchQuery(api.todos.count).onUpdate(() => {});
    client.watchQuery(api.todos.get, { id: "a" }).onUpdate(() => {});
    await flushMicrotasks();
    const msgs = server.drain();
    expect(msgs).toHaveLength(1);
    expect(msgs[0]).toMatchObject({ type: "ModifyQuerySet", baseVersion: 0, newVersion: 1 });
    expect((msgs[0] as Extract<ClientMessage, { type: "ModifyQuerySet" }>).modifications).toHaveLength(3);
  });

  it("sends nothing when a query is added and removed in the same tick", async () => {
    await openAndDrain();
    const unsub = client.watchQuery(api.todos.list, {}).onUpdate(() => {});
    unsub();
    await flushMicrotasks();
    expect(server.drain()).toEqual([]);
  });

  it("keeps the subscription when a watcher leaves and another arrives in the same tick", async () => {
    await openAndDrain();
    const unsub = client.watchQuery(api.todos.list, {}).onUpdate(() => {});
    await flushMicrotasks();
    server.drain();
    unsub();
    client.watchQuery(api.todos.list, {}).onUpdate(() => {});
    await flushMicrotasks();
    expect(server.drain()).toEqual([]);
  });
});

describe("transitions", () => {
  it("delivers results and applies multi-query transitions atomically", async () => {
    await openAndDrain();
    const list = client.watchQuery(api.todos.list, {});
    const count = client.watchQuery(api.todos.count);
    const seen: { list: unknown; count: unknown }[] = [];
    const onEither = () => seen.push({ list: list.localQueryResult(), count: count.localQueryResult() });
    list.onUpdate(onEither);
    count.onUpdate(onEither);
    await flushMicrotasks();
    expect(list.localQueryState()).toEqual({ status: "loading" });
    expect(list.localQueryResult()).toBeUndefined();

    server.transition({ querySet: 1, ts: 10 }, [
      { type: "QueryUpdated", queryId: 0, value: [], logLines: [] },
      { type: "QueryUpdated", queryId: 1, value: 0, logLines: [] },
    ]);
    // Every callback observes BOTH new values: no tearing.
    expect(seen).toEqual([
      { list: [], count: 0 },
      { list: [], count: 0 },
    ]);

    seen.length = 0;
    const todo = { _id: "t1", text: "a" };
    server.transition({ ts: 11 }, [
      { type: "QueryUpdated", queryId: 0, value: [todo], logLines: [] },
      { type: "QueryUpdated", queryId: 1, value: 1, logLines: [] },
    ]);
    expect(seen).toEqual([
      { list: [todo], count: 1 },
      { list: [todo], count: 1 },
    ]);
  });

  it("does not notify watchers when a query's value is unchanged", async () => {
    await openAndDrain();
    const watch = client.watchQuery(api.todos.count);
    const cb = vi.fn();
    watch.onUpdate(cb);
    await flushMicrotasks();
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { n: [1] } }]);
    expect(cb).toHaveBeenCalledTimes(1);
    const first = watch.localQueryState();
    server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 0, value: { n: [1] } }]);
    expect(cb).toHaveBeenCalledTimes(1);
    expect(watch.localQueryState()).toBe(first); // referentially stable snapshot
  });

  it("applies result diffs to the server's result", async () => {
    const watch = client.watchQuery(api.todos.list, {});
    const seen: unknown[] = [];
    watch.onUpdate(() => seen.push(watch.localQueryResult()));
    await openAndDrain();
    const a = { _id: "a", text: "first" };
    const b = { _id: "b", text: "second" };
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [a, b] }]);
    // A new todo at the top, and b's text changed.
    server.transition({ ts: 2 }, [
      { type: "QueryUpdated", queryId: 0, diff: { $a: [[{ _id: "c", text: "new" }], 1, { $p: { $o: { s: { text: "2nd" } } } }] } },
    ]);
    const result = watch.localQueryResult()!;
    expect(result).toEqual([{ _id: "c", text: "new" }, a, { _id: "b", text: "2nd" }]);
    expect(result[1]).toBe(seen[0] && (seen[0] as Todo[])[0]); // unchanged elements are reused, not copied
  });

  it("reconnects for full results when a diff doesn't fit", async () => {
    const watch = client.watchQuery(api.todos.count);
    watch.onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 3 }]);
    // An array diff for a number: the client's copy isn't what the server diffed against.
    server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 0, diff: { $a: [1] } }]);
    expect(watch.localQueryResult()).toBe(3); // nothing applied
    expect(server.sockets[0]!.closedByClient).toBe(true);
    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent[0]).toMatchObject({ type: "Connect", connectionCount: 1, lastCloseReason: "DiffMismatch" });
  });

  it("treats a startVersion mismatch as a protocol error and reconnects", async () => {
    const watch = client.watchQuery(api.todos.count);
    watch.onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 5 }, [{ type: "QueryUpdated", queryId: 0, value: 3 }]);
    expect(watch.localQueryResult()).toBe(3);

    // Server claims to start from a version the client is not at.
    server.push({
      type: "Transition",
      startVersion: { querySet: 7, identity: 0, ts: 5 },
      endVersion: { querySet: 7, identity: 0, ts: 6 },
      modifications: [{ type: "QueryUpdated", queryId: 0, value: 999 }],
    });
    expect(watch.localQueryResult()).toBe(3); // not applied
    expect(server.sockets[0]!.closedByClient).toBe(true);

    vi.advanceTimersByTime(20_000);
    expect(server.sockets).toHaveLength(2);
    const sent = await openAndDrain();
    expect(sent).toEqual([
      expect.objectContaining({ type: "Connect", connectionCount: 1, lastCloseReason: "TransitionVersionMismatch" }),
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [{ type: "Add", queryId: 0, udfPath: "todos:count", args: {} }],
      },
    ]);
    // Stale value stays visible until the new socket reports.
    expect(watch.localQueryResult()).toBe(3);
    server.transition({ querySet: 1, ts: 9 }, [{ type: "QueryUpdated", queryId: 0, value: 4 }]);
    expect(watch.localQueryResult()).toBe(4);
  });

  it("ignores results for queries removed while the transition was in flight", async () => {
    await openAndDrain();
    const unsub = client.watchQuery(api.todos.count).onUpdate(() => {});
    await flushMicrotasks();
    unsub();
    await flushMicrotasks();
    server.drain();
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 1 }]);
    server.transition({ querySet: 2 }, [{ type: "QueryRemoved", queryId: 0 }]);
    expect(client.watchQuery(api.todos.count).localQueryState()).toEqual({ status: "loading" });
  });
});

describe("mutations", () => {
  async function setup() {
    await openAndDrain();
    const watch = client.watchQuery(api.todos.list, {});
    const values: unknown[] = [];
    watch.onUpdate(() => values.push(watch.localQueryResult()));
    await flushMicrotasks();
    server.drain();
    server.transition({ querySet: 1, ts: 3 }, [{ type: "QueryUpdated", queryId: 0, value: [] }]);
    values.length = 0;
    return { watch, values };
  }

  it("resolves only after a transition with ts >= the mutation ts (response first)", async () => {
    await setup();
    const resolved = vi.fn();
    void client.mutation(api.todos.add, { text: "hi" }).then(resolved);
    expect(server.drain()).toEqual([{ type: "Mutation", requestId: 0, udfPath: "todos:add", args: { text: "hi" } }]);

    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "id1", ts: 5, logLines: [] });
    await flushMicrotasks();
    expect(resolved).not.toHaveBeenCalled();

    server.transition({ ts: 4 }); // older ts: still waiting
    await flushMicrotasks();
    expect(resolved).not.toHaveBeenCalled();

    server.transition({ ts: 5 }); // empty transition advancing ts is enough
    await flushMicrotasks();
    expect(resolved).toHaveBeenCalledWith("id1");
    expect(client.connectionState().hasInflightRequests).toBe(false);
  });

  it("resolves immediately when the transition arrived before the response", async () => {
    await setup();
    const resolved = vi.fn();
    void client.mutation(api.todos.add, { text: "hi" }).then(resolved);
    server.transition({ ts: 7 });
    await flushMicrotasks();
    expect(resolved).not.toHaveBeenCalled();
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "id1", ts: 6, logLines: [] });
    await flushMicrotasks();
    expect(resolved).toHaveBeenCalledWith("id1");
  });

  it("rejects failures immediately with RxFerrixError carrying errorData", async () => {
    await setup();
    const p = client.mutation(api.todos.add, { text: "" });
    server.push({
      type: "MutationResponse",
      requestId: 0,
      success: false,
      errorMessage: "text must not be empty",
      errorData: { code: "EMPTY_TEXT", data: { field: "text" } },
      logLines: [],
    });
    const err = await p.catch((e: unknown) => e);
    expect(err).toBeInstanceOf(RxFerrixError);
    expect(err).toMatchObject({ message: "text must not be empty", code: "EMPTY_TEXT", data: { field: "text" } });
  });

  it("applies an optimistic update and swaps it for server data without flickering back", async () => {
    const { watch, values } = await setup();
    const p = client.mutation(
      api.todos.add,
      { text: "hi" },
      {
        optimisticUpdate: (store, args) => {
          const cur = store.getQuery(api.todos.list, {});
          if (cur) store.setQuery(api.todos.list, {}, [...cur, { _id: "optimistic" as Id<"todos">, text: args.text }]);
        },
      },
    );
    expect(watch.localQueryResult()).toEqual([{ _id: "optimistic", text: "hi" }]);

    // An unrelated transition (ts below the mutation's) re-applies the optimistic update over new server data.
    server.transition({ ts: 4 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "other", text: "o" }] }]);
    expect(watch.localQueryResult()).toEqual([
      { _id: "other", text: "o" },
      { _id: "optimistic", text: "hi" },
    ]);

    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "real", ts: 5, logLines: [] });
    expect(watch.localQueryResult()).toEqual([
      { _id: "other", text: "o" },
      { _id: "optimistic", text: "hi" },
    ]);
    server.transition({ ts: 5 }, [
      {
        type: "QueryUpdated",
        queryId: 0,
        value: [
          { _id: "other", text: "o" },
          { _id: "real", text: "hi" },
        ],
      },
    ]);
    await expect(p).resolves.toBe("real");
    expect(values).toEqual([
      [{ _id: "optimistic", text: "hi" }],
      [
        { _id: "other", text: "o" },
        { _id: "optimistic", text: "hi" },
      ],
      [
        { _id: "other", text: "o" },
        { _id: "real", text: "hi" },
      ],
    ]);
  });

  it("rolls back an optimistic update when the mutation fails", async () => {
    const { watch, values } = await setup();
    const p = client.mutation(
      api.todos.add,
      { text: "hi" },
      { optimisticUpdate: (store) => store.setQuery(api.todos.list, {}, [{ _id: "o" as Id<"todos">, text: "hi" }]) },
    );
    expect(watch.localQueryResult()).toHaveLength(1);
    server.push({ type: "MutationResponse", requestId: 0, success: false, errorMessage: "nope", errorData: null });
    expect(watch.localQueryResult()).toEqual([]);
    await expect(p).rejects.toMatchObject({ message: "nope", code: undefined });
    expect(values).toEqual([[{ _id: "o", text: "hi" }], []]);
  });

  it("layers several optimistic updates in order", async () => {
    const { watch } = await setup();
    const append = (text: string) => ({
      optimisticUpdate: (store: import("../src/index.js").OptimisticLocalStore) => {
        const cur = store.getQuery(api.todos.list, {}) ?? [];
        store.setQuery(api.todos.list, {}, [...cur, { _id: text as Id<"todos">, text }]);
      },
    });
    const p1 = client.mutation(api.todos.add, { text: "a" }, append("a"));
    const p2 = client.mutation(api.todos.add, { text: "b" }, append("b"));
    expect(watch.localQueryResult()?.map((t) => t.text)).toEqual(["a", "b"]);
    server.push({ type: "MutationResponse", requestId: 1, success: false, errorMessage: "x", errorData: null });
    expect(watch.localQueryResult()?.map((t) => t.text)).toEqual(["a"]);
    await expect(p2).rejects.toBeInstanceOf(RxFerrixError);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "a1", ts: 4 });
    server.transition({ ts: 4 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "a1", text: "a" }] }]);
    await expect(p1).resolves.toBe("a1");
    expect(watch.localQueryResult()).toEqual([{ _id: "a1", text: "a" }]);
  });

  it("rejects arguments that can't be serialized without touching the socket", async () => {
    await setup();
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    await expect(client.mutation(api.todos.add, { text: cyclic as unknown as string })).rejects.toMatchObject({
      code: "invalid_args",
    });
    await expect(client.action(api.ai.summarize, { text: 1n as unknown as string })).rejects.toMatchObject({
      code: "invalid_args",
    });
    expect(server.drain()).toEqual([]);
    expect(server.sockets).toHaveLength(1);
    // Later mutations are not stuck behind the bad one.
    const p = client.mutation(api.todos.add, { text: "fine" });
    await flushMicrotasks();
    expect(server.drain()).toMatchObject([{ type: "Mutation", requestId: 0, udfPath: "todos:add" }]);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "t1", ts: 4 });
    server.transition({ querySet: 1, ts: 4 });
    await expect(p).resolves.toBe("t1");
  });

  it("getAllQueries lists every query of a function", async () => {
    await openAndDrain();
    client.watchQuery(api.todos.get, { id: "1" }).onUpdate(() => {});
    client.watchQuery(api.todos.get, { id: "2" }).onUpdate(() => {});
    await flushMicrotasks();
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: 0, value: { _id: "1", text: "one" } },
      { type: "QueryUpdated", queryId: 1, value: null },
    ]);
    let all: unknown;
    void client
      .mutation(api.todos.add, { text: "x" }, { optimisticUpdate: (store) => (all = store.getAllQueries(api.todos.get)) })
      .catch(() => {});
    expect(all).toEqual([
      { args: { id: "1" }, value: { _id: "1", text: "one" } },
      { args: { id: "2" }, value: null },
    ]);
  });
});

describe("arguments", () => {
  it("keeps a copy of mutation and action args: changing the caller's object afterwards changes nothing", async () => {
    // E.g. `send(form); form.text = ""` with a Svelte `$state` proxy.
    await openAndDrain();
    const watch = client.watchQuery(api.todos.list, {});
    watch.onUpdate(() => {});
    await flushMicrotasks();
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [] }]);
    server.drain();
    server.close(1006, "network"); // queued while disconnected, sent on the next socket

    const form = { text: "hello" };
    const seen: string[] = [];
    void client
      .mutation(api.todos.add, form, {
        optimisticUpdate: (store, args) => {
          seen.push(args.text);
          expect(Object.isFrozen(args)).toBe(true);
          store.setQuery(api.todos.list, {}, [{ _id: "tmp" as Id<"todos">, text: args.text }]);
        },
      })
      .catch(() => {});
    const action = { text: "summarize me" };
    void client.action(api.ai.summarize, action).catch(() => {});
    form.text = "";
    action.text = "";
    expect(Object.isFrozen(form)).toBe(false); // the caller's object is left alone

    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent.filter((m) => m.type === "Mutation" || m.type === "Action")).toMatchObject([
      { type: "Mutation", args: { text: "hello" } },
      { type: "Action", args: { text: "summarize me" } },
    ]);
    // Replayed on the new socket's results: still the args as they were when the mutation was called.
    server.transition({ querySet: 1, ts: 2 }, [{ type: "QueryUpdated", queryId: 0, value: [] }]);
    expect(seen.every((t) => t === "hello")).toBe(true);
    expect(watch.localQueryResult()).toEqual([{ _id: "tmp", text: "hello" }]);
  });

  it("keeps a copy of query args, for the subscription and for every re-add", async () => {
    const args: { done: boolean | null } = { done: false };
    const watch = client.watchQuery(api.todos.list, args);
    args.done = true; // between creating the watch (a render) and subscribing (an effect)
    watch.onUpdate(() => {});
    const sent = await openAndDrain();
    expect(sent[1]).toMatchObject({ modifications: [{ type: "Add", args: { done: false } }] });
    args.done = null;
    server.close(1006, "network");
    vi.advanceTimersByTime(20_000);
    const resent = await openAndDrain();
    expect(resent[1]).toMatchObject({ modifications: [{ type: "Add", args: { done: false } }] });
    expect(Object.isFrozen(args)).toBe(false);
  });
});

describe("actions", () => {
  it("resolves on ActionResponse and maps errors", async () => {
    await openAndDrain();
    const ok = client.action(api.ai.summarize, { text: "t" });
    const bad = client.action(api.ai.summarize, { text: "u" });
    expect(server.drain()).toEqual([
      { type: "Action", requestId: 0, udfPath: "ai:summarize", args: { text: "t" } },
      { type: "Action", requestId: 1, udfPath: "ai:summarize", args: { text: "u" } },
    ]);
    server.push({ type: "ActionResponse", requestId: 0, success: true, result: "sum", logLines: [] });
    server.push({
      type: "ActionResponse",
      requestId: 1,
      success: false,
      errorMessage: "quota",
      errorData: { code: "RATE_LIMITED", data: 3 },
      logLines: [],
    });
    await expect(ok).resolves.toBe("sum");
    await expect(bad).rejects.toMatchObject({ code: "RATE_LIMITED", data: 3, message: "quota" });
  });
});

describe("reconnect", () => {
  /** What the `Add`s sent on the current socket say the client has. */
  const have = () => server.sentOfType("ModifyQuerySet").flatMap((m) => m.modifications.map((a) => a.type === "Add" && a.have));
  const reopen = async () => {
    server.close(1012, "service restart");
    vi.advanceTimersByTime(20_000);
    server.open();
    await flushMicrotasks();
  };

  it("keeps results that the server says haven't changed", async () => {
    const watch = client.watchQuery(api.todos.list, {});
    const updated = vi.fn();
    watch.onUpdate(updated);
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    const [a, b, c] = ["a", "b", "c"].map((id) => ({ _id: id, text: id }));
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: 0, value: [a], hash: "h1" },
      { type: "QueryUpdated", queryId: 1, value: 1 },
    ]);
    server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 0, diff: { $a: [1, [b]] }, hash: "h2" }]);
    const before = watch.localQueryResult();
    expect(before).toEqual([a, b]);
    updated.mockClear();

    await reopen();
    expect(have()).toEqual(["h2", undefined]);
    server.transition({ querySet: 1, ts: 3 }, [
      { type: "QueryUpdated", queryId: 0, unchanged: true },
      { type: "QueryUpdated", queryId: 1, value: 2 },
    ]);
    expect(watch.localQueryResult()).toBe(before);
    expect(updated).not.toHaveBeenCalled();

    // Again, without an update in between; and what follows is a change to the result kept.
    await reopen();
    expect(have()).toEqual(["h2", undefined]);
    server.transition({ querySet: 1, ts: 3 }, [{ type: "QueryUpdated", queryId: 0, unchanged: true }]);
    server.transition({ ts: 4 }, [{ type: "QueryUpdated", queryId: 0, diff: { $a: [2, [c]] }, hash: "h3" }]);
    expect(watch.localQueryResult()).toEqual([a, b, c]);
    await reopen();
    expect(have()).toEqual(["h3", undefined]);
  });

  it("forgets the hash of a result that failed, or that came without one", async () => {
    client.watchQuery(api.todos.list, {}).onUpdate(() => {});
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: 0, value: [], hash: "h1" },
      { type: "QueryUpdated", queryId: 1, value: 1, hash: "h2" },
    ]);
    server.transition({ ts: 2 }, [
      { type: "QueryFailed", queryId: 0, errorMessage: "no" },
      // An older server, after a rollback.
      { type: "QueryUpdated", queryId: 1, value: 2 },
    ]);
    await reopen();
    expect(have()).toEqual([undefined, undefined]);
  });

  it("asks for whole results after one that doesn't fit what it has", async () => {
    const watch = client.watchQuery(api.todos.list, {});
    watch.onUpdate(() => {});
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [], hash: "h1" }]);
    // Nothing is held for the count that could be unchanged.
    server.transition({ ts: 2 }, [
      { type: "QueryUpdated", queryId: 0, value: [{ _id: "a", text: "a" }], hash: "h2" },
      { type: "QueryUpdated", queryId: 1, unchanged: true },
    ]);
    expect(watch.localQueryResult()).toEqual([]);
    expect(server.sockets[0]!.closedByClient).toBe(true);
    vi.advanceTimersByTime(20_000);
    server.open();
    await flushMicrotasks();
    expect(have()).toEqual([undefined, undefined]);
  });

  it("re-adds live queries, resends unacknowledged mutations and rejects in-flight actions", async () => {
    const watch = client.watchQuery(api.todos.list, {});
    watch.onUpdate(() => {});
    client.watchQuery(api.todos.count).onUpdate(() => {});
    const dropped = client.watchQuery(api.todos.get, { id: "x" }).onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 2 }, [
      { type: "QueryUpdated", queryId: 0, value: [] },
      { type: "QueryUpdated", queryId: 1, value: 0 },
      { type: "QueryUpdated", queryId: 2, value: null },
    ]);
    dropped();
    await flushMicrotasks();

    const acked = vi.fn();
    const m1 = client.mutation(api.todos.add, { text: "acked" }).then(acked);
    const m2 = client.mutation(api.todos.add, { text: "unacked" });
    const a = client.action(api.ai.summarize, { text: "t" });
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r0", ts: 3 });
    server.drain();

    server.close(1006, "network");
    const actionError = await a.catch((e: unknown) => e);
    expect(actionError).toBeInstanceOf(RxFerrixError);
    expect((actionError as RxFerrixError).code).toBe(CONNECTION_LOST);

    // Calls made while disconnected are queued.
    const a2 = client.action(api.ai.summarize, { text: "later" });

    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent).toEqual([
      {
        type: "Connect",
        sessionId: client.sessionId,
        connectionCount: 1,
        lastCloseReason: "1006: network",
        clientVersion: CLIENT_VERSION,
        features: ["diffs", "hashes"],
      },
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [
          { type: "Add", queryId: 0, udfPath: "todos:list", args: {} },
          { type: "Add", queryId: 1, udfPath: "todos:count", args: {} },
        ],
      },
      { type: "Mutation", requestId: 1, udfPath: "todos:add", args: { text: "unacked" } },
      { type: "Action", requestId: 3, udfPath: "ai:summarize", args: { text: "later" } },
    ]);

    // The acked mutation (ts 3) waits for the new socket's queries to be at ts >= 3.
    await flushMicrotasks();
    expect(acked).not.toHaveBeenCalled();
    server.transition({ querySet: 1, ts: 4 }, [
      { type: "QueryUpdated", queryId: 0, value: [{ _id: "r0", text: "acked" }] },
      { type: "QueryUpdated", queryId: 1, value: 1 },
    ]);
    await m1;
    expect(acked).toHaveBeenCalledWith("r0");
    expect(watch.localQueryResult()).toEqual([{ _id: "r0", text: "acked" }]);

    server.push({ type: "MutationResponse", requestId: 1, success: true, result: "r1", ts: 5 });
    server.transition({ ts: 5 });
    await expect(m2).resolves.toBe("r1");
    server.push({ type: "ActionResponse", requestId: 3, success: true, result: "ok" });
    await expect(a2).resolves.toBe("ok");
  });

  it("does not complete a mutation on an identity-only transition when the socket opened with an expired token", async () => {
    const jwt = (exp: number) => `h.${btoa(JSON.stringify({ exp })).replace(/=+$/, "")}.s`;
    let token = jwt(Math.floor(Date.now() / 1000) + 30);
    client.setAuth(async () => token);
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, identity: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 0 }]);
    const done = vi.fn();
    void client.mutation(api.todos.add, { text: "x" }).then(done);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r", ts: 2 });
    server.close();
    // The token expires while the socket is down and no timer runs (a laptop asleep: the clock jumps, the refresh
    // timer hasn't fired): the new socket's sends wait for a fresh token, so nothing is re-added when it opens.
    vi.setSystemTime(Date.now() + 120_000);
    token = jwt(Math.floor(Date.now() / 1000) + 600);
    vi.advanceTimersByTime(1_000);
    const sent = await openAndDrain();
    expect(sent.filter((m) => m.type === "ModifyQuerySet").length).toBe(1);
    const identity = sent.filter((m) => m.type === "Authenticate").length;
    expect(identity).toBeGreaterThan(0);
    server.transition({ identity, ts: 2 }); // Authenticate processed; the query set is not re-added yet
    await flushMicrotasks();
    expect(done).not.toHaveBeenCalled();
    server.transition({ querySet: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 1 }]);
    await flushMicrotasks();
    expect(done).toHaveBeenCalledWith("r");
  });

  it("settles a mutation completed on the last socket when the new one opens with an expired token and nothing is watched", async () => {
    const jwt = (exp: number) => `h.${btoa(JSON.stringify({ exp })).replace(/=+$/, "")}.s`;
    let token = jwt(Math.floor(Date.now() / 1000) + 30);
    client.setAuth(async () => token);
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });
    const done = vi.fn();
    void client.mutation(api.todos.add, { text: "x" }).then(done);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r", ts: 2 });
    server.close();
    vi.setSystemTime(Date.now() + 120_000);
    token = jwt(Math.floor(Date.now() / 1000) + 600);
    vi.advanceTimersByTime(1_000);
    // Held back for the fresh token, then: Authenticate and nothing else. Nothing is watched, so nothing shown can be
    // behind the mutation: it is done once the socket's sends go out.
    const sent = await openAndDrain();
    expect(sent.some((m) => m.type === "ModifyQuerySet")).toBe(false);
    expect(sent.some((m) => m.type === "Authenticate")).toBe(true);
    await flushMicrotasks();
    expect(done).toHaveBeenCalledWith("r");
  });

  it("does not complete a mutation on an identity-only transition while resyncing", async () => {
    client.setAuth(async () => "tok");
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, identity: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 0 }]);
    const done = vi.fn();
    void client.mutation(api.todos.add, { text: "x" }).then(done);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r", ts: 2 });
    server.close();
    vi.advanceTimersByTime(20_000);
    await openAndDrain();
    server.transition({ identity: 1, ts: 2 }); // Authenticate processed; the query set is not re-added yet
    await flushMicrotasks();
    expect(done).not.toHaveBeenCalled();
    server.transition({ querySet: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 1 }]);
    await flushMicrotasks();
    expect(done).toHaveBeenCalledWith("r");
  });
});

describe("errors", () => {
  it("maps QueryFailed errorData.code onto RxFerrixError.code", async () => {
    const watch = client.watchQuery(api.todos.get, { id: "zzz" });
    watch.onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 1 }, [
      {
        type: "QueryFailed",
        queryId: 0,
        errorMessage: "todo not found",
        errorData: { code: "NOT_FOUND", data: { id: "zzz" } },
        logLines: [],
      },
    ]);
    const state = watch.localQueryState();
    expect(state.status).toBe("error");
    expect(() => watch.localQueryResult()).toThrow(RxFerrixError);
    try {
      watch.localQueryResult();
    } catch (e) {
      expect(e).toMatchObject({ code: "NOT_FOUND", data: { id: "zzz" }, message: "todo not found" });
    }

    // A later success replaces the error (the subscription stays alive).
    server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "zzz", text: "" } }]);
    expect(watch.localQueryResult()).toEqual({ _id: "zzz", text: "" });
  });

  it("uses a plain errorMessage when errorData is null", async () => {
    const watch = client.watchQuery(api.todos.count);
    watch.onUpdate(() => {});
    await openAndDrain();
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryFailed", queryId: 0, errorMessage: "Server Error", errorData: null },
    ]);
    const s = watch.localQueryState();
    expect(s.status === "error" && s.error.code).toBe(undefined);
    expect(s.status === "error" && s.error.message).toBe("Server Error");
  });

  it("reconnects on FatalError", async () => {
    await openAndDrain();
    server.push({ type: "FatalError", error: "boom" });
    expect(server.sockets[0]!.closedByClient).toBe(true);
    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent[0]).toMatchObject({ type: "Connect", lastCloseReason: "FatalError: boom" });
  });

  it("waits longer after each FatalError in a row, whatever the server says in between", async () => {
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await openAndDrain();
    // What the server refuses is sent again on every socket: each socket looks healthy (a Transition) and then
    // ends the same way. Without a growing delay that is several reconnects a second, for as long as it lasts.
    const delays: number[] = [];
    for (let round = 0; round < 6; round++) {
      server.transition({ querySet: 1, ts: round + 1 }, [{ type: "QueryUpdated", queryId: 0, value: round }]);
      const sockets = server.sockets.length;
      server.push({ type: "FatalError", error: "messages may be at most 2 MiB" });
      let waited = 0;
      while (server.sockets.length === sockets && waited < 60_000) {
        vi.advanceTimersByTime(50);
        waited += 50;
      }
      delays.push(waited);
      await openAndDrain();
    }
    expect(delays[5]!).toBeGreaterThanOrEqual(2_000);
    expect(delays[5]!).toBeGreaterThan(delays[0]! * 4);
    // A minute without one (the server pings meanwhile): the streak is over.
    server.transition({ querySet: 1, ts: 10 }, [{ type: "QueryUpdated", queryId: 0, value: 9 }]);
    for (let waited = 0; waited < 61_000; waited += 10_000) {
      vi.advanceTimersByTime(10_000);
      server.push({ type: "Ping" });
    }
    const sockets = server.sockets.length;
    server.push({ type: "FatalError", error: "once" });
    vi.advanceTimersByTime(300);
    expect(server.sockets.length).toBe(sockets + 1);
  });

  it("refuses arguments no message can carry, before anything is queued", async () => {
    await openAndDrain();
    const huge = "x".repeat(2 * 1024 * 1024);
    await expect(client.mutation(api.todos.add, { text: huge })).rejects.toMatchObject({ code: "args_too_large" });
    await expect(client.action(api.ai.summarize, { text: huge })).rejects.toMatchObject({ code: "args_too_large" });
    expect(() => client.watchQuery(api.todos.get, { id: huge }).onUpdate(() => {})).toThrow(/too large/);
    // Three bytes a character: over the limit at a third of its length.
    const wide = "\u20ac".repeat(800_000);
    await expect(client.mutation(api.todos.add, { text: wide })).rejects.toMatchObject({ code: "args_too_large" });
    await flushMicrotasks();
    expect(server.drain()).toEqual([]);
    // Just under it goes out.
    void client.mutation(api.todos.add, { text: "x".repeat(2 * 1024 * 1024 - 4096) }).catch(() => {});
    expect(server.drain().map((m) => m.type)).toEqual(["Mutation"]);
  });

  it("accepts arguments right up to what a message carries", async () => {
    await openAndDrain();
    // {"text":"xxx…"} is 11 characters around the text; a kibibyte and the path's length are kept for the envelope.
    const room = 2 * 1024 * 1024 - 1024 - "todos:add".length;
    void client.mutation(api.todos.add, { text: "x".repeat(room - 11) }).catch(() => {});
    const sent = server.drain();
    expect(sent.map((m) => m.type)).toEqual(["Mutation"]);
    expect(JSON.stringify(sent[0]).length).toBeLessThanOrEqual(2 * 1024 * 1024);
    await expect(client.mutation(api.todos.add, { text: "x".repeat(room - 10) })).rejects.toMatchObject({
      code: "args_too_large",
    });
  });

  it("refuses the query that takes the watched arguments past the server's cap", async () => {
    await openAndDrain();
    const megabyte = "m".repeat(1024 * 1024);
    const unwatch: (() => void)[] = [];
    // Seven megabytes and a bit are fine; the eighth would be the server's FatalError on this and every later socket.
    for (let i = 0; i < 7; i++) unwatch.push(client.watchQuery(api.todos.get, { id: `${i}${megabyte}` }).onUpdate(() => {}));
    await flushMicrotasks();
    expect(() => client.watchQuery(api.todos.get, { id: `7${megabyte}` }).onUpdate(() => {})).toThrow(/at most 8 MiB/);
    server.drain();
    // A watcher more on one of them costs nothing, and room made is room.
    client.watchQuery(api.todos.get, { id: `0${megabyte}` }).onUpdate(() => {});
    unwatch[1]!();
    client.watchQuery(api.todos.get, { id: `7${megabyte}` }).onUpdate(() => {});
    await flushMicrotasks();
    // And what replaces a query goes out after what it replaces.
    const modifications = server.drain().flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []));
    const kinds = modifications.map((m) => m.type);
    expect(kinds.lastIndexOf("Remove")).toBeGreaterThan(-1);
    expect(kinds.indexOf("Remove")).toBeLessThan(kinds.lastIndexOf("Add"));
  });

  it("re-adds a large query set in several messages, each under the limit", async () => {
    // 2.5 MiB of arguments in all: fine for the server one query at a time, too much for one message.
    const padding = "p".repeat(100_000);
    for (let i = 0; i < 25; i++) client.watchQuery(api.todos.get, { id: `${i}-${padding}` }).onUpdate(() => {});
    const sent = (await openAndDrain()).filter((m) => m.type === "ModifyQuerySet");
    expect(sent.length).toBeGreaterThan(1);
    let version = 0;
    let adds = 0;
    for (const message of sent) {
      if (message.type !== "ModifyQuerySet") continue;
      expect(message.baseVersion).toBe(version);
      expect(message.newVersion).toBe(version + 1);
      version = message.newVersion;
      adds += message.modifications.length;
      expect(JSON.stringify(message).length).toBeLessThan(1024 * 1024);
    }
    expect(adds).toBe(25);
    // A mutation completed meanwhile waits for the last of them, not the first.
    const done = vi.fn();
    void client.mutation(api.todos.add, { text: "x" }).then(done);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r", ts: 2 });
    server.close();
    vi.advanceTimersByTime(20_000);
    const again = (await openAndDrain()).filter((m) => m.type === "ModifyQuerySet");
    expect(again.length).toBe(sent.length);
    server.transition({ querySet: 1, ts: 2 });
    await flushMicrotasks();
    expect(done).not.toHaveBeenCalled();
    server.transition({ querySet: again.length, ts: 2 });
    await flushMicrotasks();
    expect(done).toHaveBeenCalledWith("r");
  });

  it("settles a mutation that completed on the last socket when nothing is watched", async () => {
    await openAndDrain();
    const done = vi.fn();
    void client.mutation(api.todos.add, { text: "x" }).then(done);
    // The answer arrived, the Transition that covers it did not.
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "r", ts: 2 });
    await flushMicrotasks();
    expect(done).not.toHaveBeenCalled();
    server.close();
    vi.advanceTimersByTime(20_000);
    // The new socket has nothing to say (no queries, no identity): the mutation would wait for ever.
    expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect"]);
    await flushMicrotasks();
    expect(done).toHaveBeenCalledWith("r");
  });
});

describe("auth", () => {
  it("sends Authenticate before the query set and re-sends it on reconnect", async () => {
    const onChange = vi.fn();
    const fetchToken = vi.fn(async () => "tok-1");
    client.setAuth(fetchToken, onChange);
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await flushMicrotasks();
    const sent = await openAndDrain();
    expect(sent.map((m) => m.type)).toEqual(["Connect", "Authenticate", "ModifyQuerySet"]);
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: "tok-1" });
    expect(fetchToken).toHaveBeenCalledWith({ forceRefresh: false });

    expect(onChange).not.toHaveBeenCalled();
    server.transition({ querySet: 1, identity: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 1 }]);
    expect(onChange).toHaveBeenCalledWith(true);
    expect(client.connectionState().isAuthenticated).toBe(true);

    server.close();
    vi.advanceTimersByTime(20_000);
    const resent = await openAndDrain();
    expect(resent.map((m) => m.type)).toEqual(["Connect", "Authenticate", "ModifyQuerySet"]);
    expect(resent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: "tok-1" });

    client.clearAuth();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 1, token: null }]);
    expect(onChange).toHaveBeenLastCalledWith(false);
  });

  it("holds back subscriptions while the first token is fetched", async () => {
    let release!: (t: string) => void;
    client.setAuth(() => new Promise<string>((r) => (release = r)));
    client.watchQuery(api.todos.count).onUpdate(() => {});
    server.open();
    await flushMicrotasks();
    expect(server.drain().map((m) => m.type)).toEqual(["Connect"]);
    release("tok");
    await flushMicrotasks();
    expect(server.drain()).toEqual([
      { type: "Authenticate", baseVersion: 0, token: "tok" },
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [{ type: "Add", queryId: 0, udfPath: "todos:count", args: {} }],
      },
    ]);
  });

  it("works with an external provider's token getter (Clerk, Auth0, Supabase)", async () => {
    // e.g. client.setAuth(({ forceRefresh }) => clerk.session.getToken({ skipCache: forceRefresh }))
    const b64 = (o: unknown) => btoa(JSON.stringify(o)).replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
    const issued: string[] = [];
    let signedIn = true;
    const getToken = vi.fn(async ({ forceRefresh }: { forceRefresh: boolean }) => {
      if (!signedIn) return null;
      const exp = Math.floor(Date.now() / 1000) + 60; // short-lived, as Clerk's are
      const token = `${b64({ alg: "RS256", kid: "k1" })}.${b64({ iss: "https://clerk.example.com", sub: "user_1", exp })}.sig${forceRefresh ? "!" : ""}`;
      issued.push(token);
      return token;
    });
    const onChange = vi.fn();
    client.setAuth(getToken, onChange);
    await flushMicrotasks();
    const sent = await openAndDrain();
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: issued[0] });
    server.transition({ identity: 1, ts: 1 });
    expect(onChange).toHaveBeenLastCalledWith(true);

    // Refreshed 30s before `exp` with forceRefresh, and sent on the same socket (kept alive by the server's pings).
    vi.advanceTimersByTime(15_000);
    server.push({ type: "Ping" });
    vi.advanceTimersByTime(15_000);
    await flushMicrotasks();
    expect(getToken).toHaveBeenLastCalledWith({ forceRefresh: true });
    expect(server.drain().filter((m) => m.type !== "Pong")).toEqual([{ type: "Authenticate", baseVersion: 1, token: issued[1] }]);
    server.transition({ identity: 2, ts: 1 });

    // The user is deleted (or signs out at the provider): AuthError, the getter has nothing more, anonymous again.
    signedIn = false;
    server.push({ type: "AuthError", error: "session has ended" });
    await flushMicrotasks();
    expect(getToken).toHaveBeenLastCalledWith({ forceRefresh: true });
    expect(onChange).toHaveBeenLastCalledWith(false);
    expect(client.connectionState().isAuthenticated).toBe(false);
    vi.advanceTimersByTime(20_000);
    const after = await openAndDrain();
    expect(after.map((m) => m.type)).toEqual(["Connect"]);
  });

  it("refetches with forceRefresh after an AuthError", async () => {
    const tokens = ["bad", "good"];
    const fetchToken = vi.fn(async () => tokens.shift() ?? null);
    const onChange = vi.fn();
    client.setAuth(fetchToken, onChange);
    await flushMicrotasks();
    await openAndDrain();
    server.push({ type: "AuthError", error: "expired" });
    await flushMicrotasks();
    expect(fetchToken).toHaveBeenLastCalledWith({ forceRefresh: true });
    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: "good" });
    server.transition({ identity: 1, ts: 1 });
    expect(onChange).toHaveBeenCalledWith(true);
  });

  it("retries a failed token fetch with backoff instead of signing the user out", async () => {
    // The server is unreachable at page load: the stored session is likely still valid.
    let reachable = false;
    const fetchToken = vi.fn(async () => {
      if (!reachable) throw new RxFerrixError("offline", { code: "network_error" });
      return "tok";
    });
    const onChange = vi.fn();
    client.setAuth(fetchToken, onChange);
    client.watchQuery(api.todos.count).onUpdate(() => {});
    await flushMicrotasks();
    expect(onChange).not.toHaveBeenCalled();
    // Sends go through meanwhile (anonymously), so the app isn't frozen while offline.
    const sent = await openAndDrain();
    expect(sent.map((m) => m.type)).toEqual(["Connect", "ModifyQuerySet"]);
    // The socket opening is a reason to try again now; from then on it's the backoff.
    expect(fetchToken).toHaveBeenCalledTimes(2);

    vi.advanceTimersByTime(3_999);
    await flushMicrotasks();
    expect(fetchToken).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1);
    await flushMicrotasks();
    expect(fetchToken).toHaveBeenCalledTimes(3);
    expect(onChange).not.toHaveBeenCalled();

    reachable = true;
    vi.advanceTimersByTime(8_000);
    await flushMicrotasks();
    expect(fetchToken).toHaveBeenCalledTimes(4);
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: "tok" }]);
    server.transition({ identity: 1, ts: 1 });
    expect(onChange).toHaveBeenCalledWith(true);
  });

  describe("a token that expired while offline", () => {
    let mode: "ok" | "fail" | "hang";
    let failHanging: () => void;
    const offline = () => new RxFerrixError("offline", { code: "network_error" });
    const fetchToken = vi.fn(async () => {
      if (mode === "fail") throw offline();
      if (mode === "hang") await new Promise<void>((_, reject) => (failHanging = () => reject(offline())));
      return `h.${btoa(JSON.stringify({ exp: Math.floor(Date.now() / 1000) + 10 })).replace(/=+$/, "")}.s`;
    });

    /** Authenticated with a token good for 10s, then 12s without a network (fetches fail at 5, 7 and 11s). */
    async function expireOffline(options: { closeSocket: boolean }): Promise<void> {
      mode = "ok";
      fetchToken.mockClear();
      client.setAuth(fetchToken);
      client.watchQuery(api.todos.count).onUpdate(() => {});
      await flushMicrotasks();
      await openAndDrain();
      server.transition({ querySet: 1, identity: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 0 }]);
      mode = "fail";
      if (options.closeSocket) server.close();
      await vi.advanceTimersByTimeAsync(12_000);
      expect(fetchToken).toHaveBeenCalledTimes(4); // the next one is due at 19s
    }

    it("is fetched when a socket opens, once per socket, and else with the backoff", async () => {
      await expireOffline({ closeSocket: true });
      // The network is back, the token endpoint isn't.
      expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect"]);
      expect(fetchToken).toHaveBeenCalledTimes(5);
      await vi.advanceTimersByTimeAsync(15_999); // the fourth failure in a row: 16s
      expect(fetchToken).toHaveBeenCalledTimes(5);
      await vi.advanceTimersByTimeAsync(1);
      expect(fetchToken).toHaveBeenCalledTimes(6);
      expect(server.drain()).toEqual([]);

      mode = "ok";
      server.close();
      await vi.advanceTimersByTimeAsync(1_000);
      expect(fetchToken).toHaveBeenCalledTimes(6);
      expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect", "Authenticate", "ModifyQuerySet"]);
      expect(fetchToken).toHaveBeenCalledTimes(7);
    });

    it("is fetched again at once when the fetch that was out as the socket opened fails", async () => {
      await expireOffline({ closeSocket: true });
      mode = "hang";
      await vi.advanceTimersByTimeAsync(7_000);
      expect(fetchToken).toHaveBeenCalledTimes(5);
      expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect"]);
      expect(fetchToken).toHaveBeenCalledTimes(5); // never two at once
      mode = "ok";
      failHanging();
      await flushMicrotasks();
      await vi.advanceTimersByTimeAsync(1);
      expect(fetchToken).toHaveBeenCalledTimes(6);
      expect(server.drain().map((m) => m.type)).toEqual(["Authenticate", "ModifyQuerySet"]);
    });

    it("is fetched when the browser is back online with the socket still open", async () => {
      const listeners = new Map<string, () => void>();
      vi.stubGlobal("addEventListener", (type: string, l: () => void) => listeners.set(type, l));
      vi.stubGlobal("removeEventListener", () => {});
      try {
        client.close();
        client = newClient();
        await expireOffline({ closeSocket: false });
        mode = "ok";
        listeners.get("online")!();
        await flushMicrotasks();
        expect(fetchToken).toHaveBeenCalledTimes(5);
        expect(server.drain()).toMatchObject([{ type: "Authenticate", baseVersion: 1 }]);
      } finally {
        vi.unstubAllGlobals();
      }
    });

    it("is not fetched any more after clearAuth or close", async () => {
      await expireOffline({ closeSocket: true });
      client.clearAuth();
      expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect", "ModifyQuerySet"]); // anonymous
      await vi.advanceTimersByTimeAsync(20_000);
      expect(fetchToken).toHaveBeenCalledTimes(4);

      client.close();
      client = newClient();
      await expireOffline({ closeSocket: true });
      client.close();
      server.open();
      await vi.advanceTimersByTimeAsync(120_000);
      expect(fetchToken).toHaveBeenCalledTimes(4);
    });
  });

  it("doesn't send a refused token again while the retry for a new one is out", async () => {
    const answers = [async () => "bad", async () => Promise.reject(new Error("offline")), async () => "good"];
    const fetchToken = vi.fn(() => answers.shift()!());
    const onChange = vi.fn();
    client.setAuth(fetchToken, onChange);
    await flushMicrotasks();
    await openAndDrain();
    server.push({ type: "AuthError", error: "expired" });
    await flushMicrotasks();
    expect(fetchToken).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(500); // the next socket; the token's retry is due after 2s
    const sent = await openAndDrain();
    expect(fetchToken).toHaveBeenCalledTimes(3);
    expect(sent.slice(1)).toEqual([{ type: "Authenticate", baseVersion: 0, token: "good" }]);
    expect(onChange).not.toHaveBeenCalled();
  });

  it("doesn't send a refused token again when the retry fails too", async () => {
    let online = true;
    const fetchToken = vi.fn(async ({ forceRefresh }: { forceRefresh: boolean }) => {
      if (!online) throw new Error("offline");
      return forceRefresh ? "good" : "bad";
    });
    const onChange = vi.fn();
    client.setAuth(fetchToken, onChange);
    await flushMicrotasks();
    await openAndDrain();
    online = false;
    server.push({ type: "AuthError", error: "expired" });
    await flushMicrotasks();
    vi.advanceTimersByTime(500);
    expect((await openAndDrain()).map((m) => m.type)).toEqual(["Connect"]);
    expect(fetchToken).toHaveBeenCalledTimes(3); // on the AuthError and with the new socket
    expect(onChange).not.toHaveBeenCalled();
    online = true;
    vi.advanceTimersByTime(4_000);
    await flushMicrotasks();
    expect(server.drain()).toMatchObject([{ type: "Authenticate", token: "good" }]);
  });

  it("does not leave sends paused when a superseded token fetch settles last", async () => {
    let releaseFirst!: (t: string) => void;
    let releaseSecond!: (t: string) => void;
    client.setAuth(() => new Promise<string>((r) => (releaseFirst = r)));
    client.setAuth(() => new Promise<string>((r) => (releaseSecond = r)));
    client.watchQuery(api.todos.count).onUpdate(() => {});
    server.open();
    await flushMicrotasks();
    expect(server.drain().map((m) => m.type)).toEqual(["Connect"]);

    releaseSecond("second");
    await flushMicrotasks();
    releaseFirst("first"); // lost the race: ignored, but it must not keep the socket paused
    await flushMicrotasks();
    expect(server.drain()).toMatchObject([
      { type: "Authenticate", baseVersion: 0, token: "second" },
      { type: "ModifyQuerySet", modifications: [{ type: "Add", queryId: 0 }] },
    ]);
    const p = client.mutation(api.todos.add, { text: "x" });
    await flushMicrotasks();
    expect(server.drain()).toMatchObject([{ type: "Mutation", requestId: 0 }]);
    server.push({ type: "MutationResponse", requestId: 0, success: true, result: "t1", ts: 1 });
    server.transition({ querySet: 1, identity: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 1 }]);
    await expect(p).resolves.toBe("t1");
  });

  it("confirms a new identity set while already authenticated (another user's token)", async () => {
    const first = vi.fn();
    client.setAuth(async () => "tok-a", first);
    await flushMicrotasks();
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });
    expect(first).toHaveBeenLastCalledWith(true);

    // E.g. signInAsAdmin or a password reset while signed in: the identity changes, `isAuthenticated` doesn't.
    const second = vi.fn();
    client.setAuth(async () => "tok-b", second);
    await flushMicrotasks();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 1, token: "tok-b" }]);
    expect(second).not.toHaveBeenCalled();
    server.transition({ identity: 2, ts: 1 });
    expect(second).toHaveBeenCalledWith(true);
    expect(client.connectionState().isAuthenticated).toBe(true);
  });

  it("confirms at once a new setAuth whose token the server already holds", async () => {
    client.setAuth(async () => "tok", vi.fn());
    await flushMicrotasks();
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });

    const onChange = vi.fn();
    client.setAuth(async () => "tok", onChange);
    await flushMicrotasks();
    expect(server.drain()).toEqual([]); // nothing to send: no confirmation will come from the server
    expect(onChange).toHaveBeenCalledWith(true);
  });

  it("refreshes a token that is already within the expiry leeway after a short delay, not in a loop", async () => {
    const b64 = (o: unknown) => btoa(JSON.stringify(o)).replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
    const getToken = vi.fn(async () => {
      const exp = Math.floor(Date.now() / 1000) + 10; // expires within the 30s leeway
      return `${b64({ alg: "HS256" })}.${b64({ sub: "u", exp })}.sig`;
    });
    client.setAuth(getToken);
    await flushMicrotasks();
    await openAndDrain();
    expect(getToken).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(4_999);
    await flushMicrotasks();
    expect(getToken).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(1);
    await flushMicrotasks();
    expect(getToken).toHaveBeenCalledTimes(2);
    expect(getToken).toHaveBeenLastCalledWith({ forceRefresh: true });
  });
});

describe("one-shot query", () => {
  it("resolves with the first result and unsubscribes", async () => {
    await openAndDrain();
    const p = client.query(api.todos.count);
    await flushMicrotasks();
    expect(server.drain()).toMatchObject([{ type: "ModifyQuerySet", modifications: [{ type: "Add", queryId: 0 }] }]);
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: 42 }]);
    await expect(p).resolves.toBe(42);
    await flushMicrotasks();
    expect(server.drain()).toEqual([
      { type: "ModifyQuerySet", baseVersion: 1, newVersion: 2, modifications: [{ type: "Remove", queryId: 0 }] },
    ]);
  });
});

describe("close", () => {
  it("rejects pending requests", async () => {
    await openAndDrain();
    const p = client.mutation(api.todos.add, { text: "x" });
    client.close();
    await expect(p).rejects.toMatchObject({ code: "ClientClosed" });
    expect(server.socket.closedByClient).toBe(true);
  });

  it("settles one-shot queries still waiting for a result", async () => {
    await openAndDrain();
    const p = client.query(api.todos.count);
    await flushMicrotasks();
    client.close();
    await expect(p).rejects.toMatchObject({ code: "ClientClosed" });
    await expect(client.query(api.todos.count)).rejects.toMatchObject({ code: "ClientClosed" });
  });
});

describe("limits", () => {
  it("refuses to watch more distinct queries than the server accepts", async () => {
    await openAndDrain();
    for (let i = 0; i < MAX_LIVE_QUERIES; i++) client.watchQuery(api.todos.get, { id: String(i) }).onUpdate(() => {});
    expect(() => client.watchQuery(api.todos.get, { id: "one too many" }).onUpdate(() => {})).toThrow(
      expect.objectContaining({ code: "too_many_queries" }),
    );
    // The same query again is not a new subscription.
    expect(() => client.watchQuery(api.todos.get, { id: "0" }).onUpdate(() => {})).not.toThrow();
  });
});
