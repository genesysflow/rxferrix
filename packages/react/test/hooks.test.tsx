import { Component, StrictMode, Suspense, startTransition, useState, type ReactNode } from "react";
import { act, cleanup, render, screen, fireEvent } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { RxFerrixClient, makeFunctionReference, type Id } from "@rxferrix/client";
import { FakeServer, flushMicrotasks } from "@rxferrix/client/testing";
import {
  RxFerrixProvider,
  useAction,
  useConnectionState,
  useMutation,
  useQuery,
  useQueryKeepingPrevious,
  useQueryWithStatus,
  useQueries,
  useSuspenseQuery,
  usePreloadedQuery,
  type Preloaded,
} from "../src/index.js";
import { renderToString } from "react-dom/server";

type Todo = { _id: Id<"todos">; text: string };
const api = {
  todos: {
    list: makeFunctionReference<"query", { done?: boolean | null }, Todo[]>("query", "todos:list"),
    get: makeFunctionReference<"query", { id: string }, Todo | null>("query", "todos:get"),
    add: makeFunctionReference<"mutation", { text: string }, Id<"todos">>("mutation", "todos:add"),
  },
  ai: { run: makeFunctionReference<"action", Record<string, never>, string>("action", "ai:run") },
};

let server: FakeServer;
let client: RxFerrixClient;

beforeEach(async () => {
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
  cleanup();
  client.close();
});

function renderWithClient(ui: ReactNode, strict = false) {
  const tree = <RxFerrixProvider client={client}>{ui}</RxFerrixProvider>;
  return render(strict ? <StrictMode>{tree}</StrictMode> : tree);
}

async function settle() {
  await act(async () => {
    await flushMicrotasks();
  });
}

function TodoList({ done }: { done?: boolean }) {
  // Inline args object: must not resubscribe on every render.
  const todos = useQuery(api.todos.list, { done: done ?? null });
  if (todos === undefined) return <p>loading</p>;
  return (
    <ul>
      {todos.map((t) => (
        <li key={t._id}>{t.text}</li>
      ))}
    </ul>
  );
}

describe("useQuery", () => {
  it("goes loading -> value -> updated value", async () => {
    renderWithClient(<TodoList />, true);
    expect(screen.getByText("loading")).toBeTruthy();
    await settle();
    const mqs = server.sentOfType("ModifyQuerySet");
    expect(mqs).toHaveLength(1); // StrictMode double-mount does not churn the subscription
    expect(mqs[0]!.modifications).toEqual([{ type: "Add", queryId: 0, udfPath: "todos:list", args: { done: null } }]);

    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "1", text: "first" }] }]));
    expect(screen.getByText("first")).toBeTruthy();

    act(() =>
      server.transition({ ts: 2 }, [
        {
          type: "QueryUpdated",
          queryId: 0,
          value: [
            { _id: "1", text: "first" },
            { _id: "2", text: "second" },
          ],
        },
      ]),
    );
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual(["first", "second"]);
  });

  it("does not resubscribe when re-rendered with equal inline args", async () => {
    const { rerender } = renderWithClient(<TodoList done={false} />);
    await settle();
    server.drain();
    rerender(
      <RxFerrixProvider client={client}>
        <TodoList done={false} />
      </RxFerrixProvider>,
    );
    await settle();
    expect(server.drain()).toEqual([]);

    rerender(
      <RxFerrixProvider client={client}>
        <TodoList done={true} />
      </RxFerrixProvider>,
    );
    await settle();
    expect(server.drain()).toEqual([
      {
        type: "ModifyQuerySet",
        baseVersion: 1,
        newVersion: 2,
        modifications: [
          { type: "Remove", queryId: 0 },
          { type: "Add", queryId: 1, udfPath: "todos:list", args: { done: true } },
        ],
      },
    ]);
  });

  it("subscribes to nothing when skipped", async () => {
    function Maybe({ id }: { id: string | null }) {
      const todo = useQuery(api.todos.get, id === null ? "skip" : { id });
      return <p>{todo === undefined ? "none" : (todo?.text ?? "null")}</p>;
    }
    const { rerender } = renderWithClient(<Maybe id={null} />);
    await settle();
    expect(screen.getByText("none")).toBeTruthy();
    expect(server.drain()).toEqual([]);

    rerender(
      <RxFerrixProvider client={client}>
        <Maybe id="a" />
      </RxFerrixProvider>,
    );
    await settle();
    expect(server.sentOfType("ModifyQuerySet")).toHaveLength(1);
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A" } }]));
    expect(screen.getByText("A")).toBeTruthy();
  });

  it("throws query errors to an ErrorBoundary", async () => {
    class Boundary extends Component<{ children: ReactNode }, { error: Error | null }> {
      override state = { error: null as Error | null };
      static getDerivedStateFromError(error: Error) {
        return { error };
      }
      override render() {
        if (this.state.error) {
          const code = (this.state.error as { code?: string }).code;
          return <p>caught {this.state.error.message} ({code})</p>;
        }
        return this.props.children;
      }
    }
    vi.spyOn(console, "error").mockImplementation(() => {});
    renderWithClient(
      <Boundary>
        <TodoList />
      </Boundary>,
    );
    await settle();
    act(() =>
      server.transition({ querySet: 1, ts: 1 }, [
        { type: "QueryFailed", queryId: 0, errorMessage: "denied", errorData: { code: "FORBIDDEN", data: null } },
      ]),
    );
    expect(screen.getByText("caught denied (FORBIDDEN)")).toBeTruthy();
  });
});

describe("useQueryWithStatus", () => {
  it("returns data, error and isLoading", async () => {
    const seen: unknown[] = [];
    function Status() {
      const r = useQueryWithStatus(api.todos.list);
      seen.push(r);
      return <p>{r.isLoading ? "loading" : r.error ? `error:${r.error.message}` : `n=${r.data?.length}`}</p>;
    }
    renderWithClient(<Status />);
    expect(screen.getByText("loading")).toBeTruthy();
    await settle();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [] }]));
    expect(screen.getByText("n=0")).toBeTruthy();
    act(() => server.transition({ ts: 2 }, [{ type: "QueryFailed", queryId: 0, errorMessage: "bad", errorData: null }]));
    expect(screen.getByText("error:bad")).toBeTruthy();
  });
});

describe("useMutation", () => {
  it("returns a stable function and applies optimistic updates", async () => {
    const mutationFns = new Set<unknown>();
    let resultPromise: Promise<Id<"todos">> | null = null;
    function App() {
      const [, force] = useState(0);
      const add = useMutation(api.todos.add);
      mutationFns.add(add);
      const addOptimistic = add.withOptimisticUpdate((store, args) => {
        const cur = store.getQuery(api.todos.list, { done: null });
        if (cur) store.setQuery(api.todos.list, { done: null }, [...cur, { _id: "tmp" as Id<"todos">, text: args.text }]);
      });
      return (
        <>
          <TodoList />
          <button onClick={() => (resultPromise = addOptimistic({ text: "new" }))}>add</button>
          <button onClick={() => force((n) => n + 1)}>rerender</button>
        </>
      );
    }
    renderWithClient(<App />);
    await settle();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "1", text: "old" }] }]));
    fireEvent.click(screen.getByText("rerender"));
    expect(mutationFns.size).toBe(1);

    fireEvent.click(screen.getByText("add"));
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual(["old", "new"]);
    expect(server.sentOfType("Mutation")).toEqual([
      { type: "Mutation", requestId: 0, udfPath: "todos:add", args: { text: "new" } },
    ]);

    act(() => server.push({ type: "MutationResponse", requestId: 0, success: true, result: "2", ts: 2 }));
    act(() =>
      server.transition({ ts: 2 }, [
        {
          type: "QueryUpdated",
          queryId: 0,
          value: [
            { _id: "1", text: "old" },
            { _id: "2", text: "new" },
          ],
        },
      ]),
    );
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual(["old", "new"]);
    await expect(resultPromise).resolves.toBe("2");
  });

  it("takes the optimistic update as an option: one stable function that runs the latest update", async () => {
    const mutationFns = new Set<unknown>();
    let add: ((args: { text: string }) => Promise<Id<"todos">>) | null = null;
    function App({ suffix }: { suffix: string }) {
      // An inline update closing over a prop: the returned function stays the same, the update is the latest.
      const m = useMutation(api.todos.add, {
        optimisticUpdate: (store, args) => {
          const cur = store.getQuery(api.todos.list, { done: null });
          if (cur) store.setQuery(api.todos.list, { done: null }, [...cur, { _id: "tmp" as Id<"todos">, text: args.text + suffix }]);
        },
      });
      mutationFns.add(m);
      add = m;
      return <TodoList />;
    }
    const { rerender } = renderWithClient(<App suffix="-1" />);
    await settle();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "1", text: "old" }] }]));
    rerender(
      <RxFerrixProvider client={client}>
        <App suffix="-2" />
      </RxFerrixProvider>,
    );
    expect(mutationFns.size).toBe(1);
    act(() => void add!({ text: "new" }).catch(() => {}));
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual(["old", "new-2"]);
  });

  it("rolls back the optimistic update on failure", async () => {
    let p: Promise<unknown> | null = null;
    function App() {
      const add = useMutation(api.todos.add).withOptimisticUpdate((store) =>
        store.setQuery(api.todos.list, { done: null }, []),
      );
      return (
        <>
          <TodoList />
          <button onClick={() => (p = add({ text: "x" }).catch((e: unknown) => e))}>add</button>
        </>
      );
    }
    renderWithClient(<App />);
    await settle();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: [{ _id: "1", text: "old" }] }]));
    fireEvent.click(screen.getByText("add"));
    expect(screen.queryAllByRole("listitem")).toHaveLength(0);
    act(() =>
      server.push({ type: "MutationResponse", requestId: 0, success: false, errorMessage: "no", errorData: { code: "X" } }),
    );
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual(["old"]);
    await expect(p).resolves.toMatchObject({ code: "X" });
  });
});

describe("useAction and useConnectionState", () => {
  it("runs actions and reports connection state", async () => {
    let run: (() => Promise<string>) | null = null;
    function App() {
      const action = useAction(api.ai.run);
      run = () => action();
      const state = useConnectionState();
      return <p>{state.isWebSocketConnected ? "online" : "offline"}</p>;
    }
    renderWithClient(<App />);
    expect(screen.getByText("online")).toBeTruthy();
    const p = run!();
    expect(server.sentOfType("Action")).toEqual([{ type: "Action", requestId: 0, udfPath: "ai:run", args: {} }]);
    act(() => server.push({ type: "ActionResponse", requestId: 0, success: true, result: "done" }));
    await expect(p).resolves.toBe("done");

    vi.spyOn(console, "info").mockImplementation(() => {});
    act(() => server.close());
    expect(screen.getByText("offline")).toBeTruthy();
  });
});

describe("useQueryKeepingPrevious", () => {
  function Item({ id }: { id: string }) {
    const r = useQueryKeepingPrevious(api.todos.get, { id });
    if (r.isLoading) return <p>loading</p>;
    return <p>{`${r.data?.text ?? "none"}${r.isStale ? " (stale)" : ""}`}</p>;
  }

  it("keeps the previous args' value, marked stale, while the new args load", async () => {
    const { rerender } = renderWithClient(<Item id="a" />);
    await settle();
    expect(screen.getByText("loading")).toBeTruthy();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A" } }]));
    expect(screen.getByText("A")).toBeTruthy();
    rerender(
      <RxFerrixProvider client={client}>
        <Item id="b" />
      </RxFerrixProvider>,
    );
    await settle();
    expect(screen.getByText("A (stale)")).toBeTruthy();
    act(() =>
      server.transition({ querySet: 2, ts: 2 }, [
        { type: "QueryUpdated", queryId: 1, value: { _id: "b", text: "B" } },
        { type: "QueryRemoved", queryId: 0 },
      ]),
    );
    expect(screen.getByText("B")).toBeTruthy();
  });

  it("never shows the value of a render that wasn't committed as the previous one", async () => {
    const never = new Promise<never>(() => {});
    function Suspender({ on }: { on: boolean }) {
      if (on) throw never;
      return null;
    }
    let setId!: (id: string) => void;
    let setSuspended!: (on: boolean) => void;
    function App() {
      const [id, setIdState] = useState("a");
      const [suspended, setSuspendedState] = useState(false);
      setId = setIdState;
      setSuspended = setSuspendedState;
      return (
        <>
          <Item id={id} />
          <Suspense fallback={<p>fallback</p>}>
            <Suspender on={suspended} />
          </Suspense>
        </>
      );
    }
    renderWithClient(<App />);
    await settle();
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A" } }]));
    expect(screen.getByText("A")).toBeTruthy();
    // "b" is loaded already (another component watches it).
    const stop = client.watchQuery(api.todos.get, { id: "b" }).onUpdate(() => {});
    await settle();
    act(() => server.transition({ querySet: 2, ts: 2 }, [{ type: "QueryUpdated", queryId: 1, value: { _id: "b", text: "B" } }]));

    // A transition renders Item with "b" (loaded), but a sibling suspends: that render is never committed.
    act(() =>
      startTransition(() => {
        setId("b");
        setSuspended(true);
      }),
    );
    expect(screen.getByText("A")).toBeTruthy();
    // An urgent switch to "c" (not loaded): the previous value is the committed "A", not the discarded "B".
    act(() => setId("c"));
    expect(screen.getByText("A (stale)")).toBeTruthy();
    stop();
  });
});

describe("useSuspenseQuery", () => {
  function Todo({ id }: { id: string }) {
    const todo = useSuspenseQuery(api.todos.get, { id });
    return <p>{`todo: ${todo?.text ?? "null"}`}</p>;
  }

  it("suspends until the result arrives, holding the subscription meanwhile (StrictMode)", async () => {
    renderWithClient(
      <Suspense fallback={<p>fallback</p>}>
        <Todo id="a" />
      </Suspense>,
      true,
    );
    expect(screen.getByText("fallback")).toBeTruthy();
    await settle();
    expect(server.drain()).toEqual([
      { type: "ModifyQuerySet", baseVersion: 0, newVersion: 1, modifications: [{ type: "Add", queryId: 0, udfPath: "todos:get", args: { id: "a" } }] },
    ]);
    await act(async () => {
      server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A" } }]);
      await flushMicrotasks();
    });
    expect(screen.getByText("todo: A")).toBeTruthy();
    await settle();
    // The subscription was never dropped and re-added on the way.
    expect(server.drain()).toEqual([]);
    act(() => server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A2" } }]));
    expect(screen.getByText("todo: A2")).toBeTruthy();
  });

  it("throws a query error to the error boundary", async () => {
    class Boundary extends Component<{ children: ReactNode }, { error: Error | null }> {
      override state = { error: null as Error | null };
      static getDerivedStateFromError(error: Error) {
        return { error };
      }
      override render() {
        return this.state.error ? <p>{`boundary: ${this.state.error.message}`}</p> : this.props.children;
      }
    }
    vi.spyOn(console, "error").mockImplementation(() => {});
    renderWithClient(
      <Boundary>
        <Suspense fallback={<p>fallback</p>}>
          <Todo id="x" />
        </Suspense>
      </Boundary>,
    );
    await settle();
    await act(async () => {
      server.transition({ querySet: 1, ts: 1 }, [
        { type: "QueryFailed", queryId: 0, errorMessage: "nope", errorData: null, logLines: [] },
      ]);
      await flushMicrotasks();
    });
    expect(screen.getByText("boundary: nope")).toBeTruthy();
  });
});

describe("useQueries", () => {
  it("subscribes to a changing set of queries with one stable result object", async () => {
    const results: unknown[] = [];
    function Todos({ ids }: { ids: string[] }) {
      const r = useQueries(Object.fromEntries(ids.map((id) => [id, { query: api.todos.get, args: { id } }])));
      results.push(r);
      return <p>{ids.map((id) => `${id}=${r[id]!.isLoading ? "…" : r[id]!.data?.text}`).join(" ")}</p>;
    }
    const { rerender } = renderWithClient(<Todos ids={["a", "b"]} />);
    await settle();
    expect(server.drain()).toEqual([
      {
        type: "ModifyQuerySet",
        baseVersion: 0,
        newVersion: 1,
        modifications: [
          { type: "Add", queryId: 0, udfPath: "todos:get", args: { id: "a" } },
          { type: "Add", queryId: 1, udfPath: "todos:get", args: { id: "b" } },
        ],
      },
    ]);
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "A" } }]));
    expect(screen.getByText("a=A b=…")).toBeTruthy();
    const before = results.at(-1) as Record<string, unknown>;
    rerender(
      <RxFerrixProvider client={client}>
        <Todos ids={["a", "b"]} />
      </RxFerrixProvider>,
    );
    expect(results.at(-1)).toBe(before); // same queries, no change: same object
    act(() => server.transition({ ts: 2 }, [{ type: "QueryUpdated", queryId: 1, value: { _id: "b", text: "B" } }]));
    const after = results.at(-1) as Record<string, unknown>;
    expect(after.a).toBe(before.a); // the unchanged entry is reused

    rerender(
      <RxFerrixProvider client={client}>
        <Todos ids={["b", "c"]} />
      </RxFerrixProvider>,
    );
    expect(screen.getByText("b=B c=…")).toBeTruthy();
    await settle();
    expect(server.drain()).toEqual([
      {
        type: "ModifyQuerySet",
        baseVersion: 1,
        newVersion: 2,
        modifications: [
          { type: "Remove", queryId: 0 },
          { type: "Add", queryId: 2, udfPath: "todos:get", args: { id: "c" } },
        ],
      },
    ]);
  });

  it("leaves no subscription behind when one of its queries can't be watched", async () => {
    class Boundary extends Component<{ children: ReactNode }, { error: Error | null }> {
      override state = { error: null as Error | null };
      static getDerivedStateFromError(error: Error) {
        return { error };
      }
      override render() {
        return this.state.error ? <p>{`boundary: ${this.state.error.message}`}</p> : this.props.children;
      }
    }
    function Many() {
      // One more than the client lets a page watch: the last one throws `too_many_queries`.
      const ids = Array.from({ length: 1025 }, (_, i) => `t${i}`);
      useQueries(Object.fromEntries(ids.map((id) => [id, { query: api.todos.get, args: { id } }])));
      return <p>many</p>;
    }
    vi.spyOn(console, "error").mockImplementation(() => {});
    const { unmount } = renderWithClient(
      <Boundary>
        <Many />
      </Boundary>,
    );
    await settle();
    expect(screen.getByText(/boundary: Too many live queries/)).toBeTruthy();
    unmount();
    await settle();
    // The 1024 watched before the failing one were released: the page's whole budget is free again.
    const unsubscribe = client.watchQuery(api.todos.get, { id: "fresh" }).onUpdate(() => {});
    unsubscribe();
  });

  it("checks each entry's args against its query, and skips", () => {
    const _check = () => {
      const r = useQueries({ one: { query: api.todos.get, args: { id: "a" } }, all: { query: api.todos.list, args: "skip" } });
      expectTypeOf(r.one.data).toEqualTypeOf<Todo | null | undefined>();
      // @ts-expect-error `id` must be a string
      useQueries({ one: { query: api.todos.get, args: { id: 1 } } });
    };
    void _check;
  });
});

describe("usePreloadedQuery", () => {
  const preloaded: Preloaded<typeof api.todos.get> = { path: "todos:get", args: { id: "a" }, value: { _id: "a" as Id<"todos">, text: "preloaded" } };
  function Todo({ data }: { data: Preloaded<typeof api.todos.get> }) {
    const todo = usePreloadedQuery(data);
    return <p>{`todo: ${todo?.text ?? "null"}`}</p>;
  }

  it("renders on the server from the preloaded value, without a socket", () => {
    vi.stubGlobal("WebSocket", undefined);
    try {
      // What a server render creates: a client that never connects (and there is no WebSocket to connect with).
      const ssrClient = new RxFerrixClient("http://localhost:3210", { unsavedChangesWarning: false });
      const html = renderToString(
        <RxFerrixProvider client={ssrClient}>
          <Todo data={preloaded} />
        </RxFerrixProvider>,
      );
      expect(html).toContain("todo: preloaded");
      ssrClient.close();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("shows the preloaded value at once, then goes live", async () => {
    renderWithClient(<Todo data={JSON.parse(JSON.stringify(preloaded)) as typeof preloaded} />, true);
    expect(screen.getByText("todo: preloaded")).toBeTruthy();
    await settle();
    expect(server.drain()).toEqual([
      { type: "ModifyQuerySet", baseVersion: 0, newVersion: 1, modifications: [{ type: "Add", queryId: 0, udfPath: "todos:get", args: { id: "a" } }] },
    ]);
    act(() => server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: 0, value: { _id: "a", text: "live" } }]));
    expect(screen.getByText("todo: live")).toBeTruthy();
  });
});

describe("lazy connection", () => {
  it("opens the socket when a component first subscribes", async () => {
    const lazy = new FakeServer({ connect: "lazy" });
    const c = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: lazy.WebSocket, unsavedChangesWarning: false });
    expect(lazy.sockets).toHaveLength(0);
    render(
      <RxFerrixProvider client={c}>
        <TodoList />
      </RxFerrixProvider>,
    );
    expect(lazy.sockets).toHaveLength(1);
    lazy.open();
    await settle();
    expect(lazy.drain()).toMatchObject([
      { type: "Connect" },
      { type: "ModifyQuerySet", modifications: [{ type: "Add", udfPath: "todos:list", args: { done: null } }] },
    ]);
    cleanup();
    c.close();
  });
});
