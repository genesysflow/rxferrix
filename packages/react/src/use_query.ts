import { useCallback, useMemo, useState, useSyncExternalStore } from "react";
import {
  canonicalJSON,
  makeFunctionReference,
  type ArgsOf,
  type Preloaded,
  type RxFerrixClient,
  type RxFerrixError,
  type FunctionReference,
  type OptionalArgs,
  type OptionalArgsOrSkip,
  type OutputOf,
  type QueryState,
  type QueryWatch,
} from "@rxferrix/client";
import { useRxFerrix } from "./context.js";

const SKIPPED = Object.freeze({ status: "skipped" as const });
type Snapshot = QueryState | typeof SKIPPED;

const noopUnsubscribe = () => {};

/** Subscribes to a query and returns its watch and current state (or `SKIPPED`). Shared by the public hooks. */
function useQueryState(ref: FunctionReference<"query">, argsOrSkip: unknown): { watch: QueryWatch<unknown> | null; state: Snapshot } {
  const client = useRxFerrix();
  const skip = argsOrSkip === "skip";
  // Args are compared by canonical JSON so `useQuery(ref, { a: 1 })` with an inline object does not resubscribe.
  const argsKey = skip ? null : canonicalJSON(argsOrSkip ?? {});
  const path = ref._path;

  const watch: QueryWatch<unknown> | null = useMemo(
    () =>
      argsKey === null
        ? null
        : // The args type is enforced by the public hook signatures.
          client.watchQuery(ref, argsOrSkip as never),
    // Keyed by the function path and canonical args, not by object identity: inline `{ ... }` args and
    // re-created references do not resubscribe.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [client, path, argsKey],
  );

  const subscribe = useCallback(
    (onStoreChange: () => void) => (watch ? watch.onUpdate(onStoreChange) : noopUnsubscribe),
    [watch],
  );
  const getSnapshot = useCallback((): Snapshot => (watch ? watch.localQueryState() : SKIPPED), [watch]);
  return { watch, state: useSyncExternalStore(subscribe, getSnapshot, getSnapshot) };
}

/**
 * Subscribes to a query. Returns `undefined` while loading (or when skipped with `"skip"`), then the latest value,
 * re-rendering whenever it changes. Throws the query's {@link RxFerrixError} if it fails, so an ErrorBoundary can
 * render it.
 *
 * ```tsx
 * const todos = useQuery(api.todos.list, { done: false });
 * const user = useQuery(api.users.get, userId ? { id: userId } : "skip");
 * ```
 */
export function useQuery<Q extends FunctionReference<"query">>(
  ref: Q,
  ...args: OptionalArgsOrSkip<Q>
): OutputOf<Q> | undefined {
  const { state } = useQueryState(ref, args[0]);
  if (state.status === "error") throw state.error;
  return state.status === "success" ? (state.value as OutputOf<Q>) : undefined;
}

export type UseQueryResult<T> =
  | { data: undefined; error: undefined; isLoading: true }
  | { data: T; error: undefined; isLoading: false }
  | { data: undefined; error: RxFerrixError; isLoading: false }
  /** Skipped. */
  | { data: undefined; error: undefined; isLoading: false };

/**
 * Like {@link useQuery} but returns `{ data, error, isLoading }` instead of throwing. The returned object is stable
 * while the query's state does not change.
 */
export function useQueryWithStatus<Q extends FunctionReference<"query">>(
  ref: Q,
  ...args: OptionalArgsOrSkip<Q>
): UseQueryResult<OutputOf<Q>> {
  const { state } = useQueryState(ref, args[0]);
  return useMemo(() => toResult(state) as UseQueryResult<OutputOf<Q>>, [state]);
}

function toResult(state: Snapshot): UseQueryResult<unknown> {
  switch (state.status) {
    case "loading":
      return { data: undefined, error: undefined, isLoading: true };
    case "success":
      return { data: state.value, error: undefined, isLoading: false };
    case "error":
      return { data: undefined, error: state.error, isLoading: false };
    default:
      return { data: undefined, error: undefined, isLoading: false };
  }
}

/**
 * How long a suspended query keeps its subscription after its result arrived. The component that suspended has not
 * mounted yet, so nothing else holds the subscription: without this the result would be dropped with the next
 * query-set flush and the component, rendered again, would suspend again. It subscribes itself once it commits.
 */
const SUSPENSE_HOLD_MS = 10_000;

/** The pending suspensions per client, by query token: a component that renders again while suspended reuses one. */
const suspensions = new WeakMap<RxFerrixClient, Map<string, Promise<void>>>();

/** A promise that resolves once `watch` has a result (or an error), keeping it subscribed until then (and a while). */
function suspendOn(client: RxFerrixClient, key: string, watch: QueryWatch<unknown>): Promise<void> {
  let byKey = suspensions.get(client);
  if (!byKey) {
    byKey = new Map();
    suspensions.set(client, byKey);
  }
  const existing = byKey.get(key);
  if (existing) return existing;
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  let settled = false;
  let unsubscribe: (() => void) | null = null;
  const check = () => {
    if (settled || watch.localQueryState().status === "loading") return;
    settled = true;
    byKey.delete(key);
    resolve();
    setTimeout(() => unsubscribe?.(), SUSPENSE_HOLD_MS);
  };
  // Registered before `check` can settle it, so a settled promise is never left behind in the map.
  byKey.set(key, promise);
  try {
    // Outside the promise: an error here (`too_many_queries`) is thrown from render, to the error boundary.
    unsubscribe = watch.onUpdate(check);
  } catch (e) {
    byKey.delete(key);
    throw e;
  }
  check();
  return promise;
}

/**
 * Like {@link useQuery}, but suspends (for the nearest `<Suspense>` boundary) until the query has a result, so the
 * value is never `undefined`. A query error is thrown to the error boundary. Later updates re-render as usual,
 * without suspending again; new args suspend again until their result arrives (wrap the change in
 * `startTransition` to keep showing the old value meanwhile).
 *
 * ```tsx
 * function TaskList() {
 *   const tasks = useSuspenseQuery(api.tasks.list, {});
 *   return <ul>{tasks.map((t) => <li key={t._id}>{t.text}</li>)}</ul>;
 * }
 * <Suspense fallback={<Spinner />}><TaskList /></Suspense>
 * ```
 *
 * In the browser only: on the server the client has no connection, so render preloaded data there instead
 * ({@link usePreloadedQuery}).
 */
export function useSuspenseQuery<Q extends FunctionReference<"query">>(ref: Q, ...args: OptionalArgs<Q>): OutputOf<Q> {
  const client = useRxFerrix();
  const { watch, state } = useQueryState(ref, args[0] ?? {});
  if (state.status === "loading" && watch) {
    throw suspendOn(client, ref._path + canonicalJSON(args[0] ?? {}), watch);
  }
  if (state.status === "error") throw state.error;
  return (state as { value: OutputOf<Q> }).value;
}

/** One entry of {@link useQueries}: a query and its args (or `"skip"`). */
export interface QuerySpec<Q extends FunctionReference<"query"> = FunctionReference<"query">> {
  query: Q;
  args?: ArgsOf<Q> | "skip";
}

/** The result of {@link useQueries}: a {@link UseQueryResult} per key. */
export type UseQueriesResult<T extends Record<string, QuerySpec>> = {
  [K in keyof T]: UseQueryResult<OutputOf<T[K]["query"]>>;
};

/**
 * Subscribes to a set of queries that can change from render to render (a query per item of a list, say), where
 * calling {@link useQueryWithStatus} in a loop would break the rules of hooks. Returns `{ data, error, isLoading }`
 * per key; the object is stable while no result changes, and so is each entry while its query's state doesn't.
 * Queries are compared by function and canonical args, like {@link useQuery}: an inline object does not resubscribe.
 *
 * ```tsx
 * const users = useQueries(Object.fromEntries(ids.map((id) => [id, { query: api.users.get, args: { id } }])));
 * users[id].data; // undefined while loading
 * ```
 */
export function useQueries<T extends Record<string, QuerySpec>>(
  // The intersection checks each entry's args against its own query.
  queries: T & { [K in keyof T]: QuerySpec<T[K]["query"]> },
): UseQueriesResult<T> {
  const client = useRxFerrix();
  const names = Object.keys(queries).sort();
  const specs = names.map((name) => {
    const { query, args } = queries[name]!;
    return [name, query, args === "skip" ? null : canonicalJSON(args ?? {})] as const;
  });
  const key = JSON.stringify(specs.map(([name, query, argsKey]) => [name, query._path, argsKey]));

  const store = useMemo(() => {
    const watches = specs.map(
      ([name, query, argsKey]) => [name, argsKey === null ? null : client.watchQuery(query, JSON.parse(argsKey) as never)] as const,
    );
    // The last snapshot, rebuilt only when a query's state changes (and reusing the entries that didn't).
    let states: Snapshot[] = [];
    let entries: UseQueryResult<unknown>[] = [];
    let snapshot = {} as UseQueriesResult<T>;
    return {
      subscribe: (onStoreChange: () => void) => {
        const unsubscribes: (() => void)[] = [];
        try {
          for (const [, watch] of watches) if (watch) unsubscribes.push(watch.onUpdate(onStoreChange));
        } catch (e) {
          // One that can't be watched (`too_many_queries`, say) fails the render; without a cleanup function React
          // never releases the ones already watched, and they'd hold the page's query budget for good.
          for (const unsubscribe of unsubscribes) unsubscribe();
          throw e;
        }
        return () => {
          for (const unsubscribe of unsubscribes) unsubscribe();
        };
      },
      getSnapshot: (): UseQueriesResult<T> => {
        const next = watches.map(([, watch]) => (watch ? watch.localQueryState() : SKIPPED));
        if (next.length === states.length && next.every((state, i) => state === states[i])) return snapshot;
        entries = next.map((state, i) => (state === states[i] ? entries[i]! : toResult(state)));
        states = next;
        snapshot = Object.fromEntries(watches.map(([name], i) => [name, entries[i]])) as UseQueriesResult<T>;
        return snapshot;
      },
    };
    // Keyed by the names, function paths and canonical args (`specs` is derived from `key`).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, key]);
  return useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
}

export type UseQueryKeepingPreviousResult<T> = UseQueryResult<T> & {
  /** `data` is the previous args' value, shown while the current args load. */
  isStale: boolean;
};

/**
 * Like {@link useQueryWithStatus}, but while the query loads for new args, `data` keeps the last value it had (for the
 * previous args) with `isStale: true`, instead of going back to `undefined`: a search box or a pager doesn't flash
 * empty between results. Skipping (`"skip"`) or an error shows no previous value.
 */
export function useQueryKeepingPrevious<Q extends FunctionReference<"query">>(
  ref: Q,
  ...args: OptionalArgsOrSkip<Q>
): UseQueryKeepingPreviousResult<OutputOf<Q>> {
  const result = useQueryWithStatus(ref, ...args);
  // The last settled result, kept in state and updated during render (React's "store information from previous
  // renders" pattern): a render that is never committed (a suspended transition) has its update discarded with it,
  // where a ref written during render would keep that render's value and show it as "previous" later.
  const [last, setLast] = useState<UseQueryResult<OutputOf<Q>> | null>(null);
  if (!result.isLoading && last !== result) setLast(result);
  const previous = result.isLoading && last !== null && last.error === undefined && last.data !== undefined ? last : null;
  return useMemo(
    (): UseQueryKeepingPreviousResult<OutputOf<Q>> =>
      previous ? { data: previous.data, error: undefined, isLoading: false, isStale: true } : { ...result, isStale: false },
    [result, previous],
  );
}

/**
 * Renders a query result fetched ahead of time with `preloadQuery` (in a server component, a loader, ...) right away,
 * on the server and in the browser, then keeps it live: once the client's subscription has a result, that is shown
 * instead. The query is subscribed with the preloaded args. Throws a query error to the error boundary.
 *
 * ```tsx
 * // A Next.js server component (importing from "@rxferrix/client")
 * const tasks = await preloadQuery(http, api.tasks.list, {});
 * return <TaskList preloaded={tasks} />;
 *
 * // "use client"
 * function TaskList({ preloaded }: { preloaded: Preloaded<typeof api.tasks.list> }) {
 *   const tasks = usePreloadedQuery(preloaded);
 * ```
 *
 * The client's cache isn't seeded: other components reading the same query load it as usual.
 */
export function usePreloadedQuery<Q extends FunctionReference<"query">>(preloaded: Preloaded<Q>): OutputOf<Q> {
  const path = preloaded.path;
  const ref = useMemo(() => makeFunctionReference<"query">("query", path), [path]);
  const { state } = useQueryState(ref, preloaded.args);
  if (state.status === "error") throw state.error;
  return state.status === "success" ? (state.value as OutputOf<Q>) : preloaded.value;
}
