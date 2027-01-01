/**
 * Reactive pagination on top of {@link RxFerrixClient.watchQuery}.
 *
 * A paginated query is a server query that takes `paginationOpts: PaginationOpts` and returns a
 * `PaginationResult<Item>` (in Rust: `Query::paginate`). The client subscribes to it once per loaded page:
 *
 * - Page 0 is `{ ...args, paginationOpts: { numItems: initialNumItems, cursor: null } }`.
 * - `loadMore(n)` subscribes to the next page, starting at the last page's `continueCursor`.
 * - When a page gets a successor, it is re-subscribed with `endCursor` pinned to the cursor the successor starts at.
 *   A pinned page covers a fixed span of the index, so inserts and deletes make it grow or shrink instead of
 *   shifting documents into (or out of) its neighbours: no duplicates or gaps between pages. The unpinned
 *   subscription stays visible until the pinned one has a result, so the swap does not flash a loading state.
 *   Both hold the same items at first, so the server is told which result the client has and doesn't send it again.
 *
 * Only the last page is unpinned; it grows up to its `numItems` when documents are added after it.
 */
import type { ArgsOf, FunctionReference, OutputOf } from "./api.js";
import { canonicalJSON, frozenArgs, jsonEqual, normalizeArgs } from "./canonical.js";
import type { RxFerrixClient, QueryWatch } from "./client.js";
import type { RxFerrixError } from "./errors.js";
import type { OptimisticLocalStore } from "./optimistic_updates.js";
import type { QueryState } from "./query_state.js";

/** Which page to read: the `paginationOpts` argument of a paginated query (Rust `rxferrix::PaginationOpts`). */
export interface PaginationOpts {
  /** How many items to return (ignored when `endCursor` is set). */
  numItems: number;
  /** Where the page starts: `null` for the start, otherwise a previous page's `continueCursor`. */
  cursor: string | null;
  /** Where the page ends. When set, the page holds every item between `cursor` and `endCursor`. */
  endCursor?: string | null;
}

/** One page of results (Rust `rxferrix::PaginationResult<T>`). */
export interface PaginationResult<T> {
  page: T[];
  /** True when there is nothing after this page. */
  isDone: boolean;
  /** Where the next page starts. */
  continueCursor: string;
}

/** A reference to a query whose args include `paginationOpts` and whose output is a {@link PaginationResult}. */
export type PaginatedQueryReference<Item = any> = FunctionReference<
  "query",
  { paginationOpts: PaginationOpts },
  PaginationResult<Item>
>;

/** The item type of a paginated query. */
export type PaginatedQueryItem<Q> = OutputOf<Q> extends PaginationResult<infer Item> ? Item : never;

/** The args of a paginated query without `paginationOpts` (the client manages those). */
export type PaginatedQueryArgs<Q> = Omit<ArgsOf<Q>, "paginationOpts">;

export type PaginationStatus = "LoadingFirstPage" | "CanLoadMore" | "LoadingMore" | "Exhausted";

export interface PaginatedQueryResult<Item> {
  /** The items of every loaded page, in order. */
  readonly results: Item[];
  readonly status: PaginationStatus;
  /** True while the first page or a further page is loading (and no page failed). */
  readonly isLoading: boolean;
  /** The error of the first failed page, if any. A failed page counts as not loaded for `status`. */
  readonly error: RxFerrixError | undefined;
  /**
   * Loads `numItems` more items. Does nothing (and returns false) unless the last page is loaded and not done
   * (status `"CanLoadMore"`).
   */
  loadMore(numItems: number): boolean;
  /**
   * Drops every loaded page and starts over from the first one (status `"LoadingFirstPage"`). Done automatically
   * when the server answers a page with `invalid_cursor` (its cursors no longer belong to the query).
   */
  reset(): void;
}

export interface PaginatedQueryOptions {
  /** The size of the first page. */
  initialNumItems: number;
}

/** A framework-agnostic paginated query. Pages are subscribed while at least one `subscribe` callback is registered. */
export interface PaginatedQuery<Item> {
  /** Registers `callback` to be called whenever {@link getCurrent} changes. Returns the unsubscribe function. */
  subscribe(callback: () => void): () => void;
  /** The current results. The object is referentially stable until something visible changes. */
  getCurrent(): PaginatedQueryResult<Item>;
}

interface PageSub<Item> {
  readonly opts: PaginationOpts;
  readonly watch: QueryWatch<PaginationResult<Item>>;
  /** Set while the subscription is active (the paginated query has listeners). */
  unsubscribe: (() => void) | null;
}

/** A pinned page being split in two ({@link SPLIT_FACTOR}). */
interface Split<Item> {
  /** `{ numItems: size, cursor: <the page's start> }`: its `continueCursor` is where the first half ends. */
  readonly probe: PageSub<Item>;
  /** The two pinned halves, once the probe has a result. They replace the page together, once both have results. */
  halves: [PageSub<Item>, PageSub<Item>] | null;
}

interface Page<Item> {
  current: PageSub<Item>;
  /** The pinned replacement of `current`, until it has a result. */
  pending: PageSub<Item> | null;
  /** The `numItems` the page was loaded with: what a split cuts its first half to. */
  readonly size: number;
  split: Split<Item> | null;
  /** After a split that couldn't be placed: no new one before the page has more items than this. */
  splitAfter: number;
}

/**
 * A pinned page holding more than this many times its `size` is split in two. Pinned pages grow without bound as
 * items are inserted into their span (page 0 of a newest-first list gets every new item), and each update of a page
 * re-runs (and resends) the whole of it.
 */
const SPLIT_FACTOR = 2;

/** The error code the server answers a page with when its cursors no longer belong to the query. */
const INVALID_CURSOR = "invalid_cursor";

function validateNumItems(numItems: number, what: string): void {
  if (!Number.isInteger(numItems) || numItems < 1) {
    throw new Error(`${what} must be a positive integer, got ${numItems}`);
  }
}

/** @internal Created by {@link RxFerrixClient.paginatedQuery}. */
export class PaginatedQueryImpl<Item> implements PaginatedQuery<Item> {
  private pages: Page<Item>[] = [];
  private readonly listeners = new Set<() => void>();
  private readonly args: Record<string, unknown>;
  private readonly initialNumItems: number;
  private snapshot: PaginatedQueryResult<Item> | null = null;
  /** The page states `snapshot` was built from. */
  private snapshotStates: QueryState[] = [];
  /** Per page of `snapshot`: the subscription shown and its items (null when not loaded). */
  private snapshotSubs: PageSub<Item>[] = [];
  private snapshotItems: (Item[] | null)[] = [];

  constructor(
    private readonly client: RxFerrixClient,
    private readonly ref: FunctionReference<"query">,
    args: Record<string, unknown>,
    options: PaginatedQueryOptions,
  ) {
    validateNumItems(options?.initialNumItems, "initialNumItems");
    const { paginationOpts: _ignored, ...rest } = normalizeArgs(args);
    // A deep copy: later pages are subscribed with these args long after the caller may have changed its object.
    this.args = frozenArgs(canonicalJSON(rest));
    this.initialNumItems = options.initialNumItems;
    this.pages.push(this.firstPage());
  }

  subscribe(callback: () => void): () => void {
    const entry = () => callback();
    this.listeners.add(entry);
    if (this.listeners.size === 1) {
      for (const page of this.pages) {
        this.activate(page.current);
        if (page.pending) this.activate(page.pending);
        this.activateSplit(page);
      }
    }
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.listeners.delete(entry);
      if (this.listeners.size === 0) {
        for (const page of this.pages) for (const sub of subsOf(page)) this.deactivate(sub);
      }
    };
  }

  getCurrent(): PaginatedQueryResult<Item> {
    const subs = this.pages.map((p) => this.displayedSub(p));
    const states = subs.map((sub) => sub.watch.localQueryState());
    if (this.snapshot && states.length === this.snapshotStates.length && states.every((s, i) => s === this.snapshotStates[i])) {
      return this.snapshot;
    }
    let loading = false;
    let error: RxFerrixError | undefined;
    const items: (Item[] | null)[] = states.map((state) => {
      if (state.status === "success") return state.value.page;
      if (state.status === "loading") loading = true;
      else error ??= state.error;
      return null;
    });
    const last = states[states.length - 1];
    let status: PaginationStatus;
    if (loading || error !== undefined) {
      const loadedAny = items.some((it) => it !== null && it.length > 0);
      status = !loadedAny && states[0]?.status !== "success" ? "LoadingFirstPage" : "LoadingMore";
    } else if (last?.status === "success" && last.value.isDone) {
      status = "Exhausted";
    } else {
      status = "CanLoadMore";
    }
    // Whether the items are the ones shown already. Compared by identity: a page whose subscription is unchanged has
    // a new items array only when its items changed (the client hands out a new state only for a new value, and
    // result diffs reuse unchanged arrays and objects). Only when a loaded page's subscription was swapped (for its
    // pinned copy, or for the two halves of a split) are the items compared deeply, to keep that swap invisible.
    const previous = this.snapshot;
    let sameItems = false;
    let results: Item[] | null = null;
    if (previous) {
      sameItems = sameArrays(this.snapshotItems, items);
      if (!sameItems) {
        const shown = new Set(this.snapshotSubs);
        if (subs.some((sub, i) => items[i] !== null && !shown.has(sub))) {
          results = concat(items);
          sameItems = jsonEqual(previous.results, results);
        }
      }
    }
    this.snapshotStates = states;
    this.snapshotSubs = subs;
    this.snapshotItems = items;
    // E.g. a page swapped for its pinned copy: new state objects, same items. Keep the snapshot (no re-render).
    if (previous && sameItems && previous.status === status && previous.error === error) {
      return previous;
    }
    if (sameItems && previous) results = previous.results;
    results ??= concat(items);
    this.snapshot = {
      results,
      status,
      isLoading: error === undefined && (status === "LoadingFirstPage" || status === "LoadingMore"),
      error,
      loadMore: (numItems: number) => this.loadMore(numItems),
      reset: () => this.reset(),
    };
    return this.snapshot;
  }

  private loadMore(numItems: number): boolean {
    validateNumItems(numItems, "loadMore(numItems)");
    const last = this.pages[this.pages.length - 1];
    if (!last) return false;
    const state = this.displayed(last);
    if (state.status !== "success" || state.value.isDone) return false;
    const cursor = state.value.continueCursor;
    // Pin the page to where its successor starts (it covers the same span, so it shows the same items).
    const shown = last.pending && last.pending.watch.localQueryState().status !== "loading" ? last.pending : last.current;
    if (shown.opts.endCursor == null) {
      if (last.pending) this.deactivate(last.pending);
      last.pending = this.makeSub({ ...shown.opts, endCursor: cursor }, shown.opts);
      if (this.listeners.size > 0) this.activate(last.pending);
    }
    const next = this.newPage(this.makeSub({ numItems, cursor }), numItems);
    this.pages.push(next);
    if (this.listeners.size > 0) this.activate(next.current);
    this.notify();
    return true;
  }

  /** Drops every page and starts over from the first one. */
  private reset(): void {
    for (const page of this.pages) for (const sub of subsOf(page)) this.deactivate(sub);
    this.pages = [this.firstPage()];
    if (this.listeners.size > 0) this.activate(this.pages[0]!.current);
    this.notify();
  }

  private firstPage(): Page<Item> {
    return this.newPage(this.makeSub({ numItems: this.initialNumItems, cursor: null }), this.initialNumItems);
  }

  private newPage(current: PageSub<Item>, size: number): Page<Item> {
    return { current, pending: null, size, split: null, splitAfter: 0 };
  }

  /** The subscription a page shows: its pinned replacement once that has a result, otherwise the current one. */
  private displayedSub(page: Page<Item>): PageSub<Item> {
    if (page.pending && page.pending.watch.localQueryState().status !== "loading") return page.pending;
    return page.current;
  }

  private displayed(page: Page<Item>): QueryState<PaginationResult<Item>> {
    return this.displayedSub(page).watch.localQueryState();
  }

  /** `like`: the page that holds the same items right now, which then aren't downloaded again. */
  private makeSub(opts: PaginationOpts, like?: PaginationOpts): PageSub<Item> {
    const args = { ...this.args, paginationOpts: opts };
    const likeArgs = like && { ...this.args, paginationOpts: like };
    const watch = this.client._watchLike(this.ref, args, likeArgs) as QueryWatch<PaginationResult<Item>>;
    return { opts, watch, unsubscribe: null };
  }

  private activate(sub: PageSub<Item>): void {
    if (!sub.unsubscribe) sub.unsubscribe = sub.watch.onUpdate(() => this.onPageUpdate());
  }

  private deactivate(sub: PageSub<Item>): void {
    sub.unsubscribe?.();
    sub.unsubscribe = null;
  }

  private onPageUpdate(): void {
    // Done here (not in getCurrent) to keep reads side-effect free.
    if (this.hasInvalidCursor()) {
      // The pinned cursors no longer belong to the query (its index changed, a new deploy): the pages can't be
      // repaired one by one, so the list starts over instead of showing an error.
      this.reset();
      return;
    }
    for (let i = 0; i < this.pages.length; i++) {
      const page = this.pages[i]!;
      // Complete the swaps whose pinned page has a result.
      if (page.pending && page.pending.watch.localQueryState().status !== "loading") {
        this.deactivate(page.current);
        page.current = page.pending;
        page.pending = null;
      }
      if (this.advanceSplit(page, i)) i++;
    }
    this.notify();
  }

  /**
   * Whether a page failed with `invalid_cursor` on a subscription that has a cursor to blame. (The first page's
   * unpinned subscription has none: starting over would fail the same way, so that one shows as an error.) A split
   * in progress is not looked at: its failure only abandons the split.
   */
  private hasInvalidCursor(): boolean {
    for (const page of this.pages) {
      for (const sub of [page.current, page.pending]) {
        if (!sub || (sub.opts.cursor == null && sub.opts.endCursor == null)) continue;
        const state = sub.watch.localQueryState();
        if (state.status === "error" && state.error.code === INVALID_CURSOR) return true;
      }
    }
    return false;
  }

  /**
   * Starts, advances or completes the split of the pinned page at `index`. Returns true when the page was replaced
   * by its two halves (now at `index` and `index + 1`).
   *
   * The server's pages end at cursors it hands out, and only a page's end cursor is known: to cut a page, the client
   * asks for its first `size` items with an unpinned probe from the page's start, whose `continueCursor` is the cut.
   * Both halves are then subscribed pinned (`[start, cut)` and `[cut, end)`) and replace the page in the same update
   * once both have results: every result the client shows is from one consistent snapshot, so together they hold
   * exactly the page's items. The page stays on screen meanwhile.
   */
  private advanceSplit(page: Page<Item>, index: number): boolean {
    const split = page.split;
    if (!split) {
      const state = page.current.watch.localQueryState();
      if (
        page.pending === null &&
        page.current.opts.endCursor != null &&
        state.status === "success" &&
        state.value.page.length > Math.max(SPLIT_FACTOR * page.size, page.splitAfter)
      ) {
        page.split = { probe: this.makeSub({ numItems: page.size, cursor: page.current.opts.cursor }), halves: null };
        if (this.listeners.size > 0) this.activateSplit(page);
      }
      return false;
    }
    if (!split.halves) {
      const probe = split.probe.watch.localQueryState();
      if (probe.status === "loading") return false;
      // No cut inside the page: the probe failed, or ran to the page's end (or the query's) before `size` matches.
      if (probe.status === "error" || probe.value.isDone || probe.value.continueCursor === page.current.opts.endCursor) {
        this.abandonSplit(page);
        return false;
      }
      const { cursor, endCursor } = page.current.opts;
      const cut = probe.value.continueCursor;
      split.halves = [
        this.makeSub({ numItems: page.size, cursor, endCursor: cut }),
        this.makeSub({ numItems: page.size, cursor: cut, endCursor }),
      ];
      if (this.listeners.size > 0 && !this.activateSplit(page)) return false;
    }
    const [first, second] = split.halves;
    const a = first.watch.localQueryState();
    const b = second.watch.localQueryState();
    if (a.status === "error" || b.status === "error") {
      // E.g. the items before the cut were deleted meanwhile and the cut lies past the page's end.
      this.abandonSplit(page);
      return false;
    }
    if (a.status === "loading" || b.status === "loading") return false;
    this.deactivate(page.current);
    this.deactivate(split.probe);
    this.pages.splice(index, 1, this.newPage(first, page.size), this.newPage(second, page.size));
    return true;
  }

  /**
   * Watches the subscriptions of a page's split. A split only keeps pages small: when one of them can't be watched
   * (the client's limits on live queries or their arguments), the split is dropped, not the page update that started
   * it, whose listeners must still hear of it. Returns false when it was dropped.
   */
  private activateSplit(page: Page<Item>): boolean {
    const split = page.split;
    if (!split) return true;
    try {
      for (const sub of [split.probe, ...(split.halves ?? [])]) this.activate(sub);
      return true;
    } catch {
      // Tried again once the page has doubled again (`splitAfter`).
      this.abandonSplit(page);
      return false;
    }
  }

  private abandonSplit(page: Page<Item>): void {
    const split = page.split;
    if (!split) return;
    this.deactivate(split.probe);
    for (const half of split.halves ?? []) this.deactivate(half);
    page.split = null;
    const state = page.current.watch.localQueryState();
    page.splitAfter = SPLIT_FACTOR * (state.status === "success" ? state.value.page.length : 0);
  }

  private notify(): void {
    const before = this.snapshot;
    if (this.getCurrent() === before) return;
    for (const listener of [...this.listeners]) listener();
  }
}

/** Every subscription of a page (shown or in the making). */
function subsOf<Item>(page: Page<Item>): PageSub<Item>[] {
  const subs = [page.current];
  if (page.pending) subs.push(page.pending);
  if (page.split) subs.push(page.split.probe, ...(page.split.halves ?? []));
  return subs;
}

function isLoaded<Item>(items: Item[] | null): items is Item[] {
  return items !== null;
}

/** Whether the loaded, non-empty pages of `a` and `b` are the same arrays in the same order (by identity). */
function sameArrays<Item>(a: (Item[] | null)[], b: (Item[] | null)[]): boolean {
  const x = a.filter((items): items is Item[] => items !== null && items.length > 0);
  const y = b.filter((items): items is Item[] => items !== null && items.length > 0);
  return x.length === y.length && x.every((items, i) => items === y[i]);
}

function concat<Item>(pages: (Item[] | null)[]): Item[] {
  return ([] as Item[]).concat(...pages.filter(isLoaded));
}

// ---------------------------------------------------------------------------------------------------------------------
// Optimistic update helpers

/** Does every key of `argsToMatch` equal the corresponding arg of a page? */
function argsMatch(args: Record<string, unknown>, argsToMatch: Record<string, unknown> | undefined): boolean {
  if (!argsToMatch) return true;
  return Object.entries(argsToMatch).every(([k, v]) => v === undefined || jsonEqual(args[k], v));
}

/**
 * Every loaded page of a paginated query in the optimistic store, with its args (including `paginationOpts`).
 * Pass `argsToMatch` (args without `paginationOpts`, or a subset of them) to keep only one paginated query's pages.
 */
export function getAllPages<Q extends PaginatedQueryReference>(
  localStore: OptimisticLocalStore,
  ref: Q,
  argsToMatch?: Partial<PaginatedQueryArgs<Q>>,
): { args: ArgsOf<Q>; value: PaginationResult<PaginatedQueryItem<Q>> }[] {
  const out: { args: ArgsOf<Q>; value: PaginationResult<PaginatedQueryItem<Q>> }[] = [];
  for (const { args, value } of localStore.getAllQueries(ref)) {
    if (value === undefined || !argsMatch(args as Record<string, unknown>, argsToMatch as Record<string, unknown>)) continue;
    out.push({ args, value: value as PaginationResult<PaginatedQueryItem<Q>> });
  }
  return out;
}

/**
 * Optimistically inserts `item` at the top of the first page of a paginated query (every paginated query of `ref`
 * whose args match `argsToMatch`). Typical for "newest first" lists:
 *
 * ```ts
 * const send = useMutation(api.messages.send, {
 *   optimisticUpdate: (store, args) => {
 *     insertAtTop({ paginatedQuery: api.messages.list, argsToMatch: { channel: args.channel }, localQueryStore: store,
 *       item: { _id: "optimistic" as Id<"messages">, _creationTime: Date.now(), ...args } });
 *   },
 * });
 * ```
 */
export function insertAtTop<Q extends PaginatedQueryReference>(options: {
  paginatedQuery: Q;
  argsToMatch?: Partial<PaginatedQueryArgs<Q>>;
  localQueryStore: OptimisticLocalStore;
  item: PaginatedQueryItem<Q>;
}): void {
  const { paginatedQuery, argsToMatch, localQueryStore, item } = options;
  for (const { args, value } of getAllPages(localQueryStore, paginatedQuery, argsToMatch)) {
    const opts = (args as { paginationOpts?: PaginationOpts }).paginationOpts;
    if (opts?.cursor !== null) continue;
    localQueryStore.setQuery(paginatedQuery, args, { ...value, page: [item, ...value.page] } as OutputOf<Q>);
  }
}
