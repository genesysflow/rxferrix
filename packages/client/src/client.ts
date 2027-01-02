import type {
  ArgsAndOptions,
  ArgsOf,
  FunctionReference,
  OptionalArgs,
  OutputOf,
} from "./api.js";
import { canonicalJSON, frozenArgs, normalizeArgs, type QueryToken } from "./canonical.js";
import { CLIENT_CLOSED, RxFerrixError } from "./errors.js";
import { MAX_QUERY_ARGS_BYTES, tooLarge, tooMuchWatched } from "./limits.js";
import { LocalQuerySet } from "./local_query_set.js";
import { createLogger, type Logger } from "./logging.js";
import {
  OptimisticQueryResults,
  type OptimisticLocalStore,
  type OptimisticUpdate,
  type ViewMap,
} from "./optimistic_updates.js";
import type {
  ActionMessage,
  AuthErrorMessage,
  MutationMessage,
  QueryId,
  ServerMessage,
  TransitionMessage,
} from "./protocol.js";
import type { QueryState } from "./query_state.js";
import {
  PaginatedQueryImpl,
  type PaginatedQuery,
  type PaginatedQueryArgs,
  type PaginatedQueryItem,
  type PaginatedQueryOptions,
  type PaginatedQueryReference,
} from "./paginated_query.js";
import { DiffMismatch } from "./diff.js";
import { RemoteQuerySet, TransitionVersionMismatch } from "./remote_query_set.js";
import { RequestManager, type SettledMutation } from "./request_manager.js";
import { WebSocketManager } from "./web_socket_manager.js";

export interface RxFerrixClientOptions {
  /** WebSocket implementation to use (defaults to `globalThis.WebSocket`). Needed on Node < 22 or for tests. */
  webSocketConstructor?: typeof WebSocket;
  /**
   * When to open the WebSocket. `"lazy"` (the default): on the first subscription, mutation or action, or once there
   * is an auth token for the server to confirm, so a client created during server-side rendering (or one that is
   * never used) opens no socket. `"eager"`: right away, in the constructor.
   */
  connect?: "lazy" | "eager";
  /** Log every protocol message to `console.debug`. */
  verbose?: boolean;
  /** Log connection diagnostics (reconnects and their reasons) to `console.info`. */
  reportDebugInfoToConsole?: boolean;
  /**
   * Show the browser's "unsaved changes" prompt when the page is closed while mutations are in flight.
   * Defaults to true in browsers.
   */
  unsavedChangesWarning?: boolean;
}

export interface MutationOptions<Args> {
  optimisticUpdate?: OptimisticUpdate<Args>;
}

/** Fetches a JWT (or other bearer token). `forceRefresh` is true when the cached token was rejected or expires. */
export type AuthTokenFetcher = (options: { forceRefresh: boolean }) => Promise<string | null | undefined>;

export interface ConnectionState {
  /** The socket is open and the session handshake has been sent. */
  readonly isWebSocketConnected: boolean;
  /** At least one mutation or action has not settled yet. */
  readonly hasInflightRequests: boolean;
  readonly hasEverConnected: boolean;
  /** Number of sockets opened so far, minus one (the `connectionCount` of the current `Connect`). */
  readonly connectionCount: number;
  /** Consecutive failed connection attempts since the last healthy socket. */
  readonly connectionRetries: number;
  readonly inflightMutations: number;
  readonly inflightActions: number;
  readonly timeOfOldestInflightRequest: Date | null;
  /** Whether the server has confirmed the current auth token. */
  readonly isAuthenticated: boolean;
}

export interface QueryWatch<T> {
  /** Subscribes to changes of this query. The server subscription lives while at least one callback is registered. */
  onUpdate(callback: () => void): () => void;
  /** The current value, `undefined` while loading. Throws the query's {@link RxFerrixError} if it failed. */
  localQueryResult(): T | undefined;
  /** The current state. The returned object is referentially stable while the visible value does not change. */
  localQueryState(): QueryState<T>;
}

function deriveSyncUrl(url: string): string {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error(`RxFerrixClient: invalid deployment URL ${JSON.stringify(url)}`);
  }
  switch (parsed.protocol) {
    case "http:":
    case "ws:":
      parsed.protocol = "ws:";
      break;
    case "https:":
    case "wss:":
      parsed.protocol = "wss:";
      break;
    default:
      throw new Error(`RxFerrixClient: unsupported URL protocol ${parsed.protocol}`);
  }
  parsed.pathname = parsed.pathname.replace(/\/+$/, "") + "/api/sync";
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
}

function randomSessionId(): string {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  if (c?.randomUUID) return c.randomUUID();
  // RFC 4122 v4 fallback.
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (ch) => {
    const r = (Math.random() * 16) | 0;
    return (ch === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

/** Who a token speaks for, as far as the server's mutation dedup goes: its issuer and `sub` (`null` for no token). A
 * refreshed token keeps it; another user's doesn't. */
function tokenIdentity(token: string | null): string | null {
  if (token === null) return null;
  const parts = token.split(".");
  try {
    const b64 = (parts[1] ?? "").replace(/-/g, "+").replace(/_/g, "/");
    const padded = b64 + "=".repeat((4 - (b64.length % 4)) % 4);
    const payload = JSON.parse(typeof atob === "function" ? atob(padded) : "") as { sub?: unknown; iss?: unknown };
    return `${String(payload.iss ?? "")}|${String(payload.sub ?? "")}`;
  } catch {
    return token;
  }
}

/** Whether a JWT's `exp` has passed (a token without one never expires here). */
function isExpired(token: string): boolean {
  const exp = jwtExpiry(token);
  return exp !== null && exp * 1000 <= Date.now();
}

/** Seconds-since-epoch `exp` claim of a JWT, if the token is a decodable JWT. */
function jwtExpiry(token: string): number | null {
  const parts = token.split(".");
  if (parts.length !== 3 || !parts[1]) return null;
  try {
    const b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const padded = b64 + "=".repeat((4 - (b64.length % 4)) % 4);
    const json = typeof atob === "function" ? atob(padded) : "";
    const payload = JSON.parse(json) as { exp?: unknown };
    return typeof payload.exp === "number" ? payload.exp : null;
  } catch {
    return null;
  }
}

/** Refresh this long before a JWT's `exp`. */
const TOKEN_REFRESH_LEEWAY_MS = 30_000;
/** Never refresh more often than this, even for a token that expires within the leeway (its session may be ending). */
const MIN_TOKEN_REFRESH_DELAY_MS = 5_000;
/** A token getter that threw (the server unreachable at page load, ...) is retried with this backoff. */
const TOKEN_FETCH_RETRY_BASE_MS = 2_000;
const TOKEN_FETCH_RETRY_MAX_MS = 60_000;
const MAX_TIMEOUT_MS = 2_147_483_647;
/** The server's limit of live queries per socket; past it, a `ModifyQuerySet` is a fatal error (docs/PROTOCOL.md). */
export const MAX_LIVE_QUERIES = 1024;

/**
 * The client's frozen copy of function args ({@link frozenArgs}), or the error for args that can't be sent: not
 * encodable as JSON (a cycle, a BigInt, ...), or too large for one message.
 */
function encodeArgs(udfPath: string, args: Record<string, unknown>): Record<string, unknown> | RxFerrixError {
  let json: string;
  try {
    json = JSON.stringify(args);
  } catch (e) {
    const detail = e instanceof Error ? e.message : String(e);
    return new RxFerrixError(`Arguments can't be serialized as JSON: ${detail}`, { code: "invalid_args", cause: e });
  }
  return tooLarge(udfPath, json) ?? frozenArgs(json);
}

interface AuthState {
  fetchToken: AuthTokenFetcher;
  onChange: ((isAuthenticated: boolean) => void) | undefined;
  /** Called when a fetched token was taken over ({@link RxFerrixClient._setAuth}). */
  onToken: (() => void) | undefined;
  /** True after one forced refresh in response to an AuthError; reset once a token is confirmed. */
  retriedAfterAuthError: boolean;
  /** The token the server answered with that AuthError. */
  refusedToken: string | null;
}

/**
 * The RxFerrix sync client: subscribes to queries over a WebSocket and runs mutations and actions.
 *
 * ```ts
 * const client = new RxFerrixClient("http://localhost:3210");
 * const watch = client.watchQuery(api.todos.list, {});
 * watch.onUpdate(() => console.log(watch.localQueryResult()));
 * await client.mutation(api.todos.add, { text: "hi" });
 * ```
 */
export class RxFerrixClient {
  /** The http(s) base URL this client was created with. */
  readonly url: string;
  /** The WebSocket URL (`ws(s)://host/api/sync`). */
  readonly syncUrl: string;
  readonly sessionId: string;

  private readonly logger: Logger;
  private readonly ws: WebSocketManager;
  /** The WebSocket implementation, if there is one (checked when the socket is first needed). */
  private readonly webSocketConstructor: typeof WebSocket | undefined;
  /** The socket has been started ({@link ensureConnected}). */
  private started = false;
  private readonly localQueries = new LocalQuerySet();
  private readonly remoteQueries = new RemoteQuerySet();
  private readonly requests = new RequestManager();
  private readonly optimistic: OptimisticQueryResults;
  private readonly listeners = new Map<QueryToken, Set<() => void>>();
  private readonly connectionListeners = new Set<(state: ConnectionState) => void>();
  private cachedConnectionState: ConnectionState;
  private flushScheduled = false;
  private closed = false;

  /**
   * Set after a reconnect while live queries have not yet received results from the new socket. The local view then
   * still shows results from the old socket, so it is not "at" the new socket's ts; mutation completion waits.
   */
  private resyncQuerySetVersion: number | null = null;
  /** A new socket opened and its first query-set flush hasn't gone out yet ({@link flushQuerySet}). */
  private awaitingFirstFlush = false;
  /** A ModifyQuerySet has been sent (on any socket): see {@link _hasSentQueries}. */
  private sentQueries = false;

  // Auth
  private auth: AuthState | null = null;
  private authToken: string | null = null;
  /** The token held by the server on this socket (null = none sent / cleared). */
  private serverToken: string | null = null;
  /** Identity version sent on this socket (the server's identity version once processed). */
  private identityVersion = 0;
  /** Identity version whose confirmation (a Transition reaching it) turns `isAuthenticated` on. */
  private awaitingAuthConfirmation: number | null = null;
  private isAuthenticated = false;
  private authGeneration = 0;
  private authRefreshTimer: ReturnType<typeof setTimeout> | null = null;
  /** Token fetches in flight: the last one to finish lets held-back sends through again. */
  private tokenFetchesInFlight = 0;
  private tokenFetchFailures = 0;
  /** A failed token fetch waits for its retry's timer (null: none does); `forceRefresh` is what the retry asks for. */
  private tokenRetry: { forceRefresh: boolean } | null = null;
  /** The network came back while a retry was out, which may fail for having started before: the next one won't wait. */
  private retryTokenAtOnce = false;
  /** Rejecters of `query()` calls still waiting for their first result (settled on `close()`). */
  private readonly oneShotQueries = new Set<(e: RxFerrixError) => void>();
  /** Run on `close()` (`onClose`). */
  private readonly closeHooks: (() => void)[] = [];
  /** A token fetch failed while the token in hand is expired: sends wait for a token (or `clearAuth`). */
  private awaitingToken = false;

  private readonly removeUnloadListener: () => void;

  constructor(url: string, options: RxFerrixClientOptions = {}) {
    if (typeof url !== "string") throw new Error("RxFerrixClient: url must be a string");
    this.url = url;
    this.syncUrl = deriveSyncUrl(url);
    this.sessionId = randomSessionId();
    this.logger = createLogger({
      verbose: options.verbose ?? false,
      reportDebugInfoToConsole: options.reportDebugInfoToConsole ?? false,
    });
    this.optimistic = new OptimisticQueryResults(this.logger);

    const WS = options.webSocketConstructor ?? (globalThis as { WebSocket?: typeof WebSocket }).WebSocket;
    this.webSocketConstructor = WS;
    this.ws = new WebSocketManager(
      { url: this.syncUrl, sessionId: this.sessionId, webSocketConstructor: WS, logger: this.logger },
      {
        onConnected: () => this.onConnected(),
        onOpen: () => this.onSocketOpen(),
        onResume: () => this.syncToServer(),
        onMessage: (message) => this.onMessage(message),
        onClose: () => this.onSocketClosed(),
        onStateChange: () => this.notifyConnectionState(),
      },
    );
    this.cachedConnectionState = this.computeConnectionState();
    this.removeUnloadListener = this.installUnloadListener(options.unsavedChangesWarning);
    // `FakeServer` (`@rxferrix/client/testing`) sockets ask for an eager connect: tests open them right away.
    const connect = options.connect ?? (WS as { rxferrixConnect?: "lazy" | "eager" } | undefined)?.rxferrixConnect;
    if (connect === "eager") this.ensureConnected();
  }

  /**
   * Opens the socket if it isn't yet (connections are lazy: see {@link RxFerrixClientOptions.connect}). Throws when
   * there is no WebSocket implementation.
   */
  private ensureConnected(): void {
    if (this.started || this.closed) return;
    if (!this.webSocketConstructor) {
      throw new Error(
        "RxFerrixClient: no global WebSocket available; pass `webSocketConstructor` (e.g. from the `ws` package)",
      );
    }
    this.started = true;
    this.ws.start();
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Queries

  /**
   * Creates a watch on a query. Nothing is sent until `onUpdate` registers the first callback; all watches on the
   * same `(udfPath, canonicalJSON(args))` share one server subscription.
   */
  watchQuery<Q extends FunctionReference<"query">>(ref: Q, ...args: OptionalArgs<Q>): QueryWatch<OutputOf<Q>> {
    return this._watchLike(ref, args[0]);
  }

  /**
   * @internal {@link watchQuery} for a query whose first result is probably the one held for the same function with
   * the arguments `like`: the server is told so, and then needn't send it.
   */
  _watchLike<Q extends FunctionReference<"query">>(
    ref: Q,
    args: Record<string, unknown> | undefined,
    like?: Record<string, unknown>,
  ): QueryWatch<OutputOf<Q>> {
    const udfPath = ref._path;
    const json = canonicalJSON(normalizeArgs(args));
    const likeToken: QueryToken | undefined = like && udfPath + canonicalJSON(normalizeArgs(like));
    const token: QueryToken = udfPath + json;
    // Copied now, not when subscribing: the caller's object may change in between (a render, then an effect).
    const copy = frozenArgs(json);
    return {
      onUpdate: (callback) => this.subscribe(token, udfPath, copy, callback, likeToken),
      localQueryResult: () => {
        const state = this.optimistic.get(token) as QueryState<OutputOf<Q>>;
        if (state.status === "error") throw state.error;
        return state.status === "success" ? state.value : undefined;
      },
      localQueryState: () => this.optimistic.get(token) as QueryState<OutputOf<Q>>,
    };
  }

  /** Runs a query once: subscribes, waits for the first result, then unsubscribes. */
  query<Q extends FunctionReference<"query">>(ref: Q, ...args: OptionalArgs<Q>): Promise<OutputOf<Q>> {
    if (this.closed) return Promise.reject(new RxFerrixError("Client is closed", { code: CLIENT_CLOSED }));
    const watch = this.watchQuery(ref, ...args);
    return new Promise<OutputOf<Q>>((resolve, reject) => {
      let unsubscribe: (() => void) | null = null;
      let done = false;
      const finish = (settle: () => void) => {
        if (done) return;
        done = true;
        this.oneShotQueries.delete(closed);
        if (unsubscribe) unsubscribe();
        settle();
      };
      const closed = (e: RxFerrixError) => finish(() => reject(e));
      const check = () => {
        const state = watch.localQueryState();
        if (state.status === "loading") return;
        finish(() => (state.status === "success" ? resolve(state.value) : reject(state.error)));
      };
      this.oneShotQueries.add(closed);
      try {
        unsubscribe = watch.onUpdate(check);
      } catch (e) {
        // E.g. `too_many_queries`: nothing will settle it later.
        this.oneShotQueries.delete(closed);
        throw e;
      }
      check();
    });
  }

  /**
   * Creates a reactive paginated query over a query that takes `paginationOpts` and returns a `PaginationResult`
   * (see `paginated_query.ts`). Pages are subscribed while the returned object has subscribers.
   *
   * ```ts
   * const messages = client.paginatedQuery(api.messages.list, { channel }, { initialNumItems: 20 });
   * messages.subscribe(() => render(messages.getCurrent()));   // { results, status, loadMore, ... }
   * ```
   */
  paginatedQuery<Q extends PaginatedQueryReference>(
    ref: Q,
    args: PaginatedQueryArgs<Q>,
    options: PaginatedQueryOptions,
  ): PaginatedQuery<PaginatedQueryItem<Q>> {
    return new PaginatedQueryImpl<PaginatedQueryItem<Q>>(this, ref, args as Record<string, unknown>, options);
  }

  private subscribe(
    token: QueryToken,
    udfPath: string,
    args: Record<string, unknown>,
    callback: () => void,
    like?: QueryToken,
  ): () => void {
    if (this.closed) return () => {};
    if (!this.localQueries.get(token) && this.localQueries.size >= MAX_LIVE_QUERIES) {
      // The server would answer the subscription with a fatal error and every reconnect would repeat it.
      throw new RxFerrixError(
        `Too many live queries: at most ${MAX_LIVE_QUERIES} distinct queries can be watched at once`,
        { code: "too_many_queries" },
      );
    }
    const cost = this.localQueries.costOf(token);
    if (cost > 0) {
      // The same goes for a query whose arguments no message can carry (the token holds their canonical JSON), and
      // for the one that takes the set past what the server lets a socket watch.
      const large = tooLarge(udfPath, token);
      if (large) throw large;
      if (this.localQueries.argsBytes + cost > MAX_QUERY_ARGS_BYTES) throw tooMuchWatched(udfPath);
    }
    this.ensureConnected();
    let set = this.listeners.get(token);
    if (!set) {
      set = new Set();
      this.listeners.set(token, set);
    }
    // Wrap so the same callback can be registered twice and removed independently.
    const entry = () => callback();
    set.add(entry);
    const { query, needsFlush } = this.localQueries.addRef(token, udfPath, args);
    if (needsFlush) {
      const held = like === undefined ? undefined : this.localQueries.get(like);
      if (held) this.remoteQueries.expect(query.queryId, held.queryId);
      this.scheduleFlush();
    }
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const current = this.listeners.get(token);
      current?.delete(entry);
      if (current && current.size === 0) this.listeners.delete(token);
      if (this.localQueries.removeRef(token)) this.scheduleFlush();
    };
  }

  /** Batches query-set changes made in the same tick into one ModifyQuerySet. */
  private scheduleFlush(): void {
    if (this.flushScheduled || this.closed) return;
    this.flushScheduled = true;
    queueMicrotask(() => {
      this.flushScheduled = false;
      if (this.closed) return;
      this.flushQuerySet();
    });
  }

  private flushQuerySet(): void {
    const canSend = this.ws.canSend();
    const { messages, removed } = this.localQueries.flush(canSend, (queryId) => this.remoteQueries.hash(queryId));
    if (removed.length > 0) {
      for (const queryId of removed) this.remoteQueries.remove(queryId);
      this.recomputeAndNotify();
    }
    for (const message of messages) this.ws.send(message);
    if (messages.length > 0) this.sentQueries = true;
    if (canSend && this.awaitingFirstFlush) {
      // The first flush a new socket lets through re-adds every query. Until their results arrive from this socket
      // the view still shows the previous socket's: a mutation that completed there must not settle against them.
      // (Decided here, not when the socket opens: its sends may be held back then, for a fresh token.)
      this.awaitingFirstFlush = false;
      const resent = this.localQueries.sentQuerySetVersion;
      this.resyncQuerySetVersion = resent > 0 ? resent : null;
      if (resent === 0) {
        // Nothing is watched, so there is no view a mutation could be ahead of, and nothing on this socket will
        // bring a Transition for the ones that completed on the last: they are done.
        this.finishMutations(this.requests.removeCompleted(Number.MAX_SAFE_INTEGER));
      }
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Mutations and actions

  /**
   * Runs a mutation. The returned promise resolves with the mutation's result once the client's queries reflect the
   * mutation (read-your-writes); it rejects with a {@link RxFerrixError} if the mutation fails.
   */
  mutation<M extends FunctionReference<"mutation">>(
    ref: M,
    ...argsAndOptions: ArgsAndOptions<M, MutationOptions<ArgsOf<M>>>
  ): Promise<OutputOf<M>> {
    if (this.closed) return Promise.reject(new RxFerrixError("Client is closed", { code: CLIENT_CLOSED }));
    const options = argsAndOptions[1] as MutationOptions<ArgsOf<M>> | undefined;
    // Checked before it is queued: a message that can't be encoded, or that the server refuses for its size, would
    // otherwise be retried on every socket and block every later request behind it. The message (and the optimistic
    // update, on every replay) gets the client's frozen copy, not the caller's object.
    const args = encodeArgs(ref._path, normalizeArgs(argsAndOptions[0]));
    if (args instanceof RxFerrixError) return Promise.reject(args);
    try {
      this.ensureConnected();
    } catch (e) {
      return Promise.reject(e);
    }
    const requestId = this.requests.allocateRequestId();
    const message: MutationMessage = { type: "Mutation", requestId, udfPath: ref._path, args };
    const promise = this.requests.trackMutation(message) as Promise<OutputOf<M>>;
    if (options?.optimisticUpdate) {
      const update = options.optimisticUpdate;
      const typedArgs = args as ArgsOf<M>;
      this.optimistic.addUpdate(requestId, (store: OptimisticLocalStore) => update(store, typedArgs));
      this.recomputeAndNotify();
    }
    this.sendUnsentRequests();
    this.notifyConnectionState();
    return promise;
  }

  /** Runs an action. Rejects with a "connection lost" error if the socket drops while it is in flight. */
  action<A extends FunctionReference<"action">>(ref: A, ...args: OptionalArgs<A>): Promise<OutputOf<A>> {
    if (this.closed) return Promise.reject(new RxFerrixError("Client is closed", { code: CLIENT_CLOSED }));
    const copy = encodeArgs(ref._path, normalizeArgs(args[0]));
    if (copy instanceof RxFerrixError) return Promise.reject(copy);
    try {
      this.ensureConnected();
    } catch (e) {
      return Promise.reject(e);
    }
    const requestId = this.requests.allocateRequestId();
    const message: ActionMessage = { type: "Action", requestId, udfPath: ref._path, args: copy };
    const promise = this.requests.trackAction(message) as Promise<OutputOf<A>>;
    this.sendUnsentRequests();
    this.notifyConnectionState();
    return promise;
  }

  private sendUnsentRequests(): void {
    if (!this.ws.canSend()) return;
    // Who the server takes these requests from: the identity of the token sent last (Authenticate goes out first).
    const identity = tokenIdentity(this.serverToken);
    const expired = this.requests.expireUnsafeResends(identity);
    if (expired.length > 0) this.finishMutations(expired);
    for (const message of this.requests.unsent()) {
      if (!this.ws.send(message)) break;
      this.requests.markSent(message.requestId, identity);
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Auth

  /**
   * Sets the auth token source. The client fetches a token right away (holding back query subscriptions until it
   * has one), sends it with `Authenticate`, re-sends it on every reconnect, refreshes JWTs shortly before they expire,
   * and retries once with `forceRefresh: true` when the server rejects the token.
   *
   * `onChange(true)` fires each time the server confirms a token (the first one, a refreshed one, the one re-sent on
   * a new socket, or right away when the server already holds the token this `setAuth` fetched); `onChange(false)`
   * when auth is lost or cleared.
   */
  setAuth(fetchToken: AuthTokenFetcher, onChange?: (isAuthenticated: boolean) => void): void {
    this._setAuth(fetchToken, onChange);
  }

  /**
   * @internal {@link setAuth} for `RxFerrixAuth`. `onToken` is called each time a fetched token was taken over:
   * whatever is subscribed from then on is sent after its `Authenticate`, so it never runs without that token.
   */
  _setAuth(fetchToken: AuthTokenFetcher, onChange?: (isAuthenticated: boolean) => void, onToken?: () => void): void {
    if (this.closed) return;
    this.auth = { fetchToken, onChange, onToken, retriedAfterAuthError: false, refusedToken: null };
    void this.fetchAndApplyToken(false, true);
  }

  /** Removes the token: the server falls back to an anonymous identity. */
  clearAuth(): void {
    const previous = this.auth;
    this.auth = null;
    this.authGeneration++;
    this.clearAuthRefreshTimer();
    this.awaitingToken = false;
    this.applyToken(null);
    if (this.ws.isPaused) this.ws.resume();
    this.setAuthenticated(false, previous?.onChange);
  }

  private async fetchAndApplyToken(forceRefresh: boolean, pause: boolean): Promise<void> {
    const auth = this.auth;
    if (!auth) return;
    const generation = ++this.authGeneration;
    if (pause) this.ws.pause();
    this.tokenFetchesInFlight++;
    try {
      let token: string | null;
      try {
        token = (await auth.fetchToken({ forceRefresh })) ?? null;
      } catch (e) {
        if (generation !== this.authGeneration || this.auth !== auth || this.closed) return;
        // The getter failed (the server unreachable at page load, a refresh that timed out): the session it would
        // have returned may well be valid, so the token in hand (if any) is kept and the fetch is retried with
        // backoff instead of treating the user as signed out.
        this.tokenFetchFailures++;
        // Sends wait for a fresh token then. (With no token yet, they go out anonymously meanwhile, so an app offline
        // at page load isn't frozen.)
        if (this.isTokenUseless(auth)) {
          this.awaitingToken = true;
          if (!this.ws.isPaused) this.ws.pause();
        }
        const delay = this.retryTokenAtOnce
          ? 0
          : Math.min(TOKEN_FETCH_RETRY_MAX_MS, TOKEN_FETCH_RETRY_BASE_MS * 2 ** Math.min(this.tokenFetchFailures - 1, 10));
        this.logger.warn(`fetchToken failed; retrying in ${delay}ms`, e);
        this.scheduleTokenFetch(delay, forceRefresh);
        this.tokenRetry = { forceRefresh };
        return;
      }
      if (generation !== this.authGeneration || this.auth !== auth || this.closed) return;
      this.tokenFetchFailures = 0;
      this.awaitingToken = false;
      this.applyToken(token);
      if (token !== null) {
        this.connectForToken();
        auth.onToken?.();
      }
      if (token === null) this.setAuthenticated(false, auth.onChange);
      else if (token === this.serverToken && this.awaitingAuthConfirmation === null && this.isAuthenticated) {
        // The server already holds (and confirmed) this very token, so no Authenticate goes out and no confirmation
        // will come: a new `setAuth` (a new `onChange` waiting to hear) is confirmed right away.
        this.setAuthenticated(true, auth.onChange, true);
      }
      this.scheduleTokenRefresh(token);
    } finally {
      this.tokenFetchesInFlight--;
      // Whichever fetch finishes last lets sends through again: a superseded fetch (a newer `setAuth` or
      // `clearAuth`) must not leave the socket paused for good.
      if (this.tokenFetchesInFlight === 0 && this.ws.isPaused && !this.closed && !this.awaitingToken) this.ws.resume();
    }
  }

  /**
   * The network is there: a failed token fetch is retried now rather than when its timer fires, up to a minute later
   * (until then, a socket paused for a token shows nothing new). Once per call: if it fails again, the backoff goes on
   * from where it was.
   */
  private onConnected(): void {
    if (this.tokenFetchesInFlight > 0) {
      this.retryTokenAtOnce = this.tokenFetchFailures > 0;
      return;
    }
    const retry = this.tokenRetry;
    if (!retry || !this.auth) return;
    this.clearAuthRefreshTimer();
    void this.fetchAndApplyToken(retry.forceRefresh, this.isTokenUseless(this.auth));
  }

  /**
   * Whether the server has refused the token in hand, or would as it has expired. Sending it would only bring an
   * AuthError, which counts as the server refusing the session and signs the user out, though a fresh token may be on
   * its way.
   */
  private isTokenUseless(auth: AuthState): boolean {
    return this.authToken !== null && (this.authToken === auth.refusedToken || isExpired(this.authToken));
  }

  /**
   * A token waits for the server's confirmation (`RxFerrixAuth` shows `isLoading` until then, and apps gate their
   * queries on it): it needs the socket, even with nothing subscribed yet. (No token needs none: being anonymous
   * needs no confirmation, so a client rendered on the server, where there is no stored session, stays offline.)
   */
  private connectForToken(): void {
    try {
      this.ensureConnected();
    } catch (e) {
      this.logger.warn("can't send the auth token", e);
    }
  }

  private scheduleTokenFetch(delay: number, forceRefresh: boolean): void {
    this.clearAuthRefreshTimer();
    this.authRefreshTimer = setTimeout(() => {
      this.authRefreshTimer = null;
      this.tokenRetry = null;
      void this.fetchAndApplyToken(forceRefresh, false);
    }, delay);
  }

  /** Records the desired token and sends `Authenticate` when the server's token differs. */
  private applyToken(token: string | null): void {
    this.authToken = token;
    this.syncToServer();
  }

  private sendAuthenticateIfNeeded(): void {
    if (this.authToken === this.serverToken) return;
    const baseVersion = this.identityVersion;
    const sent = this.ws.send({ type: "Authenticate", baseVersion, token: this.authToken });
    if (!sent) return;
    this.identityVersion = baseVersion + 1;
    this.serverToken = this.authToken;
    this.awaitingAuthConfirmation = this.authToken !== null ? this.identityVersion : null;
  }

  private scheduleTokenRefresh(token: string | null): void {
    this.clearAuthRefreshTimer();
    if (!token) return;
    const exp = jwtExpiry(token);
    if (exp === null) return;
    // Floored: a token that already expires within the leeway (its session is about to end) would otherwise be
    // refreshed again the moment the refreshed one arrives, in a tight loop.
    const delay = Math.min(
      MAX_TIMEOUT_MS,
      Math.max(MIN_TOKEN_REFRESH_DELAY_MS, exp * 1000 - Date.now() - TOKEN_REFRESH_LEEWAY_MS),
    );
    this.scheduleTokenFetch(delay, true);
  }

  private clearAuthRefreshTimer(): void {
    this.tokenRetry = null;
    this.retryTokenAtOnce = false;
    if (this.authRefreshTimer !== null) {
      clearTimeout(this.authRefreshTimer);
      this.authRefreshTimer = null;
    }
  }

  private onAuthError(message: AuthErrorMessage): void {
    this.logger.warn(`authentication rejected: ${message.error}`);
    const auth = this.auth;
    // The server closes the socket after AuthError; the next socket must not resend the rejected token blindly.
    this.ws.reconnect("AuthError");
    if (auth && !auth.retriedAfterAuthError) {
      auth.retriedAfterAuthError = true;
      auth.refusedToken = this.serverToken;
      void this.fetchAndApplyToken(true, true);
      return;
    }
    this.authToken = null;
    this.clearAuthRefreshTimer();
    this.setAuthenticated(false, auth?.onChange);
  }

  /**
   * `confirmed`: the server has just confirmed a token sent with `Authenticate`. `onChange(true)` is called then even
   * when `isAuthenticated` was already true: whoever set the new identity (a sign-in as another user, a second
   * `setAuth`) waits for that confirmation, and `isAuthenticated` not changing doesn't mean nothing happened.
   */
  private setAuthenticated(value: boolean, onChange: ((v: boolean) => void) | undefined, confirmed = false): void {
    const changed = this.isAuthenticated !== value;
    this.isAuthenticated = value;
    if (changed) this.notifyConnectionState();
    if (onChange && (changed || !value || confirmed)) {
      try {
        onChange(value);
      } catch (e) {
        this.logger.error("auth onChange threw", e);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Socket lifecycle

  /** A new socket is open and `Connect` was sent: rebuild the server's state from scratch. */
  private onSocketOpen(): void {
    // An access token that expired meanwhile (a laptop waking up) would be rejected: get a fresh one first.
    if (this.auth && this.authToken !== null && isExpired(this.authToken) && this.tokenFetchesInFlight === 0) {
      void this.fetchAndApplyToken(true, true);
    }
    this.remoteQueries.resetVersion();
    this.localQueries.resetForNewSocket();
    this.identityVersion = 0;
    this.serverToken = null;
    this.awaitingAuthConfirmation = null;
    // The view still shows the previous socket's results until the re-added queries report from this socket
    // (`flushQuerySet` says from which query set version on).
    this.awaitingFirstFlush = true;
    this.resyncQuerySetVersion = null;
    this.syncToServer();
  }

  /** Sends everything the server does not know yet, in protocol order: Authenticate, ModifyQuerySet, requests. */
  private syncToServer(): void {
    if (!this.ws.canSend()) return;
    this.sendAuthenticateIfNeeded();
    this.flushQuerySet();
    this.sendUnsentRequests();
  }

  private onSocketClosed(): void {
    const rejected = this.requests.onSocketClosed();
    for (const r of rejected) r.settle();
    if (rejected.length > 0) this.notifyConnectionState();
  }

  private onMessage(message: ServerMessage): void {
    switch (message.type) {
      case "Transition":
        this.onTransition(message);
        return;
      case "MutationResponse": {
        const udfPath = this.requests.udfPathOf(message.requestId) ?? "?";
        this.logger.logLines("mutation", udfPath, message.logLines);
        const settled = this.requests.onMutationResponse(message, this.observedTs());
        if (settled) this.finishMutations([settled]);
        return;
      }
      case "ActionResponse": {
        const udfPath = this.requests.udfPathOf(message.requestId) ?? "?";
        this.logger.logLines("action", udfPath, message.logLines);
        const settle = this.requests.onActionResponse(message);
        if (settle) {
          settle();
          this.notifyConnectionState();
        }
        return;
      }
      case "FatalError":
        this.logger.error(`server reported a fatal error: ${message.error}`);
        this.ws.reconnectAfterFatal(`FatalError: ${message.error}`);
        return;
      case "AuthError":
        this.onAuthError(message);
        return;
      case "Ping":
        return; // Pong is sent by the socket manager.
      default:
        this.logger.warn("unknown server message", message);
    }
  }

  /** The ts the local view is consistent with, or null while resyncing after a reconnect. */
  private observedTs(): number | null {
    return this.resyncQuerySetVersion === null && !this.awaitingFirstFlush ? this.remoteQueries.version.ts : null;
  }

  private onTransition(message: TransitionMessage): void {
    let result;
    try {
      result = this.remoteQueries.transition(message, (queryId) => this.localQueries.getById(queryId) !== undefined);
    } catch (e) {
      if (e instanceof TransitionVersionMismatch) {
        this.logger.warn(e.message);
        this.remoteQueries.forgetHashes();
        this.ws.reconnect("TransitionVersionMismatch");
        return;
      }
      if (e instanceof DiffMismatch) {
        // A new connection starts from full results: without the hashes of those held here.
        this.logger.warn(e.message);
        this.remoteQueries.forgetHashes();
        this.ws.reconnect("DiffMismatch");
        return;
      }
      throw e;
    }
    for (const { queryId, lines } of result.logLines) {
      this.logger.logLines("query", this.localQueries.getById(queryId)?.udfPath ?? "?", lines);
    }

    const end = message.endVersion;
    if (this.resyncQuerySetVersion !== null && end.querySet >= this.resyncQuerySetVersion) {
      this.resyncQuerySetVersion = null;
    }
    if (this.awaitingAuthConfirmation !== null && end.identity >= this.awaitingAuthConfirmation) {
      this.awaitingAuthConfirmation = null;
      if (this.auth) this.auth.retriedAfterAuthError = false;
      this.setAuthenticated(true, this.auth?.onChange, true);
    }

    const ts = this.observedTs();
    const settled = ts === null ? [] : this.requests.removeCompleted(ts);
    this.finishMutations(settled, result.changed.length > 0);
  }

  /** Drops the settled mutations' optimistic updates, updates the view and notifies watchers, then settles. */
  private finishMutations(settled: SettledMutation[], forceRecompute = false): void {
    this.optimistic.dropUpdates(settled.map((s) => s.requestId));
    if (forceRecompute || settled.length > 0) this.recomputeAndNotify();
    for (const s of settled) s.settle();
    if (settled.length > 0) this.notifyConnectionState();
  }

  // ---------------------------------------------------------------------------------------------------------------
  // View

  private serverView(): ViewMap {
    const view: ViewMap = new Map();
    for (const query of this.localQueries.queries()) {
      const state = this.remoteQueries.result(query.queryId);
      if (state) view.set(query.token, { udfPath: query.udfPath, args: query.args, state });
    }
    return view;
  }

  /** Rebuilds the visible view; after the whole update is applied, notifies the watchers of changed queries. */
  private recomputeAndNotify(): void {
    const changed = this.optimistic.recompute(this.serverView());
    const callbacks: (() => void)[] = [];
    for (const token of changed) {
      const set = this.listeners.get(token);
      if (set) callbacks.push(...set);
    }
    for (const callback of callbacks) {
      try {
        callback();
      } catch (e) {
        this.logger.error("query watcher threw", e);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Connection state

  /** The current connection state. Referentially stable until something changes. */
  connectionState(): ConnectionState {
    return this.cachedConnectionState;
  }

  subscribeToConnectionState(callback: (state: ConnectionState) => void): () => void {
    this.connectionListeners.add(callback);
    return () => {
      this.connectionListeners.delete(callback);
    };
  }

  private computeConnectionState(): ConnectionState {
    const counts = this.requests.counts();
    return {
      isWebSocketConnected: this.ws.state === "ready",
      hasInflightRequests: counts.mutations + counts.actions > 0,
      hasEverConnected: this.ws.hasEverConnected,
      connectionCount: this.ws.connectionCount,
      connectionRetries: this.ws.connectionRetries,
      inflightMutations: counts.mutations,
      inflightActions: counts.actions,
      timeOfOldestInflightRequest: counts.oldestStartedAt === null ? null : new Date(counts.oldestStartedAt),
      isAuthenticated: this.isAuthenticated,
    };
  }

  private notifyConnectionState(): void {
    // Called from the socket manager's constructor path before fields are ready.
    if (!this.connectionListeners) return;
    const next = this.computeConnectionState();
    const prev = this.cachedConnectionState;
    if (
      prev &&
      prev.isWebSocketConnected === next.isWebSocketConnected &&
      prev.hasInflightRequests === next.hasInflightRequests &&
      prev.hasEverConnected === next.hasEverConnected &&
      prev.connectionCount === next.connectionCount &&
      prev.connectionRetries === next.connectionRetries &&
      prev.inflightMutations === next.inflightMutations &&
      prev.inflightActions === next.inflightActions &&
      prev.timeOfOldestInflightRequest?.getTime() === next.timeOfOldestInflightRequest?.getTime() &&
      prev.isAuthenticated === next.isAuthenticated
    ) {
      return;
    }
    this.cachedConnectionState = next;
    for (const listener of [...this.connectionListeners]) {
      try {
        listener(next);
      } catch (e) {
        this.logger.error("connection state listener threw", e);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------------------------

  /** Calls `hook` when the client is closed (e.g. so that the `RxFerrixAuth` of `getAuth` stops listening to other tabs). */
  onClose(hook: () => void): void {
    if (this.closed) hook();
    else this.closeHooks.push(hook);
  }

  /** Closes the socket for good. Pending mutations and actions are rejected. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const hook of this.closeHooks.splice(0)) {
      try {
        hook();
      } catch (e) {
        this.logger.error("onClose hook threw", e);
      }
    }
    this.authGeneration++;
    this.clearAuthRefreshTimer();
    this.ws.stop();
    this.removeUnloadListener();
    const closed = new RxFerrixError("Client is closed", { code: CLIENT_CLOSED });
    this.requests.rejectAll(closed);
    // One-shot queries still waiting for a first result would never settle once the listeners are gone.
    for (const reject of [...this.oneShotQueries]) reject(closed);
    this.oneShotQueries.clear();
    this.listeners.clear();
    this.notifyConnectionState();
  }

  private installUnloadListener(enabled: boolean | undefined): () => void {
    const w = globalThis as {
      window?: unknown;
      addEventListener?: (t: string, l: (e: { preventDefault(): void; returnValue?: unknown }) => void) => void;
      removeEventListener?: (t: string, l: (e: { preventDefault(): void; returnValue?: unknown }) => void) => void;
    };
    if (enabled === false || typeof w.window === "undefined" || typeof w.addEventListener !== "function") {
      return () => {};
    }
    const handler = (e: { preventDefault(): void; returnValue?: unknown }) => {
      if (!this.requests.hasInflightMutations()) return;
      e.preventDefault();
      const message = "Changes you made may not be saved. Are you sure you want to leave?";
      e.returnValue = message;
      return message;
    };
    w.addEventListener("beforeunload", handler);
    return () => w.removeEventListener?.("beforeunload", handler);
  }

  /**
   * @internal Whether queries have been sent to the server already: `RxFerrixAuth` warns when it is attached after
   * that (those queries ran without the stored session).
   */
  get _hasSentQueries(): boolean {
    return this.sentQueries;
  }

  /** @internal Exposed for tests and devtools. */
  get _debug(): { queryIds: Map<QueryToken, QueryId> } {
    const queryIds = new Map<QueryToken, QueryId>();
    for (const q of this.localQueries.queries()) queryIds.set(q.token, q.queryId);
    return { queryIds };
  }
}
