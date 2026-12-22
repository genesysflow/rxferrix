/**
 * The HTTP API (docs/PROTOCOL.md, "HTTP API"): one request per call, no WebSocket and no subscriptions. For server
 * rendering (SvelteKit `load`, Next.js server components, Remix loaders), scripts, edge functions and webhooks:
 *
 * ```ts
 * const http = new RxFerrixHttpClient("http://localhost:3210");
 * const tasks = await http.query(api.tasks.list, { done: false });
 * await http.mutation(api.tasks.add, { text: "hi" });
 * ```
 *
 * {@link preloadQuery} runs a query here and returns its result in a serializable form, which `usePreloadedQuery`
 * (React and Svelte) renders at once and then keeps live over the WebSocket client.
 */
import type { ArgsOf, FunctionKind, FunctionReference, OptionalArgs, OutputOf } from "./api.js";
import { normalizeArgs } from "./canonical.js";
import { RxFerrixError } from "./errors.js";
import { createLogger, type Logger } from "./logging.js";
import type { ErrorData } from "./protocol.js";

/** A bearer token, or a function that returns one for each request (`null`/`undefined`: call anonymously). */
export type HttpAuth = string | null | (() => string | null | undefined | Promise<string | null | undefined>);

export interface RxFerrixHttpClientOptions {
  /** `fetch` implementation (defaults to the global one). */
  fetch?: typeof fetch;
  /**
   * Who the calls are made as: an access token sent as `Authorization: Bearer`, or a function returning one per
   * request (e.g. from the request's cookies, or `() => auth.getAccessToken()`). Anonymous without it.
   */
  auth?: HttpAuth;
  /** Headers added to every request. */
  headers?: Record<string, string>;
}

/** The body of an HTTP API answer (`logLines` only in `--dev`). */
type HttpAnswer =
  | { status: "success"; value: unknown; ts?: number; logLines?: string[] }
  | { status: "error"; errorMessage?: string; errorData?: ErrorData | null; logLines?: string[] };

/**
 * Calls queries, mutations and actions with `POST /api/query`, `/api/mutation` and `/api/action`, with the same
 * typed function references as {@link RxFerrixClient}. Results are not live and there are no optimistic updates;
 * a mutation's promise resolves once it has committed (HTTP mutations are not deduplicated: a retry after a lost
 * answer may run it twice). Failures reject with a {@link RxFerrixError}: the server's `code` and `data` for a
 * function's error, `invalid_token` for a token the server refuses, `http_error` (with `data.status`) for an answer
 * that isn't the API's, `network_error` when the server can't be reached.
 */
export class RxFerrixHttpClient {
  /** The http(s) base URL this client was created with. */
  readonly url: string;
  private readonly baseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private readonly headers: Record<string, string>;
  private readonly logger: Logger;
  private auth: HttpAuth;

  constructor(url: string, options: RxFerrixHttpClientOptions = {}) {
    if (typeof url !== "string") throw new Error("RxFerrixHttpClient: url must be a string");
    let parsed: URL;
    try {
      parsed = new URL(url);
    } catch {
      throw new Error(`RxFerrixHttpClient: invalid deployment URL ${JSON.stringify(url)}`);
    }
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new Error(`RxFerrixHttpClient: unsupported URL protocol ${parsed.protocol}`);
    }
    this.url = url;
    this.baseUrl = url.replace(/\/+$/, "");
    const f = options.fetch ?? (globalThis as { fetch?: typeof fetch }).fetch;
    if (!f) throw new Error("RxFerrixHttpClient: no global fetch available; pass the `fetch` option");
    // Called as a plain function: browsers throw "Illegal invocation" for `window.fetch` called as a method.
    this.fetchImpl = (input, init) => f(input, init);
    this.headers = { ...options.headers };
    this.auth = options.auth ?? null;
    this.logger = createLogger({ verbose: false, reportDebugInfoToConsole: false });
  }

  /** Sets who later calls are made as (see {@link RxFerrixHttpClientOptions.auth}); `null` for anonymous. */
  setAuth(auth: HttpAuth): void {
    this.auth = auth;
  }

  /** Runs a query once, at the latest commit. */
  query<Q extends FunctionReference<"query">>(ref: Q, ...args: OptionalArgs<Q>): Promise<OutputOf<Q>> {
    return this.call("query", ref, args[0]) as Promise<OutputOf<Q>>;
  }

  /** Runs a mutation; resolves with its result once it has committed. */
  mutation<M extends FunctionReference<"mutation">>(ref: M, ...args: OptionalArgs<M>): Promise<OutputOf<M>> {
    return this.call("mutation", ref, args[0]) as Promise<OutputOf<M>>;
  }

  /** Runs an action. */
  action<A extends FunctionReference<"action">>(ref: A, ...args: OptionalArgs<A>): Promise<OutputOf<A>> {
    return this.call("action", ref, args[0]) as Promise<OutputOf<A>>;
  }

  private async call(kind: FunctionKind, ref: FunctionReference, args: unknown): Promise<unknown> {
    let body: string;
    try {
      body = JSON.stringify({ path: ref._path, args: normalizeArgs(args) });
    } catch (e) {
      const detail = e instanceof Error ? e.message : String(e);
      throw new RxFerrixError(`Arguments can't be serialized as JSON: ${detail}`, { code: "invalid_args", cause: e });
    }
    const headers: Record<string, string> = { ...this.headers, "Content-Type": "application/json" };
    const auth = this.auth;
    const token = typeof auth === "function" ? await auth() : auth;
    if (token) headers.Authorization = `Bearer ${token}`;
    let res: Response;
    try {
      res = await this.fetchImpl(`${this.baseUrl}/api/${kind}`, { method: "POST", headers, body });
    } catch (cause) {
      throw new RxFerrixError(`Could not reach the server to run ${ref._path}`, { code: "network_error", cause });
    }
    const answer = (await res.json().catch(() => null)) as HttpAnswer | null;
    this.logger.logLines(kind, ref._path, answer?.logLines);
    if (res.ok && answer?.status === "success") return answer.value;
    // The API's error shape (a function's error, `invalid_token`, `rate_limited`, ...), or something else in front of
    // the server (a proxy's error page): then only the HTTP status is known.
    const b = (answer ?? {}) as { errorMessage?: unknown; errorData?: ErrorData | null };
    if (typeof b.errorMessage === "string") throw RxFerrixError.fromServer(b.errorMessage, b.errorData ?? null);
    throw new RxFerrixError(`${ref._path} failed with HTTP ${res.status}`, { code: "http_error", data: { status: res.status } });
  }
}

/**
 * A query's result fetched ahead of time ({@link preloadQuery}): plain JSON, so it can be handed from server code
 * to the browser (SvelteKit page data, Next.js server component props, ...). `usePreloadedQuery` renders `value`
 * right away and switches to the live result once it arrives.
 */
export interface Preloaded<Q extends FunctionReference<"query">> {
  /** The query's path (`"tasks:list"`). */
  readonly path: string;
  readonly args: ArgsOf<Q>;
  readonly value: OutputOf<Q>;
  /** Phantom: carries the query's type; never present at runtime. */
  readonly __query?: Q;
}

/**
 * Runs a query over HTTP and returns its result with what identifies it, for server rendering:
 *
 * ```ts
 * // SvelteKit: +page.server.ts
 * export const load = async () => ({ tasks: await preloadQuery(http, api.tasks.list, { done: false }) });
 * ```
 *
 * The call is made as whoever `http` is authenticated as (anonymous by default): pass the user's access token to the
 * HTTP client to preload their data.
 */
export async function preloadQuery<Q extends FunctionReference<"query">>(
  http: RxFerrixHttpClient,
  ref: Q,
  ...args: OptionalArgs<Q>
): Promise<Preloaded<Q>> {
  // A JSON copy: what was sent, and safe to serialize however the framework does it.
  const copy = JSON.parse(JSON.stringify(normalizeArgs(args[0]))) as ArgsOf<Q>;
  const value = await http.query(ref, ...([copy] as OptionalArgs<Q>));
  return { path: ref._path, args: copy, value };
}
