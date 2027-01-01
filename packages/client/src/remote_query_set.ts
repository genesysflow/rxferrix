import { applyDiff, DiffMismatch, setOwn } from "./diff.js";
import { RxFerrixError } from "./errors.js";
import {
  formatVersion,
  versionsEqual,
  type QueryId,
  type StateModification,
  type StateVersion,
  type TransitionMessage,
} from "./protocol.js";
import type { QueryState } from "./query_state.js";

export class TransitionVersionMismatch extends Error {
  constructor(expected: StateVersion, got: StateVersion) {
    super(`Transition startVersion ${formatVersion(got)} does not match client version ${formatVersion(expected)}`);
  }
}

/**
 * Freezes `value` and everything in it not frozen yet, and returns it. Query results are frozen: they are the base the
 * server's next diff applies to, and they are shared with every caller (`useQuery`, `getQuery` in optimistic updates),
 * so changing one in place (`results.sort()`, `store.getQuery(q).push(x)`) would silently corrupt every later update.
 * Freezing makes that a `TypeError` instead. A diff reuses the unchanged parts of the previous result (frozen already),
 * so only what it built is walked. Typed arrays (`Bytes`) can't be frozen and are left as they are.
 */
export function deepFreeze<T>(value: T): T {
  if (typeof value !== "object" || value === null || Object.isFrozen(value) || ArrayBuffer.isView(value)) return value;
  Object.freeze(value);
  for (const child of Object.values(value)) deepFreeze(child);
  return value;
}

/**
 * `next` with every part of it that equals the same part of `previous` replaced by that one; `previous` itself if they
 * are equal. Changes `next` (parsed from a message, held by nobody else yet). After a reconnect the server sends whole
 * results again: without this, each of their documents would be a new object, and everything that compares by
 * reference (a memoized list row, the comparison of each later update) would take all of them for changed. Documents
 * in a list are matched by `_id`, so one that was added or removed doesn't shift the others.
 */
export function reuseEqualParts(previous: unknown, next: unknown): unknown {
  if (previous === next || !isContainer(previous) || !isContainer(next)) return next;
  if (Array.isArray(previous) !== Array.isArray(next)) return next;
  if (Array.isArray(previous) && Array.isArray(next)) {
    let byId: Map<unknown, unknown> | null = null;
    let same = previous.length === next.length;
    for (let i = 0; i < next.length; i++) {
      let old: unknown = previous[i];
      const id = documentId(next[i]);
      if (id !== undefined && documentId(old) !== id) {
        byId ??= new Map(previous.map((item) => [documentId(item), item]));
        old = byId.get(id);
      }
      next[i] = reuseEqualParts(old, next[i]);
      same &&= next[i] === previous[i];
    }
    return same ? previous : next;
  }
  const keys = Object.keys(next);
  let same = keys.length === Object.keys(previous).length;
  for (const key of keys) {
    const own = Object.prototype.hasOwnProperty.call(previous, key);
    const value = next[key];
    const reused = own ? reuseEqualParts(previous[key], value) : value;
    if (reused !== value) setOwn(next, key, reused);
    same &&= own && reused === previous[key];
  }
  return same ? previous : next;
}

function isContainer(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !ArrayBuffer.isView(value);
}

function documentId(value: unknown): string | undefined {
  const id = isContainer(value) ? value._id : undefined;
  return typeof id === "string" ? id : undefined;
}

export interface TransitionResult {
  /** Queries whose server result changed (updated, failed or removed). */
  changed: QueryId[];
  logLines: { queryId: QueryId; lines: string[] }[];
}

/**
 * The server's view of the world for the current socket: the StateVersion and the latest result for every query.
 * Transitions are validated (`startVersion` must equal the current version) and then applied atomically.
 */
export class RemoteQuerySet {
  private _version: StateVersion = { querySet: 0, identity: 0, ts: 0 };
  private readonly results = new Map<QueryId, QueryState>();
  /** The server's hash of each of `results` it sent one with: what an `Add` says the client has. */
  private readonly hashes = new Map<QueryId, string>();
  /**
   * For queries without a result: another query's, with its hash, that theirs is probably equal to ({@link expect}).
   * Kept as it was, since the other one goes on changing. Not shown: only the server can tell that it is the result.
   */
  private readonly expected = new Map<QueryId, { state: QueryState; hash: string }>();

  get version(): StateVersion {
    return this._version;
  }

  result(queryId: QueryId): QueryState | undefined {
    return this.results.get(queryId);
  }

  /** The server's hash of the result held for a query (or expected for it), if it sent one. */
  hash(queryId: QueryId): string | undefined {
    return this.hashes.get(queryId) ?? this.expected.get(queryId)?.hash;
  }

  /** The first result of the new query `queryId` is probably the one held for `like`: if so, it needn't be sent. */
  expect(queryId: QueryId, like: QueryId): void {
    const state = this.results.get(like);
    const hash = this.hashes.get(like);
    if (state !== undefined && hash !== undefined) this.expected.set(queryId, { state, hash });
  }

  /**
   * Applies a transition. Modifications for queries that `isKnown` rejects (removed locally while the transition was
   * in flight) are ignored. Throws {@link TransitionVersionMismatch} without changing anything when the transition
   * does not start at the current version, and {@link DiffMismatch} when a result diff doesn't fit the result held
   * (or there is none the server could mean by "unchanged").
   */
  transition(message: TransitionMessage, isKnown: (queryId: QueryId) => boolean): TransitionResult {
    if (!versionsEqual(message.startVersion, this._version)) {
      throw new TransitionVersionMismatch(this._version, message.startVersion);
    }
    // Diffs are applied first, against the results as they were: if one doesn't fit, nothing changes.
    const diffed = new Map<StateModification, unknown>();
    for (const modification of message.modifications ?? []) {
      if (modification.type !== "QueryUpdated" || "value" in modification || !isKnown(modification.queryId)) continue;
      const current = this.results.get(modification.queryId);
      if ("unchanged" in modification && !current && this.expected.has(modification.queryId)) continue;
      if (current?.status !== "success") {
        throw new DiffMismatch(`query ${modification.queryId} has no result to apply a diff to`);
      }
      if ("diff" in modification) diffed.set(modification, applyDiff(current.value, modification.diff));
    }
    const changed: QueryId[] = [];
    const logLines: TransitionResult["logLines"] = [];
    for (const modification of message.modifications ?? []) {
      const queryId = modification.queryId;
      if (!isKnown(queryId)) continue;
      const expected = this.expected.get(queryId);
      this.expected.delete(queryId);
      switch (modification.type) {
        case "QueryUpdated": {
          if ("unchanged" in modification) {
            // What is held stays, and its hash too; or what was expected is the result.
            if (this.results.has(queryId) || !expected) break;
            this.results.set(queryId, expected.state);
            this.hashes.set(queryId, expected.hash);
            changed.push(queryId);
            break;
          }
          let value: unknown;
          if ("diff" in modification) {
            value = diffed.get(modification);
          } else {
            const current = this.results.get(queryId) ?? expected?.state;
            value = current?.status === "success" ? reuseEqualParts(current.value, modification.value) : modification.value;
          }
          this.results.set(queryId, { status: "success", value: deepFreeze(value) });
          if (modification.hash === undefined) this.hashes.delete(queryId);
          else this.hashes.set(queryId, modification.hash);
          break;
        }
        case "QueryFailed":
          this.results.set(queryId, {
            status: "error",
            error: RxFerrixError.fromServer(modification.errorMessage, modification.errorData),
          });
          this.hashes.delete(queryId);
          break;
        case "QueryRemoved":
          this.remove(queryId);
          break;
        default:
          continue;
      }
      if (!("unchanged" in modification)) changed.push(queryId);
      if ("logLines" in modification && modification.logLines && modification.logLines.length > 0) {
        logLines.push({ queryId, lines: modification.logLines });
      }
    }
    this._version = { ...message.endVersion };
    return { changed, logLines };
  }

  /** Forgets a query's result (it was removed from the local query set). */
  remove(queryId: QueryId): void {
    this.results.delete(queryId);
    this.hashes.delete(queryId);
    this.expected.delete(queryId);
  }

  /** The results held may not be what the server takes them for: the next socket asks for all of them anew. */
  forgetHashes(): void {
    this.hashes.clear();
    this.expected.clear();
  }

  /**
   * A new socket starts from a fresh server state (all versions 0). Results are kept so the UI keeps showing the
   * last known data until the re-subscribed queries report again.
   */
  resetVersion(): void {
    this._version = { querySet: 0, identity: 0, ts: 0 };
  }
}
