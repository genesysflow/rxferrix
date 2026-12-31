/**
 * Admin-only HTTP endpoints (`/api/admin/*`): the execution log, the job history and stats live in `aux.db`, outside the reactive
 * database, so they are read over HTTP with the admin's bearer token instead of through the sync protocol; so are
 * backups, export and import, and impersonation (docs/CONTRACT.md §4.2). In an org's dashboard, that org's.
 */
import { RxFerrixError, type RxFerrixAuth } from "@rxferrix/client";
import type {
  ClusterStatus,
  BackupInfo,
  BackupListing,
  ClientIp,
  CommitReruns,
  LargeDocuments,
  ExportFormat,
  Impersonation,
  KeyStanding,
  ImportMode,
  ImportReport,
  JobHistoryFilter,
  Json,
  LogEntry,
  LogFilter,
  OlapResult,
  OrgsStatus,
  OlapStatus,
  PhaseSeries,
  ReplicationSnapshot,
  ReplicationStatus,
  ScheduledJob,
  Stats,
  TableDocuments,
  Timeseries,
  WriterHolder,
} from "./api.js";
import { errorText } from "./format.js";
import { ORG } from "./router.svelte.js";
import { readSse } from "./sse.js";

/** `filter` as a query string, without what is unset. */
export function filterQuery(filter: LogFilter | JobHistoryFilter): string {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(filter)) {
    if (v === undefined || v === null || v === "" || v === false) continue;
    p.set(k, String(v));
  }
  const s = p.toString();
  return s ? `?${s}` : "";
}

/** Where the server has the API of the database this dashboard is about: an org's is below its own URL. */
export const API_ROOT = ORG ? `/api/orgs/${ORG}` : "";

/** `fetch` with `Authorization: Bearer <admin access token>`, retrying once with a refreshed token on 401. */
export async function adminFetch(auth: RxFerrixAuth, path: string, init: RequestInit = {}): Promise<Response> {
  for (let attempt = 0; ; attempt++) {
    const token = await auth.getAccessToken({ forceRefresh: attempt > 0 });
    if (!token) throw new RxFerrixError("Not signed in", { code: "unauthenticated" });
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${token}`);
    const res = await fetch(API_ROOT + path, { ...init, headers });
    if (res.status === 401 && attempt === 0) continue;
    if (!res.ok) {
      const body = (await res.json().catch(() => null)) as { errorMessage?: string; errorData?: { code: string } } | null;
      throw new RxFerrixError(body?.errorMessage ?? `HTTP ${res.status}`, body?.errorData ?? { code: "http_error" });
    }
    return res;
  }
}

async function getJson<T>(auth: RxFerrixAuth, path: string): Promise<T> {
  return (await (await adminFetch(auth, path)).json()) as T;
}

/** A `POST` of `body` as JSON (or of nothing). */
function post(auth: RxFerrixAuth, path: string, body?: unknown): Promise<Response> {
  if (body === undefined) return adminFetch(auth, path, { method: "POST" });
  return adminFetch(auth, path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

async function postJson<T>(auth: RxFerrixAuth, path: string, body?: unknown): Promise<T> {
  return (await (await post(auth, path, body)).json()) as T;
}

/** The status of an optional feature (`{ enabled, … }`), or null when it is off. */
async function statusOf<T>(auth: RxFerrixAuth, path: string): Promise<T | null> {
  const { enabled, ...status } = await getJson<{ enabled: boolean }>(auth, path);
  return enabled ? (status as T) : null;
}

export async function fetchLogs(auth: RxFerrixAuth, filter: LogFilter): Promise<LogEntry[]> {
  return (await getJson<{ entries: LogEntry[] }>(auth, `/api/admin/logs${filterQuery(filter)}`)).entries;
}

/**
 * `DELETE /api/admin/logs`: delete the executions recorded so far, of one function or all of them. Returns
 * how many (`deleted`), or null when it takes long: the server then goes on in the background, up to the id `upTo`.
 */
export async function clearLogs(auth: RxFerrixAuth, path?: string | null): Promise<{ deleted: number | null; upTo?: number }> {
  const query = path ? `?path=${encodeURIComponent(path)}` : "";
  const res = await adminFetch(auth, `/api/admin/logs${query}`, { method: "DELETE" });
  return (await res.json()) as { deleted: number | null; upTo?: number };
}

/** How a clear of `path` up to the id `upTo` that goes on in the background is doing; `failed`: it ended before its end. */
export async function clearState(auth: RxFerrixAuth, path: string, upTo: number): Promise<"running" | "done" | "failed"> {
  const query = filterQuery({ path, limit: 1, beforeId: upTo + 1 });
  const r = await getJson<{ entries: LogEntry[]; clearing: boolean }>(auth, `/api/admin/logs${query}`);
  return r.entries.length === 0 ? "done" : r.clearing ? "running" : "failed";
}

/** `GET /api/admin/logs/trace/{traceId}`: every execution of one trace (its top-level execution and nested calls). */
export async function fetchTrace(auth: RxFerrixAuth, traceId: number, span?: number): Promise<LogEntry[]> {
  // Past 1000 executions, the root, `span` and the calls it made are the ones always returned.
  const query = span ? `?span=${span}` : "";
  return (await getJson<{ entries: LogEntry[] }>(auth, `/api/admin/logs/trace/${traceId}${query}`)).entries;
}

/** `GET /api/admin/reruns`: the subscription queries the commit at `ts` made run again. */
export function fetchReruns(auth: RxFerrixAuth, ts: number): Promise<CommitReruns> {
  return getJson(auth, `/api/admin/reruns?ts=${ts}`);
}

/** `GET /api/admin/job-history`: finished jobs moved out of `_scheduled_jobs`, most recently finished first. */
export async function fetchJobHistory(auth: RxFerrixAuth, filter: JobHistoryFilter): Promise<ScheduledJob[]> {
  return (await getJson<{ jobs: ScheduledJob[] }>(auth, `/api/admin/job-history${filterQuery(filter)}`)).jobs;
}

/** `POST /api/admin/job-history/retry`: run a job from the history again (a new job, due now). Its id. */
export async function retryFromHistory(auth: RxFerrixAuth, id: string): Promise<string> {
  return (await postJson<{ id: string }>(auth, "/api/admin/job-history/retry", { id })).id;
}

/** `GET /api/admin/stats`; the per-function stats without background work with `excludeBackground`. */
export async function fetchStats(auth: RxFerrixAuth, opts: { excludeBackground?: boolean } = {}): Promise<Stats> {
  return getJson<Stats>(auth, `/api/admin/stats${opts.excludeBackground ? "?excludeBackground=true" : ""}`);
}

/** `GET /api/admin/stats/large-documents`: the documents over 64 KiB, largest first (from an index: cheap to poll). */
export function fetchLargeDocuments(auth: RxFerrixAuth, limit = 20): Promise<LargeDocuments> {
  return getJson(auth, `/api/admin/stats/large-documents?limit=${limit}`);
}

/** `GET /api/admin/stats/table-documents`: how many documents each table has. */
export function fetchTableDocuments(auth: RxFerrixAuth): Promise<TableDocuments> {
  return getJson(auth, "/api/admin/stats/table-documents");
}

/** `GET /api/admin/client-ip`: this request's client IP as the server resolves it, and the proxy headers it carried. */
export function fetchClientIp(auth: RxFerrixAuth): Promise<ClientIp> {
  return getJson(auth, "/api/admin/client-ip");
}

export interface TailHandlers {
  /** The stream is connected (after every (re)connect). */
  onReady(): void;
  onEntry(entry: LogEntry): void;
  /** The server skipped `n` entries because this client fell behind. */
  onLagged(n: number): void;
  onStatus(status: "connecting" | "live" | "error", error?: string): void;
}

/**
 * Follow the live tail until `signal` aborts. Reconnects (with a fresh token) when the stream ends, which it does
 * when the access token expires, or fails.
 */
export async function tailLogs(auth: RxFerrixAuth, filter: LogFilter, handlers: TailHandlers, signal: AbortSignal) {
  let delay = 500;
  while (!signal.aborted) {
    handlers.onStatus("connecting");
    try {
      const res = await adminFetch(auth, `/api/admin/logs/stream${filterQuery(filter)}`, { signal });
      for await (const e of readSse(res, signal)) {
        if (e.event === "ready") {
          delay = 500;
          handlers.onStatus("live");
          handlers.onReady();
        } else if (e.event === "log") handlers.onEntry(JSON.parse(e.data) as LogEntry);
        else if (e.event === "lagged") handlers.onLagged(Number(e.data));
      }
    } catch (e) {
      if (signal.aborted) return;
      handlers.onStatus("error", errorText(e));
      delay = Math.min(delay * 2, 10_000);
    }
    if (signal.aborted) return;
    await new Promise((r) => setTimeout(r, delay));
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// Per-function time series (the Functions page's charts)

export interface TimeseriesOptions {
  /** One function, or every app function when omitted. */
  path?: string | null;
  /** Bucket size in ms. */
  bucket: number;
  since: number;
  until?: number;
  /** Leave out scheduled jobs (crons and workflow steps included) and the functions they call. */
  excludeBackground?: boolean;
}

function windowQuery(opts: TimeseriesOptions): URLSearchParams {
  const p = new URLSearchParams({ bucket: String(opts.bucket), since: String(Math.floor(opts.since)) });
  if (opts.path) p.set("path", opts.path);
  if (opts.until !== undefined) p.set("until", String(Math.ceil(opts.until)));
  if (opts.excludeBackground) p.set("excludeBackground", "true");
  return p;
}

export function fetchTimeseries(auth: RxFerrixAuth, opts: TimeseriesOptions): Promise<Timeseries> {
  return getJson(auth, `/api/admin/stats/timeseries?${windowQuery(opts)}`);
}

/** `GET /api/admin/stats/phases`: one function's time by phase (`path` required). */
export async function fetchPhases(auth: RxFerrixAuth, opts: TimeseriesOptions & { path: string }): Promise<PhaseSeries> {
  return getJson<PhaseSeries>(auth, `/api/admin/stats/phases?${windowQuery(opts)}`);
}

/** `GET /api/admin/stats/writer`: the functions whose mutations held the writer longest in `[since, until)`. */
export async function fetchWriterHolders(auth: RxFerrixAuth, since: number, until: number, limit = 3): Promise<WriterHolder[]> {
  const p = new URLSearchParams({ since: String(Math.floor(since)), until: String(Math.ceil(until)), limit: String(limit) });
  return (await getJson<{ holders: WriterHolder[] }>(auth, `/api/admin/stats/writer?${p}`)).holders;
}

// ---------------------------------------------------------------------------------------------------------------------
// Downloads: fetched with the bearer token (never a token in a URL), then saved from a blob.

export interface Download {
  blob: Blob;
  filename: string;
}

/** The file name of a `Content-Disposition` header (`filename*=UTF-8''…` preferred), else `fallback`. */
export function filenameFromDisposition(header: string | null, fallback: string): string {
  if (!header) return fallback;
  const star = /filename\*\s*=\s*UTF-8''([^;]+)/i.exec(header);
  if (star) {
    try {
      return decodeURIComponent(star[1]!.trim());
    } catch {
      // fall through to the plain parameter
    }
  }
  const plain = /filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;\s]+))/i.exec(header);
  const name = plain?.[1]?.replace(/\\(.)/g, "$1") ?? plain?.[2];
  // Never let a server-provided name carry a path.
  return name ? name.replace(/[/\\]/g, "_") : fallback;
}

async function download(request: Promise<Response>, fallback: string): Promise<Download> {
  const res = await request;
  const blob = await res.blob();
  return { blob, filename: filenameFromDisposition(res.headers.get("content-disposition"), fallback) };
}

/** Hand a downloaded blob to the browser as a file to save. */
export function saveBlob({ blob, filename }: Download, doc: Document = document): void {
  const url = URL.createObjectURL(blob);
  const a = doc.createElement("a");
  a.href = url;
  a.download = filename;
  a.rel = "noopener";
  a.style.display = "none";
  doc.body.appendChild(a);
  a.click();
  a.remove();
  // Revoking right away can cancel the download in some browsers.
  setTimeout(() => URL.revokeObjectURL(url), 60_000);
}

/**
 * `GET /api/admin/export/{table}?format=…`: the whole table from one snapshot (secrets of system tables masked).
 * `spreadsheet` (CSV only): text a spreadsheet would run as a formula gets a leading `'`.
 */
export function exportTable(
  auth: RxFerrixAuth,
  table: string,
  format: ExportFormat,
  spreadsheet = false,
): Promise<Download> {
  const variant = spreadsheet ? "&spreadsheet=true" : "";
  // A name of its own: importing the spreadsheet file as the table's CSV would write its `'`s back.
  const name = spreadsheet ? `${table}.sheet.${format}` : `${table}.${format}`;
  return download(adminFetch(auth, `/api/admin/export/${encodeURIComponent(table)}?format=${format}${variant}`), name);
}

/** `POST /api/admin/import/{table}?mode=…&format=…` with a JSONL or CSV body (CSV as exported, with a header). */
export async function importTable(
  auth: RxFerrixAuth,
  table: string,
  mode: ImportMode,
  body: Blob | string,
  format: ExportFormat = "jsonl",
): Promise<ImportReport> {
  const res = await adminFetch(auth, `/api/admin/import/${encodeURIComponent(table)}?mode=${mode}&format=${format}`, {
    method: "POST",
    headers: { "Content-Type": format === "csv" ? "text/csv" : "application/x-ndjson" },
    body,
  });
  return (await res.json()) as ImportReport;
}

/** The import format a file name suggests: `.csv` is CSV, anything else JSONL. */
export function importFormatOf(name: string): ExportFormat {
  return /\.csv$/i.test(name) ? "csv" : "jsonl";
}

// ---------------------------------------------------------------------------------------------------------------------
// Backups

export async function listBackups(auth: RxFerrixAuth): Promise<BackupListing> {
  type Answer = Partial<BackupListing> & { target: string; backups: BackupInfo[] };
  const r = await getJson<Answer>(auth, "/api/admin/backups");
  return { pendingRestore: null, restart: { available: false, exitCode: null }, replication: null, ...r };
}

/** `GET /api/admin/replication`: the replication status, or null when replication is off. */
export async function getReplication(auth: RxFerrixAuth): Promise<ReplicationStatus | null> {
  return statusOf<ReplicationStatus>(auth, "/api/admin/replication");
}

/** `POST /api/admin/replication/snapshot`: take a snapshot of the current generation now. */
export function replicationSnapshot(auth: RxFerrixAuth): Promise<ReplicationSnapshot> {
  return postJson(auth, "/api/admin/replication/snapshot");
}

/** Which point a point-in-time restore restores: a commit ts or a time (ms), in a generation (default: the newest). */
export interface PointInTimeRequest {
  toTs?: number;
  toTime?: number;
  generation?: string;
}

/**
 * `POST /api/admin/restore/point-in-time`: restore the replicated state at a commit ts or time (the newest snapshot
 * before it plus the journal up to it), check it like a backup, and stage it for the next start.
 */
export function stagePointInTime(auth: RxFerrixAuth, point: PointInTimeRequest): Promise<RestoreState> {
  return postJson(auth, "/api/admin/restore/point-in-time", point);
}

/** The pending restore and restart availability, as the staging endpoints answer. */
export type RestoreState = Pick<BackupListing, "pendingRestore" | "restart">;

/**
 * `POST /api/admin/backups/{name}/restore`: validate a stored backup completely (checksums, SQLite integrity, schema,
 * indexes) and stage it to replace the database at the next start. Throws with the reason when it can't be restored.
 */
export function stageRestore(auth: RxFerrixAuth, name: string): Promise<RestoreState> {
  return postJson(auth, `/api/admin/backups/${encodeURIComponent(name)}/restore`);
}

/** `POST /api/admin/restore?name=…` with an archive from this computer: the same validation and staging. */
export async function uploadRestore(auth: RxFerrixAuth, file: Blob, name: string): Promise<RestoreState> {
  const res = await adminFetch(auth, `/api/admin/restore?name=${encodeURIComponent(name)}`, {
    method: "POST",
    headers: { "Content-Type": "application/zstd" },
    body: file,
  });
  return (await res.json()) as RestoreState;
}

/** `DELETE /api/admin/restore`: cancel the staged restore. */
export async function cancelRestore(auth: RxFerrixAuth): Promise<void> {
  await adminFetch(auth, "/api/admin/restore", { method: "DELETE" });
}

/** `POST /api/admin/restore/restart`: the server shuts down gracefully and exits for its supervisor to restart it. */
export function restartServer(auth: RxFerrixAuth): Promise<{ restarting: boolean; exitCode: number }> {
  return postJson(auth, "/api/admin/restore/restart");
}

/** Resolves once `GET /api/health` answers again after it stopped answering (or after `timeoutMs`: `false`). */
export async function waitForRestart(timeoutMs = 120_000, interval = 500): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let wentDown = false;
  while (Date.now() < deadline) {
    try {
      const ok = (await fetch("/api/health", { cache: "no-store" })).ok;
      if (ok && wentDown) return true;
      if (!ok) wentDown = true;
    } catch {
      wentDown = true;
    }
    await new Promise((r) => setTimeout(r, interval));
  }
  return false;
}

/** Resolves once an org's staged restore is applied, or failed: its database is closed and opened again for it. */
export async function waitForOrgRestore(auth: RxFerrixAuth, timeoutMs = 60_000, interval = 500): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, interval));
    // Refused for a moment while it is closed.
    const state = await getJson<RestoreState>(auth, "/api/admin/restore").catch(() => null);
    if (state && (!state.pendingRestore || state.pendingRestore.error)) return true;
  }
  return false;
}

export async function createBackup(
  auth: RxFerrixAuth,
  options: { includeAux: boolean; includeFiles: boolean },
): Promise<BackupInfo> {
  return postJson<BackupInfo>(auth, "/api/admin/backups", options);
}

export function downloadBackup(auth: RxFerrixAuth, name: string): Promise<Download> {
  return download(adminFetch(auth, `/api/admin/backups/${encodeURIComponent(name)}`), name);
}

export async function deleteBackup(auth: RxFerrixAuth, name: string): Promise<void> {
  await adminFetch(auth, `/api/admin/backups/${encodeURIComponent(name)}`, { method: "DELETE" });
}

/** `GET /api/admin/orgs`: how many org databases are open, or null for an app without orgs. */
export function fetchOrgsStatus(auth: RxFerrixAuth): Promise<OrgsStatus | null> {
  return statusOf<OrgsStatus>(auth, "/api/admin/orgs");
}

/** `GET /api/admin/servers`: the servers that elect their primary, or null on a server of its own. */
export function fetchServers(auth: RxFerrixAuth): Promise<ClusterStatus | null> {
  return statusOf<ClusterStatus>(auth, "/api/admin/servers");
}

/** `DELETE /api/admin/servers/{name}`: have it leave. It goes on until what it has is elsewhere. */
export async function removeServer(auth: RxFerrixAuth, name: string): Promise<void> {
  await adminFetch(auth, `/api/admin/servers/${encodeURIComponent(name)}`, { method: "DELETE" });
}

/** `POST /api/admin/servers/{name}/keep`: one that is leaving stays after all. */
export async function keepServer(auth: RxFerrixAuth, name: string): Promise<void> {
  await post(auth, `/api/admin/servers/${encodeURIComponent(name)}/keep`);
}

/** `GET /api/admin/key`: which keys the servers go by, and what there is to do next. */
export function fetchKey(auth: RxFerrixAuth): Promise<KeyStanding> {
  return getJson<KeyStanding>(auth, "/api/admin/key");
}

/** `POST /api/admin/key`: make a new key, which is to replace the one in use. */
export function replaceKey(auth: RxFerrixAuth, password: string): Promise<KeyStanding> {
  return postJson<KeyStanding>(auth, "/api/admin/key", { password });
}

/** `POST /api/admin/key/next`: have the servers do the next thing, if it is theirs to do. */
export async function nextKeyStep(auth: RxFerrixAuth): Promise<void> {
  await post(auth, "/api/admin/key/next");
}

// ---------------------------------------------------------------------------------------------------------------------
// Impersonation

/**
 * `POST /api/admin/impersonate`: a short-lived session of `user`. The tokens are dropped here: only the app URL
 * (which carries them in its fragment, to be opened in a new tab) and the expiry are kept.
 */
export async function impersonate(
  auth: RxFerrixAuth,
  body: { user: string; ttlSeconds: number; redirectTo?: string | null },
): Promise<Impersonation> {
  const r = await postJson<Impersonation>(auth, "/api/admin/impersonate", body);
  return { userId: r.userId, sessionId: r.sessionId, expiresAt: r.expiresAt, url: r.url ?? null };
}

// ---------------------------------------------------------------------------------------------------------------------
// Analytics (`--olap`)

/** `GET /api/admin/olap`: the analytics copy's status, or null when the server runs without `--olap`. */
export async function getOlap(auth: RxFerrixAuth): Promise<OlapStatus | null> {
  return statusOf<OlapStatus>(auth, "/api/admin/olap");
}

/** `POST /api/admin/olap/query`: one SELECT over the analytics copy (the sandbox of `ctx.olap`; audited). */
export function olapQuery(auth: RxFerrixAuth, sql: string, params: Json[] = []): Promise<OlapResult> {
  return postJson(auth, "/api/admin/olap/query", { sql, params });
}

/** The whole result of one SELECT as a CSV or Parquet file. */
export function olapExport(auth: RxFerrixAuth, sql: string, format: "csv" | "parquet", params: Json[] = []): Promise<Download> {
  return download(post(auth, "/api/admin/olap/query", { sql, params, format }), `query.${format}`);
}

/** `POST /api/admin/olap/rebuild`: rebuild every table of the copy from a snapshot, in the background. */
export async function olapRebuild(auth: RxFerrixAuth): Promise<void> {
  await post(auth, "/api/admin/olap/rebuild");
}
