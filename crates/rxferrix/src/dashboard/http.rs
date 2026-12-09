//! Admin-only HTTP endpoints for data that lives outside the reactive database: the execution log and the job
//! history (`aux.db`), and server stats.
//!
//! - `GET /api/admin/logs?<LogFilter>`: history, newest first. `{ "entries": [LogEntry] }`.
//! - `GET /api/admin/logs/stream?<LogFilter>`: live tail as Server-Sent Events (`event: ready`, then one
//!   `event: log` per entry with the `LogEntry` as JSON, `event: lagged` with the number of skipped entries when the
//!   client fell behind, `event: expired` right before the stream ends at the access token's expiry, and
//!   `event: revoked` when it ends because the admin's session ended: signed out or revoked).
//! - `GET /api/admin/logs/trace/{traceId}?span=<spanId>`: every execution of one trace (a top-level execution and the
//!   nested calls it made, `traceId` being the top-level one's span id), oldest first: `{ "entries": [LogEntry] }`
//!   (empty for an unknown or trimmed trace). At most 1000; past that, the top-level execution, `span` and the calls
//!   `span` made are always included.
//! - `GET /api/admin/stats?since=<ms>&excludeBackground=<bool>`: per-function stats since `since` (default: the last
//!   24 hours), an overview, and the analytics copy's status (`olap`, null without `--olap`).
//! - `GET /api/admin/stats/timeseries?path=<fn>&bucket=<1m|15m|1h|ms>&since=<ms>&until=<ms>&excludeBackground=<bool>`:
//!   calls, errors and p50/p95/max duration per time bucket for one function (or every app function without `path`),
//!   oldest first, only buckets with executions: `{ path, bucket, since, until, points: [TimePoint] }`. Defaults: the
//!   last hour in 1-minute buckets; at most 1500 buckets (400 `invalid_request` otherwise).
//! - `GET /api/admin/stats/phases?path=<fn>&bucket=..&since=..&until=..&excludeBackground=<bool>`: where one
//!   function's time went (`path` required; the other parameters as for the time series): per bucket the average
//!   execution and the average of its slowest 5% split into writer wait, commit, database, nested calls, timed steps
//!   and the function's own code, and the same over the window for the executions around the median and the slowest
//!   5%: `{ path, bucket, since, until, calls, p50Us, p95Us, typical, slow, points: [PhasePoint] }`.
//! - `GET /api/admin/stats/writer?since=<ms>&until=<ms>&limit=<n>`: the functions whose mutations held the writer
//!   longest in the window (default the last hour), longest first, at most `limit` (5, at most 50): `{ holders:
//!   [WriterHolder] }`.
//! - `GET /api/admin/stats/documents?limit=<n>`: how large each table's documents are and the largest documents, at
//!   one snapshot: `{ ts, warnBytes, tables: [{ table, documents, bytes, largest }], largest: [{ table, id, bytes }]
//!   }` (bytes of JSON; `tables` by `bytes`, largest first; `largest` at most `limit`, default 20, at most 200).
//!   Reads every document's length (not its JSON), so it takes a moment on a large database: one scan at a time, on a
//!   connection of its own rather than a query reader; not polled.
//! - `GET /api/admin/reruns?ts=<commit ts>`: the subscription queries the mutation that committed at `ts` made run
//!   again, as far as the subscription manager could tell, kept in memory for the last 5000 reruns
//!   (`crate::sync::subscriptions::Reruns`): `{ ts, total, partial, reruns: [Rerun] }`.
//! - `GET /api/admin/job-history?<HistoryFilter>`: finished jobs moved out of `_scheduled_jobs`
//!   (`crate::scheduler::history`), most recently finished first: `{ "jobs": [Doc<ScheduledJob>] }`. Query parameters:
//!   `state` (`success|failed|canceled`), `path`, `limit` (50, at most 500), and `beforeCompletedAt` with `beforeId`
//!   (the last job of the previous page).
//! - `POST /api/admin/job-history/retry` with `{ "id": "<job id>" }`: schedule a job from the history again, due now,
//!   as `_system/scheduler:run_job_now` does for a finished job in `_scheduled_jobs`: `{ "id": "<new job id>" }`; 404
//!   `not_found` when the history has no such job.
//!
//! `excludeBackground` (here and in `LogFilter`) leaves out scheduled jobs (crons and workflow steps included) and the
//! functions they call: what is left is what clients ran.
//! - `GET /api/admin/client-ip`: the caller's IP as RxFerrix resolves it, to check the trusted proxy headers
//!   (`trustedProxy` setting): `{ ip, header, peer, proxyHeaders: [{ name, value }] }`. `header` is the trusted
//!   header the IP came from (null: the peer address); `proxyHeaders` lists the well-known client IP headers present
//!   on the request, and any trusted one, as received.
//!
//! **Authentication**: every endpoint requires `Authorization: Bearer <access token>` whose `adm` claim is set
//! (an admin session): 401 `unauthenticated` without a token, 401 `invalid_token` for a bad, expired or revoked one,
//! 403 `forbidden` for a user token. This includes the SSE stream: the dashboard reads it with `fetch()` and a
//! streamed body rather than `EventSource` (which can't send headers), so no token ever appears in a URL (and thus
//! in proxy or server logs). The stream ends when the access token expires; the client reconnects with a fresh one.
//!
//! `LogFilter` query parameters: `pathPrefix`, `path` (one function), `kind` (`query|mutation|action`), `outcome`
//! (`success|userError|serverError`), `since`, `minDurationUs` (only executions that took at least this long), `limit`,
//! `beforeId`, `identity`, `excludeSystem`, `excludeBackground`, `topLevel` (leave out nested executions, which their
//! caller's trace shows).

use std::convert::Infallible;
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::broadcast::error::RecvError;

use crate::auth::{AuthFailure, Authenticated, SessionWatch};
use crate::exec_log::LogFilter;
use crate::id::Id;
use crate::runtime::App;
use crate::scheduler::{HistoryFilter, ScheduledJob};

/// The `/api/admin/*` routes, merged into the main router by `server::router`.
pub fn routes() -> Router<App> {
    Router::new()
        .route("/api/admin/logs", get(logs))
        .route("/api/admin/logs/stream", get(logs_stream))
        .route("/api/admin/logs/trace/{trace_id}", get(log_trace))
        .route("/api/admin/stats", get(stats))
        .route("/api/admin/stats/timeseries", get(timeseries))
        .route("/api/admin/stats/phases", get(phases))
        .route("/api/admin/stats/writer", get(writer_holders))
        .route("/api/admin/stats/documents", get(document_sizes))
        .route("/api/admin/reruns", get(reruns))
        .route("/api/admin/job-history", get(job_history))
        .route("/api/admin/job-history/retry", axum::routing::post(retry_from_history))
        .route("/api/admin/client-ip", get(client_ip))
        .route("/api/admin/impersonate", axum::routing::post(super::impersonate::impersonate))
}

fn no_store() -> [(header::HeaderName, &'static str); 1] {
    [(header::CACHE_CONTROL, "no-store")]
}

/// The caller's admin session, or the failure (401 without or with a bad token, 403 for a user token).
pub async fn require_admin(app: &App, headers: &HeaderMap) -> Result<Authenticated, Box<AuthFailure>> {
    require_admin_watched(app, headers, false).await.map(|(a, _)| a)
}

/// [`require_admin`], plus (with `watch`) a watch on the admin's session for streams that must end when it does.
pub(crate) async fn require_admin_watched(
    app: &App,
    headers: &HeaderMap,
    watch: bool,
) -> Result<(Authenticated, Option<SessionWatch>), Box<AuthFailure>> {
    let Some(token) = crate::auth::http::bearer_token(headers) else {
        return Err(Box::new(AuthFailure::new(
            401,
            crate::auth::UNAUTHENTICATED,
            "An administrator access token is required",
        )));
    };
    let failure = |e| Box::new(crate::auth::http::token_failure(e));
    let (auth, session) = if watch {
        app.auth().authenticate_watched(app, token).await.map_err(failure)?
    } else {
        (app.auth().authenticate(app, token).await.map_err(failure)?, None)
    };
    if auth.identity.admin_id.is_none() {
        return Err(Box::new(AuthFailure::new(403, crate::auth::FORBIDDEN, "Only administrators may do this")));
    }
    Ok((auth, session))
}

fn bad_query(e: impl std::fmt::Display) -> Response {
    AuthFailure::new(400, "invalid_request", format!("Invalid query string: {e}")).into_response()
}

async fn logs(
    State(app): State<App>,
    headers: HeaderMap,
    filter: Result<Query<LogFilter>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(filter) = match filter {
        Ok(f) => f,
        Err(e) => return bad_query(e),
    };
    match app.logs().query(filter).await {
        Ok(entries) => (no_store(), axum::Json(json!({ "entries": entries }))).into_response(),
        Err(e) => {
            tracing::error!("admin logs query failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(serde::Deserialize)]
struct TraceQuery {
    span: Option<u64>,
}

async fn log_trace(
    State(app): State<App>,
    headers: HeaderMap,
    trace_id: Result<axum::extract::Path<u64>, axum::extract::rejection::PathRejection>,
    q: Result<Query<TraceQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let axum::extract::Path(trace_id) = match trace_id {
        Ok(id) => id,
        Err(e) => return AuthFailure::new(400, "invalid_request", format!("Invalid trace id: {e}")).into_response(),
    };
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    match app.logs().trace(trace_id, q.span).await {
        Ok(entries) => (no_store(), axum::Json(json!({ "entries": entries }))).into_response(),
        Err(e) => {
            tracing::error!("admin log trace query failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

async fn job_history(
    State(app): State<App>,
    headers: HeaderMap,
    filter: Result<Query<HistoryFilter>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(filter) = match filter {
        Ok(f) => f,
        Err(e) => return bad_query(e),
    };
    if filter.before_completed_at.is_some() != filter.before_id.is_some() {
        return bad_query("pass both `beforeCompletedAt` and `beforeId`, or neither");
    }
    match app.job_history(filter).await {
        Ok(jobs) => (no_store(), axum::Json(json!({ "jobs": jobs }))).into_response(),
        Err(e) => {
            tracing::error!("admin job history query failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(Deserialize)]
struct RetryRequest {
    id: String,
}

async fn retry_from_history(
    State(app): State<App>,
    headers: HeaderMap,
    body: Result<axum::Json<RetryRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let not_found =
        |id: &str| AuthFailure::new(404, "not_found", format!("The job history has no job {id}")).into_response();
    let id = match body {
        Ok(axum::Json(r)) => r.id,
        Err(e) => return AuthFailure::new(400, "invalid_request", format!("Invalid body: {e}")).into_response(),
    };
    let Ok(job_id) = id.parse::<Id<ScheduledJob>>() else { return not_found(&id) };
    let result: crate::Result<Option<Id<ScheduledJob>>> = async {
        let Some(job) = app.job_history_get(job_id).await? else { return Ok(None) };
        let now = app.db().clock().now_ms();
        let new = crate::scheduler::store::write(&app, |db| async move {
            crate::scheduler::store::insert(&db, crate::scheduler::rerun(job.value, now)?, now).await
        })
        .await?;
        Ok(Some(new))
    }
    .await;
    match result {
        Ok(Some(new)) => (no_store(), axum::Json(json!({ "id": new.to_string() }))).into_response(),
        Ok(None) => not_found(&id),
        Err(e) => match e.downcast_ref::<crate::UserError>() {
            Some(user) => AuthFailure::new(400, &user.code, user.message.clone()).into_response(),
            None => {
                tracing::error!("retrying a job from the history failed: {e:#}");
                AuthFailure::new(500, "server_error", "Server Error").into_response()
            }
        },
    }
}

async fn logs_stream(
    State(app): State<App>,
    headers: HeaderMap,
    filter: Result<Query<LogFilter>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let (auth, session) = match require_admin_watched(&app, &headers, true).await {
        Ok(a) => a,
        Err(failure) => return failure.into_response(),
    };
    let Query(filter) = match filter {
        Ok(f) => f,
        Err(e) => return bad_query(e),
    };
    let left = auth.expires_at.duration_since(SystemTime::now()).unwrap_or_default();
    let expires = tokio::time::Instant::now() + left;
    struct Tail {
        rx: tokio::sync::broadcast::Receiver<crate::LogEntry>,
        filter: LogFilter,
        expires: tokio::time::Instant,
        /// Ends the stream (`event: revoked`) as soon as the admin's session ends.
        session: Option<SessionWatch>,
        done: bool,
    }
    let tail = Tail { rx: app.logs().subscribe(), filter, expires, session, done: false };
    let closing = app.clone();
    let entries = futures::stream::unfold(tail, move |mut t| {
        let closing = closing.clone();
        async move {
            loop {
                if t.done {
                    return None;
                }
                let revoked = t.session.as_ref().map(|s| s.ended());
                let event = tokio::select! {
                    _ = tokio::time::sleep_until(t.expires) => {
                        t.done = true;
                        Event::default().event("expired").data("access token expired")
                    }
                    // The server is shutting down: end the stream so the graceful shutdown doesn't wait for it.
                    _ = closing.closed() => return None,
                    _ = async { match revoked { Some(r) => r.await, None => std::future::pending().await } } => {
                        t.done = true;
                        Event::default().event("revoked").data(crate::auth::revocation::SESSION_ENDED)
                    }
                    received = t.rx.recv() => match received {
                        Ok(entry) if t.filter.matches(&entry) => match Event::default().event("log").json_data(&entry) {
                            Ok(e) => e,
                            Err(_) => continue,
                        },
                        Ok(_) => continue,
                        Err(RecvError::Lagged(n)) => Event::default().event("lagged").data(n.to_string()),
                        Err(RecvError::Closed) => return None,
                    }
                };
                return Some((Ok::<_, Infallible>(event), t));
            }
        }
    });
    let ready = futures::stream::once(async { Ok::<_, Infallible>(Event::default().event("ready").data("{}")) });
    let sse = Sse::new(ready.chain(entries)).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)));
    // `X-Accel-Buffering: no` keeps nginx-style proxies from buffering the stream.
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store"), (header::HeaderName::from_static("x-accel-buffering"), "no")],
        sse,
    )
        .into_response()
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct StatsQuery {
    since: Option<i64>,
    exclude_background: bool,
}

/// Headers proxies and CDNs commonly put the client IP in, reported by `client-ip` when present.
const PROXY_HEADERS: &[&str] = &[
    "cf-connecting-ip",
    "true-client-ip",
    "fly-client-ip",
    "fastly-client-ip",
    "x-real-ip",
    "x-client-ip",
    "x-cluster-client-ip",
    "x-envoy-external-address",
    "x-forwarded-for",
    "forwarded",
];

async fn client_ip(State(app): State<App>, extensions: axum::http::Extensions, headers: HeaderMap) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let peer = extensions.get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|c| c.0.ip());
    let effective = app.auth().current();
    let (ip, header) = crate::auth::http::client_ip(&effective.proxy, &headers, peer);
    let mut names: Vec<&str> = PROXY_HEADERS.to_vec();
    names.extend(effective.proxy.headers.iter().map(|h| h.as_str()).filter(|h| !PROXY_HEADERS.contains(h)));
    let present: Vec<_> = names
        .into_iter()
        .filter_map(|name| {
            let values: Vec<&str> = headers.get_all(name).iter().filter_map(|v| v.to_str().ok()).collect();
            (!values.is_empty()).then(|| json!({ "name": name, "value": values.join(", ") }))
        })
        .collect();
    let body = json!({
        "ip": ip.map(|ip| ip.to_string()),
        "header": header.map(|h| h.as_str()),
        "peer": peer.map(|ip| ip.to_string()),
        "proxyHeaders": present,
    });
    (no_store(), axum::Json(body)).into_response()
}

fn file_size(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

async fn stats(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<StatsQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let now = crate::db::wall_clock_ms();
    let since = q.since.unwrap_or(now as i64 - 24 * 3600 * 1000);
    let result: crate::Result<serde_json::Value> = async {
        let functions = app.logs().stats(since, q.exclude_background).await?;
        let snapshot = app.db().snapshot().await?;
        let (ts, commit_time) = (snapshot.ts, snapshot.time);
        let documents = snapshot.with_conn(crate::db::storage::count_all_documents)?;
        drop(snapshot);
        let dir = app.dir();
        let files: Vec<_> = ["data.db", "data.db-wal", "aux.db", "aux.db-wal"]
            .iter()
            .map(|name| json!({ "name": name, "bytes": file_size(&dir.join(name)) }))
            .collect();
        let metrics = app.metrics();
        let subscriptions = metrics.subscription_stats();
        let (queue_depth, running_jobs) = crate::ops::metrics::scheduler_counts(&app).await?;
        let commits_per_second = app.db().write_log().commits_within(Duration::from_secs(10)) as f64 / 10.0;
        let olap = match app.olap() {
            Some(o) => json!(o.status(&app).await),
            None => serde_json::Value::Null,
        };
        Ok(json!({
            "since": since,
            "functions": functions,
            "olap": olap,
            "overview": {
                "now": now,
                "startedAt": app.started_at(),
                "version": env!("CARGO_PKG_VERSION"),
                "dev": app.options().dev,
                "ts": ts,
                "commitTime": commit_time,
                "tables": app.db().catalog().tables().count(),
                "documents": documents,
                "registeredFunctions": app.registry().list().len(),
                "sockets": metrics.sockets(),
                "subscriptions": metrics.subscriptions(),
                "sharedQueries": metrics.shared_queries(),
                "droppedLogEntries": app.logs().dropped(),
                "files": files,
                "commitsPerSecond": commits_per_second,
                "queueDepth": queue_depth,
                "runningJobs": running_jobs,
                "subscriptionRounds": subscriptions.rounds,
                "queryReruns": subscriptions.reruns,
                "cachedQueries": subscriptions.idle_queries,
                "cacheBytes": subscriptions.idle_bytes,
                "cacheHits": subscriptions.cache_hits,
                "cacheMisses": subscriptions.cache_misses,
                "metricsEnabled": app.options().ops.metrics.enabled,
            },
        }))
    }
    .await;
    match result {
        Ok(body) => (no_store(), axum::Json(body)).into_response(),
        Err(e) => {
            tracing::error!("admin stats failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct DocumentSizesQuery {
    limit: Option<usize>,
}

/// Default and maximum `limit` of `GET /api/admin/stats/documents`.
const LARGEST_DOCUMENTS: usize = 20;
const MAX_LARGEST_DOCUMENTS: usize = 200;

/// Held while `GET /api/admin/stats/documents` scans the database (by the scan itself, which goes on if the request is
/// dropped).
static DOCUMENT_SCAN: std::sync::LazyLock<std::sync::Arc<tokio::sync::Mutex<()>>> =
    std::sync::LazyLock::new(Default::default);

async fn document_sizes(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<DocumentSizesQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let limit = q.limit.unwrap_or(LARGEST_DOCUMENTS).min(MAX_LARGEST_DOCUMENTS);
    let result: crate::Result<serde_json::Value> = async {
        // A scan of every document: one at a time, off the async threads, on a connection of its own rather than one
        // of the query readers (a long scan would keep queries waiting for a reader).
        let one = DOCUMENT_SCAN.clone().lock_owned().await;
        let dir = app.dir().to_path_buf();
        let (ts, mut tables, largest) = tokio::task::spawn_blocking(move || -> crate::Result<_> {
            let _one = one;
            let txn = crate::ops::export::ReadTxn::open(&dir)?;
            let (tables, largest) = crate::db::storage::document_sizes(txn.conn(), limit)?;
            Ok((txn.ts()?, tables, largest))
        })
        .await
        .map_err(anyhow::Error::from)??;
        let catalog = app.db().catalog();
        let name = |number: u32| catalog.table_by_number(number).map_or_else(|| format!("#{number}"), |t| t.name.clone());
        // The app's tables without documents too (not the system tables: most of them are empty in most apps).
        for table in catalog.tables() {
            if !crate::dashboard::secrets::is_system_table(&table.name)
                && !tables.iter().any(|t| t.table_number == table.number)
            {
                tables.push(crate::db::storage::TableSize {
                    table_number: table.number,
                    documents: 0,
                    bytes: 0,
                    largest: 0,
                });
            }
        }
        tables.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.table_number.cmp(&b.table_number)));
        let tables: Vec<_> = tables
            .iter()
            .map(|t| json!({ "table": name(t.table_number), "documents": t.documents, "bytes": t.bytes, "largest": t.largest }))
            .collect();
        let largest: Vec<_> = largest
            .into_iter()
            .map(|(table, id, bytes)| {
                json!({ "table": name(table), "id": crate::id::DocId(id).to_string(), "bytes": bytes })
            })
            .collect();
        Ok(json!({ "ts": ts, "warnBytes": crate::db::WARN_DOC_BYTES, "tables": tables, "largest": largest }))
    }
    .await;
    match result {
        Ok(body) => (no_store(), axum::Json(body)).into_response(),
        Err(e) => {
            tracing::error!("admin document sizes failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct TimeseriesQuery {
    path: Option<String>,
    bucket: Option<String>,
    since: Option<i64>,
    until: Option<i64>,
    exclude_background: bool,
}

/// A bucket size: milliseconds (`60000`) or a number with a unit (`30s`, `1m`, `15m`, `1h`, `1d`).
fn parse_bucket(s: &str) -> Option<i64> {
    let s = s.trim();
    let (digits, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: i64 = digits.parse().ok().filter(|n| *n > 0)?;
    let ms = match unit {
        "" | "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    n.checked_mul(ms)
}

async fn timeseries(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<TimeseriesQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let Some(bucket_ms) = q.bucket.as_deref().map_or(Some(60_000), parse_bucket) else {
        return bad_query("`bucket` must be milliseconds or a duration such as 30s, 1m, 15m, 1h or 1d");
    };
    let until = q.until.unwrap_or(crate::db::wall_clock_ms() as i64 + 1);
    // Times before the epoch can't hold executions; clamping also keeps the bucket arithmetic in range.
    let since = q.since.unwrap_or(until.saturating_sub(3_600_000)).max(0);
    let path = q.path.filter(|p| !p.is_empty());
    let spec = crate::exec_log::TimeseriesSpec {
        path: path.clone(),
        since,
        until,
        bucket_ms,
        exclude_background: q.exclude_background,
    };
    if until <= since {
        return bad_query("`until` must be after `since`");
    }
    let buckets = crate::exec_log::bucket_count(since, until, bucket_ms);
    if buckets > crate::exec_log::MAX_TIMESERIES_BUCKETS as i128 {
        return bad_query(format!(
            "{buckets} buckets requested; at most {} (use a larger bucket or a shorter range)",
            crate::exec_log::MAX_TIMESERIES_BUCKETS
        ));
    }
    match app.logs().timeseries(spec).await {
        Ok(points) => (
            no_store(),
            axum::Json(json!({
                "path": path,
                "bucket": bucket_ms,
                "since": since.div_euclid(bucket_ms) * bucket_ms,
                "until": until,
                "points": points,
            })),
        )
            .into_response(),
        Err(e) => {
            tracing::error!("admin timeseries failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

/// `GET /api/admin/stats/phases`: one function's time by phase ([`crate::exec_log::Logs::phases`]).
async fn phases(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<TimeseriesQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let Some(path) = q.path.filter(|p| !p.is_empty()) else { return bad_query("`path` is required") };
    let Some(bucket_ms) = q.bucket.as_deref().map_or(Some(60_000), parse_bucket) else {
        return bad_query("`bucket` must be milliseconds or a duration such as 30s, 1m, 15m, 1h or 1d");
    };
    let until = q.until.unwrap_or(crate::db::wall_clock_ms() as i64 + 1);
    let since = q.since.unwrap_or(until.saturating_sub(3_600_000)).max(0);
    if until <= since {
        return bad_query("`until` must be after `since`");
    }
    let buckets = crate::exec_log::bucket_count(since, until, bucket_ms);
    if buckets > crate::exec_log::MAX_TIMESERIES_BUCKETS as i128 {
        return bad_query(format!(
            "{buckets} buckets requested; at most {} (use a larger bucket or a shorter range)",
            crate::exec_log::MAX_TIMESERIES_BUCKETS
        ));
    }
    let spec = crate::exec_log::TimeseriesSpec {
        path: Some(path.clone()),
        since,
        until,
        bucket_ms,
        exclude_background: q.exclude_background,
    };
    match app.logs().phases(spec).await {
        Ok(series) => {
            let mut body = serde_json::to_value(&series).unwrap_or_default();
            if let Some(o) = body.as_object_mut() {
                o.insert("path".into(), json!(path));
                o.insert("bucket".into(), json!(bucket_ms));
                o.insert("since".into(), json!(since.div_euclid(bucket_ms) * bucket_ms));
                o.insert("until".into(), json!(until));
            }
            (no_store(), axum::Json(body)).into_response()
        }
        Err(e) => {
            tracing::error!("admin phases failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct WriterQuery {
    since: Option<i64>,
    until: Option<i64>,
    limit: Option<usize>,
}

/// `GET /api/admin/stats/writer`: what held the writer in a window ([`crate::exec_log::Logs::writer_holders`]).
async fn writer_holders(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<WriterQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let until = q.until.unwrap_or(crate::db::wall_clock_ms() as i64 + 1);
    let since = q.since.unwrap_or(until.saturating_sub(3_600_000));
    if until <= since {
        return bad_query("`until` must be after `since`");
    }
    match app.logs().writer_holders(since, until, q.limit.unwrap_or(5).clamp(1, 50)).await {
        Ok(holders) => (no_store(), axum::Json(json!({ "holders": holders }))).into_response(),
        Err(e) => {
            tracing::error!("admin writer holders failed: {e:#}");
            AuthFailure::new(500, "server_error", "Server Error").into_response()
        }
    }
}

#[derive(serde::Deserialize)]
struct RerunsQuery {
    ts: u64,
}

/// The subscription queries the commit at `ts` made run again ([`crate::sync::subscriptions::Reruns`]), with the
/// index that invalidated each by name.
async fn reruns(
    State(app): State<App>,
    headers: HeaderMap,
    q: Result<Query<RerunsQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    if let Err(failure) = require_admin(&app, &headers).await {
        return failure.into_response();
    }
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad_query(e),
    };
    let catalog = app.db().catalog();
    let index_name = |id| {
        catalog.tables().find_map(|t| t.indexes.iter().find(|i| i.id == id).map(|i| format!("{}.{}", t.name, i.name)))
    };
    let reruns = app.subscriptions().reruns().of_commit(q.ts, index_name);
    (no_store(), axum::Json(reruns)).into_response()
}

#[cfg(test)]
mod tests {
    #[test]
    fn bucket_sizes() {
        use super::parse_bucket;
        assert_eq!(parse_bucket("60000"), Some(60_000));
        assert_eq!(parse_bucket("250ms"), Some(250));
        assert_eq!(parse_bucket("30s"), Some(30_000));
        assert_eq!(parse_bucket("15m"), Some(900_000));
        assert_eq!(parse_bucket("2h"), Some(7_200_000));
        assert_eq!(parse_bucket("1d"), Some(86_400_000));
        for bad in ["", "0", "m", "5x", "-1m", "1.5m", "99999999999999999999"] {
            assert_eq!(parse_bucket(bad), None, "{bad}");
        }
    }
}
