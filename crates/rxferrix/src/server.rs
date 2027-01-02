//! HTTP + WebSocket server (axum).
//!
//! - `GET  /api/sync`: the WebSocket sync protocol (docs/PROTOCOL.md).
//! - `POST /api/query | /api/mutation | /api/action`: the HTTP fallback, `{ "path", "args" }`.
//! - `GET  /api/health`.
//! - `/api/auth/*`: authentication (`crate::auth::http`).
//! - `POST /api/storage/upload`, `GET /api/storage/{id}`: file storage (`crate::storage::http`).
//! - `/api/admin/*`: admin-only logs and stats (`crate::dashboard::http`); backups, export and import
//!   (`crate::ops::http`).
//! - `GET /metrics`: Prometheus metrics when enabled (`crate::ops::metrics`).
//!
//! Requests and function calls are counted against the `rateLimits` setting's rules (`crate::settings::rate_limits`).
//!
//! `crate::ops::web::router` adds the app's own routes and static frontend around this router.
//! - `/_/`: the dashboard SPA (`crate::dashboard::assets`, feature `dashboard`; without it, a minimal `/_/setup`).

use std::future::Future;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;

use crate::error::ClientError;
use crate::ops::follow::Role;
use crate::runtime::{Api, App};
use crate::settings::rate_limits;
use crate::sync::protocol::{ClientMessage, ServerMessage};
use crate::sync::worker::{self, Inbound};

/// The axum router for `app`, with the endpoints [`crate::AppOptions::api`] leaves on.
pub fn router(app: App) -> Router {
    let api = app.options().api;
    let mut routes = Router::new().route("/api/health", get(health)).merge(crate::ops::http::metrics_routes());
    if api != Api::Off {
        routes = routes
            .route("/api/sync", get(sync_handler))
            .route("/api/query", post(http_query))
            .route("/api/mutation", post(http_mutation))
            .route("/api/action", post(http_action));
    }
    if app.org().is_some() {
        // Reached through the main app's router (`crate::orgs::forward`), which has the sign-in endpoints and what
        // every request goes through.
        if api != Api::Off {
            routes = routes.merge(crate::storage::http::upload_route()).merge(crate::storage::http::file_route());
        }
        if api == Api::Full {
            routes = routes.merge(crate::dashboard::http::database_routes()).merge(crate::ops::http::database_routes());
        }
        return routes.with_state(app);
    }
    if api != Api::Off {
        routes = routes.merge(match app.options().role {
            Role::Follower => passed_to_primary(&app),
            Role::Alone | Role::Primary => primarys_routes(api),
        });
        if app.org_registry().is_some() {
            routes = routes.nest_service("/api/orgs", axum::routing::any(crate::orgs::forward).with_state(app.clone()));
        }
    }
    if api == Api::Full {
        routes = routes.merge(crate::dashboard::http::client_ip_route()).merge(dashboard_ui());
    }
    routes
        // As one layer (the first is the outermost): each `layer` puts every route behind one more boxed service, and
        // axum clones all of them for each request.
        .layer((
            axum::middleware::from_fn_with_state(app.clone(), connection_close_while_draining),
            // Permissive CORS is fine: auth uses bearer tokens, never ambient cookies (the OAuth state cookie only
            // rides on top-level navigations, which CORS doesn't govern). Administrators can restrict origins at
            // runtime.
            cors(&app),
            // Inside CORS, so a browser can read a 429; preflights never count.
            axum::middleware::from_fn_with_state(app.clone(), rate_limits::limit_requests),
        ))
        .with_state(app)
}

/// The sign-in endpoints alone, for requests to an org's (`crate::orgs::forward`).
pub(crate) fn auth_router(app: App) -> Router {
    let mut routes = match app.options().role {
        Role::Follower => return auth_passed_to_primary(&app).with_state(app),
        Role::Alone | Role::Primary => crate::auth::http::routes(),
    };
    if app.options().api == Api::Full {
        routes = routes.merge(crate::auth::http::admin_routes());
    }
    routes.with_state(app)
}

/// What an org's URL has that doesn't open the org by itself (`crate::orgs::forward`): `app` is the main app.
pub(crate) fn org_socket_router(app: App) -> Router {
    Router::new().route("/api/health", get(health)).route("/api/sync", get(sync_handler)).with_state(app)
}

/// The endpoints that write, or that are about this server: a follower passes them on.
fn primarys_routes(api: Api) -> Router<App> {
    let mut routes = Router::new();
    if api != Api::Off {
        routes = routes
            .merge(crate::auth::http::routes())
            .merge(crate::storage::http::upload_route())
            .merge(crate::storage::http::file_route());
    }
    if api == Api::Full {
        routes = routes
            .merge(crate::auth::http::admin_routes())
            .merge(crate::dashboard::http::routes())
            .merge(crate::ops::http::routes());
    }
    routes
}

/// What a follower's clients get from the primary ([`crate::ops::follow::http`]), for the same endpoints.
fn passed_to_primary(app: &App) -> Router<App> {
    use crate::ops::follow::http::passed_on;
    let mut routes = auth_passed_to_primary(app).merge(passed_on(&["/api/storage/upload"]));
    if app.options().api == Api::Full {
        routes = routes.merge(passed_on(&["/api/admin/{*path}"]));
    }
    // Whatever can be presigned is a bucket, the same one from here. Other files only the primary may have.
    routes.merge(if app.storage().presigns_downloads() {
        crate::storage::http::file_route()
    } else {
        passed_on(&["/api/storage/{id}"])
    })
}

fn auth_passed_to_primary(app: &App) -> Router<App> {
    let routes = crate::ops::follow::http::passed_on(&["/api/auth/{*path}"]);
    if app.options().api == Api::Full {
        return routes;
    }
    // Off here, whatever the primary has.
    routes.route("/api/auth/admin/{*path}", axum::routing::any(StatusCode::NOT_FOUND))
}

/// The router for the requests followers pass on. CORS and the path rate limits have been applied there.
pub(crate) fn router_for_followers(app: &App) -> Router {
    primarys_routes(app.options().api).with_state(app.clone())
}

/// A follower that lost its primary, or is still catching up with it, answers 503, so that a load balancer sends its clients to another server.
async fn health(State(app): State<App>) -> Response {
    match app.primary().get().and_then(|p| p.stale()) {
        None => axum::Json(json!({ "status": "ok" })).into_response(),
        Some(since) => {
            let body = json!({ "status": "stale", "upToDateSecsAgo": since.map(|s| s.as_secs()) });
            (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body)).into_response()
        }
    }
}

/// While the server drains before stopping (`App::begin_drain`), every response asks the client to close the
/// connection, so keep-alive clients reconnect (to the next process, during a takeover) instead of sending a request
/// on a connection that is about to be closed.
async fn connection_close_while_draining(
    State(app): State<App>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let mut response = next.run(request).await;
    if app.is_draining() {
        response.headers_mut().insert(axum::http::header::CONNECTION, axum::http::HeaderValue::from_static("close"));
    }
    response
}

/// Any origin, unless the `corsOrigins` setting lists the allowed ones (`crate::settings`).
fn cors(app: &App) -> CorsLayer {
    let app = app.clone();
    CorsLayer::permissive().allow_origin(tower_http::cors::AllowOrigin::predicate(move |origin, _| {
        origin.to_str().is_ok_and(|o| app.auth().cors_allows(o))
    }))
}

#[cfg(feature = "dashboard")]
fn dashboard_ui() -> Router<App> {
    crate::dashboard::assets::routes()
}

#[cfg(not(feature = "dashboard"))]
fn dashboard_ui() -> Router<App> {
    crate::auth::http::setup_page_routes()
}

/// `listener`, setting `TCP_NODELAY` on every connection it accepts. Without it, Nagle's algorithm holds a small
/// write (a WebSocket update, a short response) until the peer acknowledges the previous one, and with delayed ACKs
/// that is up to ~40 ms: measured, update delivery had a p99 of 35 ms at a few hundred updates per second.
pub fn nodelay(listener: TcpListener) -> axum::serve::TapIo<TcpListener, fn(&mut tokio::net::TcpStream)> {
    use axum::serve::ListenerExt;
    fn set(stream: &mut tokio::net::TcpStream) {
        if let Err(e) = stream.set_nodelay(true) {
            tracing::debug!("could not set TCP_NODELAY: {e}");
        }
    }
    listener.tap_io(set as fn(&mut tokio::net::TcpStream))
}

/// Serve `app` on `listener` until the process ends.
pub async fn serve(listener: TcpListener, app: App) -> crate::Result<()> {
    axum::serve(nodelay(listener), router(app).into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
    Ok(())
}

/// Serve `app` on `listener` until `shutdown` resolves.
pub async fn serve_with_shutdown(
    listener: TcpListener,
    app: App,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> crate::Result<()> {
    axum::serve(nodelay(listener), router(app).into_make_service_with_connect_info::<std::net::SocketAddr>())
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------------------
// WebSocket
// ---------------------------------------------------------------------------------------------------------------------

/// How long one WebSocket frame may take to send before the connection is given up.
pub const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// What one read takes from a WebSocket. Every open socket keeps a buffer of this size (it grows for a larger message),
/// and the library's default, 128 KiB, was most of an idle connection's memory. Clients' messages are mostly small.
const READ_BUFFER_SIZE: usize = 8 * 1024;

/// Open WebSockets, in all and per client IP ([`crate::AppOptions::max_sockets`], `max_sockets_per_ip`). Counted from
/// before the upgrade, so that concurrent upgrades can't all pass a check of the count and overshoot it together.
#[derive(Default)]
pub(crate) struct SocketCount {
    open: std::sync::atomic::AtomicUsize,
    /// By `rate_limits::client_key` (IPv6 clients by their /64). Only the sockets a per-IP limit applies to.
    per_ip: std::sync::Mutex<std::collections::HashMap<std::net::IpAddr, usize>>,
    refused: std::sync::Mutex<Refused>,
}

/// Refused upgrades since the last warning: a flood of them logs one line per [`Refused::WARN_EVERY`].
#[derive(Default)]
struct Refused {
    since_warning: u64,
    warned_at: Option<std::time::Instant>,
}

impl Refused {
    const WARN_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

    /// Count one; the number to warn about if a warning is due.
    fn count(&mut self, now: std::time::Instant) -> Option<u64> {
        self.since_warning += 1;
        if self.warned_at.is_some_and(|at| now.saturating_duration_since(at) < Self::WARN_EVERY) {
            return None;
        }
        self.warned_at = Some(now);
        Some(std::mem::take(&mut self.since_warning))
    }
}

/// Which limit an upgrade was refused by, and its value.
#[derive(Debug)]
enum SocketLimit {
    Total(usize),
    PerIp(usize, std::net::IpAddr),
}

impl SocketCount {
    fn refuse(&self, limit: &SocketLimit) {
        let due = self.refused.lock().unwrap_or_else(|e| e.into_inner()).count(std::time::Instant::now());
        let Some(refused) = due else { return };
        match limit {
            SocketLimit::Total(max) => tracing::warn!(
                refused,
                "refusing WebSockets: {max} are open, the most --max-sockets allows (AppOptions::max_sockets)"
            ),
            SocketLimit::PerIp(max, ip) => tracing::warn!(
                refused,
                "refusing WebSockets: {ip} has {max} open, the most --max-sockets-per-ip allows \
                 (AppOptions::max_sockets_per_ip). If that is a proxy's address, not a client's, fix the \
                 trusted client IP headers"
            ),
        }
    }
}

/// The per-IP limit for a client: [`crate::AppOptions::max_sockets_per_ip`] if set, for every client. If not, the
/// default counts the addresses a trusted proxy header gave; a peer's address may be a proxy's, shared by all of its
/// clients.
fn socket_limit_per_ip(set: Option<usize>, from_header: bool) -> Option<usize> {
    let default = if from_header { crate::runtime::DEFAULT_MAX_SOCKETS_PER_IP } else { 0 };
    let limit = set.unwrap_or(default);
    (limit > 0).then_some(limit)
}

/// Logged at startup when no per-IP limit can apply: one client may then take all of `max_sockets`.
pub(crate) fn warn_without_socket_limit_per_ip(app: &App) {
    let options = app.options();
    let no_header = app.auth().current().proxy.headers.is_empty();
    if options.api == Api::Off
        || options.dev
        || options.max_sockets == 0
        || options.max_sockets_per_ip.is_some()
        || !no_header
    {
        return;
    }
    tracing::warn!(
        "one client can open all {} WebSockets the server accepts: no limit per IP is set. Behind a proxy, trust its \
         client IP header (--trust-proxy, or the dashboard's Settings), which turns one on; without a proxy, set \
         --max-sockets-per-ip (0 for no limit, and no warning)",
        options.max_sockets
    );
}

/// One WebSocket's place in [`SocketCount`], given back when dropped (the socket closed, or its upgrade failed).
struct SocketSlot {
    app: App,
    /// Counted per IP too: the key in [`SocketCount::per_ip`].
    ip: Option<std::net::IpAddr>,
}

impl SocketSlot {
    /// A place for one more socket from `ip` (`from_header`: a trusted proxy header gave it), or the limit it would
    /// be past.
    fn take(app: &App, ip: Option<std::net::IpAddr>, from_header: bool) -> Result<SocketSlot, SocketLimit> {
        use std::sync::atomic::Ordering;
        let (count, options) = (app.socket_count(), app.options());
        let open = count.open.fetch_add(1, Ordering::Relaxed);
        // Made now, so that a refusal below gives the place back.
        let mut slot = SocketSlot { app: app.clone(), ip: None };
        if options.max_sockets > 0 && open >= options.max_sockets {
            return Err(SocketLimit::Total(options.max_sockets));
        }
        let per_ip_limit = ip.and_then(|ip| Some((ip, socket_limit_per_ip(options.max_sockets_per_ip, from_header)?)));
        if let Some((ip, limit)) = per_ip_limit {
            let ip = rate_limits::client_key(ip);
            let mut per_ip = count.per_ip.lock().unwrap_or_else(|e| e.into_inner());
            let n = per_ip.entry(ip).or_default();
            if *n >= limit {
                return Err(SocketLimit::PerIp(limit, ip));
            }
            *n += 1;
            slot.ip = Some(ip);
        }
        Ok(slot)
    }
}

impl Drop for SocketSlot {
    fn drop(&mut self) {
        let count = self.app.socket_count();
        count.open.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(ip) = self.ip {
            let mut per_ip = count.per_ip.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(n) = per_ip.get_mut(&ip) {
                *n -= 1;
                if *n == 0 {
                    per_ip.remove(&ip);
                }
            }
        }
    }
}

async fn sync_handler(
    ws: WebSocketUpgrade,
    State(app): State<App>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
) -> Response {
    let org = extensions.get::<crate::orgs::SocketOrg>().map(|org| org.0.clone());
    // The client IP the connection's mutations and actions are rate limited by.
    let (ip, from_header) = rate_limits::request_client(&app, &extensions, &headers);
    let slot = match SocketSlot::take(&app, ip, from_header) {
        Ok(slot) => slot,
        Err(limit) => {
            tracing::debug!(?ip, ?limit, "refusing a WebSocket: too many open");
            app.socket_count().refuse(&limit);
            // The client reconnects with backoff, like after any failed connection.
            let headers = [(axum::http::header::RETRY_AFTER, "5")];
            return (StatusCode::SERVICE_UNAVAILABLE, headers, "too many open connections").into_response();
        }
    };
    // The transport's own limit is a backstop at twice the protocol's, so that a message over `MAX_MESSAGE_BYTES` (but
    // under the backstop) is read and refused with a reason (`handle_socket`); past the backstop the socket just closes.
    ws.read_buffer_size(READ_BUFFER_SIZE)
        .max_message_size(2 * worker::MAX_MESSAGE_BYTES)
        .max_frame_size(2 * worker::MAX_MESSAGE_BYTES)
        .on_upgrade(move |socket| handle_socket(app, socket, ip, slot, org))
}

/// Wire a socket to a sync worker: a reader loop parses frames into the worker's input; a writer task serializes the
/// worker's output. When the worker stops (fatal error), the writer flushes, closes the socket, and we stop reading.
async fn handle_socket(
    app: App,
    socket: WebSocket,
    ip: Option<std::net::IpAddr>,
    _slot: SocketSlot,
    org: Option<String>,
) {
    struct Open(App);
    impl Drop for Open {
        fn drop(&mut self) {
            self.0.metrics().socket_closed();
        }
    }
    app.metrics().socket_opened();
    let _open = Open(app.clone());
    let (mut sink, mut stream) = socket.split();
    let closing = app.clone();
    let in_org = org.is_some();
    let (in_tx, mut out_rx) = match org {
        Some(name) => worker::spawn_in_org(app, name, ip),
        None => worker::spawn_from(app, ip),
    };
    // What the reader may have read that the worker hasn't used yet (`worker::INBOUND_BYTES`).
    let budget = std::sync::Arc::new(tokio::sync::Semaphore::new(worker::INBOUND_BYTES));

    let mut writer = tokio::spawn(async move {
        let mut failed = false;
        loop {
            let msg = tokio::select! {
                msg = out_rx.recv() => match msg {
                    Some(msg) => msg,
                    None => break,
                },
                // The server is shutting down (or handing over to a new process): tell the client to reconnect now.
                _ = closing.closed() => {
                    let frame = axum::extract::ws::CloseFrame { code: 1012, reason: "service restart".into() };
                    let _ = tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Close(Some(frame)))).await;
                    return;
                }
            };
            failed = matches!(msg, ServerMessage::FatalError { .. } | ServerMessage::AuthError { .. });
            // A client that stops reading (while its TCP stack still acknowledges) would otherwise keep this task,
            // its worker and their queues alive for good.
            match tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Text(msg.to_text().into()))).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return,
                Err(_) => {
                    tracing::debug!("closing a WebSocket whose client stopped reading");
                    return;
                }
            }
        }
        // (An org's database was closed under it, or moved to another server: the client connects again at once, and
        // finds it there. After an error it has its own reasons to wait.)
        let restart = || axum::extract::ws::CloseFrame { code: 1012, reason: "service restart".into() };
        let _ = tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Close((in_org && !failed).then(restart)))).await;
    });

    let reader = async {
        while let Some(frame) = stream.next().await {
            let inbound = match frame {
                Ok(Message::Text(text)) if text.len() > worker::MAX_MESSAGE_BYTES => {
                    Inbound::Malformed(format!("messages may be at most {} MiB", worker::MAX_MESSAGE_BYTES >> 20))
                }
                Ok(Message::Text(text)) => {
                    // Taken before parsing (a parsed message may be many times its text), and given back when the
                    // worker is done with the message: while it holds calls, this waits, and so does the client.
                    let share = u32::try_from(text.len().max(1)).expect("at most MAX_MESSAGE_BYTES");
                    let Ok(bytes) = budget.clone().acquire_many_owned(share).await else { break };
                    match serde_json::from_str::<ClientMessage>(text.as_str()) {
                        Ok(m) => Inbound::Counted(m, worker::InboundBytes::new(bytes)),
                        Err(e) => Inbound::Malformed(e.to_string()),
                    }
                }
                Ok(Message::Binary(_)) => Inbound::Malformed("binary frames are not supported".into()),
                Ok(Message::Ping(_) | Message::Pong(_)) => continue,
                Ok(Message::Close(_)) | Err(_) => break,
            };
            let malformed = matches!(inbound, Inbound::Malformed(_));
            if in_tx.send(inbound).await.is_err() || malformed {
                break;
            }
        }
    };

    tokio::select! {
        _ = reader => {
            // Closing the input stops the worker, which drops its output and lets the writer finish.
            drop(in_tx);
            let _ = (&mut writer).await;
        }
        _ = &mut writer => {}
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// HTTP API
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Deserialize)]
struct HttpCall {
    path: String,
    #[serde(default)]
    args: Value,
}

fn error_response(error: &ClientError, log_lines: Vec<String>) -> Response {
    let status = StatusCode::from_u16(error.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body =
        json!({ "status": "error", "errorMessage": error.message, "errorData": error.data, "logLines": log_lines });
    (status, axum::Json(body)).into_response()
}

/// A successful call's response body. Serialized from borrowed parts: `json!` would copy the whole result first.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct Success<'a> {
    status: &'static str,
    value: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    ts: Option<u64>,
    log_lines: &'a [String],
}

fn success_response(value: &Value, ts: Option<u64>, log_lines: &[String]) -> Response {
    axum::Json(Success { status: "success", value, ts, log_lines }).into_response()
}

fn client_log_lines(app: &App, lines: Vec<String>) -> Vec<String> {
    crate::log::for_client(app.options().dev, lines)
}

fn parse_call(body: &[u8]) -> Result<HttpCall, Box<Response>> {
    let mut call: HttpCall = serde_json::from_slice(body).map_err(|e| {
        let error = ClientError {
            kind: crate::error::ErrorKind::InvalidArgs,
            message: format!("Invalid request body: {e}"),
            data: None,
        };
        Box::new(error_response(&error, Vec::new()))
    })?;
    if call.args.is_null() {
        call.args = json!({});
    }
    Ok(call)
}

/// The call a request makes and who makes it, or the response that refuses it (a bad request or token, or over a
/// rate limit).
async fn admit(
    app: &App,
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(HttpCall, crate::runtime::Identity), Box<Response>> {
    let call = parse_call(body)?;
    let identity =
        crate::auth::http::identity_from_headers(app, headers).await.map_err(|e| Box::new(e.into_response()))?;
    rate_limits::check_function(app, &call.path, &identity, || rate_limits::request_ip(app, extensions, headers))
        .map_err(|limited| Box::new(limited.into_response()))?;
    Ok((call, identity))
}

fn failure_response(app: &App, e: &crate::Error, log_lines: Vec<String>) -> Response {
    if e.is::<crate::error::Unconfirmed>() {
        let (code, message) = match app.org() {
            Some(_) => {
                ("org_lost", "This organization went to another server just now: the call may or may not have run")
            }
            None => ("primary_lost", "Another server became the primary just now: the call may or may not have run"),
        };
        return crate::auth::AuthFailure::new(503, code, message).into_response();
    }
    error_response(&ClientError::from_anyhow(e, app.options().dev), log_lines)
}

async fn http_query(
    State(app): State<App>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (call, identity) = match admit(&app, &extensions, &headers, &body).await {
        Ok(admitted) => admitted,
        Err(r) => return *r,
    };
    let run = match app.query_or_cached(&call.path, call.args, &identity, crate::guard::Origin::Client).await {
        // The cached result's JSON text goes into the response as is.
        crate::runtime::QueryOutcome::Cached(hit) => {
            let log_lines = serde_json::to_string(&hit.log_lines).unwrap_or_else(|_| "[]".into());
            let body = format!(r#"{{"status":"success","value":{},"logLines":{log_lines}}}"#, hit.value.json());
            return ([(axum::http::header::CONTENT_TYPE, "application/json")], body).into_response();
        }
        crate::runtime::QueryOutcome::Ran(run) => run,
    };
    let log_lines = client_log_lines(&app, run.log_lines);
    match run.result {
        Ok(value) => success_response(&value, None, &log_lines),
        Err(e) => failure_response(&app, &e, log_lines),
    }
}

async fn http_mutation(
    State(app): State<App>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (call, identity) = match admit(&app, &extensions, &headers, &body).await {
        Ok(admitted) => admitted,
        Err(r) => return *r,
    };
    let run = app.execute_mutation(&call.path, call.args, &identity, None).await;
    let log_lines = client_log_lines(&app, run.log_lines);
    match run.result {
        Ok((value, ts)) => success_response(&value, Some(ts), &log_lines),
        Err(e) => failure_response(&app, &e, log_lines),
    }
}

async fn http_action(
    State(app): State<App>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (call, identity) = match admit(&app, &extensions, &headers, &body).await {
        Ok(admitted) => admitted,
        Err(r) => return *r,
    };
    let run = app.execute_action(&call.path, call.args, &identity).await;
    let log_lines = client_log_lines(&app, run.log_lines);
    match run.result {
        Ok(value) => success_response(&value, None, &log_lines),
        Err(e) => failure_response(&app, &e, log_lines),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::runtime::{DEFAULT_MAX_SOCKETS, DEFAULT_MAX_SOCKETS_PER_IP};

    fn ip(s: &str) -> Option<std::net::IpAddr> {
        Some(s.parse().unwrap())
    }

    /// Without `max_sockets_per_ip`, only an address known to be one client's is limited.
    #[tokio::test]
    async fn the_default_socket_limit_per_ip_counts_only_clients_a_trusted_header_names() {
        let t = crate::testing::TestApp::new().await.unwrap();
        let app = t.app();
        let mut open = Vec::new();
        for _ in 0..DEFAULT_MAX_SOCKETS_PER_IP {
            open.push(SocketSlot::take(app, ip("198.51.100.7"), true).unwrap());
        }
        let refused = SocketSlot::take(app, ip("198.51.100.7"), true).err();
        assert!(matches!(refused, Some(SocketLimit::PerIp(DEFAULT_MAX_SOCKETS_PER_IP, _))), "{refused:?}");
        // Other clients still get in; so does one more of that address once a socket closed.
        open.push(SocketSlot::take(app, ip("198.51.100.8"), true).unwrap());
        open.remove(0);
        open.push(SocketSlot::take(app, ip("198.51.100.7"), true).unwrap());
        // A private address in the header is a client's like any other (a LAN, a VPN).
        for _ in 0..DEFAULT_MAX_SOCKETS_PER_IP {
            open.push(SocketSlot::take(app, ip("10.0.0.5"), true).unwrap());
        }
        assert!(SocketSlot::take(app, ip("10.0.0.5"), true).is_err());
        // A peer's address may be a proxy's whose headers aren't trusted.
        for _ in 0..=DEFAULT_MAX_SOCKETS_PER_IP {
            open.push(SocketSlot::take(app, ip("203.0.113.1"), false).unwrap());
        }
        assert!(open.len() < DEFAULT_MAX_SOCKETS);
        // Every place, and every address, is given back.
        drop(open);
        assert_eq!(app.socket_count().open.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(app.socket_count().per_ip.lock().unwrap().is_empty());
    }

    #[test]
    fn a_set_socket_limit_per_ip_counts_every_client() {
        for from_header in [true, false] {
            assert_eq!(socket_limit_per_ip(Some(5), from_header), Some(5));
            assert_eq!(socket_limit_per_ip(Some(0), from_header), None, "0: no limit");
        }
    }

    #[test]
    fn refused_sockets_are_warned_about_once_a_minute_with_their_number() {
        let (mut refused, start) = (Refused::default(), Instant::now());
        assert_eq!(refused.count(start), Some(1));
        assert_eq!(refused.count(start + Duration::from_secs(1)), None);
        assert_eq!(refused.count(start + Duration::from_secs(59)), None);
        assert_eq!(refused.count(start + Duration::from_secs(60)), Some(3));
        assert_eq!(refused.count(start + Duration::from_secs(61)), None);
    }
}
