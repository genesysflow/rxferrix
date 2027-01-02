//! HTTP requests that only the primary can answer, passed on by a follower: signing in and everything else under
//! `/api/auth/`, uploads, files only the primary has, and the dashboard's `/api/admin/` (`crate::server::router`).
//!
//! **Connection.** One per follower, HTTP/2 ([`Protocol::Http`]), with bodies streamed both ways. A client that reads
//! or sends slowly takes up its own stream's window and holds up no one else: the connection as a whole has no limit
//! that streams could use up ([`WINDOW`]).
//!
//! **Who the client is.** The follower tells the primary the client's address ([`CLIENT_IP`]), which the primary takes
//! for that of the connection. It ignores the headers of a trusted proxy here: the follower has gone by them already.
//! The header counts on these connections only, and a client's own is dropped, so nobody can make one up. CORS and the
//! path rate limits apply on the follower; the limits on signing in and uploading, on the primary.
//!
//! **Read-your-writes.** An answer names the primary's latest commit ([`SEEN`]), and the follower waits until it has
//! replayed it: a client's new session is known here when it gets its token.
//!
//! **Lost connections.** A request that was not sent waits for the next connection ([`RECONNECT`]). One that was sent
//! may have been carried out, and is sent again only where that does no harm: a request that reads, and
//! `/api/auth/refresh`. The primary answers that one again for `refresh_reuse_grace` and ends the session after it, so
//! a client left without the answer would be signed out; a connection that has gone quiet is given up soon enough for
//! that ([`ping_after`]). Every other one fails with `primary_lost`.

use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri, Version, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use hyper::client::conn::http2::SendRequest;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::TcpStream;
use tokio::sync::{Notify, watch};
use tokio_rustls::TlsStream;

use super::calls::CATCH_UP;
use super::link::{Backoff, Protocol, Timing, Tls};
use super::{FollowOptions, calls};
use crate::App;
use crate::auth::AuthFailure;

/// The client's address, on a request from a follower.
pub(crate) const CLIENT_IP: HeaderName = HeaderName::from_static("x-rxferrix-client-ip");
/// A ts that includes the request's commits, on an answer to a follower.
pub(crate) const SEEN: HeaderName = HeaderName::from_static("x-rxferrix-seen");
/// Headers that are about the client's connection to this server (and those its `Connection` header names).
const OF_THE_CONNECTION: [HeaderName; 8] = [
    header::CONNECTION,
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
    // This server has told the client to go on by reading its body.
    header::EXPECT,
];

/// How long a request, or a call, waits for a connection to the primary: a restart, or a handover to a new process.
pub(super) const RECONNECT: Duration = Duration::from_secs(5);
/// The longest an answer to a refresh waits for its commit: the session is known here, and the client gives up after
/// 10 seconds.
const REFRESH_CATCH_UP: Duration = Duration::from_secs(2);
const MAX_REFRESH_BODY: usize = 64 << 10;

/// How much may be on its way to a reader that isn't reading, per request; for all requests, as good as no limit.
const STREAM_WINDOW: u32 = 2 << 20;
const WINDOW: u32 = (1 << 31) - 1;
/// What one server accepts from clients, the other must too.
pub(crate) const MAX_HEADERS: u32 = 512 << 10;
/// Clients that give up on requests make the follower cancel them. Many of them are no attack by the follower, which
/// is what HTTP/2's own limits are for: past those, the connection that all requests share would end.
const MAX_CANCELED: usize = 1 << 20;

/// A connection on which nothing arrives is asked for a sign of life after this long, and given up without an answer
/// after [`give_up_after`]: in all, half of [`Timing::silence`]. By default that is 7.5 seconds, and leaves time to ask
/// for a refresh again within its grace (10 seconds, which is also when clients give up on one).
fn ping_after(timing: Timing) -> Duration {
    timing.silence / 8
}

fn give_up_after(timing: Timing) -> Duration {
    timing.silence * 3 / 8
}

// ---------------------------------------------------------------------------------------------------------------------
// The primary's side
// ---------------------------------------------------------------------------------------------------------------------

/// Answer a follower's requests until its connection ends, or the app closes (then those that are under way).
pub(super) async fn serve(app: &App, stream: TlsStream<TcpStream>, timing: Timing) -> crate::Result<()> {
    let router = crate::server::router_for_followers(app)
        .layer(axum::middleware::from_fn_with_state(app.clone(), from_a_follower));
    let mut http = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    http.timer(TokioTimer::new())
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(WINDOW)
        .max_concurrent_streams(None)
        .max_header_list_size(MAX_HEADERS)
        .max_pending_accept_reset_streams(MAX_CANCELED)
        .max_local_error_reset_streams(MAX_CANCELED)
        .keep_alive_interval(ping_after(timing))
        .keep_alive_timeout(give_up_after(timing));
    let service = hyper_util::service::TowerToHyperService::new(router);
    let mut connection = std::pin::pin!(http.serve_connection(TokioIo::new(stream), service));
    tokio::select! {
        r = &mut connection => return Ok(r?),
        _ = app.closed() => connection.as_mut().graceful_shutdown(),
    }
    Ok(connection.await?)
}

async fn from_a_follower(State(app): State<App>, mut request: Request, next: Next) -> Response {
    let headers = request.headers_mut();
    let ip: Option<IpAddr> = headers.remove(CLIENT_IP).and_then(|ip| ip.to_str().ok()?.parse().ok());
    for name in &app.auth().current().proxy.headers {
        headers.remove(name);
    }
    if let Some(ip) = ip {
        request.extensions_mut().insert(ConnectInfo(SocketAddr::new(ip, 0)));
    }
    let mut response = next.run(request).await;
    let seen = app.db().write_log().latest();
    response.headers_mut().insert(SEEN, seen.into());
    response
}

// ---------------------------------------------------------------------------------------------------------------------
// The follower's side
// ---------------------------------------------------------------------------------------------------------------------

/// The connection there is, if any.
pub(super) type Connection = watch::Receiver<Option<SendRequest<Body>>>;

/// Keep a connection to the primary, for as long as the returned future runs. `there`: told when the primary can be
/// reached again.
pub(super) fn connect(
    options: &FollowOptions,
    tls: Tls,
    there: Arc<Notify>,
) -> (Connection, impl Future<Output = Infallible> + use<>) {
    let (tx, rx) = watch::channel(None);
    let options = options.clone();
    let connecting = async move {
        let mut backoff = Backoff::default();
        loop {
            let started = Instant::now();
            let (address, term) = options.primary().await;
            let Err(e) = options.while_primary(term, connected(&options, &tls, &address, &tx)).await;
            tx.send_replace(None);
            tracing::warn!("no connection to the primary for requests, connecting again: {e:#}");
            if started.elapsed() > Backoff::MOST * 2 {
                backoff.reset();
            }
            tokio::select! {
                () = options.pause(&mut backoff, term) => {}
                _ = there.notified() => {}
            }
        }
    };
    (rx, connecting)
}

async fn connected(
    options: &FollowOptions,
    tls: &Tls,
    address: &str,
    tx: &watch::Sender<Option<SendRequest<Body>>>,
) -> crate::Result<Infallible> {
    let timing = options.timing;
    let stream = tls.connect(address, Protocol::Http, timing).await?;
    let (requests, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(WINDOW)
        .max_header_list_size(MAX_HEADERS)
        .max_pending_accept_reset_streams(MAX_CANCELED)
        .max_local_error_reset_streams(MAX_CANCELED)
        .keep_alive_interval(ping_after(timing))
        .keep_alive_timeout(give_up_after(timing))
        .keep_alive_while_idle(true)
        .handshake(TokioIo::new(stream))
        .await?;
    tx.send_replace(Some(requests));
    connection.await?;
    anyhow::bail!("the primary closed the connection")
}

/// The handler of the routes that only the primary can answer.
pub(crate) async fn forward(State(app): State<App>, request: Request) -> Response {
    let answer = match app.primary().get() {
        Some(primary) => forward_to(&app, primary.http.clone(), request).await,
        None => Err(unavailable()),
    };
    answer.unwrap_or_else(|e| e.into_response())
}

fn unavailable() -> AuthFailure {
    let e = calls::unavailable();
    AuthFailure::new(503, &e.code, e.message)
}

/// What may be done with a request that the primary may have received, when the answer is lost.
enum Repeat {
    Never,
    Read,
    Refresh(Bytes),
}

async fn forward_to(app: &App, mut connection: Connection, request: Request) -> Result<Response, AuthFailure> {
    let (mut parts, body) = request.into_parts();
    let ip = crate::settings::rate_limits::request_ip(app, &parts.extensions, &parts.headers);
    outgoing(&mut parts.headers, &parts.uri, ip);
    let path = parts.uri.path();
    let reads = matches!(parts.method, Method::GET | Method::HEAD) && !path.starts_with("/api/auth/oauth/");
    let mut body = Some(body);
    let repeat = if path == "/api/auth/refresh" {
        let whole = axum::body::to_bytes(body.take().expect("not taken yet"), MAX_REFRESH_BODY).await;
        Repeat::Refresh(whole.map_err(|e| AuthFailure::new(400, "invalid_request", e.to_string()))?)
    } else if reads {
        Repeat::Read
    } else {
        Repeat::Never
    };
    let catch_up = match repeat {
        // It has made no commit that its client could miss.
        Repeat::Read => Duration::ZERO,
        Repeat::Refresh(_) => REFRESH_CATCH_UP,
        Repeat::Never => CATCH_UP,
    };
    // (A second less than the primary goes by, for the way there.)
    let grace = app.auth().config().refresh_reuse_grace.saturating_sub(Duration::from_secs(1));
    // (HTTP/2 wants a scheme and a host: any, the primary goes by the `Host` header.)
    let target = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    let uri: Uri = format!("http://primary{target}").parse().map_err(|_| unavailable())?;

    let mut until = Instant::now() + RECONNECT;
    let mut sent = false;
    let mut unsent: Option<Request> = None;
    loop {
        let ready = connection.wait_for(|c| c.as_ref().is_some_and(|c| !c.is_closed()));
        let ready = match tokio::time::timeout_at(until.into(), ready).await {
            Ok(Ok(c)) => c.clone(),
            _ => None,
        };
        let Some(mut primary) = ready else { return Err(if sent { lost() } else { unavailable() }) };
        let request = unsent.take().unwrap_or_else(|| {
            let body = match &repeat {
                Repeat::Refresh(whole) => Body::from(whole.clone()),
                _ => body.take().unwrap_or_else(Body::empty),
            };
            let mut request = Request::new(body);
            *request.method_mut() = parts.method.clone();
            *request.uri_mut() = uri.clone();
            *request.version_mut() = Version::HTTP_2;
            *request.headers_mut() = parts.headers.clone();
            request
        });
        let at = Instant::now();
        let mut e = match primary.try_send_request(request).await {
            Ok(response) => return Ok(answer(app, response.map(Body::new), catch_up).await),
            Err(e) => e,
        };
        unsent = e.take_message();
        tracing::debug!(path = parts.uri.path(), sent = unsent.is_none(), "no answer from the primary: {}", e.error());
        if unsent.is_none() {
            match &repeat {
                Repeat::Never => return Err(lost()),
                Repeat::Read if !sent => until = Instant::now() + RECONNECT,
                Repeat::Refresh(_) if !sent => until = at + grace,
                _ => {}
            }
            sent = true;
        }
        if Instant::now() >= until {
            return Err(if sent { lost() } else { unavailable() });
        }
        // Until the connection knows that it has ended.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn lost() -> AuthFailure {
    let message = "The connection to the primary was lost: the request may or may not have been carried out";
    AuthFailure::new(503, "primary_lost", message)
}

/// Make a client's headers those of a request to the primary.
pub(crate) fn outgoing(headers: &mut HeaderMap, uri: &Uri, ip: Option<IpAddr>) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named.iter().chain(&OF_THE_CONNECTION).chain(&[CLIENT_IP, SEEN]) {
        headers.remove(name);
    }
    headers.remove("keep-alive");
    if let Some(ip) = ip
        && let Ok(ip) = HeaderValue::from_str(&ip.to_string())
    {
        headers.insert(CLIENT_IP, ip);
    }
    // A client that speaks HTTP/2 names the host in the URI.
    if !headers.contains_key(header::HOST)
        && let Some(host) = uri.authority().and_then(|a| HeaderValue::from_str(a.as_str()).ok())
    {
        headers.insert(header::HOST, host);
    }
}

/// The primary's answer, once this follower has the commits it is about.
async fn answer(app: &App, mut response: Response, catch_up: Duration) -> Response {
    let seen = response.headers_mut().remove(SEEN).and_then(|ts| ts.to_str().ok()?.parse::<u64>().ok());
    if let Some(ts) = seen.filter(|_| !catch_up.is_zero()) {
        tokio::select! {
            _ = app.db().write_log().wait_for(ts) => {}
            _ = app.closed() => {}
            _ = tokio::time::sleep(catch_up) => {
                tracing::warn!(ts, "answering a request whose commits haven't arrived here yet");
            }
        }
    }
    // Not the version it came in: this server's connection to the client has its own.
    *response.version_mut() = Version::default();
    response
}

/// [`crate::server::router`]'s routes that a follower passes on.
pub(crate) fn passed_on(paths: &[&str]) -> Router<App> {
    paths.iter().fold(Router::new(), |r, path| r.route(path, axum::routing::any(forward)))
}
