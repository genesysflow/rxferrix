//! Requests to an org of another server ([`super::servers`]), passed on to it: clients use any server.
//!
//! **Connections.** HTTP/1.1 over the link that followers use ([`Protocol::Orgs`]): the same mutual proof of the key.
//! They are kept for later requests; a WebSocket takes one for as long as it is open.
//!
//! **What the other server is told.** The client's address, how many servers the request has been through, and the ts
//! of this one's copy of the main database: the other waits until its own copy is as new, so a session or a membership
//! that is known here is known there. The headers count on these connections only.
//!
//! **Lost connections.** A request that the other server may have received, and that may have written, is answered with
//! `org_lost` when its answer is lost. Otherwise it is `org_unavailable`: to ask again does no harm. A server that stops
//! waits for the requests of others that it still answers, or passes on ([`answered`]).
//!
//! **While an org moves** its old server holds requests back until the org has arrived, and passes them on then. A
//! WebSocket it sends back to where it came from ([`GO_TO`]), which connects to the new server itself: so no socket is
//! left that goes through a server which has nothing to do with the org any more.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use hyper::upgrade::OnUpgrade;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::client::legacy::{Client, Error as ClientError};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsStream;

use super::servers;
use crate::auth::AuthFailure;
use crate::ops::backup::{BackupSpec, BackupTarget};
use crate::ops::follow::Incoming;
use crate::ops::follow::http::{CLIENT_IP, MAX_HEADERS, SEEN, outgoing};
use crate::ops::follow::link::{Protocol, Timing, Tls};
use crate::runtime::App;

/// How many servers a request has been through.
const HOPS: HeaderName = HeaderName::from_static("x-rxferrix-hops");
/// On an answer to another server (421): the server that has the org.
const GO_TO: HeaderName = HeaderName::from_static("x-rxferrix-go-to");
/// The first server, the org's old one, its new one, and one more for a move that follows at once.
const MOST_HOPS: u8 = 4;
/// The longest to wait for the main database's commits that the other server had.
const CATCH_UP: Duration = Duration::from_secs(5);
/// Unused connections are closed after this long.
const IDLE: Duration = Duration::from_secs(60);
/// More connections than there can be from other servers.
const CONNECTIONS: u32 = 1 << 24;

/// On a request from another server: how many it has been through.
#[derive(Clone, Copy)]
pub(super) struct Hops(u8);

/// How this server reaches the others.
pub(super) struct Peers {
    pub(super) tls: Tls,
    pub(super) timing: Timing,
    client: Client<Connector, Body>,
    /// Where the primary is, for a server that follows it.
    primary: Mutex<Option<String>>,
    /// When it was last logged that a server can't be reached: each request to one that is away would.
    warned: Mutex<HashMap<String, Instant>>,
    /// Told when the org isn't on that server any more, by org and server: the WebSockets that are passed on.
    sockets: Mutex<HashMap<(String, String), watch::Sender<bool>>>,
    /// A permit for each connection with other servers' requests, so that [`answered`] can wait for them.
    serving: Semaphore,
}

/// How often the orgs of passed-on WebSockets are looked at.
const LOOK: Duration = Duration::from_secs(1);

impl Peers {
    pub(super) fn new(main: &App) -> crate::Result<Peers> {
        let (tls, timing) = (Tls::new(&main.auth().keys.follow_keys())?, Timing::default());
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(IDLE)
            .http1_max_buf_size(MAX_HEADERS as usize)
            .build(Connector { tls: tls.clone(), timing });
        Ok(Peers {
            tls,
            timing,
            client,
            primary: Mutex::default(),
            warned: Mutex::default(),
            sockets: Mutex::default(),
            serving: Semaphore::new(CONNECTIONS as usize),
        })
    }

    pub(super) fn follows(&self, primary: &str) {
        *self.primary.lock().unwrap_or_else(|e| e.into_inner()) = Some(primary.to_string());
    }

    /// Resolves once `org` has been on another server than `server` for a while.
    async fn left(&self, org: &str, server: &str) {
        let mut left = {
            let mut sockets = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
            sockets
                .entry((org.to_string(), server.to_string()))
                .or_insert_with(|| watch::Sender::new(false))
                .subscribe()
        };
        // (No sender: it was told and forgotten.)
        let _ = left.wait_for(|left| *left).await;
    }

    /// The background task that ends WebSockets to a server that doesn't have their org any more. One that is alive ends
    /// them itself, right away; this is for one that is gone without a word, or was suspended.
    pub(super) async fn end_left(self: Arc<Self>, main: crate::runtime::WeakApp) {
        let mut suspects = std::collections::HashSet::new();
        loop {
            tokio::time::sleep(LOOK).await;
            let Some(main) = main.upgrade().filter(|main| !main.is_draining()) else { return };
            let all: Vec<_> = {
                let mut sockets = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
                sockets.retain(|_, left| left.receiver_count() > 0);
                sockets.keys().cloned().collect()
            };
            let before = std::mem::take(&mut suspects);
            for (org, server) in all {
                let name = org.clone();
                let Ok(row) = main.read(|db| async move { super::row(&db, &name).await }).await else { continue };
                if row.is_some_and(|org| org.server == server) {
                    continue;
                }
                let at = (org, server);
                if before.contains(&at) {
                    let left = self.sockets.lock().unwrap_or_else(|e| e.into_inner()).remove(&at);
                    if let Some(left) = left {
                        left.send_replace(true);
                    }
                } else {
                    suspects.insert(at);
                }
            }
        }
    }

    fn warn(&self, server: &str, e: &crate::Error) {
        const EVERY: Duration = Duration::from_secs(10);
        let mut warned = self.warned.lock().unwrap_or_else(|e| e.into_inner());
        if warned.get(server).is_none_or(|at| at.elapsed() >= EVERY) {
            warned.insert(server.to_string(), Instant::now());
            tracing::warn!(server, "passing a request on to another server: {e:#}");
        }
    }

    /// Where `server` is reached.
    pub(super) async fn address(&self, main: &App, server: &str) -> crate::Result<String> {
        let primary = self.primary.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(primary) = primary.filter(|_| server == servers::PRIMARY) {
            return Ok(primary);
        }
        let name = server.to_string();
        let known = main.read(|db| async move { servers::server(&db, &name).await }).await?;
        known.and_then(|s| s.value.address).with_context(|| format!("the server `{server}` has no known address"))
    }
}

#[derive(Clone)]
struct Connector {
    tls: Tls,
    timing: Timing,
}

impl tower::Service<Uri> for Connector {
    type Response = Link;
    type Error = crate::Error;
    type Future = futures::future::BoxFuture<'static, crate::Result<Link>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<crate::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let Connector { tls, timing } = self.clone();
        Box::pin(async move {
            let address = uri.authority().context("no address")?.as_str();
            Ok(Link(TokioIo::new(tls.connect(address, Protocol::Orgs, timing).await?)))
        })
    }
}

struct Link(TokioIo<TlsStream<TcpStream>>);

impl Connection for Link {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

impl hyper::rt::Read for Link {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for Link {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

fn unavailable(retry: bool) -> Response {
    let mut failure = AuthFailure::new(503, "org_unavailable", "This organization is not available right now");
    failure.retry_after = retry.then_some(Duration::from_secs(1));
    failure.into_response()
}

/// The other server may have carried the request out, and its answer is lost.
fn lost() -> Response {
    let message =
        "The connection to this organization's server was lost: the request may or may not have been carried out";
    AuthFailure::new(503, "org_lost", message).into_response()
}

/// Whether a request that failed with `e` can't have got to the other server.
fn unsent(e: &crate::Error) -> bool {
    // (Every other error of the client can come once something was sent.)
    e.downcast_ref::<ClientError>().is_none_or(ClientError::is_connect)
}

/// Whether the server that sent the request can be sent to another one instead: with a WebSocket, there is no body
/// that has been read.
pub(super) fn may_send_back(request: &Request) -> bool {
    request.extensions().get::<Hops>().is_some() && request.extensions().get::<OnUpgrade>().is_some()
}

pub(super) fn send_back(server: &str) -> Response {
    let mut response = StatusCode::MISDIRECTED_REQUEST.into_response();
    if let Ok(server) = HeaderValue::from_str(server) {
        response.headers_mut().insert(GO_TO, server);
    }
    response
}

/// Pass `request` for `target` (path and query) on to `server`, and its answer back. A WebSocket that turns out to be
/// for this server, to which its org has just moved, is given back (`Err`).
pub(super) async fn pass_on(
    main: &App,
    mut server: String,
    target: &str,
    mut request: Request,
) -> Result<Response, Box<Request>> {
    let Some(registry) = main.org_registry() else { return Ok(unavailable(false)) };
    let mut hops = request.extensions().get::<Hops>().map_or(0, |hops| hops.0);
    let ip = crate::settings::rate_limits::request_ip(main, request.extensions(), request.headers());
    let mut upgrade = request.extensions_mut().remove::<OnUpgrade>();
    let protocol = request.headers().get(header::UPGRADE).cloned().filter(|_| upgrade.is_some());
    let (mut parts, body) = request.into_parts();
    let headers = parts.headers.clone();
    outgoing(&mut parts.headers, &parts.uri, ip);
    if let Some(protocol) = &protocol {
        parts.headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        parts.headers.insert(header::UPGRADE, protocol.clone());
    }
    let mut body = Some(body);
    let path = target.split('?').next().unwrap_or_default();
    let reads = matches!(parts.method, Method::GET | Method::HEAD) || path.ends_with("/api/query");
    loop {
        hops += 1;
        if hops > MOST_HOPS {
            tracing::warn!(server, "a request for an org went from server to server without finding it");
            return Ok(unavailable(true));
        }
        let sent = async {
            let peers = registry.peers(main)?;
            let address = peers.address(main, &server).await?;
            let mut request = Request::new(body.take().unwrap_or_default());
            *request.method_mut() = parts.method.clone();
            *request.uri_mut() = Uri::try_from(format!("http://{address}{target}"))?;
            *request.headers_mut() = parts.headers.clone();
            request.headers_mut().insert(HOPS, HeaderValue::from(u16::from(hops)));
            request.headers_mut().insert(SEEN, main.db().write_log().latest().into());
            peers.client.request(request).await.map_err(|e: ClientError| crate::Error::new(e))
        };
        let mut response = match sent.await {
            Ok(response) => response,
            Err(e) => {
                match registry.peers(main) {
                    Ok(peers) => peers.warn(&server, &e),
                    Err(e) => tracing::error!("reaching other servers: {e:#}"),
                }
                return Ok(if reads || unsent(&e) { unavailable(true) } else { lost() });
            }
        };
        if response.status() == StatusCode::MISDIRECTED_REQUEST
            && let Some(next) = response.headers().get(GO_TO).and_then(|s| s.to_str().ok())
            && let Some(client) = upgrade.take_if(|_| next == registry.me)
        {
            let mut request = Request::from_parts(parts, Body::empty());
            *request.headers_mut() = headers;
            request.extensions_mut().insert(client);
            return Err(request.into());
        }
        if response.status() == StatusCode::MISDIRECTED_REQUEST
            && upgrade.is_some()
            && let Some(next) = response.headers().get(GO_TO).and_then(|s| s.to_str().ok())
        {
            server = next.to_string();
            continue;
        }
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let Some(client) = upgrade else { return Ok(unavailable(false)) };
            let org = target.trim_start_matches("/api/orgs/").split('/').next().unwrap_or_default().to_string();
            let peers = registry.peers(main).ok();
            let left = async move {
                match peers {
                    Some(peers) => peers.left(&org, &server).await,
                    None => std::future::pending().await,
                }
            };
            tokio::spawn(relay(main.clone(), client, hyper::upgrade::on(&mut response), left));
        } else {
            for name in [header::CONNECTION, header::TRANSFER_ENCODING] {
                response.headers_mut().remove(name);
            }
            response.headers_mut().remove("keep-alive");
        }
        *response.version_mut() = Default::default();
        return Ok(response.map(Body::new));
    }
}

/// Carry a WebSocket's bytes both ways until either side ends it, the org has `left` that server, or this one closes.
async fn relay(main: App, client: OnUpgrade, server: OnUpgrade, left: impl Future<Output = ()>) {
    let (client, server) = match tokio::try_join!(client, server) {
        Ok(both) => both,
        Err(e) => return tracing::debug!("a WebSocket to another server wasn't made: {e}"),
    };
    let (mut client, mut server) = (TokioIo::new(client), TokioIo::new(server));
    tokio::select! {
        r = tokio::io::copy_bidirectional(&mut client, &mut server) => {
            if let Err(e) = r {
                tracing::debug!("a WebSocket to another server ended: {e}");
            }
        }
        _ = left => {}
        _ = main.closed() => {}
    }
}

/// Asks a server to back up the orgs it has ([`super::keep::back_up`]).
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct BackUp {
    pub(super) spec: BackupSpec,
    /// Scheduled: how many are kept.
    pub(super) keep: Option<usize>,
}

const BACK_UP: &str = "/back-up-orgs";

/// Returns the orgs it failed for.
pub(super) async fn ask_to_back_up(main: &App, server: &str, ask: &BackUp) -> crate::Result<Vec<String>> {
    let peers = main.org_registry().context("no orgs")?.peers(main)?;
    let address = peers.address(main, server).await?;
    let request = hyper::Request::post(format!("http://{address}{BACK_UP}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(HOPS, 1)
        .body(Body::from(serde_json::to_vec(ask)?))?;
    let response = peers.client.request(request).await?;
    let status = response.status();
    let body = axum::body::to_bytes(Body::new(response.into_body()), 16 << 20).await?;
    anyhow::ensure!(status.is_success(), "{status}: {}", String::from_utf8_lossy(&body));
    Ok(serde_json::from_slice(&body)?)
}

async fn back_up(State(app): State<App>, axum::Json(ask): axum::Json<BackUp>) -> Response {
    let done = async {
        let target = BackupTarget::for_app(&app)?;
        super::keep::back_up(&app, &ask.spec, &target, ask.keep).await
    };
    let failed = match done.await {
        Ok(()) => Vec::new(),
        Err(e) => match e.downcast::<super::keep::NotBackedUp>() {
            Ok(failed) => failed.0,
            Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response(),
        },
    };
    axum::Json(failed).into_response()
}

/// Wait until `main` closes, and then until the requests of other servers that are under way are answered, for at most
/// `grace`.
pub async fn answered(main: &App, grace: Duration) {
    main.closed().await;
    if let Some(peers) = main.org_registry().and_then(|registry| registry.peers(main).ok()) {
        // Each connection ends with its last request ([`serve`]).
        let _ = tokio::time::timeout(grace, peers.serving.acquire_many(CONNECTIONS)).await;
    }
}

/// Answer another server's requests until its connection ends, or this server closes (then those under way).
pub(crate) async fn serve(app: &App, stream: TlsStream<TcpStream>) -> crate::Result<()> {
    if app.is_closing() {
        return Ok(());
    }
    let peers = app.org_registry().map(|registry| registry.peers(app)).transpose()?;
    let _serving = match &peers {
        Some(peers) => Some(peers.serving.acquire().await?),
        None => None,
    };
    let router = Router::new()
        .nest_service("/api/orgs", axum::routing::any(super::forward).with_state(app.clone()))
        .route(BACK_UP, axum::routing::post(back_up))
        .with_state(app.clone())
        .layer(axum::middleware::from_fn_with_state(app.clone(), from_another_server));
    let service = hyper_util::service::TowerToHyperService::new(router);
    let mut http = hyper::server::conn::http1::Builder::new();
    http.max_buf_size(MAX_HEADERS as usize);
    let mut connection = std::pin::pin!(http.serve_connection(TokioIo::new(stream), service).with_upgrades());
    let ended = tokio::select! {
        r = &mut connection => r,
        _ = app.closed() => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    // (One that was kept for later and is closed by the other side is no news.)
    if let Err(e) = ended {
        tracing::debug!("a connection for another server's requests ended: {e}");
    }
    Ok(())
}

async fn from_another_server(State(app): State<App>, mut request: Request, next: Next) -> Response {
    let headers = request.headers_mut();
    let mut told = |name: HeaderName| headers.remove(name).and_then(|v| v.to_str().ok().map(str::to_string));
    let ip: Option<IpAddr> = told(CLIENT_IP).and_then(|ip| ip.parse().ok());
    let hops = told(HOPS).and_then(|hops| hops.parse().ok()).unwrap_or(MOST_HOPS);
    let seen: u64 = told(SEEN).and_then(|ts| ts.parse().ok()).unwrap_or(0);
    for name in &app.auth().current().proxy.headers {
        headers.remove(name);
    }
    if let Some(ip) = ip {
        request.extensions_mut().insert(ConnectInfo(SocketAddr::new(ip, 0)));
    }
    request.extensions_mut().insert(Hops(hops));
    if tokio::time::timeout(CATCH_UP, app.db().write_log().wait_for(seen)).await.is_err() {
        // The session may have ended since, or whoever asks may have no access any more.
        tracing::warn!(
            ts = seen,
            "another server's request refused: the main database's latest commits aren't here yet"
        );
        return unavailable(true);
    }
    next.run(request).await
}

/// Where the other servers reach this one, if it isn't the primary (which they reach where its followers do).
/// Dropping it stops listening, and ends the connections: [`answered`] comes first.
pub struct Listener {
    pub addr: SocketAddr,
    _tasks: tokio::task::JoinSet<()>,
}

impl Listener {
    pub fn serve(main: &App, listener: TcpListener) -> crate::Result<Listener> {
        let addr = listener.local_addr()?;
        Listener::serve_from(main, addr, Incoming::Listener(listener))
    }

    pub(crate) fn serve_from(main: &App, addr: SocketAddr, incoming: Incoming) -> crate::Result<Listener> {
        let registry = main.org_registry().context("this app has no orgs (RxFerrix::orgs)")?;
        let peers: Arc<Peers> = registry.peers(main)?;
        let (timing, main) = (peers.timing, main.clone());
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(crate::ops::follow::accept(incoming, peers.tls.clone(), timing, move |protocol, stream| {
            let main = main.clone();
            async move {
                match protocol {
                    Protocol::Orgs => serve(&main, stream).await,
                    Protocol::Frames => super::moving::serve(&main, stream, timing).await,
                    Protocol::Http | Protocol::Votes | Protocol::Servers => {
                        anyhow::bail!("this server isn't a primary")
                    }
                }
            }
        }));
        Ok(Listener { addr, _tasks: tasks })
    }
}
