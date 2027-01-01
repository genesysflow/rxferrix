//! Read-only followers (`serve --followers`, `serve --follow`). A follower is a second server with a copy of the
//! database, which it keeps up to date by replaying the primary's commits as they happen, and from which it answers
//! queries and live subscriptions. Clients' mutations and actions it sends to the primary; it refuses every other write
//! (`UserError` `read_only`).
//!
//! **Connections** ([`link`]). The follower connects to the primary's `--followers` address; each side proves that it
//! has the same `auth_secret.key`, and gives up a connection on which nothing moves any more. The follower's first
//! message is a [`Hello`], which says what the connection is for ([`Wants`]); the primary's is a [`Welcome`].
//!
//! - *A copy* of the database: a snapshot (`VACUUM INTO`), in pieces.
//! - *The feed*: frames of consecutive journal rows (lines `ts \t time \t changes`) as commits land; the follower sends
//!   the ts it has reached (`u64`) after each batch it replays. In between, the follower asks for the primary's latest
//!   ts ([`ASK`]) and gets it back ([`LATEST`], `u64`): once it has replayed that one, it had everything the primary had
//!   when it asked. That is what `/api/health` goes by, however slow the network is, and whatever the clocks say.
//! - *Calls* ([`calls`]): clients' mutations and actions, which run on the primary. The follower answers once it has
//!   replayed the commits the call made, so its clients read their writes as they would on the primary.
//! - *Requests* ([`http`]): the HTTP requests that only the primary can answer, such as signing in.
//!
//! **Journal.** A primary ([`Role::Primary`]) journals every commit from the moment it opens. A row is kept until every
//! follower has applied the commit *after* it, so a follower that connects again can prove, with its last commit's ts
//! and time, that its history is the primary's: a primary restored to an earlier point reaches the same ts again with
//! other commits. Which followers there are and where they are is kept in `_meta`, so a primary that restarts, or hands
//! over to a new version, still has what they lack. Rows aren't held back for a follower that has been away for
//! [`FeedOptions::grace`], nor for one that is more than [`FeedOptions::max_pending`] behind.
//!
//! **Starting over.** A follower the journal can't continue is told so ([`NeedsCopy`]). It then stops serving, and
//! `serve --follow` throws its copy away, gets a new one and serves again. Only for that reason, and only a copy it made
//! itself ([`MARKER`]).
//!
//! **Versions.** Both servers must have the same tables and the same version of RxFerrix ([`build`]): a commit is
//! replayed as the documents it wrote. A follower of another build is told so ([`Incompatible`]) and stops; once it is
//! upgraded too, it gets a new copy.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::App;
use crate::db::dedup;
use crate::db::journal::{self, Consumer, JournalEntry};
use crate::db::storage;
use crate::ops::cluster::list::ServerList;
use crate::ops::cluster::{Cluster, read_list};

pub(crate) mod calls;
pub(crate) mod files;
pub(crate) mod http;
pub(crate) mod link;

use link::{Backoff, Frames, Protocol, Tls};
pub use link::{Timing, WrongKey};

/// The most entries and bytes of changes per frame, and per transaction on the follower.
const BATCH: usize = 4096;
const BATCH_BYTES: usize = 8 << 20;
/// A follower reads this much ahead of what it has replayed.
const AHEAD_BYTES: usize = 4 * BATCH_BYTES;
/// What a server gets that elects its primary, besides the journal rows. The recorded responses (JSON) of the mutations in
/// the next ones ([`dedup`]).
const ANSWERS: u8 = b'a';
/// Up to where a majority has the commits, and up to where every server has them (two `u64`).
const SETTLED: u8 = b'!';
/// A follower's frame that asks for the primary's latest ts, and the first byte of the answer (journal rows begin with a
/// digit).
const ASK: &[u8] = b"?";
const LATEST: u8 = b'=';
/// How often it asks, at most.
const ASK_EVERY: Duration = Duration::from_secs(1);
/// Releasing journal rows takes the writer lock and ends its open group: not on every acknowledgement.
const RELEASE_EVERY: Duration = Duration::from_secs(1);
/// A copy is sent in pieces of this size.
const COPY_PIECE: usize = 256 << 10;
/// The most connections that may be in their handshake at once: until it is done, anyone can make them. One more, and the
/// oldest of them has to go. (If the new one waited instead, a stranger who holds some open would keep the servers away.)
const HANDSHAKES: usize = 256;
/// How often that is worth a warning.
const WARN_HANDSHAKES: Duration = Duration::from_secs(60);
/// The most connections with requests ([`http`]): one per follower, and its earlier ones that haven't ended.
const REQUEST_CONNECTIONS: u32 = 1024;
/// How long [`Feed::stop`] waits for the requests that are under way when the app closes.
const REQUESTS_GRACE: Duration = Duration::from_secs(5);
/// The file in a follower's data directory that makes the database there a copy, which may be thrown away.
pub const MARKER: &str = "follower.json";

/// `_meta` key: `[ts, time]` of the commit since which every commit has been journaled for followers.
const META_FROM: &str = journal::META_FOLLOWERS_FROM;
/// `_meta` key: `{name: ts}`, the followers and what each has applied.
const META_NAMES: &str = journal::META_FOLLOWERS;

/// What a server is to others (`AppOptions::role`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Role {
    #[default]
    Alone,
    /// It may have followers ([`Feed`]): it journals every commit.
    Primary,
    /// It writes nothing but what it replays ([`follow`]).
    Follower,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Hello {
    pub(crate) follower: String,
    /// [`build`].
    pub(crate) build: String,
    pub(crate) wants: Wants,
    /// Of a server that elects its primary (`super::cluster`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) member: Option<Member>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Member {
    /// The term whose primary it takes the other server for.
    term: u64,
    /// Its last commit's ([`Wants::Feed`]).
    last: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Wants {
    Copy,
    /// Every commit after this one: the ts and time of its last.
    Feed(u64, f64),
    Calls,
    /// Stored files, by their ids ([`files`]).
    Files,
    /// Those that are uploaded from now on, ahead of their commits.
    NewFiles,
    /// The database and files of this org, which is moving there (`crate::orgs::moving`).
    Org(String),
    /// That the other server keeps a copy of an org (`crate::orgs::standby`): it gets the commits.
    StandBy(crate::orgs::standby::Copy),
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Welcome {
    /// What was asked for follows.
    Go,
    /// This many bytes follow.
    Copy(u64),
    NeedsCopy(String),
    Incompatible(String),
    /// Not now.
    Refused(String),
}

/// This follower's database can't be continued from the primary's journal: it needs a new copy.
#[derive(Debug)]
pub struct NeedsCopy(pub String);

impl std::fmt::Display for NeedsCopy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "this follower needs a new copy of the database: {}", self.0)
    }
}

impl std::error::Error for NeedsCopy {}

/// The primary runs another version of the app.
#[derive(Debug)]
pub struct Incompatible(pub String);

impl std::fmt::Display for Incompatible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the primary can't be followed by this version of the app: {}", self.0)
    }
}

impl std::error::Error for Incompatible {}

/// Why [`follow`] stopped, when it was a commit it couldn't replay.
#[derive(Debug)]
struct ReplayFailed;

impl std::fmt::Display for ReplayFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("replaying the primary's commits failed")
    }
}

impl std::error::Error for ReplayFailed {}

/// What two servers must have in common: RxFerrix's version, and every table with its indexes.
pub(crate) fn build() -> &'static str {
    static BUILD: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BUILD.get_or_init(|| {
        let mut tables: Vec<String> = crate::runtime::registered_tables()
            .iter()
            .map(|t| {
                let special = (&t.search_indexes, &t.vector_indexes, &t.aggregates);
                format!("{} {} {special:?}", t.name, crate::db::schema_check::fingerprint(t))
            })
            .collect();
        tables.sort();
        tables.dedup();
        let version = env!("CARGO_PKG_VERSION");
        format!("{version}-{}", &blake3::hash(tables.join("\n").as_bytes()).to_hex()[..16])
    })
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Run `work` with a connection's frames, and a channel for those it sends, which are written (with heartbeats)
/// meanwhile, and to the last when it ends well.
pub(crate) async fn session<T>(
    stream: tokio_rustls::TlsStream<tokio::net::TcpStream>,
    timing: Timing,
    work: impl AsyncFnOnce(Frames, mpsc::Sender<Vec<u8>>) -> crate::Result<T>,
) -> crate::Result<T> {
    let (read, write) = link::split(stream, timing);
    let (tx, rx) = mpsc::channel(4);
    let mut writing = std::pin::pin!(link::write_frames(write, rx, timing));
    let mut work = std::pin::pin!(work(read, tx));
    tokio::select! {
        r = &mut work => {
            let done = r?;
            writing.await?;
            Ok(done)
        }
        r = &mut writing => {
            r?;
            work.await
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The primary's side
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub struct FeedOptions {
    /// How long a follower that is gone still holds back journal rows.
    pub grace: Duration,
    /// How many bytes of changes the journal may hold for followers. The one furthest behind is given up past it.
    pub max_pending: u64,
    pub timing: Timing,
}

impl Default for FeedOptions {
    fn default() -> Self {
        FeedOptions { grace: Duration::from_secs(3600), max_pending: 1 << 30, timing: Timing::default() }
    }
}

struct Follower {
    /// Every commit up to it is applied there.
    acked: u64,
    /// Which of its connections is the current one; `None` when it is gone, and since when.
    connection: Result<u64, Instant>,
}

/// The primary's side of a server that was elected.
pub(crate) struct Elected {
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) term: u64,
    /// Up to where a majority has the commits.
    pub(crate) settled: watch::Receiver<u64>,
    /// Whether what is here is settled: before that, the others get commits, and nothing else.
    pub(crate) ready: watch::Receiver<bool>,
}

struct Shared {
    app: App,
    elected: Option<Elected>,
    /// The lowest commit that a follower is at.
    floor: AtomicU64,
    options: FeedOptions,
    tls: Tls,
    followers: Mutex<HashMap<String, Follower>>,
    connections: AtomicU64,
    /// One copy at a time: each reads the whole database and needs room for another one.
    copying: Arc<Semaphore>,
    /// A permit for each connection with requests ([`http`]), so that [`Feed::stop`] can wait for them.
    requests: Semaphore,
}

pub async fn listen(addr: SocketAddr) -> crate::Result<TcpListener> {
    TcpListener::bind(addr).await.with_context(|| format!("listening for followers on {addr}"))
}

/// Where the connections of other servers come from.
pub(crate) enum Incoming {
    Listener(TcpListener),
    /// Whoever has the listener has accepted them (`super::cluster`).
    Handed(mpsc::Receiver<crate::ops::cluster::Handed>),
}

/// The primary's side of its followers. Dropping it stops serving them.
pub struct Feed {
    pub addr: SocketAddr,
    shared: Arc<Shared>,
    tasks: tokio::task::JoinSet<()>,
}

impl Feed {
    /// [`listen`] and [`serve`](Feed::serve).
    pub async fn start(app: &App, addr: SocketAddr, options: FeedOptions) -> crate::Result<Feed> {
        Feed::serve(app, listen(addr).await?, options).await
    }

    /// Serve the followers that connect to `listener`. The app must be opened as a [`Role::Primary`].
    pub async fn serve(app: &App, listener: TcpListener, options: FeedOptions) -> crate::Result<Feed> {
        let addr = listener.local_addr()?;
        Feed::serve_from(app, addr, Incoming::Listener(listener), options, None).await
    }

    pub(crate) async fn serve_from(
        app: &App,
        addr: SocketAddr,
        incoming: Incoming,
        options: FeedOptions,
        elected: Option<Elected>,
    ) -> crate::Result<Feed> {
        anyhow::ensure!(app.options().role == Role::Primary, "the app must be opened with `Role::Primary`");
        let mut known = app.db().with_writer(|c| read_meta::<BTreeMap<String, u64>>(c, META_NAMES)).await?;
        if let Some(elected) = &elected {
            // Wherever each of the others is, what they were all sent is there: it was kept for this.
            let kept = |c: &rusqlite::Connection| storage::read_meta_u64(c, journal::META_FOLLOWERS_TS);
            let kept = app.db().with_writer(kept).await? + 1;
            let (me, list) = (&elected.cluster.options.name, elected.cluster.list());
            let others = list.servers.iter().filter(|s| s.name != *me);
            known = Some(others.map(|s| (s.name.clone(), kept)).collect());
            if files::place(app.dir(), app.options()).is_some() {
                app.set_file_spread(files::Spread::new(list.majority()));
            }
        }
        let gone = Instant::now();
        let shared = Arc::new(Shared {
            app: app.clone(),
            options,
            tls: Tls::new(&app.auth().keys.follow_keys())?,
            followers: Mutex::new(
                known
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(name, acked)| (name, Follower { acked, connection: Err(gone) }))
                    .collect(),
            ),
            connections: AtomicU64::new(0),
            copying: Arc::new(Semaphore::new(1)),
            elected,
            floor: AtomicU64::new(0),
            requests: Semaphore::new(REQUEST_CONNECTIONS as usize),
        });
        let mut tasks = tokio::task::JoinSet::new();
        let (tls, timing, serving) = (shared.tls.clone(), shared.options.timing, shared.clone());
        tasks.spawn(accept(incoming, tls, timing, move |protocol, stream| {
            let shared = serving.clone();
            async move {
                if protocol != Protocol::Frames {
                    shared.ready().await;
                }
                match protocol {
                    Protocol::Frames => {
                        session(stream, timing, async |read, tx| welcome(&shared, read, tx).await).await
                    }
                    Protocol::Http => {
                        let _serving = shared.requests.acquire().await;
                        http::serve(&shared.app, stream, timing).await
                    }
                    Protocol::Orgs => crate::orgs::proxy::serve(&shared.app, stream).await,
                    Protocol::Votes => Ok(()),
                    Protocol::Servers => match &shared.elected {
                        Some(e) => crate::ops::cluster::members::serve(&shared.app, &e.cluster, e.term, stream).await,
                        None => Ok(()),
                    },
                }
            }
        }));
        tasks.spawn({
            let shared = shared.clone();
            async move {
                let mut released = None;
                loop {
                    tokio::time::sleep(RELEASE_EVERY).await;
                    if let Some(elected) = &shared.elected {
                        // One that isn't one of the servers any more hears of it before it goes, and keeps nothing.
                        let list = elected.cluster.list();
                        let stays = |name: &str, f: &Follower| f.connection.is_ok() || list.get(name).is_some();
                        lock(&shared.followers).retain(|name, f| stays(name, f));
                        if let Some(spread) = shared.app.file_spread() {
                            spread.among(list.majority());
                        }
                    }
                    if let Err(e) = release(&shared, &mut released).await {
                        tracing::warn!("releasing the followers' journal rows: {e:#}");
                    }
                }
            }
        });
        Ok(Feed { addr, shared, tasks })
    }

    /// Followers and the ts each has reached.
    pub fn followers(&self) -> Vec<(String, u64)> {
        lock(&self.shared.followers).iter().map(|(n, f)| (n.clone(), f.acked)).collect()
    }

    /// Stop serving followers. Calls of theirs that run do go on, like those of clients whose connection ends.
    pub async fn stop(mut self) {
        if self.shared.app.is_closing() {
            // Each connection ends with its last request, like those of the server's own clients.
            let requests = self.shared.requests.acquire_many(REQUEST_CONNECTIONS);
            let _ = tokio::join!(
                tokio::time::timeout(REQUESTS_GRACE, requests),
                crate::orgs::proxy::answered(&self.shared.app, REQUESTS_GRACE),
            );
        }
        self.tasks.shutdown().await;
    }
}

/// Accept the connections of servers that have the key, and `serve` each.
pub(crate) async fn accept<F>(
    incoming: Incoming,
    tls: Tls,
    timing: Timing,
    serve: impl Fn(Protocol, tokio_rustls::TlsStream<tokio::net::TcpStream>) -> F + Clone + Send + 'static,
) where
    F: Future<Output = crate::Result<()>> + Send + 'static,
{
    // Dropped with this task: its connections end too.
    let mut connections = tokio::task::JoinSet::new();
    let listener = match incoming {
        Incoming::Listener(listener) => listener,
        Incoming::Handed(mut handed) => {
            while let Some((protocol, stream)) = handed.recv().await {
                let serving = serve(protocol, stream);
                connections.spawn(async move {
                    if let Err(e) = serving.await {
                        ended(None, &e);
                    }
                });
                while connections.try_join_next().is_some() {}
            }
            // (The app has gone on to another round, and this ends with it.)
            return std::future::pending().await;
        }
    };
    // Those that haven't proven themselves, the oldest first: each is told to end by what is sent here.
    let mut handshakes: VecDeque<tokio::sync::oneshot::Sender<()>> = VecDeque::new();
    let mut warned: Option<Instant> = None;
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                // Out of file descriptors, or a connection that was gone again.
                tracing::warn!("accepting a follower's connection: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        handshakes.retain(|handshake| !handshake.is_closed());
        if handshakes.len() >= HANDSHAKES
            && let Some(oldest) = handshakes.pop_front()
        {
            let _ = oldest.send(());
            if warned.is_none_or(|at| at.elapsed() > WARN_HANDSHAKES) {
                warned = Some(Instant::now());
                tracing::warn!(
                    %peer,
                    "many connections to the address for other servers that don't prove to be one: only the servers \
                     should be able to reach it"
                );
            }
        }
        let (handshake, mut must_go) = tokio::sync::oneshot::channel();
        handshakes.push_back(handshake);
        let (tls, serve) = (tls.clone(), serve.clone());
        connections.spawn(async move {
            let accepted = tokio::select! {
                accepted = tls.accept(stream, timing) => accepted,
                _ = &mut must_go => return,
            };
            drop(must_go);
            let (protocol, stream) = match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    tracing::warn!(%peer, "refused a connection to the address for other servers: {e:#}");
                    return;
                }
            };
            if let Err(e) = serve(protocol, stream).await {
                ended(Some(peer), &e);
            }
        });
        while connections.try_join_next().is_some() {}
    }
}

/// Another server's connection has come to an end.
fn ended(peer: Option<SocketAddr>, e: &crate::Error) {
    let peer = peer.map(tracing::field::display);
    // (It was stopped, or killed: whoever needs it says so.)
    let gone = e.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof);
    match gone {
        true => tracing::debug!(peer, "another server closed its connection"),
        false => tracing::warn!(peer, "another server's connection ended: {e:#}"),
    }
}

/// Answer a follower's connection with what it wants.
async fn welcome(shared: &Shared, mut read: Frames, tx: mpsc::Sender<Vec<u8>>) -> crate::Result<()> {
    let hello: Hello = read.next_json().await?;
    if hello.build != build() {
        let reason = format!("it runs {}, this one {}", build(), hello.build);
        tracing::warn!(follower = hello.follower, "a follower of another version of the app: {reason}");
        return hang_up(read, tx, &Welcome::Incompatible(reason)).await;
    }
    if let Some(elected) = &shared.elected
        && !matches!(hello.wants, Wants::Org(_) | Wants::StandBy(_))
        && let Err(reason) = elected.expects(&hello)
    {
        return hang_up(read, tx, &Welcome::Refused(reason)).await;
    }
    if !matches!(hello.wants, Wants::Copy | Wants::Feed(..) | Wants::Files) {
        shared.ready().await;
    }
    match hello.wants {
        Wants::Calls => {
            send(&tx, &Welcome::Go).await?;
            calls::serve(&shared.app, read, tx).await
        }
        Wants::Files => {
            send(&tx, &Welcome::Go).await?;
            files::serve(&shared.app, read, tx).await
        }
        Wants::NewFiles => {
            let spread = shared.app.file_spread().context("only for servers that elect their primary")?;
            send(&tx, &Welcome::Go).await?;
            let connection = shared.connections.fetch_add(1, Ordering::Relaxed);
            spread.serve(connection, &shared.app, read, tx).await
        }
        Wants::Org(name) => crate::orgs::moving::send(&shared.app, &name, read, tx).await,
        Wants::StandBy(copy) => crate::orgs::standby::keep(&shared.app, hello.follower, copy, read, tx).await,
        Wants::Copy => {
            copy(shared, &hello.follower, &tx).await?;
            read_out(read, tx).await
        }
        Wants::Feed(ts, time) => match register(shared, &hello.follower, Some((ts, time)), hello.member).await? {
            Err(reason) => {
                tracing::warn!(follower = hello.follower, "a follower needs a new copy: {reason}");
                hang_up(read, tx, &Welcome::NeedsCopy(reason)).await
            }
            Ok(connected) => {
                send(&tx, &Welcome::Go).await?;
                if let Some(elected) = &shared.elected {
                    send(&tx, &elected.cluster.terms()).await?;
                }
                tracing::info!(follower = hello.follower, ts, "a follower is connected");
                feed(shared, connected, read, tx).await
            }
        },
    }
}

impl Elected {
    /// Whether a server is one of the others, and takes this one for what it is.
    fn expects(&self, hello: &Hello) -> Result<(), String> {
        let known = hello.follower != self.cluster.options.name && self.cluster.list().get(&hello.follower).is_some();
        match hello.member {
            _ if !known => Err(format!("`{}` isn't one of the servers", hello.follower)),
            Some(member) if member.term == self.term => Ok(()),
            _ => Err("it is the primary of another term".into()),
        }
    }
}

impl Shared {
    /// Resolves once this server knows that what it has is settled.
    async fn ready(&self) {
        if let Some(elected) = &self.elected {
            // (Without a sender it never will be, and this connection ends with the app.)
            if elected.ready.clone().wait_for(|ready| *ready).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Send this as the last message.
pub(crate) async fn hang_up(read: Frames, tx: mpsc::Sender<Vec<u8>>, message: &Welcome) -> crate::Result<()> {
    send(&tx, message).await?;
    read_out(read, tx).await
}

/// All that there is to send is sent: wait until the other side, having read it, closes the connection. Closing it here,
/// with a heartbeat from there not read yet, would reset it, and what is on its way be lost.
pub(crate) async fn read_out(mut read: Frames, tx: mpsc::Sender<Vec<u8>>) -> crate::Result<()> {
    drop(tx);
    while read.next().await.is_ok() {}
    Ok(())
}

pub(crate) async fn send(tx: &mpsc::Sender<Vec<u8>>, message: &impl Serialize) -> crate::Result<()> {
    send_frames(tx, link::json_frame(message)?).await
}

pub(crate) async fn send_frames(tx: &mpsc::Sender<Vec<u8>>, frames: Vec<u8>) -> crate::Result<()> {
    tx.send(frames).await.map_err(|_| anyhow::anyhow!("the connection ended"))
}

fn read_meta<T: serde::de::DeserializeOwned>(c: &rusqlite::Connection, key: &str) -> crate::Result<Option<T>> {
    use rusqlite::OptionalExtension;
    let stored: Option<String> = c.query_row("SELECT v FROM _meta WHERE k = ?1", [key], |r| r.get(0)).optional()?;
    Ok(stored.map(|s| serde_json::from_str(&s)).transpose()?)
}

/// The followers that the server with this data directory keeps commits for. It may run.
pub(crate) fn known(dir: &Path) -> crate::Result<Vec<String>> {
    let path = dir.join("data.db");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let names: Option<BTreeMap<String, u64>> = read_meta(&storage::open_reader(&path)?, META_NAMES)?;
    Ok(names.unwrap_or_default().into_keys().collect())
}

fn write_meta(c: &rusqlite::Connection, key: &str, value: &impl Serialize) -> crate::Result<()> {
    storage::write_meta(c, key, rusqlite::types::Value::Text(serde_json::to_string(value)?))
}

/// When the app opens, before it commits anything: whether the journal goes on where it was, or begins here. A server
/// that isn't a primary (any more) lets go of what it kept for followers: its commits would leave a gap.
pub(crate) async fn begin_journal(app: &App) -> crate::Result<()> {
    let journal = app.db().journal();
    let primary = app.options().role == Role::Primary || app.options().elects;
    app.db()
        .with_writer(|c| {
            let from: Option<(u64, f64)> = read_meta(c, META_FROM)?;
            if !primary {
                if from.is_some() {
                    c.execute(
                        "DELETE FROM _meta WHERE k IN (?1, ?2, ?3)",
                        [META_FROM, META_NAMES, journal::META_FOLLOWERS_TS],
                    )?;
                    if !journal.others_active(Consumer::Followers) {
                        journal.sub_pending_bytes(journal::trim(c, u64::MAX)?);
                    }
                }
                return Ok(());
            }
            journal.set_consumer(Consumer::Followers, true);
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            let newest: Option<i64> = c.query_row("SELECT MAX(ts) FROM _journal", [], |r| r.get(0))?;
            // (Another version, which doesn't know of followers, may have run in between.)
            if from.is_some_and(|(ts, _)| ts == latest || newest == Some(latest as i64)) {
                return Ok(());
            }
            write_meta(c, META_FROM, &(latest, storage::read_meta_f64(c, storage::META_TIME)?))?;
            write_meta(c, META_NAMES, &BTreeMap::<String, u64>::new())?;
            storage::write_meta(c, journal::META_FOLLOWERS_TS, rusqlite::types::Value::Integer(latest as i64))?;
            Ok(())
        })
        .await
}

fn positions(followers: &HashMap<String, Follower>) -> BTreeMap<String, u64> {
    followers.iter().map(|(name, f)| (name.clone(), f.acked)).collect()
}

/// Where the followers are, as [`release`] last recorded it; without any, the primary's own latest commit.
type Released = (BTreeMap<String, u64>, u64);

/// Let go of the journal rows no follower needs. `released`: what the last call left, so that one with nothing to do
/// leaves the writer alone.
async fn release(shared: &Shared, released: &mut Option<Released>) -> crate::Result<()> {
    let journal = shared.app.db().journal();
    let (grace, max) = (shared.options.grace, shared.options.max_pending);
    let present = |followers: &mut HashMap<String, Follower>, latest: u64| -> Released {
        followers.retain(|name, f| {
            let keep = f.connection.map_or_else(|gone| gone.elapsed() < grace, |_| true);
            if !keep {
                tracing::warn!(follower = name, "a follower has been away for {grace:?}: not waiting for it any more");
            }
            keep
        });
        let present = positions(followers);
        let without = if present.is_empty() { latest } else { 0 };
        (present, without)
    };
    let now = present(&mut lock(&shared.followers), shared.app.db().write_log().latest());
    if released.as_ref() == Some(&now) && journal.pending_bytes() <= max {
        return Ok(());
    }
    let left = shared
        .app
        .db()
        .with_writer(|c| {
            // Under the writer lock, like the registration of a follower: neither misses the other.
            let mut followers = lock(&shared.followers);
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            loop {
                let left = present(&mut followers, latest);
                let last = left.0.iter().min_by_key(|(_, acked)| **acked).map(|(n, acked)| (n.clone(), *acked));
                let floor = last.as_ref().map_or(latest, |(_, acked)| *acked);
                journal::release(c, journal, Consumer::Followers, floor.saturating_sub(1))?;
                let others = journal::others_floor(c, journal, Consumer::Followers)?;
                match last {
                    // (Not if replication or the analytics copy would keep the rows anyway.)
                    Some((name, acked))
                        if acked < latest && journal.pending_bytes() > max && others.is_none_or(|o| o >= acked) =>
                    {
                        tracing::warn!(
                            follower = name,
                            commits = latest - acked,
                            "a follower is more than {max} bytes behind: not waiting for it any more"
                        );
                        followers.remove(&name);
                    }
                    _ => {
                        shared.floor.store(floor, Ordering::Relaxed);
                        write_meta(c, META_NAMES, &left.0)?;
                        return Ok(left);
                    }
                }
            }
        })
        .await?;
    *released = Some(left);
    Ok(())
}

/// A follower's current connection; marks it as gone when it ends.
struct Connected<'a> {
    shared: &'a Shared,
    name: String,
    id: u64,
    /// The commit it has.
    at: u64,
}

impl Connected<'_> {
    /// Fails if the follower was given up, or has connected anew.
    fn acked(&self, ts: u64) -> crate::Result<()> {
        match lock(&self.shared.followers).get_mut(&self.name) {
            Some(f) if f.connection == Ok(self.id) => f.acked = f.acked.max(ts),
            _ => anyhow::bail!("the follower {} isn't waited for on this connection any more", self.name),
        }
        if let Some(elected) = &self.shared.elected {
            elected.cluster.acked(elected.term, &self.name, ts)?;
        }
        Ok(())
    }
}

impl Drop for Connected<'_> {
    fn drop(&mut self) {
        if let Some(f) = lock(&self.shared.followers).get_mut(&self.name)
            && f.connection == Ok(self.id)
        {
            f.connection = Err(Instant::now());
            if let Some(elected) = &self.shared.elected {
                elected.cluster.gone(elected.term, &self.name);
            }
        }
    }
}

/// From here on, every commit after `at` (its last commit's ts and time; `None`: after the latest one) is kept for the
/// follower. `Err`: why the journal can't continue it.
async fn register<'a>(
    shared: &'a Shared,
    name: &str,
    at: Option<(u64, f64)>,
    member: Option<Member>,
) -> crate::Result<Result<Connected<'a>, String>> {
    if let (Some(elected), Some(member), Some((ts, _))) = (&shared.elected, member, at)
        && crate::ops::cluster::term_at(&elected.cluster.terms(), ts) != member.last
    {
        return Ok(Err(format!("commit {ts} there was made in term {}: it is another one here", member.last)));
    }
    let id = shared.connections.fetch_add(1, Ordering::Relaxed);
    let at = shared
        .app
        .db()
        .with_writer(|c| {
            use rusqlite::OptionalExtension;
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            let at = match at {
                None => latest,
                Some((ts, time)) => {
                    let row = |ts: u64| -> rusqlite::Result<Option<f64>> {
                        c.query_row("SELECT time FROM _journal WHERE ts = ?1", [ts as i64], |r| r.get(0)).optional()
                    };
                    let from: Option<(u64, f64)> = read_meta(c, META_FROM)?;
                    let known = match from {
                        _ if ts == latest => Some(storage::read_meta_f64(c, storage::META_TIME)?),
                        Some((from, time)) if from == ts => Some(time),
                        Some((from, _)) if from < ts => row(ts)?,
                        _ => None,
                    };
                    match known {
                        Some(t) if t != time => return Ok(Err(format!("commit {ts} is another one here"))),
                        Some(_) if ts == latest || row(ts + 1)?.is_some() => ts,
                        _ => return Ok(Err(format!("the journal no longer has commit {ts} (now at {latest})"))),
                    }
                }
            };
            let mut followers = lock(&shared.followers);
            followers.insert(name.to_string(), Follower { acked: at, connection: Ok(id) });
            // At once, not with the next `release`: a primary that is killed before it still knows this one.
            write_meta(c, META_NAMES, &positions(&followers))?;
            Ok(Ok(at))
        })
        .await?;
    Ok(at.map(|at| Connected { shared, name: name.to_string(), id, at }))
}

/// A connection of its own for reading, so that a follower far behind takes none from the app's queries.
pub(crate) fn read_only(path: &Path) -> crate::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.pragma_update(None, "busy_timeout", 10_000)?;
    Ok(conn)
}

/// Send a copy of the database.
async fn copy(shared: &Shared, name: &str, tx: &mpsc::Sender<Vec<u8>>) -> crate::Result<()> {
    let one = shared.copying.clone().acquire_owned().await?;
    let started = Instant::now();
    // First, so that no commit made after the copy is let go of. (Until the follower has the feed, it holds back rows
    // like one that is away.)
    let Ok(connected) = register(shared, name, None, None).await? else { anyhow::bail!("a copy was refused") };
    tracing::info!(follower = name, "copying the database for a follower");
    let app_dir = shared.app.dir().to_path_buf();
    let copied = tokio::task::spawn_blocking(move || -> crate::Result<_> {
        let dir = tempfile::Builder::new().prefix("follower-copy-").tempdir_in(&app_dir)?;
        let copy = dir.path().join("data.db");
        crate::ops::backup::snapshot_db(&app_dir.join("data.db"), &copy)?;
        // What this server's own journal and replication are at is no business of the copy: it may serve on its own
        // one day.
        let conn = rusqlite::Connection::open(&copy)?;
        journal::scrub(&conn)?;
        conn.close().map_err(|(_, e)| e)?;
        // (`one` too: should the follower be gone meanwhile, another copy is made only after this one.)
        Ok((std::fs::File::open(&copy)?, dir, one))
    })
    .await??;
    let (file, _dir, _one) = copied;
    let mut file = tokio::fs::File::from_std(file);
    let bytes = file.metadata().await?.len();
    send(tx, &Welcome::Copy(bytes)).await?;
    let mut left = bytes;
    while left > 0 {
        let mut out = Vec::new();
        let mut piece = vec![0; left.min(COPY_PIECE as u64) as usize];
        file.read_exact(&mut piece).await?;
        left -= piece.len() as u64;
        link::frame(&mut out, |out| {
            out.extend_from_slice(&piece);
            Ok(())
        })?;
        send_frames(tx, out).await?;
    }
    tracing::info!(follower = name, bytes, ts = connected.at, took = ?started.elapsed(), "copied the database");
    Ok(())
}

/// Send every commit after the one the follower has, as they are made.
async fn feed(
    shared: &Shared,
    connected: Connected<'_>,
    mut read: Frames,
    tx: mpsc::Sender<Vec<u8>>,
) -> crate::Result<()> {
    let acks = async {
        loop {
            let ts = read.next().await?;
            if ts == ASK {
                let mut out = Vec::new();
                link::frame(&mut out, |out| {
                    out.push(LATEST);
                    out.extend(shared.app.db().write_log().latest().to_be_bytes());
                    Ok(())
                })?;
                send_frames(&tx, out).await?;
                continue;
            }
            connected.acked(u64::from_be_bytes(ts[..].try_into().context("a malformed acknowledgement")?))?;
        }
        #[allow(unreachable_code)]
        Ok::<_, crate::Error>(())
    };
    let feed = async {
        let mut at = connected.at;
        // (Also those that aren't published yet: it is the followers that they wait for.)
        let mut commits = shared.app.db().gate().commits();
        let mut settled = shared.elected.as_ref().map(|elected| elected.settled.clone());
        let mut answers = 0;
        if shared.elected.is_some() {
            // It has them on its disk, and may be the one a majority lacked.
            connected.acked(at)?;
        }
        let mut told = None;
        let mut conn = Some(read_only(&shared.app.dir().join("data.db"))?);
        loop {
            if let Some(settled) = &mut settled {
                let now = (*settled.borrow_and_update(), shared.floor.load(Ordering::Relaxed));
                if told != Some(now) {
                    let mut out = Vec::new();
                    link::frame(&mut out, |out| {
                        out.push(SETTLED);
                        out.extend(now.0.to_be_bytes());
                        out.extend(now.1.to_be_bytes());
                        Ok(())
                    })?;
                    send_frames(&tx, out).await?;
                    told = Some(now);
                }
                if *commits.borrow_and_update() <= at {
                    tokio::select! {
                        r = commits.changed() => r?,
                        r = settled.changed() => r?,
                    }
                    continue;
                }
            }
            commits.wait_for(|latest| *latest > at).await?;
            let (source, with_answers) = (conn.take().expect("put back after each read"), settled.is_some());
            let (source, read) = tokio::task::spawn_blocking(move || {
                let read = journal::read_after(&source, at, BATCH, BATCH_BYTES).and_then(|entries| {
                    let last = entries.last().map_or(at, |e| e.ts);
                    let read = if with_answers {
                        dedup::read_between(&source, answers, at, last)?
                    } else {
                        Default::default()
                    };
                    Ok((entries, read))
                });
                (source, read)
            })
            .await?;
            conn = Some(source);
            let (entries, (records, row)) = read?;
            answers = row;
            if !records.is_empty() {
                let mut out = Vec::new();
                link::frame(&mut out, |out| {
                    out.push(ANSWERS);
                    Ok(serde_json::to_writer(out, &records)?)
                })?;
                send_frames(&tx, out).await?;
            }
            anyhow::ensure!(!entries.is_empty(), "commits after ts {at} are not in the journal");
            let mut out = Vec::new();
            link::frame(&mut out, |out| {
                for e in &entries {
                    anyhow::ensure!(e.ts == at + 1, "the journal has a gap after ts {at}");
                    at = e.ts;
                    // (The changes are compact JSON: no raw tab or newline.)
                    out.extend(format!("{}\t{}\t", e.ts, e.time).as_bytes());
                    out.extend(e.changes.as_bytes());
                    out.push(b'\n');
                }
                Ok(())
            })?;
            send_frames(&tx, out).await?;
        }
        #[allow(unreachable_code)]
        Ok::<_, crate::Error>(())
    };
    tokio::select! {
        r = acks => r,
        r = feed => r,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The follower's side
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct FollowOptions {
    /// Which follower this is ([`prepare_dir`]).
    pub name: String,
    /// The primary's `--followers` address, `host:port`.
    pub primary: String,
    /// `GET /api/health` fails while this follower is more than this far behind the primary ([`ASK`]). `None`: never.
    pub stale_after: Option<Duration>,
    pub timing: Timing,
    /// For benchmarks of the primary: acknowledge commits without replaying them.
    #[doc(hidden)]
    pub discard: bool,
    /// The primary is whoever was elected, instead of `primary`.
    #[doc(hidden)]
    pub cluster: Option<Elections>,
}

/// [`FollowOptions::cluster`].
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct Elections(pub(crate) Arc<Cluster>);

impl FollowOptions {
    pub fn new(name: impl Into<String>, primary: impl Into<String>) -> FollowOptions {
        FollowOptions {
            name: name.into(),
            primary: primary.into(),
            stale_after: Some(Duration::from_secs(60)),
            timing: Timing::default(),
            discard: false,
            cluster: None,
        }
    }

    /// Of a server that elects its primary.
    pub(crate) fn elected(cluster: Arc<Cluster>) -> FollowOptions {
        let name = cluster.options.name.clone();
        FollowOptions { cluster: Some(Elections(cluster)), ..FollowOptions::new(name, "") }
    }

    /// `term`: of the primary that this is said to ([`primary`](Self::primary)).
    fn hello(&self, wants: Wants, term: u64) -> Hello {
        let member = self.cluster.as_ref().map(|Elections(cluster)| Member { term, last: cluster.last().term });
        Hello { follower: self.name.clone(), build: build().into(), wants, member }
    }

    /// Where the primary is, once there is one, and its term.
    pub(crate) async fn primary(&self) -> (String, u64) {
        match &self.cluster {
            Some(Elections(cluster)) => cluster.primary().await,
            None => (self.primary.clone(), 0),
        }
    }

    /// `work` with the primary of `term`, until there is another one.
    pub(crate) async fn while_primary<T>(
        &self,
        term: u64,
        work: impl Future<Output = crate::Result<T>>,
    ) -> crate::Result<T> {
        let Some(Elections(cluster)) = &self.cluster else { return work.await };
        tokio::select! {
            r = work => r,
            () = cluster.after(term) => Err(anyhow::anyhow!("there is another primary")),
        }
    }

    /// Before it is tried again to reach the primary of `term`: a while, or until there is another one.
    pub(crate) async fn pause(&self, backoff: &mut Backoff, term: u64) {
        let another = async {
            match &self.cluster {
                Some(Elections(cluster)) => cluster.after(term).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = tokio::time::sleep(backoff.next()) => {}
            () = another => backoff.reset(),
        }
    }
}

/// Say what this connection is for; `Welcome::Go` or `Copy`, or the refusal as an error.
pub(crate) async fn greet(read: &mut Frames, tx: &mpsc::Sender<Vec<u8>>, hello: &Hello) -> crate::Result<Welcome> {
    send(tx, hello).await?;
    match read.next_json().await? {
        Welcome::NeedsCopy(reason) => Err(NeedsCopy(reason).into()),
        Welcome::Incompatible(reason) => Err(Incompatible(reason).into()),
        Welcome::Refused(reason) => Err(anyhow::anyhow!("refused: {reason}")),
        go => Ok(go),
    }
}

/// What [`MARKER`] holds.
#[derive(Debug, Serialize, Deserialize)]
struct Marker {
    /// Tells this follower from others at the primary.
    id: String,
    /// The [`build`] that made the copy; empty without one. Another one gets a new copy: its tables and indexes may be
    /// others, and the primary's commits so far were not made for them.
    build: String,
}

fn read_marker(dir: &Path) -> crate::Result<Marker> {
    let path = dir.join(MARKER);
    let stored = std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_slice(&stored).with_context(|| format!("in {}", path.display()))
}

fn write_marker(dir: &Path, marker: &Marker) -> crate::Result<()> {
    let partial = dir.join(format!("{MARKER}.partial"));
    std::fs::write(&partial, serde_json::to_vec(marker)?)?;
    std::fs::File::open(&partial)?.sync_all()?;
    Ok(std::fs::rename(&partial, dir.join(MARKER))?)
}

/// Make `dir` a follower's data directory, unless it is one already; returns the follower's name. Refuses a directory
/// with a database of its own (it would be replaced), and one without the primary's `auth_secret.key`.
pub fn prepare_dir(dir: &Path) -> crate::Result<String> {
    let secret = crate::auth::tokens::SECRET_FILE;
    anyhow::ensure!(
        dir.join(secret).exists(),
        "a follower needs the primary's {secret}: copy it from the primary's data directory to {}",
        dir.display()
    );
    if dir.join(MARKER).exists() {
        return Ok(read_marker(dir)?.id);
    }
    anyhow::ensure!(
        !dir.join("data.db").exists(),
        "{} holds a database that isn't a copy of a primary's: a follower would replace it. Use another --dir",
        dir.display()
    );
    let id = crate::auth::tokens::random_token();
    write_marker(dir, &Marker { id: id.clone(), build: String::new() })?;
    Ok(id)
}

/// `dir` is about to be served by itself: if it was a follower's, its database is no longer a copy that may be thrown
/// away.
pub fn promote_dir(dir: &Path) -> crate::Result<()> {
    match std::fs::remove_file(dir.join(MARKER)) {
        Ok(()) => tracing::warn!(
            "{} was a follower's: from now on it is a database of its own, which gets no more of the primary's commits",
            dir.display()
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).context("removing the follower's marker"),
    }
    Ok(())
}

/// Remove a follower's copy. Only with nothing of the app left: SQLite removes a database's `-wal` by name when its
/// last connection closes.
pub fn discard_copy(dir: &Path) -> crate::Result<()> {
    anyhow::ensure!(dir.join(MARKER).exists(), "{} is not a follower's data directory", dir.display());
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        let database = ["data.db", "data.db-wal", "data.db-shm", "data.db-journal"].contains(&name);
        // The saved HNSW vector indexes describe that database.
        if database || name.starts_with("vector_index_") && name.ends_with(".hnsw") {
            std::fs::remove_file(dir.join(name)).with_context(|| format!("removing {name}"))?;
        }
    }
    Ok(())
}

/// Get a copy of the primary's database into `dir` ([`prepare_dir`]), unless it has one already, trying until there is one. Before
/// `App::open` (with [`Role::Follower`]). Returns whether it made one; fails if the primary refuses this follower.
pub async fn copy_database(dir: &Path, options: &FollowOptions) -> crate::Result<bool> {
    /// After a copy that began and failed (this disk may be full): each one is a lot of work for the primary.
    const AFTER_A_FAILED_COPY: Duration = Duration::from_secs(30);
    if dir.join("data.db").exists() {
        if read_marker(dir)?.build == build() {
            return Ok(false);
        }
        tracing::warn!("this follower's copy was made for another version of the app: getting a new one");
        discard_copy(dir)?;
    }
    let tls = Tls::new(&crate::auth::tokens::Keys::load_or_create(dir)?.follow_keys())?;
    let mut backoff = Backoff::default();
    loop {
        let mut began = false;
        let Err(e) = copy_once(dir, options, &tls, &mut began).await else { return Ok(true) };
        if e.is::<Incompatible>() || e.is::<WrongKey>() {
            return Err(e);
        }
        let wait = if began { AFTER_A_FAILED_COPY } else { backoff.next() };
        tracing::warn!("no copy of the primary's database, trying again in {wait:.1?}: {e:#}");
        tokio::time::sleep(wait).await;
    }
}

/// The same for a server that elects its primary: what it has stays there until the copy is whole.
/// `files`: where it has its own files, if it does.
pub(crate) async fn copy_from_elected(
    dir: &Path,
    files: Option<&Path>,
    options: &FollowOptions,
    cluster: &Cluster,
) -> crate::Result<()> {
    let (address, term) = options.primary().await;
    let copying = async {
        fetch(dir, options, &cluster.tls, (&address, term), &mut false).await?;
        if let Some(files) = files {
            files::fetch_missing(&dir.join(PARTIAL), files, options, &cluster.tls, (&address, term)).await?;
        }
        Ok(())
    };
    options.while_primary(term, copying).await?;
    cluster.replace(&dir.join(PARTIAL), term).await
}

async fn copy_once(dir: &Path, options: &FollowOptions, tls: &Tls, began: &mut bool) -> crate::Result<()> {
    fetch(dir, options, tls, (&options.primary, 0), began).await?;
    // (An earlier database's, if it was removed by hand: SQLite would take them for this one's.)
    for old in ["data.db-wal", "data.db-shm"] {
        let _ = std::fs::remove_file(dir.join(old));
    }
    write_marker(dir, &Marker { id: options.name.clone(), build: build().into() })?;
    std::fs::rename(dir.join(PARTIAL), dir.join("data.db"))?;
    crate::ops::backup::sync_dir(dir)
}

/// A copy that isn't whole yet, or not in its place.
const PARTIAL: &str = "data.db.partial";

/// Get a copy into [`PARTIAL`], from the primary at that address and of that term.
async fn fetch(
    dir: &Path,
    options: &FollowOptions,
    tls: &Tls,
    (address, term): (&str, u64),
    began: &mut bool,
) -> crate::Result<()> {
    let stream = tls.connect(address, Protocol::Frames, options.timing).await?;
    session(stream, options.timing, async |mut read, tx| {
        let Welcome::Copy(bytes) = greet(&mut read, &tx, &options.hello(Wants::Copy, term)).await? else {
            anyhow::bail!("the primary sent no copy");
        };
        *began = true;
        tracing::info!(bytes, "copying the primary's database");
        let partial = dir.join(PARTIAL);
        crate::ops::backup::create_private_file(&partial)?;
        let mut file = tokio::fs::OpenOptions::new().write(true).truncate(true).open(&partial).await?;
        let mut left = bytes;
        while left > 0 {
            let piece = read.next().await?;
            left = left.checked_sub(piece.len() as u64).context("more than the whole copy came")?;
            file.write_all(&piece).await?;
        }
        Ok(file.sync_all().await?)
    })
    .await
}

/// When a follower last had everything the primary had. `None`: never since it started.
type UpToDate = Mutex<Option<Instant>>;

/// What a follower has done so far.
#[derive(Debug, Default)]
pub struct Progress {
    /// Commits applied, transactions they were applied in, and times it connected.
    pub commits: AtomicU64,
    pub batches: AtomicU64,
    pub connections: AtomicU64,
}

/// Follow the primary until the app closes, connecting again as needed, and send it the clients' mutations and actions.
/// Fails with [`NeedsCopy`], [`Incompatible`] or [`WrongKey`] if the primary refuses this follower, or if a commit
/// can't be replayed; the app then closes ([`App::begin_close`]: its clients reconnect, to another server), since what
/// it serves would only grow older.
pub async fn follow(app: App, options: FollowOptions, progress: Arc<Progress>) -> crate::Result<()> {
    follow_from(app, options, progress, watch::Sender::new(false)).await
}

/// `confirmed`: set once what the database had when the app was opened is known to be the primary's too (with an elected
/// one: known to be settled). Before that, nobody should see it.
pub(crate) async fn follow_from(
    app: App,
    options: FollowOptions,
    progress: Arc<Progress>,
    confirmed: watch::Sender<bool>,
) -> crate::Result<()> {
    anyhow::ensure!(app.options().role == Role::Follower, "the app must be opened with `Role::Follower`");
    let tls = Tls::new(&app.auth().keys.follow_keys())?;
    if let Some(orgs) = app.org_registry()
        && options.cluster.is_none()
    {
        orgs.follows(&options.primary);
    }
    let opened_at = app.db().gate().latest();
    let settled = watch::Sender::new(0);
    let (up_to_date, replaying) = (Arc::new(UpToDate::default()), Default::default());
    let there = [(); 2].map(|()| Arc::new(tokio::sync::Notify::new()));
    let (http, requests) = http::connect(&options, tls.clone(), there[0].clone());
    let (files, with_files) = files::Files::new(&app, &options, tls.clone());
    let calls = calls::forward(&app, &options, tls.clone(), http, up_to_date.clone(), there[1].clone())?;
    let starting = async {
        if options.cluster.is_some() {
            settled.subscribe().wait_for(|ts| *ts >= opened_at).await?;
        }
        app.start_orgs();
        confirmed.send_replace(true);
        std::future::pending::<crate::Result<()>>().await
    };
    let replaying = async {
        let mut backoff = Backoff::default();
        loop {
            let before = progress.connections.load(Ordering::Relaxed);
            let (address, term) = options.primary().await;
            let from = (address.as_str(), term);
            let connection =
                follow_once(&app, &options, &tls, from, &up_to_date, &there, &progress, &replaying, &settled, &files);
            let Err(e) = options.while_primary(term, connection).await else { continue };
            // (With an elected one it goes on: this server votes, whatever version of the app it runs, and may be
            // upgraded next.)
            let other_version = e.is::<Incompatible>() && options.cluster.is_none();
            if e.is::<NeedsCopy>() || other_version || e.is::<WrongKey>() || e.is::<ReplayFailed>() {
                return e;
            }
            if progress.connections.load(Ordering::Relaxed) > before {
                backoff.reset();
            }
            tracing::warn!("no feed from the primary, connecting again: {e:#}");
            options.pause(&mut backoff, term).await;
        }
    };
    tokio::select! {
        e = replaying => {
            app.begin_close();
            Err(e)
        }
        never = calls => match never {},
        never = requests => match never {},
        never = with_files => match never {},
        r = starting => r,
        e = watch_settings(&app) => Err(e),
        _ = app.closed() => Ok(()),
    }
}

/// The primary's settings (sign-in methods, CORS, rate limits) apply here as they change there.
async fn watch_settings(app: &App) -> crate::Error {
    let log = app.db().write_log();
    let index = match app.db().catalog().table("_settings") {
        Ok(table) => table.by_id().id,
        Err(e) => return e,
    };
    let mut commits = log.subscribe();
    let mut seen = *commits.borrow_and_update();
    // (What was committed between opening the app, which loads them, and now.)
    let mut changed = true;
    loop {
        if changed && let Err(e) = app.auth().reload_settings(app).await {
            tracing::error!("applying the primary's settings: {e:#}");
        }
        if commits.changed().await.is_err() {
            return anyhow::anyhow!("the write log is gone");
        }
        let latest = *commits.borrow_and_update();
        let entries = log.entries_between(seen, latest);
        changed = entries.is_none_or(|e| e.iter().any(|e| e.writes.iter().any(|(id, _)| *id == index)));
        seen = latest;
    }
}

#[expect(clippy::too_many_arguments)]
async fn follow_once(
    app: &App,
    options: &FollowOptions,
    tls: &Tls,
    (address, term): (&str, u64),
    up_to_date: &UpToDate,
    there: &[Arc<tokio::sync::Notify>],
    progress: &Progress,
    replaying: &Arc<tokio::sync::Mutex<()>>,
    settled: &watch::Sender<u64>,
    files: &Option<Arc<files::Files>>,
) -> crate::Result<()> {
    // A batch of the previous connection may still be replayed, whatever happened to that one: what this follower has is
    // known once it is done.
    drop(replaying.lock().await);
    let snapshot = app.db().snapshot().await?;
    let hello = options.hello(Wants::Feed(snapshot.ts, snapshot.time), term);
    drop(snapshot);
    let stream = tls.connect(address, Protocol::Frames, options.timing).await?;
    session(stream, options.timing, async |mut read, tx| {
        greet(&mut read, &tx, &hello).await?;
        if let Some(Elections(cluster)) = &options.cluster {
            let terms: storage::Terms = read.next_json().await?;
            let still = cluster.applying(term).await.context("there is a later term")?;
            app.db().keep_books(|c| storage::write_terms(c, &terms)).await?;
            cluster.knows(&still, terms);
        }
        there.iter().for_each(|there| there.notify_one());
        progress.connections.fetch_add(1, Ordering::Relaxed);
        tracing::info!(primary = address, "following the primary");
        // Read ahead while a batch is replayed: the frames that arrive meanwhile make up the next one.
        // (Each frame may be megabytes.)
        let ahead = Semaphore::new(AHEAD_BYTES);
        let (batches, mut rx) = mpsc::channel::<Batch<'_>>(64);
        let floor = AtomicU64::new(0);
        let (answers, mut answered) = mpsc::channel::<u64>(1);
        let reader = async {
            let mut responses = Vec::new();
            loop {
                let frame = read.next().await?;
                match frame.split_first() {
                    Some((&ANSWERS, records)) => {
                        responses.extend(serde_json::from_slice::<Vec<dedup::Record>>(records)?);
                        continue;
                    }
                    Some((&SETTLED, at)) => {
                        let (all, kept) = at.split_first_chunk().context("a malformed mark")?;
                        let all = u64::from_be_bytes(*all);
                        app.db().gate().has(all);
                        settled.send_replace(all);
                        if let Some(Elections(cluster)) = &options.cluster {
                            cluster.settled(all)?;
                        }
                        floor.store(u64::from_be_bytes(kept.try_into()?), Ordering::Relaxed);
                        continue;
                    }
                    _ => {}
                }
                if let Some((&LATEST, ts)) = frame.split_first() {
                    // (One at a time is asked for.)
                    let _ = answers.try_send(u64::from_be_bytes(ts.try_into().context("a malformed answer")?));
                    continue;
                }
                let room = ahead.acquire_many(frame.len().min(AHEAD_BYTES) as u32).await?;
                if batches.send((decode(&frame)?, std::mem::take(&mut responses), room)).await.is_err() {
                    return Ok::<_, crate::Error>(());
                }
            }
        };
        let replayer = async {
            let mut next: Option<Batch<'_>> = None;
            loop {
                let Some((mut batch, mut responses, mut room)) = (match next.take() {
                    Some(b) => Some(b),
                    None => rx.recv().await,
                }) else {
                    return Ok(());
                };
                let mut bytes: usize = batch.iter().map(|e| e.changes.len()).sum();
                while let Ok((more, answers, its_room)) = rx.try_recv() {
                    let more_bytes: usize = more.iter().map(|e| e.changes.len()).sum();
                    if batch.len() + more.len() > BATCH || bytes + more_bytes > BATCH_BYTES {
                        next = Some((more, answers, its_room));
                        break;
                    }
                    bytes += more_bytes;
                    batch.extend(more);
                    responses.extend(answers);
                    room.merge(its_room);
                }
                let deleted = match files {
                    Some(files) => files.have(&batch).await?,
                    None => Vec::new(),
                };
                progress.commits.fetch_add(batch.len() as u64, Ordering::Relaxed);
                progress.batches.fetch_add(1, Ordering::Relaxed);
                let (app, runtime) = (app.clone(), tokio::runtime::Handle::current());
                let replaying = replaying.clone().lock_owned().await;
                // Replaying a batch doesn't yield: on a thread of its own.
                let last = batch.last().map_or(0, |e| e.ts);
                let ts = if options.discard {
                    last
                } else {
                    // Not once this server has voted for another primary: what it has must not grow then.
                    let still = match &options.cluster {
                        Some(Elections(cluster)) => {
                            Some((cluster.applying(term).await.context("there is a later term")?, cluster.clone()))
                        }
                        None => None,
                    };
                    // (To its end, whatever happens to the connection: the lock goes with it.)
                    tokio::task::spawn_blocking(move || {
                        let _replaying = replaying;
                        if still.is_some() {
                            // (No reason not to go on: only the dashboard shows it.)
                            if let Err(e) = runtime.block_on(crate::scheduler::history::keep(&app, &batch)) {
                                tracing::warn!("adding to the job history: {e:#}");
                            }
                        }
                        let ts = runtime.block_on(app.db().replay_batch_recording(&batch, responses))?;
                        if let Some((still, cluster)) = still {
                            // (Seldom, and it costs nothing to look when it was only a word in someone's text.)
                            let list = match batch
                                .iter()
                                .any(|e| e.changes.contains(<ServerList as crate::schema::Table>::NAME))
                            {
                                true => runtime.block_on(app.db().keep_books(read_list))?,
                                false => None,
                            };
                            cluster.applied(&still, ts, list)?;
                        }
                        Ok::<_, crate::Error>(ts)
                    })
                    .await?
                    .map_err(|e| match e.is::<crate::db::OtherTables>() {
                        true => NeedsCopy(format!("{e:#}")).into(),
                        false => e.context(ReplayFailed),
                    })?
                };
                if let Some(files) = files {
                    files.were_deleted(deleted);
                }
                let mut ack = Vec::new();
                link::frame(&mut ack, |out| {
                    out.extend(ts.to_be_bytes());
                    Ok(())
                })?;
                send_frames(&tx, ack).await?;
            }
        };
        let asking = async {
            let every = options.stale_after.map_or(ASK_EVERY, |after| (after / 4).min(ASK_EVERY));
            loop {
                let asked = Instant::now();
                let mut ask = Vec::new();
                link::frame(&mut ask, |out| {
                    out.extend(ASK);
                    Ok(())
                })?;
                send_frames(&tx, ask).await?;
                let latest = answered.recv().await.context("the connection ended")?;
                app.db().write_log().wait_for(latest).await;
                *lock(up_to_date) = Some(asked);
                tokio::time::sleep(every).await;
            }
            #[allow(unreachable_code)]
            Ok::<_, crate::Error>(())
        };
        // The journal here is for when this server is the primary: what all others have can go.
        let releasing = async {
            let mut released = 0;
            loop {
                tokio::time::sleep(RELEASE_EVERY).await;
                if let Some(files) = files {
                    files.delete(app.db().write_log().latest(), app).await;
                }
                let floor = floor.load(Ordering::Relaxed).min(app.db().write_log().latest());
                if floor > released + 1 {
                    let journal = app.db().journal();
                    let release =
                        |c: &rusqlite::Connection| journal::release(c, journal, Consumer::Followers, floor - 1);
                    app.db().keep_books(release).await?;
                    released = floor - 1;
                }
            }
            #[allow(unreachable_code)]
            Ok::<_, crate::Error>(())
        };
        tokio::select! {
            r = reader => r,
            r = replayer => r,
            r = asking => r,
            r = releasing => r,
        }
    })
    .await
}

/// Commits, and the recorded responses that go with them.
/// Commits, what was answered with them, and their part of [`AHEAD_BYTES`].
type Batch<'a> = (Vec<JournalEntry>, Vec<dedup::Record>, tokio::sync::SemaphorePermit<'a>);

pub(crate) fn decode(frame: &[u8]) -> crate::Result<Vec<JournalEntry>> {
    let text = std::str::from_utf8(frame)?;
    text.lines()
        .map(|line| {
            let mut parts = line.splitn(3, '\t');
            let mut next = || parts.next().context("a malformed journal frame");
            Ok(JournalEntry { ts: next()?.parse()?, time: next()?.parse()?, changes: next()?.to_string() })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Another version of the app is told so, whatever it wants, and gets nothing.
    #[tokio::test]
    async fn another_build_is_refused() {
        let t =
            crate::testing::TestApp::configured_with(crate::RxFerrix::new(), |o| o.role = Role::Primary).await.unwrap();
        let feed = Feed::start(t.app(), "127.0.0.1:0".parse().unwrap(), FeedOptions::default()).await.unwrap();
        let options = FollowOptions::new("f", feed.addr.to_string());
        let tls = Tls::new(&t.app().auth().keys.follow_keys()).unwrap();
        for wants in [Wants::Copy, Wants::Feed(1, 1.0), Wants::Calls] {
            let hello = Hello { build: "0.0.1-other".into(), ..options.hello(wants, 0) };
            let stream = tls.connect(&options.primary, Protocol::Frames, options.timing).await.unwrap();
            let e = session(stream, options.timing, async |mut read, tx| {
                let e = greet(&mut read, &tx, &hello).await.unwrap_err();
                assert!(read.next().await.is_err(), "nothing follows");
                Ok(e)
            });
            let e = e.await.unwrap();
            assert!(e.is::<Incompatible>(), "{e:#}");
        }
        assert_eq!(feed.followers(), []);
        assert!(build().starts_with(env!("CARGO_PKG_VERSION")));
    }
}
