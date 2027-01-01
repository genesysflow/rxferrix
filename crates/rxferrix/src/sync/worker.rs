//! The per-connection sync worker.
//!
//! One task per WebSocket. It owns the connection's protocol state: the versions it validates (`ModifyQuerySet`,
//! `Authenticate`), the StateVersion the client holds, the socket's identity and token expiry, mutations and actions,
//! and pings. Queries are not run here: the worker forwards query-set changes and identity changes to the app's
//! shared subscription manager ([`super::subscriptions`]), which runs each distinct query once for every socket that
//! watches it, and receives the results back through the connection's ordered mailbox. Each update from the mailbox
//! becomes one `Transition`, so all of its results are valid at its `endVersion.ts` (see the manager's docs for why).
//!
//! Read-your-writes: when a mutation commits at ts M and the client has not seen M yet, the worker asks the manager to
//! cover M; the manager then sends an update (possibly empty) at a ts >= M.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::SendError;
use tokio::time::{Instant, MissedTickBehavior};

use crate::auth::tokens::TokenError;
use crate::db::dedup::IdempotencyKey;
use crate::error::ClientError;
use crate::runtime::{ActionRun, App, Identity, MutationRun};
use crate::sync::protocol::{
    ClientMessage, QueryId, QuerySetModification, QueryValue, RequestId, ServerMessage, StateModification,
    StateVersion, WireHash,
};
use crate::sync::subscriptions::{Connection, Mailbox, Update};

/// How often the server pings the client.
pub const PING_INTERVAL: Duration = Duration::from_secs(15);
/// A connection the client has sent nothing on for this long (it answers every ping) is closed.
pub const SILENCE_LIMIT: Duration = Duration::from_secs(45);
/// The most query subscriptions one connection may have.
pub const MAX_QUERIES: usize = 1024;
/// The most bytes of arguments (as JSON) the live queries of one connection may hold in all, so that 1024 queries
/// with large arguments can't hold gigabytes of the server's memory.
pub const MAX_QUERY_ARGS_BYTES: usize = 8 * 1024 * 1024;
/// The longest `Connect.sessionId`. It is a UUID (36 bytes), and it goes into the idempotency key every mutation of
/// the socket records with its writes (`crate::db::dedup`), failed ones too: unbounded, a 2 MB one made each call
/// write and fsync 2 MB.
pub const MAX_SESSION_ID_BYTES: usize = 128;
/// The longest function path (`udfPath`) a query, mutation or action may name. Paths are `module/path:name`, far
/// shorter; a longer one names no function. Without a cap a query's path was counted against no budget (only its
/// arguments are, [`MAX_QUERY_ARGS_BYTES`]), and a shared query was made for it all the same, whose error repeated it.
pub const MAX_UDF_PATH_BYTES: usize = 256;
/// The largest WebSocket message a client may send, like the HTTP API's request bodies (axum's default).
pub const MAX_MESSAGE_BYTES: usize = 2 * 1024 * 1024;
/// The most mutations and actions one connection may have running. Past it, the worker holds the next ones (at most
/// [`MAX_HELD`], within the socket's [`INBOUND_BYTES`]), each to start when a slot frees up, in order, as the identity
/// and session it arrived under. Meanwhile it reads on: an `Authenticate` (a token refreshed before the old one
/// expires, protocol guarantee 9), a `Pong`, a `ModifyQuerySet` behind the held calls are handled at once. Past the
/// hold, it reads nothing more from the client until a slot frees up (its messages wait, in order, in the socket),
/// while it goes on sending query updates and pings and enforcing token expiry and revocation.
pub const MAX_IN_FLIGHT: usize = 64;
/// The most mutations and actions waiting for a slot ([`MAX_IN_FLIGHT`]) that the worker reads ahead.
pub const MAX_HELD: usize = 64;
/// The most bytes of messages a socket's reader may have read and the worker not yet used (queued for the worker, or
/// held calls), counted as their text before parsing (`crate::server`). Past it, the reader reads nothing more, so
/// the client's messages wait in the client and TCP. Parsed, a message may take some 16 times its text (`[0,0,...]`):
/// unbounded, the reader's queue of 64 messages of up to 2 MiB could hold 2 GiB per socket. Two messages of the
/// largest size, so one always fits beside one held.
pub const INBOUND_BYTES: usize = 2 * MAX_MESSAGE_BYTES;
/// Capacity of the queue from the socket's reader to the worker, in messages (it is bounded by [`INBOUND_BYTES`]
/// too).
const INBOUND_QUEUE: usize = 16;

/// How many messages may wait between the worker and the socket writer. A Transition is only made from the mailbox once
/// one of these slots is free, so while a client reads slower than its results change, its updates wait in the mailbox,
/// where those that change no version merge into one (`Mailbox::push`), instead of queueing as frames of stale
/// results, each holding its result and its diff base. Measured with `bench_ws_slow_reader` (2026-10-30), a socket
/// that stopped reading for 3 s while a 2000-string result changed 150 times: with 256 slots here the server's memory
/// grew 17.5 MiB and the socket then read 150 frames (5.8 MiB); with 2, 0.1 MiB and 71 frames (2.7 MiB: what the
/// kernel's socket buffers held).
pub const OUT_QUEUE: usize = 2;

/// Input to the worker from the socket reader.
#[derive(Debug)]
pub enum Inbound {
    Message(ClientMessage),
    /// A message with its frame's share of the socket's [`INBOUND_BYTES`], given back once the worker is done with it
    /// (`crate::server`).
    Counted(ClientMessage, InboundBytes),
    /// A frame that could not be parsed; the worker answers with `FatalError` and stops.
    Malformed(String),
}

/// A share of a socket's [`INBOUND_BYTES`], given back when dropped.
#[derive(Debug)]
pub struct InboundBytes {
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl InboundBytes {
    pub(crate) fn new(permit: tokio::sync::OwnedSemaphorePermit) -> InboundBytes {
        InboundBytes { _permit: permit }
    }
}

/// A mutation or action that arrived while every slot was taken ([`MAX_IN_FLIGHT`]), waiting for one.
struct Held {
    msg: ClientMessage,
    /// The socket's identity and session id when it arrived: it runs as the client sent it, whatever the client
    /// sent after it (an `Authenticate` read while it waits).
    identity: Identity,
    session_id: Option<String>,
    /// Its share of the read budget, kept until it starts.
    _bytes: Option<InboundBytes>,
}

/// A finished mutation or action. `log_lines` are already empty outside `--dev`.
enum Completion {
    Mutation { request_id: RequestId, result: Result<(Value, u64), ClientError>, log_lines: Vec<String> },
    Action { request_id: RequestId, result: Result<Value, ClientError>, log_lines: Vec<String> },
}

fn client_log_lines(app: &App, lines: Vec<String>) -> Vec<String> {
    crate::log::for_client(app.options().dev, lines)
}

/// A protocol violation that ends the connection with `FatalError`.
struct Fatal(String);

impl<E: std::fmt::Display> From<E> for Fatal {
    fn from(e: E) -> Self {
        Fatal(e.to_string())
    }
}

pub struct SyncWorker {
    app: App,
    out: mpsc::Sender<ServerMessage>,
    /// The version the client has (the end version of the last Transition sent).
    sent: StateVersion,
    /// The latest query set version the client asked for (may be ahead of `sent` while the manager answers).
    query_set: u64,
    /// The latest identity version the client asked for.
    identity_version: u64,
    /// The client's live query ids (to reject duplicates and ignore removals of unknown ids), with the size of their
    /// arguments as JSON.
    live: BTreeMap<QueryId, usize>,
    /// The sum of `live`'s argument sizes ([`MAX_QUERY_ARGS_BYTES`]).
    live_args_bytes: usize,
    identity: Identity,
    /// From `Connect`; with each mutation's requestId it makes the idempotency key.
    session_id: Option<String>,
    /// The client accepts result diffs (`Connect` with `features: ["diffs"]`).
    diffs: bool,
    /// With `diffs`: the result each live query last got on this connection, i.e. what the client has. Updates are
    /// diffed against it ([`StateModification::QueryUpdated`]'s `base`).
    bases: std::collections::HashMap<QueryId, QueryValue>,
    /// The client takes results' hashes (`Connect` with `features: ["hashes"]`).
    hashes: bool,
    /// With `hashes`: the hash of a result that the client has already ([`QuerySetModification::Add`]), for the queries
    /// it hasn't been sent anything for on this socket.
    have: std::collections::HashMap<QueryId, String>,
    conn: Connection,
    mailbox: Arc<Mailbox>,
    /// The mailbox has updates the worker hasn't taken (its doorbell rang since it was last emptied).
    undelivered: bool,
    completions_tx: mpsc::UnboundedSender<Completion>,
    completions_rx: mpsc::UnboundedReceiver<Completion>,
    /// When the current access token expires; the socket then ends with `AuthError` unless the client has sent a
    /// fresh token by then.
    auth_expires_at: Option<Instant>,
    /// Set when the connection ends because of an auth failure: sent as `AuthError` instead of `FatalError`.
    auth_error: Option<String>,
    /// Fires when the authenticated session ends (sign-out, revocation, ...): the socket then ends with `AuthError`
    /// right away instead of at token expiry (`crate::auth::revocation`).
    session_watch: Option<crate::auth::SessionWatch>,
    /// An org's socket: whether its identity may use the org ([`crate::orgs`]). Refused, `app` is the main app, and
    /// nothing reaches it: no query is subscribed to and no call runs.
    org: Option<crate::orgs::OrgSocket>,
    /// Without access: the answers to query set changes, by the version they belong to (the manager gets none of the
    /// queries).
    refused: Vec<(u64, StateModification)>,
    /// When the client last sent anything ([`SILENCE_LIMIT`]).
    last_heard: Instant,
    /// One permit per running mutation or action ([`MAX_IN_FLIGHT`]).
    in_flight: Arc<tokio::sync::Semaphore>,
    /// Mutations and actions that arrived while every slot was taken, in order: each starts when one frees up. At
    /// most [`MAX_HELD`]; nothing more is read from the client while it is full.
    held: VecDeque<Held>,
    /// The client's IP, which its mutations and actions are rate limited by (`crate::settings::rate_limits`).
    client_ip: Option<std::net::IpAddr>,
}

/// Spawn a worker and return its input and output channels (used by tests).
pub fn spawn(app: App) -> (mpsc::Sender<Inbound>, mpsc::Receiver<ServerMessage>) {
    spawn_from(app, None)
}

/// [`spawn`] for a client at `ip` (the WebSocket handler).
pub fn spawn_from(app: App, ip: Option<std::net::IpAddr>) -> (mpsc::Sender<Inbound>, mpsc::Receiver<ServerMessage>) {
    let (in_tx, in_rx) = mpsc::channel(INBOUND_QUEUE);
    let (out_tx, out_rx) = mpsc::channel(OUT_QUEUE);
    tokio::spawn(run_from(app, ip, in_rx, out_tx, Default::default(), None));
    (in_tx, out_rx)
}

/// [`spawn_from`] for a socket on the org `name` of the main app `main`.
pub(crate) fn spawn_in_org(
    main: App,
    name: String,
    ip: Option<std::net::IpAddr>,
) -> (mpsc::Sender<Inbound>, mpsc::Receiver<ServerMessage>) {
    let (in_tx, mut in_rx) = mpsc::channel(INBOUND_QUEUE);
    let (out_tx, out_rx) = mpsc::channel(OUT_QUEUE);
    tokio::spawn(async move {
        let (first, identity) = first_messages(&main, &mut in_rx).await;
        match crate::orgs::OrgSocket::enter(&main, name, identity).await {
            Ok(org) => run_from(org.app().unwrap_or(main), ip, in_rx, out_tx, first, Some(org)).await,
            // The socket just ends, and the client connects again (`crate::server::handle_socket`).
            Err(e) if e.code == crate::orgs::MOVED => {}
            // The same, but not at once: it would come back here until this server is gone.
            Err(e) if e.code == crate::orgs::STOPPING => {
                drop(main);
                let _ = tokio::time::timeout(Duration::from_secs(1), out_tx.closed()).await;
            }
            Err(e) => {
                let _ = out_tx.send(ServerMessage::FatalError { error: e.to_string() }).await;
            }
        }
    });
    (in_tx, out_rx)
}

/// An error for someone whom the app's access query doesn't let into the org, or if that can't be told here.
async fn admits(app: &App, allowed: bool, identity: &Identity) -> crate::Result<()> {
    if allowed && app.admits(identity).await? { Ok(()) } else { Err(crate::orgs::denied()) }
}

/// Resolves once an update can be queued for the socket.
async fn room(app: App, out: mpsc::Sender<ServerMessage>) -> Result<mpsc::OwnedPermit<ServerMessage>, SendError<()>> {
    let permit = out.reserve_owned().await;
    // (What it says is current. If this server has lost the database, the socket is about to end.)
    if app.db().gate().current().await.is_err() {
        std::future::pending::<()>().await;
    }
    permit
}

/// The messages up to the one that tells who a new socket is: an `Authenticate`, or whatever it asks for without one
/// (a guest). An org is only opened for those its app lets in, so this comes before.
async fn first_messages(main: &App, inbound: &mut mpsc::Receiver<Inbound>) -> (VecDeque<Inbound>, Identity) {
    let mut first = VecDeque::new();
    let read = async {
        while let Some(message) = inbound.recv().await {
            first.push_back(message);
            match first.back() {
                Some(Inbound::Message(m) | Inbound::Counted(m, _)) => match m {
                    ClientMessage::Connect { .. } | ClientMessage::Pong => {}
                    ClientMessage::Authenticate { token: Some(token), .. } => {
                        // One that isn't valid: the worker says so when it gets to the message.
                        let known = main.auth().authenticate_watched(main, token).await;
                        return known.map(|(a, _)| a.identity).unwrap_or_default();
                    }
                    _ => return Identity::default(),
                },
                _ => return Identity::default(),
            }
            if first.len() >= INBOUND_QUEUE {
                break;
            }
        }
        Identity::default()
    };
    // A client that only connects is a guest, and gets its pings.
    let identity = tokio::time::timeout(PING_INTERVAL, read).await.unwrap_or_default();
    (first, identity)
}

/// Run a worker until the input closes, the output is dropped, or a fatal error occurs.
pub async fn run(app: App, inbound: mpsc::Receiver<Inbound>, out: mpsc::Sender<ServerMessage>) {
    run_from(app, None, inbound, out, Default::default(), None).await
}

async fn run_from(
    app: App,
    client_ip: Option<std::net::IpAddr>,
    inbound: mpsc::Receiver<Inbound>,
    out: mpsc::Sender<ServerMessage>,
    first: VecDeque<Inbound>,
    org: Option<crate::orgs::OrgSocket>,
) {
    let (conn, mailbox, doorbell) = match app.subscriptions().connect().await {
        Ok(c) => c,
        Err(e) => {
            let _ = out.send(ServerMessage::FatalError { error: e.to_string() }).await;
            return;
        }
    };
    let (completions_tx, completions_rx) = mpsc::unbounded_channel();
    let worker = SyncWorker {
        app,
        out,
        sent: StateVersion::default(),
        query_set: 0,
        identity_version: 0,
        live: BTreeMap::new(),
        live_args_bytes: 0,
        identity: Identity::default(),
        session_id: None,
        diffs: false,
        bases: std::collections::HashMap::new(),
        hashes: false,
        have: std::collections::HashMap::new(),
        conn,
        mailbox,
        undelivered: false,
        completions_tx,
        completions_rx,
        auth_expires_at: None,
        auth_error: None,
        session_watch: None,
        org,
        refused: Vec::new(),
        last_heard: Instant::now(),
        in_flight: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT)),
        held: Default::default(),
        client_ip,
    };
    worker.run(first, inbound, doorbell).await
}

impl SyncWorker {
    async fn run(
        mut self,
        mut first: VecDeque<Inbound>,
        mut inbound: mpsc::Receiver<Inbound>,
        mut doorbell: mpsc::Receiver<()>,
    ) {
        let mut ping = tokio::time::interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);

        let result: Result<(), Fatal> = async {
            loop {
                let auth_expiry = self.auth_expires_at;
                let session_ended = self.session_watch.as_ref().map(|w| w.ended());
                let next = async {
                    match first.pop_front() {
                        Some(message) => Some(message),
                        None => inbound.recv().await,
                    }
                };
                tokio::select! {
                    msg = next, if self.held.len() < MAX_HELD => match msg {
                        None => return Ok(()),
                        Some(Inbound::Malformed(e)) => return Err(Fatal(format!("malformed message: {e}"))),
                        Some(Inbound::Message(m)) => {
                            self.last_heard = Instant::now();
                            self.handle_message(m, None).await?
                        }
                        Some(Inbound::Counted(m, bytes)) => {
                            self.last_heard = Instant::now();
                            self.handle_message(m, Some(bytes)).await?
                        }
                    },
                    Some(done) = self.completions_rx.recv() => self.handle_completion(done).await?,
                    permit = self.in_flight.clone().acquire_owned(), if !self.held.is_empty() => {
                        let permit = permit.map_err(|_| Fatal("connection closing".into()))?;
                        if let Some(Held { msg, identity, session_id, .. }) = self.held.pop_front() {
                            self.start(msg, permit, identity, session_id);
                        }
                        if self.held.is_empty() {
                            // While calls were held, the client's answers may have waited unread (`INBOUND_BYTES`):
                            // its silence counts from now, not from what was read before.
                            self.last_heard = Instant::now();
                        }
                    }
                    Some(()) = doorbell.recv() => self.undelivered = true,
                    // An update is only taken from the mailbox once it can be queued for the socket (see `OUT_QUEUE`).
                    permit = room(self.app.clone(), self.out.clone()), if self.undelivered => {
                        let permit = permit.map_err(|_| Fatal("connection closed".into()))?;
                        self.deliver(permit)?
                    }
                    _ = ping.tick() => {
                        // While calls are held the client's answers may wait unread behind them: not silence.
                        if self.held.is_empty() && self.last_heard.elapsed() >= SILENCE_LIMIT {
                            return Err(Fatal("connection closed: the client has been silent too long".into()));
                        }
                        self.send(ServerMessage::Ping).await?
                    }
                    // The client connects again, and gets what it may see then.
                    changed = crate::orgs::OrgSocket::changed(&mut self.org) => {
                        // Closed under it (deleted, or the server stops): the socket just ends.
                        if !changed {
                            return Ok(());
                        }
                        return Err(Fatal("access to the organization has changed".into()));
                    }
                    _ = sleep_until_opt(auth_expiry) => {
                        self.auth_error = Some("access token expired".into());
                        return Err(Fatal("access token expired".into()));
                    }
                    _ = wait_opt(session_ended) => {
                        self.auth_error = Some(crate::auth::revocation::SESSION_ENDED.into());
                        return Err(Fatal(crate::auth::revocation::SESSION_ENDED.into()));
                    }
                }
            }
        }
        .await;

        if let Err(Fatal(error)) = result {
            tracing::debug!("closing sync connection: {error}");
            let msg = match self.auth_error.take() {
                Some(error) => ServerMessage::AuthError { error },
                None => ServerMessage::FatalError { error },
            };
            let _ = self.out.send(msg).await;
        }
        // Dropping `self.conn` unsubscribes everything.
    }

    async fn send(&self, msg: ServerMessage) -> Result<(), Fatal> {
        self.out.send(msg).await.map_err(|_| Fatal("connection closed".into()))
    }

    /// Send the oldest update the manager queued, as a Transition.
    fn deliver(&mut self, permit: mpsc::OwnedPermit<ServerMessage>) -> Result<(), Fatal> {
        let (update, more, overflowed) = self.mailbox.take_one();
        if overflowed {
            let why = self.mailbox.dropped_because();
            return Err(Fatal(why.unwrap_or("connection dropped: the client is not keeping up with updates").into()));
        }
        self.undelivered = more;
        if let Some(update) = update {
            permit.send(self.transition(update));
        }
        Ok(())
    }

    fn transition(&mut self, update: Update) -> ServerMessage {
        let end = StateVersion { query_set: update.query_set, identity: update.identity, ts: update.ts };
        debug_assert!(end.ts >= self.sent.ts, "transitions must not go back in time");
        let start = std::mem::replace(&mut self.sent, end);
        let mut modifications = update.into_modifications();
        if !self.refused.is_empty() {
            let answered = self.refused.iter().take_while(|(version, _)| *version <= end.query_set).count();
            modifications.extend(self.refused.drain(..answered).map(|(_, m)| m));
        }
        for m in &mut modifications {
            let have = self.have.remove(&m.query_id());
            match m {
                StateModification::QueryUpdated { query_id, value, base, hash, .. } => {
                    if self.hashes {
                        let same = have.is_some() && have == value.wire_hash();
                        *hash = if same { WireHash::Unchanged } else { WireHash::Yes };
                    }
                    // Every modification reaches the client in order on this connection, so after this Transition the
                    // client has exactly the values recorded here.
                    if self.diffs {
                        *base = self.bases.insert(*query_id, value.clone());
                    }
                }
                StateModification::QueryFailed { query_id, .. } | StateModification::QueryRemoved { query_id } => {
                    self.bases.remove(query_id);
                }
            }
        }
        ServerMessage::Transition { start_version: start, end_version: end, modifications }
    }

    /// Handle a message from the client. `bytes`, its share of the read budget, is given back when this returns,
    /// unless the message is a call held for a slot.
    async fn handle_message(&mut self, msg: ClientMessage, bytes: Option<InboundBytes>) -> Result<(), Fatal> {
        match msg {
            ClientMessage::Connect { session_id, connection_count, features, .. } => {
                if session_id.len() > MAX_SESSION_ID_BYTES {
                    return Err(Fatal(format!("sessionId may be at most {MAX_SESSION_ID_BYTES} bytes")));
                }
                tracing::debug!(%session_id, connection_count, ?features, "sync client connected");
                self.session_id = Some(session_id);
                self.diffs = features.iter().any(|f| f == "diffs");
                self.hashes = features.iter().any(|f| f == "hashes");
                self.mailbox.set_accepts_diffs(self.diffs);
            }
            ClientMessage::ModifyQuerySet { base_version, new_version, modifications } => {
                if base_version != self.query_set || new_version != base_version + 1 {
                    return Err(Fatal(format!(
                        "invalid ModifyQuerySet: server query set version is {}, got baseVersion {base_version} and \
                         newVersion {new_version}",
                        self.query_set
                    )));
                }
                let allowed = self.allowed();
                let mut forwarded = Vec::with_capacity(modifications.len());
                // About what the forwarded modifications hold, for the manager's queue (`MAX_QUEUED_MODIFY_BYTES`).
                const ENTRY_BYTES: usize = 32;
                let mut bytes = 0;
                for mut m in modifications {
                    match &mut m {
                        QuerySetModification::Add { query_id, args, udf_path, have } => {
                            check_path(udf_path)?;
                            if self.live.contains_key(query_id) {
                                return Err(Fatal(format!("duplicate queryId {query_id}")));
                            }
                            if self.live.len() >= MAX_QUERIES {
                                let error = format!("too many queries on one connection (at most {MAX_QUERIES})");
                                return Err(Fatal(error));
                            }
                            let size = serde_json::to_vec(args).map_or(0, |a| a.len());
                            if self.live_args_bytes + size > MAX_QUERY_ARGS_BYTES {
                                let error = format!(
                                    "the live queries of one connection may hold at most {} MiB of arguments",
                                    MAX_QUERY_ARGS_BYTES >> 20
                                );
                                return Err(Fatal(error));
                            }
                            self.live.insert(*query_id, size);
                            self.live_args_bytes += size;
                            // (A longer one is none of the server's.)
                            if let Some(have) = have.take().filter(|h| self.hashes && h.len() <= 16) {
                                self.have.insert(*query_id, have);
                            }
                            if !allowed {
                                let error = ClientError::from_anyhow(&crate::orgs::denied(), self.app.options().dev);
                                let failed = StateModification::QueryFailed {
                                    query_id: *query_id,
                                    error,
                                    log_lines: Vec::new(),
                                };
                                self.refused.push((new_version, failed));
                                continue;
                            }
                            bytes += ENTRY_BYTES + size + udf_path.len();
                            forwarded.push(m);
                        }
                        QuerySetModification::Remove { query_id } => {
                            // Removing an id that isn't live is harmless (e.g. a client racing a reconnect); ignore it.
                            if let Some(size) = self.live.remove(query_id) {
                                self.have.remove(query_id);
                                self.live_args_bytes -= size;
                                if !allowed {
                                    let removed = StateModification::QueryRemoved { query_id: *query_id };
                                    self.refused.push((new_version, removed));
                                    continue;
                                }
                                bytes += ENTRY_BYTES;
                                forwarded.push(m);
                            }
                        }
                    }
                }
                self.query_set = new_version;
                // The manager answers with an update at querySet = new_version carrying the first results.
                self.conn.modify(new_version, forwarded, bytes).await?;
            }
            ClientMessage::Authenticate { base_version, token } => {
                if base_version != self.identity_version {
                    return Err(Fatal(format!(
                        "invalid Authenticate: server identity version is {}, got baseVersion {base_version}",
                        self.identity_version
                    )));
                }
                // An invalid, expired or revoked token ends the socket with AuthError (the client refreshes and
                // reconnects); a valid one becomes this socket's identity until it expires. Query results may depend
                // on who is asking: the manager moves every subscription to the shared query for the new identity.
                let accounts = self.app.main_app();
                let (identity, expires_at, watch) = match token {
                    None => (Identity::default(), None, None),
                    Some(token) => match accounts.auth().authenticate_watched(&accounts, &token).await {
                        Ok((a, watch)) => (a.identity, Some(deadline(a.expires_at)), watch),
                        // (It connects again with the same token.)
                        Err(e @ TokenError::Unavailable) => return Err(Fatal(e.to_string())),
                        Err(e) => {
                            self.auth_error = Some(e.to_string());
                            return Err(Fatal(e.to_string()));
                        }
                    },
                };
                self.identity = identity.clone();
                self.auth_expires_at = expires_at;
                self.session_watch = watch;
                self.identity_version = base_version + 1;
                // What it asked for until now was answered for the other access, maybe by another database: it connects
                // again and asks anew.
                if let Some(org) = &mut self.org
                    && !org.identify(&self.identity).await
                {
                    return Err(Fatal("access to the organization has changed".into()));
                }
                self.conn.authenticate(self.identity_version, identity).await?;
            }
            msg @ (ClientMessage::Mutation { .. } | ClientMessage::Action { .. }) => {
                if let ClientMessage::Mutation { udf_path, .. } | ClientMessage::Action { udf_path, .. } = &msg {
                    check_path(udf_path)?;
                }
                if self.rate_limited(&msg) {
                    return Ok(());
                }
                // Behind calls already held, it waits its turn even if a slot is free (they start in order).
                let permit = if self.held.is_empty() { self.in_flight.clone().try_acquire_owned().ok() } else { None };
                let (identity, session_id) = (self.identity.clone(), self.session_id.clone());
                match permit {
                    Some(permit) => self.start(msg, permit, identity, session_id),
                    None => self.held.push_back(Held { msg, identity, session_id, _bytes: bytes }),
                }
            }
            ClientMessage::Pong => {}
        }
        Ok(())
    }

    /// Whether the socket's identity may use the app: an org's asks the app's access query (once per identity).
    fn allowed(&self) -> bool {
        self.org.as_ref().is_none_or(|org| org.allowed())
    }

    /// Count a mutation or action against the function rate limits; over the limit, answer it with `rate_limited`
    /// (through the completions, so responses keep their usual path) and return true.
    fn rate_limited(&self, msg: &ClientMessage) -> bool {
        let (ClientMessage::Mutation { request_id, udf_path, .. } | ClientMessage::Action { request_id, udf_path, .. }) =
            msg
        else {
            return false;
        };
        let Err(limited) =
            crate::settings::rate_limits::check_function(&self.app, udf_path, &self.identity, || self.client_ip)
        else {
            return false;
        };
        let (request_id, error, log_lines) = (*request_id, limited.client_error(), Vec::new());
        let _ = self.completions_tx.send(match msg {
            ClientMessage::Mutation { .. } => Completion::Mutation { request_id, result: Err(error), log_lines },
            _ => Completion::Action { request_id, result: Err(error), log_lines },
        });
        true
    }

    /// Run a mutation or action off the worker task (so a slow one doesn't hold up query updates for this socket), as
    /// `identity` with the socket's `session_id` when it arrived, holding `permit` (one of [`MAX_IN_FLIGHT`]) until it
    /// ends.
    fn start(
        &self,
        msg: ClientMessage,
        permit: tokio::sync::OwnedSemaphorePermit,
        identity: Identity,
        session_id: Option<String>,
    ) {
        let (app, tx, allowed) = (self.app.clone(), self.completions_tx.clone(), self.allowed());
        match msg {
            ClientMessage::Mutation { request_id, udf_path, args } => {
                // A client resending after a reconnect reuses (sessionId, requestId): the runtime then replays the
                // recorded response instead of running the mutation twice.
                let key = session_id.map(|session_id| IdempotencyKey { session_id, request_id });
                tokio::spawn(async move {
                    let _permit = permit;
                    let run = match admits(&app, allowed, &identity).await {
                        Ok(()) => app.execute_mutation(&udf_path, args, &identity, key.as_ref()).await,
                        Err(e) => MutationRun { result: Err(e), log_lines: Vec::new() },
                    };
                    let unknown = |e: &crate::Error| e.is::<crate::error::Unconfirmed>() || app.db().is_sealed();
                    if run.result.as_ref().is_err_and(unknown) {
                        // Not known here, or it came too late: this server has closed the database. This socket is
                        // about to end (`App::begin_close` comes before a seal), and the client sends it again then.
                        return;
                    }
                    let result = run.result.map_err(|e| ClientError::from_anyhow(&e, app.options().dev));
                    let log_lines = client_log_lines(&app, run.log_lines);
                    let _ = tx.send(Completion::Mutation { request_id, result, log_lines });
                });
            }
            ClientMessage::Action { request_id, udf_path, args } => {
                tokio::spawn(async move {
                    let _permit = permit;
                    let run = match admits(&app, allowed, &identity).await {
                        Ok(()) => app.execute_action(&udf_path, args, &identity).await,
                        Err(e) if e.is::<crate::error::Unconfirmed>() => return,
                        Err(e) => ActionRun { result: Err(e), log_lines: Vec::new() },
                    };
                    let result = run.result.map_err(|e| ClientError::from_anyhow(&e, app.options().dev));
                    let log_lines = client_log_lines(&app, run.log_lines);
                    let _ = tx.send(Completion::Action { request_id, result, log_lines });
                });
            }
            _ => unreachable!("only mutations and actions are started"),
        }
    }

    async fn handle_completion(&mut self, done: Completion) -> Result<(), Fatal> {
        match done {
            Completion::Mutation { request_id, result, log_lines } => {
                let committed_ts = result.as_ref().ok().map(|(_, ts)| *ts);
                self.send(ServerMessage::MutationResponse { request_id, result, log_lines }).await?;
                // Read-your-writes: the client resolves the mutation only once it has a Transition at ts >= the
                // commit ts, so make sure one follows promptly (even an empty one).
                if let Some(ts) = committed_ts
                    && ts > self.sent.ts
                {
                    self.conn.cover(ts).await?;
                }
            }
            Completion::Action { request_id, result, log_lines } => {
                self.send(ServerMessage::ActionResponse { request_id, result, log_lines }).await?;
            }
        }
        Ok(())
    }
}

/// [`MAX_UDF_PATH_BYTES`].
fn check_path(path: &str) -> Result<(), Fatal> {
    if path.len() > MAX_UDF_PATH_BYTES {
        return Err(Fatal(format!("a function path may be at most {MAX_UDF_PATH_BYTES} bytes")));
    }
    Ok(())
}

/// The tokio instant at which `at` (wall clock) is reached.
fn deadline(at: std::time::SystemTime) -> Instant {
    let left = at.duration_since(std::time::SystemTime::now()).unwrap_or_default();
    Instant::now() + left
}

async fn wait_opt(f: Option<impl std::future::Future<Output = ()>>) {
    match f {
        Some(f) => f.await,
        None => std::future::pending().await,
    }
}

async fn sleep_until_opt(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}
