//! Servers that elect their primary (`serve --servers`): when it is gone, another one takes its place, with every write
//! that was answered.
//!
//! **What it adds to followers** ([`super::follow`]). Three or more servers have the same list of each other. One of them
//! is the primary, the others follow it, and which is which is voted on ([`votes`], where the rules are). The primary
//! answers a write, and shows it, once a majority of the servers has it on disk: its commits are held back
//! (`crate::db::gate`) until the followers' acknowledgements say so ([`Cluster::acked`]). A follower shows a commit once
//! the primary says that it is settled.
//!
//! **Which servers** there are is in the database ([`list`]), and changes while they run ([`members`]): `--servers` is only
//! where they begin, and `--join` where a new one asks to be one of them. A server that hears from one that isn't in
//! its list yet talks with it all the same, over that one's connection.
//!
//! **What is where.** The votes are in [`FILE`], written and synced before anything that follows from them is said. The
//! terms are in the database (`_terms`), so that they are copied and kept with the commits they are of. What a server
//! has (its last commit) changes only under [`Cluster::applying`], which voting takes too.
//!
//! **One address per server**, on which the others reach it whatever it is at the moment. The cluster outlives the app,
//! which is opened anew when a server becomes the primary, or was it: it takes the connections, answers those about
//! votes itself, and hands the others to the app there is ([`Cluster::serve`]).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::sync::{OwnedMutexGuard, mpsc, watch};
use tokio::task::JoinSet;
use tokio_rustls::TlsStream;

use super::follow::link::{self, Frames, Protocol, Timing, Tls};
use super::follow::{self, Incoming};
use crate::auth::keyfile::KeyIds;
use crate::db::gate::Gate;
use crate::db::storage::{self, Terms};
use crate::runtime::App;

pub(crate) mod list;
pub(crate) mod members;
pub(crate) mod serve;
pub(crate) mod votes;

use list::{Part, ServerList};
use votes::{Ballot, Last, Message, Node, Out, Role, Standing};

/// In the data directory: what this server must not forget.
pub(crate) const FILE: &str = "servers.json";

/// `serve --servers`, or `--join`.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// Which of the servers this one is.
    pub name: String,
    /// Where the others reach it.
    pub address: String,
    /// Every server's name, the same list everywhere, and its address, to begin with ([`list`]). The first one's database
    /// is the one they start with.
    pub servers: Vec<(String, String)>,
    /// Instead: servers of which one is there to ask.
    pub join: Vec<String>,
    /// Without a word from the primary for this long, the others elect another.
    pub after: Duration,
}

impl Options {
    pub fn check(&self) -> crate::Result<()> {
        for name in self.servers.iter().map(|(name, _)| name).chain([&self.name]) {
            anyhow::ensure!(
                crate::orgs::valid_name(name) && name != crate::orgs::servers::PRIMARY,
                "`{name}` can't be the name of a server: 1 to 63 lowercase letters, digits and dashes, and not `{}`",
                crate::orgs::servers::PRIMARY
            );
        }
        if self.join.is_empty() {
            let names: std::collections::BTreeSet<&str> = self.servers.iter().map(|(name, _)| name.as_str()).collect();
            anyhow::ensure!(names.len() == self.servers.len(), "--servers names a server twice");
            anyhow::ensure!(
                names.contains(self.name.as_str()),
                "--servers doesn't have this server, `{}` (--server-name): to have it join them, say where it is with \
                 --server-address",
                self.name
            );
            anyhow::ensure!(
                self.servers.len() >= 3,
                "--servers needs three or more: with two, neither could tell whether the other is gone or just can't \
                 be reached (--followers and --follow are for two)"
            );
        }
        anyhow::ensure!(self.after >= Duration::from_millis(100), "--primary-after: at least 100ms");
        Ok(())
    }

    /// What the servers begin with.
    fn list(&self) -> Option<ServerList> {
        let servers = self.servers.iter().map(|(name, address)| (name.as_str(), address.as_str()));
        (!self.servers.is_empty()).then(|| ServerList::begin(servers))
    }
}

/// What [`FILE`] holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Kept {
    /// Tells this data directory from another one of a server with the same name.
    id: String,
    ballot: Option<Ballot>,
    /// The [`follow::build`] that last opened the database: another one follows only from a new copy.
    build: String,
    /// The database is one that this server had before it was one of several, and no other has it: not to be replaced.
    #[serde(default)]
    own: bool,
    /// The staged restore (`super::restore`) is to take the place of the database, with which all go on: it may be half
    /// there.
    #[serde(default)]
    restoring: bool,
    /// The one it goes by: without a database there is no other.
    #[serde(default)]
    list: Option<ServerList>,
    /// It isn't one of the servers any more.
    #[serde(default)]
    removed: bool,
    /// What `--servers` said when it was last started ([`Options::servers`]).
    #[serde(default)]
    flag: Vec<(String, String)>,
}

impl Kept {
    fn new(own: bool) -> Kept {
        Kept {
            id: crate::auth::tokens::random_token(),
            ballot: None,
            build: String::new(),
            own,
            restoring: false,
            list: None,
            removed: false,
            flag: Vec::new(),
        }
    }
}

fn whole(b: &Ballot) -> bool {
    !matches!(b.standing, Standing::New | Standing::Lost)
}

fn read(dir: &Path) -> crate::Result<Option<Kept>> {
    let path = dir.join(FILE);
    match std::fs::read(&path) {
        Ok(stored) => Ok(Some(serde_json::from_slice(&stored).with_context(|| format!("in {}", path.display()))?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn write(dir: &Path, kept: &Kept) -> crate::Result<()> {
    let partial = dir.join(format!("{FILE}.partial"));
    std::fs::write(&partial, serde_json::to_vec(kept)?)?;
    std::fs::File::open(&partial)?.sync_all()?;
    std::fs::rename(&partial, dir.join(FILE))?;
    super::backup::sync_dir(dir)
}

/// What a server that is stopped has, to compare it with the others: the last commit, its time (ms since the epoch) and
/// the term it was made in.
pub(crate) fn what_it_has(dir: &Path) -> crate::Result<(u64, f64, u64)> {
    let (ts, terms, _) = read_log(dir)?.with_context(|| format!("there is no database in {}", dir.display()))?;
    let conn = storage::open_writer(&dir.join("data.db"))?;
    Ok((ts, storage::read_meta_f64(&conn, storage::META_TIME)?, term_at(&terms, ts)))
}

/// The servers go on with the database in `dir`, whatever the others have or had. While nothing runs there. Returns which
/// servers those are, if it knows.
pub(crate) fn begin_with(dir: &Path) -> crate::Result<Option<ServerList>> {
    let (_, terms, list) = read_log(dir)?.with_context(|| format!("there is no database in {}", dir.display()))?;
    let known = read(dir)?.unwrap_or_else(|| Kept::new(false));
    let ballot = known.ballot.as_ref().map_or(0, |ballot| ballot.term);
    let after = terms.iter().map(|(term, _)| *term).max().unwrap_or(0).max(ballot);
    let list = list.or(known.list);
    let ballot = Some(chosen(after, false));
    write(dir, &Kept { ballot, list: list.clone(), own: false, restoring: false, removed: false, ..known })?;
    Ok(list)
}

/// A ballot of a later term than any that the others may have come to in the meantime, or another person's choice.
fn chosen(after: u64, restored: bool) -> Ballot {
    let term = ((crate::db::wall_clock_ms() / 1000.0) as u64).max(after + 1);
    Ballot { term, vote: None, standing: Standing::Chosen { after, restored } }
}

/// The database in `dir` was restored from a backup: no other server has any commit of it, whatever their number, and
/// all of `term` or before make way for it. The servers are the same as before.
fn renew(dir: &Path, term: u64, list: Option<&ServerList>) -> crate::Result<()> {
    let conn = storage::open_writer(&dir.join("data.db"))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    crate::db::journal::scrub(&conn)?;
    storage::write_terms(&conn, &vec![(term, 0)])?;
    if let Some(list) = list {
        write_list(&conn, list)?;
    }
    conn.close().map_err(|(_, e)| e)?;
    Ok(())
}

/// Have the staged restore take the place of the database in `dir`, which nothing has open. Goes on where it was
/// interrupted. The ballot with which all make way for it; `None`: it can't be used (its marker says why), and the
/// database is the one there was.
fn put_restored(
    dir: &Path,
    storage_dir: Option<PathBuf>,
    after: u64,
    list: Option<&ServerList>,
) -> crate::Result<Option<Ballot>> {
    super::restore::apply_pending(dir, storage_dir)?;
    if super::restore::pending(dir)?.is_some() {
        return Ok(None);
    }
    let ballot = chosen(after, true);
    renew(dir, ballot.term, list)?;
    Ok(Some(ballot))
}

/// Before the server starts: a restore that it was at when it ended.
pub(crate) fn finish_restore(dir: &Path, storage_dir: Option<PathBuf>) -> crate::Result<()> {
    let Some(mut kept) = read(dir)?.filter(|kept| kept.restoring) else { return Ok(()) };
    let after = kept.ballot.as_ref().map_or(0, |ballot| ballot.term);
    if let Some(ballot) = put_restored(dir, storage_dir, after, kept.list.as_ref())? {
        kept.ballot = Some(ballot);
    }
    kept.restoring = false;
    write(dir, &kept)
}

/// `restore` put a backup in the place of the database of one of several servers, which is stopped: they go on with it.
pub(crate) fn begin_with_restored(dir: &Path) -> crate::Result<()> {
    let mut kept = read(dir)?.context("not one of several servers")?;
    let after = kept.ballot.as_ref().map_or(0, |ballot| ballot.term);
    let ballot = chosen(after, true);
    renew(dir, ballot.term, kept.list.as_ref())?;
    kept.ballot = Some(ballot);
    kept.own = false;
    write(dir, &kept)
}

/// Whether the data directory is one of a server among several.
pub(crate) fn is_one(dir: &Path) -> bool {
    dir.join(FILE).exists()
}

/// Less space than this is none.
const DISK_CHECK_BYTES: usize = 1 << 20;

/// After that long without a primary, a server says what is missing.
const WAITING: Duration = Duration::from_secs(10);

/// Which server is the primary, as this one knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct View {
    pub(crate) term: u64,
    pub(crate) role: Role,
}

/// As the primary, once its app is open.
struct Leading {
    term: u64,
    /// Of the first commit of the term.
    from: u64,
    gate: Arc<Gate>,
    acked: BTreeMap<String, u64>,
    /// Up to where a majority has the commits.
    settled: watch::Sender<u64>,
}

struct State {
    node: Node,
    kept: Kept,
    terms: Terms,
    /// The last commit in the database (while this is the primary: when it became that).
    ts: u64,
    leading: Option<Leading>,
    /// The others that are connected.
    callers: BTreeMap<String, Caller>,
    /// Where each of the others was last reached.
    reached: BTreeMap<String, String>,
    /// The last commit when this server took the list it has: once that is settled, so is the list.
    list_at: u64,
    /// As one of the others: up to where the primary says that a majority has the commits.
    settled: u64,
    /// The ballot can't be written: this server has no part in anything any more.
    broken: bool,
}

/// The latest term that began at or before `ts`.
pub(crate) fn term_at(terms: &Terms, ts: u64) -> u64 {
    terms.iter().filter(|(_, began)| *began <= ts).map(|(term, _)| *term).max().unwrap_or(0)
}

impl State {
    fn last(&self) -> Last {
        let ts = self.leading.as_ref().map_or(self.ts, |leading| leading.gate.latest().max(self.ts));
        Last { term: term_at(&self.terms, ts), ts }
    }
}

/// What a server says first on a connection about votes.
#[derive(Debug, Serialize, Deserialize)]
struct Greeting {
    from: String,
    /// [`Kept::id`].
    id: String,
    address: String,
    build: String,
    key: KeyIds,
    /// The servers, as long as they are those they began with: the same everywhere.
    begins: Option<String>,
}

/// What it says then.
#[derive(Debug, Serialize, Deserialize)]
enum Said {
    Vote(Message),
    /// You aren't one of the servers any more.
    Removed,
}

/// Another server, while it is connected.
struct Caller {
    id: String,
    address: String,
    build: String,
    key: KeyIds,
    tx: mpsc::Sender<Vec<u8>>,
}

/// The connections to other servers that this one makes, and keeps up.
#[derive(Default)]
struct Links {
    to: BTreeMap<String, (mpsc::Sender<Message>, tokio::task::AbortHandle)>,
    stopped: bool,
}

/// Where the connections for the app go, and where they wait for it: those that come once this server is the primary are
/// for the app that is opened then.
#[derive(Default)]
struct Door {
    to: Option<mpsc::Sender<Handed>>,
    waiting: Option<mpsc::Receiver<Handed>>,
}

impl Door {
    fn another(&mut self) {
        let (to, waiting) = mpsc::channel(64);
        *self = Door { to: Some(to), waiting: Some(waiting) };
    }
}

/// A connection of another server, for the app.
pub(crate) type Handed = (Protocol, TlsStream<TcpStream>);

pub(crate) struct Cluster {
    pub(crate) options: Options,
    dir: PathBuf,
    pub(crate) tls: Tls,
    key: KeyIds,
    started: Instant,
    state: Mutex<State>,
    /// Held while what this server has changes, and while it votes.
    log: Arc<tokio::sync::Mutex<()>>,
    view: watch::Sender<View>,
    removed: watch::Sender<bool>,
    /// It is to stop, and start again.
    again: watch::Sender<bool>,
    links: Mutex<Links>,
    app: Mutex<Door>,
    /// Where its tasks run, whoever starts one.
    runtime: tokio::runtime::Handle,
    tasks: Mutex<JoinSet<()>>,
    /// Held while the list changes.
    changes: Arc<tokio::sync::Mutex<()>>,
    /// As the primary: what a server waits for that is to join or leave.
    waits: Mutex<BTreeMap<String, String>>,
    myself: std::sync::Weak<Cluster>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cluster({}: {:?})", self.options.name, *self.view.borrow())
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn read_list(conn: &rusqlite::Connection) -> crate::Result<Option<ServerList>> {
    let json = storage::read_only_document(conn, <ServerList as crate::schema::Table>::NAME)?;
    json.map(|json| serde_json::from_str(&json).context("the list of servers")).transpose()
}

/// Have this list in the place of the one there is. (Without one, whoever has a copy goes by the one it had.)
fn write_list(conn: &rusqlite::Connection, list: &ServerList) -> crate::Result<()> {
    let table = <ServerList as crate::schema::Table>::NAME;
    let Some(json) = storage::read_only_document(conn, table)? else { return Ok(()) };
    let mut doc: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&json)?;
    if let serde_json::Value::Object(list) = serde_json::to_value(list)? {
        doc.extend(list);
    }
    storage::replace_only_document(conn, table, &serde_json::to_string(&doc)?)
}

/// The last commit's ts, the terms, and the list of servers.
type Log = (u64, Terms, Option<ServerList>);

/// Of the database in `dir`, if there is one.
fn read_log(dir: &Path) -> crate::Result<Option<Log>> {
    let path = dir.join("data.db");
    if !path.exists() {
        return Ok(None);
    }
    let conn = storage::open_writer(&path)?;
    Ok(Some((storage::read_meta_u64(&conn, storage::META_TS)?, storage::read_terms(&conn)?, read_list(&conn)?)))
}

/// The list that a server goes by when it starts: `in_log` is what its database has, and `flag` what it is started with,
/// which is `new` if that was something else the last time.
fn begin_list(kept: &Kept, in_log: Option<ServerList>, flag: Option<ServerList>, new: bool) -> Option<ServerList> {
    let standing = kept.ballot.as_ref().map(|ballot| ballot.standing);
    let known = match standing {
        Some(Standing::Whole | Standing::Founder) => in_log.or_else(|| kept.list.clone()),
        // (After a restore the database has that of the backup, before the servers go on with it.)
        _ => kept.list.clone(),
    };
    match (standing, known, flag) {
        // A person began with this server: with whom, `--servers` says, if they changed it for that. Else it may be from
        // before servers joined and left.
        (Some(Standing::Chosen { restored: false, .. }), Some(known), Some(flag)) => {
            let servers = if new { flag.servers } else { known.servers };
            Some(ServerList { version: known.version + 1, removed: known.removed, servers })
        }
        // They haven't begun yet.
        (None | Some(Standing::Founder | Standing::New), Some(known), Some(flag)) if known.version == 0 => Some(flag),
        (_, known, flag) => known.or(flag),
    }
}

impl Cluster {
    /// Take part, on the current runtime, until [`stop`](Self::stop). `listener`: for the other servers.
    pub(crate) async fn start(
        dir: &Path,
        options: Options,
        listener: tokio::net::TcpListener,
    ) -> crate::Result<Arc<Cluster>> {
        options.check()?;
        let keys = crate::auth::tokens::Keys::load_or_create(dir)?;
        let tls = Tls::new(&keys.follow_keys())?;
        let founder = options.servers.first().is_some_and(|(name, _)| *name == options.name);
        let log = read_log(dir)?;
        let known = read(dir)?;
        // (One that has had a part in this since has a database that counts, whatever it was before.)
        let marker = dir.join(follow::MARKER);
        let had_part = known.as_ref().is_some_and(|kept| kept.ballot.as_ref().is_some_and(whole));
        let was_follower = marker.exists() && !had_part;
        if known.is_none() && log.is_some() && !founder && !was_follower {
            anyhow::bail!(
                "{} holds a database that isn't a copy of the others': it would be replaced. The first server of \
                 --servers is the one whose database they start with; use another --dir for this one",
                dir.display()
            );
        }
        let mut kept = known.unwrap_or_else(|| Kept::new(log.is_some() && !was_follower));
        anyhow::ensure!(!kept.removed, members::removed(&options.name));
        if log.is_none() && kept.ballot.as_ref().is_some_and(whole) {
            tracing::error!("this server's database is gone: it needs a copy, and doesn't vote before it has one");
            kept.ballot = None;
        }
        // (A copy of another server's: it counts for nothing here.)
        let (ts, terms, in_log) = log.filter(|_| !was_follower || founder).unwrap_or_default();
        let new = kept.flag != options.servers;
        let list =
            begin_list(&kept, in_log, options.list(), new).context("--servers or --join: which servers are there?")?;
        if let Some(flag) = options.list().filter(|flag| flag.names() != list.names()) {
            tracing::info!(
                servers = list.names(),
                "not going by --servers ({}): the servers have changed since they began (`servers list`)",
                flag.names()
            );
        }
        kept.list = Some(list.clone());
        kept.flag = options.servers.clone();
        write(dir, &kept)?;
        if (founder || had_part) && marker.exists() {
            // What it has isn't another server's copy from here on.
            std::fs::remove_file(&marker)?;
            super::backup::sync_dir(dir)?;
        }
        let (seed, after) = (rand::random(), options.after);
        let mut node = Node::new(&options.name, list, after, kept.ballot.clone(), Duration::ZERO, seed);
        node.seen(terms.iter().map(|(term, _)| *term).max().unwrap_or(0));
        let view = View { term: node.term(), role: Role::Waiting };
        let state = State {
            node,
            kept,
            terms,
            ts,
            leading: None,
            callers: BTreeMap::new(),
            reached: BTreeMap::new(),
            list_at: ts,
            settled: 0,
            broken: false,
        };
        let cluster = Arc::new_cyclic(|myself| Cluster {
            dir: dir.to_path_buf(),
            tls: tls.clone(),
            key: keys.ids().clone(),
            started: Instant::now(),
            state: Mutex::new(state),
            log: Default::default(),
            view: watch::Sender::new(view),
            removed: watch::Sender::new(false),
            again: watch::Sender::new(false),
            links: Mutex::default(),
            app: Mutex::default(),
            runtime: tokio::runtime::Handle::current(),
            tasks: Mutex::default(),
            changes: Default::default(),
            waits: Mutex::default(),
            myself: myself.clone(),
            options,
        });
        let mut tasks = lock(&cluster.tasks);
        let accepting = cluster.clone();
        tasks.spawn(follow::accept(Incoming::Listener(listener), tls, cluster.timing(), move |protocol, stream| {
            let cluster = accepting.clone();
            async move {
                if protocol == Protocol::Votes {
                    return cluster.listen(stream).await;
                }
                if protocol == Protocol::Servers && cluster.view.borrow().role != Role::Primary {
                    return members::elsewhere(&cluster, stream).await;
                }
                let app = lock(&cluster.app).to.clone();
                if let Some(app) = app {
                    // (Without an app at the moment, the connection ends: it is tried again.)
                    let _ = app.send((protocol, stream)).await;
                }
                Ok(())
            }
        }));
        tasks.spawn(cluster.clone().tick());
        drop(tasks);
        cluster.dial(&lock(&cluster.state).node);
        Ok(cluster)
    }

    /// Take no part any more. Nothing is said after this.
    pub(crate) async fn stop(&self) {
        lock(&self.links).stopped = true;
        let mut tasks = std::mem::take(&mut *lock(&self.tasks));
        tasks.shutdown().await;
    }

    pub(crate) fn view(&self) -> watch::Receiver<View> {
        self.view.subscribe()
    }

    /// Tells this data directory from another one of a server with the same name.
    pub(crate) fn id(&self) -> String {
        lock(&self.state).kept.id.clone()
    }

    /// For the connections about votes: whatever is said there is of no use later.
    fn timing(&self) -> Timing {
        let after = self.options.after;
        Timing { heartbeat: after / 4, silence: after, connect: after.max(Duration::from_secs(1)) }
    }

    /// From now on the connections of the other servers go to whoever has this end.
    pub(crate) fn serve(&self) -> mpsc::Receiver<Handed> {
        let mut door = lock(&self.app);
        if door.waiting.is_none() {
            door.another();
        }
        door.waiting.take().expect("just made")
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Votes

    /// Have a connection to each of the other servers, and to none that isn't one of them.
    fn dial(&self, node: &Node) {
        let mut links = lock(&self.links);
        let (others, Some(cluster)) = (node.others(), self.myself.upgrade()) else { return };
        if links.stopped {
            return;
        }
        links.to.retain(|name, (_, talking)| {
            let stays = others.contains(name);
            if !stays {
                talking.abort();
            }
            stays
        });
        for name in others {
            links.to.entry(name).or_insert_with_key(|name| {
                let (tx, rx) = mpsc::channel(64);
                (tx, lock(&self.tasks).spawn_on(cluster.clone().talk(name.clone(), rx), &self.runtime))
            });
        }
    }

    /// Have the node do something. What it must not forget is on the disk before anything is sent.
    fn step(&self, f: impl FnOnce(&mut Node, Duration, Last, &mut Out)) {
        let mut state = lock(&self.state);
        let state = &mut *state;
        if state.broken {
            return;
        }
        let (last, mut out) = (state.last(), Out::new());
        f(&mut state.node, self.started.elapsed(), last, &mut out);
        let (term, role) = (state.node.term(), state.node.role());
        if state.leading.as_ref().is_some_and(|l| role != Role::Primary || l.term != term) {
            let leading = state.leading.take().expect("just seen");
            // Nothing that commits from here on is answered, or counts.
            leading.gate.fail();
            state.ts = state.ts.max(leading.gate.latest());
        }
        if let Some(leading) = &state.leading {
            leading.gate.lease(Some(self.started + state.node.lease().unwrap_or_default()));
        }
        let told = state.kept.list.as_ref() != Some(state.node.list());
        if let Err(e) = Self::save(&self.dir, &mut state.kept, &state.node) {
            tracing::error!("this server can't take part in choosing the primary any more: writing {FILE}: {e:#}");
            state.broken = true;
            if let Some(leading) = state.leading.take() {
                leading.gate.fail();
            }
            self.view.send_replace(View { term, role: Role::Waiting });
            return;
        }
        let new = View { term, role };
        self.view.send_if_modified(|view| {
            let changed = *view != new;
            if changed {
                match &new.role {
                    Role::Primary => tracing::info!(term, "this server is the primary"),
                    Role::Following(primary) => tracing::info!(term, primary, "the primary is another server"),
                    Role::Waiting => tracing::warn!(term, "there is no primary"),
                }
                if view.role == Role::Primary || new.role == Role::Primary {
                    lock(&self.app).another();
                }
                *view = new;
            }
            changed
        });
        if told {
            // (Another server told it.)
            self.dial(&state.node);
        }
        let links = lock(&self.links);
        for (to, message) in out {
            // (Full, or not connected: as good as lost on the way.)
            if let Some((link, _)) = links.to.get(&to) {
                let _ = link.try_send(message);
            } else if let Some(caller) = state.callers.get(&to)
                && let Ok(frame) = link::json_frame(&Said::Vote(message))
            {
                let _ = caller.tx.try_send(frame);
            }
        }
    }

    fn save(dir: &Path, kept: &mut Kept, node: &Node) -> crate::Result<()> {
        if kept.ballot.as_ref() != node.ballot() || kept.list.as_ref() != Some(node.list()) {
            kept.ballot = node.ballot().cloned();
            kept.list = Some(node.list().clone());
            kept.own &= !kept.ballot.as_ref().is_some_and(whole);
            write(dir, kept)?;
        }
        Ok(())
    }

    async fn tick(self: Arc<Self>) {
        let every = (self.options.after / 50).clamp(Duration::from_millis(5), Duration::from_millis(100));
        let (mut since, mut again) = (None, WAITING);
        // At most one.
        let mut looking = JoinSet::new();
        loop {
            tokio::time::sleep(every).await;
            if self.view.borrow().role != Role::Waiting {
                (since, again) = (None, WAITING);
            } else if since.get_or_insert_with(Instant::now).elapsed() > again.max(self.options.after * 3) {
                again = since.expect("just set").elapsed() + Duration::from_secs(60);
                self.say_why_it_waits();
            }
            let outdated = self.outdated();
            self.step(|node, now, last, out| {
                node.hold(outdated);
                if outdated {
                    node.resign(now, out);
                }
                node.tick(now, last, out);
            });
            while looking.try_join_next().is_some() {}
            let gate = lock(&self.state).leading.as_ref().map(|leading| leading.gate.clone());
            if looking.is_empty() && gate.is_some_and(|gate| gate.take_trouble()) {
                // (Not waited for: a disk that fails may take its time, and the others hear nothing meanwhile.)
                let cluster = self.clone();
                looking.spawn(async move { cluster.look_at_the_disk().await });
            }
        }
    }

    /// As the primary, after a commit failed: if nothing more can be written here, another one is to be it. (It may have
    /// been that commit alone, for which there wasn't the space.)
    async fn look_at_the_disk(&self) {
        let dir = self.dir.clone();
        let look = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            use std::io::Write;
            let mut file = tempfile::Builder::new().prefix("disk-check-").tempfile_in(&dir)?;
            file.write_all(&vec![0; DISK_CHECK_BYTES])?;
            file.as_file().sync_all()
        });
        if let Ok(Err(e)) = look.await {
            tracing::error!("writing to {} fails: another server is to be the primary: {e}", self.dir.display());
            self.resign();
        }
    }

    fn say_why_it_waits(&self) {
        let state = lock(&self.state);
        let list = state.node.list();
        if list.get(&self.options.name).is_none() {
            return tracing::warn!(
                servers = list.names(),
                "still waiting: this server isn't one of the others' list. A new one is started with --join"
            );
        }
        let missing: Vec<&str> =
            list.voters().filter(|name| *name != self.options.name && !state.callers.contains_key(*name)).collect();
        let (missing, whole) = (missing.join(", "), state.node.ballot().is_some_and(whole));
        match whole {
            true => tracing::warn!(
                missing,
                "there is still no primary: that takes a majority of the servers with their data. (If too many have lost \
                 theirs for good: `servers begin` on the one with the latest)"
            ),
            false => tracing::warn!(
                missing,
                "still waiting: a server without data needs all others to have come once, or a primary. (To begin \
                 without the missing ones: `servers begin` on one that has data)"
            ),
        }
    }

    /// Whether a majority runs another version of the app, which can't follow this one.
    fn outdated(&self) -> bool {
        let state = lock(&self.state);
        let another = |name: &str| state.callers.get(name).is_some_and(|caller| caller.build != follow::build());
        state.node.list().quorum(another)
    }

    async fn hear(&self, from: &str, message: Message) {
        // What a server has must not change while it votes. But a word from the primary it follows doesn't wait until
        // a batch of that one's commits is written.
        let quick = {
            let term = lock(&self.state).node.term();
            match &message {
                Message::Beat { term: of, .. } | Message::Beaten { term: of, .. } => *of <= term,
                Message::Recall { .. } | Message::Recalled { .. } | Message::Bye { .. } => true,
                Message::Ask { .. } | Message::Answer { .. } => false,
            }
        };
        let _still = if quick { None } else { Some(self.log.lock().await) };
        self.step(|node, now, last, out| node.tick(now, last, out));
        self.step(|node, now, last, out| node.hear(now, last, from, message, out));
    }

    /// Another server's connection, on which it says something.
    async fn listen(&self, stream: TlsStream<TcpStream>) -> crate::Result<()> {
        follow::session(stream, self.timing(), async |mut read, tx| {
            let hello: Greeting = read.next_json().await?;
            let (from, id) = (hello.from.clone(), hello.id.clone());
            if self.knows_removed(&id) {
                follow::send(&tx, &Said::Removed).await?;
                return follow::read_out(read, tx).await;
            }
            self.admit(hello, &tx)?;
            struct There<'a>(&'a Cluster, &'a str, mpsc::Sender<Vec<u8>>);
            impl Drop for There<'_> {
                fn drop(&mut self) {
                    let mut state = lock(&self.0.state);
                    if state.callers.get(self.1).is_some_and(|caller| caller.tx.same_channel(&self.2)) {
                        state.callers.remove(self.1);
                    }
                }
            }
            let there = There(self, &from, tx);
            // (It may be removed while it is connected, and have lost the primary before it heard.)
            let removed = async {
                while !self.knows_removed(&id) {
                    tokio::time::sleep(self.options.after / 2).await;
                }
                follow::send(&there.2, &Said::Removed).await
            };
            tokio::select! {
                r = self.listen_to(&from, &mut read) => r,
                r = removed => r,
            }
        })
        .await
    }

    async fn listen_to(&self, from: &str, read: &mut Frames) -> crate::Result<()> {
        loop {
            match read.next_json().await? {
                Said::Vote(message) => self.hear(from, message).await,
                Said::Removed => self.is_removed()?,
            }
        }
    }

    /// Whether the server with that data directory isn't one of them any more, for certain.
    fn knows_removed(&self, id: &str) -> bool {
        let state = lock(&self.state);
        let settled = state.leading.as_ref().map_or(state.settled, |leading| *leading.settled.borrow());
        settled >= state.list_at && state.node.list().has_removed(id)
    }

    /// Take the server that says this for the one of its name.
    fn admit(&self, hello: Greeting, tx: &mpsc::Sender<Vec<u8>>) -> crate::Result<()> {
        let mut state = lock(&self.state);
        let state = &mut *state;
        let list = state.node.list();
        anyhow::ensure!(hello.from != self.options.name, "another server is called `{}` as well", hello.from);
        let begins = (list.version == 0).then(|| list.names());
        if let (Some(there), Some(here)) = (&hello.begins, &begins) {
            anyhow::ensure!(
                there == here,
                "`{}` was started with another list of servers: {there} there, {here} here. (To add one to those that \
                 there are, start it with --join instead of --servers)",
                hello.from
            );
        }
        if let Some(known) = state.callers.get(&hello.from) {
            anyhow::ensure!(known.id == hello.id, "there are two servers called `{}`", hello.from);
        }
        let Greeting { from, id, address, build, key, .. } = hello;
        state.callers.insert(from, Caller { id, address, build, key, tx: tx.clone() });
        Ok(())
    }

    /// Where the server may be reached: where it says itself, what the list has, what this one was started with.
    fn addresses(&self, state: &State, name: &str) -> Vec<String> {
        let says = state.callers.get(name).map(|caller| caller.address.clone());
        let listed = state.node.list().get(name).map(|s| s.address.clone());
        let flag = self.options.servers.iter().find(|(of, _)| of == name).map(|(_, address)| address.clone());
        let mut all: Vec<String> = Vec::new();
        for address in says.into_iter().chain(listed).chain(flag).filter(|a| !a.is_empty()) {
            if !all.contains(&address) {
                all.push(address);
            }
        }
        all
    }

    /// Say to `name` what there is to say, over a connection of this server's own.
    async fn talk(self: Arc<Self>, name: String, mut rx: mpsc::Receiver<Message>) {
        let mut told = None;
        let mut tried = 0;
        loop {
            let addresses = self.addresses(&lock(&self.state), &name);
            let talking = async {
                let address = addresses.get(tried % addresses.len().max(1)).context("nobody knows its address")?;
                let stream = self.tls.connect(address, Protocol::Votes, self.timing()).await?;
                lock(&self.state).reached.insert(name.clone(), address.clone());
                follow::session(stream, self.timing(), async |mut read, tx| {
                    let greeting = {
                        let state = lock(&self.state);
                        let list = state.node.list();
                        Greeting {
                            from: self.options.name.clone(),
                            id: state.kept.id.clone(),
                            address: self.options.address.clone(),
                            build: follow::build().into(),
                            key: self.key.clone(),
                            begins: (list.version == 0).then(|| list.names()),
                        }
                    };
                    follow::send(&tx, &greeting).await?;
                    // (What waited until now is old.)
                    while rx.try_recv().is_ok() {}
                    let saying = async {
                        loop {
                            let message = Said::Vote(rx.recv().await.context("this server stops")?);
                            follow::send_frames(&tx, link::json_frame(&message)?).await?;
                        }
                    };
                    // (One in whose list this server isn't yet answers here.)
                    tokio::select! {
                        r = self.listen_to(&name, &mut read) => r,
                        r = saying => r,
                    }
                })
                .await
            };
            let connected = Instant::now();
            if let Err(e) = talking.await
                && told.is_none_or(|at: Instant| at.elapsed() > Duration::from_secs(30))
            {
                told = Some(Instant::now());
                tracing::warn!(server = name, "no connection to another server: {e:#}");
            }
            if connected.elapsed() < self.options.after * 2 {
                tried += 1;
            }
            tokio::time::sleep(self.options.after / 10).await;
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // The list

    /// The servers, as this one goes by them.
    pub(crate) fn list(&self) -> ServerList {
        lock(&self.state).node.list().clone()
    }

    /// The database has this list now, with `ts` its last commit.
    fn listed(&self, state: &mut State, list: ServerList, ts: u64) -> crate::Result<()> {
        let parts = |list: &ServerList| list.servers.iter().map(|s| (s.name.clone(), s.part)).collect::<Vec<_>>();
        if parts(state.node.list()) != parts(&list) {
            let (joining, leaving) = (list.are(Part::Joining), list.are(Part::Leaving));
            tracing::info!(servers = list.names(), joining, leaving, "the servers have changed");
        }
        state.node.listed(self.started.elapsed(), list);
        state.list_at = ts;
        self.dial(&state.node);
        Self::save(&self.dir, &mut state.kept, &state.node)
    }

    /// Once nothing has the database open: this server was the primary while the list was changing, and has yet to see
    /// what became of that.
    pub(crate) fn look(&self) -> crate::Result<()> {
        if !lock(&self.state).node.is_changing() {
            return Ok(());
        }
        if let Some((ts, _, Some(list))) = read_log(&self.dir)? {
            self.listed(&mut lock(&self.state), list, ts)?;
        }
        Ok(())
    }

    /// Resolves once this server isn't one of them any more.
    pub(crate) async fn removed(&self) {
        let mut removed = self.removed.subscribe();
        if removed.wait_for(|removed| *removed).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    fn is_removed(&self) -> crate::Result<()> {
        let mut state = lock(&self.state);
        if !state.kept.removed {
            state.kept.removed = true;
            write(&self.dir, &state.kept)?;
            drop(state);
            self.removed.send_replace(true);
        }
        Ok(())
    }

    /// As one of the others: the primary says that a majority has the commits up to `ts`.
    pub(crate) fn settled(&self, ts: u64) -> crate::Result<()> {
        let me = {
            let mut state = lock(&self.state);
            state.settled = state.settled.max(ts);
            state.kept.id.clone()
        };
        if self.knows_removed(&me) { self.is_removed() } else { Ok(()) }
    }

    /// As the primary of `term`, whose app is `app`: have the list that `to` makes of the one there is, if it makes one. Once
    /// that is settled, and at one time only one. Goes on to its end if this is dropped. The list there is then.
    pub(crate) async fn change(
        &self,
        app: &App,
        term: u64,
        to: impl FnOnce(&ServerList) -> crate::Result<Option<ServerList>> + Send + 'static,
    ) -> crate::Result<ServerList> {
        let (cluster, app) = (self.myself.upgrade().context("the server stops")?, app.clone());
        let changing = tokio::spawn(async move {
            let _one = cluster.changes.lock().await;
            let next = {
                let mut state = lock(&cluster.state);
                anyhow::ensure!(state.leading.as_ref().is_some_and(|l| l.term == term), "not the primary any more");
                anyhow::ensure!(!state.node.is_changing(), "it isn't known what became of the last change");
                let Some(next) = to(state.node.list())? else { return Ok(state.node.list().clone()) };
                state.node.changing(next.clone());
                next
            };
            let written = app.write(|db| async move {
                match db.query::<ServerList>().first().await? {
                    // (Also the list there is: a new primary writes it again, as what commits it has to be of its term.)
                    Some(there) => db.rewrite(there.id, next).await,
                    None => db.insert(next).await.map(|_| ()),
                }
            });
            let written = written.await;
            if let Err(e) = &written
                && e.is::<crate::error::Unconfirmed>()
            {
                // (Another one is the primary, or this one stops. It looks when it goes on: [`look`](Cluster::look).)
                return written.map(|()| ServerList::default());
            }
            let list = app.db().with_writer(read_list).await?;
            let list = {
                let mut state = lock(&cluster.state);
                let state = &mut *state;
                let list = list.unwrap_or_else(|| state.node.list().clone());
                let ts = app.db().gate().latest();
                cluster.listed(state, list.clone(), ts)?;
                cluster.settle(state)?;
                list
            };
            written?;
            Ok(list)
        });
        changing.await?
    }

    // -----------------------------------------------------------------------------------------------------------------
    // The primary

    /// The first commit in the database will be of `term`. Before the app opens, which makes commits. True: with it, the
    /// servers begin, or begin anew, and it has to have their list.
    pub(crate) fn begin(&self, term: u64) -> crate::Result<bool> {
        super::backup::create_private_dir_all(&self.dir)?;
        let conn = storage::open_writer(&self.dir.join("data.db"))?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        let began = storage::read_meta_u64(&conn, storage::META_TS)? + 1;
        conn.execute("INSERT OR IGNORE INTO _terms (term, began) VALUES (?1, ?2)", [term as i64, began as i64])?;
        let terms = storage::read_terms(&conn)?;
        // (Else commits would count as those of another primary.)
        anyhow::ensure!(
            term_at(&terms, began) == term && terms.contains(&(term, began)),
            "the database knows of a later term than {term}: {terms:?}"
        );
        let in_log = read_list(&conn)?;
        let mut state = lock(&self.state);
        let state = &mut *state;
        state.terms = terms;
        let standing = state.node.ballot().map(|ballot| ballot.standing);
        let begins = matches!(standing, Some(Standing::Founder | Standing::Chosen { .. })) || in_log.is_none();
        match in_log {
            Some(list) if !begins => self.listed(state, list, began)?,
            // (Whoever gets a copy before that commit must not go by what was there.)
            _ => write_list(&conn, state.node.list())?,
        }
        conn.close().map_err(|(_, e)| e)?;
        Ok(begins)
    }

    /// The primary's app is open, with this gate, which is shut. `None`: it isn't the primary any more. Else the ts up to
    /// which a majority has everything, as it goes on.
    pub(crate) fn lead(&self, term: u64, gate: Arc<Gate>) -> Option<watch::Receiver<u64>> {
        let mut state = lock(&self.state);
        if state.broken || state.node.role() != Role::Primary || state.node.term() != term {
            gate.fail();
            return None;
        }
        let from = state.terms.iter().find(|(of, _)| *of == term).map(|(_, began)| *began)?;
        gate.lease(Some(self.started + state.node.lease().unwrap_or_default()));
        let (settled, settles) = watch::channel(0);
        state.leading = Some(Leading { term, from, gate, acked: BTreeMap::new(), settled });
        Some(settles)
    }

    /// `name` has every commit of the primary of `term` up to `ts` on its disk.
    pub(crate) fn acked(&self, term: u64, name: &str, ts: u64) -> crate::Result<()> {
        let mut state = lock(&self.state);
        let state = &mut *state;
        let leading = state.leading.as_mut().filter(|l| l.term == term).context("not the primary any more")?;
        leading.acked.insert(name.to_string(), ts);
        self.settle(state)
    }

    /// See up to where a majority has the commits now.
    fn settle(&self, state: &mut State) -> crate::Result<()> {
        let Some(leading) = &state.leading else { return Ok(()) };
        // (What another one has, this one had before.)
        let own = leading.acked.values().copied().max().unwrap_or(0).max(leading.gate.latest());
        let Some(settled) = state.node.settled(own, &leading.acked, leading.from) else { return Ok(()) };
        if settled <= *leading.settled.borrow() {
            return Ok(());
        }
        state.node.founded();
        if let Err(e) = Self::save(&self.dir, &mut state.kept, &state.node) {
            state.broken = true;
            leading.gate.fail();
            return Err(e);
        }
        leading.gate.has(settled);
        leading.settled.send_replace(settled);
        Ok(())
    }

    /// `name` isn't connected any more: when it is again, it says what it has. (It may have lost its disk.)
    pub(crate) fn gone(&self, term: u64, name: &str) {
        if let Some(leading) = lock(&self.state).leading.as_mut().filter(|l| l.term == term) {
            leading.acked.remove(name);
        }
    }

    /// The terms of the commits here.
    pub(crate) fn terms(&self) -> Terms {
        lock(&self.state).terms.clone()
    }

    /// An error if the database here can't be replaced by one from a backup now: should that not come to its end, the
    /// others must have everything among them.
    /// `behind`: by how many commits they may be (while there are more).
    pub(crate) fn may_restore(&self, behind: u64) -> crate::Result<()> {
        let state = lock(&self.state);
        let list = state.node.list();
        let have = state.leading.as_ref().map_or(0, |leading| {
            let settled = *leading.settled.borrow();
            leading.acked.iter().filter(|(name, ts)| list.votes(name) && **ts + behind >= settled).count()
        });
        if have < list.majority() {
            let message = format!(
                "A backup is only restored while {} of the other servers are there and up to date, and {have} are",
                list.majority()
            );
            return Err(crate::UserError::new("servers_missing", message).into());
        }
        Ok(())
    }

    /// As the primary of `term`, whose app is closed: have the staged restore take the place of the database. The others
    /// go on waiting for this server, up to the end. They had everything when it was closed
    /// ([`may_restore`](Self::may_restore)). False: it isn't the primary any more, or the restore can't be used,
    /// and nothing has changed. Else this server takes no part before [`choose`](Self::choose), or before it is started
    /// again.
    pub(crate) async fn restore(&self, term: u64, storage_dir: Option<PathBuf>) -> crate::Result<bool> {
        let _still = self.log.clone().lock_owned().await;
        {
            let mut state = lock(&self.state);
            if state.broken || state.node.role() != Role::Primary || state.node.term() != term {
                return Ok(false);
            }
            state.kept.restoring = true;
            write(&self.dir, &state.kept)?;
        }
        self.look()?;
        let (dir, list) = (self.dir.clone(), self.list());
        let put = tokio::task::spawn_blocking(move || {
            let ballot = put_restored(&dir, storage_dir, term, Some(&list))?;
            Ok::<_, crate::Error>((ballot, read_log(&dir)?))
        });
        let (restored, log) = put.await??;
        let mut state = lock(&self.state);
        state.leading = None;
        state.kept.restoring = false;
        (state.ts, state.terms, _) = log.context("the database is gone")?;
        (state.list_at, state.settled) = (state.ts, 0);
        let done = restored.is_some();
        if let Some(ballot) = restored {
            state.kept.ballot = Some(ballot);
            state.broken = true;
        }
        write(&self.dir, &state.kept)?;
        Ok(done)
    }

    /// Have the others vote for this server, whose database was just restored.
    pub(crate) fn choose(&self) {
        let term = {
            let mut state = lock(&self.state);
            state.broken = false;
            state.kept.ballot.as_ref().map_or(0, |ballot| ballot.term)
        };
        self.step(|node, now, last, out| node.choose(now, last, term, out));
    }

    /// Stop being the primary, so that another is elected at once.
    pub(crate) fn resign(&self) {
        self.step(|node, now, _, out| node.resign(now, out));
    }

    // -----------------------------------------------------------------------------------------------------------------
    // The others

    /// The primary's address, once there is one, and its term.
    pub(crate) async fn primary(&self) -> (String, u64) {
        let mut view = self.view();
        loop {
            {
                let view = view.borrow_and_update().clone();
                if let Role::Following(primary) = &view.role {
                    let state = lock(&self.state);
                    let last = state.reached.get(primary).cloned();
                    if let Some(address) = last.or_else(|| self.addresses(&state, primary).into_iter().next()) {
                        return (address, view.term);
                    }
                }
            }
            if view.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Resolves once there is a later term.
    pub(crate) async fn after(&self, term: u64) {
        let mut view = self.view();
        if view.wait_for(|view| view.term > term || view.role == Role::Primary).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// The last commit here and its term, for the primary to know where to go on.
    pub(crate) fn last(&self) -> Last {
        lock(&self.state).last()
    }

    /// Whether this server has a database that it can go on with.
    pub(crate) fn has_copy(&self) -> bool {
        let state = lock(&self.state);
        let ballot = state.node.ballot();
        ballot.is_some_and(whole) && state.kept.build == follow::build()
    }

    /// An error if the database here isn't a copy, though the others have a primary already.
    pub(crate) fn may_copy(&self) -> crate::Result<()> {
        anyhow::ensure!(
            !lock(&self.state).kept.own,
            "{} holds a database of its own, but the other servers of --servers have one already: a copy of theirs \
             would replace it. Use another --dir",
            self.dir.display()
        );
        Ok(())
    }

    /// This version of the app has opened the database.
    pub(crate) fn opened(&self) -> crate::Result<()> {
        let mut state = lock(&self.state);
        if state.kept.build != follow::build() {
            state.kept.build = follow::build().to_string();
            write(&self.dir, &state.kept)?;
        }
        Ok(())
    }

    /// Before writing commits of the primary of `term`; `None`: there is a later one. Until it is dropped, this server
    /// doesn't vote.
    pub(crate) async fn applying(&self, term: u64) -> Option<OwnedMutexGuard<()>> {
        let still = self.log.clone().lock_owned().await;
        let may = lock(&self.state).node.may_apply(term);
        may.then_some(still)
    }

    /// With that lock: every commit up to `ts` is on the disk, and with them this list, if it is another one.
    pub(crate) fn applied(&self, _still: &OwnedMutexGuard<()>, ts: u64, list: Option<ServerList>) -> crate::Result<()> {
        let Some(list) = list else {
            lock(&self.state).ts = ts;
            return Ok(());
        };
        {
            let mut state = lock(&self.state);
            state.ts = ts;
            self.listed(&mut state, list, ts)?;
        }
        // (It may have been said already how far that is settled.)
        self.settled(0)
    }

    /// With that lock: the terms are on the disk.
    pub(crate) fn knows(&self, _still: &OwnedMutexGuard<()>, terms: Terms) {
        lock(&self.state).terms = terms;
    }

    /// Put `copy`, a whole database that the primary of `term` sent, in the place of the one here, which nothing has open.
    pub(crate) async fn replace(&self, copy: &Path, term: u64) -> crate::Result<()> {
        self.may_copy()?;
        let _still = self.log.clone().lock_owned().await;
        anyhow::ensure!(lock(&self.state).node.may_replace(term), "there is another primary meanwhile");
        let (dir, copy) = (self.dir.clone(), copy.to_path_buf());
        let (ts, terms, list) = tokio::task::spawn_blocking(move || put_in_place(&dir, &copy)).await??;
        let mut state = lock(&self.state);
        let state = &mut *state;
        (state.ts, state.terms, state.settled) = (ts, terms, 0);
        state.node.filled();
        if let Some(list) = list {
            self.listed(state, list, ts)?;
        }
        state.kept.ballot = state.node.ballot().cloned();
        state.kept.build = follow::build().to_string();
        write(&self.dir, &state.kept)
    }
}

/// At no moment is there neither the old database nor the new one: what a server has said it has, it must have, whenever
/// it is killed.
fn put_in_place(dir: &Path, copy: &Path) -> crate::Result<Log> {
    let path = dir.join("data.db");
    if path.exists() {
        // Its last commits are in its WAL, which must not be there when the new one is.
        let conn = storage::open_writer(&path)?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        anyhow::ensure!(busy == 0, "the old database is in use");
        conn.close().map_err(|(_, e)| e)?;
        std::fs::File::open(&path)?.sync_all()?;
    }
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        // (The saved vector indexes describe the old one.)
        if ["data.db-wal", "data.db-shm"].contains(&name)
            || name.starts_with("vector_index_") && name.ends_with(".hnsw")
        {
            std::fs::remove_file(dir.join(name)).with_context(|| format!("removing {name}"))?;
        }
    }
    super::backup::sync_dir(dir)?;
    std::fs::rename(copy, &path)?;
    super::backup::sync_dir(dir)?;
    match std::fs::remove_file(dir.join(follow::MARKER)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    read_log(dir)?.context("the copy is gone")
}
