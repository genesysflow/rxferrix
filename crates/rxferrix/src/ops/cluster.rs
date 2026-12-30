//! Servers that elect their primary (`serve --servers`): when it is gone, another one takes its place, with every write
//! that was answered.
//!
//! **What it adds to followers** ([`super::follow`]). Three or more servers have the same list of each other. One of them
//! is the primary, the others follow it, and which is which is voted on ([`votes`], where the rules are). The primary
//! answers a write, and shows it, once a majority of the servers has it on disk: its commits are held back
//! (`crate::db::gate`) until the followers' acknowledgements say so ([`Cluster::acked`]). A follower shows a commit once
//! the primary says that it is settled.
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

use super::follow::link::{self, Protocol, Timing, Tls};
use super::follow::{self, Incoming};
use crate::db::gate::Gate;
use crate::db::storage::{self, Terms};

pub(crate) mod serve;
pub(crate) mod votes;

use votes::{Ballot, Last, Message, Node, Out, Role, Standing};

/// In the data directory: what this server must not forget.
pub(crate) const FILE: &str = "servers.json";

/// `serve --servers`.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// Which of `servers` this one is.
    pub name: String,
    /// Every server's name, the same list everywhere, and its address as this one reaches it. The first one's database
    /// is the one they start with.
    pub servers: Vec<(String, String)>,
    /// Without a word from the primary for this long, the others elect another.
    pub after: Duration,
}

impl Options {
    pub fn check(&self) -> crate::Result<()> {
        let names: std::collections::BTreeSet<&str> = self.servers.iter().map(|(name, _)| name.as_str()).collect();
        anyhow::ensure!(names.len() == self.servers.len(), "--servers names a server twice");
        anyhow::ensure!(
            names.contains(self.name.as_str()),
            "--servers doesn't have this server, `{}` (--server-name)",
            self.name
        );
        for name in names {
            anyhow::ensure!(
                crate::orgs::valid_name(name) && name != crate::orgs::servers::PRIMARY,
                "--servers: `{name}` isn't 1 to 63 lowercase letters, digits and dashes, or is `{}`",
                crate::orgs::servers::PRIMARY
            );
        }
        anyhow::ensure!(
            self.servers.len() >= 3,
            "--servers needs three or more: with two, neither could tell whether the other is gone or just can't be \
             reached (--followers and --follow are for two)"
        );
        anyhow::ensure!(self.after >= Duration::from_millis(100), "--primary-after: at least 100ms");
        Ok(())
    }

    /// Where this one is reached.
    pub fn address(&self) -> &str {
        self.servers.iter().find(|(name, _)| *name == self.name).map_or("", |(_, address)| address)
    }

    /// (Not the addresses: one that changes is given to one server after another.)
    fn list(&self) -> String {
        self.servers.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(",")
    }

    fn majority(&self) -> usize {
        self.servers.len() / 2 + 1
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
    let (ts, terms) = read_log(dir)?.with_context(|| format!("there is no database in {}", dir.display()))?;
    let conn = storage::open_writer(&dir.join("data.db"))?;
    Ok((ts, storage::read_meta_f64(&conn, storage::META_TIME)?, term_at(&terms, ts)))
}

/// The servers go on with the database in `dir`, whatever the others have or had. While nothing runs there.
pub(crate) fn begin_with(dir: &Path) -> crate::Result<()> {
    let (_, terms) = read_log(dir)?.with_context(|| format!("there is no database in {}", dir.display()))?;
    let known = read(dir)?;
    let ballot = known.as_ref().and_then(|kept| kept.ballot.as_ref()).map_or(0, |ballot| ballot.term);
    let after = terms.iter().map(|(term, _)| *term).max().unwrap_or(0).max(ballot);
    let id = known.as_ref().map_or_else(crate::auth::tokens::random_token, |kept| kept.id.clone());
    let build = known.map(|kept| kept.build).unwrap_or_default();
    let ballot = Some(chosen(after, false));
    write(dir, &Kept { id, ballot, build, own: false, restoring: false })
}

/// A ballot of a later term than any that the others may have come to in the meantime, or another person's choice.
fn chosen(after: u64, restored: bool) -> Ballot {
    let term = ((crate::db::wall_clock_ms() / 1000.0) as u64).max(after + 1);
    Ballot { term, vote: None, standing: Standing::Chosen { after, restored } }
}

/// The database in `dir` was restored from a backup: no other server has any commit of it, whatever their number, and
/// all of `term` or before make way for it.
fn renew(dir: &Path, term: u64) -> crate::Result<()> {
    let conn = storage::open_writer(&dir.join("data.db"))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    crate::db::journal::scrub(&conn)?;
    storage::write_terms(&conn, &vec![(term, 0)])?;
    conn.close().map_err(|(_, e)| e)?;
    Ok(())
}

/// Have the staged restore take the place of the database in `dir`, which nothing has open. Goes on where it was
/// interrupted. The ballot with which all make way for it; `None`: it can't be used (its marker says why), and the
/// database is the one there was.
fn put_restored(dir: &Path, storage_dir: Option<PathBuf>, after: u64) -> crate::Result<Option<Ballot>> {
    super::restore::apply_pending(dir, storage_dir)?;
    if super::restore::pending(dir)?.is_some() {
        return Ok(None);
    }
    let ballot = chosen(after, true);
    renew(dir, ballot.term)?;
    Ok(Some(ballot))
}

/// Before the server starts: a restore that it was at when it ended.
pub(crate) fn finish_restore(dir: &Path, storage_dir: Option<PathBuf>) -> crate::Result<()> {
    let Some(mut kept) = read(dir)?.filter(|kept| kept.restoring) else { return Ok(()) };
    let after = kept.ballot.as_ref().map_or(0, |ballot| ballot.term);
    if let Some(ballot) = put_restored(dir, storage_dir, after)? {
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
    renew(dir, ballot.term)?;
    kept.ballot = Some(ballot);
    kept.own = false;
    write(dir, &kept)
}

/// Whether the data directory is one of a server among several.
pub(crate) fn is_one(dir: &Path) -> bool {
    dir.join(FILE).exists()
}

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
    /// Of the others that are connected.
    builds: BTreeMap<String, String>,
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

/// What two servers say first on a connection about votes.
#[derive(Debug, Serialize, Deserialize)]
struct Greeting {
    from: String,
    servers: String,
    build: String,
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
    started: Instant,
    state: Mutex<State>,
    /// Held while what this server has changes, and while it votes.
    log: Arc<tokio::sync::Mutex<()>>,
    view: watch::Sender<View>,
    links: BTreeMap<String, mpsc::Sender<Message>>,
    app: Mutex<Door>,
    tasks: Mutex<JoinSet<()>>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cluster({}: {:?})", self.options.name, *self.view.borrow())
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The last commit's ts, and the terms, of the database in `dir`, if there is one.
fn read_log(dir: &Path) -> crate::Result<Option<(u64, Terms)>> {
    let path = dir.join("data.db");
    if !path.exists() {
        return Ok(None);
    }
    let conn = storage::open_writer(&path)?;
    Ok(Some((storage::read_meta_u64(&conn, storage::META_TS)?, storage::read_terms(&conn)?)))
}

impl Cluster {
    /// Take part, on the current runtime, until [`stop`](Self::stop). `listener`: for the other servers.
    pub(crate) async fn start(
        dir: &Path,
        options: Options,
        listener: tokio::net::TcpListener,
    ) -> crate::Result<Arc<Cluster>> {
        options.check()?;
        let tls = Tls::new(crate::auth::tokens::Keys::load_or_create(dir)?.follow_key())?;
        let founder = options.servers[0].0 == options.name;
        let log = read_log(dir)?;
        let known = read(dir)?;
        let was_follower = dir.join(follow::MARKER).exists();
        if known.is_none() && log.is_some() && !founder && !was_follower {
            anyhow::bail!(
                "{} holds a database that isn't a copy of the others': it would be replaced. The first server of \
                 --servers is the one whose database they start with; use another --dir for this one",
                dir.display()
            );
        }
        let mut kept = known.unwrap_or_else(|| Kept {
            id: crate::auth::tokens::random_token(),
            ballot: None,
            build: String::new(),
            own: log.is_some() && !was_follower,
            restoring: false,
        });
        if log.is_none() && kept.ballot.as_ref().is_some_and(whole) {
            tracing::error!("this server's database is gone: it needs a copy, and doesn't vote before it has one");
            kept.ballot = None;
        }
        // (A copy of another server's: it counts for nothing here.)
        let (ts, terms) = log.filter(|_| !was_follower || founder).unwrap_or_default();
        write(dir, &kept)?;
        let names: Vec<String> = options.servers.iter().map(|(name, _)| name.clone()).collect();
        let (seed, after) = (rand::random(), options.after);
        let mut node = Node::new(&options.name, &names, after, kept.ballot.clone(), Duration::ZERO, seed);
        node.seen(terms.iter().map(|(term, _)| *term).max().unwrap_or(0));
        let view = View { term: node.term(), role: Role::Waiting };
        let (mut links, mut outgoing) = (BTreeMap::new(), Vec::new());
        for (name, address) in options.servers.iter().filter(|(name, _)| *name != options.name) {
            let (tx, rx) = mpsc::channel(64);
            links.insert(name.clone(), tx);
            outgoing.push((name.clone(), address.clone(), rx));
        }
        let cluster = Arc::new(Cluster {
            dir: dir.to_path_buf(),
            tls: tls.clone(),
            started: Instant::now(),
            state: Mutex::new(State { node, kept, terms, ts, leading: None, builds: BTreeMap::new(), broken: false }),
            log: Default::default(),
            view: watch::Sender::new(view),
            links,
            app: Mutex::default(),
            tasks: Mutex::default(),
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
                let app = lock(&cluster.app).to.clone();
                if let Some(app) = app {
                    // (Without an app at the moment, the connection ends: it is tried again.)
                    let _ = app.send((protocol, stream)).await;
                }
                Ok(())
            }
        }));
        for (name, address, rx) in outgoing {
            tasks.spawn(cluster.clone().talk(name, address, rx));
        }
        tasks.spawn(cluster.clone().tick());
        drop(tasks);
        Ok(cluster)
    }

    /// Take no part any more. Nothing is said after this.
    pub(crate) async fn stop(&self) {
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
        for (to, message) in out {
            // (Full, or not connected: as good as lost on the way.)
            if let Some(link) = self.links.get(&to) {
                let _ = link.try_send(message);
            }
        }
    }

    fn save(dir: &Path, kept: &mut Kept, node: &Node) -> crate::Result<()> {
        if kept.ballot.as_ref() != node.ballot() {
            kept.ballot = node.ballot().cloned();
            kept.own &= !kept.ballot.as_ref().is_some_and(whole);
            write(dir, kept)?;
        }
        Ok(())
    }

    async fn tick(self: Arc<Self>) {
        let every = (self.options.after / 50).clamp(Duration::from_millis(5), Duration::from_millis(100));
        let (mut since, mut again) = (None, WAITING);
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
        }
    }

    fn say_why_it_waits(&self) {
        let state = lock(&self.state);
        let missing: Vec<&str> =
            self.links.keys().map(String::as_str).filter(|name| !state.builds.contains_key(*name)).collect();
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
        let others = state.builds.values().filter(|build| *build != follow::build()).count();
        others >= self.options.majority()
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
        follow::session(stream, self.timing(), async |mut read, _tx| {
            let hello: Greeting = read.next_json().await?;
            anyhow::ensure!(
                hello.servers == self.options.list() && self.links.contains_key(&hello.from),
                "`{}` was started with another list of servers: {} there, {} here",
                hello.from,
                hello.servers,
                self.options.list()
            );
            lock(&self.state).builds.insert(hello.from.clone(), hello.build);
            let e = loop {
                match read.next_json().await {
                    Ok(message) => self.hear(&hello.from, message).await,
                    Err(e) => break e,
                }
            };
            lock(&self.state).builds.remove(&hello.from);
            Err(e)
        })
        .await
    }

    /// Say to `name` what there is to say, over a connection of this server's own.
    async fn talk(self: Arc<Self>, name: String, address: String, mut rx: mpsc::Receiver<Message>) {
        let mut told = None;
        loop {
            let talking = async {
                let stream = self.tls.connect(&address, Protocol::Votes, self.timing()).await?;
                follow::session(stream, self.timing(), async |mut read, tx| {
                    let (from, servers) = (self.options.name.clone(), self.options.list());
                    follow::send(&tx, &Greeting { from, servers, build: follow::build().into() }).await?;
                    // (What waited until now is old.)
                    while rx.try_recv().is_ok() {}
                    let mut ends = std::pin::pin!(read.next());
                    loop {
                        tokio::select! {
                            r = &mut ends => anyhow::bail!("it said something: {} bytes", r?.len()),
                            message = rx.recv() => {
                                let message = message.context("this server stops")?;
                                follow::send_frames(&tx, link::json_frame(&message)?).await?;
                            }
                        }
                    }
                    #[allow(unreachable_code)]
                    Ok::<_, crate::Error>(())
                })
                .await
            };
            if let Err(e) = talking.await
                && told.is_none_or(|at: Instant| at.elapsed() > Duration::from_secs(30))
            {
                told = Some(Instant::now());
                tracing::warn!(server = name, "no connection to another server: {e:#}");
            }
            tokio::time::sleep(self.options.after / 10).await;
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // The primary

    /// The first commit in the database will be of `term`. Before the app opens, which makes commits.
    pub(crate) fn begin(&self, term: u64) -> crate::Result<()> {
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
        conn.close().map_err(|(_, e)| e)?;
        lock(&self.state).terms = terms;
        Ok(())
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
        // (What another one has, this one had before.)
        let own = leading.gate.latest().max(ts);
        let acked = leading.acked.values().copied();
        let Some(settled) = votes::settled(own, acked, self.options.servers.len(), leading.from) else {
            return Ok(());
        };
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
        let have = state.leading.as_ref().map_or(0, |leading| {
            let settled = *leading.settled.borrow();
            leading.acked.values().filter(|ts| **ts + behind >= settled).count()
        });
        if have < self.options.majority() {
            let message = format!(
                "A backup is only restored while {} of the other servers are there and up to date, and {have} are",
                self.options.majority()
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
        let dir = self.dir.clone();
        let put = tokio::task::spawn_blocking(move || {
            let ballot = put_restored(&dir, storage_dir, term)?;
            Ok::<_, crate::Error>((ballot, read_log(&dir)?))
        });
        let (restored, log) = put.await??;
        let mut state = lock(&self.state);
        state.leading = None;
        state.kept.restoring = false;
        (state.ts, state.terms) = log.context("the database is gone")?;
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
                let view = view.borrow_and_update();
                if let Role::Following(primary) = &view.role
                    && let Some((_, address)) = self.options.servers.iter().find(|(name, _)| name == primary)
                {
                    return (address.clone(), view.term);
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

    /// With that lock: every commit up to `ts` is on the disk.
    pub(crate) fn applied(&self, _still: &OwnedMutexGuard<()>, ts: u64) {
        lock(&self.state).ts = ts;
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
        let (ts, terms) = tokio::task::spawn_blocking(move || put_in_place(&dir, &copy)).await??;
        let mut state = lock(&self.state);
        (state.ts, state.terms) = (ts, terms);
        state.node.filled();
        state.kept.ballot = state.node.ballot().cloned();
        state.kept.build = follow::build().to_string();
        write(&self.dir, &state.kept)
    }
}

/// At no moment is there neither the old database nor the new one: what a server has said it has, it must have, whenever
/// it is killed.
fn put_in_place(dir: &Path, copy: &Path) -> crate::Result<(u64, Terms)> {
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
