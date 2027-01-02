//! The copy of an org that another server keeps ([`super::OrgsConfig::failover`]), to have the org when its own server is
//! gone ([`super::failover`]). In `orgs-standby/<directory>` there.
//!
//! **Nothing is answered that only one server has.** The org's server (the *owner*) connects to the standby and sends it
//! every commit; the standby says so once a commit is on its disk. Until then the owner doesn't publish it
//! ([`crate::db::gate`]): its caller has no answer and no query shows it.
//!
//! **Why no write that was answered is lost, whatever either server believes and however slow it is.**
//!
//! 1. The org's row says whether the standby is *in sync*. The org goes to the standby in one transaction of the main
//!    database, only while the row says so ([`super::servers`]).
//! 2. The owner lets the row say so only once it holds commits back, and the standby has all that aren't.
//! 3. It stops holding them back only after the row has said otherwise. If the main database can't be asked, writes
//!    wait, and after [`GIVE_UP`] the owner closes the org.
//! 4. To have the org, the standby first stops taking commits from the owner, and then opens its copy.
//!
//! So an owner that is only cut off, or was suspended, can't answer a write once the org is elsewhere: the standby takes
//! none from it, and the main database doesn't let it go on alone. No clock is involved; a timeout decides when the org
//! goes to the standby, not whether that is safe.
//!
//! **Nor is anything answered from what is old by then.** The owner says when it asks the standby whether it is there, and
//! the standby says that back ([`Stamp`]). For [`lease`] after that time the owner answers what is read; the standby waits
//! for as long after it last said so, before it has the org. (For this the clocks of both must run about as fast.)
//!
//! **Copies.** The first one is a snapshot, as for a move. Both note its name (a random token), and the owner journals
//! the commits from there on. After a break, or a restart of either, the standby goes on where it was if it has the
//! copy of that name and the journal still reaches back; else it gets a new one. The names go along when the org moves
//! ([`super::moving`]): the new owner has the same history, and the standby goes on with it.
//!
//! **Another standby.** While the standby has every write, another server gets a copy beside it
//! ([`super::Org::next_standby`]). Once that has nearly everything, nothing is published that one of the two lacks, and
//! nothing answered from what is read without the lease of both ([`Covers`]). Then the row changes from the one to the
//! other. Until it is known that it has, either may have the org.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use futures::FutureExt as _;
use rusqlite::OptionalExtension as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedMutexGuard, watch};
use tokio::task::JoinSet;

use super::moving::{
    BATCH, BATCH_BYTES, Incoming, NEARLY, Out, Part, Place, put_away, send_copy, send_entries, send_file,
};
use super::{Org, Registry, Slot, org_dir, org_options, row, servers};
use crate::App;
use crate::db::gate::Gate;
use crate::db::journal::{Consumer, META_STANDBY, META_STANDBY_TS};
use crate::db::{Database, dedup, journal, storage};
use crate::ops::backup;
use crate::ops::follow::files::stored_files;
use crate::ops::follow::link::{self, Backoff, Frames, Protocol};
use crate::ops::follow::{self, Hello, Wants, Welcome};

/// The standby is taken for gone when it can't be reached, or says nothing, for this long.
const PATIENCE: Duration = Duration::from_secs(3);
/// How long an owner may count on its standby not to have the org, after it said that it was there. (The owner: a little
/// less.) At most.
const LEASE: Duration = Duration::from_secs(2);
/// The standby says at least this often that it is there.
const PING: Duration = Duration::from_millis(500);
/// How long the owner tries to have it noted that it goes on alone, with writes waiting, before it closes the org.
const GIVE_UP: Duration = Duration::from_secs(5);
/// How often the owner looks whether another server is to be the standby, and lets go of journal rows.
const LOOK: Duration = Duration::from_secs(2);
/// Batches on their way at once. With more, each of them would hold fewer commits.
const IN_FLIGHT: usize = 2;
/// While the standby is away, the journal is kept for it up to this size.
const MAX_JOURNAL: u64 = 64 << 20;
/// Full copies a server sends at once.
pub(super) const COPIES: usize = 4;
/// How long closing an org waits for the standby to have its last commits.
const DRAIN: Duration = Duration::from_secs(2);
/// How long the standby waits for the main database's commits that the owner had.
const SEEN: Duration = Duration::from_secs(3);

const DIR: &str = "orgs-standby";
/// In a standby's directory, once the copy is whole.
const MARKER: &str = "standby.json";

/// [`Wants::StandBy`].
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Copy {
    name: String,
    dir: String,
    /// Of the owner's claim.
    epoch: i64,
    /// The name of the copy that the owner has the journal for.
    lineage: Option<String>,
    /// The main database's ts that the owner has seen.
    seen: u64,
}

/// What the owner sends besides an org's parts ([`Part`]) and journal rows.
#[derive(Serialize, Deserialize)]
enum Control {
    /// A new copy follows, with this name.
    Begin(String),
    /// Say that you are there.
    Ping(Stamp),
    /// Responses of the mutations in the next journal rows.
    Answers(Vec<dedup::Record>),
}

/// Milliseconds on the owner's clock since the connection began. 0: none.
pub(super) type Stamp = u64;

/// [`LEASE`], as configured.
fn lease(registry: &Registry) -> Duration {
    registry.config.failover.map_or(LEASE, |failover| failover.after.min(LEASE))
}

/// What the standby says: the last commit it has, and which of the owner's [`Stamp`]s it is an answer to.
async fn say(tx: Out, ts: u64, stamp: Stamp) -> crate::Result<()> {
    let mut out = Vec::new();
    link::frame(&mut out, |out| {
        out.extend(ts.to_be_bytes());
        out.extend(stamp.to_be_bytes());
        Ok(())
    })?;
    follow::send_frames(&tx, out).await
}

/// The last commit in the standby's copy.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
struct At {
    ts: u64,
    time: f64,
}

#[derive(Serialize, Deserialize)]
struct Marker {
    lineage: String,
    /// The tables and indexes of another version may be others.
    build: String,
}

/// [`META_STANDBY`] is a list of these: a server that has a copy, the copy's name, and the commit it was made at.
#[derive(Clone, Serialize, Deserialize)]
struct Lineage {
    server: String,
    name: String,
    from: At,
}

// ---------------------------------------------------------------------------------------------------------------------
// The owner's side
// ---------------------------------------------------------------------------------------------------------------------

/// Whether an app with these options is an org's that may have a standby.
pub(crate) fn may_have_one(options: &crate::AppOptions) -> bool {
    let main = options.org.as_ref().and_then(|org| org.main.upgrade());
    main.is_some_and(|main| {
        main.org_registry().is_some_and(|r| r.config.failover.is_some() && servers::mine(main.options()).is_some())
    })
}

fn lineages(c: &rusqlite::Connection) -> crate::Result<Vec<Lineage>> {
    let stored: Option<String> =
        c.query_row("SELECT v FROM _meta WHERE k = ?1", [META_STANDBY], |r| r.get(0)).optional()?;
    Ok(stored.map(|s| serde_json::from_str(&s)).transpose()?.unwrap_or_default())
}

fn note_lineages(c: &rusqlite::Connection, all: &[Lineage]) -> crate::Result<()> {
    storage::write_meta(c, META_STANDBY, rusqlite::types::Value::Text(serde_json::to_string(all)?))
}

/// Let go of the journal for the standby: it will need a new copy.
fn forget_lineage(c: &rusqlite::Connection, journal: &journal::Journal) -> crate::Result<()> {
    journal.set_consumer(Consumer::Standby, false);
    c.execute("DELETE FROM _meta WHERE k IN (?1, ?2)", [META_STANDBY, META_STANDBY_TS])?;
    let floor = journal::others_floor(c, journal, Consumer::Standby)?;
    if floor.is_none() {
        journal.set_enabled(false);
    }
    journal.sub_pending_bytes(journal::trim(c, floor.unwrap_or(u64::MAX))?);
    Ok(())
}

/// When an org's app opens, before it commits anything (but its journal is on, [`may_have_one`]): whether the journal goes
/// on for the standby.
pub(crate) async fn begin_journal(app: &App) -> crate::Result<()> {
    if app.org().is_none() {
        return Ok(());
    }
    let (journal, may) = (app.db().journal(), may_have_one(app.options()));
    app.db()
        .with_writer(|c| {
            let known = lineages(c)?;
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            let newest: Option<i64> = c.query_row("SELECT MAX(ts) FROM _journal", [], |r| r.get(0))?;
            // (Else this server had the org open for a while without journaling for it.)
            let goes_on = known.iter().any(|l| l.from.ts == latest || newest == Some(latest as i64));
            if may && goes_on {
                journal.set_consumer(Consumer::Standby, true);
                return Ok(());
            }
            if !known.is_empty() || may {
                forget_lineage(c, journal)?;
            }
            Ok(())
        })
        .await
}

/// What a server that has a copy last said.
#[derive(Clone, Copy)]
struct Heard {
    /// The last commit it has.
    has: u64,
    /// When it said so.
    at: Instant,
    /// When it is known to have been there: it was asked at that time.
    there: Instant,
}

/// The servers that may have the org when this one is gone: one, or two while another takes the place of the first.
struct Covers {
    gate: Arc<Gate>,
    lease: Duration,
    all: Mutex<Vec<Cover>>,
}

struct Cover {
    /// Of its [`Link`].
    link: u64,
    heard: Heard,
}

impl Covers {
    fn all(&self) -> MutexGuard<'_, Vec<Cover>> {
        self.all.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Until when what is read may be answered, for all that is known of one of them.
    fn until(&self, heard: &Heard) -> Instant {
        heard.there + self.lease.mul_f64(0.9)
    }

    /// From here on only that one.
    fn only(&self, cover: Option<Cover>) {
        let mut all = self.all();
        *all = cover.into_iter().collect();
        self.tell(&all);
    }

    /// That one as well. What it has to have before it can be the only one: all that has been published.
    fn also(&self, cover: Cover) -> u64 {
        let mut all = self.all();
        self.gate.shorten(self.until(&cover.heard));
        all.push(cover);
        self.gate.published()
    }

    fn heard(&self, link: u64, heard: Heard) {
        let mut all = self.all();
        if let Some(cover) = all.iter_mut().find(|cover| cover.link == link) {
            cover.heard = heard;
            self.tell(&all);
        }
    }

    fn tell(&self, all: &[Cover]) {
        let has = all.iter().map(|cover| cover.heard.has).min();
        let until = all.iter().map(|cover| self.until(&cover.heard)).min();
        if let (Some(has), Some(until)) = (has, until) {
            self.gate.has(has);
            self.gate.renew(until);
        }
    }
}

/// An open org, for those who send it to other servers.
struct Sent {
    registry: Arc<Registry>,
    app: App,
    name: String,
    dir: String,
    epoch: i64,
    covers: Covers,
    /// A server gets a new copy, or is about to.
    syncing: AtomicBool,
}

/// The task that keeps an open org's standby up to date.
pub(super) struct Shipper {
    task: JoinSet<()>,
    sent: Arc<Sent>,
}

impl Shipper {
    /// It sends a new copy: the org isn't to be closed for being idle.
    pub(super) fn is_syncing(&self) -> bool {
        self.sent.syncing.load(Ordering::SeqCst)
    }

    /// For the org that was just opened as `org` says, before anyone uses it. Resolves once it may be used: the standby has
    /// all that is in it, or it isn't needed for now. An error: this server doesn't have the org any more.
    pub(super) async fn start(
        registry: &Arc<Registry>,
        slot: &Arc<Slot>,
        app: &App,
        org: &Org,
    ) -> crate::Result<Shipper> {
        if org.in_sync {
            let shut = |_: &rusqlite::Connection| {
                app.db().gate().lease(Some(Instant::now()));
                app.db().gate().shut(0);
                Ok(())
            };
            app.db().with_writer(shut).await?;
        }
        let (ready, mut usable) = watch::channel(!org.in_sync);
        let sent = Arc::new(Sent {
            registry: registry.clone(),
            app: app.clone(),
            name: org.name.clone(),
            dir: org.dir.clone(),
            epoch: org.epoch,
            covers: Covers { gate: app.db().shared_gate(), lease: lease(registry), all: Mutex::default() },
            syncing: AtomicBool::new(org.next_standby.is_some()),
        });
        let owner = Owner {
            sent: sent.clone(),
            slot: slot.clone(),
            standby: org.standby.clone(),
            turn: org.sync_turn,
            in_sync: org.in_sync,
            reached: false,
            ready,
        };
        let mut task = JoinSet::new();
        task.spawn(owner.run());
        let shipper = Shipper { task, sent };
        usable.wait_for(|usable| *usable).await.ok().context("another server has the org, or may have it")?;
        Ok(shipper)
    }
}

/// Wait (not long) until the standby has the last commits of the org, which is sealed. False: it hasn't.
async fn has_all(gate: &Gate) -> bool {
    let started = Instant::now();
    while gate.waiting_since().is_some() && started.elapsed() < DRAIN {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    gate.waiting_since().is_none()
}

/// The org is sealed: once the standby has its last commits, end the task.
pub(super) async fn finish(shipper: Option<Shipper>, app: &App) {
    let Some(mut shipper) = shipper else { return };
    if !has_all(app.db().gate()).await {
        app.db().gate().fail();
    }
    shipper.task.shutdown().await;
    // (What is still read here to close the org would wait for ever, with the org's lock.)
    app.db().shared_gate().last_lease();
}

/// The org is sealed, and another server is to have it: which servers have copies of it, and the names of those, once they
/// have its last commits. (Whether one has is seen when it says what it has: [`Dial::goes_on`].)
pub(super) async fn last_commits(app: &App) -> crate::Result<Vec<(String, String)>> {
    has_all(app.db().gate()).await;
    let path = app.dir().join("data.db");
    let known = tokio::task::spawn_blocking(move || lineages(&follow::read_only(&path)?)).await??;
    Ok(known.into_iter().map(|l| (l.server, l.name)).collect())
}

/// The org in `c` came from another server, with all its commits: these are its copies, and the journal for them begins
/// here.
pub(super) fn note_copies(c: &rusqlite::Connection, copies: Vec<(String, String)>) -> crate::Result<()> {
    if copies.is_empty() {
        return Ok(());
    }
    let from =
        At { ts: storage::read_meta_u64(c, storage::META_TS)?, time: storage::read_meta_f64(c, storage::META_TIME)? };
    let all: Vec<Lineage> = copies.into_iter().map(|(server, name)| Lineage { server, name, from }).collect();
    note_lineages(c, &all)?;
    storage::write_meta(c, META_STANDBY_TS, rusqlite::types::Value::Integer(from.ts as i64))
}

/// Why a connection to a server with a copy was given up.
enum Ended {
    /// Another one may do better.
    Lost(crate::Error),
    /// Only a new copy helps, or another standby: this server has to go on alone first.
    Useless(String),
    /// The standby has commits that this server lost.
    Behind,
    /// The org is another server's.
    NotOurs,
}

impl<E: Into<crate::Error>> From<E> for Ended {
    fn from(e: E) -> Self {
        Ended::Lost(e.into())
    }
}

impl std::fmt::Display for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ended::Lost(e) => write!(f, "{e:#}"),
            Ended::Useless(why) => f.write_str(why),
            Ended::Behind => f.write_str("it has commits that this server lost"),
            Ended::NotOurs => f.write_str("the org is another server's"),
        }
    }
}

/// A connection to a server that keeps a copy, or is getting one. It ends when this is dropped.
struct Link {
    id: u64,
    to: String,
    /// `None` until it has a copy with which it can go on, and has said that it is there.
    heard: watch::Receiver<Option<Heard>>,
    task: JoinSet<Ended>,
    ended: Option<Ended>,
}

impl Link {
    /// `in_sync`: the server has to go on with the copy that it has. `beside`: another one has a copy that is needed.
    fn open(sent: &Arc<Sent>, to: &str, in_sync: bool, beside: Option<&str>) -> Link {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let (says, heard) = watch::channel(None);
        let (sent, beside) = (sent.clone(), beside.map(String::from));
        let dial = Dial { sent, link: id, to: to.to_string(), in_sync, beside, says };
        let mut task = JoinSet::new();
        task.spawn(async move {
            match dial.connected().await {
                Ok(never) => match never {},
                Err(ended) => ended,
            }
        });
        Link { id, to: to.to_string(), heard, task, ended: None }
    }

    /// Resolves when there is something new to [`check`](Self::check).
    async fn news(&mut self) {
        if self.heard.changed().await.is_err() && self.ended.is_none() {
            self.ended = Some(match self.task.join_next().await {
                Some(Ok(ended)) => ended,
                Some(Err(e)) => Ended::Lost(e.into()),
                None => Ended::Lost(anyhow::anyhow!("the connection ended")),
            });
        }
    }

    /// What it last said, if it has said anything. An error: the connection is of no use any more.
    fn check(&mut self) -> Result<Option<Heard>, Ended> {
        if let Some(ended) = self.ended.take() {
            return Err(ended);
        }
        let heard = *self.heard.borrow();
        match heard.map(|heard| heard.at.elapsed()).filter(|silent| *silent > PATIENCE) {
            Some(silent) => Err(anyhow::anyhow!("nothing heard for {silent:?}").into()),
            None => Ok(heard),
        }
    }

    fn cover(&self) -> Option<Cover> {
        self.heard.borrow().map(|heard| Cover { link: self.id, heard })
    }
}

/// The server that is to be the standby instead.
struct Next {
    link: Link,
    /// Once nothing is published without it: what it has to have to be the standby.
    target: Option<u64>,
}

struct Owner {
    sent: Arc<Sent>,
    slot: Arc<Slot>,
    standby: Option<String>,
    /// Of the last thing said to the main database ([`servers::Book::synced`]).
    turn: i64,
    /// The row says, or may say, that the standby is in sync. Then the gate is shut.
    in_sync: bool,
    /// The last connection got to where the standby had everything.
    reached: bool,
    ready: watch::Sender<bool>,
}

impl Owner {
    fn gate(&self) -> &Gate {
        self.sent.app.db().gate()
    }

    async fn run(mut self) {
        let mut backoff = Backoff::default();
        loop {
            if let Some(to) = self.standby.clone() {
                self.reached = false;
                let ended = match self.keep_up(&to).await {
                    Ok(never) => match never {},
                    Err(ended) => ended,
                };
                self.sent.covers.only(None);
                self.sent.syncing.store(false, Ordering::SeqCst);
                if self.reached {
                    backoff.reset();
                }
                if !self.in_sync {
                    self.gate().open();
                }
                let (org, standby) = (&self.sent.name, self.standby.as_deref());
                match ended {
                    Ended::Lost(e) => {
                        tracing::debug!(org, standby, "the connection to an org's standby ended: {e:#}");
                        // One that was fine a moment ago may be again: better than to be without.
                        if self.in_sync && self.reached {
                            continue;
                        }
                    }
                    Ended::Useless(why) => {
                        tracing::debug!(org, standby, "an org's standby can't go on: {why}");
                    }
                    Ended::Behind => {
                        tracing::warn!(org, standby, "this server lost commits that the standby has");
                        if self.hand_over().await {
                            return self.lost();
                        }
                    }
                    Ended::NotOurs => return self.lost(),
                }
            }
            if self.in_sync {
                match self.go_on_alone().await {
                    Some(org) => {
                        self.ready.send_replace(true);
                        // (At once: often it only needs a new copy.)
                        self.standby = org.standby;
                        continue;
                    }
                    None => return self.lost(),
                }
            }
            match self.wait(backoff.next()).await {
                Ok(next) => self.standby = next,
                Err(e) => tracing::debug!(org = self.sent.name, "{e:#}"),
            }
        }
    }

    /// Not connected, and not needing to be: until it is time to try, or another server is the standby.
    async fn wait(&self, retry: Duration) -> crate::Result<Option<String>> {
        let db = self.sent.app.db();
        if db.journal().pending_bytes() > MAX_JOURNAL && db.journal().is_consumer(Consumer::Standby) {
            db.with_writer(|c| forget_lineage(c, db.journal())).await?;
        }
        let started = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(100).min(retry)).await;
            let main = self.sent.registry.main()?;
            let mut commits = main.db().write_log().subscribe();
            commits.borrow_and_update();
            let now = self.org(&main).await?.and_then(|org| org.standby);
            if now != self.standby || (now.is_some() && started.elapsed() >= retry) {
                return Ok(now);
            }
            drop(main);
            let _ = tokio::time::timeout(LOOK.min(retry), commits.changed()).await;
        }
    }

    /// The org's row, as this server's copy of the main database has it.
    async fn org(&self, main: &App) -> crate::Result<Option<Org>> {
        let name = self.sent.name.clone();
        Ok(main.read(|db| async move { row(&db, &name).await }).await?.map(|org| org.value))
    }

    /// Have the main database say that the standby isn't in sync, and stop waiting for it. The row; `None`: this server
    /// doesn't have the org any more, or can't know.
    async fn go_on_alone(&mut self) -> Option<Org> {
        let (started, sent) = (Instant::now(), self.sent.clone());
        let org_name = &sent.name;
        while started.elapsed() < GIVE_UP {
            let Ok(main) = sent.registry.main() else { return None };
            self.turn += 1;
            let book = servers::book(&main);
            let said = book.synced(org_name, sent.epoch, self.turn, None);
            match tokio::time::timeout(PATIENCE, said).await {
                Ok(Ok(Some(org))) if !org.in_sync => {
                    tracing::warn!(org = org_name, "an org goes on without a standby for now");
                    self.in_sync = false;
                    self.gate().open();
                    return Some(org);
                }
                Ok(Ok(_)) => return None,
                Ok(Err(e)) => tracing::warn!(org = org_name, "an org's standby is away, and so is the primary: {e:#}"),
                Err(_) => tracing::warn!(org = org_name, "an org's standby is away, and the primary doesn't answer"),
            }
            if sent.registry.stopping.load(Ordering::SeqCst) {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        None
    }

    /// Give the org to its standby.
    async fn hand_over(&self) -> bool {
        let Ok(main) = self.sent.registry.main() else { return false };
        match servers::book(&main).fail_over(&self.sent.name, self.sent.epoch).await {
            Ok(to) => to.is_some(),
            Err(e) => {
                tracing::error!(org = self.sent.name, "{e:#}");
                false
            }
        }
    }

    /// This server mustn't use the org any more.
    fn lost(self) {
        tracing::warn!(org = self.sent.name, "closing an org that another server has, or may have");
        self.gate().fail();
        let (registry, slot) = (self.sent.registry.clone(), self.slot.clone());
        // (Closing waits for this task.)
        tokio::spawn(async move {
            if let Err(e) = registry.close_in_use(&slot).await {
                tracing::error!(org = &*slot.name, "closing an org failed: {e:#}");
            }
        });
    }

    /// Keep the standby up to date, for as long as that can be done; [`Self::standby`] may be another one then.
    async fn keep_up(&mut self, to: &str) -> Result<std::convert::Infallible, Ended> {
        let sent = self.sent.clone();
        let (db, gate) = (sent.app.db(), sent.app.db().gate());
        let mut link = Link::open(&sent, to, self.in_sync, None);
        let mut next: Option<Next> = None;
        // When to try again to have another standby.
        let (mut again, mut backoff) = (Instant::now(), Backoff::default());
        let mut commits = gate.commits();
        // What the standby has to have before it counts as in sync.
        let mut target = self.in_sync.then(|| *commits.borrow_and_update());
        let mut covered = false;
        let mut looked: Option<Instant> = None;
        let mut otherwise = 0;
        let mut releasing = JoinSet::new();
        let mut released = 0;
        loop {
            if let Some(heard) = link.check()? {
                if self.in_sync && !covered {
                    sent.covers.only(link.cover());
                    covered = true;
                }
                match target {
                    None if commits.borrow_and_update().saturating_sub(heard.has) <= NEARLY => {
                        // Between two batches: what has committed is published, what follows waits.
                        let shut = |c: &rusqlite::Connection| {
                            gate.shut(link.cover().map_or(0, |cover| cover.heard.has));
                            storage::read_meta_u64(c, storage::META_TS)
                        };
                        target = Some(db.with_writer(shut).await?);
                        sent.covers.only(link.cover());
                        covered = true;
                        continue;
                    }
                    Some(all) if heard.has >= all && !self.reached => {
                        if !self.in_sync {
                            gate.lease(Some(sent.covers.until(&heard)));
                            self.note_in_sync(to).await?;
                        }
                        self.reached = true;
                        self.ready.send_replace(true);
                        tracing::debug!(org = sent.name, standby = to, "an org's standby has everything");
                    }
                    _ => {}
                }
            }
            if let Some(n) = next.as_mut().filter(|_| self.reached) {
                match self.have_another(&link, n).await {
                    Ok(false) => {}
                    Ok(true) => {
                        let Next { link: new, .. } = next.take().expect("just seen");
                        tracing::info!(org = sent.name, from = link.to, to = new.to, "an org has another standby");
                        link = new;
                        self.standby = Some(link.to.clone());
                        let only = |c: &rusqlite::Connection| {
                            let mut known = lineages(c)?;
                            known.retain(|l| l.server == link.to);
                            note_lineages(c, &known)
                        };
                        db.with_writer(only).await?;
                        (looked, released) = (None, 0);
                    }
                    Err(Ended::Lost(e)) => {
                        tracing::debug!(org = sent.name, standby = n.link.to, "not another standby yet: {e:#}");
                        sent.covers.only(link.cover());
                        next = None;
                        again = Instant::now() + backoff.next();
                    }
                    Err(ended) => return Err(ended),
                }
            }
            if self.reached && looked.is_none_or(|at| at.elapsed() >= LOOK) {
                looked = Some(Instant::now());
                // Not the last one that it has: by that it is known again. Nor what the next one may need.
                let has = |link: &Link| link.cover().map_or(0, |cover| cover.heard.has.saturating_sub(1));
                let done = has(&link).min(next.as_ref().map_or(u64::MAX, |next| has(&next.link)));
                // (Waiting for the writer, on its own.)
                if done > released && releasing.try_join_next().is_some() | releasing.is_empty() {
                    released = done;
                    let app = sent.app.clone();
                    releasing.spawn(async move {
                        let journal = app.db().journal();
                        app.db().with_writer(|c| journal::release(c, journal, Consumer::Standby, done)).await
                    });
                }
                let main = sent.registry.main()?;
                if let Some(org) = self.org(&main).await? {
                    // (This server's copy of the main database may lag: twice.)
                    let ours = org.epoch < sent.epoch || (org.epoch == sent.epoch && !org.deleted);
                    let is_known = org.standby.as_ref() == Some(&link.to) && org.in_sync;
                    let as_known = org.epoch < sent.epoch || is_known;
                    otherwise = if ours && as_known { 0 } else { otherwise + 1 };
                    if otherwise >= 2 {
                        return Err(match ours {
                            false => Ended::NotOurs,
                            true => Ended::Useless("the row says otherwise".into()),
                        });
                    }
                    let wanted = org.next_standby.filter(|_| is_known && org.epoch == sent.epoch);
                    if next.as_ref().is_some_and(|next| Some(&next.link.to) != wanted.as_ref()) {
                        sent.covers.only(link.cover());
                        next = None;
                    }
                    if let Some(to) = wanted.filter(|_| next.is_none() && Instant::now() >= again) {
                        next = Some(Next { link: Link::open(&sent, &to, false, Some(&link.to)), target: None });
                    }
                }
                sent.syncing.store(next.is_some(), Ordering::SeqCst);
            }
            tokio::select! {
                _ = link.news() => {}
                r = commits.changed(), if target.is_none() => r?,
                _ = async { next.as_mut().expect("there is one").link.news().await }, if next.is_some() => {}
                _ = tokio::time::sleep(PING) => {}
            }
        }
    }

    /// The gate is shut and the standby has all that was published: from here on it may have the org.
    async fn note_in_sync(&mut self, standby: &str) -> Result<(), Ended> {
        let main = self.sent.registry.main()?;
        self.turn += 1;
        // Before asking: without an answer, it may have been noted.
        self.in_sync = true;
        let book = servers::book(&main);
        let said = book.synced(&self.sent.name, self.sent.epoch, self.turn, Some(standby.to_string()));
        match tokio::time::timeout(PATIENCE, said).await.context("the primary doesn't answer")?? {
            None => Err(Ended::NotOurs),
            Some(org) if org.in_sync && org.standby.as_deref() == Some(standby) => Ok(()),
            Some(_) => {
                self.in_sync = false;
                self.sent.covers.only(None);
                self.gate().open();
                Err(Ended::Useless("another server is the standby".into()))
            }
        }
    }

    /// Whether `next` is the standby now, instead of the server of `link`. [`Ended::Lost`]: it can't be for now, and all is
    /// as it was. Any other error: it isn't known, or the org isn't this server's.
    async fn have_another(&mut self, link: &Link, next: &mut Next) -> Result<bool, Ended> {
        let heard = match next.link.check() {
            Ok(Some(heard)) => heard,
            Ok(None) => return Ok(false),
            Err(ended) => return Err(Ended::Lost(anyhow::anyhow!("{ended}"))),
        };
        if next.target.is_none() && self.gate().latest().saturating_sub(heard.has) <= NEARLY {
            next.target = next.link.cover().map(|cover| self.sent.covers.also(cover));
        }
        if next.target.is_none_or(|all| heard.has < all) {
            return Ok(false);
        }
        // From here on either may have the org. Nothing is published that one of them lacks, until it is known which.
        let sent = self.sent.clone();
        let started = Instant::now();
        while started.elapsed() < GIVE_UP {
            let main = sent.registry.main()?;
            self.turn += 1;
            let book = servers::book(&main);
            let said = book.synced(&sent.name, sent.epoch, self.turn, Some(next.link.to.clone()));
            match tokio::time::timeout(PATIENCE, said).await {
                Ok(Ok(None)) => return Err(Ended::NotOurs),
                Ok(Ok(Some(org))) if org.in_sync && org.standby.as_ref() == Some(&next.link.to) => {
                    sent.covers.only(next.link.cover());
                    return Ok(true);
                }
                Ok(Ok(Some(org))) if org.in_sync && org.standby.as_ref() == Some(&link.to) => {
                    return Err(Ended::Lost(anyhow::anyhow!("it isn't to be the standby any more")));
                }
                Ok(Ok(Some(_))) => return Err(Ended::Useless("the row says otherwise".into())),
                Ok(Err(e)) => tracing::debug!(org = sent.name, "having another standby: {e:#}"),
                Err(_) => tracing::debug!(org = sent.name, "having another standby: the primary doesn't answer"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Err(Ended::Useless("which server is the standby isn't known".into()))
    }
}

/// The task of a [`Link`].
struct Dial {
    sent: Arc<Sent>,
    link: u64,
    to: String,
    in_sync: bool,
    beside: Option<String>,
    says: watch::Sender<Option<Heard>>,
}

impl Dial {
    async fn connected(&self) -> Result<std::convert::Infallible, Ended> {
        let late = || anyhow::anyhow!("no answer for {PATIENCE:?}");
        let sent = &self.sent;
        let main = sent.registry.main()?;
        let peers = sent.registry.peers(&main)?;
        let known = {
            let conn = follow::read_only(&sent.app.dir().join("data.db"))?;
            lineages(&conn)?.into_iter().find(|l| l.server == self.to)
        };
        let hello = Hello {
            follower: sent.registry.me.clone(),
            build: follow::build().into(),
            wants: Wants::StandBy(Copy {
                name: sent.name.clone(),
                dir: sent.dir.clone(),
                epoch: sent.epoch,
                lineage: known.as_ref().map(|l| l.name.clone()),
                seen: main.db().write_log().latest(),
            }),
            member: None,
        };
        let address = peers.address(&main, &self.to).await?;
        drop(main);
        let stream = tokio::time::timeout(PATIENCE, peers.tls.connect(&address, Protocol::Frames, peers.timing));
        let stream = stream.await.map_err(|_| late())??;
        // (`session` takes a `Result` of its own: what ended it goes through as a value.)
        let ended = follow::session(stream, peers.timing, async |mut read, tx| {
            let greeting = async {
                follow::greet(&mut read, &tx, &hello).await?;
                read.next_json::<Option<At>>().await
            };
            let has = match tokio::time::timeout(PATIENCE + SEEN, greeting).await {
                Ok(Ok(has)) => has,
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(late()),
            };
            // (Dropping the channel's last sender ends the connection.)
            Ok(match self.talk(known, has, read, &tx).await {
                Ok(never) => match never {},
                Err(Ended::Lost(e)) => return Err(e),
                Err(ended) => ended,
            })
        });
        Err(ended.await?)
    }

    /// Whether the journal has what follows on `at`, the last commit of the other server.
    async fn goes_on(&self, known: Option<Lineage>, at: At) -> Result<bool, Ended> {
        let Some(known) = known else { return Ok(false) };
        let (latest, same) = self
            .sent
            .app
            .db()
            .with_writer(|c| {
                let latest = storage::read_meta_u64(c, storage::META_TS)?;
                let time = |ts: u64| -> rusqlite::Result<Option<f64>> {
                    c.query_row("SELECT time FROM _journal WHERE ts = ?1", [ts as i64], |r| r.get(0)).optional()
                };
                let known = match at.ts {
                    ts if ts == latest => Some(storage::read_meta_f64(c, storage::META_TIME)?),
                    ts if ts == known.from.ts => Some(known.from.time),
                    ts => time(ts)?,
                };
                Ok((latest, known == Some(at.time) && (at.ts == latest || time(at.ts + 1)?.is_some())))
            })
            .await?;
        if at.ts > latest && self.in_sync {
            return Err(Ended::Behind);
        }
        Ok(same)
    }

    async fn talk(
        &self,
        known: Option<Lineage>,
        has: Option<At>,
        mut read: Frames,
        tx: &Out,
    ) -> Result<std::convert::Infallible, Ended> {
        let at = match has {
            Some(at) if self.goes_on(known, at).await? => at.ts,
            _ if self.in_sync => return Err(Ended::Useless("it needs a new copy".into())),
            _ => self.copy(&mut read, tx).await?,
        };
        let (began, sent) = (Instant::now(), &self.sent);
        let (heard, hearing) = watch::channel(at);
        let mut feeding = JoinSet::new();
        let feed = Feed {
            path: sent.app.dir().join("data.db"),
            storage: backup::local_storage_dir(sent.app.dir(), &sent.app.options().storage.backend),
            at,
            tx: tx.clone(),
            began,
            ping: PING.min(sent.covers.lease / 6),
        };
        feeding.spawn(feed.run(sent.app.db().gate().commits(), hearing));
        let hear = async {
            let mut there = None;
            loop {
                let frame = read.next().await?;
                let (ts, stamp) = frame.split_first_chunk().context("not a ts")?;
                let stamp = Stamp::from_be_bytes(stamp.try_into().context("not a stamp")?);
                if stamp > 0 {
                    there = Some(began + Duration::from_millis(stamp));
                }
                let has = u64::from_be_bytes(*ts);
                heard.send_replace(has);
                if let Some(there) = there {
                    let heard = Heard { has, at: Instant::now(), there };
                    sent.covers.heard(self.link, heard);
                    self.says.send_replace(Some(heard));
                }
            }
        };
        let ended: crate::Result<std::convert::Infallible> = tokio::select! {
            r = hear => r,
            r = feeding.join_next() => match r {
                Some(r) => Err(r?.err().unwrap_or_else(|| anyhow::anyhow!("the connection ended"))),
                None => Err(anyhow::anyhow!("the connection ended")),
            },
        };
        Ok(ended?)
    }

    /// Send a whole copy. Returns the ts it is at.
    async fn copy(&self, read: &mut Frames, tx: &Out) -> Result<u64, Ended> {
        let sent = &self.sent;
        let _one = sent.registry.copies.acquire().await?;
        sent.syncing.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let name = format!("{:032x}", rand::random::<u128>());
        let db = sent.app.db();
        let from = db
            .with_writer(|c| {
                let journal = db.journal();
                journal.set_enabled(true);
                journal.set_consumer(Consumer::Standby, true);
                let from = At {
                    ts: storage::read_meta_u64(c, storage::META_TS)?,
                    time: storage::read_meta_f64(c, storage::META_TIME)?,
                };
                let mut known = lineages(c)?;
                known.retain(|l| Some(&l.server) == self.beside.as_ref());
                let alone = known.is_empty();
                known.push(Lineage { server: self.to.clone(), name: name.clone(), from });
                note_lineages(c, &known)?;
                // (The other one has yet to say that it has what was committed before.)
                if alone {
                    journal::release(c, journal, Consumer::Standby, from.ts)?;
                }
                Ok(from)
            })
            .await?;
        follow::send(tx, &Control::Begin(name)).await?;
        send_copy(&sent.app, tx).await?;
        // (Opening it can take a while: its vector indexes are built.)
        let at: At = read.next_json().await?;
        if at.ts < from.ts {
            return Err(anyhow::anyhow!("the copy is older than the journal").into());
        }
        tracing::info!(org = sent.name, standby = self.to, took = ?started.elapsed(), "copied an org to its standby");
        Ok(at.ts)
    }
}

/// Sends commits as they are made.
struct Feed {
    path: PathBuf,
    /// The org's local file storage.
    storage: Option<PathBuf>,
    at: u64,
    tx: Out,
    began: Instant,
    /// How often to ask whether the standby is there.
    ping: Duration,
}

impl Feed {
    async fn run(mut self, mut commits: watch::Receiver<u64>, mut heard: watch::Receiver<u64>) -> crate::Result<()> {
        let mut conn = Some(follow::read_only(&self.path)?);
        // The recorded responses that were sent, up to this row.
        let mut answers = 0;
        let mut in_flight = VecDeque::new();
        let began = self.began;
        let stamp = move || began.elapsed().as_millis().max(1) as Stamp;
        let mut asked: Option<Instant> = None;
        loop {
            if asked.is_none_or(|at| at.elapsed() >= self.ping) {
                asked = Some(Instant::now());
                follow::send(&self.tx, &Control::Ping(stamp())).await?;
            }
            while in_flight.len() >= IN_FLIGHT {
                let has = *heard.borrow_and_update();
                in_flight.retain(|ts| *ts > has);
                if in_flight.len() >= IN_FLIGHT {
                    heard.changed().await?;
                }
            }
            if *commits.borrow_and_update() <= self.at {
                tokio::select! {
                    r = commits.changed() => r?,
                    _ = tokio::time::sleep(self.ping) => {}
                }
                continue;
            }
            let (source, at) = (conn.take().expect("put back after each read"), self.at);
            let read = tokio::task::spawn_blocking(move || -> crate::Result<_> {
                let entries = journal::read_after(&source, at, BATCH, BATCH_BYTES)?;
                let last = entries.last().with_context(|| format!("commits after ts {at} are not in the journal"))?.ts;
                let (records, row) = dedup::read_between(&source, answers, at, last)?;
                let mut files = Vec::new();
                for entry in &entries {
                    files.extend(stored_files(entry)?.into_iter().filter(|(_, there)| *there).map(|(id, _)| id));
                }
                Ok((source, entries, records, row, files))
            });
            let (source, entries, records, row, files) = read.await??;
            (conn, answers) = (Some(source), row);
            // First, so that the commit finds them there.
            for (id, dir) in files.iter().filter_map(|id| Some((id, self.storage.as_ref()?))) {
                send_file(&self.tx, Place::Storage, id.clone(), &dir.join(id), Some(&stamp)).await?;
            }
            if !records.is_empty() {
                follow::send(&self.tx, &Control::Answers(records)).await?;
            }
            self.at = send_entries(&self.tx, &entries, self.at).await?;
            in_flight.push_back(self.at);
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The standby's side
// ---------------------------------------------------------------------------------------------------------------------

/// Who works on the directory of a copy: one at a time.
pub(super) struct Kept {
    /// Counts who has asked for it: whoever has it makes way.
    turn: watch::Sender<u64>,
    busy: Arc<tokio::sync::Mutex<()>>,
    /// When it last told the owner that it is there, or may have.
    said: Mutex<Instant>,
}

impl Kept {
    fn said(&self) -> MutexGuard<'_, Instant> {
        self.said.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Have whoever has the directory let go of it (what it is applying is applied before).
    async fn take(&self) -> (OwnedMutexGuard<()>, watch::Receiver<u64>) {
        self.turn.send_modify(|turn| *turn += 1);
        let mut later = self.turn.subscribe();
        later.borrow_and_update();
        (self.busy.clone().lock_owned().await, later)
    }
}

impl Registry {
    fn kept(&self, dir: &str) -> Arc<Kept> {
        let mut all = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        let new = || {
            Arc::new(Kept { turn: watch::Sender::new(0), busy: Default::default(), said: Mutex::new(Instant::now()) })
        };
        all.entry(dir.to_string()).or_insert_with(new).clone()
    }

    /// The server stops: end the connections of the orgs that this one keeps copies of.
    pub(super) async fn stop_keeping(&self) {
        let all: Vec<Arc<Kept>> = self.kept.lock().unwrap_or_else(|e| e.into_inner()).values().cloned().collect();
        futures::future::join_all(all.iter().map(|kept| kept.take())).await;
    }

    /// Whether this server is to keep the copy that `owner` offers. An error: why not (yet).
    async fn may_keep(&self, main: &App, owner: &str, copy: &Copy) -> crate::Result<Org> {
        anyhow::ensure!(!self.me.is_empty() && self.registered.load(Ordering::SeqCst), "it isn't ready");
        anyhow::ensure!(!self.stopping.load(Ordering::SeqCst), "it is stopping");
        let seen = tokio::time::timeout(SEEN, main.db().write_log().wait_for(copy.seen)).await;
        seen.context("its copy of the main database is behind")?;
        let name = copy.name.clone();
        let org = main.read(|db| async move { row(&db, &name).await }).await?.context("it knows no such org")?;
        let agreed = org.dir == copy.dir && org.server == owner && org.epoch <= copy.epoch;
        anyhow::ensure!(agreed && !org.deleted, "it knows that the org is somewhere else");
        anyhow::ensure!(org.keeps_copy(&self.me), "it isn't the org's standby");
        Ok(org.value)
    }
}

/// Keep a copy of an org of the server `owner`, for as long as the connection holds.
pub(crate) async fn keep(main: &App, owner: String, copy: Copy, read: Frames, tx: Out) -> crate::Result<()> {
    let known = match main.org_registry() {
        Some(registry) => registry.may_keep(main, &owner, &copy).await.map(|org| (registry.clone(), org)),
        None => Err(anyhow::anyhow!("it has no orgs")),
    };
    let (registry, org) = match known {
        Ok(known) => known,
        Err(e) => return follow::hang_up(read, tx, &Welcome::Refused(format!("{e:#}"))).await,
    };
    let kept = registry.kept(&copy.dir);
    let (dir_is_ours, later) = kept.take().await;
    // (After `stop_keeping` nobody makes this one end.)
    anyhow::ensure!(!registry.stopping.load(Ordering::SeqCst), "the server is stopping");
    *kept.said() = Instant::now();
    let place = main.dir().join(DIR).join(&copy.dir);
    let options = org_options(main, &org);
    let keeper = Keeper {
        name: copy.name,
        incoming: Incoming { storage: backup::local_storage_dir(&place, &options.storage.backend), staging: place },
        fsync: options.fsync_commits,
        delete_files: options.storage.keep_deleted.is_none(),
        db: None,
        dirs: BTreeMap::new(),
        answers: Vec::new(),
        kept,
    };
    // To its end, whatever happens to the connection: whoever wants the directory next must find it at rest.
    let task = tokio::spawn(async move {
        let mut keeper = keeper;
        let kept = keeper.run(copy.lineage, read, tx, later).await;
        let db = keeper.db.take();
        let _ = tokio::task::spawn_blocking(move || drop(db)).await;
        drop(dir_is_ours);
        kept
    });
    task.await?.with_context(|| format!("keeping a copy of an org of `{owner}`"))
}

struct Keeper {
    name: String,
    incoming: Incoming,
    fsync: bool,
    /// Else they are kept for a while, as on the org's own server ([`crate::storage::StorageConfig::keep_deleted`]).
    delete_files: bool,
    db: Option<Arc<Database>>,
    /// Directories with new files that may not be on the disk yet.
    dirs: BTreeMap<PathBuf, ()>,
    /// Of the mutations in the next journal rows.
    answers: Vec<dedup::Record>,
    kept: Arc<Kept>,
}

impl Keeper {
    /// `known`: the copy that the owner can go on with.
    async fn run(
        &mut self,
        known: Option<String>,
        mut read: Frames,
        tx: Out,
        mut later: watch::Receiver<u64>,
    ) -> crate::Result<()> {
        let place = self.incoming.staging.clone();
        let marker = read_marker(&place).filter(|m| Some(&m.lineage) == known.as_ref() && m.build == follow::build());
        let mut has = None;
        if marker.is_some() {
            match self.open().await {
                Ok(at) => has = Some(at),
                Err(e) => {
                    tracing::warn!(org = self.name, "the copy of an org can't be used, asking for another: {e:#}")
                }
            }
        }
        follow::send(&tx, &Welcome::Go).await?;
        follow::send(&tx, &has).await?;
        let mut has = has.map_or(0, |at| at.ts);
        loop {
            // (Whoever ends this here has no use for a frame that was read halfway.)
            let frame = tokio::select! {
                biased;
                _ = later.changed() => return Ok(()),
                frame = read.next() => frame?,
            };
            if frame[0].is_ascii_digit() {
                has = self.apply(frame).await?;
                say(tx.clone(), has, 0).await?;
                continue;
            }
            match serde_json::from_slice(&frame) {
                Ok(Control::Ping(stamp)) => {
                    *self.kept.said() = Instant::now();
                    say(tx.clone(), has, stamp).await?
                }
                Ok(Control::Answers(more)) => self.answers.extend(more),
                Ok(Control::Begin(lineage)) => {
                    let at = tokio::select! {
                        biased;
                        _ = later.changed() => return Ok(()),
                        at = self.new_copy(lineage, &mut read) => at?,
                    };
                    follow::send(&tx, &at).await?;
                    has = at.ts;
                }
                Err(_) => {
                    let Part::File { of, path, bytes } = serde_json::from_slice(&frame)? else {
                        anyhow::bail!("a part out of order");
                    };
                    let (kept, tx) = (self.kept.clone(), tx.clone());
                    let progress = move |stamp| {
                        *kept.said() = Instant::now();
                        say(tx.clone(), has, stamp).boxed()
                    };
                    let file = self.incoming.file(&mut read, of, &path, bytes, &mut self.dirs, Some(&progress));
                    tokio::select! {
                        biased;
                        _ = later.changed() => return Ok(()),
                        r = file => r?,
                    }
                }
            }
        }
    }

    async fn open(&mut self) -> crate::Result<At> {
        let (place, fsync_commits) = (self.incoming.staging.clone(), self.fsync);
        let opened = tokio::task::spawn_blocking(move || -> crate::Result<_> {
            let tables = crate::runtime::registered_tables();
            let migrations = crate::migrations::declared(&tables)?;
            let options = crate::db::OpenOptions { readers: 1, fsync_commits, ..Default::default() };
            let db = Database::open_with_migrations(&place, &tables, &options, &migrations)?;
            let conn = follow::read_only(&place.join("data.db"))?;
            let ts = storage::read_meta_u64(&conn, storage::META_TS)?;
            Ok((db, At { ts, time: storage::read_meta_f64(&conn, storage::META_TIME)? }))
        });
        let (db, at) = opened.await??;
        self.db = Some(Arc::new(db));
        Ok(at)
    }

    /// The owner sends a whole copy: whatever was here isn't needed (it goes on alone meanwhile).
    async fn new_copy(&mut self, lineage: String, read: &mut Frames) -> crate::Result<At> {
        let (db, place) = (self.db.take(), self.incoming.staging.clone());
        self.answers.clear();
        tokio::task::spawn_blocking(move || {
            drop(db);
            remove(&place)?;
            backup::create_private_dir_all(&place).context("making the directory of a copy")
        })
        .await??;
        self.incoming.copy(read, &mut self.dirs).await?;
        let at = self.open().await?;
        self.sync_dirs().await?;
        let place = self.incoming.staging.clone();
        tokio::task::spawn_blocking(move || -> crate::Result<()> {
            let partial = place.join(format!("{MARKER}.partial"));
            std::fs::write(&partial, serde_json::to_vec(&Marker { lineage, build: follow::build().into() })?)?;
            std::fs::File::open(&partial)?.sync_all()?;
            std::fs::rename(&partial, place.join(MARKER))?;
            backup::sync_dir(&place)?;
            backup::sync_dir(place.parent().context("a copy's directory is in another")?)
        })
        .await??;
        Ok(at)
    }

    async fn sync_dirs(&mut self) -> crate::Result<()> {
        let dirs = std::mem::take(&mut self.dirs);
        if dirs.is_empty() {
            return Ok(());
        }
        tokio::task::spawn_blocking(move || dirs.into_keys().try_for_each(|dir| backup::sync_dir(&dir))).await?
    }

    /// Commit journal rows as they were committed there. Returns the last one's ts, which is on the disk then.
    async fn apply(&mut self, frame: Vec<u8>) -> crate::Result<u64> {
        self.sync_dirs().await?;
        let db = self.db.clone().context("commits without a copy")?;
        let (answers, runtime) = (std::mem::take(&mut self.answers), tokio::runtime::Handle::current());
        // Replaying doesn't yield: on a thread of its own.
        let applied = tokio::task::spawn_blocking(move || -> crate::Result<_> {
            let entries = follow::decode(&frame)?;
            let has =
                runtime.block_on(db.replay_batch_recording(&entries, answers)).context("replaying its commits")?;
            let mut deleted = Vec::new();
            for entry in &entries {
                deleted.extend(stored_files(entry)?.into_iter().filter(|(_, there)| !there).map(|(id, _)| id));
            }
            Ok((has, deleted))
        });
        let (has, deleted) = applied.await??;
        if let Some(storage) = self.incoming.storage.as_ref().filter(|_| self.delete_files) {
            for id in deleted {
                // (What stays by mistake goes with the sweep of files without a document, should the org come here.)
                let _ = tokio::fs::remove_file(storage.join(id)).await;
            }
        }
        Ok(has)
    }
}

fn read_marker(place: &Path) -> Option<Marker> {
    serde_json::from_slice(&std::fs::read(place.join(MARKER)).ok()?).ok()
}

fn remove(dir: &Path) -> crate::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(crate::Error::from(e).context(format!("deleting {}", dir.display())))
        }
        _ => Ok(()),
    }
}

/// `org` has come to this server because it was the standby: put its copy in place, unless that has been done.
pub(super) async fn take_over(registry: &Registry, main: &App, org: &Org) -> crate::Result<()> {
    // From here on the server that had it can't have a commit accepted.
    let kept = registry.kept(&org.dir);
    let (_ours, _) = kept.take().await;
    let (dir, main_dir, name) = (org_dir(main, org)?, main.dir().to_path_buf(), org.dir.clone());
    if read_marker(&main_dir.join(DIR).join(&name)).is_some() {
        // And after this it answers nothing from what it has.
        let until = *kept.said() + lease(registry);
        tokio::time::sleep_until(until.into()).await;
    }
    let took = tokio::task::spawn_blocking(move || -> crate::Result<bool> {
        let copy = main_dir.join(DIR).join(&name);
        if read_marker(&copy).is_none() {
            return Ok(false);
        }
        // (It may have been here before.)
        put_away(&main_dir, &dir)?;
        let orgs = main_dir.join("orgs");
        backup::create_private_dir_all(&orgs)?;
        std::fs::rename(&copy, &dir)?;
        backup::sync_dir(&orgs)?;
        backup::sync_dir(&main_dir.join(DIR))?;
        let _ = std::fs::remove_file(dir.join(MARKER));
        Ok(true)
    })
    .await??;
    if took {
        tracing::warn!(org = org.name, "took over an org whose server is gone");
    }
    servers::book(main).took_over(&org.name, org.epoch).await
}

/// This server has `org`, which it may have been the standby of: it needs no copy.
pub(super) async fn discard(registry: &Registry, main: &App, org: &Org) -> crate::Result<()> {
    let place = main.dir().join(DIR).join(&org.dir);
    if !place.exists() {
        return Ok(());
    }
    let (_ours, _) = registry.kept(&org.dir).take().await;
    tokio::task::spawn_blocking(move || remove(&place)).await?
}

/// Delete the copies that this server is no longer to keep.
pub(super) async fn clean_up(registry: &Registry, main: &App) -> crate::Result<()> {
    let Ok(entries) = std::fs::read_dir(main.dir().join(DIR)) else { return Ok(()) };
    let dirs: Vec<String> = entries.filter_map(|e| e.ok()?.file_name().into_string().ok()).collect();
    if dirs.is_empty() {
        return Ok(());
    }
    for dir in servers::book(main).unneeded(dirs, &registry.me).await? {
        let kept = registry.kept(&dir);
        // (In use: its owner doesn't know yet that another is the standby.)
        let Ok(_ours) = kept.busy.try_lock() else { continue };
        let place = main.dir().join(DIR).join(&dir);
        tokio::task::spawn_blocking(move || remove(&place)).await??;
        let mut all = registry.kept.lock().unwrap_or_else(|e| e.into_inner());
        // Only the map's and this one: else someone waits for it.
        if Arc::strong_count(&kept) == 2 {
            all.remove(&dir);
        }
    }
    Ok(())
}
