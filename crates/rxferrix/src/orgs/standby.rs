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
//! copy of that name and the journal still reaches back; else it gets a new one.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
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

/// [`META_STANDBY`]: the copy's name, and the commit it was made at.
#[derive(Clone, Serialize, Deserialize)]
struct Lineage {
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

fn lineage(c: &rusqlite::Connection) -> crate::Result<Option<Lineage>> {
    let stored: Option<String> =
        c.query_row("SELECT v FROM _meta WHERE k = ?1", [META_STANDBY], |r| r.get(0)).optional()?;
    Ok(stored.map(|s| serde_json::from_str(&s)).transpose()?)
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
            let known = lineage(c)?;
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            let newest: Option<i64> = c.query_row("SELECT MAX(ts) FROM _journal", [], |r| r.get(0))?;
            // (Else this server had the org open for a while without journaling for it.)
            let goes_on = known.as_ref().is_some_and(|l| l.from.ts == latest || newest == Some(latest as i64));
            if may && goes_on {
                journal.set_consumer(Consumer::Standby, true);
                return Ok(());
            }
            if known.is_some() || may {
                forget_lineage(c, journal)?;
            }
            Ok(())
        })
        .await
}

/// The task that keeps an open org's standby up to date.
pub(super) struct Shipper {
    task: JoinSet<()>,
    syncing: Arc<AtomicBool>,
}

impl Shipper {
    /// It sends a new copy: the org isn't to be closed for being idle.
    pub(super) fn is_syncing(&self) -> bool {
        self.syncing.load(Ordering::SeqCst)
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
        let syncing = Arc::new(AtomicBool::new(false));
        let owner = Owner {
            registry: registry.clone(),
            slot: slot.clone(),
            app: app.clone(),
            name: org.name.clone(),
            dir: org.dir.clone(),
            epoch: org.epoch,
            turn: org.sync_turn,
            in_sync: org.in_sync,
            reached: false,
            ready,
            syncing: syncing.clone(),
        };
        let mut task = JoinSet::new();
        task.spawn(owner.run(org.standby.clone()));
        let shipper = Shipper { task, syncing };
        usable.wait_for(|usable| *usable).await.ok().context("another server has the org, or may have it")?;
        Ok(shipper)
    }
}

/// The org is sealed: wait (not long) until the standby has its last commits, then end the task.
pub(super) async fn finish(shipper: Option<Shipper>, app: &App) {
    let Some(mut shipper) = shipper else { return };
    let gate = app.db().gate();
    let started = Instant::now();
    while gate.waiting_since().is_some() && started.elapsed() < DRAIN {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    if gate.waiting_since().is_some() {
        gate.fail();
    }
    shipper.task.shutdown().await;
}

struct Owner {
    registry: Arc<Registry>,
    slot: Arc<Slot>,
    app: App,
    name: String,
    dir: String,
    epoch: i64,
    /// Of the last thing said to the main database ([`servers::Book::synced`]).
    turn: i64,
    /// The row says, or may say, that the standby is in sync. Then the gate is shut.
    in_sync: bool,
    /// The last connection got to where the standby had everything.
    reached: bool,
    ready: watch::Sender<bool>,
    syncing: Arc<AtomicBool>,
}

/// Why a connection to the standby was given up.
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

impl Owner {
    async fn run(mut self, mut standby: Option<String>) {
        let mut backoff = Backoff::default();
        loop {
            if let Some(to) = &standby {
                self.reached = false;
                let ended = self.connect(to).await;
                self.syncing.store(false, Ordering::SeqCst);
                if self.reached {
                    backoff.reset();
                }
                if !self.in_sync {
                    self.app.db().gate().open();
                }
                match ended {
                    Ended::Lost(e) => {
                        tracing::debug!(
                            org = self.name,
                            standby = to,
                            "the connection to an org's standby ended: {e:#}"
                        );
                        // One that was fine a moment ago may be again: better than to be without.
                        if self.in_sync && self.reached {
                            continue;
                        }
                    }
                    Ended::Useless(why) => {
                        tracing::debug!(org = self.name, standby = to, "an org's standby can't go on: {why}");
                    }
                    Ended::Behind => {
                        tracing::warn!(org = self.name, standby = to, "this server lost commits that the standby has");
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
                        standby = org.standby;
                        continue;
                    }
                    None => return self.lost(),
                }
            }
            match self.wait(&standby, backoff.next()).await {
                Ok(next) => standby = next,
                Err(e) => tracing::debug!(org = self.name, "{e:#}"),
            }
        }
    }

    /// Not connected, and not needing to be: until it is time to try, or another server is the standby.
    async fn wait(&self, standby: &Option<String>, retry: Duration) -> crate::Result<Option<String>> {
        if self.app.db().journal().pending_bytes() > MAX_JOURNAL
            && self.app.db().journal().is_consumer(Consumer::Standby)
        {
            self.app.db().with_writer(|c| forget_lineage(c, self.app.db().journal())).await?;
        }
        let started = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(100).min(retry)).await;
            let main = self.registry.main()?;
            let mut commits = main.db().write_log().subscribe();
            commits.borrow_and_update();
            let now = self.org(&main).await?.and_then(|org| org.standby);
            if now != *standby || (now.is_some() && started.elapsed() >= retry) {
                return Ok(now);
            }
            drop(main);
            let _ = tokio::time::timeout(LOOK.min(retry), commits.changed()).await;
        }
    }

    /// The org's row, as this server's copy of the main database has it.
    async fn org(&self, main: &App) -> crate::Result<Option<Org>> {
        let name = self.name.clone();
        Ok(main.read(|db| async move { row(&db, &name).await }).await?.map(|org| org.value))
    }

    /// Have the main database say that the standby isn't in sync, and stop waiting for it. The row; `None`: this server
    /// doesn't have the org any more, or can't know.
    async fn go_on_alone(&mut self) -> Option<Org> {
        let started = Instant::now();
        while started.elapsed() < GIVE_UP {
            let Ok(main) = self.registry.main() else { return None };
            self.turn += 1;
            let book = servers::book(&main);
            let said = book.synced(&self.name, self.epoch, self.turn, None);
            match tokio::time::timeout(PATIENCE, said).await {
                Ok(Ok(Some(org))) if !org.in_sync => {
                    tracing::warn!(org = self.name, "an org goes on without a standby for now");
                    self.in_sync = false;
                    self.app.db().gate().open();
                    return Some(org);
                }
                Ok(Ok(_)) => return None,
                Ok(Err(e)) => tracing::warn!(org = self.name, "an org's standby is away, and so is the primary: {e:#}"),
                Err(_) => tracing::warn!(org = self.name, "an org's standby is away, and the primary doesn't answer"),
            }
            if self.registry.stopping.load(Ordering::SeqCst) {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        None
    }

    /// Give the org to its standby.
    async fn hand_over(&self) -> bool {
        let Ok(main) = self.registry.main() else { return false };
        match servers::book(&main).fail_over(&self.name, self.epoch).await {
            Ok(to) => to.is_some(),
            Err(e) => {
                tracing::error!(org = self.name, "{e:#}");
                false
            }
        }
    }

    /// This server mustn't use the org any more.
    fn lost(self) {
        tracing::warn!(org = self.name, "closing an org that another server has, or may have");
        self.app.db().gate().fail();
        let (registry, slot) = (self.registry.clone(), self.slot.clone());
        // (Closing waits for this task.)
        tokio::spawn(async move {
            if let Err(e) = registry.close_in_use(&slot).await {
                tracing::error!(org = &*slot.name, "closing an org failed: {e:#}");
            }
        });
    }

    async fn connect(&mut self, standby: &str) -> Ended {
        match self.connected(standby).await {
            Ok(never) => match never {},
            Err(ended) => ended,
        }
    }

    async fn connected(&mut self, standby: &str) -> Result<std::convert::Infallible, Ended> {
        let late = || anyhow::anyhow!("no answer for {PATIENCE:?}");
        let main = self.registry.main()?;
        let peers = self.registry.peers(&main)?;
        let known = {
            let conn = follow::read_only(&self.app.dir().join("data.db"))?;
            lineage(&conn)?
        };
        let hello = Hello {
            follower: self.registry.me.clone(),
            build: follow::build().into(),
            wants: Wants::StandBy(Copy {
                name: self.name.clone(),
                dir: self.dir.clone(),
                epoch: self.epoch,
                lineage: known.as_ref().map(|l| l.name.clone()),
                seen: main.db().write_log().latest(),
            }),
            member: None,
        };
        let address = peers.address(&main, standby).await?;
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
            Ok(match self.talk(standby, known, has, read, &tx).await {
                Ok(never) => match never {},
                Err(Ended::Lost(e)) => return Err(e),
                Err(ended) => ended,
            })
        });
        Err(ended.await?)
    }

    /// Whether the journal has what follows on `at`, the standby's last commit.
    async fn goes_on(&self, known: Option<Lineage>, at: At) -> Result<bool, Ended> {
        let Some(known) = known else { return Ok(false) };
        let (latest, same) = self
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
        &mut self,
        standby: &str,
        known: Option<Lineage>,
        has: Option<At>,
        mut read: Frames,
        tx: &Out,
    ) -> Result<std::convert::Infallible, Ended> {
        let at = match has {
            Some(at) if self.goes_on(known, at).await? => at.ts,
            _ if self.in_sync => return Err(Ended::Useless("it needs a new copy".into())),
            _ => self.copy(standby, &mut read, tx).await?,
        };
        let (heard, mut hearing) = watch::channel((at, Instant::now()));
        let (began, lease) = (Instant::now(), lease(&self.registry));
        // When the standby is known to have been there last.
        let was_there = Arc::new(Mutex::new(began));
        let mut tasks: JoinSet<crate::Result<()>> = JoinSet::new();
        let (gate, last) = (self.app.db().shared_gate(), was_there.clone());
        tasks.spawn(async move {
            loop {
                let frame = read.next().await?;
                let (ts, stamp) = frame.split_first_chunk().context("not a ts")?;
                let stamp = Stamp::from_be_bytes(stamp.try_into().context("not a stamp")?);
                if stamp > 0 {
                    let at = began + Duration::from_millis(stamp);
                    *last.lock().unwrap_or_else(|e| e.into_inner()) = at;
                    gate.renew(at + lease.mul_f64(0.9));
                }
                heard.send_replace((u64::from_be_bytes(*ts), Instant::now()));
            }
        });
        let mut commits = self.app.db().gate().commits();
        let feed = Feed {
            path: self.app.dir().join("data.db"),
            storage: backup::local_storage_dir(self.app.dir(), &self.app.options().storage.backend),
            at,
            tx: tx.clone(),
            began,
            ping: PING.min(lease / 6),
        };
        tasks.spawn(feed.run(commits.clone(), hearing.clone()));

        // What the standby has to have before it counts as in sync.
        let mut target = self.in_sync.then(|| *commits.borrow_and_update());
        let mut noted = self.in_sync;
        let mut looked = Instant::now();
        let mut otherwise = 0;
        let mut releasing = JoinSet::new();
        let mut released = at;
        loop {
            let (has, at) = *hearing.borrow_and_update();
            if at.elapsed() > PATIENCE {
                return Err(anyhow::anyhow!("nothing heard for {:?}", at.elapsed()).into());
            }
            let db = self.app.db();
            if self.in_sync || target.is_some() {
                db.gate().has(has);
            }
            match target {
                None if commits.borrow_and_update().saturating_sub(has) <= NEARLY => {
                    let hearing = &hearing;
                    // Between two batches: what has committed is published, what follows waits.
                    target = Some(
                        db.with_writer(|c| {
                            db.gate().shut(hearing.borrow().0);
                            storage::read_meta_u64(c, storage::META_TS)
                        })
                        .await?,
                    );
                    continue;
                }
                Some(all) if has >= all && !self.reached => {
                    if !noted {
                        let at = *was_there.lock().unwrap_or_else(|e| e.into_inner());
                        self.app.db().gate().lease(Some(at + lease.mul_f64(0.9)));
                        self.note_in_sync(standby).await?;
                        noted = true;
                    }
                    self.reached = true;
                    self.syncing.store(false, Ordering::SeqCst);
                    self.ready.send_replace(true);
                    tracing::debug!(org = self.name, standby, "an org's standby has everything");
                    continue;
                }
                _ => {}
            }
            if looked.elapsed() >= LOOK {
                looked = Instant::now();
                // (Not the last one it has: by that it is known again. Waiting for the writer, on its own.)
                if has.saturating_sub(1) > released && releasing.try_join_next().is_some() | releasing.is_empty() {
                    released = has - 1;
                    let app = self.app.clone();
                    releasing.spawn(async move {
                        let journal = app.db().journal();
                        app.db().with_writer(|c| journal::release(c, journal, Consumer::Standby, released)).await
                    });
                }
                let main = self.registry.main()?;
                if let Some(org) = self.org(&main).await? {
                    // (This server's copy of the main database may lag: twice.)
                    let ours = org.epoch < self.epoch || (org.epoch == self.epoch && !org.deleted);
                    let as_known = org.epoch < self.epoch
                        || (org.standby.as_deref() == Some(standby) && (org.in_sync || !self.reached));
                    otherwise = if ours && as_known { 0 } else { otherwise + 1 };
                    if otherwise >= 2 {
                        return Err(match ours {
                            false => Ended::NotOurs,
                            true => Ended::Useless("the row says otherwise".into()),
                        });
                    }
                }
            }
            tokio::select! {
                Ok(()) = hearing.changed() => {}
                r = commits.changed(), if target.is_none() => r?,
                Some(ended) = tasks.join_next() => {
                    ended??;
                    return Err(anyhow::anyhow!("the connection ended").into());
                }
                _ = tokio::time::sleep(PING) => {}
            }
        }
    }

    /// The gate is shut and the standby has all that was published: from here on it may have the org.
    async fn note_in_sync(&mut self, standby: &str) -> Result<(), Ended> {
        let main = self.registry.main()?;
        self.turn += 1;
        // Before asking: without an answer, it may have been noted.
        self.in_sync = true;
        let book = servers::book(&main);
        let said = book.synced(&self.name, self.epoch, self.turn, Some(standby.to_string()));
        match tokio::time::timeout(PATIENCE, said).await.context("the primary doesn't answer")?? {
            None => Err(Ended::NotOurs),
            Some(org) if org.in_sync => Ok(()),
            Some(_) => {
                self.in_sync = false;
                self.app.db().gate().open();
                Err(Ended::Useless("another server is the standby".into()))
            }
        }
    }

    /// Send a whole copy. Returns the ts it is at.
    async fn copy(&mut self, standby: &str, read: &mut Frames, tx: &Out) -> Result<u64, Ended> {
        let registry = self.registry.clone();
        let _one = registry.copies.acquire().await?;
        self.syncing.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let name = format!("{:032x}", rand::random::<u128>());
        let db = self.app.db();
        let from = db
            .with_writer(|c| {
                let journal = db.journal();
                journal.set_enabled(true);
                journal.set_consumer(Consumer::Standby, true);
                let from = At {
                    ts: storage::read_meta_u64(c, storage::META_TS)?,
                    time: storage::read_meta_f64(c, storage::META_TIME)?,
                };
                let lineage = serde_json::to_string(&Lineage { name: name.clone(), from })?;
                storage::write_meta(c, META_STANDBY, rusqlite::types::Value::Text(lineage))?;
                journal::release(c, journal, Consumer::Standby, from.ts)?;
                Ok(from)
            })
            .await?;
        follow::send(tx, &Control::Begin(name)).await?;
        send_copy(&self.app, tx).await?;
        // (Opening it can take a while: its vector indexes are built.)
        let at: At = read.next_json().await?;
        if at.ts < from.ts {
            return Err(anyhow::anyhow!("the copy is older than the journal").into());
        }
        tracing::info!(org = self.name, standby, took = ?started.elapsed(), "copied an org to its standby");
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
    async fn run(
        mut self,
        mut commits: watch::Receiver<u64>,
        mut heard: watch::Receiver<(u64, Instant)>,
    ) -> crate::Result<()> {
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
                let has = heard.borrow_and_update().0;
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
        anyhow::ensure!(org.standby.as_deref() == Some(&self.me), "it isn't the org's standby");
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
