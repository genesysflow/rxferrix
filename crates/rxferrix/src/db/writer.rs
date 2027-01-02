//! The group-commit writer: the one read-write connection, the lock around it, and the batch of mutations it has
//! open.
//!
//! [`WriterShared`] is the lock and its queue: whoever releases it commits the open [`Batch`] unless another write is
//! already waiting to continue it, or is likely to be in a moment (the rule and its bounds are in the [`db`](super)
//! module docs and on [`MAX_BATCH`], [`BATCH_AGE`], [`BATCH_AGE_COMMITS`] and [`LINGER_COMMITS`]). [`WriterGuard`] is the lock as one write transaction holds
//! it, with its savepoint in the batch: dropped without [`WriterGuard::finish`], it undoes only that transaction.
//! [`Member`]s are the mutations that finished in the batch and wait for it to commit.
//!
//! `Database` (in `db`) builds the writer when it opens, and begins each write transaction on it
//! (`Database::begin_write_as`); [`super::WriteTxn`] (in `txn`) finishes it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rusqlite::Connection;
use tokio::sync::OwnedMutexGuard;

use super::{
    BATCH_AGE, BATCH_AGE_COMMITS, LINGER_COMMITS, MAX_BATCH, MAX_BATCH_AGE, MAX_LINGER, SLOW_COMMIT, WARN_WRITE,
    batch_guard, checkpoint, commit_pool, dedup, journal, storage,
};
use crate::writelog::CommitEntry;

/// The writer connection, and the batch of mutations it has open (group commit).
pub(crate) struct Writer {
    pub(super) conn: Connection,
    pub(super) batch: Option<Batch>,
    /// The batch `_meta` values (ts, time, last creation time) as last committed through this writer, so a batch
    /// begins without reading them; `None` when unknown (after
    /// [`Database::with_writer`](super::Database::with_writer), which may write them).
    pub(super) committed_meta: Option<(u64, f64, f64)>,
    /// The mutation responses on record, and the open batch's ([`dedup`]).
    pub(super) responses: dedup::Index,
    /// How long the last batch took to commit, for [`BATCH_AGE_COMMITS`].
    pub(super) last_commit: Duration,
    pub(super) linger: Linger,
    #[cfg(test)]
    pub(super) pretended: Pretended,
    /// What the connection's WAL hook nudges ([`checkpoint::install_hook`]); dropped after `conn`.
    pub(super) checkpoint: Arc<checkpoint::Signal>,
    /// What the connection's commit and rollback hooks read ([`batch_guard`]): whether `batch` is open, and whether
    /// its transaction is gone. Dropped after `conn`.
    pub(super) batch_guard: Arc<batch_guard::BatchGuard>,
    /// Dropped last, when `conn` is closed ([`super::Database::closed`]).
    pub(super) open: tokio::sync::watch::Sender<()>,
}

/// For tests, whose commits are fast.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Pretended {
    /// A commit counts as having taken this long at least.
    pub(super) at_least: Duration,
    /// Commits so far.
    pub(super) commits: u64,
}

/// What decides whether a batch lingers ([`LINGER_COMMITS`]).
#[derive(Default)]
pub(super) struct Linger {
    /// How many mutations the last two batches held.
    sizes: [usize; 2],
    /// Batches in a row that lingered and still held fewer than expected, and how many commit without lingering
    /// because of that.
    misses: u32,
    skip: u32,
    /// Between telling the thread and letting go of the lock.
    #[cfg(test)]
    pub(super) pause: Duration,
}

impl Linger {
    /// How many mutations a batch is expected to hold: as many as the larger of the last two (when callers that go
    /// on writing are split over two batches, their sizes alternate).
    fn expected(&self) -> usize {
        self.sizes[0].max(self.sizes[1])
    }

    #[cfg(test)]
    pub(super) fn expecting(size: usize) -> Linger {
        Linger { sizes: [size; 2], ..Default::default() }
    }

    #[cfg(test)]
    pub(super) fn state(&self) -> ([usize; 2], u32, u32) {
        (self.sizes, self.misses, self.skip)
    }

    /// A batch that held `members` commits; `lingered`: how many it was left open for.
    fn record(&mut self, members: usize, lingered: Option<usize>) {
        self.sizes = [members, self.sizes[0]];
        self.skip = self.skip.saturating_sub(1);
        if let Some(expected) = lingered {
            self.misses = if members >= expected { 0 } else { self.misses + 1 };
            self.skip = (1 << self.misses.min(6)) - 1;
        }
    }
}

impl std::ops::Deref for Writer {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}

impl Writer {
    /// The batch that [`Writer::begin_batch`] began is open from here on: nothing but its commit may commit
    /// ([`batch_guard`]).
    pub(super) fn open_batch(&mut self, batch: Batch) {
        self.batch_guard.opened();
        self.batch = Some(batch);
    }

    /// The open batch, which ends here: its `COMMIT` or a `ROLLBACK` follows.
    fn close_batch(&mut self) -> Option<Batch> {
        self.batch_guard.closed();
        self.batch.take()
    }

    /// SQLite ended the transaction of the batch that is open, or that [`Writer::close_batch`] just closed (it does
    /// on a full disk, an I/O error, when out of memory): the batch's writes are gone, and none of it can be kept.
    pub(super) fn batch_lost(&self) -> bool {
        self.batch_guard.lost() || self.conn.is_autocommit()
    }

    pub(super) fn begin_batch(&self) -> anyhow::Result<Batch> {
        // Open only if a previous holder's commit and its rollback both failed; be defensive anyway.
        if !self.conn.is_autocommit() {
            self.conn.execute_batch("ROLLBACK")?;
        }
        // The checkpoint thread copied most of the WAL; with no write in progress, this one completes, so the
        // transaction below starts the WAL over (`checkpoint`, module docs).
        checkpoint::finish_if_asked(&self.conn, &self.checkpoint);
        storage::exec_cached(&self.conn, "BEGIN IMMEDIATE")?;
        let begun = (|| -> anyhow::Result<(u64, f64, f64)> {
            if let Some(meta) = self.committed_meta {
                return Ok(meta);
            }
            Ok((
                storage::read_meta_u64(&self.conn, storage::META_TS)?,
                storage::read_meta_f64(&self.conn, storage::META_TIME)?,
                storage::read_meta_f64(&self.conn, storage::META_LAST_CREATION_TIME)?,
            ))
        })();
        match begun {
            Ok((ts, time, last_creation_time)) => Ok(Batch {
                begin_ts: ts,
                ts,
                time,
                last_creation_time,
                started: Instant::now(),
                members: Vec::new(),
                lingering: None,
            }),
            Err(e) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // A batch nobody committed (only if a release path failed): undo it; its callers already got an error.
        self.batch_guard.closed();
        if self.batch.is_some() && !self.conn.is_autocommit() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        checkpoint::remove_hook(&self.conn);
        batch_guard::remove(&self.conn);
    }
}

/// An open SQLite transaction holding the mutations that finished in it but aren't committed yet.
pub(super) struct Batch {
    /// `_meta.ts` when the batch began.
    begin_ts: u64,
    /// The ts, commit time and last creation time after the last mutation in the batch: what the next one continues
    /// from, and what `_meta` gets at commit.
    pub(super) ts: u64,
    pub(super) time: f64,
    pub(super) last_creation_time: f64,
    started: Instant,
    members: Vec<Member>,
    /// Left open for a moment ([`LINGER_COMMITS`]): until when, and for how many mutations.
    lingering: Option<(Instant, usize)>,
}

/// Why a batch's writes weren't confirmed.
#[derive(Debug, Clone)]
pub(super) enum Lost {
    /// It didn't commit.
    Failed(String),
    /// It did, but may be lost with this server ([`super::gate`]).
    Unconfirmed,
}

impl From<Lost> for anyhow::Error {
    fn from(lost: Lost) -> Self {
        match lost {
            Lost::Failed(e) => NotCommitted(e).into(),
            Lost::Unconfirmed => crate::error::Unconfirmed.into(),
        }
    }
}

/// The batch that a mutation shared with others didn't commit, for a reason that needn't be its own.
#[derive(Debug)]
pub(crate) struct NotCommitted(String);

impl std::fmt::Display for NotCommitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotCommitted {}

/// A mutation waiting for its batch to commit.
pub(super) struct Member {
    /// Its write-log entry (None if it wrote nothing), appended once the batch commits.
    pub(super) entry: Option<CommitEntry>,
    pub(super) journaled: u64,
    pub(super) on_commit: Vec<Box<dyn FnOnce() + Send>>,
    pub(super) on_published: Vec<Box<dyn FnOnce() + Send>>,
    pub(super) done: tokio::sync::oneshot::Sender<Result<(), Lost>>,
    /// Set by [`WriterShared::commit_batch`].
    pub(super) result: Result<(), Lost>,
}

/// When a slow write was last reported, and how long it held the writer.
type Reported = (Instant, Duration);

/// The writer lock, and who is waiting for it. Group commit's rule: a holder releasing the lock commits the open batch
/// unless another write is already waiting for the lock (and the batch is below [`MAX_BATCH`] and younger than
/// [`BATCH_AGE`], or than [`BATCH_AGE_COMMITS`] times the last commit);
/// then that one continues it. Where commits are slow, the batch may also stay open for a moment with nobody waiting
/// ([`LINGER_COMMITS`]); then the [`CommitThread`] commits it, unless a write came. A waiter that gives up (its future dropped), or a release that races with one, commits
/// a batch nobody will continue ([`WriterShared::commit_orphaned`]).
pub(crate) struct WriterShared {
    pub(super) lock: Arc<tokio::sync::Mutex<Writer>>,
    /// Tasks between asking for the lock and getting it.
    pub(super) waiting: AtomicUsize,
    /// Per label: a moving average of how long its write transactions hold the lock (µs), and when one was last
    /// reported for holding it too long ([`WARN_WRITE`]), for how long.
    pub(super) durations: Mutex<std::collections::HashMap<String, (f64, Option<Reported>)>>,
    pub(super) journal: Arc<journal::Journal>,
    /// Set by [`Database::seal`](super::Database::seal): no write transaction may begin any more.
    pub(super) sealed: std::sync::atomic::AtomicBool,
    /// Only replays may write: the database follows another one ([`Database::set_following`](super::Database)).
    pub(super) following: std::sync::atomic::AtomicBool,
    /// Publishes what has committed ([`super::gate`]).
    pub(super) gate: Arc<super::gate::Gate>,
    pub(super) committer: Committer,
    /// Writes count as quick ones ([`SLOW_WRITE`](super::SLOW_WRITE)), which a test's aren't.
    #[cfg(test)]
    pub(super) pretend_quick: std::sync::atomic::AtomicBool,
}

/// The way to the thread that commits batches left open ([`WriterShared::release_finished`]). It starts with the first
/// one: most databases of many (one for each organization) never leave any open.
pub(super) struct Committer {
    shared: std::sync::Weak<WriterShared>,
    thread: Mutex<Thread>,
    handed: Arc<Handed>,
}

/// The commits on threads of the pool ([`WriterShared::commit_elsewhere`]): at most one, as it holds the lock, and for a
/// moment the one before it.
#[derive(Default)]
struct Handed {
    count: Mutex<usize>,
    fewer: std::sync::Condvar,
}

impl Handed {
    fn count(&self) -> std::sync::MutexGuard<'_, usize> {
        self.count.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn add(self: &Arc<Self>) -> HandedOver {
        *self.count() += 1;
        HandedOver(self.clone())
    }

    fn wait(&self) {
        drop(self.fewer.wait_while(self.count(), |count| *count > 0));
    }
}

/// One of them, until dropped.
struct HandedOver(Arc<Handed>);

impl Drop for HandedOver {
    fn drop(&mut self) {
        *self.0.count() -= 1;
        self.0.fewer.notify_all();
    }
}

enum Thread {
    NotYet,
    Runs(std::sync::mpsc::Sender<Due>, std::thread::JoinHandle<()>),
    /// The database closes.
    Over,
}

/// When to commit, and the runtime of the mutation that left the batch open: `on_commit` hooks spawn tasks on it, as they
/// do when a mutation commits the batch.
type Due = (Instant, Option<tokio::runtime::Handle>);

impl Committer {
    pub(super) fn new(shared: &std::sync::Weak<WriterShared>) -> Committer {
        Committer { shared: shared.clone(), thread: Mutex::new(Thread::NotYet), handed: Arc::default() }
    }

    fn thread(&self) -> std::sync::MutexGuard<'_, Thread> {
        self.thread.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the thread is there to do it.
    fn commit_at(&self, at: Instant) -> bool {
        let mut thread = self.thread();
        if let Thread::NotYet = *thread {
            match self.start() {
                Ok((tx, handle)) => *thread = Thread::Runs(tx, handle),
                Err(e) => {
                    tracing::warn!("no thread to commit batches left open: {e}");
                    return false;
                }
            }
        }
        let due = (at, tokio::runtime::Handle::try_current().ok());
        matches!(&*thread, Thread::Runs(tx, _) if tx.send(due).is_ok())
    }

    fn start(&self) -> std::io::Result<(std::sync::mpsc::Sender<Due>, std::thread::JoinHandle<()>)> {
        let (tx, rx) = std::sync::mpsc::channel::<Due>();
        let shared = self.shared.clone();
        let handle = std::thread::Builder::new().name("rxferrix-commit".into()).spawn(move || {
            for (at, runtime) in rx {
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                let Some(shared) = shared.upgrade() else { return };
                let _runtime = runtime.as_ref().map(|r| r.enter());
                shared.commit_lingering();
            }
        })?;
        Ok((tx, handle))
    }

    #[cfg(test)]
    pub(super) fn runs(&self) -> bool {
        matches!(*self.thread(), Thread::Runs(..))
    }
}

/// Stops that thread when dropped: batches are no longer left open then. Waits for commits on threads of the pool too, so
/// that nothing holds the file open once the database is gone.
pub(super) struct CommitThread(pub(super) Arc<WriterShared>);

impl Drop for CommitThread {
    fn drop(&mut self) {
        let was = std::mem::replace(&mut *self.0.committer.thread(), Thread::Over);
        if let Thread::Runs(tx, handle) = was {
            drop(tx);
            let _ = handle.join();
        }
        // (A commit hook may have had the last handle to the database: it can't wait for itself.)
        if !commit_pool::is_current() {
            self.0.committer.handed.wait();
        }
    }
}

impl WriterShared {
    /// How long a write transaction labelled `label` is expected to take (`None` if never seen).
    pub(super) fn expected(&self, label: &str) -> Option<Duration> {
        let durations = self.durations.lock().unwrap_or_else(|e| e.into_inner());
        durations.get(label).map(|d| Duration::from_secs_f64(d.0 / 1e6))
    }

    fn record_duration(&self, label: &str, took: Duration) {
        #[cfg(test)]
        let took = if self.pretend_quick.load(Ordering::Relaxed) { Duration::from_micros(50) } else { took };
        let mut durations = self.durations.lock().unwrap_or_else(|e| e.into_inner());
        let micros = took.as_secs_f64() * 1e6;
        let entry = match durations.get_mut(label) {
            Some(entry) => entry,
            None => durations.entry(label.to_string()).or_insert((micros, None)),
        };
        // Weighted towards recent runs, so a function that got slow (or fast) is noticed within a few calls.
        entry.0 += (micros - entry.0) / 4.0;
        // Once a minute per label, or sooner for a hold at least twice as long as the one reported.
        let report = entry.1.is_none_or(|(at, held)| at.elapsed() >= Duration::from_secs(60) || took >= held * 2);
        if took >= WARN_WRITE && !label.is_empty() && report {
            entry.1 = Some((Instant::now(), took));
            tracing::warn!(
                mutation = label,
                held_ms = took.as_millis() as u64,
                "a mutation held the database writer for {} ms: every other write waited for it. Keep mutations short \
                 (read less, or split the work into several mutations, scheduled or run from an action)",
                took.as_millis()
            );
        }
    }

    pub(super) async fn lock(self: &Arc<Self>) -> OwnedMutexGuard<Writer> {
        struct Waiting<'a> {
            shared: &'a WriterShared,
            acquired: bool,
        }
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.shared.waiting.fetch_sub(1, Ordering::SeqCst);
                if !self.acquired {
                    // Given up: a holder may have left its batch open for us.
                    self.shared.commit_orphaned();
                }
            }
        }
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let mut waiting = Waiting { shared: self, acquired: false };
        let guard = self.lock.clone().lock_owned().await;
        waiting.acquired = true;
        guard
    }

    /// Whether the open batch is left to a waiting write, to continue it. (Not one whose transaction SQLite ended: that
    /// fails in `commit_batch`, not in the hands of the next write.)
    fn is_continued(&self, writer: &Writer) -> bool {
        let age = (writer.last_commit * BATCH_AGE_COMMITS).clamp(BATCH_AGE, MAX_BATCH_AGE);
        let young = |b: &Batch| b.members.len() < MAX_BATCH && b.started.elapsed() < age;
        writer.batch.as_ref().is_some_and(young) && self.waiting.load(Ordering::SeqCst) > 0 && !writer.batch_lost()
    }

    /// End a turn at the writer: commit the batch, or leave it open for a waiting write to continue.
    pub(super) fn release(&self, mut guard: OwnedMutexGuard<Writer>) {
        if !self.is_continued(&guard) {
            let finished = self.commit_batch(&mut guard);
            drop(guard);
            finish_members(finished);
            return;
        }
        drop(guard);
        // The waiter may have given up between our check and the release.
        self.commit_orphaned();
    }

    /// [`WriterShared::release`] for a transaction that joined the batch. Where commits are slow, a batch that nobody
    /// waits to continue stays open a little longer if it is smaller than the last two were ([`LINGER_COMMITS`]), and the
    /// commit happens on another thread.
    fn release_finished(self: &Arc<Self>, mut guard: OwnedMutexGuard<Writer>) {
        let writer = &mut *guard;
        if writer.last_commit >= SLOW_COMMIT
            && writer.linger.skip == 0
            && self.waiting.load(Ordering::SeqCst) == 0
            && !writer.batch_lost()
            && let Some(batch) = &mut writer.batch
            && batch.members.len() < writer.linger.expected()
        {
            let wait = (writer.last_commit / LINGER_COMMITS).min(MAX_LINGER);
            let now = Instant::now();
            let first = batch.lingering.is_none();
            let until = batch.lingering.get_or_insert((now + wait, writer.linger.expected())).0;
            if now < until && (!first || self.committer.commit_at(until)) {
                #[cfg(test)]
                std::thread::sleep(writer.linger.pause);
                drop(guard);
                // (Whoever began to wait since continues the batch, or commits it when giving up.)
                if Instant::now() >= until {
                    // The thread may have come while this one still had the lock: it doesn't wait for it.
                    self.commit_lingering();
                }
                return;
            }
        }
        if guard.last_commit >= SLOW_COMMIT && !self.is_continued(&guard) {
            self.commit_elsewhere(guard);
        } else {
            self.release(guard);
        }
    }

    /// Commit the open batch on a thread of the pool ([`commit_pool`]), where the disk keeps none of the runtime's
    /// waiting, and let go of the lock there. Its members wait for their result anyway.
    ///
    /// It is also fairer to them. Of the callers that a thread of the runtime wakes, the last one waits in a slot that no
    /// other thread takes tasks from, until the task that woke it gives way: with 2 writers in a loop on a disk that
    /// syncs in 1.2 ms, each committing on the thread it ran on, one waited 86 ms for the other's 60 commits.
    fn commit_elsewhere(self: &Arc<Self>, mut guard: OwnedMutexGuard<Writer>) {
        let (shared, handed) = (self.clone(), self.committer.handed.add());
        // For `on_commit` hooks, as in [`Due`].
        let runtime = tokio::runtime::Handle::try_current().ok();
        commit_pool::run(Box::new(move || {
            let _runtime = runtime.as_ref().map(|r| r.enter());
            let finished = shared.commit_batch(&mut guard);
            drop(guard);
            // Before the callers hear of it, who may close the database and expect its file to be closed.
            drop(shared);
            drop(handed);
            finish_members(finished);
        }));
    }

    /// Commit the open batch if it was left open until now at most and nobody has continued it.
    fn commit_lingering(&self) {
        if self.waiting.load(Ordering::SeqCst) > 0 {
            return;
        }
        if let Ok(mut guard) = self.lock.clone().try_lock_owned()
            && guard.batch.as_ref().is_some_and(|b| b.lingering.is_some_and(|(until, _)| until <= Instant::now()))
        {
            let finished = self.commit_batch(&mut guard);
            drop(guard);
            finish_members(finished);
        }
    }

    /// Commit an open batch if nobody is waiting to continue it and the lock is free.
    fn commit_orphaned(&self) {
        if self.waiting.load(Ordering::SeqCst) > 0 {
            return;
        }
        if let Ok(mut guard) = self.lock.clone().try_lock_owned()
            && guard.batch.is_some()
        {
            let finished = self.commit_batch(&mut guard);
            drop(guard);
            finish_members(finished);
        }
    }

    /// Commit the open batch (if any): `_meta` gets the batch's last ts, then `COMMIT`; the members' write-log entries
    /// are appended in ts order, still under the lock (or held back, with the members: [`super::gate`]). The members' recorded responses ([`dedup`]) are written right
    /// before the `COMMIT`, as one row. On failure the whole batch rolls back and every member gets the error. Returns
    /// the members, for [`finish_members`] (after releasing the lock).
    pub(super) fn commit_batch(&self, writer: &mut Writer) -> Vec<Member> {
        let Some(mut batch) = writer.close_batch() else { return Vec::new() };
        writer.linger.record(batch.members.len(), batch.lingering.map(|(_, expected)| expected));
        let started = Instant::now();
        let committed = (|| -> anyhow::Result<dedup::Written> {
            // What follows would be written without the batch's writes: a recorded response for a mutation that
            // wasn't applied.
            anyhow::ensure!(!writer.batch_lost(), "{LOST}");
            if batch.ts != batch.begin_ts {
                storage::write_batch_meta(&writer.conn, batch.ts, batch.time, batch.last_creation_time)?;
            }
            let responses = writer.responses.write_pending(&writer.conn)?;
            storage::exec_cached(&writer.conn, "COMMIT")?;
            Ok(responses)
        })();
        match committed {
            Ok(responses) => {
                writer.last_commit = started.elapsed();
                #[cfg(test)]
                {
                    writer.last_commit = writer.last_commit.max(writer.pretended.at_least);
                    writer.pretended.commits += 1;
                }
                writer.responses.committed(responses);
                writer.committed_meta = Some((batch.ts, batch.time, batch.last_creation_time));
                for member in &mut batch.members {
                    self.journal.add_pending_bytes(member.journaled);
                    // Before the entries are published: a subscriber that reruns on them sees the hooks' effects
                    // (a migrated table strict again), as do the next writes. They're cheap and don't take the
                    // writer.
                    if member.result.is_ok() {
                        for hook in member.on_commit.drain(..) {
                            hook();
                        }
                    }
                }
                return self.gate.committed(batch.ts, batch.members);
            }
            Err(e) => {
                tracing::error!("commit failed: {e:#}");
                self.gate.commit_failed();
                writer.committed_meta = None;
                writer.responses.rolled_back();
                if !writer.conn.is_autocommit()
                    && let Err(e) = writer.conn.execute_batch("ROLLBACK")
                {
                    tracing::error!("rollback after a failed commit failed: {e}");
                }
                for member in &mut batch.members {
                    member.result = Err(Lost::Failed(format!("commit failed: {e:#}")));
                }
            }
        }
        batch.members
    }
}

/// Wake every member's caller with its result ([`WriterShared::commit_batch`] ran their `on_commit` hooks).
pub(super) fn finish_members(members: Vec<Member>) {
    for member in members {
        // The caller may be gone (its future dropped while waiting); its writes are committed regardless.
        let _ = member.done.send(member.result);
    }
}

/// The writer lock as held by one write transaction, with its savepoint. Dropped without [`WriterGuard::finish`]
/// (an error, a panic, the mutation future dropped), it rolls back to the savepoint, undoing only this transaction,
/// and releases the lock ([`WriterShared::release`]).
pub(crate) struct WriterGuard {
    pub(super) guard: Option<OwnedMutexGuard<Writer>>,
    pub(super) shared: Arc<WriterShared>,
    pub(super) undo: Undo,
    /// For [`WriterShared::record_duration`].
    pub(super) label: String,
    pub(super) began: Instant,
}

/// The error of a batch whose transaction SQLite ended ([`Writer::batch_lost`]).
const LOST: &str = "SQLite ended the transaction (a full disk or an I/O error does that): nothing of it was kept";

/// How a [`WriterGuard`] undoes its transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Undo {
    /// Finished (or nothing to undo).
    Nothing,
    /// `ROLLBACK TO` its savepoint: earlier mutations in the batch stay.
    Savepoint,
    /// It began the batch: `ROLLBACK` the SQLite transaction (and close the batch).
    Transaction,
}

impl std::ops::Deref for WriterGuard {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.writer().conn
    }
}

impl WriterGuard {
    pub(super) fn gate(&self) -> &Arc<super::gate::Gate> {
        &self.shared.gate
    }

    pub(super) fn writer(&self) -> &Writer {
        self.guard.as_ref().expect("held until dropped")
    }

    pub(super) fn writer_mut(&mut self) -> &mut Writer {
        self.guard.as_mut().expect("held until dropped")
    }

    /// Undo this transaction's writes (only them: earlier mutations in the batch stay).
    pub(super) fn rollback_savepoint(&mut self) {
        if self.undo != Undo::Nothing && self.writer().batch_lost() {
            self.gate().commit_failed();
        }
        match std::mem::replace(&mut self.undo, Undo::Nothing) {
            Undo::Nothing => {}
            Undo::Transaction => {
                let writer = self.writer_mut();
                writer.close_batch();
                writer.responses.rolled_back();
                // (Nothing to roll back if SQLite ended the transaction itself, unless a statement after that left
                // one open: `batch_guard`.)
                if !writer.conn.is_autocommit()
                    && let Err(e) = writer.conn.execute_batch("ROLLBACK")
                {
                    tracing::error!("rollback failed: {e}");
                }
            }
            Undo::Savepoint => {
                let undone = if self.writer().batch_lost() {
                    Err(anyhow::anyhow!("{LOST}"))
                } else {
                    storage::exec_cached(self, "ROLLBACK TO mutation")
                        .and_then(|()| storage::exec_cached(self, "RELEASE mutation"))
                };
                if let Err(e) = undone {
                    // The batch's transaction is gone or in an unknown state: roll all of it back (its members get
                    // the error).
                    tracing::error!("rollback to savepoint failed: {e:#}");
                    let writer = self.writer_mut();
                    let batch = writer.close_batch();
                    if !writer.conn.is_autocommit() {
                        let _ = writer.conn.execute_batch("ROLLBACK");
                    }
                    writer.responses.rolled_back();
                    if let Some(batch) = batch {
                        for mut member in batch.members {
                            member.result = Err(Lost::Failed(format!("rolled back: {e:#}")));
                            finish_members(vec![member]);
                        }
                    }
                }
            }
        }
    }

    /// Keep this transaction's writes: release the savepoint into the batch, add the member (and the responses to
    /// record, [`dedup`]), and release the lock. (One member, but for a replay of several commits:
    /// [`Database::replay_batch`](super::Database::replay_batch).)
    pub(super) fn finish(
        mut self,
        members: impl IntoIterator<Item = Member>,
        (ts, time, last_creation_time): (u64, f64, f64),
        responses: impl IntoIterator<Item = dedup::Record>,
    ) -> anyhow::Result<()> {
        // This transaction's writes are gone with the batch's (dropping `self` fails the batch).
        anyhow::ensure!(!self.writer().batch_lost(), "{LOST}");
        if self.undo == Undo::Savepoint {
            storage::exec_cached(&self, "RELEASE mutation")?;
        }
        self.undo = Undo::Nothing;
        let writer = self.writer_mut();
        let batch = writer.batch.as_mut().expect("a batch is open");
        for member in members {
            if member.entry.is_some() {
                batch.ts = ts;
                batch.time = time;
                batch.last_creation_time = last_creation_time;
            }
            batch.members.push(member);
        }
        for response in responses {
            writer.responses.add(response);
        }
        self.shared.record_duration(&self.label, self.began.elapsed());
        let guard = self.guard.take().expect("held until dropped");
        self.shared.release_finished(guard);
        Ok(())
    }
}

impl Drop for WriterGuard {
    fn drop(&mut self) {
        if self.guard.is_none() {
            return; // finished
        }
        self.rollback_savepoint();
        self.shared.record_duration(&self.label, self.began.elapsed());
        if let Some(guard) = self.guard.take() {
            self.shared.release(guard);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use crate::db::{Database, OpenOptions, WARN_DOC_BYTES};
    use crate::schema::TableDef;

    #[test]
    fn slow_mutations_are_reported_once_a_minute_unless_slower() {
        #[derive(Clone, Default)]
        struct Buf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), &[], &OpenOptions::default()).unwrap();
        let buf = Buf::default();
        let make = buf.clone();
        let subscriber = tracing_subscriber::fmt().with_writer(move || make.clone()).with_ansi(false).finish();
        tracing::subscriber::with_default(subscriber, || {
            db.writer.record_duration("app:slow", Duration::from_millis(150));
            db.writer.record_duration("app:slow", Duration::from_millis(250)); // within the minute: not again
            db.writer.record_duration("app:slow", Duration::from_millis(300)); // but twice as long as reported is
            db.writer.record_duration("app:slow", Duration::from_millis(500)); // (not twice 300)
            db.writer.record_duration("app:fast", Duration::from_millis(5));
            db.writer.record_duration("", Duration::from_millis(500)); // internal writes have no label
        });
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert_eq!(out.matches("held the database writer").count(), 2, "{out}");
        assert!(out.contains("app:slow") && out.contains("150 ms") && out.contains("300 ms"), "{out}");

        // Large documents: once an hour per table.
        let def = |name| TableDef {
            name,
            indexes: vec![],
            search_indexes: vec![],
            vector_indexes: vec![],
            ts: || "{ }".into(),
            validate: |_| Ok(()),
            shape: crate::shape::Shape::unknown,
            aggregates: vec![],
        };
        let dir = tempfile::tempdir().unwrap();
        let defs = [def("a"), def("b"), def("_scheduled_jobs")];
        let db = Database::open_with(dir.path(), &defs, &OpenOptions::default()).unwrap();
        let (a, b) = (db.catalog().table("a").unwrap(), db.catalog().table("b").unwrap());
        let jobs = db.catalog().table("_scheduled_jobs").unwrap();
        let buf = Buf::default();
        let make = buf.clone();
        let subscriber = tracing_subscriber::fmt().with_writer(move || make.clone()).with_ansi(false).finish();
        tracing::subscriber::with_default(subscriber, || {
            db.catalog().check_doc_len(a, WARN_DOC_BYTES);
            db.catalog().check_doc_len(a, WARN_DOC_BYTES + 1);
            db.catalog().check_doc_len(a, 10 * WARN_DOC_BYTES);
            db.catalog().check_doc_len(b, 2 * WARN_DOC_BYTES);
            db.catalog().check_doc_len(jobs, 2 * WARN_DOC_BYTES);
        });
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{out}");
        assert!(lines[0].contains(&format!("a {}-byte document", WARN_DOC_BYTES + 1)), "{out}");
        assert!(lines[1].contains("`b`") && lines[1].contains("Id<StoredFile>"), "{out}");
        // A system table filled from the app's calls gets advice about those calls.
        assert!(lines[2].contains("`_scheduled_jobs`") && lines[2].contains("arguments and results"), "{out}");
        assert!(!lines[2].contains("Id<StoredFile>"), "{out}");
    }
}
