//! The database: one writer connection, a pool of reader connections, the catalog and the write log.
//!
//! ## Concurrency model
//!
//! * **Writes** are serialized through a single read-write connection behind a `tokio::sync::Mutex`. A mutation holds
//!   the lock for its whole duration, so mutations are serializable without any conflict detection or retries. Its
//!   reads go through the same connection and therefore see its own writes.
//! * **Group commit.** Mutations that queue for the writer share one SQLite transaction (a *batch*): each runs in its
//!   own savepoint (rolled back alone if it fails), and whoever releases the lock commits the batch unless another
//!   write is already waiting to continue it (up to [`MAX_BATCH`] mutations, and for [`BATCH_AGE`] or longer where
//!   commits are slow, see [`BATCH_AGE_COMMITS`]), or is likely to come in a moment ([`LINGER_COMMITS`]). A mutation's caller
//!   gets its result only after the batch commits, and every mutation still gets its own ts; the commit, the `_meta`
//!   update and the page writes to the WAL are paid once per batch instead of once per mutation. A mutation known to
//!   be slow (over [`SLOW_WRITE`] lately, per path) commits the batch before it starts instead of joining it, so it
//!   doesn't hold the others' results back. Where commits are slow ([`SLOW_COMMIT`]), they happen on a thread of their
//!   own instead of one of the runtime's, which goes on with other requests. See [`WriterShared`].
//! * **Reads** use read-only connections. A [`Snapshot`] is a read transaction: `BEGIN` followed by a read of
//!   `_meta.ts`. The first read pins the WAL snapshot, and because the writer updates `_meta.ts` in the same transaction
//!   as the data, the value read is exactly the commit ts the snapshot reflects. One snapshot can serve several
//!   `QueryCtx` at once (each recording its own read set): the sync worker uses this to rerun many queries at one
//!   consistent ts.
//!
//! rusqlite connections are `Send` but not `Sync`, so each is wrapped in a `std::sync::Mutex` that is only ever held
//! for the duration of synchronous SQLite calls, never across an `.await`.

pub mod aggregate;
mod allocator;
mod batch_guard;
pub mod catalog;
pub mod checkpoint;
mod commit_pool;
pub mod dedup;
pub mod floats;
pub(crate) mod gate;
pub mod index_keys;
pub mod journal;
pub mod pagination;
pub mod patch;
pub mod query;
pub mod readset;
pub mod schema_check;
pub mod search;
pub mod storage;
mod txn;
mod writer;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use rusqlite::Connection;
use serde_json::{Map, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::db::catalog::{Catalog, TableInfo};
use crate::id::DocId;
use crate::schema::{CREATION_TIME_FIELD, ID_FIELD, TableDef};
use crate::writelog::WriteLog;

pub(crate) use txn::WriteState;
pub use txn::WriteTxn;
pub(crate) use writer::NotCommitted;
use writer::{CommitThread, Undo, Writer, WriterGuard, WriterShared, finish_members};

/// Default number of reader connections: one and a half per core (as `std::thread::available_parallelism`, which
/// follows container CPU limits, counts them; `rxferrix serve`'s runtime has a worker thread per core).
///
/// A query holds a reader for its whole run, so with as many slow queries running as there are readers, every other
/// query waits; and the SQLite calls run on the runtime's worker threads, so with far more readers than threads, a
/// saturated CPU leaves slow queries crawling (each `.await` puts them behind every runnable fast one). Measured with
/// `bench_readers` (integration tests, 2026-10-15) on 2, 4, 8 and 16 threads, half as many slow queries (tens of ms)
/// as threads running next to fast ones: 1.5 readers per thread kept both going (8 threads: 109k fast queries/s at
/// p50 0.3 ms and 148 slow/s), one per thread starved the fast ones once the slow ones took every reader (2.5k/s at
/// p50 13 ms with 6 readers on 8 threads, the fixed default before), and two per thread the slow ones (4/s). It also
/// matches what the subscription manager asks for (`sync::subscriptions`: a fast-lane runner per thread, plus half
/// as many slow-lane ones). Readers are opened when first needed.
pub fn default_readers() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    (cores + cores / 2).max(2)
}
/// Default [`OpenOptions::writer_cache_size`]: the page cache of the connection all writes go through (SQLite's own
/// default is 2 MB). Measured with `bench_indexes` and `bench_writes` (integration tests, 2026-10-15), 32 MiB made
/// inserts into a table with 32 indexes 48% faster, patches of all their fields 56%, and 10-insert mutations 10%,
/// and halved the p99 of read-then-insert mutations; one-insert mutations didn't change. 64 MiB gained nothing more,
/// and made inserts at random places of a 200k-document table 8% slower (32 MiB: 3%). Pages are only allocated as
/// they are used. Only the writer gets it: a reader's cache starts over whenever another connection has committed.
pub const DEFAULT_WRITER_CACHE_SIZE: u64 = 32 << 20;

/// Group commit: the most mutations one batch takes before it commits, even with more waiting. A bound on what one
/// commit holds; how long a batch stays open ([`BATCH_AGE`]) is what normally ends it.
///
/// It was 256 before: with more mutations queued than that (1024 writers of one-insert mutations, or sockets with
/// many calls in flight), batches filled in about a millisecond and the writer spent most of its time committing them
/// (`bench_writes`, 2026-11-24, btrfs with fsync, 1024 writers, medians of three runs: 46.4k mutations/s at p50 22 ms
/// and p99 27 ms with 256; 68.2k/s at p50 15 ms and p99 19 ms with this bound and [`BATCH_AGE_COMMITS`]; unchanged
/// at 64 and 256 writers).
pub const MAX_BATCH: usize = 4096;
/// Group commit: a batch older than this (since its first mutation began) commits at the next release, so the first
/// mutation's caller isn't kept waiting by a long queue. Longer where commits are slow: see [`BATCH_AGE_COMMITS`].
pub const BATCH_AGE: Duration = Duration::from_millis(4);
/// Group commit: a batch may stay open this many times as long as the last commit took, if that is longer than
/// [`BATCH_AGE`] (and up to [`MAX_BATCH_AGE`]). A commit has a cost that doesn't depend on the batch (the fsync, about
/// 3 ms on an encrypted btrfs NVMe SSD) and one per page written, which grows slower than the batch (mutations of
/// one batch often write the same pages): with a fixed 4 ms, a writer that always had a queue spent more time
/// committing than running mutations. With this, commits take about a fifth of its time where their cost is mostly
/// the fsync, and where commits are fast (no fsync, a fast disk) batches stay as short as before.
///
/// Measured with `bench_transfer` (2026-11-24, 64 sockets with 40 calls in flight each, btrfs with fsync; medians of
/// three runs): transfers between accounts picked uniformly went from 17.4k/s (batches of 230 open for 4 ms, then
/// 7 ms in the commit) to 28.1k/s (1800 open for 29 ms, 22 ms in the commit), with p50 latency from 135 to 66 ms and
/// p99 unchanged (16 later runs: 59 to 106 ms from run to run, 80 ms their median, at 26.9k/s); between a few hot accounts from 34.3k to 52.2k/s. A fixed 16 ms gave 23.7k and 50.1k/s, a fixed
/// 32 ms 27.9k and 45.8k/s, twice the last commit 27.9k and 43.0k/s. With a queue no longer than a batch (64 sockets
/// with one call in flight, `bench_writes` with up to 256 writers) nothing changes: those batches end when nobody is
/// waiting.
pub const BATCH_AGE_COMMITS: u32 = 4;
/// Group commit: the longest a batch stays open, however slow commits are. Like [`BATCH_AGE`], it is checked when a
/// mutation finishes: one that runs long keeps the batch open until it ends.
pub const MAX_BATCH_AGE: Duration = Duration::from_millis(32);
/// Group commit: commits that take at least this long are worth sparing: batches linger ([`LINGER_COMMITS`]). And worth
/// handing to another thread, which takes some 20 µs: one of the runtime's would wait for the disk instead of reading
/// what clients send.
pub const SLOW_COMMIT: Duration = Duration::from_micros(200);
/// Group commit: a batch that nobody is waiting to continue, but smaller than the last two were, stays open for the
/// last commit's time divided by this (at most [`MAX_LINGER`]), or until it is as large.
///
/// Callers that write again as soon as they are answered (an action's loop, jobs, sockets with calls queued) are all
/// woken by one commit. The first one back would find nobody waiting and commit alone, and the others would wait for
/// that commit and then for their own: two commits for each round. Measured with `bench_writes` and `bench_transfer`
/// (2026-12-30, medians of five runs, in memory with 1.2 ms added to each sync, as this machine's disk takes about that
/// but not steadily): 2 writers in a loop went from 750 mutations/s at p99 86 ms to 1,446/s at 1.5 ms (see also
/// [`WriterShared`]'s `commit_elsewhere`), 16 from 7,400/s at p99 3.4 ms to 9,426/s at 2.4 ms, 64 from 25.9k/s to 29.6k/s; sockets
/// with one call in flight 4% to 20% more (2 to 64 of them), and nothing changed for sockets with 40, or where commits
/// are fast.
///
/// For mutations that arrive at random times it is time lost, as few come in that moment: each time a batch lingered and
/// still held fewer than expected, twice as many commit at once before the next one lingers (up to 63). With that, p50
/// went from 2.00 to 1.99 ms and p99 from 2.72 to 2.86 ms at 3,000 a second (2.07 to 2.10 and 2.96 to 3.15 ms at 10,000).
/// Waiting with `yield_now` instead of on a thread of its own ([`CommitThread`](writer::CommitThread)) made that p99
/// 15 ms: tokio puts a task that yields behind everything its worker thread finds to do, other commits included.
pub const LINGER_COMMITS: u32 = 4;
/// Group commit: the longest a batch lingers ([`LINGER_COMMITS`]).
pub const MAX_LINGER: Duration = Duration::from_micros(500);
/// Group commit: a write transaction whose label (the mutation's path) has recently taken longer than this commits
/// the open batch before it starts, so the mutations already in the batch don't wait for it.
pub const SLOW_WRITE: Duration = Duration::from_micros(500);
/// A mutation holding the writer this long is logged as a warning (at most once a minute per path): every other write
/// waited for it.
pub const WARN_WRITE: Duration = Duration::from_millis(100);
/// An index key longer than this is logged as a warning (at most once an hour per index, and when an index is
/// backfilled): with the index id, the document id and the record header, its `index_entries` row nears the most of
/// a row a 4 KiB B-tree page holds (1002 bytes, SQLite's `maxLocal`), past which the rest goes to an overflow page of
/// its own. In `bench_index_key_length` (integration tests), that made scans of 100 entries 10x slower and lookups 2x.
pub const WARN_KEY_BYTES: usize = 960;
/// A document larger than this as JSON is logged as a warning when written (at most once an hour per table): see
/// `LARGE_DOC_ADVICE` in `catalog`.
pub const WARN_DOC_BYTES: usize = 64 << 10;

/// Fields drop in order: the HNSW thread is stopped (and its connection closed) first, the writer closes last, so
/// the read-write connection is the last one and checkpoints the WAL when the database is dropped.
pub struct Database {
    /// HNSW vector indexes (in-memory graphs following the write log).
    ann: search::ann::AnnIndexes,
    /// Checkpoints the WAL off the commit path; stopped before the writer closes.
    _checkpointer: checkpoint::Checkpointer,
    /// Commits the batches left open for a moment; stopped before the writer closes.
    _commit_thread: CommitThread,
    readers: Arc<ReaderPool>,
    catalog: Arc<Catalog>,
    write_log: Arc<WriteLog>,
    clock: Arc<Clock>,
    /// The change journal's switch (`journal`; on with `serve --replicate-to`).
    journal: Arc<journal::Journal>,
    writer: Arc<WriterShared>,
}

/// Waits for a database file to be closed ([`Database::closed`]).
pub(crate) struct Closed(pub(crate) tokio::sync::watch::Receiver<()>);

impl Closed {
    pub(crate) async fn wait(mut self) {
        while self.0.changed().await.is_ok() {}
    }
}

/// Options for [`Database::open_with`].
#[derive(Debug, Clone)]
pub struct OpenOptions {
    /// Number of reader connections.
    pub readers: usize,
    /// Skip validating existing documents against changed table types (see [`schema_check`]).
    pub skip_schema_check: bool,
    /// Journal every commit's document changes from the start ([`journal`]; replication).
    pub journal: bool,
    /// Wait for each commit to reach the disk (SQLite `synchronous = FULL`, the default) instead of only the OS
    /// (`NORMAL`: a process crash loses nothing, a power loss may lose the last commits). With group commit this is
    /// one fsync per batch of mutations.
    pub fsync_commits: bool,
    /// The most memory, in bytes, the writer connection's page cache may use ([`DEFAULT_WRITER_CACHE_SIZE`]).
    pub writer_cache_size: u64,
    /// The schema check already ran on this database file (a takeover checked its copy before swapping it in,
    /// `crate::ops::takeover`): skip it, and open these tables as *migrating*.
    pub prechecked: Option<Vec<String>>,
    /// A copy that is deleted again, never the only one of anything: nothing is synced to the disk (`fsync_commits`
    /// is then for nothing).
    pub scratch: bool,
}

impl Default for OpenOptions {
    fn default() -> Self {
        OpenOptions {
            readers: default_readers(),
            skip_schema_check: false,
            journal: false,
            fsync_commits: true,
            writer_cache_size: DEFAULT_WRITER_CACHE_SIZE,
            prechecked: None,
            scratch: false,
        }
    }
}

/// A journal entry is of a database whose tables have other numbers than this one's.
#[derive(Debug)]
pub(crate) struct OtherTables {
    ts: u64,
    number: u32,
    there: String,
    here: Option<String>,
}

impl std::fmt::Display for OtherTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let OtherTables { ts, number, there, here } = self;
        write!(f, "journal entry ts {ts}: table number {number} is `{there}` in the journal, but here ")?;
        match here {
            Some(here) => write!(f, "`{here}`"),
            None => write!(f, "there is none"),
        }
    }
}

impl std::error::Error for OtherTables {}

impl Database {
    /// Open `<dir>/data.db`, creating it if needed, and reconcile the catalog with `tables`.
    pub fn open(dir: &Path, tables: &[TableDef], readers: usize) -> anyhow::Result<Database> {
        Self::open_with(dir, tables, &OpenOptions { readers, ..Default::default() })
    }

    /// Like [`Database::open`]. Refuses to open if existing documents don't match changed table types, unless
    /// `options.skip_schema_check` (see [`schema_check`]).
    pub fn open_with(dir: &Path, tables: &[TableDef], options: &OpenOptions) -> anyhow::Result<Database> {
        Self::open_with_migrations(dir, tables, options, &[])
    }

    /// Like [`Database::open_with`], with the declared migrations as `(name, table)` pairs: a table whose documents
    /// don't match its type still opens while migrations for it are pending (not `done` in `_migrations`), as a
    /// *migrating* table ([`Catalog::is_migrating`]).
    pub fn open_with_migrations(
        dir: &Path,
        tables: &[TableDef],
        options: &OpenOptions,
        migrations: &[(String, String)],
    ) -> anyhow::Result<Database> {
        crate::ops::backup::create_private_dir_all(dir)
            .with_context(|| format!("creating data dir {}", dir.display()))?;
        check_sqlite_build();
        search::vector::register_extension();
        let path = dir.join("data.db");
        crate::ops::backup::create_private_file(&path).with_context(|| format!("creating {}", path.display()))?;
        let mut writer = storage::open_writer_as(&path, options.scratch)?;
        // A negative cache_size is in KiB.
        writer.pragma_update(
            None,
            "cache_size",
            -i64::try_from(options.writer_cache_size >> 10).unwrap_or(i64::MAX),
        )?;
        let responses = dedup::Index::open(&writer)?;
        writer.execute_batch(journal::DDL)?;
        let catalog = catalog::reconcile(&mut writer, tables)?;
        let migrating = match &options.prechecked {
            Some(migrating) => migrating.clone(),
            None => {
                let coverage = crate::migrations::coverage(&writer, &catalog, migrations)?;
                schema_check::run(&writer, &catalog, tables, options.skip_schema_check, &coverage)?
            }
        };
        for table in migrating {
            catalog.set_migrating(&table, true);
        }
        let ts = storage::read_meta_u64(&writer, storage::META_TS)?;
        let readers = options.readers.max(1);
        let write_log = Arc::new(WriteLog::new(ts));
        let ann = search::ann::AnnIndexes::open(dir, &catalog, write_log.clone());
        let journal = Arc::new(journal::Journal::default());
        journal.set_enabled(options.journal);
        if options.journal {
            // Rows a previous run didn't ship count towards the bound from the start.
            journal.set_pending_bytes(journal::stats(&writer)?.map(|s| s.3).unwrap_or(0));
        }
        // Only now: what precedes is some 120 commits in a new database (every table and index), and none needs to wait
        // for the disk by itself. Together they do, once: nothing may be answered or shipped that a power loss undoes.
        if options.fsync_commits && !options.scratch {
            writer.pragma_update(None, "synchronous", "FULL")?;
            let wal = dir.join("data.db-wal");
            if std::fs::metadata(&wal).is_ok_and(|m| m.len() > 0) {
                std::fs::OpenOptions::new().write(true).open(&wal)?.sync_all().context("syncing the database")?;
                crate::ops::backup::sync_dir(dir)?;
            }
        }
        let checkpointer = checkpoint::Checkpointer::start(&path)?;
        checkpoint::install_hook(&writer, checkpointer.signal());
        let batch_guard = Arc::new(batch_guard::BatchGuard::default());
        batch_guard::install(&writer, &batch_guard);
        let writer = Arc::new_cyclic(|shared| WriterShared {
            lock: Arc::new(tokio::sync::Mutex::new(Writer {
                conn: writer,
                batch: None,
                committed_meta: None,
                responses,
                last_commit: Duration::ZERO,
                linger: Default::default(),
                #[cfg(test)]
                pretended: Default::default(),
                checkpoint: checkpointer.signal().clone(),
                batch_guard,
                open: Default::default(),
            })),
            waiting: AtomicUsize::new(0),
            durations: Mutex::new(std::collections::HashMap::new()),
            journal: journal.clone(),
            sealed: std::sync::atomic::AtomicBool::new(false),
            following: std::sync::atomic::AtomicBool::new(false),
            gate: Arc::new(gate::Gate::new(write_log.clone())),
            committer: writer::Committer::new(shared),
            #[cfg(test)]
            pretend_quick: Default::default(),
        });
        Ok(Database {
            _commit_thread: CommitThread(writer.clone()),
            writer,
            journal,
            readers: Arc::new(ReaderPool {
                path,
                conns: Mutex::new(Vec::new()),
                permits: Arc::new(Semaphore::new(readers)),
                max: readers,
            }),
            catalog: Arc::new(catalog),
            write_log,
            clock: Arc::new(Clock::default()),
            ann,
            _checkpointer: checkpointer,
        })
    }

    /// Told when the database is closed, with everything that writes to its files. That is after the last handle on
    /// it is gone: dropping it takes a moment, on whichever thread does. SQLite deletes a WAL by its path when the last
    /// connection closes, so before that nothing else may be put there.
    pub(crate) async fn closed(&self) -> Closed {
        let guard = self.writer.lock().await;
        let closed = Closed(guard.open.subscribe());
        // (A batch may have been left open for us.)
        self.writer.release(guard);
        closed
    }

    /// The HNSW vector indexes ([`search::ann`]).
    pub fn ann(&self) -> &search::ann::AnnIndexes {
        &self.ann
    }

    /// The clock that write transactions (`MutationCtx::now`) and the scheduler read. Tests can move it forward.
    pub fn clock(&self) -> &Clock {
        &self.clock
    }

    /// The same clock, for services that outlive a borrow of the database (file storage's URL expiries).
    pub(crate) fn shared_clock(&self) -> Arc<Clock> {
        self.clock.clone()
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    pub fn write_log(&self) -> &Arc<WriteLog> {
        &self.write_log
    }

    /// Holds commits back until another server has them ([`gate`]).
    pub(crate) fn gate(&self) -> &gate::Gate {
        &self.writer.gate
    }

    pub(crate) fn shared_gate(&self) -> Arc<gate::Gate> {
        self.writer.gate.clone()
    }

    /// What was read at `ts` may be answered: it is published, or nothing waits to be, and it is the latest ([`gate`]).
    pub(crate) async fn settled(&self, ts: u64) -> anyhow::Result<()> {
        if !self.gate().is_shut() {
            return Ok(());
        }
        let mut failures = self.gate().failures();
        tokio::select! {
            biased;
            _ = failures.wait_for(|failed| *failed) => return Err(crate::error::Unconfirmed.into()),
            _ = self.write_log.wait_for(ts) => {}
        }
        self.gate().current().await
    }

    /// The same for what a transaction has read that was then rolled back: also what a batch wrote that hadn't committed
    /// yet.
    pub(crate) async fn all_settled(&self) -> anyhow::Result<()> {
        if !self.gate().is_shut() {
            return Ok(());
        }
        // One that does nothing is answered after everything before it.
        self.begin_write().await?.commit_with(|_, _| Ok(())).await.map(|_| ())
    }

    pub(crate) fn is_sealed(&self) -> bool {
        self.writer.sealed.load(Ordering::SeqCst)
    }

    /// Refuse every write from now on, once the ones in flight have committed: what a server does before it lets go
    /// of the data directory, so a background task can't commit after another process took over (`serve`,
    /// `crate::ops::takeover`). Returns the ts of the last commit.
    pub async fn seal(&self) -> anyhow::Result<u64> {
        let mut guard = self.writer.lock().await;
        self.writer.sealed.store(true, Ordering::SeqCst);
        let finished = self.writer.commit_batch(&mut guard);
        finish_members(finished);
        // (Still in a transaction if that commit and its rollback both failed: the ts read below would be one that
        // isn't committed.)
        let ts = (|| {
            if !guard.is_autocommit() {
                guard.execute_batch("ROLLBACK")?;
            }
            storage::read_meta_u64(&guard, storage::META_TS)
        })();
        self.writer.release(guard);
        ts
    }

    /// The change journal's switch and size ([`journal`]).
    pub fn journal(&self) -> &Arc<journal::Journal> {
        &self.journal
    }

    /// Run `f` on the writer connection in its own `BEGIN IMMEDIATE` transaction while holding the writer lock (so
    /// no mutation is in flight), committed if `f` succeeds. For bookkeeping outside the document model that must
    /// not race with commits (the replicator's trims and `_meta` keys, switching the journal). Doesn't bump the ts.
    pub(crate) async fn with_writer<R>(&self, f: impl FnOnce(&Connection) -> anyhow::Result<R>) -> anyhow::Result<R> {
        self.ensure_not_following()?;
        self.keep_books(f).await
    }

    /// The same, also while this database follows another one: for what isn't part of what it follows.
    pub(crate) async fn keep_books<R>(&self, f: impl FnOnce(&Connection) -> anyhow::Result<R>) -> anyhow::Result<R> {
        let mut guard = self.writer.lock().await;
        if self.writer.sealed.load(Ordering::SeqCst) {
            self.writer.release(guard);
            anyhow::bail!("the database is closed for writes (the server is shutting down)");
        }
        // A batch of mutations left for this holder to continue: commit it first.
        let finished = self.writer.commit_batch(&mut guard);
        finish_members(finished);
        if !guard.is_autocommit() {
            guard.execute_batch("ROLLBACK")?;
        }
        // `f` may write anything, the batch `_meta` values included.
        guard.committed_meta = None;
        guard.execute_batch("BEGIN IMMEDIATE")?;
        let result = match f(&guard) {
            Ok(r) => guard.execute_batch("COMMIT").map(|()| r).map_err(|e| {
                // A commit can fail and leave its transaction open: what `f` wrote must not be read below.
                if !guard.is_autocommit() {
                    let _ = guard.execute_batch("ROLLBACK");
                }
                e.into()
            }),
            Err(e) => {
                let _ = guard.execute_batch("ROLLBACK");
                Err(e)
            }
        };
        // `f` may have imported mutation responses ([`dedup::import`]). (Not read while a transaction is still open,
        // which takes a commit and its rollback both failing: the connection would show what isn't committed.)
        let writer = &mut *guard;
        let resynced = if writer.conn.is_autocommit() {
            writer.responses.resync(&writer.conn)
        } else {
            writer.responses.mark_stale();
            Err(anyhow::anyhow!("a transaction was left open on the writer connection"))
        };
        self.writer.release(guard);
        resynced.context("reloading the recorded mutation responses")?;
        result
    }

    /// Re-apply one journal entry ([`journal`]) as its own commit, with its ts and time: the documents are written
    /// through the write path (indexes, search and vector entries maintained, the write log appended), unvalidated.
    /// The database must be exactly at `entry.ts - 1`. For many entries, [`replay_batch`](Self::replay_batch) is faster.
    pub async fn replay(&self, entry: &journal::JournalEntry) -> anyhow::Result<u64> {
        self.replay_with(entry, false).await
    }

    /// Like [`replay`](Self::replay), but every document written must match its table's type (unless the table is
    /// migrating).
    pub async fn replay_checked(&self, entry: &journal::JournalEntry) -> anyhow::Result<u64> {
        self.replay_with(entry, true).await
    }

    async fn replay_with(&self, entry: &journal::JournalEntry, validate: bool) -> anyhow::Result<u64> {
        let changes = entry.parse_changes()?;
        let txn = self.begin_replay_or_write("").await?;
        txn.with_state(|s| self.apply_entry(s, entry, &changes, validate))?;
        let ts = txn.commit_with(|_, _| Ok(())).await?;
        anyhow::ensure!(ts == entry.ts, "replaying journal entry ts {} committed ts {ts}", entry.ts);
        Ok(ts)
    }

    /// [`replay`](Self::replay) for consecutive entries at once, in one SQLite commit, which is what
    /// point-in-time restores do (`crate::ops::replicate`). Each entry still gets its own ts, write-log entry and (when
    /// journaling) journal row, as if replayed alone, but readers go from the ts before `entries` to the last one's.
    /// All or nothing: an entry that can't be applied undoes the ones before it too. Returns the ts reached (the
    /// current one if `entries` is empty).
    ///
    /// It holds the writer, and the calling thread, until every entry is applied: the caller bounds `entries`.
    pub async fn replay_batch(&self, entries: &[journal::JournalEntry]) -> anyhow::Result<u64> {
        self.replay_batch_with(entries, Vec::new(), false).await
    }

    /// Like [`replay_batch`](Self::replay_batch), with the responses of the mutations that made these commits, which are
    /// recorded in the same transaction ([`dedup`]).
    pub(crate) async fn replay_batch_recording(
        &self,
        entries: &[journal::JournalEntry],
        responses: Vec<dedup::Record>,
    ) -> anyhow::Result<u64> {
        self.replay_batch_with(entries, responses, false).await
    }

    /// Like [`replay_batch`](Self::replay_batch), but every document written must match its table's type (unless the
    /// table is migrating): a takeover catching up on what the old server wrote after the copy
    /// (`crate::ops::takeover`).
    pub async fn replay_batch_checked(&self, entries: &[journal::JournalEntry]) -> anyhow::Result<u64> {
        self.replay_batch_with(entries, Vec::new(), true).await
    }

    async fn replay_batch_with(
        &self,
        entries: &[journal::JournalEntry],
        responses: Vec<dedup::Record>,
        validate: bool,
    ) -> anyhow::Result<u64> {
        if entries.is_empty() {
            // Not from the writer: it may be at a ts of the open group, which hasn't committed.
            return Ok(self.snapshot().await?.ts);
        }
        // Parsed before the writer is taken.
        let changes = entries.iter().map(|e| e.parse_changes()).collect::<anyhow::Result<Vec<_>>>()?;
        let txn = self.begin_replay_or_write("").await?;
        let mut commits = Vec::with_capacity(entries.len());
        txn.with_state(|s| {
            for (entry, changes) in entries.iter().zip(&changes) {
                self.apply_entry(s, entry, changes, validate)?;
                commits.push(s.end_commit()?);
            }
            Ok(())
        })?;
        txn.commit_replayed(commits, responses).await
    }

    /// Write the changes of `entry`, the commit after the one `s` is at.
    fn apply_entry(
        &self,
        s: &mut WriteState,
        entry: &journal::JournalEntry,
        changes: &[journal::Change],
        validate: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            s.prev_ts + 1 == entry.ts,
            "journal gap: the database is at ts {} but the next journal entry is ts {}",
            s.prev_ts,
            entry.ts
        );
        s.now = entry.time;
        s.force_ts_bump = true;
        for change in changes {
            let number = change.id.table_number();
            let table = self.catalog.table_by_number(number).filter(|table| table.name == change.table).cloned();
            let table = table.ok_or_else(|| OtherTables {
                ts: entry.ts,
                number,
                there: change.table.clone(),
                here: self.catalog.table_by_number(number).map(|table| table.name.clone()),
            })?;
            if validate
                && let (Some(doc), Some(def)) = (change.doc.as_ref(), table.def.as_ref())
                && !self.catalog.is_migrating(&table.name)
                && let Err(e) = (def.validate)(&Value::Object(doc.clone()))
            {
                anyhow::bail!(
                    "a `{}` document written at ts {} doesn't match the table's type: {e}",
                    table.name,
                    entry.ts
                );
            }
            s.apply_change(&table, change.id, change.doc.as_ref())?;
        }
        Ok(())
    }

    /// Commit nothing: a ts of its own, which followers get like any other. Returns it once it is published.
    pub(crate) async fn commit_nothing(&self) -> anyhow::Result<u64> {
        let txn = self.begin_write().await?;
        txn.with_state(|s| {
            s.force_ts_bump = true;
            Ok(())
        })?;
        txn.commit_with(|_, _| Ok(())).await
    }

    /// Open a read snapshot at the latest committed ts.
    pub async fn snapshot(&self) -> anyhow::Result<Arc<Snapshot>> {
        let permit = self.readers.permits.clone().acquire_owned().await?;
        self.open_snapshot(permit)
    }

    /// Like [`snapshot`](Self::snapshot), but `None` instead of waiting when every reader is busy.
    pub fn try_snapshot(&self) -> Option<anyhow::Result<Arc<Snapshot>>> {
        let permit = self.readers.permits.clone().try_acquire_owned().ok()?;
        Some(self.open_snapshot(permit))
    }

    /// Number of read-only connections (snapshots that can be open at once).
    pub fn readers(&self) -> usize {
        self.readers.max
    }

    fn open_snapshot(&self, permit: OwnedSemaphorePermit) -> anyhow::Result<Arc<Snapshot>> {
        let conn = match self.readers.conns.lock().unwrap().pop() {
            Some(c) => c,
            None => storage::open_reader(&self.readers.path)?,
        };
        // BEGIN is deferred: the snapshot is pinned by the first read, which is the ts read itself.
        let begun = (|| -> anyhow::Result<(u64, f64)> {
            storage::exec_cached(&conn, "BEGIN")?;
            let ts = storage::read_meta_u64(&conn, storage::META_TS)?;
            let time = storage::read_meta_f64(&conn, storage::META_TIME)?;
            Ok((ts, time))
        })();
        let (ts, time) = match begun {
            Ok(v) => v,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e);
            }
        };
        Ok(Arc::new(Snapshot { conn: Mutex::new(Some(conn)), pool: self.readers.clone(), ts, time, _permit: permit }))
    }

    /// Recompute every stored index from the documents and compare with `index_entries` (at one snapshot).
    /// Returns a description of each mismatch; empty means consistent. Meant for tests and offline checks.
    pub async fn verify_indexes(&self) -> anyhow::Result<Vec<String>> {
        let snapshot = self.snapshot().await?;
        let catalog = self.catalog.clone();
        snapshot.with_conn(|conn| {
            let mut problems = Vec::new();
            for table in catalog.tables() {
                for index in table.stored_indexes() {
                    // One pass over the documents per index: the expected keys are held, the documents aren't.
                    let mut expected: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
                    storage::for_each_document(conn, table.number, |id, json| {
                        let doc: Value = serde_json::from_str(json)?;
                        let obj = doc.as_object().context("document is not an object")?;
                        expected.push((index.key(obj, &id), Some(id.to_vec())));
                        Ok(())
                    })?;
                    expected.sort();
                    // The id of the document each entry's rid names (none if it names none).
                    let mut stmt = conn.prepare(
                        "SELECT e.key, d.id FROM index_entries e LEFT JOIN documents d ON d.rid = e.rid
                         WHERE e.index_id = ?1 ORDER BY e.key",
                    )?;
                    let actual: Vec<(Vec<u8>, Option<Vec<u8>>)> =
                        stmt.query_map([index.id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?;
                    if actual != expected {
                        problems.push(format!(
                            "table `{}` index `{}`: expected {} entries, found {} (or contents differ)",
                            table.name,
                            index.name,
                            expected.len(),
                            actual.len()
                        ));
                    }
                }
            }
            // Entries pointing at indexes that no longer exist.
            let orphans: i64 = conn.query_row(
                "SELECT COUNT(*) FROM index_entries WHERE index_id NOT IN (SELECT index_id FROM _indexes)",
                [],
                |r| r.get(0),
            )?;
            if orphans > 0 {
                problems.push(format!("{orphans} index entries belong to no index"));
            }
            problems.extend(search::verify(conn, &catalog)?);
            problems.extend(aggregate::verify(conn, &catalog.tables().cloned().collect::<Vec<_>>())?);
            problems.extend(self.ann.verify(conn, snapshot.ts)?);
            Ok(problems)
        })
    }

    /// Have commits count as slow, if `at_least` says so, and writes as quick. Returns how many commits there were so far.
    #[cfg(test)]
    pub(crate) async fn pretend_commits_take(&self, at_least: Duration) -> u64 {
        let mut writer = self.writer.lock().await;
        self.writer.pretend_quick.store(true, Ordering::Relaxed);
        writer.pretended.at_least = at_least;
        writer.last_commit = at_least;
        let commits = writer.pretended.commits;
        self.writer.release(writer);
        commits
    }

    /// How long a mutation has lately held the writer, by its path; `None` if it hasn't run yet.
    pub(crate) fn expected_write(&self, path: &str) -> Option<Duration> {
        self.writer.expected(path)
    }

    /// Lock the writer and begin a write transaction: a savepoint in the open batch, or in a new one (group commit).
    pub async fn begin_write(&self) -> anyhow::Result<Arc<WriteTxn>> {
        self.begin_write_as("").await
    }

    /// [`Database::begin_write`] for a mutation: `label` (its path) keys how long its transactions take, so a slow
    /// one commits the open batch first instead of joining it ([`SLOW_WRITE`]).
    pub async fn begin_write_as(&self, label: &str) -> anyhow::Result<Arc<WriteTxn>> {
        self.ensure_not_following()?;
        self.begin_replay_or_write(label).await
    }

    /// Refuse every write but replayed commits from now on: this database follows another one (`crate::ops::follow`).
    pub(crate) fn set_following(&self) {
        self.writer.following.store(true, Ordering::SeqCst);
    }

    fn ensure_not_following(&self) -> anyhow::Result<()> {
        if self.writer.following.load(Ordering::SeqCst) {
            return Err(crate::UserError::new("read_only", "This server is a read-only follower").into());
        }
        Ok(())
    }

    async fn begin_replay_or_write(&self, label: &str) -> anyhow::Result<Arc<WriteTxn>> {
        let guard = self.writer.lock().await;
        if self.writer.sealed.load(Ordering::SeqCst) {
            self.writer.release(guard);
            anyhow::bail!("the database is closed for writes (the server is shutting down)");
        }
        let mut conn = WriterGuard {
            guard: Some(guard),
            shared: self.writer.clone(),
            undo: Undo::Nothing,
            label: label.to_string(),
            began: Instant::now(),
        };
        // (A batch that lost its transaction isn't left open for a waiter, see `release`; checked here all the same,
        // since joining one would begin a transaction of this write's own.)
        if conn.writer().batch.is_some()
            && (self.writer.expected(label).is_some_and(|e| e > SLOW_WRITE) || conn.writer().batch_lost())
        {
            let finished = self.writer.commit_batch(conn.writer_mut());
            finish_members(finished);
        }
        if conn.writer().batch.is_none() {
            if conn.writer().responses.is_stale() {
                // Not before the recorded responses are known again: a repeat would run a second time.
                let writer = conn.writer_mut();
                if !writer.conn.is_autocommit() {
                    writer.conn.execute_batch("ROLLBACK")?;
                }
                writer.responses.resync(&writer.conn).context("loading the recorded mutation responses")?;
            }
            let batch = conn.writer().begin_batch().inspect_err(|_| self.gate().commit_failed())?;
            conn.writer_mut().open_batch(batch);
            // Nothing else is in the batch yet: undoing this transaction is rolling back the whole SQLite transaction,
            // which spares the savepoint's two statements when there is no queue to batch with.
            conn.undo = Undo::Transaction;
        } else {
            storage::exec_cached(&conn, "SAVEPOINT mutation")?;
            conn.undo = Undo::Savepoint;
        }
        // Timed from here: committing the batch before it (above), beginning a new one and finishing a checkpoint
        // are not this transaction's work, and counting them would make a fast mutation look slow (and the rule
        // above commit every batch before it, which, timed in, would keep it looking slow).
        conn.began = Instant::now();
        let batch = conn.writer().batch.as_ref().expect("a batch is open");
        let (prev_ts, last_time, last_creation_time) = (batch.ts, batch.time, batch.last_creation_time);
        let now = self.clock.now_ms().max(last_time);
        let state = WriteState {
            conn,
            prev_ts,
            now,
            last_creation_time,
            writes: Vec::new(),
            catalog: self.catalog.clone(),
            // Decided here, under the writer lock (the switch only changes under it): all or nothing per transaction.
            journal: self.journal.is_enabled().then(journal::Changes::default),
            force_ts_bump: false,
            rewrites: false,
            half_written: false,
            recent: Default::default(),
        };
        Ok(Arc::new(WriteTxn {
            state: Mutex::new(Some(state)),
            catalog: self.catalog.clone(),
            on_commit: Mutex::new(Vec::new()),
            on_published: Mutex::new(Vec::new()),
            deadline: Mutex::new(None),
        }))
    }
}

/// Warns once if this build of SQLite keeps reader connections from running in parallel.
///
/// Two global mutexes in SQLite serialize reader connections that run on different threads: the memory statistics
/// (`SQLITE_CONFIG_MEMSTATUS`, taken on every allocation) and, when SQLite is built with
/// `SQLITE_ENABLE_MEMORY_MANAGEMENT` (rusqlite's bundled build defined it up to libsqlite3-sys 0.38), the page cache
/// that all connections then share. With both, N readers ran no faster than one. [`allocator`] turns the statistics off
/// (the workspace also builds SQLite with `SQLITE_DEFAULT_MEMSTATUS=0`); the shared page cache can only be avoided at
/// build time, so its presence is logged (see `.cargo/config.toml`, which `rxferrix new` gives every app).
fn check_sqlite_build() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: a NUL-terminated string literal.
        let shared_cache = unsafe { rusqlite::ffi::sqlite3_compileoption_used(c"ENABLE_MEMORY_MANAGEMENT".as_ptr()) };
        if shared_cache != 0 {
            tracing::warn!(
                "SQLite was built with SQLITE_ENABLE_MEMORY_MANAGEMENT: its reader connections share one page cache behind \
                 a global mutex, so queries won't run faster in parallel. Build with \
                 LIBSQLITE3_FLAGS=\"-USQLITE_ENABLE_MEMORY_MANAGEMENT -DSQLITE_DEFAULT_MEMSTATUS=0 -DHAVE_FDATASYNC=1\": \
                 apps created with `rxferrix new` set it in their .cargo/config.toml; copy that file into this app's \
                 directory."
            );
        }
    });
}

/// The wall clock plus an offset that only ever grows. The offset is 0 in production; tests advance it
/// (`TestApp::advance_time`) to make scheduled jobs and crons due without waiting.
#[derive(Debug, Default)]
pub struct Clock {
    offset_ms: std::sync::atomic::AtomicU64,
}

impl Clock {
    /// Milliseconds since the epoch, as seen by mutations and the scheduler.
    pub fn now_ms(&self) -> f64 {
        wall_clock_ms() + self.offset().as_secs_f64() * 1000.0
    }

    /// Move this clock forward by `by`.
    pub fn advance(&self, by: std::time::Duration) {
        self.offset_ms.fetch_add(by.as_millis() as u64, std::sync::atomic::Ordering::SeqCst);
    }

    /// How far this clock is ahead of the wall clock.
    pub fn offset(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.offset_ms.load(std::sync::atomic::Ordering::SeqCst))
    }
}

pub fn wall_clock_ms() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64() * 1000.0).unwrap_or(0.0)
}

/// How far past the clock an imported `_creationTime` may be.
const IMPORTED_CREATION_TIME_AHEAD_MS: f64 = 86_400_000.0;

/// Refuse an imported `_creationTime` that isn't a finite number at most a day past the clock (`ops::export`). Every
/// insert gets a creation time strictly after the latest one, which an import raises and the database stores: one of
/// `f64::MAX` left no greater number, so every later insert in every table failed, for good; one far in the future
/// would put every later document there. A day leaves room for a source whose clock was ahead.
pub(crate) fn check_imported_creation_time(t: f64) -> anyhow::Result<()> {
    anyhow::ensure!(t.is_finite(), "`_creationTime` must be a finite number");
    let latest = wall_clock_ms() + IMPORTED_CREATION_TIME_AHEAD_MS;
    anyhow::ensure!(t <= latest, "`_creationTime` {t} is in the future (more than a day past the server's clock)");
    Ok(())
}

struct ReaderPool {
    path: PathBuf,
    conns: Mutex<Vec<Connection>>,
    permits: Arc<Semaphore>,
    max: usize,
}

/// A consistent read-only view of the database at commit `ts`. Ends the read transaction when dropped.
pub struct Snapshot {
    conn: Mutex<Option<Connection>>,
    pool: Arc<ReaderPool>,
    /// The commit ts this snapshot reflects.
    pub ts: u64,
    /// Wall-clock ms of that commit (0 before the first commit).
    pub time: f64,
    _permit: OwnedSemaphorePermit,
}

impl Snapshot {
    pub(crate) fn with_conn<R>(&self, f: impl FnOnce(&Connection) -> anyhow::Result<R>) -> anyhow::Result<R> {
        let guard = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let conn = guard.as_ref().context("snapshot already closed")?;
        f(conn)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let conn = self.conn.get_mut().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(conn) = conn {
            // Ending the read transaction releases the WAL snapshot so checkpoints can progress.
            if storage::exec_cached(&conn, "COMMIT").is_ok() || conn.is_autocommit() {
                self.pool.conns.lock().unwrap_or_else(|e| e.into_inner()).push(conn);
            }
            // Otherwise the connection is in an unknown state: drop it; the pool opens a new one on demand.
        }
    }
}

/// When a function's database calls stop working: the mutation or query timeout. `tokio::time::timeout` alone can't
/// enforce it, since database calls never suspend (they run on the connection right away): a handler that only
/// awaits `ctx.db` would never give the timer a chance to fire. So every database call checks the deadline, and the
/// runtime checks it again after the handler, in case the handler ignored the error and went on, or its last call
/// ended past the deadline.
pub(crate) struct Deadline {
    /// `None`: a timeout too long to represent, i.e. none.
    at: Option<Instant>,
    error: fn(&str, Duration) -> anyhow::Error,
    path: String,
    timeout: Duration,
    passed: std::sync::atomic::AtomicBool,
}

impl Deadline {
    /// `timeout` from now; `error(path, timeout)` is what database calls fail with after it.
    pub(crate) fn new(path: &str, timeout: Duration, error: fn(&str, Duration) -> anyhow::Error) -> Arc<Deadline> {
        Arc::new(Deadline {
            at: Instant::now().checked_add(timeout),
            error,
            path: path.to_string(),
            timeout,
            passed: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The timeout error once the deadline has passed.
    pub(crate) fn check(&self) -> anyhow::Result<()> {
        if self.passed.load(Ordering::Relaxed) || self.at.is_some_and(|at| Instant::now() >= at) {
            self.passed.store(true, Ordering::Relaxed);
            return Err(self.error());
        }
        Ok(())
    }

    pub(crate) fn error(&self) -> anyhow::Error {
        (self.error)(&self.path, self.timeout)
    }
}

/// Ids carry their table number; using one with the wrong table is an error rather than a silent miss. Callers have
/// checked the id already (`QueryDb::check_id`, or the table comes from the id), so a mismatch here is a bug: an
/// internal error, not the caller's `invalid_id`.
pub(crate) fn check_table(table: &TableInfo, id: DocId) -> anyhow::Result<()> {
    if id.table_number() != table.number {
        bail!(
            "id {id} belongs to table number {}, not to table `{}` (number {})",
            id.table_number(),
            table.name,
            table.number
        );
    }
    Ok(())
}

/// The user error for an id that names another table, or no table: bad input from the caller (an `Id<T>` argument
/// is checked for its format only, CONTRACT.md §1.1), so a 400 with the code `invalid_id` rather than a server error.
/// `data` is `{ "id": .., "table": <the table it was used with, or null> }`.
pub(crate) fn invalid_id(id: &str, table: Option<&str>, message: String) -> anyhow::Error {
    crate::UserError::new("invalid_id", message).with_data(serde_json::json!({ "id": id, "table": table })).into()
}

fn reject_system_fields(fields: &Map<String, Value>) -> anyhow::Result<()> {
    for sys in [ID_FIELD, CREATION_TIME_FIELD] {
        if fields.contains_key(sys) {
            bail!("system field `{sys}` cannot be written");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A database whose `documents` table an earlier version created `WITHOUT ROWID` opens with its documents and
    /// indexes intact, and takes writes.
    #[tokio::test]
    async fn a_database_from_before_the_rowid_documents_table_opens() {
        use crate::db::query::{MutationDb, QueryDb, Source};
        use crate::schema::IndexDef;
        let def = TableDef {
            name: "notes",
            indexes: vec![IndexDef { name: "by_n", fields: vec!["n"] }],
            search_indexes: vec![],
            vector_indexes: vec![],
            ts: || "{ }".into(),
            validate: |_| Ok(()),
            shape: crate::shape::Shape::unknown,
            aggregates: vec![],
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), std::slice::from_ref(&def), 1).unwrap();
        let txn = db.begin_write().await.unwrap();
        for n in 0..40 {
            let body = if n % 10 == 0 { "z".repeat(100_000) } else { format!("note {n}") };
            MutationDb::new(txn.clone())
                .insert_raw("notes", serde_json::json!({ "n": 40 - n, "body": body }))
                .await
                .unwrap();
        }
        txn.commit_with(|_, _| Ok(())).await.unwrap();
        drop(db);

        // The tables as earlier versions created them, with the same rows.
        let conn = Connection::open(dir.path().join("data.db")).unwrap();
        conn.execute_batch(
            "CREATE TEMP TABLE copy AS SELECT id, table_number, json, ts FROM documents;
             CREATE TEMP TABLE entries AS
                 SELECT e.index_id, e.key, d.id FROM index_entries e JOIN documents d ON d.rid = e.rid;
             DROP TABLE documents;
             DROP TABLE index_entries;
             CREATE TABLE documents (id BLOB PRIMARY KEY, table_number INTEGER NOT NULL, json TEXT NOT NULL, ts INTEGER NOT NULL) WITHOUT ROWID;
             CREATE INDEX documents_by_table ON documents (table_number);
             CREATE TABLE index_entries (index_id INTEGER NOT NULL, key BLOB NOT NULL, doc_id BLOB NOT NULL, PRIMARY KEY (index_id, key)) WITHOUT ROWID;
             INSERT INTO documents SELECT * FROM copy;
             INSERT INTO index_entries SELECT * FROM entries;",
        )
        .unwrap();
        drop(conn);

        let db = Database::open(dir.path(), std::slice::from_ref(&def), 1).unwrap();
        assert!(db.verify_indexes().await.unwrap().is_empty());
        let query = QueryDb::new(Source::Snapshot(db.snapshot().await.unwrap()), db.catalog().clone());
        let ns: Vec<i64> = query
            .query_table("notes")
            .with_index("by_n", |r| r.gte("n", 31.into()))
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|d| d["n"].as_i64().unwrap())
            .collect();
        assert_eq!(ns, (31..=40).collect::<Vec<_>>());
        let first = query.query_table("notes").first().await.unwrap().unwrap();
        assert_eq!(first["body"].as_str().unwrap().len(), 100_000);
        drop(query);
        let txn = db.begin_write().await.unwrap();
        let id = first["_id"].as_str().unwrap();
        MutationDb::new(txn.clone()).patch_raw(id, serde_json::json!({ "n": 100, "body": "small now" })).await.unwrap();
        MutationDb::new(txn.clone()).insert_raw("notes", serde_json::json!({ "n": 0, "body": "new" })).await.unwrap();
        txn.commit_with(|_, _| Ok(())).await.unwrap();
        assert!(db.verify_indexes().await.unwrap().is_empty());
        let query = QueryDb::new(Source::Snapshot(db.snapshot().await.unwrap()), db.catalog().clone());
        assert_eq!(query.count("notes").await.unwrap(), 41);
    }

    #[tokio::test]
    async fn batches_see_meta_written_outside_them() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), &[], &OpenOptions::default()).unwrap();
        // A write transaction without writes commits at the current ts; this one also leaves the writer's copy set.
        assert_eq!(db.begin_write().await.unwrap().commit_with(|_, _| Ok(())).await.unwrap(), 0);
        db.with_writer(|c| storage::write_meta(c, storage::META_TS, 41i64.into())).await.unwrap();
        assert_eq!(db.begin_write().await.unwrap().commit_with(|_, _| Ok(())).await.unwrap(), 41);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_wal_is_checkpointed_off_the_commit_path() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), &[], &OpenOptions::default()).unwrap();
        let autocheckpoint: i64 =
            db.with_writer(|c| Ok(c.query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))?)).await.unwrap();
        assert_eq!(autocheckpoint, 0, "the writer never checkpoints itself");
        // ~3 pages per commit: the WAL passes the hook's threshold several times.
        for i in 0..600i64 {
            // Different all through each time, so all of its overflow pages are rewritten.
            let pad = format!("{i:08}").repeat(1_000);
            db.with_writer(|c| {
                storage::write_meta(c, "pad", pad.into())?;
                storage::write_meta(c, "probe", i.into())
            })
            .await
            .unwrap();
        }
        // Nothing checkpoints on the commit path, so only the background thread can have moved commits into the main
        // file: read a copy of it alone (without the WAL).
        let copy = tempfile::tempdir().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            // A copy taken while the checkpoint thread writes can be torn: then it just doesn't count yet.
            std::fs::copy(dir.path().join("data.db"), copy.path().join("main.db")).unwrap();
            let in_main = Connection::open(copy.path().join("main.db"))
                .map_or(0, |main| storage::read_meta_u64(&main, "probe").unwrap_or(0));
            if in_main >= 300 {
                break;
            }
            assert!(Instant::now() < deadline, "the main file has only commits up to probe = {in_main}");
            std::thread::sleep(Duration::from_millis(20));
        }
        let wal = std::fs::metadata(dir.path().join("data.db-wal")).map_or(0, |m| m.len());
        assert!(wal <= 2 * 1000 * 4096 + 64 * 1024, "the WAL grew to {wal} bytes");
        // Closing still checkpoints and removes the WAL (the writer closes last), and the data is all there.
        drop(db);
        assert!(!dir.path().join("data.db-wal").exists(), "WAL left behind");
        let db = Database::open_with(dir.path(), &[], &OpenOptions::default()).unwrap();
        let v = db.with_writer(|c| storage::read_meta_u64(c, "probe")).await.unwrap();
        assert_eq!(v, 599);
    }

    /// Whoever puts another file in its place waits for that ([`Database::closed`]).
    #[tokio::test(flavor = "multi_thread")]
    async fn it_is_told_when_the_files_are_closed() {
        let dir = tempfile::tempdir().unwrap();
        let left = |file: &str| dir.path().join(format!("{file}-wal")).exists();
        for _ in 0..20 {
            let db = Arc::new(Database::open_with(dir.path(), &[], &OpenOptions::default()).unwrap());
            let logs = crate::exec_log::Logs::open(&dir.path().join("aux.db"), Default::default()).unwrap();
            db.with_writer(|c| storage::write_meta(c, "probe", 1i64.into())).await.unwrap();
            assert!(left("data.db") && left("aux.db"));
            let (data, log) = (db.closed().await, logs.closed());
            // The last handle is dropped elsewhere.
            let (other, weak) = (db.clone(), Arc::downgrade(&db));
            drop((db, logs));
            let closing = tokio::task::spawn_blocking(move || drop(other));
            data.wait().await;
            assert!(weak.upgrade().is_none() && !left("data.db"));
            log.wait().await;
            assert!(!left("aux.db"));
            closing.await.unwrap();
        }
    }

    #[tokio::test]
    async fn fsync_commits_sets_synchronous_full() {
        for (fsync, expected) in [(false, 1), (true, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let options = OpenOptions { fsync_commits: fsync, ..Default::default() };
            let db = Database::open_with(dir.path(), &[], &options).unwrap();
            // 1 = NORMAL, 2 = FULL.
            let level = |c: &Connection| Ok(c.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?);
            let level = db.with_writer(level).await.unwrap();
            assert_eq!(level, expected, "fsync_commits = {fsync}");
        }
    }

    #[tokio::test]
    async fn writer_cache_size_sets_the_writers_cache() {
        for (size, expected_kib) in [(DEFAULT_WRITER_CACHE_SIZE, 32 << 10), (100 << 20, 100 << 10)] {
            let dir = tempfile::tempdir().unwrap();
            let options = OpenOptions { writer_cache_size: size, ..Default::default() };
            let db = Database::open_with(dir.path(), &[], &options).unwrap();
            let cache = |c: &Connection| Ok(c.query_row("PRAGMA cache_size", [], |r| r.get::<_, i64>(0))?);
            assert_eq!(db.with_writer(cache).await.unwrap(), -expected_kib);
        }
    }

    /// A database with a table `t` and a raw table `u` whose key 1 is taken: inserting it again with `OR ROLLBACK`
    /// makes SQLite end the open transaction by itself, as it does on a full disk or an I/O error
    /// ([`lose_transaction`]).
    async fn lossy(journal: bool) -> (tempfile::TempDir, Arc<Database>) {
        let def = crate::schema::TableDef {
            name: "t",
            indexes: vec![],
            search_indexes: vec![],
            vector_indexes: vec![],
            ts: || "{ }".into(),
            validate: |_| Ok(()),
            shape: crate::shape::Shape::unknown,
            aggregates: vec![],
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), &[def], &OpenOptions { journal, ..Default::default() }).unwrap();
        db.with_writer(|c| Ok(c.execute_batch("CREATE TABLE u (k PRIMARY KEY); INSERT INTO u VALUES (1);")?))
            .await
            .unwrap();
        // Batches stay open for a waiting write as long as they may, so the tests' writes share one.
        db.writer.lock.lock().await.last_commit = MAX_BATCH_AGE;
        (dir, Arc::new(db))
    }

    fn lose_transaction(txn: &WriteTxn) {
        let lost = txn.with_state(|s| Ok(s.conn().execute("INSERT OR ROLLBACK INTO u VALUES (1)", [])?));
        assert!(lost.is_err());
        assert!(txn.with_state(|s| Ok(s.conn().is_autocommit())).unwrap(), "SQLite ended the transaction");
    }

    async fn insert(txn: &Arc<WriteTxn>) -> crate::Result<String> {
        query::MutationDb::new(txn.clone()).insert_raw("t", serde_json::json!({})).await
    }

    fn key(request_id: u64) -> dedup::IdempotencyKey {
        dedup::IdempotencyKey { session_id: "s".into(), request_id }
    }

    /// What is durable, as another connection sees it: documents, journal rows, rows of `u`, the `_meta` ts.
    fn durable(dir: &Path) -> (i64, i64, i64, u64) {
        let conn = Connection::open(dir.join("data.db")).unwrap();
        let count = |table: &str| conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)).unwrap();
        let ts = storage::read_meta_u64(&conn, storage::META_TS).unwrap();
        (count("documents"), count("_journal"), count("u"), ts)
    }

    async fn recorded(db: &Database, request_id: u64) -> bool {
        let txn = db.begin_write().await.unwrap();
        let response = txn.with_state(|s| s.recorded_response(&key(request_id))).unwrap();
        txn.rollback();
        response.is_some()
    }

    async fn wait_for_a_waiter(db: &Database) {
        while db.writer.waiting.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }

    /// One more document, journal row and ts than `before`.
    fn one_more((documents, journal, raw, ts): (i64, i64, i64, u64), journaled: bool) -> (i64, i64, i64, u64) {
        (documents + 1, journal + journaled as i64, raw, ts + 1)
    }

    #[tokio::test]
    async fn a_mutation_that_goes_on_after_sqlite_ended_its_transaction_keeps_nothing() {
        let (dir, db) = lossy(true).await;
        let before = durable(dir.path());
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        lose_transaction(&txn);
        // It doesn't stop at the error: a document, a statement of its own (as the file storage runs them), a commit.
        let _ = insert(&txn).await;
        let _ = txn.with_state(|s| Ok(s.conn().execute("INSERT INTO u VALUES (2)", [])?));
        let _ = insert(&txn).await;
        let committed = txn.commit_recording(Some(&key(1)), &serde_json::json!("done")).await;
        assert!(committed.is_err(), "told that it committed: {committed:?}");
        assert_eq!(durable(dir.path()), before);
        assert!(!recorded(&db, 1).await);
        // The next one is on its own, at the next ts.
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        assert_eq!(txn.commit_recording(Some(&key(2)), &serde_json::json!("done")).await.unwrap(), before.3 + 1);
        assert_eq!(durable(dir.path()), one_more(before, true));
        assert!(recorded(&db, 2).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_mutation_does_not_continue_a_batch_sqlite_ended() {
        // Without the journal, the first one runs no statement after losing the transaction.
        let (dir, db) = lossy(false).await;
        let before = durable(dir.path());
        let first = db.begin_write().await.unwrap();
        insert(&first).await.unwrap();
        let second = tokio::spawn({
            let db = db.clone();
            async move {
                // Under a label of its own: a write expected to be slow commits the open batch before it begins.
                let txn = db.begin_write_as("second").await?;
                insert(&txn).await?;
                txn.commit_recording(Some(&key(2)), &serde_json::json!("second")).await
            }
        });
        wait_for_a_waiter(&db).await;
        lose_transaction(&first);
        let first = first.commit_recording(Some(&key(1)), &serde_json::json!("first")).await;
        let second = second.await.unwrap();
        assert!(first.is_err(), "told that it committed: {first:?}");
        assert!(!recorded(&db, 1).await);
        // The second is told it committed exactly when its writes are there; and they are, in a batch of its own.
        let expected = if second.is_ok() { one_more(before, false) } else { before };
        assert_eq!(durable(dir.path()), expected, "{second:?}");
        assert_eq!(recorded(&db, 2).await, second.is_ok());
        assert_eq!(second.ok(), Some(before.3 + 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_joined_mutation_that_loses_the_transaction_fails_its_batch() {
        let (dir, db) = lossy(true).await;
        let before = durable(dir.path());
        let first = db.begin_write().await.unwrap();
        insert(&first).await.unwrap();
        let second = tokio::spawn({
            let db = db.clone();
            async move { db.begin_write_as("second").await.unwrap() }
        });
        wait_for_a_waiter(&db).await;
        let first =
            tokio::spawn(async move { first.commit_recording(Some(&key(1)), &serde_json::json!("first")).await });
        let second = second.await.unwrap();
        // (On a machine too slow for that, the first one's batch committed before the second began.)
        let joined = second.with_state(|s| Ok(s.conn.undo == Undo::Savepoint)).unwrap();
        lose_transaction(&second);
        let _ = insert(&second).await;
        let second = second.commit_recording(Some(&key(2)), &serde_json::json!("second")).await;
        let first = first.await.unwrap();
        assert!(second.is_err(), "told that it committed: {second:?}");
        assert_eq!(first.is_ok(), !joined, "{first:?}");
        assert_eq!(durable(dir.path()), if joined { before } else { one_more(before, true) });
        assert_eq!((recorded(&db, 1).await, recorded(&db, 2).await), (!joined, false));
        // The writer goes on from what is there.
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        let ts = txn.commit_with(|_, _| Ok(())).await.unwrap();
        assert_eq!(ts, before.3 + 1 + !joined as u64);
    }

    /// A write that fails after its first statement leaves a document without its index entries: a mutation that
    /// catches the error can neither write on nor commit. One that fails at the first (an id that exists) can.
    #[tokio::test]
    async fn a_half_written_document_is_never_committed() {
        let (dir, db) = lossy(false).await;
        write_one(&db).await;
        let before = durable(dir.path());
        db.with_writer(|c| {
            Ok(c.execute_batch(
                "CREATE TRIGGER broken BEFORE INSERT ON index_entries WHEN (SELECT COUNT(*) FROM u) = 1
                 BEGIN SELECT RAISE(ABORT, 'broken'); END;",
            )?)
        })
        .await
        .unwrap();
        let txn = db.begin_write().await.unwrap();
        let failed = insert(&txn).await.unwrap_err();
        assert!(format!("{failed:#}").contains("broken"), "{failed:#}");
        // (What broke is over: only the first failure keeps the rest from being written.)
        txn.with_state(|s| Ok(s.conn().execute("INSERT INTO u VALUES (2)", [])?)).unwrap();
        for failed in [insert(&txn).await.map(|_| 0), txn.commit_with(|_, _| Ok(())).await] {
            let failed = format!("{:#}", failed.unwrap_err());
            assert!(failed.contains("failed part way"), "{failed}");
        }
        assert_eq!(durable(dir.path()), before);

        db.with_writer(|c| Ok(c.execute_batch("DROP TRIGGER broken")?)).await.unwrap();
        let txn = db.begin_write().await.unwrap();
        let table = db.catalog().table("t").unwrap().clone();
        let id = DocId::new_random(table.number);
        let insert = |s: &mut WriteState| s.insert_with_id(&table, id, Map::new(), |_| Ok(()));
        txn.with_state(insert).unwrap();
        let collision = format!("{:#}", txn.with_state(insert).unwrap_err());
        assert!(collision.contains("already exists"), "{collision}");
        txn.commit_with(|_, _| Ok(())).await.unwrap();
        assert_eq!(durable(dir.path()), one_more(before, false));
    }

    async fn write_one(db: &Arc<Database>) -> u64 {
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        txn.commit_with(|_, _| Ok(())).await.unwrap()
    }

    /// As after batches of `size` that took as long to commit as they may.
    async fn expect(db: &Database, size: usize) {
        let mut writer = db.writer.lock.lock().await;
        (writer.last_commit, writer.linger) = (MAX_BATCH_AGE, writer::Linger::expecting(size));
    }

    #[tokio::test]
    async fn a_batch_left_open_commits_by_itself() {
        let (dir, db) = lossy(false).await;
        assert!(!db.writer.committer.runs(), "only once it is needed");
        let before = durable(dir.path());
        expect(&db, 3).await;
        let started = Instant::now();
        assert_eq!(write_one(&db).await, before.3 + 1);
        assert!(db.writer.committer.runs());
        assert!(started.elapsed() >= MAX_LINGER, "it lingered");
        assert_eq!(durable(dir.path()), one_more(before, false));
        // It was in vain: the next one commits at once. (The commit before was as fast as a test's are.)
        let mut writer = db.writer.lock.lock().await;
        assert_eq!(writer.linger.state(), ([1, 3], 1, 1));
        writer.last_commit = MAX_BATCH_AGE;
        drop(writer);
        write_one(&db).await;
        assert_eq!(db.writer.lock.lock().await.linger.state(), ([1, 1], 1, 0));
    }

    #[tokio::test]
    async fn a_batch_left_open_is_joined_and_commits_when_it_is_as_large_as_expected() {
        let (dir, db) = lossy(false).await;
        let before = durable(dir.path());
        // (More than once: on a busy machine, the second may come too late.)
        for round in 1.. {
            expect(&db, 2).await;
            let ts = tokio::join!(write_one(&db), async {
                // The first is waiting for its commit by now, not the second for the first.
                tokio::task::yield_now().await;
                write_one(&db).await
            });
            assert_eq!(ts, (before.3 + 2 * round - 1, before.3 + 2 * round));
            assert_eq!(durable(dir.path()).3, before.3 + 2 * round);
            if db.writer.lock.lock().await.linger.state() == ([2, 2], 0, 0) {
                break;
            }
            assert!(round < 100, "never joined");
        }
    }

    /// The thread comes for the batch while the mutation that left it open still has the lock (its thread was paused
    /// right there): it isn't left open for good.
    #[tokio::test]
    async fn a_batch_left_open_commits_though_the_lock_was_let_go_late() {
        let (dir, db) = lossy(false).await;
        let before = durable(dir.path());
        expect(&db, 3).await;
        db.writer.lock.lock().await.linger.pause = MAX_LINGER * 20;
        let ts = tokio::time::timeout(Duration::from_secs(20), write_one(&db)).await.expect("left open");
        assert_eq!(ts, before.3 + 1);
        assert_eq!(durable(dir.path()), one_more(before, false));
    }

    /// The hooks of a batch that the thread commits can spawn tasks, as deleting a file's blob does.
    #[tokio::test]
    async fn hooks_of_a_batch_left_open_run_in_the_runtime() {
        let (_dir, db) = lossy(false).await;
        expect(&db, 3).await;
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        txn.on_commit(move || {
            let on = std::thread::current().name().map(str::to_owned);
            tokio::spawn(async move { tx.send(on).unwrap() });
        });
        txn.commit_with(|_, _| Ok(())).await.unwrap();
        assert_eq!(rx.await.unwrap().as_deref(), Some("rxferrix-commit"));
    }

    /// A write that leaves a document as it is writes nothing: no new ts, which queries would rerun for.
    #[tokio::test]
    async fn replacing_a_document_with_itself_writes_nothing() {
        use serde_json::json;
        let (_dir, db) = lossy(true).await;
        let write = async |f: &dyn Fn(query::MutationDb) -> futures::future::BoxFuture<'static, crate::Result<()>>| {
            let txn = db.begin_write().await.unwrap();
            f(query::MutationDb::new(txn.clone())).await.unwrap();
            txn.commit_with(|_, _| Ok(())).await.unwrap()
        };
        let txn = db.begin_write().await.unwrap();
        let doc = json!({ "a": 1, "zero": 0.0, "list": [1, { "b": null }], "text": "é" });
        let id = query::MutationDb::new(txn.clone()).insert_raw("t", doc.clone()).await.unwrap();
        let ts = txn.commit_with(|_, _| Ok(())).await.unwrap();
        let patch = |patch: serde_json::Value| {
            let id = id.clone();
            move |db: query::MutationDb| -> futures::future::BoxFuture<'static, crate::Result<()>> {
                let (id, patch) = (id.clone(), patch.clone());
                Box::pin(async move { db.patch_raw(&id, patch).await })
            }
        };
        for same in [json!({}), json!({ "a": 1 }), json!({ "text": "é", "zero": 0.0 }), doc.clone()] {
            assert_eq!(write(&patch(same.clone())).await, ts, "{same}");
        }
        let replace = {
            let (id, doc) = (id.clone(), doc.clone());
            move |db: query::MutationDb| -> futures::future::BoxFuture<'static, crate::Result<()>> {
                let (id, doc) = (id.clone(), doc.clone());
                Box::pin(async move { db.replace_raw(&id, doc).await })
            }
        };
        assert_eq!(write(&replace).await, ts);
        // Equal as numbers, but stored and sent differently.
        for (n, other) in [json!({ "zero": -0.0 }), json!({ "a": 1.0 }), json!({ "a": 2 })].into_iter().enumerate() {
            assert_eq!(write(&patch(other.clone())).await, ts + 1 + n as u64, "{other}");
        }
        assert_eq!(write(&replace).await, ts + 4);
    }

    /// Where commits are slow, the runtime goes on meanwhile, even with a single thread.
    #[tokio::test]
    async fn a_slow_commit_keeps_no_thread_of_the_runtime() {
        let (dir, db) = lossy(false).await;
        let before = durable(dir.path());
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        let (go, wait) = std::sync::mpsc::channel();
        let (tx, rx) = tokio::sync::oneshot::channel();
        // (Commits are as fast as a test's are: the hook is what takes long here.)
        txn.on_commit(move || {
            let on = std::thread::current().name().map(str::to_owned);
            let waited = wait.recv_timeout(Duration::from_secs(20));
            tokio::spawn(async move { tx.send((on, waited)).unwrap() });
        });
        let committed = tokio::join!(txn.commit_with(|_, _| Ok(())), async { go.send(()) });
        assert_eq!(committed.0.unwrap(), before.3 + 1);
        assert_eq!(rx.await.unwrap(), (Some("rxferrix-commit".into()), Ok(())));
        assert_eq!(durable(dir.path()), one_more(before, false));
        // After a fast one, the next commits right here.
        db.writer.lock.lock().await.last_commit = Duration::ZERO;
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        let here = std::thread::current().id();
        txn.on_commit(move || assert_eq!(std::thread::current().id(), here));
        txn.commit_with(|_, _| Ok(())).await.unwrap();
    }

    /// The same as below for a commit on another thread.
    #[tokio::test]
    async fn a_slow_commit_ends_before_the_database_is_closed() {
        for _ in 0..20 {
            let (dir, db) = lossy(false).await;
            let before = durable(dir.path());
            let txn = db.begin_write().await.unwrap();
            insert(&txn).await.unwrap();
            let (go, wait) = std::sync::mpsc::channel();
            txn.on_commit(move || wait.recv_timeout(Duration::from_secs(20)).unwrap());
            let mut commit = Box::pin(txn.commit_with(|_, _| Ok(())));
            assert!(futures::poll!(&mut commit).is_pending());
            drop(commit);
            drop(txn);
            // While the database closes, most likely.
            let end = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(5));
                go.send(()).unwrap();
            });
            assert!(Arc::into_inner(db).is_some());
            assert!(!dir.path().join("data.db-wal").exists(), "the last connection closed");
            assert_eq!(durable(dir.path()), one_more(before, false));
            end.join().unwrap();
        }
    }

    /// The caller of a batch left open is gone, and so is the database right after: its write is kept, and nothing
    /// holds the file open.
    #[tokio::test]
    async fn a_batch_left_open_commits_when_the_database_closes() {
        let (dir, db) = lossy(false).await;
        let before = durable(dir.path());
        expect(&db, 3).await;
        let mut write = Box::pin(write_one(&db));
        assert!(futures::poll!(&mut write).is_pending());
        drop(write);
        assert!(Arc::into_inner(db).is_some());
        assert!(!dir.path().join("data.db-wal").exists(), "the last connection closed");
        assert_eq!(durable(dir.path()), one_more(before, false));
    }

    fn response(request_id: u64) -> (i64, dedup::Record) {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        (now, dedup::Record::success(&key(request_id), &serde_json::json!("carried"), 1).unwrap())
    }

    /// `with_writer`'s commit can fail and leave its transaction open (a deferred constraint, here): what it wrote
    /// is rolled back before the recorded responses are read again, not found by them and gone later.
    #[tokio::test]
    async fn bookkeeping_whose_commit_fails_leaves_nothing() {
        let (dir, db) = lossy(false).await;
        db.writer
            .lock
            .lock()
            .await
            .execute_batch(
                "PRAGMA foreign_keys = ON;
             CREATE TABLE parent (id PRIMARY KEY);
             CREATE TABLE child (parent REFERENCES parent DEFERRABLE INITIALLY DEFERRED);",
            )
            .unwrap();
        let before = durable(dir.path());
        let failed = db
            .with_writer(|c| {
                dedup::import(c, vec![response(7)])?;
                c.execute("INSERT INTO child VALUES (1)", [])?;
                Ok(())
            })
            .await;
        let failed = format!("{:#}", failed.unwrap_err());
        assert!(failed.contains("FOREIGN KEY"), "{failed}");
        assert!(db.writer.lock.lock().await.is_autocommit(), "rolled back at once");
        assert!(!recorded(&db, 7).await);
        let txn = db.begin_write().await.unwrap();
        insert(&txn).await.unwrap();
        txn.commit_with(|_, _| Ok(())).await.unwrap();
        assert_eq!(durable(dir.path()), one_more(before, false));
    }

    /// The recorded responses couldn't be read again after an import: no mutation begins until they can, since a
    /// repeat of a mutation whose response was imported would run a second time.
    #[tokio::test]
    async fn no_write_begins_while_the_recorded_responses_are_unknown() {
        let (_dir, db) = lossy(false).await;
        // The import commits; reading the table after it fails (it is gone, standing in for a read error).
        let imported = db
            .with_writer(|c| {
                dedup::import(c, vec![response(7)])?;
                Ok(c.execute_batch("ALTER TABLE _mutation_responses RENAME TO elsewhere")?)
            })
            .await;
        assert!(imported.is_err());
        assert!(db.begin_write().await.is_err());
        db.writer.lock.lock().await.execute_batch("ALTER TABLE elsewhere RENAME TO _mutation_responses").unwrap();
        assert!(recorded(&db, 7).await);
    }
}
