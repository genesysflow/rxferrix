//! Holding commits back until another server has them too (`crate::orgs::standby`).
//!
//! While the gate is shut, a batch that has committed here isn't *published*: its callers get no answer and its
//! entries don't reach the write log, so no subscription shows it, until the standby has said that it is on its disk
//! ([`Gate::has`]). The writer goes on meanwhile: the next batches queue up behind it, in ts order. What a query read
//! may be ahead of what is published; its answer waits for that ([`super::Database::settled`]).
//!
//! What commits here and never reaches the standby was therefore never seen by anyone, and may be lost with this
//! server.
//!
//! What is published may be old: another server may have the database by now, and have written. So with a *lease*
//! ([`Gate::lease`]) nothing that was read is answered at a time when that can be ([`Gate::current`]).
//!
//! The main database of servers that elect their primary (`crate::ops::cluster`) is held back too: on the primary until
//! a majority has a commit, and on the others until the primary says so ([`Gate::follow`]).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use tokio::sync::watch;

use super::writer::{Lost, Member, finish_members};
use crate::writelog::{CommitEntry, WriteLog};

struct Held {
    ts: u64,
    since: Instant,
    entries: Vec<CommitEntry>,
    members: Vec<Member>,
}

#[derive(Default)]
struct State {
    /// The standby has every commit up to this one.
    has: u64,
    held: VecDeque<Held>,
    /// Whoever commits is told at once, and only the entries are held back.
    follows: bool,
}

pub(crate) struct Gate {
    shut: AtomicBool,
    /// Nothing held back will be published any more, nor anything that commits from now on.
    failed: watch::Sender<bool>,
    state: Mutex<State>,
    /// Until when no other server can have the database. `None`: none ever can, or that is of no concern here.
    lease: watch::Sender<Option<Instant>>,
    /// The last commit made here, published or not.
    committed: watch::Sender<u64>,
    /// SQLite couldn't commit a batch: [`take_trouble`](Self::take_trouble).
    trouble: AtomicBool,
    write_log: Arc<WriteLog>,
}

impl Gate {
    pub(super) fn new(write_log: Arc<WriteLog>) -> Gate {
        let committed = watch::Sender::new(write_log.latest());
        Gate {
            shut: AtomicBool::new(false),
            failed: watch::Sender::new(false),
            state: Mutex::default(),
            lease: watch::Sender::new(None),
            committed,
            trouble: AtomicBool::new(false),
            write_log,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn is_shut(&self) -> bool {
        self.shut.load(Ordering::SeqCst)
    }

    /// A commit failed: the disk may be full, or broken.
    pub(super) fn commit_failed(&self) {
        self.trouble.store(true, Ordering::SeqCst);
    }

    /// Whether a commit has failed since this was asked last.
    pub(crate) fn take_trouble(&self) -> bool {
        self.trouble.swap(false, Ordering::SeqCst)
    }

    /// Commits as they are made here, before they are published.
    pub(crate) fn commits(&self) -> watch::Receiver<u64> {
        self.committed.subscribe()
    }

    /// From here on, commits wait for the standby, which has them up to `has`. Only under the writer lock, or before
    /// anything is written.
    pub(crate) fn shut(&self, has: u64) {
        self.state().has = has;
        self.shut.store(true, Ordering::SeqCst);
    }

    /// The commits made here are another server's: it says which of them may be published ([`has`](Self::has)). For whom
    /// replays them, they are done when they are on this disk.
    pub(crate) fn follow(&self) {
        self.state().follows = true;
        self.shut(0);
    }

    /// The last commit made here, published or not.
    pub(crate) fn latest(&self) -> u64 {
        *self.committed.borrow()
    }

    /// Commits don't wait any more; those held back are published. Nor is there another server that may have the
    /// database.
    pub(crate) fn open(&self) {
        self.lease(None);
        let mut state = self.state();
        self.shut.store(false, Ordering::SeqCst);
        self.publish_up_to(&mut state, u64::MAX);
    }

    /// The standby has every commit up to `ts`.
    pub(crate) fn has(&self, ts: u64) {
        let mut state = self.state();
        state.has = state.has.max(ts);
        let has = state.has;
        self.publish_up_to(&mut state, has);
    }

    /// Everything that is published while the gate is shut is at most this one.
    pub(crate) fn published(&self) -> u64 {
        self.state().has
    }

    /// Since when the oldest commit held back has been waiting.
    pub(crate) fn waiting_since(&self) -> Option<Instant> {
        self.state().held.front().map(|held| held.since)
    }

    /// This server has lost the database to another one, or closes it: whoever still waits is told that it isn't known
    /// what became of the write.
    pub(crate) fn fail(&self) {
        let mut state = self.state();
        self.failed.send_replace(true);
        while let Some(held) = state.held.pop_front() {
            finish_members(held.members.into_iter().map(unknown).collect());
        }
    }

    pub(crate) fn failures(&self) -> watch::Receiver<bool> {
        self.failed.subscribe()
    }

    /// What was read until now may be answered up to `until`. (An earlier time than before, or one that is past: nothing
    /// may, before there is a later one.)
    pub(crate) fn lease(&self, until: Option<Instant>) {
        self.lease.send_if_modified(|lease| {
            let new = *lease != until;
            *lease = until;
            new
        });
    }

    /// Nobody makes the lease longer any more: once it is over, whoever waits for a later one is told that there is
    /// none.
    pub(crate) fn last_lease(self: &Arc<Self>) {
        let Some(until) = *self.lease.borrow() else { return };
        let gate = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(until.into()).await;
            gate.fail();
        });
    }

    /// What is read may be answered up to `until` at most, if there is a lease.
    pub(crate) fn shorten(&self, until: Instant) {
        self.lease.send_if_modified(|lease| {
            let earlier = lease.is_some_and(|at| at > until);
            if earlier {
                *lease = Some(until);
            }
            earlier
        });
    }

    /// There is a later [`lease`](Self::lease), if there is any.
    pub(crate) fn renew(&self, until: Instant) {
        self.lease.send_if_modified(|lease| {
            let later = lease.is_some_and(|at| at < until);
            if later {
                *lease = Some(until);
            }
            later
        });
    }

    /// Resolves once it is certain that no other server had the database when this was called, so that what was read
    /// before is the latest there was. An error: this server has lost it.
    pub(crate) async fn current(&self) -> anyhow::Result<()> {
        let holds = |lease: &Option<Instant>| lease.is_none_or(|until| Instant::now() < until);
        if holds(&self.lease.borrow()) {
            return Ok(());
        }
        let (mut failures, mut leases) = (self.failures(), self.lease.subscribe());
        tokio::select! {
            biased;
            _ = failures.wait_for(|failed| *failed) => Err(crate::error::Unconfirmed.into()),
            _ = leases.wait_for(holds) => Ok(()),
        }
    }

    /// A batch has committed, with `ts` the last commit's: publish it, or hold it back. Under the writer lock. Returns
    /// the members whose callers may be told now (after releasing that lock).
    pub(super) fn committed(&self, ts: u64, mut members: Vec<Member>) -> Vec<Member> {
        let mut state = self.state();
        // (Also one that wrote nothing: it may have read what is held back.)
        let hold = self.is_shut() && (ts > state.has || !state.held.is_empty());
        if *self.failed.borrow() {
            members = members.into_iter().map(unknown).collect();
        } else if hold {
            let entries = members.iter_mut().filter_map(|m| m.entry.take()).collect();
            let held = if state.follows { Vec::new() } else { std::mem::take(&mut members) };
            state.held.push_back(Held { ts, since: Instant::now(), entries, members: held });
        } else {
            self.write_log.append_all(members.iter_mut().filter_map(|m| m.entry.take()));
            members.iter_mut().for_each(published);
        }
        drop(state);
        self.committed.send_if_modified(|latest| {
            let new = ts > *latest;
            *latest = ts.max(*latest);
            new
        });
        members
    }

    fn publish_up_to(&self, state: &mut State, ts: u64) {
        while state.held.front().is_some_and(|held| held.ts <= ts) {
            let mut held = state.held.pop_front().expect("just seen");
            self.write_log.append_all(held.entries);
            held.members.iter_mut().for_each(published);
            finish_members(held.members);
        }
    }
}

/// Now that it can't be lost any more: what it does outside the database ([`super::txn::WriteTxn::on_published`]).
fn published(member: &mut Member) {
    if member.result.is_ok() {
        member.on_published.drain(..).for_each(|hook| hook());
    }
}

fn unknown(mut member: Member) -> Member {
    if member.result.is_ok() {
        member.result = Err(Lost::Unconfirmed);
    }
    member
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::super::{Database, OpenOptions};
    use crate::db::query::MutationDb;

    fn db() -> (tempfile::TempDir, Arc<Database>) {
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
        let db = Database::open_with(dir.path(), &[def], &OpenOptions { journal: true, ..Default::default() }).unwrap();
        (dir, Arc::new(db))
    }

    fn write(db: &Arc<Database>, docs: usize) -> tokio::task::JoinHandle<anyhow::Result<u64>> {
        let db = db.clone();
        tokio::spawn(async move {
            let txn = db.begin_write().await?;
            for _ in 0..docs {
                MutationDb::new(txn.clone()).insert_raw("t", serde_json::json!({})).await?;
            }
            txn.commit_with(|_, _| Ok(())).await
        })
    }

    #[tokio::test]
    async fn nothing_is_answered_without_a_lease() {
        let (_dir, db) = db();
        shut(&db, 0).await.unwrap();
        let waits = || {
            let db = db.clone();
            tokio::spawn(async move { db.settled(0).await })
        };
        waits().await.unwrap().unwrap();
        db.gate().lease(Some(Instant::now()));
        let (one, nothing_written) = (waits(), write(&db, 0));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!one.is_finished() && !nothing_written.is_finished());
        db.gate().lease(Some(Instant::now() + Duration::from_millis(200)));
        one.await.unwrap().unwrap();
        nothing_written.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        let late = waits();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!late.is_finished(), "it is over");
        db.gate().fail();
        assert!(late.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn nobody_waits_for_a_lease_that_nobody_renews() {
        let (_dir, db) = db();
        shut(&db, 0).await.unwrap();
        db.gate().lease(Some(Instant::now() + Duration::from_millis(100)));
        db.shared_gate().last_lease();
        db.settled(0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let late = tokio::time::timeout(Duration::from_secs(5), db.settled(0)).await;
        assert!(late.expect("it waits for good").is_err());
    }

    async fn shut(db: &Database, has: u64) -> anyhow::Result<()> {
        let shut = |_: &rusqlite::Connection| {
            db.gate().shut(has);
            Ok(())
        };
        db.with_writer(shut).await
    }

    async fn committed(db: &Database, ts: u64) {
        db.gate().commits().wait_for(|latest| *latest >= ts).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn commits_are_published_once_the_other_server_has_them() {
        let (_dir, db) = db();
        assert_eq!(write(&db, 1).await.unwrap().unwrap(), 1);
        shut(&db, 1).await.unwrap();
        db.settled(1).await.unwrap();
        // In order, one after the other: the writer goes on.
        let first = write(&db, 1);
        committed(&db, 2).await;
        let second = write(&db, 1);
        committed(&db, 3).await;
        // One that writes nothing may have seen them.
        let nothing = write(&db, 0);
        // What was read is answered later, too.
        let seen = db.snapshot().await.unwrap().ts;
        assert_eq!(seen, 3);
        let read = tokio::spawn({
            let db = db.clone();
            async move { db.settled(seen).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!first.is_finished() && !second.is_finished() && !nothing.is_finished() && !read.is_finished());
        assert_eq!(db.write_log().latest(), 1);
        assert!(db.gate().waiting_since().is_some());

        db.gate().has(2);
        assert_eq!(first.await.unwrap().unwrap(), 2);
        assert_eq!(db.write_log().latest(), 2);
        assert!(!second.is_finished() && !read.is_finished());
        db.gate().has(3);
        assert_eq!((second.await.unwrap().unwrap(), nothing.await.unwrap().unwrap()), (3, 3));
        read.await.unwrap().unwrap();
        assert!(db.gate().waiting_since().is_none());
        // (A late word changes nothing.)
        db.gate().has(1);
        assert_eq!(write(&db, 0).await.unwrap().unwrap(), 3);

        let held = write(&db, 1);
        committed(&db, 4).await;
        db.gate().open();
        assert_eq!(held.await.unwrap().unwrap(), 4);
        assert_eq!(write(&db, 1).await.unwrap().unwrap(), 5);
        assert_eq!(db.write_log().latest(), 5);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn after_it_failed_nothing_is_confirmed_or_shown() {
        let (_dir, db) = db();
        shut(&db, 0).await.unwrap();
        let held = write(&db, 1);
        committed(&db, 1).await;
        let read = tokio::spawn({
            let db = db.clone();
            async move { db.settled(1).await }
        });
        db.gate().fail();
        assert!(held.await.unwrap().unwrap_err().to_string().contains("may or may not"));
        assert!(read.await.unwrap().is_err());
        assert!(write(&db, 1).await.unwrap().is_err());
        assert!(db.settled(0).await.is_err(), "nor what was confirmed: it may be old by now");
        db.gate().has(2);
        db.gate().open();
        assert_eq!(db.write_log().latest(), 0);
    }

    /// The thread of the vector indexes follows what is published, and never waits for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn vector_indexes_follow_what_is_published() {
        let vectors = |name| crate::schema::VectorIndexDef {
            name,
            vector_field: "e",
            dimensions: 2,
            filter_fields: vec![],
            kind: crate::schema::VectorIndexKind::Hnsw,
            hnsw: Default::default(),
        };
        let def = crate::schema::TableDef {
            name: "t",
            indexes: vec![],
            search_indexes: vec![],
            vector_indexes: vec![vectors("a"), vectors("b"), vectors("c")],
            ts: || "{ }".into(),
            validate: |_| Ok(()),
            shape: crate::shape::Shape::unknown,
            aggregates: vec![],
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), &[def], &OpenOptions { journal: true, ..Default::default() }).unwrap();
        let db = Arc::new(db);
        let write = || {
            let db = db.clone();
            tokio::spawn(async move {
                let txn = db.begin_write().await?;
                MutationDb::new(txn.clone()).insert_raw("t", serde_json::json!({ "e": [1.0, 0.0] })).await?;
                txn.commit_with(|_, _| Ok(())).await
            })
        };
        let table = db.catalog().tables().find(|t| t.name == "t").unwrap();
        let index = db.ann().index(table.search_indexes[0].id).unwrap().clone();
        assert!(index.wait_ready(Duration::from_secs(10)).await);
        let applied = async |ts: u64| {
            while index.status().applied < ts {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        write().await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(10), applied(1)).await.unwrap();

        shut(&db, 1).await.unwrap();
        // One after the other: at once, they could share a commit, which is published as a whole.
        let second = write();
        committed(&db, 2).await;
        let third = write();
        committed(&db, 3).await;
        db.gate().has(2);
        tokio::time::timeout(Duration::from_secs(10), applied(2)).await.unwrap();
        // It has looked again since (it polls), and leaves the third for later.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(index.status().applied, 2);
        db.gate().fail();
        let results = [second.await.unwrap(), third.await.unwrap()];
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        let started = std::time::Instant::now();
        assert_eq!(Arc::strong_count(&db), 1);
        drop(db);
        assert!(started.elapsed() < Duration::from_millis(500), "closing took {:?}", started.elapsed());
    }
}
