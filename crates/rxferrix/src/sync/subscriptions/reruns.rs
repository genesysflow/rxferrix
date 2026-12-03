//! Which subscription queries a commit made run again, and how those runs went: the dashboard's mutation reruns.
//!
//! The manager records a rerun when a run brings a query that a commit invalidated up to date again. A query is
//! credited to the first commit that wrote into its read set while it was current: one that a commit invalidates while
//! it is already in flight (queued or running for an earlier commit) is credited to that earlier one, and so are the
//! extra runs a query needs when commits keep invalidating it ([`Rerun::runs`]). Commits seen while the write log was
//! trimmed (the manager fell more than a minute behind) are credited nothing. So this is what a commit caused, as far
//! as the manager could tell, not an exact count.
//!
//! Records are kept in memory, newest last, for the last [`MAX_RECORDS`] reruns; at most [`MAX_PER_COMMIT`] of one
//! commit (the rest are only counted), so a commit that reruns thousands of queries doesn't push out everything else.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::LazyLock;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::Serialize;

use crate::db::catalog::IndexId;

/// Reruns kept, all commits together.
pub const MAX_RECORDS: usize = 5000;
/// Reruns kept of one commit.
pub const MAX_PER_COMMIT: u32 = 200;
/// Arguments longer than this are cut when recorded.
const MAX_ARGS_CHARS: usize = 300;

/// One query rerun, as the manager records it.
#[derive(Debug, Clone)]
pub(crate) struct Record {
    pub commit_ts: u64,
    pub path: Arc<str>,
    /// Canonical arguments JSON, cut past [`MAX_ARGS_CHARS`] ([`Record::keep_args`]).
    pub args: Arc<str>,
    /// Arguments that were cut: a hash of them in full, which tells apart queries whose cut arguments are the same.
    pub args_hash: Option<u64>,
    /// The index whose written key invalidated the query (the first one found).
    pub index_id: IndexId,
    pub subscribers: u32,
    /// Its result differs from the one before (else nobody was sent anything).
    pub changed: bool,
    /// It ended in an error.
    pub failed: bool,
    /// Runs it took to be up to date: more than one when commits invalidated it again while it ran.
    pub runs: u32,
    /// From the commit (its entry in the write log) to when it was queued, its last run started, and that run ended.
    pub queued_us: u64,
    pub started_us: u64,
    pub finished_us: u64,
    /// When the commit's entry was appended to the write log.
    pub committed: Instant,
}

impl Record {
    /// What a record keeps of a query's arguments: shared as they are, or (past [`MAX_ARGS_CHARS`]) cut, and a hash
    /// of them in full. So the records of a query with long arguments don't keep them all in memory.
    pub(crate) fn keep_args(args: &Arc<str>) -> (Arc<str>, Option<u64>) {
        static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
        match args.char_indices().nth(MAX_ARGS_CHARS) {
            Some((at, _)) => (format!("{}…", &args[..at]).into(), Some(HASHER.hash_one(&**args))),
            None => (args.clone(), None),
        }
    }
}

/// The recent reruns, shared by the manager (which records them) and the dashboard (which reads them).
#[derive(Default)]
pub struct Reruns {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    records: VecDeque<Record>,
    /// The reruns of each commit that has records kept.
    counts: HashMap<u64, Count>,
    /// The newest commit some of whose records were dropped for room.
    dropped_through: u64,
}

#[derive(Default)]
struct Count {
    /// Reruns credited to the commit, kept or not.
    total: u32,
    /// Of them, the ones whose records are kept.
    kept: u32,
    /// The commit's count began after records of it or newer ones were dropped: some of it may be gone.
    late: bool,
}

/// The reruns of one commit ([`Reruns::of_commit`]).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommitReruns {
    pub ts: u64,
    /// How many reruns were credited to it (more than listed past [`MAX_PER_COMMIT`]).
    pub total: u32,
    /// Whether some were dropped since (older reruns make room for newer ones), so `reruns` lists only part of them,
    /// or none.
    pub partial: bool,
    pub reruns: Vec<Rerun>,
    /// For each query listed: how often it reran, and changed, in all the reruns kept (of every commit).
    pub history: Vec<QueryHistory>,
    /// How far back those go, ms.
    pub history_ms: u64,
}

/// How often a query reran recently ([`CommitReruns::history`]).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct QueryHistory {
    pub path: String,
    pub args: String,
    pub reruns: u32,
    pub changed: u32,
}

/// One rerun, for the dashboard.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Rerun {
    pub path: String,
    /// The arguments JSON, cut past 300 characters.
    pub args: String,
    /// `table.index` of the index whose written key invalidated it (its id if the index is gone).
    pub index: String,
    pub subscribers: u32,
    pub changed: bool,
    pub failed: bool,
    pub runs: u32,
    /// µs from the commit to when it was queued, its last run started, and that run ended.
    pub queued_us: u64,
    pub started_us: u64,
    pub finished_us: u64,
}

impl Reruns {
    pub(crate) fn record(&self, record: Record) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let late = record.commit_ts <= inner.dropped_through;
        let count = inner.counts.entry(record.commit_ts).or_insert_with(|| Count { late, ..Count::default() });
        count.total += 1;
        if count.total > MAX_PER_COMMIT {
            return;
        }
        count.kept += 1;
        if inner.records.len() >= MAX_RECORDS
            && let Some(old) = inner.records.pop_front()
        {
            inner.dropped_through = inner.dropped_through.max(old.commit_ts);
            // A commit's count goes with its last record.
            if let Some(count) = inner.counts.get_mut(&old.commit_ts) {
                count.kept -= 1;
                if count.kept == 0 {
                    inner.counts.remove(&old.commit_ts);
                }
            }
        }
        inner.records.push_back(record);
    }

    /// The reruns credited to the commit at `ts`, oldest first. `index_name` names an index by id.
    pub fn of_commit(&self, ts: u64, index_name: impl Fn(IndexId) -> Option<String>) -> CommitReruns {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (total, partial) = match inner.counts.get(&ts) {
            Some(c) => (c.total, c.late || c.kept < c.total.min(MAX_PER_COMMIT)),
            // None kept: all dropped, if any.
            None => (0, ts <= inner.dropped_through),
        };
        // Records are in the order runs finished, which follows commit order only roughly: scan them all (at most
        // MAX_RECORDS, read on a dashboard click).
        let records: Vec<Record> = inner.records.iter().filter(|r| r.commit_ts == ts).cloned().collect();
        let mut history: HashMap<(&str, &str, Option<u64>), (u32, u32)> =
            records.iter().map(|r| ((&*r.path, &*r.args, r.args_hash), (0, 0))).collect();
        if !history.is_empty() {
            for r in &inner.records {
                if let Some((reruns, changed)) = history.get_mut(&(&*r.path, &*r.args, r.args_hash)) {
                    *reruns += 1;
                    *changed += u32::from(r.changed);
                }
            }
        }
        let mut history: Vec<QueryHistory> = history
            .into_iter()
            .map(|((path, args, _), (reruns, changed))| QueryHistory {
                path: path.to_string(),
                args: args.to_string(),
                reruns,
                changed,
            })
            .collect();
        history.sort_by(|a, b| b.reruns.cmp(&a.reruns).then_with(|| a.path.cmp(&b.path)));
        let history_ms = inner
            .records
            .front()
            .map_or(0, |r| Instant::now().saturating_duration_since(r.committed).as_millis() as u64);
        drop(inner);
        let reruns = records
            .into_iter()
            .map(|r| Rerun {
                path: r.path.to_string(),
                args: r.args.to_string(),
                index: index_name(r.index_id).unwrap_or_else(|| format!("index {}", r.index_id)),
                subscribers: r.subscribers,
                changed: r.changed,
                failed: r.failed,
                runs: r.runs,
                queued_us: r.queued_us,
                started_us: r.started_us,
                finished_us: r.finished_us,
            })
            .collect();
        CommitReruns { ts, total, partial, reruns, history, history_ms }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(commit_ts: u64, path: &str) -> Record {
        Record {
            commit_ts,
            path: path.into(),
            args: "{}".into(),
            args_hash: None,
            index_id: 7,
            subscribers: 1,
            changed: true,
            failed: false,
            runs: 1,
            queued_us: 10,
            started_us: 20,
            finished_us: 30,
            committed: Instant::now(),
        }
    }

    #[test]
    fn per_commit_and_total_caps() {
        let reruns = Reruns::default();
        for i in 0..(MAX_PER_COMMIT + 5) {
            reruns.record(record(1, &format!("q{i}")));
        }
        reruns.record(record(2, "other"));
        let one = reruns.of_commit(1, |id| Some(format!("t.i{id}")));
        assert_eq!((one.total, one.reruns.len(), one.partial), (MAX_PER_COMMIT + 5, MAX_PER_COMMIT as usize, false));
        assert_eq!(one.reruns[0].index, "t.i7");
        assert_eq!(reruns.of_commit(2, |_| None).reruns[0].index, "index 7");
        let none = reruns.of_commit(3, |_| None);
        assert_eq!((none.total, none.partial, none.reruns.len(), none.history.len()), (0, false, 0, 0));
        let two = reruns.of_commit(2, |_| None);
        assert_eq!(two.history, vec![QueryHistory { path: "other".into(), args: "{}".into(), reruns: 1, changed: 1 }]);

        // Fill past the total cap: commit 1's records go first, and it is reported partial.
        for ts in 10..(10 + MAX_RECORDS as u64) {
            reruns.record(record(ts, "q"));
        }
        let one = reruns.of_commit(1, |_| None);
        assert!(one.partial && one.reruns.is_empty());
        let newest = reruns.of_commit(9 + MAX_RECORDS as u64, |_| None);
        assert_eq!((newest.total, newest.reruns.len(), newest.partial), (1, 1, false));
        let inner = reruns.inner.lock().unwrap();
        assert_eq!(inner.records.len(), MAX_RECORDS);
        assert_eq!(inner.counts.len(), MAX_RECORDS, "counts go with their last record");
    }

    #[test]
    fn a_count_is_kept_while_its_commit_has_records() {
        let reruns = Reruns::default();
        // Commit 2's records finish before commit 1's: commit 1's first record is dropped, not its count.
        reruns.record(record(2, "a"));
        reruns.record(record(1, "b"));
        reruns.record(record(1, "c"));
        for ts in 10..(10 + MAX_RECORDS as u64 - 3) {
            reruns.record(record(ts, "d"));
        }
        let one = reruns.of_commit(1, |_| None);
        assert_eq!((one.total, one.reruns.len(), one.partial), (2, 2, false));
        reruns.record(record(9000, "e"));
        let two = reruns.of_commit(2, |_| None);
        assert_eq!((two.total, two.reruns.len(), two.partial), (0, 0, true));
        let one = reruns.of_commit(1, |_| None);
        assert_eq!((one.total, one.reruns.len(), one.partial), (2, 2, false));
        reruns.record(record(9001, "f"));
        let one = reruns.of_commit(1, |_| None);
        assert_eq!((one.total, one.reruns.len(), one.partial), (2, 1, true));
        // A rerun of a commit after its records were dropped: what it reports may be partial.
        reruns.record(record(2, "g"));
        let two = reruns.of_commit(2, |_| None);
        assert_eq!((two.total, two.reruns.len(), two.partial), (1, 1, true));
    }

    #[test]
    fn long_args_are_cut_and_told_apart() {
        let (short, hash) = Record::keep_args(&Arc::from("abc"));
        assert_eq!((&*short, hash), ("abc", None));
        let long = |end: &str| Arc::from(format!("{}{end}", "é".repeat(400)));
        let (a, a_hash) = Record::keep_args(&long("a"));
        let (b, b_hash) = Record::keep_args(&long("b"));
        assert_eq!(a.chars().count(), MAX_ARGS_CHARS + 1);
        assert_eq!(a, b);
        assert_ne!(a_hash, b_hash);
        assert!(a_hash.is_some());

        let reruns = Reruns::default();
        for (args, args_hash) in [(a.clone(), a_hash), (b, b_hash), (a, a_hash)] {
            reruns.record(Record { args, args_hash, ..record(1, "q") });
        }
        let one = reruns.of_commit(1, |_| None);
        let mut counts: Vec<u32> = one.history.iter().map(|h| h.reruns).collect();
        counts.sort();
        assert_eq!(counts, vec![1, 2]);
    }
}
