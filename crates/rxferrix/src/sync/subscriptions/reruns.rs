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

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::Serialize;

use crate::db::catalog::IndexId;

/// Reruns kept, all commits together.
pub const MAX_RECORDS: usize = 5000;
/// Reruns kept of one commit.
pub const MAX_PER_COMMIT: u32 = 200;
/// Arguments longer than this are cut when read.
const MAX_ARGS_CHARS: usize = 300;

/// One query rerun, as the manager records it.
#[derive(Debug, Clone)]
pub(crate) struct Record {
    pub commit_ts: u64,
    pub path: Arc<str>,
    /// Canonical arguments JSON.
    pub args: Arc<str>,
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

/// The recent reruns, shared by the manager (which records them) and the dashboard (which reads them).
#[derive(Default)]
pub struct Reruns {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    records: VecDeque<Record>,
    /// Reruns of each commit that has records kept, kept or not.
    counts: BTreeMap<u64, u32>,
    /// The newest commit some of whose records were dropped for room: what is kept of it and older ones is partial.
    dropped_through: u64,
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
        let count = inner.counts.entry(record.commit_ts).or_default();
        *count += 1;
        if *count > MAX_PER_COMMIT {
            return;
        }
        if inner.records.len() >= MAX_RECORDS
            && let Some(old) = inner.records.pop_front()
        {
            inner.dropped_through = inner.dropped_through.max(old.commit_ts);
            // Counts are only kept for commits that still have records (and the one being dropped from).
            let oldest = inner.records.front().map_or(record.commit_ts, |r| r.commit_ts).min(old.commit_ts);
            inner.counts = inner.counts.split_off(&oldest);
        }
        inner.records.push_back(record);
    }

    /// The reruns credited to the commit at `ts`, oldest first. `index_name` names an index by id.
    pub fn of_commit(&self, ts: u64, index_name: impl Fn(IndexId) -> Option<String>) -> CommitReruns {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let total = inner.counts.get(&ts).copied().unwrap_or(0);
        // Records are in the order runs finished, which follows commit order only roughly: scan them all (at most
        // MAX_RECORDS, read on a dashboard click).
        let records: Vec<Record> = inner.records.iter().filter(|r| r.commit_ts == ts).cloned().collect();
        let partial = ts <= inner.dropped_through;
        let mut history: HashMap<(&str, &str), (u32, u32)> =
            records.iter().map(|r| ((&*r.path, &*r.args), (0, 0))).collect();
        if !history.is_empty() {
            for r in &inner.records {
                if let Some((reruns, changed)) = history.get_mut(&(&*r.path, &*r.args)) {
                    *reruns += 1;
                    *changed += u32::from(r.changed);
                }
            }
        }
        let mut history: Vec<QueryHistory> = history
            .into_iter()
            .map(|((path, args), (reruns, changed))| QueryHistory {
                path: path.to_string(),
                args: cut(args),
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
        // Records finish out of commit order, so a count can go before the last of its records.
        let total = total.max(records.len() as u32);
        let reruns = records
            .into_iter()
            .map(|r| Rerun {
                path: r.path.to_string(),
                args: cut(&r.args),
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

fn cut(args: &str) -> String {
    match args.char_indices().nth(MAX_ARGS_CHARS) {
        Some((at, _)) => format!("{}…", &args[..at]),
        None => args.to_string(),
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
        assert!(inner.counts.len() <= MAX_RECORDS + 1, "counts are dropped with their records");
    }

    #[test]
    fn long_args_are_cut() {
        assert_eq!(cut("abc"), "abc");
        let long = "é".repeat(400);
        assert_eq!(cut(&long).chars().count(), MAX_ARGS_CHARS + 1);
    }
}
