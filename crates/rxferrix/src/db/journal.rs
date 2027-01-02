//! The change journal: the document-level changes of every commit, for continuous replication and point-in-time
//! restores (`crate::ops::replicate`).
//!
//! While journaling is on ([`Journal::set_enabled`]; `serve --replicate-to` turns it on before the database serves
//! anything), every write transaction that commits documents also inserts one row into the raw SQLite table
//! `_journal`, **inside the same SQLite transaction**, right before `COMMIT`:
//!
//! ```sql
//! CREATE TABLE _journal (ts INTEGER PRIMARY KEY, time REAL NOT NULL, changes TEXT NOT NULL);
//! ```
//!
//! `ts` is the commit ts, `time` the commit's wall-clock ms (`_meta.time`), and `changes` a JSON array of
//! `[table, id, document | null]`: the final state of every document the transaction wrote (`null`: deleted), in the
//! order they were first written, user and system tables alike. A document inserted and deleted by the same
//! transaction is left out. Derived data (index entries, full-text and vector tables, HNSW files) is not journaled:
//! replaying the changes through the write path rebuilds it.
//!
//! **Exactly once.** The row commits or rolls back with the transaction's own writes and its `_meta.ts` bump, so the
//! journal holds every committed ts exactly once (ts values are consecutive) and nothing that was rolled back.
//! Whether a transaction is journaled is decided when it begins, under the writer lock, and the flag only changes
//! under that lock, so a transaction is never half journaled.
//!
//! **Consumers.** The replicator (`crate::ops::replicate`) and the analytics copy (`crate::olap`) read rows on a
//! reader snapshot (each row is a whole commit) and, once they are done with them, [`release`] them under the writer
//! lock, recording their position in `_meta`. A row is deleted once every active consumer has released it: the
//! replicator after uploading it, the copy after applying it. Journaling stays on while either is active.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use anyhow::Context;
use rusqlite::{Connection, params};
use serde_json::{Map, Value};

use crate::id::DocId;

pub(crate) const DDL: &str =
    "CREATE TABLE IF NOT EXISTS _journal (ts INTEGER PRIMARY KEY, time REAL NOT NULL, changes TEXT NOT NULL);";

/// `_meta` key: the replication generation this database ships to (`crate::ops::replicate`).
pub const META_GENERATION: &str = "replication_generation";
/// `_meta` key: the newest ts whose journal row is stored in the replication target (rows up to it are trimmed).
pub const META_SHIPPED_TS: &str = "replication_shipped_ts";
/// `_meta` key: the commit time (ms) of [`META_SHIPPED_TS`].
pub const META_SHIPPED_TIME: &str = "replication_shipped_time";
/// `_meta` key: the newest ts the analytics copy has applied (`crate::olap`; rows up to it may be trimmed).
pub const META_OLAP_TS: &str = "olap_applied_ts";
/// `_meta` key: the id of the analytics copy built from this database (a restored database has none: it rebuilds).
pub const META_OLAP_ID: &str = "olap_id";
/// `_meta` key: the ts a new process taking over this database copied it at (`crate::ops::takeover`; rows after it
/// are kept until the takeover finishes or is abandoned).
pub const META_TAKEOVER_TS: &str = "takeover_ts";
/// `_meta` key: the ts the org's standby is known to have (`crate::orgs::standby`).
pub const META_STANDBY_TS: &str = "standby_ts";
/// `_meta` key: which copy that is: a token made for it.
pub const META_STANDBY: &str = "standby";
/// `_meta` key: the ts every follower has applied (`crate::ops::follow`).
pub const META_FOLLOWERS_TS: &str = "followers_ts";
/// `_meta` key: the followers, and what each has applied.
pub const META_FOLLOWERS: &str = "followers";
/// `_meta` key: the commit since which every one has been journaled for followers.
pub const META_FOLLOWERS_FROM: &str = "followers_from";

/// A reader of the journal ([`release`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consumer {
    Replication,
    Olap,
    /// A new process taking over the data directory, catching up on commits made after its copy.
    Takeover,
    /// Servers following this one (`crate::ops::follow`).
    Followers,
    /// The server that has a copy of this org (`crate::orgs::standby`).
    Standby,
}

/// Every consumer.
pub const CONSUMERS: [Consumer; 5] =
    [Consumer::Replication, Consumer::Olap, Consumer::Takeover, Consumer::Followers, Consumer::Standby];

impl Consumer {
    /// The `_meta` key holding its position.
    fn meta_key(self) -> &'static str {
        match self {
            Consumer::Replication => META_SHIPPED_TS,
            Consumer::Olap => META_OLAP_TS,
            Consumer::Takeover => META_TAKEOVER_TS,
            Consumer::Followers => META_FOLLOWERS_TS,
            Consumer::Standby => META_STANDBY_TS,
        }
    }
}

/// The journaling switch and the size of the unshipped rows. Lives in the `Database`.
#[derive(Debug, Default)]
pub struct Journal {
    enabled: AtomicBool,
    /// Bytes of `changes` in `_journal` (approximate: set when replication starts, then kept up to date).
    pending_bytes: AtomicU64,
    /// Which consumers currently need rows ([`release`]).
    replication: AtomicBool,
    olap: AtomicBool,
    takeover: AtomicBool,
    followers: AtomicBool,
    standby: AtomicBool,
}

impl Journal {
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }

    /// Only change it while holding the writer lock (`Database::with_writer`), so no transaction is in flight.
    pub(crate) fn set_enabled(&self, on: bool) {
        self.enabled.store(on, Ordering::SeqCst);
    }

    pub fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn set_pending_bytes(&self, bytes: u64) {
        self.pending_bytes.store(bytes, Ordering::Relaxed);
    }

    pub(crate) fn add_pending_bytes(&self, bytes: u64) {
        self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn sub_pending_bytes(&self, bytes: u64) {
        let _ = self.pending_bytes.try_update(Ordering::Relaxed, Ordering::Relaxed, |b| Some(b.saturating_sub(bytes)));
    }

    fn flag(&self, consumer: Consumer) -> &AtomicBool {
        match consumer {
            Consumer::Replication => &self.replication,
            Consumer::Olap => &self.olap,
            Consumer::Takeover => &self.takeover,
            Consumer::Followers => &self.followers,
            Consumer::Standby => &self.standby,
        }
    }

    /// Whether `consumer` needs the journal's rows. An inactive consumer's position doesn't hold rows back.
    pub fn is_consumer(&self, consumer: Consumer) -> bool {
        self.flag(consumer).load(Ordering::SeqCst)
    }

    /// Only change it while holding the writer lock, like [`Journal::set_enabled`].
    pub(crate) fn set_consumer(&self, consumer: Consumer, active: bool) {
        self.flag(consumer).store(active, Ordering::SeqCst);
    }

    /// Whether a consumer other than `consumer` is active.
    pub(crate) fn others_active(&self, consumer: Consumer) -> bool {
        CONSUMERS.into_iter().any(|c| c != consumer && self.is_consumer(c))
    }
}

/// `consumer` is done with the rows up to `ts`: record that in `_meta` and delete the rows no active consumer still
/// needs. Run under the writer lock. Returns the bytes of changes removed (also taken off the pending count).
pub(crate) fn release(conn: &Connection, journal: &Journal, consumer: Consumer, ts: u64) -> anyhow::Result<u64> {
    crate::db::storage::write_meta(conn, consumer.meta_key(), rusqlite::types::Value::Integer(ts as i64))?;
    let floor = others_floor(conn, journal, consumer)?.map_or(ts, |f| f.min(ts));
    let removed = trim(conn, floor)?;
    journal.sub_pending_bytes(removed);
    Ok(removed)
}

/// The lowest position of the active consumers other than `consumer` (rows up to it are no longer needed by them);
/// `None` when no other consumer is active.
pub(crate) fn others_floor(conn: &Connection, journal: &Journal, consumer: Consumer) -> anyhow::Result<Option<u64>> {
    let mut floor = None;
    for other in CONSUMERS {
        if other != consumer && journal.is_consumer(other) {
            let at = crate::db::storage::read_meta_u64(conn, other.meta_key())?;
            floor = Some(floor.map_or(at, |f: u64| f.min(at)));
        }
    }
    Ok(floor)
}

/// The changes a write transaction collects while journaling: the final state of each document it wrote.
#[derive(Debug, Default)]
pub(crate) struct Changes {
    /// `(table, id, existed before the transaction, final JSON or None)`, in first-write order.
    entries: Vec<(String, [u8; 16], bool, Option<String>)>,
    by_id: HashMap<[u8; 16], usize>,
}

impl Changes {
    pub(crate) fn record(&mut self, table: &str, id: &[u8; 16], existed: bool, json: Option<String>) {
        match self.by_id.get(id) {
            Some(&i) => self.entries[i].3 = json,
            None => {
                self.by_id.insert(*id, self.entries.len());
                self.entries.push((table.to_string(), *id, existed, json));
            }
        }
    }

    /// The `changes` column: `[[table, id, doc | null], ...]`, without documents created and deleted again.
    pub(crate) fn encode(&self) -> String {
        let mut out = String::with_capacity(
            64 + self.entries.iter().map(|e| e.3.as_ref().map_or(0, |j| j.len()) + 48).sum::<usize>(),
        );
        out.push('[');
        let mut first = true;
        for (table, id, existed, json) in &self.entries {
            if !existed && json.is_none() {
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            out.push('[');
            out.push_str(&Value::String(table.clone()).to_string());
            out.push_str(",\"");
            out.push_str(&DocId(*id).encode());
            out.push_str("\",");
            out.push_str(json.as_deref().unwrap_or("null"));
            out.push(']');
        }
        out.push(']');
        out
    }
}

/// One journal row.
#[derive(Debug, Clone, PartialEq)]
pub struct JournalEntry {
    pub ts: u64,
    /// The commit's wall-clock ms.
    pub time: f64,
    /// The raw `changes` JSON (see the module docs).
    pub changes: String,
}

/// One change of a [`JournalEntry`].
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    pub table: String,
    pub id: DocId,
    /// The whole stored document (system fields included), or `None` for a delete.
    pub doc: Option<Map<String, Value>>,
}

/// `[table, id, document | null]` as stored.
type StoredChange = (String, String, Option<Map<String, Value>>);

impl JournalEntry {
    pub fn parse_changes(&self) -> anyhow::Result<Vec<Change>> {
        let raw: Vec<StoredChange> = serde_json::from_str(&self.changes)
            .with_context(|| format!("journal entry ts {}: invalid changes", self.ts))?;
        raw.into_iter()
            .map(|(table, id, doc)| {
                let id = DocId::decode(&id).map_err(|e| anyhow::anyhow!("journal entry ts {}: {e}", self.ts))?;
                Ok(Change { table, id, doc })
            })
            .collect()
    }
}

/// A change with the document as stored (JSON text), for consumers that don't need it parsed.
#[derive(Debug, Clone, PartialEq)]
pub struct RawChange {
    pub table: String,
    /// The encoded document id.
    pub id: String,
    pub doc: Option<String>,
}

impl JournalEntry {
    /// [`JournalEntry::parse_changes`], keeping each document's JSON text as it is.
    pub fn parse_raw_changes(&self) -> anyhow::Result<Vec<RawChange>> {
        let raw: Vec<(String, String, Option<Box<serde_json::value::RawValue>>)> = serde_json::from_str(&self.changes)
            .with_context(|| format!("journal entry ts {}: invalid changes", self.ts))?;
        Ok(raw
            .into_iter()
            .map(|(table, id, doc)| RawChange { table, id, doc: doc.map(|d| Box::<str>::from(d).into()) })
            .collect())
    }
}

impl JournalEntry {
    /// Whether the commit only records the scheduler's own progress, so shipping it may wait a little
    /// (`ReplicationOptions::jobs_every`): every change is a `_crons` row, or a `_scheduled_jobs` row that was deleted
    /// (moved to the job history), is past `pending` (in progress, finished), or is a pending job a cron or an
    /// `on_complete` created. A job scheduled by app code (`run_after`, a retry) is new intent: not bookkeeping.
    /// Unreadable changes count as not bookkeeping.
    pub fn is_scheduler_bookkeeping(&self) -> bool {
        #[derive(serde::Deserialize)]
        struct Job<'a> {
            state: &'a str,
            #[serde(borrow)]
            origin: Option<std::borrow::Cow<'a, str>>,
        }
        let Ok(changes) = self.parse_raw_changes() else { return false };
        changes.iter().all(|c| match (c.table.as_str(), &c.doc) {
            ("_crons", _) | ("_scheduled_jobs", None) => true,
            ("_scheduled_jobs", Some(doc)) => match serde_json::from_str::<Job>(doc) {
                Ok(job) if job.state != "pending" => true,
                Ok(job) => job.origin.is_some_and(|o| o.starts_with("cron:") || o.starts_with("onComplete:")),
                Err(_) => false,
            },
            _ => false,
        })
    }
}

pub(crate) fn insert(conn: &Connection, ts: u64, time: f64, changes: &str) -> anyhow::Result<()> {
    conn.prepare_cached("INSERT INTO _journal (ts, time, changes) VALUES (?1, ?2, ?3)")?
        .execute(params![ts as i64, time, changes])?;
    Ok(())
}

/// Up to `max_entries` rows with ts > `after`, in ts order, stopping once `max_bytes` of changes are read (at least
/// one row is returned if any exists).
pub fn read_after(
    conn: &Connection,
    after: u64,
    max_entries: usize,
    max_bytes: usize,
) -> anyhow::Result<Vec<JournalEntry>> {
    let mut stmt = conn.prepare_cached("SELECT ts, time, changes FROM _journal WHERE ts > ?1 ORDER BY ts LIMIT ?2")?;
    let mut rows = stmt.query(params![after as i64, max_entries as i64])?;
    let mut out = Vec::new();
    let mut bytes = 0;
    while let Some(r) = rows.next()? {
        let entry = JournalEntry { ts: r.get::<_, i64>(0)? as u64, time: r.get(1)?, changes: r.get(2)? };
        bytes += entry.changes.len();
        out.push(entry);
        if bytes >= max_bytes {
            break;
        }
    }
    Ok(out)
}

/// `(oldest ts, newest ts, rows, bytes of changes)` of the journal (`None` when empty).
pub fn stats(conn: &Connection) -> anyhow::Result<Option<(u64, u64, u64, u64)>> {
    let (min, max, n, bytes) =
        conn.query_row("SELECT MIN(ts), MAX(ts), COUNT(*), SUM(octet_length(changes)) FROM _journal", [], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<i64>>(3)?,
            ))
        })?;
    Ok(match (min, max) {
        (Some(min), Some(max)) => Some((min as u64, max as u64, n as u64, bytes.unwrap_or(0) as u64)),
        _ => None,
    })
}

/// Delete the rows up to `ts` (inclusive); returns the bytes of changes removed. (`octet_length` reads the size from
/// the record header; `length` would read every row's text to count its characters, under the writer lock.)
pub(crate) fn trim(conn: &Connection, ts: u64) -> anyhow::Result<u64> {
    // (`u64::MAX`, for all rows, would be -1.)
    let ts = i64::try_from(ts).unwrap_or(i64::MAX);
    let bytes: Option<i64> =
        conn.query_row("SELECT SUM(octet_length(changes)) FROM _journal WHERE ts <= ?1", [ts], |r| r.get(0))?;
    conn.execute("DELETE FROM _journal WHERE ts <= ?1", [ts])?;
    Ok(bytes.unwrap_or(0) as u64)
}

/// Remove every trace of replication, analytics and followers from a database file that is not open elsewhere (a
/// backup's copy, a restored database): the journal rows and the consumers' keys in `_meta`. A restored database then starts a new
/// replication generation instead of continuing (and contradicting) the one it was copied from, and rebuilds its
/// analytics copy (its id and position go too).
pub fn scrub(conn: &Connection) -> anyhow::Result<()> {
    let has_journal: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_journal')",
        [],
        |r| r.get(0),
    )?;
    if has_journal {
        conn.execute("DELETE FROM _journal", [])?;
    }
    let has_meta: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_meta')",
        [],
        |r| r.get(0),
    )?;
    if has_meta {
        conn.execute(
            "DELETE FROM _meta WHERE k IN (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                META_GENERATION,
                META_SHIPPED_TS,
                META_SHIPPED_TIME,
                META_OLAP_TS,
                META_OLAP_ID,
                META_FOLLOWERS_TS,
                META_FOLLOWERS,
                META_FOLLOWERS_FROM,
                META_STANDBY,
                META_STANDBY_TS
            ],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_floor_is_the_lowest_position_of_the_other_active_consumers() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE _meta (k TEXT PRIMARY KEY, v);").unwrap();
        let at = |c: Consumer, ts: i64| crate::db::storage::write_meta(&conn, c.meta_key(), ts.into()).unwrap();
        at(Consumer::Replication, 50);
        at(Consumer::Olap, 10);
        at(Consumer::Takeover, 30);
        let journal = Journal::default();
        assert_eq!(others_floor(&conn, &journal, Consumer::Replication).unwrap(), None, "nobody else reads");
        // A stale position of an inactive consumer (analytics off) doesn't hold rows back, nor let them go early.
        journal.set_consumer(Consumer::Takeover, true);
        assert_eq!(others_floor(&conn, &journal, Consumer::Replication).unwrap(), Some(30));
        journal.set_consumer(Consumer::Olap, true);
        assert_eq!(others_floor(&conn, &journal, Consumer::Replication).unwrap(), Some(10));
        assert_eq!(others_floor(&conn, &journal, Consumer::Olap).unwrap(), Some(30), "itself excluded");
    }

    #[test]
    fn scheduler_bookkeeping_is_only_the_schedulers_own_progress() {
        let id = DocId::new_random(1).encode();
        let entry = |changes: Value| JournalEntry { ts: 1, time: 0.0, changes: changes.to_string() };
        let job =
            |state: &str, origin: Option<&str>| serde_json::json!({ "state": state, "origin": origin, "path": "a:b" });
        let bookkeeping = [
            serde_json::json!([["_scheduled_jobs", id, job("success", Some("todos:add"))]]),
            serde_json::json!([["_scheduled_jobs", id, job("inProgress", None)]]),
            serde_json::json!([["_scheduled_jobs", id, null]]),
            serde_json::json!([["_crons", id, {}], ["_scheduled_jobs", id, job("pending", Some("cron:tick"))]]),
            serde_json::json!([["_scheduled_jobs", id, job("pending", Some("onComplete:x"))]]),
        ];
        for changes in bookkeeping {
            assert!(entry(changes.clone()).is_scheduler_bookkeeping(), "{changes}");
        }
        let not = [
            serde_json::json!([["_scheduled_jobs", id, job("pending", Some("todos:add"))]]),
            serde_json::json!([["_scheduled_jobs", id, job("pending", None)]]),
            serde_json::json!([["_scheduled_jobs", id, job("success", None)], ["todos", id, {}]]),
            serde_json::json!([["_scheduled_jobs", id, { "nope": 1 }]]),
        ];
        for changes in not {
            assert!(!entry(changes.clone()).is_scheduler_bookkeeping(), "{changes}");
        }
        assert!(!JournalEntry { ts: 1, time: 0.0, changes: "not json".into() }.is_scheduler_bookkeeping());
    }

    #[test]
    fn rows_go_once_every_active_consumer_released_them() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(DDL).unwrap();
        conn.execute_batch("CREATE TABLE _meta (k TEXT PRIMARY KEY, v)").unwrap();
        for ts in 1..=5 {
            insert(&conn, ts, 0.0, "[]").unwrap();
        }
        let oldest = || stats(&conn).unwrap().map(|s| s.0);
        let journal = Journal::default();
        journal.set_consumer(Consumer::Replication, true);
        journal.set_consumer(Consumer::Olap, true);
        release(&conn, &journal, Consumer::Olap, 4).unwrap();
        assert_eq!(oldest(), Some(1), "replication hasn't released anything");
        release(&conn, &journal, Consumer::Replication, 2).unwrap();
        assert_eq!(oldest(), Some(3), "both are past 2");
        journal.set_consumer(Consumer::Replication, false);
        release(&conn, &journal, Consumer::Olap, 4).unwrap();
        assert_eq!(oldest(), Some(5), "an inactive consumer holds nothing back");
        assert!(journal.others_active(Consumer::Replication));
        assert!(!journal.others_active(Consumer::Olap));
    }

    #[test]
    fn changes_keep_the_final_state_and_drop_transient_documents() {
        let (a, b, c) = (DocId::new_random(3), DocId::new_random(3), DocId::new_random(4));
        let mut ch = Changes::default();
        ch.record("t", &a.0, false, Some(r#"{"x":1}"#.into()));
        ch.record("t", &b.0, true, Some(r#"{"x":2}"#.into()));
        ch.record("u\"q", &c.0, false, Some(r#"{"y":1}"#.into()));
        ch.record("t", &a.0, false, Some(r#"{"x":3}"#.into()));
        ch.record("u\"q", &c.0, false, None); // created and deleted: dropped
        ch.record("t", &b.0, true, None); // existed: a delete
        let entry = JournalEntry { ts: 7, time: 1.5, changes: ch.encode() };
        let parsed = entry.parse_changes().unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!((parsed[0].table.as_str(), parsed[0].id), ("t", a));
        assert_eq!(parsed[0].doc.as_ref().unwrap()["x"], 3);
        assert_eq!((parsed[1].id, parsed[1].doc.is_none()), (b, true));
        assert_eq!(Changes::default().encode(), "[]");
    }
}
