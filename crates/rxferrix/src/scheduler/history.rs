//! The job history: finished jobs moved out of `_scheduled_jobs` into `aux.db` (table `_job_history`).
//!
//! Finished jobs (success, failed, canceled) stay in `_scheduled_jobs` for `SchedulerOptions::history_after` (1 hour)
//! so subscriptions and `ctx.db.get(job)` see their outcome. Then the scheduler's cleanup (`super::runner`) copies each
//! one here (the whole document, as JSON) and deletes it from `data.db`, a batch at a time: the history is written and
//! committed first, so a crash in between leaves the job in both places, and the next cleanup writes the same row
//! again (`INSERT OR REPLACE` by id). The last job of every cron stays in `_scheduled_jobs` (the dashboard shows its
//! state). History rows are deleted `SchedulerOptions::retention` (7 days) after the job finished.
//!
//! Keeping the history in `aux.db` keeps `data.db` (and thus backups and replication snapshots) from growing with the
//! number of jobs run. It is not reactive: the dashboard reads it over HTTP (`GET /api/admin/job-history`), like the
//! execution log.

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::tables::{JobState, ScheduledJob};
use crate::db::journal::JournalEntry;
use crate::id::{DocId, Id};
use crate::runtime::App;
use crate::schema::Doc;

/// A rowid table, not `WITHOUT ROWID`: the B-tree searched by id is the `UNIQUE` index, which holds only ids and
/// rowids, so finding a job never reads another job's `doc` (a job's args and result can be large, and in a `WITHOUT
/// ROWID` table SQLite reads a whole row, overflow pages included, to compare an id with it; see `db::storage` for
/// `documents`, which had the same layout). The other indexes hold the rowid, and a page of the history reads each
/// job's row by it.
macro_rules! job_history_columns {
    () => {
        "(
    id TEXT NOT NULL UNIQUE,         -- the job's id
    completed_at REAL NOT NULL,      -- ms since the unix epoch
    state TEXT NOT NULL,             -- success | failed | canceled
    path TEXT NOT NULL,
    doc TEXT NOT NULL                -- the `_scheduled_jobs` document, as JSON
)"
    };
}

/// The history's indexes, on `$table`. Their names differ from those of earlier versions (`_job_history_by_*`), so a
/// rebuild can create them on the new table while the old one, with its own, is still in use.
macro_rules! job_history_indexes {
    ($table:literal) => {
        concat!(
            "CREATE INDEX IF NOT EXISTS _job_history_completed ON ",
            $table,
            " (completed_at, id);
CREATE INDEX IF NOT EXISTS _job_history_state ON ",
            $table,
            " (state, completed_at, id);
CREATE INDEX IF NOT EXISTS _job_history_path ON ",
            $table,
            " (path, completed_at, id);"
        )
    };
}

const DDL: &str = concat!(
    "CREATE TABLE IF NOT EXISTS _job_history ",
    job_history_columns!(),
    ";\n",
    job_history_indexes!("_job_history")
);

/// While an earlier version's table is rebuilt: the new table, its indexes, and triggers that repeat every write to the
/// old table on the new one, so whoever writes the old table meanwhile (a running server, during a takeover) loses
/// nothing. With `REPLACE`, SQLite deletes the conflicting row without firing delete triggers (`recursive_triggers` is
/// off), so the insert trigger covers it.
const REBUILD_START: &str = concat!(
    "CREATE TABLE IF NOT EXISTS _job_history_rowid ",
    job_history_columns!(),
    ";\n",
    job_history_indexes!("_job_history_rowid"),
    "
CREATE TRIGGER IF NOT EXISTS _job_history_copy_insert AFTER INSERT ON _job_history BEGIN
    INSERT OR REPLACE INTO _job_history_rowid (id, completed_at, state, path, doc)
        VALUES (new.id, new.completed_at, new.state, new.path, new.doc);
END;
CREATE TRIGGER IF NOT EXISTS _job_history_copy_update AFTER UPDATE ON _job_history BEGIN
    DELETE FROM _job_history_rowid WHERE id = old.id;
    INSERT OR REPLACE INTO _job_history_rowid (id, completed_at, state, path, doc)
        VALUES (new.id, new.completed_at, new.state, new.path, new.doc);
END;
CREATE TRIGGER IF NOT EXISTS _job_history_copy_delete AFTER DELETE ON _job_history BEGIN
    DELETE FROM _job_history_rowid WHERE id = old.id;
END;"
);

/// The new table takes the old one's place.
const REBUILD_FINISH: &str = "DROP TRIGGER _job_history_copy_insert;
DROP TRIGGER _job_history_copy_update;
DROP TRIGGER _job_history_copy_delete;
DROP TABLE _job_history;
ALTER TABLE _job_history_rowid RENAME TO _job_history;";

/// Jobs copied per transaction by a rebuild.
const REBUILD_BATCH: i64 = 500;

/// [`ensure_schema`] on the `aux.db` at `path` while a running server uses it: a takeover does this before the
/// handover, so the copy happens while the old server still serves rather than in the pause after it, and a failure
/// abandons the takeover. The copy goes in short transactions with a pause between them, so the old server's writes to
/// `aux.db` (the execution log, the history itself) wait a batch at most. Earlier versions can use the rebuilt table.
/// Nothing if there is no `aux.db` yet.
pub(crate) fn ensure_schema_at(path: &std::path::Path) -> anyhow::Result<()> {
    use rusqlite::OpenFlags;
    if !path.exists() {
        return Ok(());
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    ensure_schema_pausing(&conn, std::time::Duration::from_millis(5))
}

/// Create the history's table in `aux.db`, or rebuild it as a rowid table if an earlier version created it `WITHOUT
/// ROWID` (the jobs are copied in the order they finished, a batch per transaction; a rebuild cut short carries on
/// at the next start).
pub(crate) fn ensure_schema(conn: &Connection) -> anyhow::Result<()> {
    ensure_schema_pausing(conn, std::time::Duration::ZERO)
}

fn ensure_schema_pausing(conn: &Connection, pause: std::time::Duration) -> anyhow::Result<()> {
    let without_rowid: Option<bool> = conn
        .query_row("SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = '_job_history'", [], |r| r.get(0))
        .optional()?;
    if without_rowid != Some(true) {
        conn.execute_batch(DDL)?;
        return Ok(());
    }
    let started = std::time::Instant::now();
    transaction(conn, |conn| Ok(conn.execute_batch(REBUILD_START)?))?;
    // Copy in (completed_at, id) order, through the old table's index on them. A job the triggers copied already is
    // newer than the old table's row was when this started: `OR IGNORE` keeps it.
    let mut after: (f64, String) = (f64::NEG_INFINITY, String::new());
    loop {
        let last: Option<(f64, String)> = transaction(conn, |conn| {
            let last: Option<(f64, String)> = conn
                .query_row(
                    "SELECT completed_at, id FROM _job_history WHERE (completed_at, id) > (?1, ?2)
                     ORDER BY completed_at, id LIMIT 1 OFFSET ?3",
                    params![after.0, after.1, REBUILD_BATCH - 1],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let (to_at, to_id) = last.clone().unwrap_or((f64::INFINITY, String::new()));
            conn.execute(
                "INSERT OR IGNORE INTO _job_history_rowid (id, completed_at, state, path, doc)
                 SELECT id, completed_at, state, path, doc FROM _job_history
                 WHERE (completed_at, id) > (?1, ?2) AND (completed_at, id) <= (?3, ?4)
                 ORDER BY completed_at, id",
                params![after.0, after.1, to_at, to_id],
            )?;
            Ok(last)
        })?;
        match last {
            Some(last) => after = last,
            None => break,
        }
        std::thread::sleep(pause);
    }
    transaction(conn, |conn| Ok(conn.execute_batch(REBUILD_FINISH)?))?;
    tracing::info!(elapsed = ?started.elapsed(), "rebuilt the job history table");
    Ok(())
}

/// `f` in an immediate transaction, rolled back if it fails.
fn transaction<T>(conn: &Connection, f: impl FnOnce(&Connection) -> anyhow::Result<T>) -> anyhow::Result<T> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let result = f(conn).and_then(|v| {
        conn.execute_batch("COMMIT")?;
        Ok(v)
    });
    match result {
        Ok(v) => Ok(v),
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Default and maximum [`HistoryFilter::limit`].
pub const DEFAULT_LIMIT: usize = 50;
pub const MAX_LIMIT: usize = 500;

/// Filter for [`App::job_history`]. Every field is optional; `Default` returns the [`DEFAULT_LIMIT`] most recently
/// finished jobs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct HistoryFilter {
    /// Only jobs that ended in this state.
    pub state: Option<JobState>,
    /// Only jobs of this function.
    pub path: Option<String>,
    /// At most this many jobs (default [`DEFAULT_LIMIT`], capped at [`MAX_LIMIT`]).
    pub limit: Option<usize>,
    /// Only jobs that come after this one, newest first: pass the `completedAt` and `_id` of the last job of the
    /// previous page (both, or neither).
    pub before_completed_at: Option<f64>,
    pub before_id: Option<String>,
}

/// Write `jobs` (finished) into the history, replacing rows with the same id. One transaction.
pub(crate) fn insert(conn: &mut Connection, jobs: &[Doc<ScheduledJob>]) -> anyhow::Result<()> {
    let tx = conn.transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO _job_history (id, completed_at, state, path, doc) VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        for job in jobs {
            let completed_at = job.completed_at.unwrap_or(job.scheduled_at);
            let doc = serde_json::to_string(job)?;
            stmt.execute(params![job.id.to_string(), completed_at, job.state.as_str(), job.path, doc])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Before a follower replays `entries`, which may delete finished jobs: it moves them to its own history, as the server
/// did that made the commits. (With one that may become the primary, the history goes on where it was.)
pub(crate) async fn keep(app: &App, entries: &[JournalEntry]) -> anyhow::Result<()> {
    let table = <ScheduledJob as crate::schema::Table>::NAME;
    if app.options().scheduler.history_after.is_none() || !entries.iter().any(|e| e.changes.contains(table)) {
        return Ok(());
    }
    // What the entries themselves wrote of a job counts, not what is here.
    let mut written = std::collections::HashMap::new();
    let mut deleted = Vec::new();
    for entry in entries.iter().filter(|e| e.changes.contains(table)) {
        for change in entry.parse_raw_changes()?.into_iter().filter(|c| c.table == table) {
            match change.doc {
                Some(doc) => drop(written.insert(change.id, doc)),
                None => deleted.push(change.id),
            }
        }
    }
    if deleted.is_empty() {
        return Ok(());
    }
    let snapshot = app.db().snapshot().await?;
    let mut jobs = Vec::new();
    for id in deleted {
        let doc = match written.remove(&id) {
            Some(doc) => Some(doc),
            None => snapshot.with_conn(|c| crate::db::storage::get_document(c, &DocId::decode(&id)?.0))?,
        };
        let job: Option<Doc<ScheduledJob>> = doc.map(|doc| serde_json::from_str(&doc)).transpose()?;
        jobs.extend(job.filter(|job| job.completed_at.is_some()));
    }
    drop(snapshot);
    let cutoff = app.options().scheduler.retention.map(|r| app.db().clock().now_ms() - r.as_secs_f64() * 1000.0);
    if jobs.is_empty() {
        return Ok(());
    }
    app.logs()
        .write_with(move |conn| {
            insert(conn, &jobs)?;
            cutoff.map(|cutoff| trim(conn, cutoff)).transpose()
        })
        .await?;
    Ok(())
}

/// Delete the jobs that finished before `cutoff` (ms since the epoch). Returns how many.
pub(crate) fn trim(conn: &Connection, cutoff: f64) -> anyhow::Result<usize> {
    Ok(conn.execute("DELETE FROM _job_history WHERE completed_at < ?1", [cutoff])?)
}

fn parse(doc: String) -> rusqlite::Result<Doc<ScheduledJob>> {
    serde_json::from_str(&doc)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e)))
}

fn query(conn: &Connection, f: &HistoryFilter) -> anyhow::Result<Vec<Doc<ScheduledJob>>> {
    let mut sql = String::from("SELECT doc FROM _job_history WHERE 1 = 1");
    let mut args: Vec<rusqlite::types::Value> = Vec::new();
    // Appends `clause` with every `?` replaced by the number of the next parameter.
    let mut arg = |sql: &mut String, clause: &str, v: rusqlite::types::Value| {
        args.push(v);
        sql.push_str(&clause.replace('?', &format!("?{}", args.len())));
    };
    if let Some(state) = f.state {
        arg(&mut sql, " AND state = ?", state.as_str().to_string().into());
    }
    if let Some(path) = &f.path {
        arg(&mut sql, " AND path = ?", path.clone().into());
    }
    match (f.before_completed_at, &f.before_id) {
        (Some(at), Some(id)) => {
            arg(&mut sql, " AND (completed_at < ?", at.into());
            arg(&mut sql, " OR (completed_at = ?", at.into());
            arg(&mut sql, " AND id < ?))", id.clone().into());
        }
        (None, None) => {}
        _ => anyhow::bail!("pass both `beforeCompletedAt` and `beforeId`, or neither"),
    }
    let limit = f.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    arg(&mut sql, " ORDER BY completed_at DESC, id DESC LIMIT ?", (limit as i64).into());
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(args), |r| parse(r.get(0)?))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

impl App {
    /// Finished jobs moved out of `_scheduled_jobs` (see [`crate::scheduler::history`]), most recently finished first.
    pub async fn job_history(&self, filter: HistoryFilter) -> crate::Result<Vec<Doc<ScheduledJob>>> {
        self.logs().with_reader(move |conn| query(conn, &filter)).await
    }

    /// The job `id` from the job history, if it is there.
    pub async fn job_history_get(&self, id: Id<ScheduledJob>) -> crate::Result<Option<Doc<ScheduledJob>>> {
        self.logs()
            .with_reader(move |conn| {
                Ok(conn
                    .query_row("SELECT doc FROM _job_history WHERE id = ?1", [id.to_string()], |r| parse(r.get(0)?))
                    .optional()?)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The table as earlier versions created it.
    const EARLIER_DDL: &str = "
        CREATE TABLE _job_history (
            id TEXT PRIMARY KEY, completed_at REAL NOT NULL, state TEXT NOT NULL, path TEXT NOT NULL, doc TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE INDEX _job_history_by_completed ON _job_history (completed_at, id);
        CREATE INDEX _job_history_by_state ON _job_history (state, completed_at, id);
        CREATE INDEX _job_history_by_path ON _job_history (path, completed_at, id);";

    fn rows(conn: &Connection) -> Vec<(String, f64, String, String, String)> {
        conn.prepare("SELECT id, completed_at, state, path, doc FROM _job_history ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn schema(conn: &Connection) -> Vec<(String, Option<String>)> {
        conn.prepare("SELECT name, sql FROM sqlite_master WHERE tbl_name = '_job_history' ORDER BY name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get::<_, Option<String>>(1)?)))
            .unwrap()
            .map(|r| {
                let (name, sql) = r.unwrap();
                // `ALTER TABLE .. RENAME` writes the new name quoted.
                (name, sql.map(|sql| sql.replace("\"_job_history\"", "_job_history")))
            })
            .collect()
    }

    #[test]
    fn an_earlier_without_rowid_table_is_rebuilt() {
        let fresh = Connection::open_in_memory().unwrap();
        ensure_schema(&fresh).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(EARLIER_DDL).unwrap();
        for i in 0..50 {
            // Now and then a job with a large result.
            let doc = if i % 10 == 0 { "r".repeat(100_000) } else { format!("{{\"n\":{i}}}") };
            let state = if i % 3 == 0 { "failed" } else { "success" };
            conn.execute(
                "INSERT INTO _job_history VALUES (?1, ?2, ?3, ?4, ?5)",
                params![format!("job{i:02}"), 1000.0 - i as f64, state, "app:work", doc],
            )
            .unwrap();
        }
        let before = rows(&conn);
        ensure_schema(&conn).unwrap();
        let wr: bool =
            conn.query_row("SELECT wr FROM pragma_table_list WHERE name = '_job_history'", [], |r| r.get(0)).unwrap();
        assert!(!wr);
        assert_eq!(rows(&conn), before);
        assert_eq!(schema(&conn), schema(&fresh));
        // Rowids follow completion times.
        let first: String =
            conn.query_row("SELECT id FROM _job_history ORDER BY rowid LIMIT 1", [], |r| r.get(0)).unwrap();
        assert_eq!(first, "job49");
        let ids: Vec<String> = conn
            .prepare("SELECT id FROM _job_history WHERE state = 'failed' ORDER BY completed_at DESC, id DESC LIMIT 2")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(ids, ["job00", "job03"]);
        // Again: nothing to do.
        ensure_schema(&conn).unwrap();
        assert_eq!(rows(&conn), before);
    }

    /// A rebuild copies several batches (jobs that finished at the same time included), and keeps what was written to
    /// the old table while it was under way: here, a rebuild cut short after its first step, then writes, then the
    /// next start.
    #[test]
    fn a_rebuild_keeps_writes_made_while_it_runs() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(EARLIER_DDL).unwrap();
        let n = 3 * REBUILD_BATCH + 7;
        for i in 0..n {
            conn.execute(
                "INSERT INTO _job_history VALUES (?1, ?2, 'success', 'app:work', ?3)",
                params![format!("job{i:04}"), (i / 3) as f64, format!("{{\"n\":{i}}}")],
            )
            .unwrap();
        }
        conn.execute_batch(REBUILD_START).unwrap();
        // The old table is written meanwhile: a new job, a job written again, a job trimmed.
        conn.execute("INSERT OR REPLACE INTO _job_history VALUES ('job9999', 1e9, 'failed', 'app:late', '{}')", [])
            .unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO _job_history VALUES ('job0005', 1, 'failed', 'app:work', '{\"again\":1}')",
            [],
        )
        .unwrap();
        conn.execute("UPDATE _job_history SET state = 'canceled' WHERE id = 'job0010'", []).unwrap();
        conn.execute("DELETE FROM _job_history WHERE id = 'job0001'", []).unwrap();
        let before = rows(&conn);
        assert_eq!(before.len() as i64, n);
        ensure_schema(&conn).unwrap();
        assert_eq!(rows(&conn), before);
        let left: i64 = conn
            .query_row("SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '_job_history_copy%' OR name = '_job_history_rowid'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0);
    }

    /// A takeover rebuilds the history in the running server's `aux.db`, which that server keeps writing (the way
    /// earlier versions write it: `INSERT OR REPLACE` by id); it creates no `aux.db` where there is none.
    #[test]
    fn a_running_servers_history_is_rebuilt_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aux.db");
        ensure_schema_at(&path).unwrap();
        assert!(!path.exists());
        let running = Connection::open(&path).unwrap();
        running.pragma_update(None, "journal_mode", "WAL").unwrap();
        running.execute_batch(EARLIER_DDL).unwrap();
        let write = |id: &str, doc: &str| {
            running
                .execute(
                    "INSERT OR REPLACE INTO _job_history (id, completed_at, state, path, doc) VALUES (?1, 1, 'success', 'app:work', ?2)",
                    params![id, doc],
                )
                .unwrap()
        };
        write("job1", "{}");
        ensure_schema_at(&path).unwrap();
        let wr: bool = running
            .query_row("SELECT wr FROM pragma_table_list WHERE name = '_job_history'", [], |r| r.get(0))
            .unwrap();
        assert!(!wr);
        write("job1", "{\"again\":1}");
        write("job2", "{}");
        let docs: Vec<(String, String)> = running
            .prepare("SELECT id, doc FROM _job_history ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(docs, [("job1".into(), "{\"again\":1}".into()), ("job2".into(), "{}".into())]);
    }

    /// How long a rebuild of a large history takes, at startup and during a takeover (with the old server writing
    /// `aux.db` meanwhile: how long its writes wait). `JOBS` jobs (default 1M) of about 300 bytes, one in 200 with a
    /// 20 KB result.
    #[test]
    #[ignore = "measurement; run with --ignored --nocapture"]
    fn bench_job_history_rebuild() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};
        let jobs: usize = std::env::var("JOBS").ok().and_then(|n| n.parse().ok()).unwrap_or(1_000_000);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aux.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "journal_mode", "WAL").unwrap();
            conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
            conn.execute_batch(EARLIER_DDL).unwrap();
            conn.execute_batch("CREATE TABLE exec_log (at REAL, line TEXT); BEGIN").unwrap();
            let large = format!("{{\"result\":\"{}\"}}", "r".repeat(20_000));
            let mut insert = conn.prepare("INSERT INTO _job_history VALUES (?1, ?2, ?3, ?4, ?5)").unwrap();
            for i in 0..jobs {
                let doc = if i % 200 == 0 {
                    large.clone()
                } else {
                    format!("{{\"n\":{i},\"args\":\"{}\"}}", "a".repeat(260))
                };
                let state = ["success", "success", "failed", "canceled"][i % 4];
                // In random id order, as job ids are.
                let id = format!("{:016x}", (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                insert.execute(params![id, (i / 3) as f64, state, format!("app:work{}", i % 20), doc]).unwrap();
            }
            drop(insert);
            conn.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        }
        let size = std::fs::metadata(&path).unwrap().len();
        let copy = dir.path().join("copy.db");
        std::fs::copy(&path, &copy).unwrap();
        println!("{jobs} jobs, aux.db {} MB", size >> 20);

        let started = Instant::now();
        ensure_schema(&Connection::open(&copy).unwrap()).unwrap();
        println!("startup rebuild: {:?}", started.elapsed());

        // A takeover: the old server writes the execution log and the history meanwhile.
        let stop = AtomicBool::new(false);
        let (rebuild, (writes, worst)) = std::thread::scope(|s| {
            let writer = s.spawn(|| {
                let conn = Connection::open(&path).unwrap();
                conn.pragma_update(None, "busy_timeout", 5000).unwrap();
                let (mut writes, mut worst) = (0u64, Duration::ZERO);
                while !stop.load(Ordering::Relaxed) {
                    let t = Instant::now();
                    conn.execute("INSERT INTO exec_log VALUES (1, 'x')", []).unwrap();
                    conn.execute(
                        "INSERT OR REPLACE INTO _job_history VALUES (?1, 1e12, 'success', 'app:late', '{}')",
                        [format!("late{writes}")],
                    )
                    .unwrap();
                    worst = worst.max(t.elapsed());
                    writes += 1;
                    std::thread::sleep(Duration::from_millis(2));
                }
                (writes, worst)
            });
            let t = Instant::now();
            ensure_schema_at(&path).unwrap();
            let rebuild = t.elapsed();
            stop.store(true, Ordering::Relaxed);
            (rebuild, writer.join().unwrap())
        });
        println!("takeover rebuild: {rebuild:?}; {writes} writes meanwhile, the slowest took {worst:?}");
        let conn = Connection::open(&path).unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM _job_history", [], |r| r.get(0)).unwrap();
        assert_eq!(n as u64, jobs as u64 + writes);
    }
}
