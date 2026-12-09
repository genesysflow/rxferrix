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
use crate::id::Id;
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

const DDL: &str = concat!(
    "CREATE TABLE IF NOT EXISTS _job_history ",
    job_history_columns!(),
    ";
CREATE INDEX IF NOT EXISTS _job_history_by_completed ON _job_history (completed_at, id);
CREATE INDEX IF NOT EXISTS _job_history_by_state ON _job_history (state, completed_at, id);
CREATE INDEX IF NOT EXISTS _job_history_by_path ON _job_history (path, completed_at, id);
"
);

/// [`ensure_schema`] on the `aux.db` at `path` while a running server uses it: a takeover does this before the
/// handover, so the copy happens while the old server still serves (it can use the rebuilt table) rather than in the
/// pause after it, and a failure abandons the takeover. Meanwhile the old server's writes to `aux.db` wait (its busy
/// timeout is 5 s). Nothing if there is no `aux.db` yet.
pub(crate) fn ensure_schema_at(path: &std::path::Path) -> anyhow::Result<()> {
    use rusqlite::OpenFlags;
    if !path.exists() {
        return Ok(());
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    ensure_schema(&conn)
}

/// Create the history's table in `aux.db`, or rebuild it as a rowid table if an earlier version created it `WITHOUT
/// ROWID` (one transaction; the jobs are copied in the order they finished).
pub(crate) fn ensure_schema(conn: &Connection) -> anyhow::Result<()> {
    conn.execute_batch(DDL)?;
    let without_rowid: bool =
        conn.query_row("SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = '_job_history'", [], |r| {
            r.get(0)
        })?;
    if without_rowid {
        let started = std::time::Instant::now();
        conn.execute_batch(concat!(
            "BEGIN IMMEDIATE;
             CREATE TABLE _job_history_rowid ",
            job_history_columns!(),
            ";
             INSERT INTO _job_history_rowid (id, completed_at, state, path, doc)
                 SELECT id, completed_at, state, path, doc FROM _job_history ORDER BY completed_at, id;
             DROP TABLE _job_history;
             ALTER TABLE _job_history_rowid RENAME TO _job_history;"
        ))?;
        // The new table's indexes, then commit (or roll everything back).
        match conn.execute_batch(DDL).and_then(|()| conn.execute_batch("COMMIT")) {
            Ok(()) => tracing::info!(elapsed = ?started.elapsed(), "rebuilt the job history table"),
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.into());
            }
        }
    }
    Ok(())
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
}
