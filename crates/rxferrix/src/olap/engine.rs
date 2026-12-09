//! The DuckDB copy (feature `olap`): open and lock down, follow the journal, rebuild tables next to the ones queries
//! read, run sandboxed queries. See the module docs of `crate::olap` and docs/CONTRACT.md §1.11.
//!
//! Tables in `olap.duckdb`: one per copied rxferrix table, plus `_rxferrix_meta` (`copy_id`, `applied_ts`: the copy
//! reflects every commit up to it), `_rxferrix_tables` (each table's fingerprint and applied ts) and `_rxferrix_plans`
//! (how each table's documents become rows, so a table whose type changed can be followed until its new copy is
//! ready). Documents on their way in are staged in temporary tables of the writer's connection, which queries can't
//! see.
//!
//! **Rebuilds** happen next to the tables queries read: a table is copied into `_rxferrix_rebuild_<name>` in chunks,
//! each from a fresh snapshot (so no read transaction is held for a whole table), while the journal's batches keep
//! being applied to it as well. Applying a document is an upsert by id, so once the cursor has passed the snapshot of
//! the last chunk the new copy matches the data, and it is swapped in by a rename in one transaction. When one table
//! changed, the others keep following meanwhile; when every table is rebuilt (no copy, a restore, falling behind), the
//! old copy is still served, as of its commit, unless it is of another database.
//!
//! All work runs on blocking threads, one step at a time (`running`); queries use their own connections and see whole
//! transactions.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use duckdb::{Config, Connection, params};
use rusqlite::OptionalExtension as _;
use serde_json::Value;
use tokio::sync::{Semaphore, watch};

use super::columns::{MISMATCHES, TablePlan, copied, ident, literal};
use super::{
    OlapColumn, OlapExport, OlapExportFormat, OlapOptions, OlapQueryStats, OlapRebuildStatus, OlapStatus,
    OlapTableStatus, OlapValue, Rows,
};
use crate::UserError;
use crate::db::journal::{self, Consumer};
use crate::db::storage;
use crate::id::DocId;
use crate::runtime::{App, WeakApp};

/// Documents on their way in (a temporary table of the writer's connection).
const STAGE: &str = "_rxferrix_batch";
/// The prefix of a table being rebuilt: a copied table's name starts with `_` only if it is a system table, never
/// with `_rxferrix`.
const SHADOW: &str = "_rxferrix_rebuild_";
/// Journal rows read per batch, and their bytes; also the most JSON a rebuild chunk reads at once.
const BATCH_ENTRIES: usize = 2000;
const BATCH_BYTES: usize = 32 << 20;
/// Batches applied (at most) before each rebuild chunk, so the copy keeps up while a table is rebuilt.
const CATCH_UP_BATCHES: usize = 8;
/// How often the journal is released (rows trimmed) while applying.
const RELEASE_EVERY: Duration = Duration::from_secs(1);
/// Commits released per hold of the writer lock: writes wait while rows are deleted, so a big backlog goes in steps.
const RELEASE_CHUNK: u64 = 2048;
/// How often the waiting journal's size is compared with `max_lag_bytes`.
const LAG_CHECK_EVERY: Duration = Duration::from_secs(5);

fn shadow_name(table: &str) -> String {
    format!("{SHADOW}{table}")
}

/// A table queries read.
struct Live {
    /// How documents become its rows. `None` for a table copied by an earlier version that kept no plan: it can't be
    /// followed, so the whole copy is rebuilt (and this one served until then).
    plan: Option<TablePlan>,
    columns: Vec<OlapColumn>,
    rows: u64,
    /// No row has a greater id: a document with a greater one can't be in the table yet.
    max_id: Option<String>,
    /// Values written into the table that didn't fit their column (`NULL` instead), per column.
    mismatches: BTreeMap<String, u64>,
}

/// A table being built next to the one queries read.
struct Shadow {
    plan: TablePlan,
    number: u32,
    why: String,
    /// The table exists (it is created before the first batch or chunk).
    created: bool,
    /// The last document copied, by id: chunks go in id order.
    copied_to: Option<DocId>,
    /// Every chunk is copied.
    copied_all: bool,
    /// The newest snapshot a chunk came from: the table matches the data once the cursor has passed it.
    snapshot_ts: u64,
    /// Documents batches wrote beyond `copied_to` (encoded ids): the chunk that covers them replaces them.
    ahead: HashSet<String>,
    copied: u64,
    max_id: Option<String>,
    /// Part of a rebuild of every table that keeps following the data: counted once, when its last table is in.
    whole: bool,
}

impl Shadow {
    fn new(plan: TablePlan, number: u32, why: &str) -> Shadow {
        Shadow {
            plan,
            number,
            why: why.to_string(),
            created: false,
            copied_to: None,
            copied_all: false,
            snapshot_ts: 0,
            ahead: HashSet::new(),
            copied: 0,
            max_id: None,
            whole: false,
        }
    }
}

/// Rebuild every table.
#[derive(Clone)]
struct FullRequest {
    why: String,
    /// The copy is not of this database (no copy, a restore): stop serving it.
    discard: bool,
}

struct State {
    /// The last error of the follow loop (retried).
    error: Option<String>,
    copy_id: String,
    /// The tables queries read, all at `live_ts`.
    live: BTreeMap<String, Live>,
    /// Queries may read `live` (else: why not).
    unserved: Option<String>,
    /// `live` receives the journal's batches (not while a full rebuild replaces it).
    following: bool,
    live_ts: u64,
    /// Commit time (ms) of `live_ts` (0: unknown).
    live_time: f64,
    /// Commit time (ms) of the first commit `live` doesn't have, kept when a full rebuild lets the journal go.
    behind_since: Option<f64>,
    /// The journal is applied up to here: to every table being built, and to `live` while it follows.
    cursor: u64,
    cursor_time: f64,
    shadows: BTreeMap<String, Shadow>,
    /// The documents copied by the tables of a requested rebuild of every table already swapped in (its progress).
    whole_copied: u64,
    /// Every table is being rebuilt, for this reason.
    full: Option<String>,
    request: Option<FullRequest>,
    rows_applied: u64,
    rebuilds: u64,
    last_release: Option<Instant>,
    /// The newest ts released to the journal (rows up to it may be gone).
    released: u64,
    last_lag_check: Option<Instant>,
}

pub(super) struct Engine {
    options: OlapOptions,
    path: PathBuf,
    /// The tables the copy should have (from the catalog), with their table numbers.
    targets: Vec<(TablePlan, u32)>,
    /// The connection that writes, used by one step at a time.
    writer: Arc<Mutex<Connection>>,
    /// Queries clone their connections from this one.
    base: Mutex<Connection>,
    state: Mutex<State>,
    running: tokio::sync::Mutex<()>,
    /// `live_ts`, for `at_least`.
    applied: watch::Sender<u64>,
    permits: Arc<Semaphore>,
    export_permits: Arc<Semaphore>,
    stats: Mutex<OlapQueryStats>,
}

fn unavailable(why: impl std::fmt::Display) -> crate::Error {
    UserError::new("olap_unavailable", format!("The analytics copy is not available yet: {why}")).into()
}

fn query_failed(e: impl std::fmt::Display) -> crate::Error {
    let mut message = e.to_string();
    // DuckDB suggests settings a query can't change (`SET memory_limit`, `PRAGMA temp_directory`): name the server's.
    if message.contains("max_temp_directory_size") {
        message.push_str(
            "\n\nThe disk space a query may spill to is the server's --olap-temp-limit (OlapOptions::max_temp_bytes); \
             queries can't change settings.",
        );
    } else if message.contains("Out of Memory") {
        message.push_str(
            "\n\nThe analytics copy's memory is the server's --olap-memory (OlapOptions::memory_limit; a quarter of \
             the machine's by default); queries can't change settings.",
        );
    }
    UserError::new("olap_query_failed", message).into()
}

fn timeout(message: String) -> crate::Error {
    UserError::new("olap_timeout", message).into()
}

/// The memory of this machine, or of the cgroup the process runs in when that is less (Linux).
fn system_memory() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let total = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        let line = m.lines().find(|l| l.starts_with("MemTotal:"))?;
        Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? * 1024)
    })?;
    let limit = |p: &str| std::fs::read_to_string(p).ok().and_then(|s| s.trim().parse::<u64>().ok());
    // cgroup v2: the least limit of the process's group (`0::/path`) and its ancestors (a capped slice above an
    // uncapped service caps it too; "max" is none); v1: the memory controller's.
    let v2 = std::fs::read_to_string("/proc/self/cgroup").ok().and_then(|c| {
        let path = c.lines().find_map(|l| l.strip_prefix("0::"))?.trim_end_matches('/').to_string();
        let mut groups = vec![String::new()];
        for part in path.split('/').filter(|p| !p.is_empty()) {
            groups.push(format!("{}/{part}", groups.last().unwrap()));
        }
        groups.iter().filter_map(|g| limit(&format!("/sys/fs/cgroup{g}/memory.max"))).min()
    });
    let v1 = limit("/sys/fs/cgroup/memory/memory.limit_in_bytes");
    Some([Some(total), v2, v1].into_iter().flatten().filter(|&b| b > 0).min().unwrap_or(total))
}

/// Open `olap.duckdb`, recreating it if it can't be opened (it is derived data).
fn open_file(path: &Path, options: &OlapOptions) -> anyhow::Result<Connection> {
    let config = || -> anyhow::Result<Config> {
        let threads =
            options.threads.unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()).div_ceil(2));
        let mut c = Config::default()
            .with("threads", threads.max(1).to_string())?
            .with("temp_directory", path.with_extension("duckdb.tmp").to_string_lossy())?
            .with("max_temp_directory_size", format!("{}B", options.max_temp_bytes))?;
        if let Some(bytes) = options.memory_limit.or_else(|| system_memory().map(|m| m / 4)) {
            c = c.with("memory_limit", format!("{bytes}B"))?;
        }
        Ok(c)
    };
    let conn = match Connection::open_with_flags(path, config()?) {
        Ok(conn) => conn,
        // Another process has it open (a DuckDB shell, say): not a reason to throw the copy away.
        Err(e) if e.to_string().contains("lock") => {
            return Err(anyhow::anyhow!(e).context(format!("{} is in use by another process", path.display())));
        }
        Err(e) => {
            tracing::warn!("olap: {} can't be opened ({e}); starting a new copy", path.display());
            for p in [path.to_path_buf(), path.with_extension("duckdb.wal")] {
                let _ = std::fs::remove_file(p);
            }
            Connection::open_with_flags(path, config()?)?
        }
    };
    in_utc(&conn)?;
    Ok(conn)
}

/// Time zones (ICU, compiled in) default to the machine's: UTC instead, for every connection of the database, before
/// anything is written (casting a document's `TIMESTAMPTZ` to the columns' UTC `TIMESTAMP` follows it), and so that
/// `now()::DATE` or `AT TIME ZONE` mean the same on every server. Queries can't change it (`lock_configuration`).
fn in_utc(conn: &Connection) -> duckdb::Result<()> {
    conn.execute_batch("SET GLOBAL TimeZone = 'UTC'")
}

fn meta(conn: &Connection, key: &str) -> anyhow::Result<Option<String>> {
    let mut stmt = conn.prepare("SELECT v FROM _rxferrix_meta WHERE k = ?")?;
    let mut rows = stmt.query([key])?;
    Ok(match rows.next()? {
        Some(r) => Some(r.get(0)?),
        None => None,
    })
}

/// The commit the tables queries read reflect, and its time (one statement: both keys exist, see `open`).
fn set_applied(conn: &Connection, ts: u64, time: f64) -> anyhow::Result<()> {
    let updated = conn
        .prepare_cached(
            "UPDATE _rxferrix_meta SET v = CASE k WHEN 'applied_ts' THEN ?1 ELSE ?2 END
             WHERE k IN ('applied_ts', 'applied_time')",
        )?
        .execute([ts.to_string(), time.to_string()])?;
    if updated != 2 {
        set_meta(conn, "applied_ts", &ts.to_string())?;
        set_meta(conn, "applied_time", &time.to_string())?;
    }
    Ok(())
}

/// `_rxferrix_meta` key: why every table is being rebuilt while the copy keeps following (see `create_shadows`).
const WHOLE_REBUILD: &str = "rebuild_following";

fn set_meta(conn: &Connection, key: &str, value: &str) -> anyhow::Result<()> {
    // An UPDATE leaves the key's index alone (`INSERT OR REPLACE` deletes and inserts): ~1ms less on every batch.
    if conn.prepare_cached("UPDATE _rxferrix_meta SET v = ? WHERE k = ?")?.execute([value, key])? == 0 {
        conn.execute("INSERT INTO _rxferrix_meta VALUES (?, ?)", [key, value])?;
    }
    Ok(())
}

/// A table's columns, as DuckDB has them.
fn table_columns(conn: &Connection, table: &str) -> anyhow::Result<Vec<OlapColumn>> {
    let mut stmt = conn.prepare(
        "SELECT column_name, data_type FROM duckdb_columns()
         WHERE database_name = current_database() AND schema_name = 'main' AND table_name = ? ORDER BY column_index",
    )?;
    let rows = stmt.query_map([table], |r| Ok(OlapColumn { name: r.get(0)?, type_name: r.get(1)? }))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// A table's rows and greatest id.
fn table_size(conn: &Connection, table: &str) -> anyhow::Result<(u64, Option<String>)> {
    let (n, max): (i64, Option<String>) =
        conn.query_row(&format!("SELECT count(*), max(_id) FROM {}", ident(table)), [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    Ok((n as u64, max))
}

fn mismatches_json(m: &BTreeMap<String, u64>) -> String {
    serde_json::to_string(m).unwrap_or_else(|_| "{}".into())
}

/// A table's stored plan: (fingerprint, plan, counts of values that didn't fit).
type StoredPlan = (String, Option<TablePlan>, BTreeMap<String, u64>);

/// What `open` reads from the file.
struct Existing {
    copy_id: Option<String>,
    cursor: u64,
    /// The time of the commit at `cursor` (0: unknown, a copy made by an earlier version).
    cursor_time: f64,
    /// A requested rebuild of every table that was under way.
    whole: Option<String>,
    /// name → (fingerprint, applied ts)
    tables: HashMap<String, (String, u64)>,
    /// name → (fingerprint, plan, mismatches)
    plans: HashMap<String, StoredPlan>,
}

impl Engine {
    pub(super) async fn open(app: &App) -> crate::Result<Arc<Engine>> {
        let options = app.options().olap.clone();
        let path = app.dir().join(super::FILE);
        let mut targets: Vec<(TablePlan, u32)> = app
            .db()
            .catalog()
            .tables()
            .filter(|t| copied(&t.name))
            .filter_map(|t| t.def.as_ref().map(|d| (TablePlan::new(&t.name, &(d.shape)()), t.number)))
            .collect();
        targets.sort_by(|a, b| a.0.name.cmp(&b.0.name));
        let snapshot = app.db().snapshot().await?;
        let (sqlite_id, sqlite_ts) = snapshot.with_conn(|c| {
            let id: Option<String> =
                c.query_row("SELECT v FROM _meta WHERE k = ?1", [journal::META_OLAP_ID], |r| r.get(0)).ok();
            Ok((id, storage::read_meta_u64(c, storage::META_TS)?))
        })?;
        drop(snapshot);
        let (conn, existing) = {
            let (path, options) = (path.clone(), options.clone());
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let conn = open_file(&path, &options)?;
                conn.execute_batch(&format!(
                    "CREATE TABLE IF NOT EXISTS _rxferrix_meta (k VARCHAR PRIMARY KEY, v VARCHAR);
                     CREATE TABLE IF NOT EXISTS _rxferrix_tables (name VARCHAR PRIMARY KEY, fingerprint VARCHAR, applied_ts BIGINT);
                     CREATE TABLE IF NOT EXISTS _rxferrix_plans (name VARCHAR PRIMARY KEY, fingerprint VARCHAR, plan VARCHAR, mismatches VARCHAR);
                     CREATE TEMP TABLE {STAGE} (tgt INTEGER, id VARCHAR, ts BIGINT, doc VARCHAR, extra VARCHAR, replace BOOLEAN);"
                ))?;
                // Tables a rebuild left behind (it starts over).
                let leftovers: Vec<String> = conn
                    .prepare(&format!(
                        "SELECT table_name FROM duckdb_tables() WHERE NOT temporary AND schema_name = 'main'
                         AND starts_with(table_name, {})",
                        literal(SHADOW)
                    ))?
                    .query_map([], |r| r.get(0))?
                    .collect::<Result<_, _>>()?;
                for t in leftovers {
                    conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", ident(&t)))?;
                }
                let copy_id = meta(&conn, "copy_id")?;
                let whole = meta(&conn, WHOLE_REBUILD)?;
                let cursor = meta(&conn, "applied_ts")?.and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
                let cursor_time = meta(&conn, "applied_time")?.and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
                let mut tables = HashMap::new();
                {
                    let mut stmt = conn.prepare("SELECT name, fingerprint, applied_ts FROM _rxferrix_tables")?;
                    let mut rows = stmt.query([])?;
                    while let Some(r) = rows.next()? {
                        tables.insert(r.get::<_, String>(0)?, (r.get::<_, String>(1)?, r.get::<_, i64>(2)? as u64));
                    }
                }
                let mut plans = HashMap::new();
                {
                    let mut stmt = conn.prepare("SELECT name, fingerprint, plan, mismatches FROM _rxferrix_plans")?;
                    let mut rows = stmt.query([])?;
                    while let Some(r) = rows.next()? {
                        let plan: Option<TablePlan> =
                            r.get::<_, Option<String>>(2)?.and_then(|p| serde_json::from_str(&p).ok());
                        // An earlier version's counts (of every value written, not of the rows holding one) aren't
                        // kept: its table, without `_mismatches`, is rebuilt and recounted.
                        let mismatches = r
                            .get::<_, Option<String>>(3)?
                            .and_then(|m| serde_json::from_str(&m).ok())
                            .filter(|_| plan.as_ref().is_some_and(TablePlan::has_mismatches))
                            .unwrap_or_default();
                        plans.insert(r.get::<_, String>(0)?, (r.get::<_, String>(1)?, plan, mismatches));
                    }
                }
                Ok((conn, Existing { copy_id, cursor, cursor_time, whole, tables, plans }))
            })
            .await??
        };
        let Existing { copy_id: duck_id, cursor: duck_cursor, cursor_time: duck_time, whole, tables: existing, plans } =
            existing;

        // Whether the copy can be served at all.
        let mut discard = match (&duck_id, &sqlite_id) {
            (None, _) => Some("there is no copy yet".to_string()),
            (Some(d), Some(s)) if d == s => None,
            (Some(_), _) => Some("the database was restored or replaced since the copy was made".to_string()),
        };
        if discard.is_none() && duck_cursor > sqlite_ts {
            discard = Some(format!("the copy is at commit {duck_cursor}, beyond the database's {sqlite_ts}"));
        }
        if discard.is_none() && existing.values().any(|(_, applied)| *applied != duck_cursor) {
            discard = Some("its tables are at different commits".to_string());
        }
        let copy_id = match (&discard, duck_id) {
            (None, Some(id)) => id,
            _ => DocId::new_random(0).encode(),
        };
        let target_names: HashSet<&str> = targets.iter().map(|(p, _)| p.name.as_str()).collect();
        // Tables the copy no longer has (dropped now, unless the whole copy is replaced anyway).
        let stale: Vec<String> = if discard.is_none() {
            existing.keys().filter(|n| !target_names.contains(n.as_str())).cloned().collect()
        } else {
            Vec::new()
        };
        let mut request = discard.clone().map(|why| FullRequest { why, discard: true });
        if discard.is_none() {
            // Commits the journal no longer has (or never had): the copy can't follow from where it is.
            let snapshot = app.db().snapshot().await?;
            let first = snapshot.with_conn(|c| {
                Ok(c.query_row(
                    "SELECT ts FROM _journal WHERE ts > ?1 ORDER BY ts LIMIT 1",
                    [duck_cursor as i64],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?)
            })?;
            if let Some(why) = journal_gap(snapshot.ts, duck_cursor, first.map(|t| t as u64)) {
                request = Some(FullRequest { why, discard: false });
            }
        }
        let mut shadows = BTreeMap::new();
        // name → the plan to follow it with (None: unknown)
        let mut followed: BTreeMap<String, Option<TablePlan>> = BTreeMap::new();
        for name in existing.keys().filter(|n| !stale.contains(n)) {
            let fp = &existing[name].0;
            let stored = plans.get(name).filter(|(pfp, _, _)| pfp == fp).and_then(|(_, p, _)| p.clone());
            let target = targets.iter().find(|(p, _)| &p.name == name).map(|(p, _)| p);
            // A plan with the same fingerprint as the target is the target's plan.
            let plan = stored.or_else(|| target.filter(|t| &t.fingerprint == fp).cloned());
            followed.insert(name.clone(), plan);
        }
        if discard.is_none() {
            for (plan, number) in &targets {
                match existing.get(&plan.name) {
                    Some((fp, _)) if *fp == plan.fingerprint => {}
                    Some(_) if followed.get(&plan.name).is_some_and(Option::is_some) => {
                        shadows.insert(plan.name.clone(), Shadow::new(plan.clone(), *number, "its shape changed"));
                    }
                    Some(_) => {
                        request.get_or_insert(FullRequest {
                            why: "the copy was made by an earlier version, whose columns differ".into(),
                            discard: false,
                        });
                    }
                    None => {
                        shadows.insert(plan.name.clone(), Shadow::new(plan.clone(), *number, "it is new"));
                    }
                }
            }
        }
        // A requested rebuild of every table, interrupted: it starts over (unless the whole copy is rebuilt anyway).
        if let Some(why) = whole.filter(|_| request.is_none()) {
            for (plan, number) in &targets {
                shadows.entry(plan.name.clone()).or_insert_with(|| Shadow::new(plan.clone(), *number, &why)).whole =
                    true;
            }
        }
        let (conn, base, live) = {
            let plans_to_store: Vec<(String, TablePlan)> = followed
                .iter()
                .filter(|(n, p)| p.is_some() && !plans.get(*n).is_some_and(|(_, stored, _)| stored.is_some()))
                .filter_map(|(n, p)| p.clone().map(|p| (n.clone(), p)))
                .collect();
            let mismatches: HashMap<String, BTreeMap<String, u64>> =
                plans.iter().map(|(n, (_, _, m))| (n.clone(), m.clone())).collect();
            tokio::task::spawn_blocking(move || -> anyhow::Result<(Connection, Connection, BTreeMap<String, Live>)> {
                for name in &stale {
                    conn.execute_batch(&format!(
                        "BEGIN; DROP TABLE IF EXISTS {}; DELETE FROM _rxferrix_tables WHERE name = {n};
                         DELETE FROM _rxferrix_plans WHERE name = {n}; COMMIT;",
                        ident(name),
                        n = literal(name)
                    ))?;
                }
                for (name, plan) in &plans_to_store {
                    conn.execute(
                        "INSERT OR REPLACE INTO _rxferrix_plans VALUES (?, ?, ?, ?)",
                        params![name, plan.fingerprint, serde_json::to_string(plan)?, "{}"],
                    )?;
                }
                let mut live = BTreeMap::new();
                for (name, plan) in followed {
                    let (rows, max_id) = table_size(&conn, &name)?;
                    let columns = table_columns(&conn, &name)?;
                    let mismatches = mismatches.get(&name).cloned().unwrap_or_default();
                    live.insert(name, Live { plan, columns, rows, max_id, mismatches });
                }
                // The sandbox, for every connection of this database: no files, network or extensions, and the
                // configuration can't be changed back (`query` only runs single SELECTs on top of this).
                conn.execute_batch(
                    "SET enable_external_access = false;
                     SET autoinstall_known_extensions = false;
                     SET autoload_known_extensions = false;
                     SET lock_configuration = true;",
                )?;
                let base = conn.try_clone()?;
                // Batches prepare a few statements per table (`insert_rows`), rebuilds as many for each new table.
                conn.set_prepared_statement_cache_capacity(256);
                Ok((conn, base, live))
            })
            .await??
        };
        let (cursor, cursor_time) = if discard.is_some() { (0, 0.0) } else { (duck_cursor, duck_time) };
        let why = request.as_ref().map(|r| r.why.clone()).or_else(|| shadows.values().next().map(|s| s.why.clone()));
        tracing::info!(
            file = %path.display(),
            tables = targets.len(),
            cursor,
            rebuild = why.as_deref().unwrap_or("no"),
            "olap: analytics copy opened"
        );
        let (applied, _) = watch::channel(cursor);
        Ok(Arc::new(Engine {
            permits: Arc::new(Semaphore::new(options.max_concurrent_queries.max(1))),
            export_permits: Arc::new(Semaphore::new(options.max_concurrent_exports.max(1))),
            stats: Mutex::new(OlapQueryStats::default()),
            options,
            path,
            targets,
            writer: Arc::new(Mutex::new(conn)),
            base: Mutex::new(base),
            state: Mutex::new(State {
                error: None,
                copy_id,
                live,
                unserved: discard,
                following: true,
                live_ts: cursor,
                live_time: cursor_time,
                behind_since: None,
                whole_copied: 0,
                cursor,
                cursor_time,
                shadows,
                full: None,
                request,
                rows_applied: 0,
                rebuilds: 0,
                last_release: None,
                released: cursor,
                last_lag_check: None,
            }),
            running: tokio::sync::Mutex::new(()),
            applied,
        }))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Rebuild every table next to the ones queries read, which keep following the data; each replaces its old
    /// version when complete (like a table whose shape changed). A copy that can't be followed meanwhile (not served
    /// yet, a table without a plan, a full rebuild already under way or asked for) is rebuilt whole instead.
    pub(super) fn request_rebuild_following(&self, why: &str) {
        let following = {
            let mut st = self.state();
            let st = &mut *st;
            let followable = st.unserved.is_none()
                && st.following
                && st.full.is_none()
                && st.request.is_none()
                && st.live.values().all(|l| l.plan.is_some());
            if followable {
                for (plan, number) in &self.targets {
                    st.shadows
                        .entry(plan.name.clone())
                        .or_insert_with(|| Shadow::new(plan.clone(), *number, why))
                        .whole = true;
                }
            }
            followable
        };
        if !following {
            self.request_rebuild(why);
        }
    }

    /// Rebuild every table; the copy queries read stays served (as of its commit) until the new one replaces it.
    pub(super) fn request_rebuild(&self, why: &str) {
        {
            let mut st = self.state();
            if st.request.is_some() {
                return;
            }
            st.request = Some(FullRequest { why: why.to_string(), discard: false });
        }
        self.frozen_changed();
    }

    /// One unit of work: start a requested full rebuild; else apply journal batches until caught up (a few at most),
    /// copy one chunk of a table being rebuilt, and swap in what is complete. Returns whether it did anything.
    pub(super) async fn step(&self, app: &App) -> crate::Result<bool> {
        let request = self.state().request.take();
        if let Some(request) = request {
            // Failing before the rebuild is set up (the database busy, say), it is still to do: tables without a plan
            // can't be followed meanwhile.
            if let Err(e) = self.start_full(app, request.clone()).await {
                let mut st = self.state();
                if st.request.is_none() {
                    st.request = Some(request);
                }
                return Err(e);
            }
            return Ok(true);
        }
        self.create_shadows().await?;
        let mut worked = false;
        for _ in 0..CATCH_UP_BATCHES {
            if !self.apply(app).await? {
                break;
            }
            worked = true;
            if self.state().request.is_some() {
                return Ok(true);
            }
        }
        // A rebuild requested meanwhile (`request_rebuild_following`) has no table yet: the next step creates it.
        let next = self.state().shadows.iter().find(|(_, s)| s.created && !s.copied_all).map(|(n, _)| n.clone());
        if let Some(name) = next {
            self.copy_chunk(app, &name).await?;
            worked = true;
        }
        worked |= self.swap_ready().await?;
        Ok(worked)
    }

    /// Whether everything is done: served, following, nothing being rebuilt.
    fn settled(&self) -> bool {
        let st = self.state();
        st.unserved.is_none() && st.following && st.shadows.is_empty() && st.request.is_none() && st.full.is_none()
    }

    async fn start_full(&self, app: &App, request: FullRequest) -> crate::Result<()> {
        tracing::info!(reason = request.why, "olap: rebuilding every table");
        let id = {
            let mut st = self.state();
            if request.discard {
                st.unserved = Some(request.why.clone());
                st.copy_id = DocId::new_random(0).encode();
            }
            st.copy_id.clone()
        };
        // The copy's id goes into the database: a restore removes it, so the next start sees a copy of another one.
        app.db()
            .with_writer(move |conn| storage::write_meta(conn, journal::META_OLAP_ID, rusqlite::types::Value::Text(id)))
            .await?;
        let snapshot = app.db().snapshot().await?;
        let (ts, time) = (snapshot.ts, snapshot.time);
        // The lag of the copy queries keep reading, for `status` once the journal is released.
        let live_ts = self.state().live_ts;
        let behind_since = if live_ts < ts {
            snapshot.with_conn(|c| {
                Ok(c.query_row("SELECT time FROM _journal WHERE ts = ?1", [(live_ts + 1) as i64], |r| {
                    r.get::<_, f64>(0)
                })
                .optional()?)
            })?
        } else {
            None
        };
        drop(snapshot);
        {
            let mut st = self.state();
            if st.behind_since.is_none() {
                st.behind_since = behind_since;
            }
            st.following = false;
            st.full = Some(request.why.clone());
            st.cursor = ts;
            st.cursor_time = time;
            st.last_lag_check = None;
            st.whole_copied = 0;
            st.shadows = self
                .targets
                .iter()
                .map(|(plan, number)| (plan.name.clone(), Shadow::new(plan.clone(), *number, &request.why)))
                .collect();
        }
        self.frozen_changed();
        // The copy queries read no longer follows, and the new one starts here: the journal before it can go.
        self.release(app, ts).await
    }

    /// Create the tables of the rebuilds that haven't started (dropping what an earlier attempt left).
    async fn create_shadows(&self) -> crate::Result<()> {
        let (pending, whole): (Vec<TablePlan>, Option<String>) = {
            let st = self.state();
            let pending = st.shadows.values().filter(|s| !s.created);
            (
                pending.clone().map(|s| s.plan.clone()).collect(),
                pending.filter(|s| s.whole).map(|s| s.why.clone()).next(),
            )
        };
        if pending.is_empty() {
            return Ok(());
        }
        let writer = self.writer.clone();
        let names: Vec<String> = pending.iter().map(|p| p.name.clone()).collect();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let conn = writer.lock().unwrap_or_else(|e| e.into_inner());
            // A requested rebuild of every table survives a restart (which drops what was built of it).
            if let Some(why) = &whole {
                set_meta(&conn, WHOLE_REBUILD, why)?;
            }
            // Statements prepared for a table of the same name read the dropped one.
            conn.flush_prepared_statement_cache();
            for plan in &pending {
                let table = shadow_name(&plan.name);
                conn.execute_batch(&format!("DROP TABLE IF EXISTS {}; {};", ident(&table), plan.create_sql(&table)))?;
            }
            Ok(())
        })
        .await??;
        let mut st = self.state();
        for name in names {
            if let Some(s) = st.shadows.get_mut(&name) {
                s.created = true;
            }
        }
        Ok(())
    }

    /// Apply the next batch of journal rows. Returns whether it applied any.
    async fn apply(&self, app: &App) -> crate::Result<bool> {
        let cursor = self.state().cursor;
        // Nothing in the write log past it: no snapshot to open. A commit a snapshot could already see but the writer
        // hasn't appended yet is not missed: its append wakes the follow loop (`run`), which applies it then.
        if app.db().write_log().latest() <= cursor {
            return Ok(false);
        }
        let snapshot = app.db().snapshot().await?;
        if snapshot.ts <= cursor {
            return Ok(false);
        }
        // Not during a rebuild of every table: it starts the copy over anyway, and restarting it would never let it end.
        let check_lag = {
            let mut st = self.state();
            let due = st.full.is_none() && st.last_lag_check.is_none_or(|t| t.elapsed() >= LAG_CHECK_EVERY);
            if due {
                st.last_lag_check = Some(Instant::now());
            }
            due
        };
        // Reading and parsing the journal is CPU work: off the async threads, where the writers' tasks run.
        let max_lag = self.options.max_lag_bytes;
        let batch = tokio::task::spawn_blocking(move || read_batch(&snapshot, cursor, check_lag, max_lag)).await??;
        let (changes, last, last_time) = match batch {
            Batch::Rebuild(why) => {
                self.request_rebuild(&why);
                return Ok(true);
            }
            Batch::Changes { changes, last, last_time } => (changes, last, last_time),
        };
        // The tables it goes to: the ones queries read (while they follow) and the ones being rebuilt.
        let (targets, following) = {
            let st = self.state();
            let mut targets = Vec::new();
            if st.following {
                for (name, live) in &st.live {
                    let Some(plan) = &live.plan else { continue };
                    targets.push(Target {
                        table: name.clone(),
                        plan: plan.clone(),
                        max_id: live.max_id.clone(),
                        mismatches: Some(live.mismatches.clone()),
                    });
                }
            }
            // One without its table yet (requested since `create_shadows`) has nothing to update: its chunks will
            // read these changes.
            for (name, s) in st.shadows.iter().filter(|(_, s)| s.created) {
                targets.push(Target {
                    table: shadow_name(name),
                    plan: s.plan.clone(),
                    max_id: s.max_id.clone(),
                    mismatches: None,
                });
            }
            (targets, st.following)
        };
        let writer = self.writer.clone();
        let (changes, targets, written) = tokio::task::spawn_blocking(move || {
            let written = apply_batch(&writer, &targets, &changes, last, last_time, following)?;
            anyhow::Ok((changes, targets, written))
        })
        .await??;
        {
            let mut st = self.state();
            let st = &mut *st;
            for (target, w) in targets.iter().zip(&written) {
                st.rows_applied += w.inserted;
                if let Some(live) = st.live.get_mut(&target.table).filter(|_| target.mismatches.is_some()) {
                    live.rows = (live.rows + w.inserted).saturating_sub(w.deleted);
                    live.max_id = live.max_id.take().max(w.max_id.clone());
                    add_mismatches(&mut live.mismatches, &w.mismatches);
                } else if let Some(s) = st.shadows.get_mut(&target.plan.name) {
                    s.max_id = s.max_id.take().max(w.max_id.clone());
                }
            }
            // Documents written beyond what a rebuild has copied: its chunk covering them replaces them.
            for s in st.shadows.values_mut() {
                let after = s.copied_to.map(|id| id.encode());
                for c in changes.iter().filter(|c| c.table == s.plan.name) {
                    if after.as_ref().is_none_or(|a| c.id > *a) {
                        if c.doc.is_some() {
                            s.ahead.insert(c.id.clone());
                        } else {
                            s.ahead.remove(&c.id);
                        }
                    }
                }
            }
            st.cursor = last;
            st.cursor_time = last_time;
            if st.following {
                st.live_ts = last;
                st.live_time = last_time;
            }
        }
        if following {
            self.applied.send_replace(last);
        }
        // Releasing takes the writer lock: once a second, not after every batch.
        if self.state().last_release.is_none_or(|t| t.elapsed() >= RELEASE_EVERY) {
            self.release(app, last).await?;
        }
        Ok(true)
    }

    /// Copy the next chunk of the table `name` being rebuilt, from a fresh snapshot.
    async fn copy_chunk(&self, app: &App, name: &str) -> crate::Result<()> {
        let (plan, number, after) = {
            let st = self.state();
            let s = &st.shadows[name];
            (s.plan.clone(), s.number, s.copied_to)
        };
        let limit = self.options.rebuild_chunk.max(1);
        let snapshot = app.db().snapshot().await?;
        let snapshot_ts = snapshot.ts;
        let chunk = tokio::task::spawn_blocking(move || read_chunk(&snapshot, number, after, limit)).await??;
        let last = chunk.docs.last().map(|d| d.0);
        // What batches put in the range this chunk covers: replaced by the chunk.
        let replaced: Vec<String> = {
            let st = self.state();
            let (after, last) = (after.map(|a| a.encode()), last.map(|l| l.encode()));
            st.shadows[name]
                .ahead
                .iter()
                .filter(|id| after.as_ref().is_none_or(|a| *id > a))
                .filter(|id| chunk.complete || last.as_ref().is_some_and(|l| *id <= l))
                .cloned()
                .collect()
        };
        let n = chunk.docs.len() as u64;
        let complete = chunk.complete;
        let writer = self.writer.clone();
        let (written, replaced) = {
            let plan = plan.clone();
            tokio::task::spawn_blocking(move || {
                write_chunk(&writer, &plan, chunk.docs, &replaced).map(|w| (w, replaced))
            })
            .await??
        };
        let mut st = self.state();
        st.rows_applied += written.inserted;
        let s = st.shadows.get_mut(name).context("a table being rebuilt")?;
        s.copied_to = last.or(s.copied_to);
        s.copied_all = complete;
        s.snapshot_ts = s.snapshot_ts.max(snapshot_ts);
        s.copied += n;
        s.max_id = s.max_id.take().max(written.max_id);
        for id in &replaced {
            s.ahead.remove(id);
        }
        Ok(())
    }

    /// Swap in the rebuilt tables that have caught up: one by one while the others follow, or all at once (with the
    /// copy's commit and id) for a full rebuild.
    async fn swap_ready(&self) -> crate::Result<bool> {
        let (ready, full, cursor, time, copy_id, ends_whole) = {
            let st = self.state();
            let is_ready = |s: &Shadow| s.created && s.copied_all && st.cursor >= s.snapshot_ts;
            let ready: Vec<(TablePlan, bool)> =
                st.shadows.values().filter(|s| is_ready(s)).map(|s| (s.plan.clone(), s.whole)).collect();
            // The last tables of a requested rebuild of every table: it is no longer to resume after a restart.
            let ends_whole =
                st.shadows.values().any(|s| s.whole) && st.shadows.values().all(|s| !s.whole || is_ready(s));
            (ready, st.full.is_some(), st.cursor, st.cursor_time, st.copy_id.clone(), ends_whole)
        };
        let waiting = self.state().shadows.len() - ready.len();
        if (full && waiting > 0) || (!full && ready.is_empty()) {
            return Ok(false);
        }
        let writer = self.writer.clone();
        let swapped = {
            let ready: Vec<TablePlan> = ready.iter().map(|(p, _)| p.clone()).collect();
            tokio::task::spawn_blocking(move || swap(&writer, &ready, full || ends_whole, full, cursor, time, &copy_id))
                .await??
        };
        let mut st = self.state();
        let mut whole = false;
        for ((plan, part), (rows, max_id, columns, mismatches)) in ready.into_iter().zip(swapped) {
            let name = plan.name.clone();
            if !mismatches.is_empty() {
                tracing::warn!(
                    table = name,
                    ?mismatches,
                    "olap: values that don't fit their column are NULL (as stored: the _mismatches column)"
                );
            }
            if let Some(s) = st.shadows.remove(&name).filter(|s| s.whole) {
                st.whole_copied += s.copied;
            }
            st.live.insert(name, Live { plan: Some(plan), columns, rows, max_id, mismatches });
            whole |= part;
            if !full && !part {
                st.rebuilds += 1;
            }
        }
        let whole_done = !full && whole && !st.shadows.values().any(|s| s.whole);
        if whole_done {
            st.rebuilds += 1;
            st.whole_copied = 0;
        }
        if full {
            let keep: HashSet<String> = self.targets.iter().map(|(p, _)| p.name.clone()).collect();
            st.live.retain(|n, _| keep.contains(n));
            st.full = None;
            st.following = true;
            st.unserved = None;
            st.live_ts = cursor;
            st.live_time = time;
            st.behind_since = None;
            st.rebuilds += 1;
            drop(st);
            self.applied.send_replace(cursor);
        }
        tracing::info!(full, cursor, "olap: rebuilt tables swapped in");
        Ok(true)
    }

    /// The journal rows up to `ts` are applied: let them go (if replication doesn't need them), at most
    /// [`RELEASE_CHUNK`] commits per hold of the writer lock.
    async fn release(&self, app: &App, ts: u64) -> crate::Result<()> {
        let mut from = self.state().released.min(ts);
        loop {
            let to = (from + RELEASE_CHUNK).min(ts);
            let journal = app.db().journal().clone();
            app.db().with_writer(move |conn| journal::release(conn, &journal, Consumer::Olap, to)).await?;
            from = to;
            self.state().released = to;
            if to >= ts {
                break;
            }
            tokio::task::yield_now().await;
        }
        self.state().last_release = Some(Instant::now());
        Ok(())
    }

    /// One step, as the follow loop takes them (for tests that interleave writes with a rebuild).
    pub(super) async fn step_once(&self, app: &App) -> crate::Result<bool> {
        let _one = self.running.lock().await;
        let result = self.step(app).await;
        self.state().error = result.as_ref().err().map(|e| format!("{e:#}"));
        result
    }

    /// Bring the copy up to the newest commit now, finishing any rebuild.
    pub(super) async fn sync(&self, app: &App) -> crate::Result<()> {
        let _one = self.running.lock().await;
        for _ in 0..1_000_000 {
            let more = match self.step(app).await {
                Ok(more) => {
                    self.state().error = None;
                    more
                }
                Err(e) => {
                    self.state().error = Some(format!("{e:#}"));
                    return Err(e);
                }
            };
            let caught_up = self.settled() && self.state().cursor >= app.db().write_log().latest();
            if caught_up && !more {
                let cursor = self.state().cursor;
                return self.release(app, cursor).await;
            }
            if !more {
                tokio::task::yield_now().await;
            }
        }
        anyhow::bail!("olap: the copy didn't catch up")
    }

    pub(super) async fn query(&self, sql: &str, params: Vec<OlapValue>, at_least: u64) -> crate::Result<Rows> {
        let started = Instant::now();
        let (owned, max_rows) = (sql.to_string(), self.options.max_result_rows);
        let result = self
            .sandboxed(at_least, self.options.query_timeout, &self.permits, move |conn| {
                run_query(conn, &owned, params, max_rows)
            })
            .await;
        let result = result.map_err(|e| self.explain_missing_table(e));
        self.record(sql, &result, started.elapsed(), false);
        result
    }

    pub(super) async fn export(
        &self,
        sql: &str,
        params: Vec<OlapValue>,
        format: OlapExportFormat,
        to: ExportTo,
        at_least: u64,
    ) -> crate::Result<(OlapExport, Option<Vec<u8>>)> {
        let started = Instant::now();
        let (owned, max_rows) = (sql.to_string(), self.options.max_export_rows);
        let result = self
            .sandboxed(at_least, self.options.export_timeout, &self.export_permits, move |conn| match to {
                ExportTo::File(path) => {
                    let create = || std::fs::File::create(&path);
                    Ok((run_export(conn, &owned, params, format, create, (max_rows, None))?, None))
                }
                ExportTo::Memory { dir, max_bytes } => {
                    // Owned by this task, which deletes it whether or not the caller still waits.
                    let temp = tempfile::Builder::new()
                        .prefix(".olap-export-")
                        .suffix(&format!(".{}", format.extension()))
                        .tempfile_in(&dir)?;
                    let create = || temp.as_file().try_clone();
                    let export = run_export(conn, &owned, params, format, create, (max_rows, Some(max_bytes)))?;
                    Ok((export, Some(std::fs::read(temp.path())?)))
                }
            })
            .await
            .map_err(|e| self.explain_missing_table(e));
        self.record(sql, &result, started.elapsed(), true);
        result
    }

    /// A query naming a table that is still being built for the first time, or a column a table being rebuilt will
    /// have but the one queries read doesn't: say so.
    fn explain_missing_table(&self, e: crate::Error) -> crate::Error {
        let Some(u) = e.downcast_ref::<UserError>().filter(|u| u.code == "olap_query_failed") else { return e };
        let between = |before: &str, after: &str| {
            u.message.split(before).nth(1).and_then(|r| r.split(after).next()).map(str::to_string)
        };
        let st = self.state();
        if let Some(name) = between("Table with name ", " does not exist") {
            let building = st.shadows.keys().find(|s| s.eq_ignore_ascii_case(&name) && !st.live.contains_key(*s));
            if let Some(table) = building {
                return unavailable(format!("the table `{table}` is being built"));
            }
        }
        if let Some(column) = between("Referenced column \"", "\" not found") {
            let coming = st.shadows.values().find(|s| {
                s.plan.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&column))
                    && st
                        .live
                        .get(&s.plan.name)
                        .is_some_and(|l| !l.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&column)))
            });
            if let Some(s) = coming {
                return unavailable(format!(
                    "the table `{}` is being rebuilt with the column `{column}` ({})",
                    s.plan.name, s.why
                ));
            }
        }
        e
    }

    fn record<T: Counted>(&self, sql: &str, result: &crate::Result<T>, took: Duration, export: bool) {
        let code = result.as_ref().err().and_then(|e| e.downcast_ref::<UserError>()).map(|u| u.code.as_str());
        let slow = took >= self.options.slow_query;
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).record(export, result.is_ok(), code, took, slow);
        if slow {
            let rows = result.as_ref().map(Counted::rows).unwrap_or(0);
            let short: String = sql.chars().take(500).collect();
            tracing::warn!(
                ms = took.as_millis() as u64,
                rows,
                export,
                ok = result.is_ok(),
                sql = short,
                "olap: slow analytics query"
            );
        }
    }

    /// Run `f` on a connection of its own once the copy has applied commit `at_least`, with at most as many at once
    /// as `permits` allows, all within `timeout`: waiting for the commit, for a free slot and running (interrupted
    /// when the time is up).
    async fn sandboxed<T: Send + 'static>(
        &self,
        at_least: u64,
        timeout_after: Duration,
        permits: &Arc<Semaphore>,
        f: impl FnOnce(&Connection) -> crate::Result<T> + Send + 'static,
    ) -> crate::Result<T> {
        let deadline = tokio::time::Instant::now() + timeout_after;
        if at_least > *self.applied.borrow() {
            if let Some(e) = self.frozen(at_least) {
                return Err(e);
            }
            // A full rebuild starting meanwhile wakes it (`frozen_changed`): the commit can't come before it is done.
            let mut rx = self.applied.subscribe();
            let reached =
                tokio::time::timeout_at(deadline, rx.wait_for(|ts| *ts >= at_least || self.frozen(at_least).is_some()))
                    .await;
            if let Some(e) = self.frozen(at_least).filter(|_| *self.applied.borrow() < at_least) {
                return Err(e);
            }
            if !matches!(reached, Ok(Ok(_))) {
                return Err(timeout(format!(
                    "The analytics copy didn't reach commit {at_least} within {timeout_after:?}"
                )));
            }
        }
        // One guard, dropped before returning (a second `self.state()` inside an `if let` on the first deadlocks).
        let unserved = {
            let st = self.state();
            st.unserved.clone().map(|why| match &st.error {
                Some(e) => format!("building it failed ({e}); retrying"),
                None => format!("it is being built ({why})"),
            })
        };
        if let Some(why) = unserved {
            return Err(unavailable(why));
        }
        let permit = tokio::time::timeout_at(deadline, permits.clone().acquire_owned()).await;
        let permit = match permit {
            Ok(p) => p.map_err(|e| anyhow::anyhow!(e))?,
            Err(_) => {
                return Err(timeout(format!("No analytics query slot became free within {timeout_after:?}")));
            }
        };
        let conn = self.base.lock().unwrap_or_else(|e| e.into_inner()).try_clone()?;
        let interrupt = conn.interrupt_handle();
        // The caller gone (its future dropped), the query is interrupted; its slot stays taken until it has stopped.
        let mut cancelled = InterruptOnDrop(Some(interrupt.clone()));
        let mut task = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f(&conn)
        });
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(joined) => {
                cancelled.0 = None;
                joined.map_err(|e| anyhow::anyhow!(e))?
            }
            Err(_) => {
                // Running: interrupted. Still waiting for a blocking thread: never started.
                interrupt.interrupt();
                task.abort();
                let _ = task.await;
                Err(timeout(format!("The analytics query ran longer than {timeout_after:?}")))
            }
        }
    }

    /// Why a copy that is served but doesn't follow the data can't reach `at_least` before its rebuild is done (a
    /// first build, served to no one, sends the commit it reaches: that is waited for).
    fn frozen(&self, at_least: u64) -> Option<crate::Error> {
        let st = self.state();
        (st.unserved.is_none() && (!st.following || st.request.is_some())).then(|| {
            unavailable(format!(
                "it is being rebuilt ({}); until then it is as of commit {}, before {at_least}",
                st.full.as_deref().or(st.request.as_ref().map(|r| r.why.as_str())).unwrap_or("rebuilding"),
                st.live_ts
            ))
        })
    }

    /// Wake the queries waiting for a commit (`sandboxed`), to see the copy stopped following. Called without the
    /// state lock: they take it.
    fn frozen_changed(&self) {
        self.applied.send_modify(|_| {});
    }

    pub(super) async fn status(&self, app: &App) -> OlapStatus {
        let latest = app.db().write_log().latest();
        let now = app.db().clock().now_ms();
        let (status, live_ts, live_time, behind_since, released) = {
            let st = self.state();
            let (state, detail) = match (&st.error, &st.unserved) {
                (Some(e), _) => ("failed", Some(e.clone())),
                (None, Some(why)) => ("building", Some(why.clone())),
                (None, None) => ("ready", None),
            };
            let rebuilding = match (&st.full, st.shadows.is_empty(), &st.request) {
                (None, true, None) => None,
                _ => Some(OlapRebuildStatus {
                    reason: st
                        .full
                        .clone()
                        .or_else(|| st.request.as_ref().map(|r| r.why.clone()))
                        .or_else(|| st.shadows.values().next().map(|s| s.why.clone()))
                        .unwrap_or_default(),
                    full: st.full.is_some() || st.request.is_some() || st.shadows.values().any(|s| s.whole),
                    tables: st.shadows.keys().cloned().collect(),
                    documents_copied: st.shadows.values().map(|s| s.copied).sum::<u64>() + st.whole_copied,
                    frozen: !st.following || st.request.is_some(),
                }),
            };
            let tables = st
                .live
                .iter()
                .map(|(name, l)| OlapTableStatus {
                    name: name.clone(),
                    rows: l.rows,
                    columns: l.columns.clone(),
                    mismatches: l.mismatches.clone(),
                })
                .collect();
            let status = OlapStatus {
                state: state.to_string(),
                detail,
                rebuilding,
                applied_ts: st.live_ts,
                latest_ts: latest,
                applied_time: st.live_time,
                lag_ms: 0.0,
                tables,
                size_bytes: 0,
                rows_applied: st.rows_applied,
                rebuilds: st.rebuilds,
                queries: self.stats.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            };
            (status, st.live_ts, st.live_time, st.behind_since, st.released)
        };
        // How long the oldest commit the copy doesn't have has been waiting.
        let lag_ms = if live_ts >= latest {
            0.0
        } else if let Some(at) = app.db().write_log().committed_after(live_ts) {
            at.elapsed().as_secs_f64() * 1000.0
        } else if let Some(since) = behind_since {
            (now - since).max(0.0)
        } else if released > live_ts {
            // The journal after the copy's commit is gone (a rebuild released it, before a restart): at most as long
            // as since that commit.
            if live_time > 0.0 { (now - live_time).max(0.0) } else { 0.0 }
        } else {
            let waiting = match app.db().snapshot().await {
                Ok(s) => s
                    .with_conn(|c| {
                        Ok(c.query_row(
                            "SELECT time FROM _journal WHERE ts > ?1 ORDER BY ts LIMIT 1",
                            [live_ts as i64],
                            |r| r.get::<_, f64>(0),
                        )
                        .ok())
                    })
                    .ok()
                    .flatten(),
                Err(_) => None,
            };
            let since = waiting.unwrap_or(live_time);
            if since > 0.0 { (now - since).max(0.0) } else { 0.0 }
        };
        let size_bytes = [self.path.clone(), self.path.with_extension("duckdb.wal")]
            .iter()
            .filter_map(|p| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum();
        OlapStatus { lag_ms, size_bytes, ..status }
    }
}

/// What a query or an export returned, for the slow query log.
trait Counted {
    fn rows(&self) -> u64;
}

impl Counted for Rows {
    fn rows(&self) -> u64 {
        self.rows.len() as u64
    }
}

impl<T> Counted for (OlapExport, T) {
    fn rows(&self) -> u64 {
        self.0.rows
    }
}

fn add_mismatches(total: &mut BTreeMap<String, u64>, change: &BTreeMap<String, i64>) {
    for (column, n) in change {
        let entry = total.entry(column.clone()).or_default();
        *entry = entry.saturating_add_signed(*n);
        if *entry == 0 {
            total.remove(column);
        }
    }
}

/// Follow the database: rebuild or apply until caught up, at most every `apply_every` (so commits arriving together
/// are applied together), and as soon as a commit arrives once that much time has passed since the last work; with
/// nothing new, still every `apply_every` (rebuild requests, lag checks). Back off on errors. Ends when the app is
/// dropped.
pub(super) async fn run(engine: Arc<Engine>, weak: WeakApp) {
    let Some(mut commits) = weak.upgrade().map(|app| app.db().write_log().subscribe()) else { return };
    let mut failures = 0u32;
    let mut worked_at: Option<Instant> = None;
    loop {
        if failures == 0 {
            if let Some(at) = worked_at {
                tokio::time::sleep_until((at + engine.options.apply_every).into()).await;
            }
            let caught_up = *commits.borrow_and_update() <= engine.state().cursor && engine.settled();
            if caught_up {
                // `changed` only errs once the database (with the write log) is gone, as the app is.
                let _ = tokio::time::timeout(engine.options.apply_every, commits.changed()).await;
            }
        } else {
            let backoff = (Duration::from_secs(1) * 2u32.saturating_pow(failures.min(6))).min(Duration::from_secs(60));
            tokio::time::sleep(backoff).await;
        }
        let Some(app) = weak.upgrade() else { return };
        let _one = engine.running.lock().await;
        let mut result = Ok(());
        for _ in 0..64 {
            match engine.step(&app).await {
                Ok(true) => worked_at = Some(Instant::now()),
                Ok(false) => break,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        match result {
            Ok(()) => {
                failures = 0;
                engine.state().error = None;
            }
            Err(e) => {
                failures += 1;
                tracing::error!("olap: {e:#}");
                engine.state().error = Some(format!("{e:#}"));
            }
        }
    }
}

/// The final state of a document in a batch.
struct Change {
    table: String,
    id: String,
    ts: u64,
    doc: Option<String>,
}

/// What the next journal rows mean for the copy.
enum Batch {
    /// The final state of each document they wrote, the last ts and its commit time.
    Changes { changes: Vec<Change>, last: u64, last_time: f64 },
    /// The copy can't follow: rebuild it, for this reason.
    Rebuild(String),
}

/// Why the journal can't continue a copy at `cursor`, given the database's commit and the first journal row after the
/// cursor (none if it is current).
fn journal_gap(db_ts: u64, cursor: u64, first: Option<u64>) -> Option<String> {
    if db_ts <= cursor {
        return None;
    }
    match first {
        None => Some(format!(
            "the journal has no commits after {cursor} although the database is at {db_ts} (journaling was off)"
        )),
        Some(first) if first != cursor + 1 => {
            Some(format!("the journal starts at commit {first} but the copy needs {} (rows were dropped)", cursor + 1))
        }
        Some(_) => None,
    }
}

/// Read and parse the journal rows after `cursor` on `snapshot` (blocking).
fn read_batch(snapshot: &crate::db::Snapshot, cursor: u64, check_lag: bool, max_lag: u64) -> crate::Result<Batch> {
    if check_lag {
        let waiting: i64 = snapshot.with_conn(|c| {
            Ok(c.query_row(
                "SELECT COALESCE(SUM(octet_length(changes)), 0) FROM _journal WHERE ts > ?1",
                [cursor as i64],
                |r| r.get(0),
            )?)
        })?;
        if waiting as u64 > max_lag {
            return Ok(Batch::Rebuild(format!(
                "it fell behind by {} MiB of changes (--olap-max-lag)",
                waiting as u64 >> 20
            )));
        }
    }
    let entries = snapshot.with_conn(|c| journal::read_after(c, cursor, BATCH_ENTRIES, BATCH_BYTES))?;
    if let Some(why) = journal_gap(snapshot.ts, cursor, entries.first().map(|e| e.ts)) {
        return Ok(Batch::Rebuild(why));
    }
    let (last, last_time) = entries.last().map_or((cursor, 0.0), |e| (e.ts, e.time));
    let mut latest: HashMap<(String, String), (u64, Option<String>)> = HashMap::new();
    for entry in &entries {
        for change in entry.parse_raw_changes()? {
            latest.insert((change.table, change.id), (entry.ts, change.doc));
        }
    }
    let changes = latest.into_iter().map(|((table, id), (ts, doc))| Change { table, id, ts, doc }).collect();
    Ok(Batch::Changes { changes, last, last_time })
}

/// A table a batch goes to.
struct Target {
    /// The DuckDB table.
    table: String,
    plan: TablePlan,
    max_id: Option<String>,
    /// A table queries read: its counts of values that didn't fit, kept in `_rxferrix_plans`.
    mismatches: Option<BTreeMap<String, u64>>,
}

/// What writing rows into a table did.
#[derive(Default)]
struct Written {
    inserted: u64,
    deleted: u64,
    /// The greatest id written.
    max_id: Option<String>,
    /// How the counts of values that didn't fit changed, per column (counted for tables queries read only).
    mismatches: BTreeMap<String, i64>,
}

fn clear_stage(conn: &Connection) -> duckdb::Result<usize> {
    conn.prepare_cached(&format!("DELETE FROM {STAGE}"))?.execute([])
}

/// Insert the staged documents matching `filter` into `table` as rows (their values that don't fit their columns in
/// its `_mismatches`), in one statement prepared once per table and filter (planning takes longer than running it).
/// `count`: also count those values as they go in (a table queries read; a rebuilt one is counted when swapped in).
/// Inside the caller's transaction.
fn insert_rows(conn: &Connection, plan: &TablePlan, table: &str, filter: &str, count: bool) -> anyhow::Result<Written> {
    let mut insert =
        format!("INSERT INTO {} SELECT {} FROM ({})", ident(table), plan.column_list(), plan.select_sql(STAGE, filter));
    let mut written = Written::default();
    if count && plan.checks() {
        // Each row's fields that didn't fit (NULL for most): counted as they go in.
        insert.push_str(&format!(" RETURNING json_keys({})", ident(MISMATCHES)));
        let mut stmt = conn.prepare_cached(&insert)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            written.inserted += 1;
            count_keys(&mut written.mismatches, row.get(0)?, 1);
        }
    } else {
        written.inserted = conn.prepare_cached(&insert)?.execute([])? as u64;
    }
    Ok(written)
}

/// Add `sign` to the count of each field in `keys` (a row's `json_keys(_mismatches)`).
fn count_keys(counts: &mut BTreeMap<String, i64>, keys: duckdb::types::Value, sign: i64) {
    if let duckdb::types::Value::List(keys) = keys {
        for key in keys {
            if let duckdb::types::Value::Text(k) = key {
                *counts.entry(k).or_default() += sign;
            }
        }
    }
}

/// Apply a batch's documents to `targets`, in one transaction that, while the copy queries read follows, also moves it
/// to `last`. A document is deleted first only if its table may hold it: one whose id is greater than every id in the
/// table can't be there yet. Ids grow with time, so inserts skip the delete (a scan of the table's ids).
fn apply_batch(
    writer: &Mutex<Connection>,
    targets: &[Target],
    changes: &[Change],
    last: u64,
    last_time: f64,
    following: bool,
) -> anyhow::Result<Vec<Written>> {
    let conn = writer.lock().unwrap_or_else(|e| e.into_inner());
    let mut by_table: HashMap<&str, Vec<&Change>> = HashMap::new();
    for c in changes {
        by_table.entry(c.table.as_str()).or_default().push(c);
    }
    conn.execute_batch("BEGIN")?;
    clear_stage(&conn)?;
    let result = (|| -> anyhow::Result<Vec<Written>> {
        let mut staged = vec![(false, false); targets.len()];
        {
            let mut appender = conn.appender(STAGE)?;
            for (k, target) in targets.iter().enumerate() {
                for c in by_table.get(target.plan.name.as_str()).into_iter().flatten() {
                    let replace = c.doc.is_none() || target.max_id.as_ref().is_some_and(|m| c.id <= *m);
                    let extra = c.doc.as_deref().and_then(|d| target.plan.extra(d));
                    appender.append_row(params![k as i32, c.id, c.ts as i64, c.doc, extra, replace])?;
                    staged[k].0 |= c.doc.is_some();
                    staged[k].1 |= replace;
                }
            }
            appender.flush()?;
        }
        let mut out = Vec::with_capacity(targets.len());
        for (k, target) in targets.iter().enumerate() {
            let (inserts, replaces) = staged[k];
            // Counted for a table queries read: what the rows it replaces held comes off its counts (read back only
            // when it has any).
            let count = target.mismatches.is_some() && target.plan.checks();
            let mut removed = BTreeMap::new();
            let deleted = if !replaces {
                0
            } else if count && target.mismatches.as_ref().is_some_and(|m| !m.is_empty()) {
                let mut stmt = conn.prepare_cached(&format!(
                    "DELETE FROM {} WHERE _id IN (SELECT id FROM {STAGE} WHERE tgt = {k} AND replace) RETURNING \
                     json_keys({})",
                    ident(&target.table),
                    ident(MISMATCHES)
                ))?;
                let mut rows = stmt.query([])?;
                let mut n = 0;
                while let Some(row) = rows.next()? {
                    n += 1;
                    count_keys(&mut removed, row.get(0)?, -1);
                }
                n
            } else {
                conn.prepare_cached(&format!(
                    "DELETE FROM {} WHERE _id IN (SELECT id FROM {STAGE} WHERE tgt = {k} AND replace)",
                    ident(&target.table)
                ))?
                .execute([])? as u64
            };
            let mut written = if inserts {
                let filter = format!("tgt = {k} AND doc IS NOT NULL");
                insert_rows(&conn, &target.plan, &target.table, &filter, count)?
            } else {
                Written::default()
            };
            written.deleted = deleted;
            for (column, n) in removed {
                *written.mismatches.entry(column).or_default() += n;
            }
            written.mismatches.retain(|_, n| *n != 0);
            written.max_id = by_table
                .get(target.plan.name.as_str())
                .into_iter()
                .flatten()
                .filter(|c| c.doc.is_some())
                .map(|c| c.id.clone())
                .max();
            if let Some(total) = &target.mismatches
                && !written.mismatches.is_empty()
            {
                let mut total = total.clone();
                add_mismatches(&mut total, &written.mismatches);
                conn.execute(
                    "UPDATE _rxferrix_plans SET mismatches = ? WHERE name = ?",
                    params![mismatches_json(&total), target.table],
                )?;
            }
            out.push(written);
        }
        if following {
            conn.prepare_cached("UPDATE _rxferrix_tables SET applied_ts = ? WHERE applied_ts < ?")?
                .execute(params![last as i64, last as i64])?;
            set_applied(&conn, last, last_time)?;
        }
        clear_stage(&conn)?;
        conn.execute_batch("COMMIT")?;
        Ok(out)
    })();
    if result.is_err() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    result
}

/// A rebuild chunk: documents in id order, and whether they are the table's last.
struct Chunk {
    docs: Vec<(DocId, String, i64)>,
    complete: bool,
}

/// [`read_chunk`]'s statement. The `+` keeps SQLite from reading the table through `documents_by_table` instead of the
/// id range, which would read every document of the table and sort them for each chunk.
const READ_CHUNK: &str =
    "SELECT id, json, ts FROM documents WHERE id > ?1 AND id < ?2 AND +table_number = ?3 ORDER BY id LIMIT ?4";

/// Read up to `limit` documents of table `number` after `after` (by id), and at most [`BATCH_BYTES`] of JSON.
fn read_chunk(
    snapshot: &crate::db::Snapshot,
    number: u32,
    after: Option<DocId>,
    limit: usize,
) -> anyhow::Result<Chunk> {
    // Ids start with the table number (big-endian): a table's documents are one range of the primary key.
    let from: Vec<u8> = after.map_or_else(|| number.to_be_bytes().to_vec(), |id| id.0.to_vec());
    let until: Vec<u8> = match number.checked_add(1) {
        Some(next) => next.to_be_bytes().to_vec(),
        None => vec![0xff; 17],
    };
    snapshot.with_conn(|sq| {
        let mut stmt = sq.prepare_cached(READ_CHUNK)?;
        let mut rows = stmt.query(rusqlite::params![from, until, number, limit as i64])?;
        let (mut docs, mut bytes, mut full) = (Vec::new(), 0usize, false);
        while let Some(r) = rows.next()? {
            let raw: Vec<u8> = r.get(0)?;
            let id = DocId(raw.as_slice().try_into().context("a document id")?);
            let json: String = r.get(1)?;
            bytes += json.len();
            docs.push((id, json, r.get(2)?));
            if bytes >= BATCH_BYTES {
                full = true;
                break;
            }
        }
        let complete = !full && docs.len() < limit;
        Ok(Chunk { docs, complete })
    })
}

/// Write a chunk into the rebuilt table, replacing what batches put there for its range (`replaced`).
fn write_chunk(
    writer: &Mutex<Connection>,
    plan: &TablePlan,
    docs: Vec<(DocId, String, i64)>,
    replaced: &[String],
) -> anyhow::Result<Written> {
    let conn = writer.lock().unwrap_or_else(|e| e.into_inner());
    let table = shadow_name(&plan.name);
    conn.execute_batch("BEGIN")?;
    clear_stage(&conn)?;
    let result = (|| -> anyhow::Result<Written> {
        {
            let mut appender = conn.appender(STAGE)?;
            for id in replaced {
                appender.append_row(params![0, id, 0i64, None::<String>, None::<String>, true])?;
            }
            for (id, doc, ts) in &docs {
                let extra = plan.extra(doc);
                appender.append_row(params![0, id.encode(), ts, doc, extra, false])?;
            }
            appender.flush()?;
        }
        let deleted = if replaced.is_empty() {
            0
        } else {
            conn.execute(
                &format!("DELETE FROM {} WHERE _id IN (SELECT id FROM {STAGE} WHERE replace)", ident(&table)),
                [],
            )? as u64
        };
        let mut written = if docs.is_empty() {
            Written::default()
        } else {
            insert_rows(&conn, plan, &table, "doc IS NOT NULL", false)?
        };
        written.deleted = deleted;
        written.max_id = docs.last().map(|(id, _, _)| id.encode());
        clear_stage(&conn)?;
        conn.execute_batch("COMMIT")?;
        Ok(written)
    })();
    if result.is_err() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    result
}

/// A table swapped in: its rows, greatest id and columns.
/// How many rows of `table` have a value that didn't fit, per column (from its [`MISMATCHES`] column).
fn count_mismatches(conn: &Connection, table: &str) -> anyhow::Result<BTreeMap<String, u64>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT k, count(*) FROM (SELECT unnest(json_keys({})) AS k FROM {} WHERE {} IS NOT NULL) GROUP BY k",
        ident(MISMATCHES),
        ident(table),
        ident(MISMATCHES)
    ))?;
    let counts = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64)))?;
    Ok(counts.collect::<Result<_, _>>()?)
}

/// A table swapped in: rows, largest id, columns, counts of values that didn't fit.
type Swapped = (u64, Option<String>, Vec<OlapColumn>, BTreeMap<String, u64>);

/// Swap rebuilt tables in, in one transaction: each replaces the table of its name. `full`: they are the whole copy
/// now (every other table goes), at `cursor`, with id `copy_id`. Returns each table's rows, greatest id and columns.
#[allow(clippy::too_many_arguments)]
fn swap(
    writer: &Mutex<Connection>,
    ready: &[TablePlan],
    ends_whole: bool,
    full: bool,
    cursor: u64,
    time: f64,
    copy_id: &str,
) -> anyhow::Result<Vec<Swapped>> {
    let conn = writer.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = Vec::new();
    for plan in ready {
        let table = shadow_name(&plan.name);
        let (rows, max_id) = table_size(&conn, &table)?;
        let mismatches = if plan.has_mismatches() { count_mismatches(&conn, &table)? } else { BTreeMap::new() };
        out.push((rows, max_id, Vec::new(), mismatches));
    }
    let old: Vec<String> = if full {
        conn.prepare(
            "SELECT table_name FROM duckdb_tables() WHERE NOT temporary AND schema_name = 'main'
             AND NOT starts_with(table_name, '_rxferrix')",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|t| !t.starts_with(SHADOW))
        .collect()
    } else {
        Vec::new()
    };
    let mut sql = String::from("BEGIN;\n");
    for t in &old {
        sql.push_str(&format!("DROP TABLE IF EXISTS {};\n", ident(t)));
    }
    if full {
        sql.push_str("DELETE FROM _rxferrix_tables; DELETE FROM _rxferrix_plans;\n");
    }
    for (plan, (_, _, _, mismatches)) in ready.iter().zip(&out) {
        sql.push_str(&format!(
            "DROP TABLE IF EXISTS {name};
             ALTER TABLE {tmp} RENAME TO {name};
             INSERT OR REPLACE INTO _rxferrix_tables VALUES ({lname}, {fp}, {cursor});
             INSERT OR REPLACE INTO _rxferrix_plans VALUES ({lname}, {fp}, {plan_json}, {mismatches});\n",
            name = ident(&plan.name),
            tmp = ident(&shadow_name(&plan.name)),
            lname = literal(&plan.name),
            fp = literal(&plan.fingerprint),
            plan_json = literal(&serde_json::to_string(plan)?),
            mismatches = literal(&mismatches_json(mismatches)),
        ));
    }
    if full {
        sql.push_str(&format!(
            "INSERT OR REPLACE INTO _rxferrix_meta VALUES ('applied_ts', {});
             INSERT OR REPLACE INTO _rxferrix_meta VALUES ('applied_time', {});
             INSERT OR REPLACE INTO _rxferrix_meta VALUES ('copy_id', {});\n",
            literal(&cursor.to_string()),
            literal(&time.to_string()),
            literal(copy_id)
        ));
    }
    if ends_whole {
        sql.push_str(&format!("DELETE FROM _rxferrix_meta WHERE k = {};\n", literal(WHOLE_REBUILD)));
    }
    sql.push_str("COMMIT;");
    // Statements prepared for the tables replaced (or renamed) read them no more.
    conn.flush_prepared_statement_cache();
    if let Err(e) = conn.execute_batch(&sql) {
        let _ = conn.execute_batch("ROLLBACK");
        return Err(e).context("swapping in the rebuilt tables");
    }
    for (plan, entry) in ready.iter().zip(&mut out) {
        entry.2 = table_columns(&conn, &plan.name)?;
    }
    Ok(out)
}

/// Accept `sql` only if it is exactly one SELECT (DuckDB's own parser: `json_serialize_sql` serializes SELECTs only).
fn check_select(conn: &Connection, sql: &str) -> crate::Result<()> {
    let out: String =
        conn.query_row("SELECT json_serialize_sql(?::VARCHAR)", [sql], |r| r.get(0)).map_err(query_failed)?;
    let parsed: Value = serde_json::from_str(&out).map_err(query_failed)?;
    let statements = parsed["statements"].as_array().map_or(0, Vec::len);
    if parsed["error"] == Value::Bool(true) || statements != 1 {
        let detail =
            parsed["error_message"].as_str().filter(|m| !m.is_empty()).map(|m| format!(" ({m})")).unwrap_or_default();
        return Err(query_failed(format!(
            "Analytics queries run exactly one SELECT statement (WITH ... SELECT included){detail}"
        )));
    }
    // A table being rebuilt holds newer data than the commit queries report (DuckDB's names ignore case).
    fn reads_rebuild(v: &Value) -> bool {
        match v {
            Value::Object(m) => m.iter().any(|(k, v)| {
                (k == "table_name" && v.as_str().is_some_and(|t| t.to_ascii_lowercase().starts_with(SHADOW)))
                    || reads_rebuild(v)
            }),
            Value::Array(a) => a.iter().any(reads_rebuild),
            _ => false,
        }
    }
    if reads_rebuild(&parsed) {
        return Err(query_failed("Tables being rebuilt (`_rxferrix_rebuild_*`) can't be queried".to_string()));
    }
    Ok(())
}

fn type_name(t: &duckdb::core::LogicalTypeHandle) -> String {
    t.get_alias().unwrap_or_else(|| format!("{:?}", t.id()).to_uppercase())
}

/// Inside the query's transaction: refuse while tables are at different commits (which a swap never leaves); the
/// commit the copy reflects.
fn consistent_as_of(conn: &Connection) -> crate::Result<u64> {
    let (lo, hi): (Option<i64>, Option<i64>) =
        conn.query_row("SELECT min(applied_ts), max(applied_ts) FROM _rxferrix_tables", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if lo != hi {
        return Err(unavailable("a table is being rebuilt"));
    }
    Ok(meta(conn, "applied_ts")?.and_then(|v| v.parse::<u64>().ok()).unwrap_or(0))
}

/// Run `f` in a read transaction that is rolled back; an interrupted statement is a timeout.
fn in_read_transaction<T>(conn: &Connection, sql: &str, f: impl FnOnce(u64) -> crate::Result<T>) -> crate::Result<T> {
    check_select(conn, sql)?;
    conn.execute_batch("BEGIN TRANSACTION")?;
    let result = consistent_as_of(conn).and_then(f);
    let _ = conn.execute_batch("ROLLBACK");
    result.map_err(|e| {
        let interrupted = e.chain().any(|c| c.to_string().contains("Interrupt"));
        if interrupted { timeout("The analytics query was interrupted (it ran too long)".into()) } else { e }
    })
}

/// Where an export goes: a file (created once the query is checked and prepared), or memory, through a temporary file
/// in `dir` of at most `max_bytes`.
pub(super) enum ExportTo {
    File(PathBuf),
    Memory { dir: PathBuf, max_bytes: u64 },
}

/// Write the result of `sql` to the file `create` opens (once the query is checked and prepared), as `format`, up to
/// `max_rows` rows and `max_bytes` bytes.
fn run_export(
    conn: &Connection,
    sql: &str,
    params: Vec<OlapValue>,
    format: OlapExportFormat,
    create: impl FnOnce() -> std::io::Result<std::fs::File>,
    (max_rows, max_bytes): (u64, Option<u64>),
) -> crate::Result<OlapExport> {
    use std::io::Write;
    let too_many = || query_failed(format!("The export has more than {max_rows} rows: add a LIMIT"));
    let over = Arc::new(AtomicBool::new(false));
    let result = in_read_transaction(conn, sql, |as_of| {
        let mut stmt = conn.prepare(sql).map_err(query_failed)?;
        let params: Vec<duckdb::types::Value> = params.into_iter().map(super::values::param).collect();
        let file = Capped { inner: create()?, left: max_bytes.unwrap_or(u64::MAX), over: over.clone() };
        let file = std::io::BufWriter::new(file);
        match format {
            OlapExportFormat::Csv => {
                let mut out = file;
                let mut rows = stmt.query(duckdb::params_from_iter(params)).map_err(query_failed)?;
                let st = rows.as_ref().context("a statement")?;
                let n = st.column_count();
                let names = st.column_names();
                let types: Vec<String> = (0..n).map(|i| type_name(&st.column_logical_type(i))).collect();
                crate::ops::export::write_csv_record(&mut out, names.iter().cloned())?;
                let mut count = 0u64;
                while let Some(row) = rows.next().map_err(query_failed)? {
                    count += 1;
                    if count > max_rows {
                        return Err(too_many());
                    }
                    let mut fields = Vec::with_capacity(n);
                    for (i, t) in types.iter().enumerate() {
                        let v: duckdb::types::Value = row.get(i).map_err(query_failed)?;
                        fields.push(crate::ops::export::csv_value(Some(&super::values::to_json(v, t == "JSON"))));
                    }
                    crate::ops::export::write_csv_record(&mut out, fields)?;
                }
                out.flush()?;
                let columns =
                    names.into_iter().zip(types).map(|(name, type_name)| OlapColumn { name, type_name }).collect();
                Ok(OlapExport { rows: count, columns, as_of_ts: as_of })
            }
            OlapExportFormat::Parquet => {
                let batches = stmt.stream_arrow(duckdb::params_from_iter(params)).map_err(query_failed)?;
                let schema = batches.get_schema();
                let columns = schema
                    .fields()
                    .iter()
                    .map(|f| OlapColumn { name: f.name().clone(), type_name: f.data_type().to_string() })
                    .collect();
                let props = parquet::file::properties::WriterProperties::builder()
                    .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
                    .build();
                let mut writer =
                    parquet::arrow::ArrowWriter::try_new(file, schema, Some(props)).map_err(anyhow::Error::from)?;
                let mut count = 0u64;
                for batch in batches {
                    // A chunk DuckDB failed to fetch (an interrupt, for one) is an error item.
                    let batch = batch.map_err(query_failed)?;
                    count += batch.num_rows() as u64;
                    if count > max_rows {
                        return Err(too_many());
                    }
                    writer.write(&batch).map_err(anyhow::Error::from)?;
                }
                writer.close().map_err(anyhow::Error::from)?;
                Ok(OlapExport { rows: count, columns, as_of_ts: as_of })
            }
        }
    });
    match max_bytes {
        Some(max) if over.load(Ordering::Relaxed) => Err(query_failed(format!(
            "The export is larger than ctx.olap.export holds in memory ({} MiB): narrow it, or write it to a file \
             from an app route (OlapService::export)",
            max >> 20
        ))),
        _ => result,
    }
}

/// Interrupts the query of a connection when dropped while it holds the handle.
struct InterruptOnDrop(Option<Arc<duckdb::InterruptHandle>>);

impl Drop for InterruptOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.interrupt();
        }
    }
}

/// A file that takes at most `left` more bytes: past them, writes fail and `over` is set.
struct Capped {
    inner: std::fs::File,
    left: u64,
    over: Arc<AtomicBool>,
}

impl std::io::Write for Capped {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() as u64 > self.left {
            self.over.store(true, Ordering::Relaxed);
            return Err(std::io::Error::new(std::io::ErrorKind::FileTooLarge, "the export is too large"));
        }
        let n = self.inner.write(buf)?;
        self.left -= n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn run_query(conn: &Connection, sql: &str, params: Vec<OlapValue>, max_rows: usize) -> crate::Result<Rows> {
    in_read_transaction(conn, sql, |as_of| {
        let mut stmt = conn.prepare(sql).map_err(query_failed)?;
        let params: Vec<duckdb::types::Value> = params.into_iter().map(super::values::param).collect();
        let mut rows = stmt.query(duckdb::params_from_iter(params)).map_err(query_failed)?;
        let st = rows.as_ref().context("a statement")?;
        let n = st.column_count();
        let names = st.column_names();
        let types: Vec<String> = (0..n).map(|i| type_name(&st.column_logical_type(i))).collect();
        let json_typed: Vec<bool> = types.iter().map(|t| t == "JSON").collect();
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(query_failed)? {
            if out.len() >= max_rows {
                return Err(query_failed(format!(
                    "The query returned more than {max_rows} rows: add a LIMIT, or export the whole result as a file \
                     (ctx.olap.export)"
                )));
            }
            let mut values = Vec::with_capacity(n);
            for (i, json) in json_typed.iter().enumerate() {
                let v: duckdb::types::Value = row.get(i).map_err(query_failed)?;
                values.push(super::values::to_json(v, *json));
            }
            out.push(values);
        }
        let columns = names.into_iter().zip(types).map(|(name, type_name)| OlapColumn { name, type_name }).collect();
        Ok(Rows { columns, rows: out, as_of_ts: as_of })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shape::{Shape, StructShape};

    #[test]
    fn chunks_read_a_range_of_ids() {
        let dir = tempfile::tempdir().unwrap();
        let conn = crate::db::storage::open_writer(&dir.path().join("data.db")).unwrap();
        let nulls = [rusqlite::types::Null; 4];
        let plan: String = conn.query_row(&format!("EXPLAIN QUERY PLAN {READ_CHUNK}"), nulls, |r| r.get(3)).unwrap();
        assert_eq!(plan, "SEARCH documents USING INDEX sqlite_autoindex_documents_1 (id>? AND id<?)");
    }

    fn stage(conn: &Connection, docs: &[&str]) {
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE {STAGE} (tgt INTEGER, id VARCHAR, ts BIGINT, doc VARCHAR, extra VARCHAR, replace BOOLEAN)"
        ))
        .unwrap();
        for (i, d) in docs.iter().enumerate() {
            conn.execute(
                &format!("INSERT INTO {STAGE} VALUES (0, ?, 1, ?, NULL, false)"),
                params![format!("id{i}"), d],
            )
            .unwrap();
        }
    }

    #[test]
    fn an_export_past_its_byte_limit_stops_writing() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE _rxferrix_meta (k VARCHAR PRIMARY KEY, v VARCHAR);
             CREATE TABLE _rxferrix_tables (name VARCHAR PRIMARY KEY, fingerprint VARCHAR, applied_ts BIGINT);",
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        let sql = "SELECT i, repeat('x', 100) AS pad FROM range(100000) t(i)";
        for format in [OlapExportFormat::Csv, OlapExportFormat::Parquet] {
            let create = || std::fs::File::create(&path);
            let e = run_export(&conn, sql, vec![], format, create, (u64::MAX, Some(64 << 10))).unwrap_err();
            assert!(e.to_string().contains("larger than ctx.olap.export holds"), "{format:?}: {e}");
            assert!(std::fs::metadata(&path).unwrap().len() <= 64 << 10, "{format:?}");
            let done = run_export(&conn, sql, vec![], format, create, (u64::MAX, None)).unwrap();
            assert_eq!(done.rows, 100_000);
            assert!(std::fs::metadata(&path).unwrap().len() > 64 << 10, "{format:?}");
        }
    }

    #[test]
    fn rows_from_documents_and_values_that_dont_fit() {
        let conn = Connection::open_in_memory().unwrap();
        in_utc(&conn).unwrap();
        let mut at = StructShape::default();
        at.field("when", Shape::Timestamp);
        let mut s = StructShape::default();
        s.field("n", Shape::Int);
        s.field("label", Shape::Text.optional());
        s.field("at", Shape::Timestamp.optional());
        s.field("day", Shape::Date);
        s.field("times", Shape::List(Box::new(Shape::Timestamp)));
        s.field("nested", Shape::Struct(at));
        s.field("raw", Shape::Bytes.optional());
        // Names the SQL uses inside: fields take them too.
        s.field("doc", Shape::Text.optional());
        s.field("p", Shape::Int.optional());
        s.field("j", Shape::Float.optional());
        let plan = TablePlan::new("t", &Shape::Struct(s));
        conn.execute_batch(&plan.create_sql("t")).unwrap();
        stage(
            &conn,
            &[
                r#"{"_id":"a","_creationTime":1760000000123.5,"n":1,"label":"x","at":"2025-10-09T08:53:20.123+02:00","day":"2025-10-09","times":["2025-10-09T00:00:00Z"],"nested":{"when":"2025-10-09T01:00:00+01:00"},"raw":{"$bytes":"AQI="},"doc":"d","p":7,"j":1.5}"#,
                r#"{"_id":"b","_creationTime":2,"n":"many","label":null,"day":"someday","times":[],"nested":{"when":"2025-10-09T00:00:00Z"},"raw":{"$bytes":"%%%"},"p":"seven"}"#,
                r#"{"_id":"c","_creationTime":3,"N":5,"day":"2025-01-01","times":[],"nested":{"when":"2025-10-09T00:00:00Z"}}"#,
            ],
        );
        // Counted as they go in (a table queries read) or not (a rebuild's chunk): the same rows.
        conn.execute_batch("CREATE TABLE t2 AS SELECT * FROM t").unwrap();
        for (table, count) in [("t", true), ("t2", false)] {
            let written = insert_rows(&conn, &plan, table, "doc IS NOT NULL", count).unwrap();
            assert_eq!(written.inserted, 3);
            // `b`: n, day, raw and p don't fit. `c`: `N` is not `n` (keys are matched exactly), so `n` has no value;
            // `label: null` is no value either.
            let expected: BTreeMap<String, i64> =
                [("day", 1), ("n", 1), ("p", 1), ("raw", 1)].into_iter().map(|(k, n)| (k.to_string(), n)).collect();
            assert_eq!(written.mismatches, if count { expected.clone() } else { BTreeMap::new() });
            assert_eq!(
                count_mismatches(&conn, table).unwrap(),
                expected.iter().map(|(k, n)| (k.clone(), *n as u64)).collect()
            );
        }
        // The values as stored, in the row; NULL where every value fits.
        let stored: Vec<(String, Option<String>)> = conn
            .prepare("SELECT _id, _mismatches::VARCHAR FROM t ORDER BY _id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let b: Value = serde_json::from_str(stored[1].1.as_deref().unwrap()).unwrap();
        assert_eq!(b, serde_json::json!({ "n": "many", "day": "someday", "raw": { "$bytes": "%%%" }, "p": "seven" }));
        assert_eq!((stored[0].1.as_deref(), stored[2].1.as_deref()), (None, None));
        let differ: i64 = conn
            .query_row("SELECT count(*) FROM (SELECT * FROM t EXCEPT ALL SELECT * FROM t2)", [], |r| r.get(0))
            .unwrap();
        assert_eq!(differ, 0);
        let row: (i64, String, String, String, String, String, Vec<u8>) = conn
            .query_row(
                "SELECT n, strftime(\"at\", '%Y-%m-%dT%H:%M:%S.%g'), day::VARCHAR, strftime(times[1], '%H'),
                        strftime(nested.when, '%H'), strftime(_created, '%Y-%m-%d %H:%M:%S.%g'), raw
                 FROM t WHERE _id = 'a'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
            )
            .unwrap();
        assert_eq!(
            row,
            (
                1,
                "2025-10-09T06:53:20.123".to_string(),
                "2025-10-09".to_string(),
                "00".to_string(),
                "00".to_string(),
                "2025-10-09 08:53:20.123".to_string(),
                vec![1, 2]
            ),
            "timestamps in UTC, nested ones too"
        );
        let named: (String, i64, f64) = conn
            .query_row("SELECT doc, p, j FROM t WHERE _id = 'a'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap();
        assert_eq!(named, ("d".to_string(), 7, 1.5), "fields named like the SQL's own names");
        let types: Vec<(String, String)> = conn
            .prepare("SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = 't' ORDER BY column_index")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(types[2], ("_created".to_string(), "TIMESTAMP".to_string()));
        assert_eq!(types[6], ("at".to_string(), "TIMESTAMP".to_string()));
        let c: Option<i64> = conn.query_row("SELECT n FROM t WHERE _id = 'c'", [], |r| r.get(0)).unwrap();
        assert_eq!(c, None);
    }
}
