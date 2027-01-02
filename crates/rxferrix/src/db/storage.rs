//! Low-level SQLite access: connection setup, DDL and the handful of statements the engine uses.
//!
//! Storage is single-version: a document row is overwritten in place and SQLite's WAL gives readers a consistent
//! snapshot for the duration of a read transaction. Every index (other than `by_id`, which uses the index of
//! `documents.id`) is a set of rows in `index_entries` keyed by the memcomparable key, so every index read is a byte
//! range scan.

use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

use crate::db::catalog::IndexId;
use crate::db::readset::KeyRange;
use crate::schema::Order;

/// The columns of `documents`, for [`DDL`] and [`upgrade_documents_layout`].
///
/// A rowid table, not `WITHOUT ROWID`: the B-tree searched by id is the `UNIQUE` constraint's index, which holds only
/// ids and rowids, and the table's own B-tree is searched by rowid (`rid`), which every cell carries in its header.
/// Finding a document never reads another document's JSON. In a `WITHOUT ROWID` table the whole row sits in the
/// B-tree searched by id, and SQLite compares a key against a row that spills into overflow pages by reading the whole
/// row: one large document (an image in a field) made every lookup that passed it read its overflow chain, from the
/// file each time (overflow pages bypass the page cache). A table's leaf also keeps up to about 4 KB of a row on its
/// page, against about 1 KB in an index B-tree, so documents of a few KB don't overflow at all.
///
/// `rid` is the table's number in the high bits and the table's own sequence below ([`RID_TABLE_SHIFT`]; assigned by
/// [`insert_document`]): a table's documents are next to each other, in the order they were inserted (about their id
/// order), as the ids kept them in the `WITHOUT ROWID` table. With rowids in insertion order instead, the documents
/// of a table written together with others were spread over the others' pages, and reading 100 through an index read
/// about 4 times as many pages. An explicit `INTEGER PRIMARY KEY` keeps its values through `VACUUM` (also `VACUUM
/// INTO`, which backups use). `index_entries` holds the rid, so reading a document through an index is one search of
/// the table's B-tree; a lookup by id searches the id index and then the table.
///
/// Measured against the `WITHOUT ROWID` table (2026-12-09, SQLite 3.54.1, release builds): `db.get` of small
/// documents next to 500 KB ones 160-185 µs -> 1.8 µs (`bench_db_calls`); with small documents only, 100 through an
/// index 78 -> 68-72 µs per query (`bench_parallel_reads`), `bench_readers` the same at 2 readers and 7-25% more
/// queries at 4-16, inserts 3.8-4.5k -> 4.5-4.6k/s with `index_entries` 108 -> 90 MiB (`bench_indexes_large_table`),
/// and `db.get` 1.74 -> 1.86 µs (the one slower path: two searches). In raw SQLite with 600k documents of three
/// tables written together and a 2 MB page cache: the file 1488 -> 733 MB, reading 100 through an index 20 -> 24
/// page reads (87 with rowids in insertion order), a lookup by id 2.9 -> 1.8.
macro_rules! documents_columns {
    () => {
        "(rid INTEGER PRIMARY KEY, id BLOB NOT NULL UNIQUE, table_number INTEGER NOT NULL, json TEXT NOT NULL, ts INTEGER NOT NULL)"
    };
}

/// The columns of `index_entries`, for [`DDL`] and [`upgrade_documents_layout`]: `rid` is the document's (see
/// [`documents_columns`]).
macro_rules! index_entries_columns {
    () => {
        "(index_id INTEGER NOT NULL, key BLOB NOT NULL, rid INTEGER NOT NULL, PRIMARY KEY (index_id, key)) WITHOUT ROWID"
    };
}

/// A document's `rid` is `table_number << RID_TABLE_SHIFT` plus its place in the table, from 1: 2^40 documents per
/// table, and table numbers up to [`MAX_TABLE_NUMBER`].
pub const RID_TABLE_SHIFT: u32 = 40;
/// The largest table number a rid can hold (rids are positive 63-bit integers).
pub const MAX_TABLE_NUMBER: u32 = (1 << (63 - RID_TABLE_SHIFT)) - 1;

const DDL: &str = concat!(
    "CREATE TABLE IF NOT EXISTS documents ",
    documents_columns!(),
    ";
-- Narrow (table number and rowid only), so counting every document reads it instead of each page of `json`. Updates
-- don't touch it (they change neither column). Counting through the id index instead was 20-30% slower and read twice
-- the pages (1M documents, 2026-12-09); leaving it out made no difference to inserts that the benchmarks could show.
CREATE INDEX IF NOT EXISTS documents_by_table ON documents (table_number);
-- The documents over 64 KiB as JSON (`db::WARN_DOC_BYTES`), by size: the dashboard lists them from it without reading
-- the others. Partial, so it holds only those, and SQLite takes the length from a row's header (an update or delete of
-- a large document doesn't read its overflow pages for it). In `bench_large_document_index` (1M documents, 1 in 2000 of
-- 1.25 MB, 2026-12-10) writes took the same time with and without it, listing the largest 20 took 0.1 ms instead of a
-- 225 ms scan, and building it on open took 160 ms.
CREATE INDEX IF NOT EXISTS documents_large ON documents (octet_length(json)) WHERE octet_length(json) > 65536;
CREATE TABLE IF NOT EXISTS index_entries ",
    index_entries_columns!(),
    ";
CREATE TABLE IF NOT EXISTS _meta (k TEXT PRIMARY KEY, v);
CREATE TABLE IF NOT EXISTS _tables (table_number INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
-- `timestamp_fields`: the fields among `fields` keyed by instant (`keys::encode_field`; added by `db::catalog` to older
-- databases).
CREATE TABLE IF NOT EXISTS _indexes (index_id INTEGER PRIMARY KEY, table_number INTEGER NOT NULL, name TEXT NOT NULL, fields TEXT NOT NULL, timestamp_fields TEXT NOT NULL DEFAULT '[]', UNIQUE(table_number, name));
INSERT OR IGNORE INTO _meta (k, v) VALUES ('ts', 0);

-- When each file's `_storage` document was deleted (maintained by the write path, also when a journal is replayed), so
-- its blob can be kept for a while (`StorageConfig::keep_deleted`): point-in-time restores to before the deletion find
-- it. Removed when the document comes back.
CREATE TABLE IF NOT EXISTS _storage_deleted (id BLOB PRIMARY KEY, deleted_at REAL NOT NULL) WITHOUT ROWID;

-- The terms (`crate::ops::cluster`) and the ts of the first commit of each: a commit is of the latest term that began at
-- or before its ts.
CREATE TABLE IF NOT EXISTS _terms (term INTEGER PRIMARY KEY, began INTEGER NOT NULL);
"
);

/// `_meta` keys.
pub const META_TS: &str = "ts";
/// Wall-clock ms of the latest commit; `QueryCtx::now()` returns it so queries stay deterministic per ts.
pub const META_TIME: &str = "time";
/// The latest `_creationTime` handed out, so creation times stay strictly increasing across restarts.
pub const META_LAST_CREATION_TIME: &str = "last_creation_time";

fn apply_pragmas(conn: &Connection) -> anyhow::Result<()> {
    conn.pragma_update(None, "busy_timeout", 5000)?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    stable_plans(conn)
}

/// Plan each statement once, whatever values are bound later. Without this, SQLite (3.53 and later) reads the value
/// bound to a `LIMIT ?` when it plans the statement and plans it again whenever another value is bound: every run of
/// a cached `LIMIT ?` statement (index scans, aggregate reads, log and job history pages) was compiled anew, which
/// made those reads about twice as slow. Nothing here plans better from bound values: no `LIKE ?` and no
/// `sqlite_stat4` statistics.
pub(crate) fn stable_plans(conn: &Connection) -> anyhow::Result<()> {
    conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
    Ok(())
}

/// How long opening a connection retries while the database is busy (as `busy_timeout`).
const OPEN_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Run `open` again while it fails with `SQLITE_BUSY`. Opening runs the auto-extensions (sqlite-vec) before a busy
/// timeout can be set, and fails at once with `SQLITE_BUSY_RECOVERY` if another connection is closing the database
/// at that moment (the last one to close checkpoints the WAL under an exclusive lock), e.g. a background thread of a
/// `Database` that was just dropped.
fn open_retrying(mut open: impl FnMut() -> rusqlite::Result<Connection>) -> rusqlite::Result<Connection> {
    let deadline = std::time::Instant::now() + OPEN_BUSY_TIMEOUT;
    loop {
        match open() {
            Err(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            result => return result,
        }
    }
}

/// Open the connection the checkpoint thread uses (`super::checkpoint`); the database exists already.
pub fn open_checkpointer(path: &Path) -> anyhow::Result<Connection> {
    let conn = open_retrying(|| {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        Ok(conn)
    })
    .with_context(|| format!("opening {} for checkpoints", path.display()))?;
    apply_pragmas(&conn)?;
    Ok(conn)
}

/// Open (creating if needed) the read-write connection and ensure the schema exists.
pub fn open_writer(path: &Path) -> anyhow::Result<Connection> {
    open_writer_as(path, false)
}

/// [`open_writer`]; of a `scratch` database nothing is synced to the disk (`OpenOptions::scratch`).
pub(super) fn open_writer_as(path: &Path, scratch: bool) -> anyhow::Result<Connection> {
    let mut conn = open_retrying(|| {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        if scratch {
            conn.pragma_update(None, "synchronous", "OFF")?;
        }
        Ok(conn)
    })
    .with_context(|| format!("opening {}", path.display()))?;
    // SQLite's default page size, 4 KiB (2026-12-09). 8 KiB pages are a trade: with small documents, 16 concurrent
    // readers ran about 10% fewer queries per second (`bench_readers`; a read of a small document reads a whole page);
    // documents of 4-8 KB, which overflow a 4 KiB page, read through an index about 10x faster in raw SQLite with the
    // OS cache under pressure (one page per document instead of two or three).
    let mode: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
    anyhow::ensure!(mode.eq_ignore_ascii_case("wal"), "could not enable WAL mode (got {mode})");
    apply_pragmas(&conn)?;
    if scratch {
        conn.pragma_update(None, "synchronous", "OFF")?;
    }
    // Group commit runs each mutation in a savepoint, whose journal (the original of every page the savepoint
    // changes) spills to a temporary file past 64 KiB by default: keep temporary files in memory.
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    // Checkpoints run on a thread of their own, not inside this connection's commits (`super::checkpoint`).
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    conn.pragma_update(None, "journal_size_limit", super::checkpoint::WAL_SIZE_LIMIT)?;
    conn.execute_batch(DDL)?;
    upgrade_documents_layout(&mut conn)?;
    conn.set_prepared_statement_cache_capacity(64);
    Ok(conn)
}

/// Another connection to the database at `path`. While it is held, closing the others doesn't fold the WAL into the
/// database file, sync that and delete the WAL, which the last connection to close otherwise does; nor does closing
/// this one. The WAL is as durable as it was, and whoever opens the database next goes on from it, as after a crash.
///
/// For closing many databases at once: on some file systems that work takes the longer the more of it there is (300 orgs,
/// two databases each, on btrfs: 14 seconds).
pub(crate) fn keep_wal(path: &Path) -> anyhow::Result<Connection> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .with_context(|| format!("opening {}", path.display()))?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    // Only a connection that has read holds the WAL.
    conn.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |_| Ok(()))?;
    Ok(conn)
}

/// Rebuild `documents` and `index_entries` if an earlier version created them: `documents` `WITHOUT ROWID` and
/// `index_entries` holding document ids (see [`documents_columns`]). One transaction. The documents are copied in id
/// order, numbered per table; the index entries in key order, with the new rids. The new tables go through the WAL,
/// so it needs free disk space for twice the new tables while it runs, and the old tables' pages stay in the file as
/// free pages, which later writes reuse. Nothing is sorted or held in memory: both copies read their source in the
/// order they write. Measured with the checkpoint: 454 MB (100k documents of 0.2-4 KB, 300k index entries) 2.6 s,
/// `data.db` and the WAL at 1.17 GB at the peak, 810 MB after, 24 MB of memory; 752 MB (1M documents of 80-300 bytes,
/// 8M index entries) 23-28 s, peak 2.1 GB, 1.4 GB after, 66 MB of memory. Copying the index entries dominates: one
/// search of the id index per entry.
fn upgrade_documents_layout(conn: &mut Connection) -> anyhow::Result<()> {
    let has_rid: bool =
        conn.query_row("SELECT EXISTS (SELECT 1 FROM pragma_table_info('documents') WHERE name = 'rid')", [], |r| {
            r.get(0)
        })?;
    if has_rid {
        return Ok(());
    }
    let started = std::time::Instant::now();
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let (docs, bytes): (i64, i64) =
        tx.query_row("SELECT COUNT(*), COALESCE(SUM(octet_length(json)), 0) FROM documents", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let entries: i64 = tx.query_row("SELECT COUNT(*) FROM index_entries", [], |r| r.get(0))?;
    tracing::info!(docs, bytes, entries, "rebuilding the documents and index_entries tables (once, on upgrade)");
    tx.execute_batch(concat!(
        "CREATE TABLE documents_new ",
        documents_columns!(),
        "; CREATE TABLE index_entries_new ",
        index_entries_columns!(),
        ";"
    ))?;
    {
        let mut read = tx.prepare("SELECT id, table_number, json, ts FROM documents ORDER BY id")?;
        let mut write =
            tx.prepare("INSERT INTO documents_new (rid, id, table_number, json, ts) VALUES (?1, ?2, ?3, ?4, ?5)")?;
        let mut placed: std::collections::HashMap<u32, i64> = std::collections::HashMap::new();
        let mut rows = read.query([])?;
        while let Some(row) = rows.next()? {
            let table: u32 = row.get(1)?;
            anyhow::ensure!(table <= MAX_TABLE_NUMBER, "table number {table} is too large");
            let n = placed.entry(table).or_default();
            *n += 1;
            write.execute(params![
                (i64::from(table) << RID_TABLE_SHIFT) + *n,
                row.get_ref(0)?,
                table,
                row.get_ref(2)?,
                row.get_ref(3)?
            ])?;
        }
    }
    let kept = tx.execute(
        "INSERT INTO index_entries_new (index_id, key, rid)
             SELECT e.index_id, e.key, d.rid FROM index_entries e JOIN documents_new d ON d.id = e.doc_id
             ORDER BY e.index_id, e.key",
        [],
    )?;
    if kept as i64 != entries {
        tracing::warn!(entries, kept, "{} index entries named no document and were dropped", entries - kept as i64);
    }
    tx.execute_batch(
        "DROP TABLE index_entries;
         DROP TABLE documents;
         ALTER TABLE documents_new RENAME TO documents;
         ALTER TABLE index_entries_new RENAME TO index_entries;",
    )?;
    // The new table's indexes (all of `DDL` is idempotent).
    tx.execute_batch(DDL)?;
    tx.commit()?;
    // The new tables are all in the WAL, and the checkpoint thread doesn't run yet.
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
    tracing::info!(docs, entries, elapsed = ?started.elapsed(), "rebuilt the documents and index_entries tables");
    Ok(())
}

/// Open a read-only connection. The writer must have created the database first.
pub fn open_reader(path: &Path) -> anyhow::Result<Connection> {
    let conn = open_retrying(|| {
        Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
        )
    })
    .with_context(|| format!("opening reader for {}", path.display()))?;
    apply_pragmas(&conn)?;
    // No `mmap_size`: measured with `bench_reads_while_writing` (2026-11-06), it made reads alone 12% faster, but with
    // writers committing it cut reads by a quarter (245k -> 180k/s) and patches by half (5.4k -> 2.4k/s), the readers'
    // mappings following the file as checkpoints grow it.
    conn.set_prepared_statement_cache_capacity(64);
    Ok(conn)
}

pub fn read_meta_u64(conn: &Connection, key: &str) -> anyhow::Result<u64> {
    let v: Option<i64> =
        conn.prepare_cached("SELECT v FROM _meta WHERE k = ?1")?.query_row([key], |r| r.get(0)).optional()?.flatten();
    Ok(v.unwrap_or(0) as u64)
}

pub fn read_meta_f64(conn: &Connection, key: &str) -> anyhow::Result<f64> {
    let v: Option<f64> =
        conn.prepare_cached("SELECT v FROM _meta WHERE k = ?1")?.query_row([key], |r| r.get(0)).optional()?.flatten();
    Ok(v.unwrap_or(0.0))
}

pub fn write_meta(conn: &Connection, key: &str, value: rusqlite::types::Value) -> anyhow::Result<()> {
    conn.prepare_cached("INSERT INTO _meta (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v")?
        .execute(params![key, value])?;
    Ok(())
}

/// Write the `_meta` values a batch of writes moves on: [`META_TS`], [`META_TIME`] and [`META_LAST_CREATION_TIME`].
pub fn write_batch_meta(conn: &Connection, ts: u64, time: f64, last_creation_time: f64) -> anyhow::Result<()> {
    conn.prepare_cached(
        "INSERT INTO _meta (k, v) VALUES (?1, ?2), (?3, ?4), (?5, ?6) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
    )?
    .execute(params![META_TS, ts as i64, META_TIME, time, META_LAST_CREATION_TIME, last_creation_time])?;
    Ok(())
}

/// `_terms`: `(term, the ts of its first commit)`.
pub(crate) type Terms = Vec<(u64, u64)>;

pub(crate) fn read_terms(conn: &Connection) -> anyhow::Result<Terms> {
    let mut stmt = conn.prepare("SELECT term, began FROM _terms ORDER BY term")?;
    let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(crate) fn write_terms(conn: &Connection, terms: &Terms) -> anyhow::Result<()> {
    conn.execute("DELETE FROM _terms", [])?;
    let mut stmt = conn.prepare("INSERT INTO _terms (term, began) VALUES (?1, ?2)")?;
    for (term, began) in terms {
        stmt.execute(params![*term as i64, *began as i64])?;
    }
    Ok(())
}

/// The only document of the table `table`, as JSON, if there is one. Without the app's catalog: before it is opened.
pub(crate) fn read_only_document(conn: &Connection, table: &str) -> anyhow::Result<Option<String>> {
    let sql = "SELECT json FROM documents WHERE table_number = (SELECT table_number FROM _tables WHERE name = ?1)";
    Ok(conn.query_row(sql, [table], |r| r.get(0)).optional()?)
}

/// Put `json` in its place, if there is one: for a table without indexes, in a database that isn't open.
pub(crate) fn replace_only_document(conn: &Connection, table: &str, json: &str) -> anyhow::Result<()> {
    let sql = "UPDATE documents SET json = ?2 WHERE table_number = (SELECT table_number FROM _tables WHERE name = ?1)";
    conn.execute(sql, params![table, json])?;
    Ok(())
}

pub fn get_document(conn: &Connection, id: &[u8; 16]) -> anyhow::Result<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT json FROM documents WHERE id = ?1")?
        .query_row([&id[..]], |r| r.get(0))
        .optional()?)
}

/// A statement without parameters or results (`BEGIN`, `COMMIT`), from the statement cache: `execute_batch` would
/// compile it again on every call, a measurable share of a small mutation.
pub fn exec_cached(conn: &Connection, sql: &str) -> anyhow::Result<()> {
    conn.prepare_cached(sql)?.execute([])?;
    Ok(())
}

/// Store a new document and return its rid: the next in its table's range (see [`documents_columns`]; one seek to
/// the end of the range). Fails (a constraint error) if `id` exists, so a colliding id can never overwrite one.
pub fn insert_document(
    conn: &Connection,
    id: &[u8; 16],
    table_number: u32,
    json: &str,
    ts: u64,
) -> anyhow::Result<i64> {
    anyhow::ensure!(table_number <= MAX_TABLE_NUMBER, "table number {table_number} is too large");
    conn.prepare_cached(INSERT_DOCUMENT)?
        .execute(params![&id[..], table_number, json, ts as i64, RID_TABLE_SHIFT])
        .map(|_| conn.last_insert_rowid())
        .map_err(|e| match e {
            rusqlite::Error::SqliteFailure(f, _) if f.code == rusqlite::ErrorCode::ConstraintViolation => {
                anyhow::anyhow!("id collision: document {} already exists", data_encoding::HEXLOWER.encode(id))
            }
            e => e.into(),
        })
}

/// The range is the table's own: `(t << 40, t << 40 | (2^40 - 1)]`, an upper bound that doesn't overflow for
/// [`MAX_TABLE_NUMBER`] (`(t + 1) << 40` would). (No `RETURNING rid`: SQLite would collect it in a B-tree of its own,
/// opened and closed for each document, which took 4% to 6% of a mutation of inserts.)
const INSERT_DOCUMENT: &str = "INSERT INTO documents (rid, id, table_number, json, ts)
     VALUES ((SELECT IFNULL(MAX(rid), ?2 << ?5) + 1 FROM documents
              WHERE rid > ?2 << ?5 AND rid <= (?2 << ?5) | ((1 << ?5) - 1)),
             ?1, ?2, ?3, ?4)";

/// [`get_document`], with the document's rid.
pub fn get_row(conn: &Connection, id: &[u8; 16]) -> anyhow::Result<Option<(i64, Arc<str>)>> {
    Ok(conn
        .prepare_cached("SELECT rid, json FROM documents WHERE id = ?1")?
        .query_row([&id[..]], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?)
}

/// Overwrite the document whose rid is `rid`.
pub fn update_document(conn: &Connection, rid: i64, json: &str, ts: u64) -> anyhow::Result<()> {
    let updated = conn
        .prepare_cached("UPDATE documents SET json = ?2, ts = ?3 WHERE rid = ?1")?
        .execute(params![rid, json, ts as i64])?;
    anyhow::ensure!(updated == 1, "no document has rid {rid}");
    Ok(())
}

pub fn delete_document(conn: &Connection, id: &[u8; 16]) -> anyhow::Result<()> {
    conn.prepare_cached("DELETE FROM documents WHERE id = ?1")?.execute([&id[..]])?;
    Ok(())
}

/// Add the entry `key` of an index for the document whose rid is `rid`.
pub fn insert_index_entry(conn: &Connection, index_id: IndexId, key: &[u8], rid: i64) -> anyhow::Result<()> {
    conn.prepare_cached("INSERT INTO index_entries (index_id, key, rid) VALUES (?1, ?2, ?3)")?
        .execute(params![index_id, key, rid])?;
    Ok(())
}

pub fn delete_index_entry(conn: &Connection, index_id: IndexId, key: &[u8]) -> anyhow::Result<()> {
    conn.prepare_cached("DELETE FROM index_entries WHERE index_id = ?1 AND key = ?2")?
        .execute(params![index_id, key])?;
    Ok(())
}

/// Call `f` with the id and JSON of every document of a table, in id order, one row at a time: memory stays flat
/// whatever the table's size (index and aggregate backfills, verification). `f` may write other tables on the same
/// connection. Reads only `id` and `json`, so it also reads a database of an earlier version that this one hasn't
/// opened for writing yet (a backup's files are listed so).
pub fn for_each_document(
    conn: &Connection,
    table_number: u32,
    mut f: impl FnMut([u8; 16], &str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    scan_table(conn, table_number, "id, json", |row| f(row_id(row, 0)?, row.get_ref(1)?.as_str()?))
}

/// [`for_each_document`], with each document's rid first.
pub fn for_each_row(
    conn: &Connection,
    table_number: u32,
    mut f: impl FnMut(i64, [u8; 16], &str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    scan_table(conn, table_number, "id, json, rid", |row| f(row.get(2)?, row_id(row, 0)?, row.get_ref(1)?.as_str()?))
}

/// Call `f` with each row of `columns` (the id first) of a table's documents, in id order.
fn scan_table(
    conn: &Connection,
    table_number: u32,
    columns: &str,
    mut f: impl FnMut(&rusqlite::Row<'_>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let start = table_number.to_be_bytes().to_vec();
    let end = crate::keys::prefix_successor(&start);
    let mut stmt;
    let mut rows = match &end {
        Some(end) => {
            let sql = format!("SELECT {columns} FROM documents WHERE id >= ?1 AND id < ?2 ORDER BY id");
            stmt = conn.prepare_cached(&sql)?;
            stmt.query(params![start, end])?
        }
        None => {
            stmt = conn.prepare_cached(&format!("SELECT {columns} FROM documents WHERE id >= ?1 ORDER BY id"))?;
            stmt.query(params![start])?
        }
    };
    while let Some(row) = rows.next()? {
        f(row)?;
    }
    Ok(())
}

/// The id in column `i` of `row`.
fn row_id(row: &rusqlite::Row<'_>, i: usize) -> anyhow::Result<[u8; 16]> {
    row.get(i).context("corrupt document id")
}

/// The number of documents in a table (a range count over the `documents_by_table` index; the same documents as the
/// table's range of the id index, see [`for_each_document`], since writes check that an id's table is its row's).
pub fn count_documents(conn: &Connection, table_number: u32) -> anyhow::Result<u64> {
    let n: i64 = conn.prepare_cached(COUNT_TABLE_DOCUMENTS)?.query_row([table_number], |r| r.get(0))?;
    Ok(n as u64)
}

/// The number of documents in all tables (a count over the `documents_by_table` index).
pub fn count_all_documents(conn: &Connection) -> anyhow::Result<u64> {
    let n: i64 = conn.prepare_cached(COUNT_ALL_DOCUMENTS)?.query_row([], |r| r.get(0))?;
    Ok(n as u64)
}

/// The number of documents in each table that has any, by table number (one pass over the `documents_by_table` index).
pub fn count_documents_by_table(conn: &Connection) -> anyhow::Result<Vec<(u32, u64)>> {
    let mut stmt = conn.prepare_cached(COUNT_DOCUMENTS_BY_TABLE)?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

const COUNT_TABLE_DOCUMENTS: &str = "SELECT COUNT(*) FROM documents WHERE table_number = ?1";
const COUNT_ALL_DOCUMENTS: &str = "SELECT COUNT(*) FROM documents";
const COUNT_DOCUMENTS_BY_TABLE: &str = "SELECT table_number, COUNT(*) FROM documents GROUP BY table_number";

/// A document over 64 KiB ([`large_documents`]): its table number, id and size in bytes of JSON.
pub type LargeDocument = (u32, [u8; 16], u64);

/// How many documents are over 64 KiB as JSON, and the `limit` largest of them, largest first. Reads the
/// `documents_large` index and one row per document listed, not the other documents.
pub fn large_documents(conn: &Connection, limit: usize) -> anyhow::Result<(u64, Vec<LargeDocument>)> {
    let count: i64 = conn.prepare_cached(COUNT_LARGE_DOCUMENTS)?.query_row([], |r| r.get(0))?;
    let mut stmt = conn.prepare_cached(LARGE_DOCUMENTS)?;
    let mut rows = stmt.query([limit as i64])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push((row.get(0)?, row_id(row, 1)?, row.get::<_, i64>(2)? as u64));
    }
    Ok((count as u64, out))
}

const COUNT_LARGE_DOCUMENTS: &str = "SELECT COUNT(*) FROM documents WHERE octet_length(json) > 65536";
const LARGE_DOCUMENTS: &str = "SELECT table_number, id, octet_length(json) FROM documents
     WHERE octet_length(json) > 65536 ORDER BY octet_length(json) DESC LIMIT ?1";

/// The number of entries of one index in `range` (a range count over the `index_entries` primary key; documents
/// are not read).
pub fn count_index_range(conn: &Connection, index_id: IndexId, range: &KeyRange) -> anyhow::Result<u64> {
    let n: i64 = match &range.end {
        Some(end) => conn
            .prepare_cached("SELECT COUNT(*) FROM index_entries WHERE index_id = ?1 AND key >= ?2 AND key < ?3")?
            .query_row(params![index_id, range.start, end], |r| r.get(0))?,
        None => conn
            .prepare_cached("SELECT COUNT(*) FROM index_entries WHERE index_id = ?1 AND key >= ?2")?
            .query_row(params![index_id, range.start], |r| r.get(0))?,
    };
    Ok(n as u64)
}

/// One batch of an index scan: up to `limit` `(key, json)` rows of `range` in `order`, continuing strictly after
/// (Asc) or before (Desc) `cursor` if given.
pub fn scan_index_batch(
    conn: &Connection,
    index_id: IndexId,
    range: &KeyRange,
    order: Order,
    cursor: Option<&[u8]>,
    limit: usize,
) -> anyhow::Result<Vec<(Vec<u8>, String)>> {
    scan_index(conn, index_id, range, order, cursor, limit, true, |row| Ok((row.get(0)?, row.get(1)?)))
}

/// [`scan_index_batch`] without the documents: only `index_entries` is read.
pub fn scan_index_keys(
    conn: &Connection,
    index_id: IndexId,
    range: &KeyRange,
    order: Order,
    cursor: Option<&[u8]>,
    limit: usize,
) -> anyhow::Result<Vec<Vec<u8>>> {
    scan_index(conn, index_id, range, order, cursor, limit, false, |row| row.get(0))
}

/// [`scan_index_batch`], each document's JSON passed to `read` where SQLite has it instead of copied out. Returns how
/// many there were, and the key of the last one if that is `limit` (what the next batch continues after).
pub fn scan_index_documents(
    conn: &Connection,
    index_id: IndexId,
    range: &KeyRange,
    order: Order,
    cursor: Option<&[u8]>,
    limit: usize,
    read: &mut dyn FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<(usize, Option<Vec<u8>>)> {
    let (mut count, mut last) = (0, None);
    scan_index_rows(conn, index_id, range, order, cursor, limit, true, &mut |row| {
        read(row.get_ref(1)?.as_str()?)?;
        count += 1;
        if count == limit {
            last = Some(row.get(0)?);
        }
        Ok(())
    })?;
    Ok((count, last))
}

#[allow(clippy::too_many_arguments)]
fn scan_index<R>(
    conn: &Connection,
    index_id: IndexId,
    range: &KeyRange,
    order: Order,
    cursor: Option<&[u8]>,
    limit: usize,
    documents: bool,
    read: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<R>,
) -> anyhow::Result<Vec<R>> {
    let mut out = Vec::new();
    scan_index_rows(conn, index_id, range, order, cursor, limit, documents, &mut |row| {
        out.push(read(row)?);
        Ok(())
    })?;
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn scan_index_rows(
    conn: &Connection,
    index_id: IndexId,
    range: &KeyRange,
    order: Order,
    cursor: Option<&[u8]>,
    limit: usize,
    documents: bool,
    read: &mut dyn FnMut(&rusqlite::Row<'_>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    // The effective bounds: the cursor replaces the bound on the side the scan has already consumed.
    let (lower, lower_inclusive, upper) = match (order, cursor) {
        (Order::Asc, Some(c)) => (c, false, range.end.as_deref()),
        (Order::Desc, Some(c)) => (range.start.as_slice(), true, Some(c)),
        (_, None) => (range.start.as_slice(), true, range.end.as_deref()),
    };
    let lower_op = if lower_inclusive { ">=" } else { ">" };
    let dir = match order {
        Order::Asc => "ASC",
        Order::Desc => "DESC",
    };
    let upper_clause = if upper.is_some() { "AND e.key < ?3" } else { "" };
    let (json, join) = if documents { (", d.json", "JOIN documents d ON d.rid = e.rid") } else { ("", "") };
    let sql = format!(
        "SELECT e.key{json} FROM index_entries e {join}
         WHERE e.index_id = ?1 AND e.key {lower_op} ?2 {upper_clause}
         ORDER BY e.key {dir} LIMIT ?4"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = match upper {
        Some(u) => stmt.query(params![index_id, lower, u, limit as i64])?,
        // ?3 is unused but numbered parameters must all be bound.
        None => stmt.query(params![index_id, lower, rusqlite::types::Null, limit as i64])?,
    };
    while let Some(row) = rows.next()? {
        read(row)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(conn: &Connection, id: &[u8; 16], json: &str, ts: u64) -> anyhow::Result<()> {
        let (rid, _) = get_row(conn, id)?.context("no such document")?;
        update_document(conn, rid, json, ts)
    }

    #[test]
    fn a_new_limit_does_not_plan_the_statement_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.db");
        let writer = open_writer(&path).unwrap();
        let reader = open_reader(&path).unwrap();
        for conn in [&writer, &reader] {
            let mut stmt = conn.prepare_cached("SELECT id FROM documents ORDER BY id LIMIT ?1").unwrap();
            for limit in [1i64, 2, 3, 1] {
                stmt.query_map([limit], |r| r.get::<_, Vec<u8>>(0)).unwrap().for_each(drop);
            }
            assert_eq!(stmt.get_status(rusqlite::StatementStatus::RePrepare), 0);
        }
    }

    #[test]
    fn counts_read_the_narrow_index() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_writer(&dir.path().join("data.db")).unwrap();
        let plan = |sql: &str, args: &[u32]| -> String {
            let sql = format!("EXPLAIN QUERY PLAN {sql}");
            conn.query_row(&sql, rusqlite::params_from_iter(args), |r| r.get(3)).unwrap()
        };
        assert_eq!(plan(COUNT_ALL_DOCUMENTS, &[]), "SCAN documents USING COVERING INDEX documents_by_table");
        assert_eq!(plan(COUNT_DOCUMENTS_BY_TABLE, &[]), "SCAN documents USING COVERING INDEX documents_by_table");
        assert_eq!(
            plan(COUNT_TABLE_DOCUMENTS, &[1]),
            "SEARCH documents USING COVERING INDEX documents_by_table (table_number=?)"
        );
        for (i, table) in [1u32, 1, 2, MAX_TABLE_NUMBER].into_iter().enumerate() {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&table.to_be_bytes());
            id[15] = i as u8;
            insert_document(&conn, &id, table, "{}", 1).unwrap();
        }
        assert_eq!(count_all_documents(&conn).unwrap(), 4);
        assert_eq!(count_documents_by_table(&conn).unwrap(), [(1, 2), (2, 1), (MAX_TABLE_NUMBER, 1)]);
        let counts: Vec<u64> = [0, 1, 2, MAX_TABLE_NUMBER].map(|t| count_documents(&conn, t).unwrap()).into();
        assert_eq!(counts, vec![0, 2, 1, 1]);
    }

    /// Each table numbers its documents from 1 in its own range of rids, whatever the other tables do.
    #[test]
    fn rids_are_numbered_per_table() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_writer(&dir.path().join("data.db")).unwrap();
        let id = |table: u32, n: u8| {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&table.to_be_bytes());
            id[15] = n;
            id
        };
        let rid = |table: u32, n: i64| (i64::from(table) << RID_TABLE_SHIFT) + n;
        let mut rids = Vec::new();
        for (n, table) in [2u32, 1, 2, 2, MAX_TABLE_NUMBER, 1].into_iter().enumerate() {
            rids.push(insert_document(&conn, &id(table, n as u8), table, "{}", 1).unwrap());
        }
        let max = MAX_TABLE_NUMBER;
        assert_eq!(rids, vec![rid(2, 1), rid(1, 1), rid(2, 2), rid(2, 3), rid(max, 1), rid(1, 2)]);
        assert_eq!(rid(max, (1 << RID_TABLE_SHIFT) - 1), i64::MAX);
        assert!(insert_document(&conn, &id(max + 1, 0), max + 1, "{}", 1).is_err());
        // The last table's range ends at i64::MAX: its next rids are found too.
        assert_eq!(insert_document(&conn, &id(max, 7), max, "{}", 1).unwrap(), rid(max, 2));
        assert_eq!(insert_document(&conn, &id(max, 8), max, "{}", 1).unwrap(), rid(max, 3));
        // The next number follows the last document of the table, also after a delete.
        delete_document(&conn, &id(2, 3)).unwrap();
        assert_eq!(insert_document(&conn, &id(2, 9), 2, "{}", 1).unwrap(), rid(2, 3));
        update(&conn, &id(1, 1), "{\"a\":1}", 2).unwrap();
        assert_eq!(get_row(&conn, &id(1, 1)).unwrap(), Some((rid(1, 1), "{\"a\":1}".into())));
        assert!(update_document(&conn, rid(1, 7), "{}", 2).is_err());
        // The next rid is one seek to the end of the table's range.
        assert_eq!(
            plan(&conn, INSERT_DOCUMENT),
            "SCALAR SUBQUERY 1; SEARCH documents USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)"
        );
    }

    fn plan(conn: &Connection, sql: &str) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let nulls = vec![rusqlite::types::Null; stmt.parameter_count()];
        let rows = stmt.query_map(rusqlite::params_from_iter(nulls), |r| r.get::<_, String>(3)).unwrap();
        rows.map(Result::unwrap).collect::<Vec<_>>().join("; ")
    }

    /// Lookups and ranges by id search the id index, never `documents_by_table`; index reads find each document by
    /// its rid.
    #[test]
    fn documents_are_found_by_the_id_index() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_writer(&dir.path().join("data.db")).unwrap();
        let by_id = "SEARCH documents USING INDEX sqlite_autoindex_documents_1";
        assert_eq!(plan(&conn, "SELECT json FROM documents WHERE id = ?1"), format!("{by_id} (id=?)"));
        assert_eq!(
            plan(&conn, "SELECT id, json FROM documents WHERE id >= ?1 AND id < ?2 ORDER BY id"),
            format!("{by_id} (id>? AND id<?)")
        );
        assert_eq!(
            plan(
                &conn,
                "SELECT e.key, d.json FROM index_entries e JOIN documents d ON d.rid = e.rid
                 WHERE e.index_id = ?1 AND e.key >= ?2 AND e.key < ?3 ORDER BY e.key DESC LIMIT ?4"
            ),
            "SEARCH e USING PRIMARY KEY (index_id=? AND key>? AND key<?); \
             SEARCH d USING INTEGER PRIMARY KEY (rowid=?)"
        );
    }

    /// The `documents` and `index_entries` tables as earlier versions created them.
    const EARLIER_LAYOUT: &str = "
        CREATE TABLE documents (id BLOB PRIMARY KEY, table_number INTEGER NOT NULL, json TEXT NOT NULL, ts INTEGER NOT NULL) WITHOUT ROWID;
        CREATE INDEX documents_by_table ON documents (table_number);
        CREATE TABLE index_entries (index_id INTEGER NOT NULL, key BLOB NOT NULL, doc_id BLOB NOT NULL, PRIMARY KEY (index_id, key)) WITHOUT ROWID;";

    fn schema_of_documents(conn: &Connection) -> Vec<(String, String, Option<String>)> {
        conn.prepare(
            "SELECT type, name, sql FROM sqlite_master WHERE tbl_name IN ('documents', 'index_entries') ORDER BY name",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        // `ALTER TABLE .. RENAME` writes the new name quoted.
        .map(|row: rusqlite::Result<(String, String, Option<String>)>| {
            let (kind, name, sql) = row.unwrap();
            let sql =
                sql.map(|sql| sql.replace("\"documents\"", "documents").replace("\"index_entries\"", "index_entries"));
            (kind, name, sql)
        })
        .collect()
    }

    fn all_documents(conn: &Connection) -> Vec<(Vec<u8>, u32, String, i64)> {
        conn.prepare("SELECT id, table_number, json, ts FROM documents ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    #[test]
    fn tables_of_earlier_versions_are_rebuilt_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = open_writer(&dir.path().join("fresh.db")).unwrap();
        let path = dir.path().join("data.db");
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.execute_batch(EARLIER_LAYOUT).unwrap();
        let mut entries = Vec::new();
        for i in 0..300u32 {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&(1 + i % 3).to_be_bytes());
            id[4..8].copy_from_slice(&i.to_be_bytes());
            // A large document now and then, as an image stored in a field.
            let size = if i % 50 == 0 { 200_000 } else { 100 + i as usize * 10 };
            conn.execute(
                "INSERT INTO documents VALUES (?1, ?2, ?3, ?4)",
                params![&id[..], 1 + i % 3, format!("{{\"x\":\"{}\"}}", "y".repeat(size)), i as i64],
            )
            .unwrap();
            // Two indexes, in opposite orders.
            for (index, key) in [(1, i), (2, 1000 - i)] {
                let key = [&key.to_be_bytes()[..], &id].concat();
                conn.execute("INSERT INTO index_entries VALUES (?1, ?2, ?3)", params![index, key, &id[..]]).unwrap();
                entries.push((index, key, id.to_vec()));
            }
        }
        // An entry whose document is gone, which the rebuild drops.
        conn.execute("INSERT INTO index_entries VALUES (1, x'ff', zeroblob(16))", []).unwrap();
        entries.sort();
        let before = all_documents(&conn);
        // Listing a table's documents doesn't need the new layout (a backup lists its files so).
        let mut listed = 0;
        for_each_document(&conn, 2, |_, _| {
            listed += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(listed, 100);
        drop(conn);

        let conn = open_writer(&path).unwrap();
        let without_rowid = "SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = 'documents'";
        assert!(!conn.query_row(without_rowid, [], |r| r.get::<_, bool>(0)).unwrap());
        assert_eq!(all_documents(&conn), before);
        // The same tables and indexes as a database created by this version.
        assert_eq!(schema_of_documents(&conn), schema_of_documents(&fresh));
        assert_eq!(count_documents(&conn, 2).unwrap(), 100);
        // Each table's documents numbered from 1, in id order.
        let rids: Vec<(i64, u32)> = conn
            .prepare("SELECT rid, table_number FROM documents WHERE table_number = 2 ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(rids, (1..=100).map(|n| ((2 << RID_TABLE_SHIFT) + n, 2)).collect::<Vec<_>>());
        // Each entry names the same document as before.
        let after: Vec<(u32, Vec<u8>, Vec<u8>)> = conn
            .prepare(
                "SELECT e.index_id, e.key, d.id FROM index_entries e JOIN documents d ON d.rid = e.rid ORDER BY 1, 2",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(after, entries);
        let all: i64 = conn.query_row("SELECT COUNT(*) FROM index_entries", [], |r| r.get(0)).unwrap();
        assert_eq!(all, 600);
        let wal = std::fs::metadata(dir.path().join("data.db-wal")).map_or(0, |m| m.len());
        assert_eq!(wal, 0, "the rebuild is checkpointed");
        drop(conn);
        // Opening it again changes nothing.
        let conn = open_writer(&path).unwrap();
        assert_eq!(all_documents(&conn), before);
    }

    /// Measurement: what the partial index on the size of large documents (`documents_large`) costs writes, and what
    /// it saves listing them (against a scan of every document's length). Runs with and without it alternate; `DOCS` documents (default
    /// 200k) of about 300 bytes, one in 2000 of 1.25 MB, written 100 per transaction.
    #[test]
    #[ignore = "measurement; run with --ignored --nocapture"]
    fn bench_large_document_index() {
        use std::time::{Duration, Instant};
        const INDEX: &str =
            "CREATE INDEX documents_large ON documents (octet_length(json)) WHERE octet_length(json) > 65536";
        assert!(DDL.contains(&INDEX.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS")));
        const QUERY: &str = "SELECT table_number, id, octet_length(json) FROM documents
             WHERE octet_length(json) > 65536 ORDER BY octet_length(json) DESC LIMIT 20";
        const QUERY_COUNT: &str =
            "SELECT COUNT(*) FROM documents INDEXED BY documents_large WHERE octet_length(json) > 65536";
        let n: u64 = std::env::var("DOCS").ok().and_then(|n| n.parse().ok()).unwrap_or(200_000);
        let small = |v: u64| format!("{{\"text\":\"{}\",\"v\":{v}}}", "s".repeat(300));
        let large: Vec<String> = ['a', 'b', 'c']
            .iter()
            .map(|c| format!("{{\"picture\":\"{}\"}}", c.to_string().repeat(1_250_000)))
            .collect();
        // Ids in random order, as document ids are.
        let id = |i: u64| {
            let mut id = [0u8; 16];
            id[..8].copy_from_slice(&i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
            id[8..].copy_from_slice(&i.to_be_bytes());
            id
        };
        let is_large = |i: u64| i.is_multiple_of(2000);
        let batched = |conn: &Connection, ops: &mut dyn Iterator<Item = u64>, f: &dyn Fn(&Connection, u64)| {
            let started = Instant::now();
            let mut count = 0u32;
            conn.execute_batch("BEGIN").unwrap();
            for i in ops {
                f(conn, i);
                count += 1;
                if count.is_multiple_of(100) {
                    conn.execute_batch("COMMIT; BEGIN").unwrap();
                }
            }
            conn.execute_batch("COMMIT").unwrap();
            started.elapsed() / count.max(1)
        };
        let per = |d: Duration| format!("{:>7.2} µs", d.as_secs_f64() * 1e6);
        for round in 0..3 {
            let order = if round % 2 == 0 { [false, true] } else { [true, false] };
            for with in order {
                let dir = tempfile::tempdir().unwrap();
                let conn = open_writer(&dir.path().join("data.db")).unwrap();
                if !with {
                    conn.execute_batch("DROP INDEX documents_large").unwrap();
                }
                let insert = batched(&conn, &mut (0..n), &|c, i| {
                    let json = if is_large(i) { large[0].clone() } else { small(0) };
                    insert_document(c, &id(i), 1, &json, i).unwrap();
                });
                let smalls = (1..n).filter(|i| !is_large(*i)).step_by(10);
                let update_small = batched(&conn, &mut smalls.clone(), &|c, i| {
                    update(c, &id(i), &small(1), i).unwrap();
                });
                let larges = (0..n).filter(|i| is_large(*i));
                let update_large = batched(&conn, &mut larges.clone(), &|c, i| {
                    update(c, &id(i), &large[1], i).unwrap();
                });
                let (query, build) = if with {
                    let t = Instant::now();
                    let rows = conn.prepare(QUERY).unwrap().query_map([], |r| r.get::<_, i64>(2)).unwrap().count();
                    let elapsed = t.elapsed();
                    let entries: i64 = conn.query_row(QUERY_COUNT, [], |r| r.get(0)).unwrap();
                    assert_eq!(entries as u64, n.div_ceil(2000));
                    (format!("index query {} ({rows} rows of {entries})", per(elapsed)), String::new())
                } else {
                    let t = Instant::now();
                    let rows = conn.prepare(QUERY).unwrap().query_map([], |r| r.get::<_, i64>(2)).unwrap().count();
                    assert_eq!(rows, 20);
                    let scan = t.elapsed();
                    let t = Instant::now();
                    conn.execute_batch(INDEX).unwrap();
                    let build = t.elapsed();
                    conn.execute_batch("DROP INDEX documents_large").unwrap();
                    (format!("scan {scan:>9.1?}"), format!(", building the index {build:.1?}"))
                };
                let to_small = batched(&conn, &mut larges.clone().step_by(2), &|c, i| {
                    update(c, &id(i), &small(2), i).unwrap();
                });
                let delete_small =
                    batched(&conn, &mut smalls.clone().step_by(2), &|c, i| delete_document(c, &id(i)).unwrap());
                let delete_large =
                    batched(&conn, &mut larges.clone().skip(1).step_by(2), &|c, i| delete_document(c, &id(i)).unwrap());
                if with {
                    // Shrunk and deleted documents left the index.
                    let left: i64 = conn.query_row(QUERY_COUNT, [], |r| r.get(0)).unwrap();
                    assert_eq!(left, 0);
                }
                println!(
                    "{:<8} insert {}, update small {}, update large {}, large to small {}, delete small {}, delete \
                     large {}; {query}{build}",
                    if with { "index" } else { "no index" },
                    per(insert),
                    per(update_small),
                    per(update_large),
                    per(to_small),
                    per(delete_small),
                    per(delete_large),
                );
            }
        }
    }

    #[test]
    fn large_documents_are_listed_from_their_index() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_writer(&dir.path().join("data.db")).unwrap();
        let id = |table: u32, n: u8| {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&table.to_be_bytes());
            id[15] = n;
            id
        };
        let sizes = [(1u32, 10usize), (2, 500_000), (1, 65_536), (2, 7), (1, 70_000), (3, 200_000)];
        for (n, (table, len)) in sizes.into_iter().enumerate() {
            insert_document(&conn, &id(table, n as u8), table, &"x".repeat(len), 1).unwrap();
        }
        // Over 64 KiB only (as the warning), largest first.
        assert_eq!(crate::db::WARN_DOC_BYTES, 65_536);
        let (count, largest) = large_documents(&conn, 2).unwrap();
        assert_eq!((count, largest), (3, vec![(2, id(2, 1), 500_000), (3, id(3, 5), 200_000)]));
        // The index follows updates and deletes.
        update(&conn, &id(2, 1), "{}", 2).unwrap();
        delete_document(&conn, &id(3, 5)).unwrap();
        update(&conn, &id(1, 0), &"y".repeat(100_000), 2).unwrap();
        assert_eq!(large_documents(&conn, 10).unwrap(), (2, vec![(1, id(1, 0), 100_000), (1, id(1, 4), 70_000)]));
        // Only the partial index is read.
        assert_eq!(
            plan(&conn, COUNT_LARGE_DOCUMENTS),
            "SEARCH documents USING COVERING INDEX documents_large (<expr>>?)"
        );
        assert_eq!(plan(&conn, LARGE_DOCUMENTS), "SEARCH documents USING INDEX documents_large (<expr>>?)");
    }
}
