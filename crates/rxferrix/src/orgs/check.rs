//! Would this version open every org's database? What `serve --takeover` asks before the running server hands over, and
//! the `check` command: as for the main database, a copy of each is opened with this binary's tables.
//!
//! Most deploys change no table, and most orgs then don't have to be copied: each database notes the tables it was
//! last opened with ([`note`]), and what was written to it since was checked against them.
//!
//! Unlike the main database's, the commits made during the takeover aren't replayed into a copy. An org written to
//! after it was checked is checked again just before the handover, which leaves about a second: a document written then
//! that doesn't match a changed type is found when the org is opened, which fails with the report.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::Context as _;
use rusqlite::OptionalExtension;

use super::keep;
use crate::db::storage;
use crate::ops::{backup, takeover};
use crate::runtime::App;
use crate::schema::TableDef;

/// The `_meta` key of [`digest`], in an org's database.
const META_OPENED_WITH: &str = "org_opened_with";
/// How many orgs are checked at once: the running server needs the machine too.
const THREADS: usize = 8;
/// With this many orgs that can't be opened, the others aren't looked at.
const MAX_FAILED: usize = 10;

/// All that decides whether a database opens: the binary's tables, their indexes and migrations, and its version.
fn digest(tables: &[TableDef]) -> crate::Result<String> {
    let mut parts: Vec<String> = tables
        .iter()
        .map(|t| {
            let fingerprint = crate::db::schema_check::fingerprint(t);
            let (search, vector) = (&t.search_indexes, &t.vector_indexes);
            format!("{} {fingerprint} {search:?} {vector:?} {:?} {:?}", t.name, t.aggregates, (t.shape)())
        })
        .collect();
    parts.sort();
    parts.push(format!("{:?}", crate::migrations::declared(tables)?));
    parts.push(env!("CARGO_PKG_VERSION").to_string());
    Ok(blake3::hash(parts.join("\n").as_bytes()).to_hex().to_string())
}

fn opened_with(conn: &rusqlite::Connection) -> crate::Result<Option<String>> {
    let found = conn.query_row("SELECT v FROM _meta WHERE k = ?1", [META_OPENED_WITH], |r| r.get(0));
    Ok(found.optional()?)
}

/// Note in the org's database, just opened, which tables it opened with.
pub(super) async fn note(app: &App) -> crate::Result<()> {
    // The same for every org of this process.
    static DIGEST: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let with = match DIGEST.get() {
        Some(digest) => digest,
        None => {
            let digest = digest(&crate::runtime::registered_tables())?;
            DIGEST.get_or_init(|| digest)
        }
    };
    // Unchecked documents: the next version has to look.
    let with = if app.options().skip_schema_check { "" } else { with };
    app.db()
        .with_writer(|c| match opened_with(c)?.as_deref() == Some(with) {
            true => Ok(()),
            false => storage::write_meta(c, META_OPENED_WITH, with.to_string().into()),
        })
        .await
}

/// The result of checking every org ([`Checked::run`]).
#[derive(Debug, Default)]
pub(crate) struct Checked {
    /// The commit each org was checked at, by its directory.
    at: HashMap<String, u64>,
    /// Tables that open as migrating, with the number of orgs.
    pub(crate) migrating: std::collections::BTreeMap<String, usize>,
}

impl Checked {
    pub(crate) fn orgs(&self) -> usize {
        self.at.len()
    }

    /// Check the orgs of the data directory `dir` that weren't checked or have changed since, with copies in `scratch`.
    /// An error reports the first ones that this version can't open. Blocks.
    pub(crate) fn run(&mut self, dir: &Path, scratch: &Path, tables: &[TableDef]) -> crate::Result<()> {
        let orgs = keep::list(dir)?;
        if orgs.is_empty() {
            return Ok(());
        }
        let digest = digest(tables)?;
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get().div_ceil(2)).min(THREADS);
        let next = Mutex::new(orgs.iter());
        let failed = Mutex::new(Vec::new());
        let checked = Mutex::new(&mut *self);
        std::thread::scope(|s| {
            for _ in 0..threads {
                s.spawn(|| {
                    loop {
                        let Some((name, org)) = next.lock().unwrap_or_else(|e| e.into_inner()).next() else { return };
                        let before = checked.lock().unwrap_or_else(|e| e.into_inner()).at.get(org).copied();
                        match one(&keep::path(dir, org), &scratch.join(org), tables, &digest, before) {
                            Ok(None) => {}
                            Ok(Some((ts, migrating))) => {
                                let mut checked = checked.lock().unwrap_or_else(|e| e.into_inner());
                                if checked.at.insert(org.clone(), ts).is_none() {
                                    for table in migrating {
                                        *checked.migrating.entry(table).or_default() += 1;
                                    }
                                }
                            }
                            Err(e) => {
                                let mut failed = failed.lock().unwrap_or_else(|e| e.into_inner());
                                failed.push(format!("org `{name}`: {e:#}"));
                                if failed.len() >= MAX_FAILED {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
        });
        let failed = failed.into_inner().unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(failed.is_empty(), "{}", failed.join("\n"));
        Ok(())
    }
}

/// Check the org in `dir`. `None`: it is as it was at `before`, or gone. Else the commit it was checked at, and its
/// migrating tables.
fn one(
    dir: &Path,
    scratch: &Path,
    tables: &[TableDef],
    digest: &str,
    before: Option<u64>,
) -> crate::Result<Option<(u64, Vec<String>)>> {
    let path = dir.join("data.db");
    let look = || -> crate::Result<_> {
        let conn = backup::open_existing(&path)?;
        let ts = storage::read_meta_u64(&conn, storage::META_TS)?;
        if before == Some(ts) {
            return Ok(None);
        }
        if opened_with(&conn)?.as_deref() == Some(digest) {
            return Ok(Some((ts, Vec::new())));
        }
        drop(conn);
        std::fs::create_dir_all(scratch)?;
        let copy = scratch.join("data.db");
        backup::snapshot_as(&path, &copy, true)?;
        let db = takeover::open_staged(scratch, tables, true)?;
        // Closed without folding its WAL in: it is deleted.
        let _wal = storage::keep_wal(&copy)?;
        let migrating = db.catalog().migrating_tables();
        drop(db);
        Ok(Some((ts, migrating)))
    };
    let result = look();
    let _ = std::fs::remove_dir_all(scratch);
    match result {
        // Deleted meanwhile, or not on this server yet (it is restored when it is used).
        Err(_) if !path.exists() => Ok(None),
        result => result.context("checking its database"),
    }
}
