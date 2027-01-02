//! What is kept of each org outside its directory: its replica, its backups, and its files in a bucket. All of it is
//! under `orgs/<directory>` in the place the main database has for the same (`--replicate-to`, `--backup-to` or the
//! dashboard's destination, `--storage`).
//!
//! - **Replication.** An open org ships its commits like the main database, and the last of them before it is closed.
//!   While they can't be shipped it is opened again every minute to try. An org whose directory isn't there (the
//!   server was lost, and only the main database restored) is restored from its replica when it is first used.
//! - **Backups.** A backup of the main database is followed by one of every org that has changed since its last, open
//!   or not (nothing is opened for it).
//! - **Deleted orgs.** Files in a bucket and the replica stay for `--replicate-keep`, so that the main database can
//!   still be restored to a time when the org existed; without replication they go at once. With a directory for
//!   `--storage`, each server deletes those that it has ([`delete_own_files`]). Its backups go once the main database has
//!   no scheduled backup left from before.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;

use super::{Org, org_dir, org_options};
use crate::ops::backup::{self, BackupSpec, BackupTarget, RestoreOptions, SnapshotSource};
use crate::ops::follow::Role;
use crate::ops::replicate::{self, PointInTime, ReplicationOptions, Replicator};
use crate::prelude::*;
use crate::runtime::App;
use crate::storage::StorageBackend;

/// How many orgs are backed up at once.
const BACKUPS: usize = 4;

/// What is left elsewhere of a deleted org (in the main database): its files in a bucket and its replica, then its
/// scheduled backups. The row goes with the last of them.
#[table(name = "_org_remains")]
#[index(by_at = [at])]
pub struct OrgRemains {
    // The org's directory name.
    pub dir: String,
    // Ms since the epoch.
    pub deleted_at: f64,
    // When its files and its replica go; none: they are gone.
    pub at: Option<f64>,
}

/// The place of an org's things below the main database's.
pub(crate) fn under(dir: &str) -> String {
    format!("orgs/{dir}")
}

/// The replication of an org: the main database's, to a place of its own.
pub(super) fn replication(main: &App, dir: &str) -> Option<ReplicationOptions> {
    let (options, target) = match main.replication() {
        Some(replicator) => (replicator.options().clone(), replicator.target().clone()),
        // Another server than the primary replicates nothing of the main database.
        None => main.org_registry()?.replicates_to(main)?,
    };
    let target = target.child(&under(dir));
    let every = main.options().orgs.as_ref().and_then(|orgs| orgs.replicate_every).unwrap_or(options.every);
    Some(ReplicationOptions { target: target.location.clone(), store: Some(target), every, ..options })
}

/// Restore the org's database into `dir` from its replica. False: there is none.
pub(super) async fn restore(main: &App, org: &Org, dir: &Path) -> crate::Result<bool> {
    let Some(ReplicationOptions { store: Some(target), .. }) = replication(main, &org.dir) else { return Ok(false) };
    if replicate::list_generations(&target).await?.is_empty() {
        return Ok(false);
    }
    // Opening it checks what `skip_verify` leaves out, but for the indexes, which the replay has just built.
    let options = RestoreOptions { storage_dir: None, skip_verify: true };
    let (_, info) = replicate::restore_locked(&target, dir, &PointInTime::default(), &options).await?;
    tracing::warn!(org = org.name, ts = info.ts, "restored an org whose database was missing from its replica");
    Ok(true)
}

/// Whether every commit of `app` is in its replica, if it has one.
pub(super) async fn is_shipped(app: &App) -> bool {
    match app.replication() {
        Some(replicator) => replicator.status(app).await.lag_commits == 0,
        None => true,
    }
}

/// Ship every commit of `app` before it is closed, in at most `wait`. False: some couldn't be.
pub(super) async fn ship(app: &App, wait: Duration) -> bool {
    let Some(replicator) = app.replication() else { return true };
    let all = async |r: &Arc<Replicator>| {
        r.sync_now(app).await?;
        r.flush(app).await
    };
    match tokio::time::timeout(wait, all(replicator)).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            tracing::warn!(org = app.org(), "an org is closed with commits that aren't replicated yet: {e:#}");
            false
        }
        Err(_) => {
            tracing::warn!(org = app.org(), "an org is closed with commits that aren't replicated yet: timed out");
            false
        }
    }
}

/// Back up every org that changed since its last backup, into `target`'s `orgs/`, and with `keep` delete scheduled
/// archives beyond that many. An error names the orgs it failed for; the others are done.
pub(crate) async fn back_up(
    main: &App,
    spec: &BackupSpec,
    target: &BackupTarget,
    keep: Option<usize>,
) -> crate::Result<()> {
    let Some(registry) = main.org_registry() else { return Ok(()) };
    let mut failed = Vec::new();
    // Each server backs up its own.
    let primary = main.options().role != Role::Follower;
    let orgs = main.read(|db| async move { db.query::<Org>().collect().await }).await?;
    if primary {
        let mut others: Vec<&str> = orgs.iter().map(|org| org.server.as_str()).filter(|s| *s != registry.me).collect();
        others.sort_unstable();
        others.dedup();
        let asked = others.into_iter().map(|server| async move {
            let request = super::proxy::BackUp { spec: *spec, keep };
            super::proxy::ask_to_back_up(main, server, &request).await.unwrap_or_else(|e| {
                tracing::error!(server, "having another server back up its orgs failed: {e:#}");
                vec![format!("all on the server `{server}`")]
            })
        });
        failed.extend(futures::future::join_all(asked).await.into_iter().flatten());
    }
    let me = registry.me.clone();
    let mut running = tokio::task::JoinSet::new();
    let mut waiting = orgs.into_iter().filter(|org| org.used && !org.deleted && org.server == me);
    loop {
        while running.len() < BACKUPS
            && let Some(org) = waiting.next()
        {
            let (main, spec, target) = (main.clone(), *spec, target.child(&under(&org.dir)));
            running.spawn(async move {
                let done = back_up_one(&main, &org, &spec, &target, keep).await;
                done.map_err(|e| {
                    tracing::error!(org = org.name, "backing up an org failed: {e:#}");
                    org.value.name
                })
            });
        }
        match running.join_next().await {
            Some(done) => failed.extend(done?.err()),
            None => break,
        }
    }
    if keep.is_some() && primary {
        forget_deleted(main, target).await?;
    }
    if !failed.is_empty() {
        return Err(NotBackedUp(failed).into());
    }
    Ok(())
}

/// The orgs that [`back_up`] failed for.
#[derive(Debug)]
pub(super) struct NotBackedUp(pub(super) Vec<String>);

impl std::fmt::Display for NotBackedUp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "backing up {} org(s) failed: {}", self.0.len(), self.0.join(", "))
    }
}

impl std::error::Error for NotBackedUp {}

async fn back_up_one(
    main: &App,
    org: &Org,
    spec: &BackupSpec,
    target: &BackupTarget,
    keep: Option<usize>,
) -> crate::Result<()> {
    let dir = org_dir(main, org)?;
    if !dir.join("data.db").exists() {
        // Not used on this server yet: its replica has it.
        return Ok(());
    }
    let path = dir.join("data.db");
    let ts = tokio::task::spawn_blocking(move || backup::ts_of(&path)).await??;
    if target.list().await?.iter().any(|b| b.scheduled == keep.is_some() && b.ts == Some(ts)) {
        return Ok(());
    }
    let source = SnapshotSource::new(&dir, &org_options(main, org).storage);
    backup::create_from(&source, main.dir(), main.db().clock(), spec, target, keep.is_some()).await?;
    if let Some(keep) = keep {
        target.rotate(keep).await?;
    }
    Ok(())
}

/// Delete the scheduled backups of orgs that were deleted before the oldest scheduled backup of the main database that
/// is left was made. (By when they were deleted, not by the age of their backups: an org that didn't change isn't
/// backed up again, so its last one goes with every later backup of the main database.)
async fn forget_deleted(main: &App, target: &BackupTarget) -> crate::Result<()> {
    let made = |b: &backup::BackupInfo| backup::time_from_name(&b.name).unwrap_or(b.created_at);
    let Some(oldest) = target.list().await?.iter().filter(|b| b.scheduled).map(made).reduce(f64::min) else {
        return Ok(());
    };
    let deleted = main.read(|db| async move { db.query::<OrgRemains>().collect().await }).await?;
    // (Each server has looked by then for files of its own.)
    let looked = main.db().clock().now_ms() - 2.0 * super::SWEEP_EVERY.as_secs_f64() * 1000.0;
    for remains in deleted.into_iter().filter(|r| r.deleted_at < oldest) {
        let of_org = target.child(&under(&remains.dir));
        for b in of_org.list().await?.into_iter().filter(|b| b.scheduled) {
            of_org.delete(&b.name).await?;
        }
        if remains.at.is_none() && remains.deleted_at < looked {
            main.write(|db| async move { db.delete(remains.id).await }).await?;
        }
    }
    Ok(())
}

/// What is left of the org in `dir`, deleted now.
pub(super) fn remains(main: &App, dir: &str) -> OrgRemains {
    // (Asked where the org was, which needn't be on the primary.)
    let keep = replication(main, dir).map_or(Duration::ZERO, |r| r.keep);
    let deleted_at = main.db().clock().now_ms();
    OrgRemains { dir: dir.to_string(), deleted_at, at: Some(deleted_at + keep.as_secs_f64() * 1000.0) }
}

/// Delete what is due of deleted orgs. Returns when the next are.
pub(super) async fn delete_remains(main: &App) -> crate::Result<Option<f64>> {
    let now = main.db().clock().now_ms();
    let due = main
        .read(|db| async move {
            let due = db.query::<OrgRemains>();
            due.with_index(OrgRemains::by_at, |q| q.gt(OrgRemains::at, None).lte(OrgRemains::at, Some(now)))
                .take(64)
                .await
        })
        .await?;
    for remains in due {
        let place = under(&remains.dir);
        let gone = async {
            main.storage().delete_under(&place).await.context("deleting its files")?;
            if let Some(r) = main.replication() {
                r.target().delete_under(&place).await.context("deleting its replica")?;
            }
            Ok::<_, crate::Error>(())
        };
        let gone = gone.await;
        if let Err(e) = &gone {
            tracing::error!(org = remains.dir, "deleting what is left of an org failed: {e:#}");
        }
        // The row stays for its backups (`forget_deleted`).
        let at = gone.is_err().then_some(now + super::RETRY_WAKE_MS);
        main.write(|db| async move { db.replace(remains.id, OrgRemains { at, ..remains.value }).await }).await?;
    }
    main.read(|db| async move {
        let next = db.query::<OrgRemains>().with_index(OrgRemains::by_at, |q| q.gt(OrgRemains::at, None));
        Ok(next.first().await?.and_then(|r| r.at))
    })
    .await
}

/// With `--storage <dir>`, an org has its files on each server that it was ever on (unless they share the directory):
/// delete here what is due of deleted orgs.
pub(super) async fn delete_own_files(main: &App) -> crate::Result<()> {
    let StorageBackend::Local(Some(path)) = &main.options().storage.backend else { return Ok(()) };
    let root = path.join("orgs");
    let Ok(entries) = std::fs::read_dir(&root) else { return Ok(()) };
    let mut here: Vec<String> = entries.filter_map(|e| e.ok()?.file_name().into_string().ok()).collect();
    if here.is_empty() {
        return Ok(());
    }
    let now = main.db().clock().now_ms();
    let deleted = main.read(|db| async move { db.query::<OrgRemains>().collect().await }).await?;
    // (Not those that the main database knows nothing of: it may be one from before they were made.)
    let due: std::collections::HashSet<String> =
        deleted.into_iter().filter(|r| r.at.is_none_or(|at| at <= now)).map(|r| r.value.dir).collect();
    here.retain(|dir| due.contains(dir));
    tokio::task::spawn_blocking(move || {
        for dir in here {
            let path = root.join(dir);
            match std::fs::remove_dir_all(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(anyhow::Error::from(e).context(format!("deleting {}", path.display())));
                }
                _ => {}
            }
        }
        Ok(())
    })
    .await?
}

/// Every org of the data directory `dir` that has a database: its name and directory name. Read from the main
/// database's file, also while a server runs (the command line).
pub(crate) fn list(dir: &Path) -> crate::Result<Vec<(String, String)>> {
    let path = dir.join("data.db");
    let conn = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("opening {}", path.display()))?;
    conn.pragma_update(None, "busy_timeout", 10_000)?;
    let mut rows = conn.prepare(
        "SELECT json FROM documents WHERE table_number = (SELECT table_number FROM _tables WHERE name = '_orgs')",
    )?;
    let orgs = rows.query_map([], |r| r.get::<_, String>(0))?;
    let mut out = Vec::new();
    for org in orgs {
        let org: Org = serde_json::from_str(&org?).context("reading an org's document")?;
        // (One of another server that shares the orgs is none of this directory's.)
        let here = org.server == super::servers::PRIMARY || self::path(dir, &org.dir).join("data.db").exists();
        if org.used && !org.deleted && here {
            out.push((org.name, org.dir));
        }
    }
    out.sort();
    Ok(out)
}

/// The directory name of the org `name` of the data directory `dir`.
pub(crate) fn find(dir: &Path, name: &str) -> crate::Result<String> {
    let found = list(dir)?.into_iter().find(|org| org.0 == name).map(|org| org.1);
    found.with_context(|| format!("there is no org `{name}` with a database in {}", dir.display()))
}

/// `orgs/<directory>` of the org in the data directory `dir`.
pub(crate) fn path(dir: &Path, org: &str) -> PathBuf {
    dir.join("orgs").join(org)
}
