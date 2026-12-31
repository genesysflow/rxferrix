//! Backups and restore.
//!
//! **Snapshot.** `data.db` is copied with `VACUUM INTO` on a separate connection. That is one read transaction: the
//! copy is a consistent snapshot at a single commit ts, and in WAL mode it never blocks the writer (mutations keep
//! committing while it runs; only WAL checkpoints wait for it). The copy is compact and self-contained (no `-wal`).
//! `aux.db` (the execution log and the job history) is copied the same way when asked for.
//!
//! **Archive** (`rxferrix-<UTC time>.tar.zst`, `rxferrix-auto-<UTC time>.tar.zst` for scheduled ones): a zstd-compressed
//! tar with
//!
//! | Entry | When |
//! |---|---|
//! | `data.db` | always |
//! | `aux.db` | `include_aux` (`--with-aux`) |
//! | `storage/<storage id>` | `include_files` (`--with-files`) and local file storage: the blob of every `_storage` document in the snapshot |
//! | `auth_secret.key` | only with `include_secret` (`--include-secret`): it signs sessions and upload URLs, so anyone holding the archive could forge them (it also encrypts the secrets in `_settings`: keep a copy safe either way) |
//! | `manifest.json` | always, last: format, version, creation time, the snapshot's commit ts, and the size and SHA-256 of every other entry |
//!
//! **Targets** ([`BackupTarget`]): a directory (default `<data dir>/backups`) or an S3-compatible bucket
//! (`s3://bucket/prefix`, credentials from the `AWS_*` variables), through the same `object_store` backends as file
//! storage.
//!
//! **Restore** ([`restore`], `rxferrix restore <archive>`) is offline: it takes the data directory lock (so it refuses
//! while a server runs), extracts the archive next to the data, checks every entry against the manifest, runs SQLite's
//! `integrity_check`, opens the database with this binary's tables (schema check) and runs `verify_indexes`. Only then
//! does it move the current `data.db` (with its `-wal`/`-shm`), `aux.db` and, if the archive has one,
//! `auth_secret.key` into `<dir>/pre-restore-<time>/` and the restored files into place. Blobs are added to the local
//! storage directory (existing ones are kept). The two halves are [`prepare`] (extract and check, anywhere) and
//! [`apply_staged`] (swap, offline); `super::restore` uses them to stage a restore from the dashboard while the server
//! runs and apply it at the next start.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Table as _;
use crate::auth::keyfile::KeyFile;
use crate::auth::tokens::SECRET_FILE;
use crate::id::DocId;
use crate::prelude::*;
use crate::runtime::App;
use crate::storage::{StorageBackend, StorageConfig};

/// `manifest.json`'s `format`.
pub const MANIFEST_FORMAT: &str = "rxferrix-backup";
/// `manifest.json`'s `version`.
pub const MANIFEST_VERSION: u32 = 1;
/// Name prefix of every backup archive; scheduled ones continue with `auto-`.
pub const NAME_PREFIX: &str = "rxferrix-";
const AUTO_PREFIX: &str = "rxferrix-auto-";
/// File extension of backup archives.
pub const EXTENSION: &str = ".tar.zst";
/// Name of the cron that runs scheduled backups.
pub const CRON_NAME: &str = "rxferrix-backup";

/// What a backup contains besides `data.db`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", default)]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
pub struct BackupSpec {
    /// `aux.db`: the execution log and the job history.
    pub include_aux: bool,
    /// The blobs of stored files, when they are in a local directory (S3 storage is not copied).
    pub include_files: bool,
    /// `auth_secret.key`. Anyone with the archive can then forge sessions and upload URLs: keep it safe.
    pub include_secret: bool,
}

/// A backup archive in a target.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
pub struct BackupInfo {
    /// The archive's file name, e.g. `rxferrix-20261009T120000.000Z.tar.zst`.
    pub name: String,
    #[ts(type = "number")]
    pub bytes: u64,
    /// When it was written (ms since the epoch).
    pub created_at: f64,
    /// Written by a scheduled backup (`rxferrix-auto-*`; only those are rotated).
    pub scheduled: bool,
    /// The commit ts of the snapshot. Embedded in the archive name, so listings report it too; `None` for archives
    /// named before that (or renamed by hand).
    #[ts(type = "number | null")]
    pub ts: Option<u64>,
}

/// One entry of `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

/// `manifest.json`, the last entry of an archive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format: String,
    pub version: u32,
    /// ms since the epoch.
    pub created_at: f64,
    pub rxferrix_version: String,
    /// The commit ts of the `data.db` snapshot.
    pub ts: u64,
    /// The wall-clock ms of that commit (`_meta.time`; 0 in archives written before it was recorded).
    #[serde(default)]
    pub commit_time: f64,
    /// `"included"`, `"excluded"` or `"remote"` (S3 storage, never copied).
    pub storage: String,
    /// `_storage` documents whose blob was missing when the backup was taken.
    pub missing_blobs: u64,
    pub files: Vec<ManifestFile>,
}

/// Where a snapshot is taken from.
#[derive(Debug, Clone)]
pub struct SnapshotSource {
    /// The data directory (`data.db`, `aux.db`, `auth_secret.key`).
    pub dir: PathBuf,
    /// The local blob directory, or `None` when file storage is remote.
    pub storage_dir: Option<PathBuf>,
}

impl SnapshotSource {
    /// The data directory with the given file storage configuration.
    pub fn new(dir: &Path, storage: &StorageConfig) -> SnapshotSource {
        SnapshotSource { dir: dir.to_path_buf(), storage_dir: local_storage_dir(dir, &storage.backend) }
    }

    fn of_app(app: &App) -> SnapshotSource {
        SnapshotSource::new(app.dir(), app.storage().config())
    }
}

/// The directory blobs live in, for local storage.
pub(crate) fn local_storage_dir(dir: &Path, backend: &StorageBackend) -> Option<PathBuf> {
    match backend {
        StorageBackend::Local(None) => Some(dir.join("storage")),
        StorageBackend::Local(Some(d)) => Some(d.clone()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Writing an archive
// ---------------------------------------------------------------------------------------------------------------------

/// Open an existing database for reading (and `VACUUM INTO`) without creating it.
pub(crate) fn open_existing(path: &Path) -> crate::Result<Connection> {
    anyhow::ensure!(path.exists(), "{} does not exist", path.display());
    crate::db::search::vector::register_extension();
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .with_context(|| format!("opening {}", path.display()))?;
    conn.pragma_update(None, "busy_timeout", 10_000)?;
    Ok(conn)
}

/// The ts of the latest commit in the database at `path`.
pub(crate) fn ts_of(path: &Path) -> crate::Result<u64> {
    crate::db::storage::read_meta_u64(&open_existing(path)?, crate::db::storage::META_TS)
}

/// The `VACUUM INTO` copies running in this process, by id, so that a shutdown can interrupt them
/// ([`interrupt_snapshots`]).
static SNAPSHOTS: std::sync::Mutex<Vec<(u64, rusqlite::InterruptHandle)>> = std::sync::Mutex::new(Vec::new());

/// Copy the database at `src` to `dest` (which must not exist) as a consistent snapshot, with `VACUUM INTO`.
pub fn snapshot_db(src: &Path, dest: &Path) -> crate::Result<()> {
    snapshot_as(src, dest, false)
}

/// [`snapshot_db`], not synced to the disk with `scratch`: for a copy that is deleted again.
pub(crate) fn snapshot_as(src: &Path, dest: &Path, scratch: bool) -> crate::Result<()> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    struct Running(u64);
    impl Drop for Running {
        fn drop(&mut self) {
            SNAPSHOTS.lock().unwrap_or_else(|e| e.into_inner()).retain(|(id, _)| *id != self.0);
        }
    }
    let conn = open_existing(src)?;
    if scratch {
        // Of the copy too: `VACUUM INTO` writes it the way this connection writes. So it must not be the one that folds
        // the source's WAL in, as the last connection to close does: without a sync, a power loss would tear the source.
        conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        conn.pragma_update(None, "synchronous", "OFF")?;
    }
    let dest_str = dest.to_str().context("backup path is not valid UTF-8")?;
    let running = Running(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    SNAPSHOTS.lock().unwrap_or_else(|e| e.into_inner()).push((running.0, conn.get_interrupt_handle()));
    conn.execute("VACUUM INTO ?1", [dest_str]).with_context(|| format!("snapshotting {}", src.display()))?;
    drop(running);
    Ok(())
}

/// Interrupt every [`snapshot_db`] running in this process (they fail with "interrupted"); copies started later aren't
/// affected. A server that stops calls it: a copy of a large database could otherwise keep its connection to
/// `data.db` open for minutes after the server let go of the data directory, and a new server may already have moved
/// that file. SQLite ignores an interrupt that comes before the statement starts, so a thread repeats it until each
/// of these copies has ended (for at most a minute).
pub fn interrupt_snapshots() {
    let targets: Vec<u64> = SNAPSHOTS.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(id, _)| *id).collect();
    if targets.is_empty() {
        return;
    }
    std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while std::time::Instant::now() < deadline {
            {
                let running = SNAPSHOTS.lock().unwrap_or_else(|e| e.into_inner());
                let mut left = running.iter().filter(|(id, _)| targets.contains(id)).peekable();
                if left.peek().is_none() {
                    return;
                }
                left.for_each(|(_, handle)| handle.interrupt());
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });
}

/// A reader that hashes what passes through it.
struct Hashing<R> {
    inner: R,
    hasher: Sha256,
    bytes: u64,
}

impl<R: Read> Read for Hashing<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        self.bytes += n as u64;
        Ok(n)
    }
}

fn append_file<W: Write>(
    tar: &mut tar::Builder<W>,
    path: &Path,
    name: &str,
    mtime: u64,
) -> crate::Result<ManifestFile> {
    let file = std::fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
    let len = file.metadata()?.len();
    let mut header = tar::Header::new_gnu();
    header.set_size(len);
    header.set_mode(0o600);
    header.set_mtime(mtime);
    header.set_entry_type(tar::EntryType::Regular);
    let mut reader = Hashing { inner: file.take(len), hasher: Sha256::new(), bytes: 0 };
    tar.append_data(&mut header, name, &mut reader).with_context(|| format!("archiving {name}"))?;
    anyhow::ensure!(reader.bytes == len, "{} changed size while it was archived", path.display());
    Ok(ManifestFile {
        path: name.to_string(),
        bytes: len,
        sha256: data_encoding::HEXLOWER.encode(&reader.hasher.finalize()),
    })
}

/// The ids of every `_storage` document in the database at `db`.
fn stored_file_ids(db: &Path) -> crate::Result<Vec<DocId>> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let number: Option<u32> = conn
        .query_row("SELECT table_number FROM _tables WHERE name = ?1", [crate::storage::StoredFile::NAME], |r| r.get(0))
        .optional()?;
    let Some(number) = number else { return Ok(Vec::new()) };
    let mut ids = Vec::new();
    crate::db::storage::for_each_document(&conn, number, |id, _| {
        ids.push(DocId(id));
        Ok(())
    })?;
    Ok(ids)
}

/// The commit ts and time of a snapshot copy, after removing its replication journal and state
/// (`crate::db::journal::scrub`): a backup describes the data, not a replication stream, and a database restored from
/// it starts a new replication generation.
fn prepare_copy(db: &Path) -> crate::Result<(u64, f64)> {
    let conn = Connection::open(db)?;
    let ts = crate::db::storage::read_meta_u64(&conn, crate::db::storage::META_TS)?;
    let time = crate::db::storage::read_meta_f64(&conn, crate::db::storage::META_TIME)?;
    let journal_bytes = crate::db::journal::stats(&conn).ok().flatten().map(|(.., bytes)| bytes);
    // The pages the journal rows free are zeroed (they compress to nearly nothing)...
    conn.pragma_update(None, "secure_delete", true)?;
    crate::db::journal::scrub(&conn)?;
    // ...and only when they are a large part of the file is it rewritten without them (a restored database would
    // otherwise keep them as free space): rewriting all of it to drop a few unapplied commits took longer than the
    // rest of the backup.
    let file_bytes = std::fs::metadata(db)?.len();
    if journal_bytes.is_some_and(|bytes| bytes.saturating_mul(4) > file_bytes) {
        conn.execute_batch("VACUUM")?;
    }
    Ok((ts, time))
}

/// Write a backup archive of `source` to `out` (blocking). The archive is written to a temporary file next to `out`
/// and renamed into place when complete.
pub fn write_archive(source: &SnapshotSource, spec: &BackupSpec, out: &Path, now_ms: f64) -> crate::Result<Manifest> {
    let parent = out.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    let work = tempfile::Builder::new().prefix(".rxferrix-backup-").tempdir_in(&source.dir)?;
    let data = work.path().join("data.db");
    snapshot_db(&source.dir.join("data.db"), &data)?;
    let (ts, commit_time) = prepare_copy(&data)?;
    let aux_src = source.dir.join("aux.db");
    let aux = if spec.include_aux && aux_src.exists() {
        let aux = work.path().join("aux.db");
        snapshot_db(&aux_src, &aux)?;
        Some(aux)
    } else {
        None
    };

    let partial = tempfile::Builder::new().prefix(".rxferrix-backup-").suffix(".partial").tempfile_in(parent)?;
    let mtime = (now_ms / 1000.0) as u64;
    let encoder = zstd::Encoder::new(partial.as_file(), 3)?;
    let mut tar = tar::Builder::new(encoder);
    let mut files = vec![append_file(&mut tar, &data, "data.db", mtime)?];
    if let Some(aux) = &aux {
        files.push(append_file(&mut tar, aux, "aux.db", mtime)?);
    }
    let mut missing_blobs = 0;
    let storage = match (&source.storage_dir, spec.include_files) {
        (None, _) => "remote",
        (Some(_), false) => "excluded",
        (Some(dir), true) => {
            for id in stored_file_ids(&data)? {
                let name = id.encode();
                let blob = dir.join(&name);
                if blob.is_file() {
                    files.push(append_file(&mut tar, &blob, &format!("storage/{name}"), mtime)?);
                } else {
                    missing_blobs += 1;
                }
            }
            if missing_blobs > 0 {
                tracing::warn!(
                    "backup: {missing_blobs} stored file(s) have no blob; their documents are backed up anyway"
                );
            }
            "included"
        }
    };
    if spec.include_secret {
        let secret = source.dir.join(SECRET_FILE);
        if secret.exists() {
            tracing::warn!(
                "backup: including {SECRET_FILE}: anyone holding this archive can forge sessions and upload URLs"
            );
            files.push(append_file(&mut tar, &secret, SECRET_FILE, mtime)?);
        }
    }
    let manifest = Manifest {
        format: MANIFEST_FORMAT.into(),
        version: MANIFEST_VERSION,
        created_at: now_ms,
        rxferrix_version: env!("CARGO_PKG_VERSION").into(),
        ts,
        commit_time,
        storage: storage.into(),
        missing_blobs,
        files,
    };
    let json = serde_json::to_vec_pretty(&manifest)?;
    let mut header = tar::Header::new_gnu();
    header.set_size(json.len() as u64);
    header.set_mode(0o600);
    header.set_mtime(mtime);
    header.set_entry_type(tar::EntryType::Regular);
    tar.append_data(&mut header, "manifest.json", json.as_slice())?;
    let encoder = tar.into_inner()?;
    let file = encoder.finish()?;
    file.sync_all()?;
    partial.persist(out).with_context(|| format!("writing {}", out.display()))?;
    // The archive's name in its directory, so a power loss right after "Wrote ..." doesn't take it away.
    sync_dir(out.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")))?;
    Ok(manifest)
}

// ---------------------------------------------------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------------------------------------------------

/// Where backups are kept: a directory or an S3-compatible bucket (with a key prefix).
#[derive(Clone)]
pub struct BackupTarget {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    /// What it was parsed from (for messages).
    pub location: String,
}

impl std::fmt::Debug for BackupTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupTarget").field("location", &self.location).finish()
    }
}

impl BackupTarget {
    /// A directory (created if missing), `file:///dir`, or `s3://bucket/prefix`. A relative directory is relative to
    /// the working directory.
    pub fn parse(location: &str, data_dir: &Path) -> crate::Result<BackupTarget> {
        let backend = StorageBackend::parse(location).context("invalid backup target")?;
        let config = StorageConfig { backend, ..Default::default() };
        // A backup reported as written is on the disk (a local directory target).
        let (store, prefix, _) = config.build_store(data_dir, true)?;
        Ok(BackupTarget { store, prefix, location: location.to_string() })
    }

    /// `<data dir>/backups`.
    pub fn default_for(data_dir: &Path) -> crate::Result<BackupTarget> {
        let dir = data_dir.join("backups");
        Self::parse(dir.to_str().context("data dir is not valid UTF-8")?, data_dir)
    }

    /// The target configured for `app`: `AppOptions::ops.backup_target` (`--backup-to`), else the destination of the
    /// `backups` setting (the dashboard; `crate::settings::backups`), else `<data dir>/backups`.
    /// An org's is a place of its own in the main app's.
    pub fn for_app(app: &App) -> crate::Result<BackupTarget> {
        if let Some(org) = &app.options().org {
            let main = org.main.upgrade().context("the server is stopping")?;
            return Ok(Self::for_app(&main)?.child(&crate::orgs::keep::under(&org.dir)));
        }
        if let Some(t) = app.options().ops.backup_target.as_deref().filter(|t| !t.trim().is_empty()) {
            return Self::parse(t, app.dir());
        }
        match app.backup_settings() {
            Some(settings) => settings.target(app.dir()),
            None => Self::default_for(app.dir()),
        }
    }

    /// Check that archives can be stored here: write a small object, find it in a listing, delete it.
    pub async fn probe(&self) -> crate::Result<()> {
        let name = format!(".rxferrix-probe-{}", rand::random::<u64>());
        let path = self.path(&name);
        self.store.put(&path, b"rxferrix backup destination check".to_vec().into()).await.context("writing")?;
        let head = self.store.head(&path).await.context("reading it back");
        let deleted = self.store.delete(&path).await.context("deleting it");
        head?;
        deleted?;
        Ok(())
    }

    /// Any object store, with archives under `prefix` (tests, custom setups).
    pub fn object_store(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> BackupTarget {
        let prefix = prefix.into().trim_matches('/').to_string();
        BackupTarget { location: format!("{store}/{prefix}"), store, prefix }
    }

    fn path(&self, name: &str) -> ObjectPath {
        if self.prefix.is_empty() {
            ObjectPath::from(name)
        } else {
            ObjectPath::from(format!("{}/{name}", self.prefix))
        }
    }

    /// The same store with archives under `<prefix>/<sub>` (replication keeps each generation's snapshots there).
    pub fn child(&self, sub: &str) -> BackupTarget {
        let sub = sub.trim_matches('/');
        let prefix = if self.prefix.is_empty() { sub.to_string() } else { format!("{}/{sub}", self.prefix) };
        BackupTarget {
            store: self.store.clone(),
            location: format!("{}/{sub}", self.location.trim_end_matches('/')),
            prefix,
        }
    }

    /// Delete everything in the directory `sub`.
    pub(crate) async fn delete_under(&self, sub: &str) -> crate::Result<()> {
        super::upload::delete_under(&self.store, &self.path(sub)).await
    }

    /// The object store and the path of `rel` under the prefix (`crate::ops::replicate`).
    pub(crate) fn raw(&self, rel: &str) -> (&Arc<dyn ObjectStore>, ObjectPath) {
        (&self.store, self.path(rel))
    }

    /// Upload a finished archive file as `name`.
    pub async fn upload_file(&self, file: &Path, name: &str) -> crate::Result<()> {
        super::upload::put_parts(&self.store, &self.path(name), file).await.context("uploading the backup")
    }

    /// Every archive in the target, newest first.
    pub async fn list(&self) -> crate::Result<Vec<BackupInfo>> {
        let prefix = (!self.prefix.is_empty()).then(|| ObjectPath::from(self.prefix.as_str()));
        let mut listing = self.store.list(prefix.as_ref());
        let mut out = Vec::new();
        while let Some(meta) = listing.next().await {
            let meta = meta.context("listing backups")?;
            let Some(name) = meta.location.filename() else { continue };
            if meta.location != self.path(name) || validate_name(name).is_err() {
                continue;
            }
            out.push(BackupInfo {
                name: name.to_string(),
                bytes: meta.size,
                created_at: meta.last_modified.timestamp_millis() as f64,
                scheduled: name.starts_with(AUTO_PREFIX),
                ts: ts_from_name(name),
            });
        }
        // Names embed the UTC time, so without their prefix they sort chronologically.
        out.sort_by(|a, b| name_after_prefix(&b.name).cmp(&name_after_prefix(&a.name)));
        Ok(out)
    }

    /// Open an archive for download: its size and a stream of its bytes.
    pub async fn open(
        &self,
        name: &str,
    ) -> crate::Result<Option<(u64, futures::stream::BoxStream<'static, object_store::Result<axum::body::Bytes>>)>>
    {
        validate_name(name)?;
        match self.store.get(&self.path(name)).await {
            Ok(r) => Ok(Some((r.meta.size, r.into_stream()))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e).context("reading a backup"),
        }
    }

    /// Open an archive like [`Self::open`], with its metadata, for [`Self::open_unchanged`] to read the same version
    /// again.
    pub(crate) async fn open_with_meta(
        &self,
        name: &str,
    ) -> crate::Result<
        Option<(
            object_store::ObjectMeta,
            futures::stream::BoxStream<'static, object_store::Result<axum::body::Bytes>>,
        )>,
    > {
        validate_name(name)?;
        match self.store.get(&self.path(name)).await {
            Ok(r) => Ok(Some((r.meta.clone(), r.into_stream()))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e).context("reading a backup"),
        }
    }

    /// Open the version of an archive that `meta` describes: `None` if it changed since (or is gone).
    pub(crate) async fn open_unchanged(
        &self,
        name: &str,
        meta: &object_store::ObjectMeta,
    ) -> crate::Result<Option<futures::stream::BoxStream<'static, object_store::Result<axum::body::Bytes>>>> {
        validate_name(name)?;
        let options = object_store::GetOptions {
            if_match: meta.e_tag.clone(),
            if_unmodified_since: Some(meta.last_modified),
            ..Default::default()
        };
        match self.store.get_opts(&self.path(name), options).await {
            Ok(r) if r.meta.size == meta.size && r.meta.e_tag == meta.e_tag => Ok(Some(r.into_stream())),
            Ok(_)
            | Err(object_store::Error::NotFound { .. })
            | Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::NotModified { .. }) => Ok(None),
            Err(e) => Err(e).context("reading a backup"),
        }
    }

    /// Download an archive to a local file.
    pub async fn download(&self, name: &str, dest: &Path) -> crate::Result<()> {
        let (_, mut stream) =
            self.open(name).await?.with_context(|| format!("backup {name} not found in {}", self.location))?;
        let mut f = tokio::fs::File::create(dest).await?;
        while let Some(chunk) = stream.next().await {
            tokio::io::AsyncWriteExt::write_all(&mut f, &chunk?).await?;
        }
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        Ok(())
    }

    /// Delete an archive. `false` if it didn't exist.
    pub async fn delete(&self, name: &str) -> crate::Result<bool> {
        validate_name(name)?;
        let path = self.path(name);
        match self.store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(e).context("deleting a backup"),
            Ok(_) => {}
        }
        self.store.delete(&path).await.context("deleting a backup")?;
        Ok(true)
    }

    /// Keep the newest `keep` scheduled archives (`rxferrix-auto-*`) and delete the rest. Returns the deleted names.
    pub async fn rotate(&self, keep: usize) -> crate::Result<Vec<String>> {
        let scheduled: Vec<BackupInfo> = self.list().await?.into_iter().filter(|b| b.scheduled).collect();
        let mut deleted = Vec::new();
        for old in scheduled.into_iter().skip(keep) {
            self.delete(&old.name).await?;
            deleted.push(old.name);
        }
        Ok(deleted)
    }
}

/// Archive names are `rxferrix-<letters, digits, '.', '-', '_'>.tar.zst`: never a path.
pub fn validate_name(name: &str) -> crate::Result<()> {
    let ok = name.starts_with(NAME_PREFIX)
        && name.ends_with(EXTENSION)
        && name.len() <= 200
        && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        && !name.contains("..");
    if !ok {
        return Err(
            UserError::new("invalid_name", format!("`{name}` is not a backup name (rxferrix-….tar.zst)")).into()
        );
    }
    Ok(())
}

/// The archive name for a backup made at `now_ms`.
pub fn archive_name(now_ms: f64, scheduled: bool) -> String {
    let prefix = if scheduled { AUTO_PREFIX } else { NAME_PREFIX };
    format!("{prefix}{}{EXTENSION}", super::file_timestamp(now_ms))
}

/// The stored name of a backup made at `now_ms` whose snapshot is at commit `ts`: `rxferrix-<time>-ts<ts>.tar.zst`. The
/// ts in the name lets [`BackupTarget::list`] report it without opening archives (cheap on S3 too); names still sort
/// chronologically since the time comes first.
pub fn archive_name_with_ts(now_ms: f64, scheduled: bool, ts: u64) -> String {
    let base = archive_name(now_ms, scheduled);
    format!("{}-ts{ts}{EXTENSION}", base.trim_end_matches(EXTENSION))
}

/// A backup's name from its time on (`<time>-ts<ts>.tar.zst`), whether it is a scheduled one or not. `None` if it isn't
/// a backup's name.
pub(crate) fn name_after_prefix(name: &str) -> Option<&str> {
    name.strip_prefix(AUTO_PREFIX).or_else(|| name.strip_prefix(NAME_PREFIX))
}

/// The time in an archive's name, in ms since the epoch.
pub(crate) fn time_from_name(name: &str) -> Option<f64> {
    super::parse_file_timestamp(name_after_prefix(name)?.get(..20)?)
}

/// The snapshot ts embedded in a backup name by [`archive_name_with_ts`], if any (older names have none).
pub fn ts_from_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(EXTENSION)?;
    let (_, ts) = stem.rsplit_once("-ts")?;
    ts.parse().ok()
}

// ---------------------------------------------------------------------------------------------------------------------
// Backups of a running app
// ---------------------------------------------------------------------------------------------------------------------

/// One backup at a time per process, but for the orgs' (small databases, and many).
static RUNNING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static ORGS_RUNNING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// Take a backup of `app` while it runs and store it in `target`. Writes keep committing meanwhile.
pub async fn create(app: &App, spec: &BackupSpec, target: &BackupTarget, scheduled: bool) -> crate::Result<BackupInfo> {
    Ok(create_with_manifest(app, spec, target, scheduled).await?.0)
}

/// [`create`], also returning the archive's manifest.
pub(crate) async fn create_with_manifest(
    app: &App,
    spec: &BackupSpec,
    target: &BackupTarget,
    scheduled: bool,
) -> crate::Result<(BackupInfo, Manifest)> {
    if app.org().is_some() {
        return create_from(&SnapshotSource::of_app(app), app.dir(), app.db().clock(), spec, target, scheduled).await;
    }
    let _one = RUNNING.lock().await;
    archive(&SnapshotSource::of_app(app), app.dir(), app.db().clock(), spec, target, scheduled).await
}

/// Back up the org's database at `source`, open or not, using a directory in `work_in` meanwhile.
pub(crate) async fn create_from(
    source: &SnapshotSource,
    work_in: &Path,
    clock: &crate::db::Clock,
    spec: &BackupSpec,
    target: &BackupTarget,
    scheduled: bool,
) -> crate::Result<(BackupInfo, Manifest)> {
    let _one = ORGS_RUNNING.acquire().await?;
    archive(source, work_in, clock, spec, target, scheduled).await
}

async fn archive(
    source: &SnapshotSource,
    work_in: &Path,
    clock: &crate::db::Clock,
    spec: &BackupSpec,
    target: &BackupTarget,
    scheduled: bool,
) -> crate::Result<(BackupInfo, Manifest)> {
    let now = clock.now_ms();
    let name = archive_name(now, scheduled);
    let work = tempfile::Builder::new().prefix(".rxferrix-backup-").tempdir_in(work_in)?;
    let local = work.path().join(&name);
    let (spec2, local2, source2) = (*spec, local.clone(), source.clone());
    let manifest = tokio::task::spawn_blocking(move || write_archive(&source2, &spec2, &local2, now)).await??;
    let bytes = std::fs::metadata(&local)?.len();
    // `now` was read before the copy was taken, and commits made in between are in it. The time in the name must
    // not be earlier than what the archive holds: a point-in-time restore picks its base snapshot by it, and one
    // "from before" the requested time would bring along commits from after it. Rounded up (names keep whole
    // milliseconds), and never later than the clock is now: commit times only grow, so after the clock was set back
    // they run ahead of it, and a name from the future would hold up the next snapshot and tie with it in rotation.
    let at = now.max(manifest.commit_time.min(clock.now_ms())).ceil();
    let name = archive_name_with_ts(at, scheduled, manifest.ts);
    target.upload_file(&local, &name).await.with_context(|| format!("storing the backup in {}", target.location))?;
    tracing::info!(name, bytes, ts = manifest.ts, target = %target.location, "backup written");
    Ok((BackupInfo { name, bytes, created_at: at, scheduled, ts: Some(manifest.ts) }, manifest))
}

/// The settings of scheduled backups: the args of the [`run_scheduled`](fn@run_scheduled) cron.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
pub struct ScheduledBackup {
    /// The target (`None`: the app's backup target, `AppOptions::ops.backup_target` or `<data dir>/backups`).
    pub to: Option<String>,
    /// How many scheduled archives to keep.
    pub keep: u32,
    pub include_aux: bool,
    pub include_files: bool,
}

impl ScheduledBackup {
    /// The interval cron that runs these backups every `every` (named [`CRON_NAME`]; it shows on the dashboard's
    /// Scheduler page).
    pub fn cron(self, every: impl Into<std::time::Duration>) -> crate::scheduler::CronSpec {
        crate::scheduler::CronSpec::interval::<run_scheduled>(CRON_NAME, every, (self,))
    }
}

/// A scheduled backup: take one, store it, then delete scheduled archives beyond `keep`.
#[internal_action]
pub async fn run_scheduled(ctx: &ActionCtx, schedule: ScheduledBackup) -> Result<BackupInfo> {
    let app = &ctx.app;
    let target = match schedule.to.as_deref().filter(|t| !t.trim().is_empty()) {
        Some(t) => BackupTarget::parse(t, app.dir())?,
        None => BackupTarget::for_app(app)?,
    };
    let spec =
        BackupSpec { include_aux: schedule.include_aux, include_files: schedule.include_files, include_secret: false };
    let info = create(app, &spec, &target, true).await?;
    let deleted = target.rotate(schedule.keep.max(1) as usize).await?;
    if !deleted.is_empty() {
        crate::log::info!("deleted {} old scheduled backup(s): {}", deleted.len(), deleted.join(", "));
    }
    crate::orgs::keep::back_up(app, &spec, &target, Some(schedule.keep.max(1) as usize)).await?;
    Ok(info)
}

// ---------------------------------------------------------------------------------------------------------------------
// Restore
// ---------------------------------------------------------------------------------------------------------------------

/// Options of [`restore`].
#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    /// Where to put restored blobs (default `<dir>/storage`).
    pub storage_dir: Option<PathBuf>,
    /// Skip opening the database with this binary's tables and `verify_indexes` (the integrity check and the
    /// manifest checks still run).
    pub skip_verify: bool,
}

/// What [`restore`] did.
#[derive(Debug, Clone)]
pub struct RestoreReport {
    pub manifest: Manifest,
    /// Where the previous database files were moved (if there were any).
    pub previous: Option<PathBuf>,
    /// Blobs written into the storage directory.
    pub blobs_restored: u64,
}

/// Which archive entries may be restored and where they go.
fn entry_kind(name: &str) -> Option<&'static str> {
    match name {
        "manifest.json" | "data.db" | "aux.db" | SECRET_FILE => Some("file"),
        _ => {
            let blob = name.strip_prefix("storage/")?;
            DocId::decode(blob).ok().map(|_| "blob")
        }
    }
}

/// Whether the archive read from `archive` holds `auth_secret.key` (blocking; reads it through, extracting nothing).
pub(crate) fn holds_secret(archive: impl Read) -> crate::Result<bool> {
    let decoder = zstd::Decoder::new(archive).context("not a zstd archive")?;
    let mut tar = tar::Archive::new(decoder);
    for entry in tar.entries().context("reading the archive")? {
        if entry.context("reading the archive")?.path()?.as_os_str() == SECRET_FILE {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Extract and check an archive into `staging` (blocking). Returns the manifest.
fn extract(archive: &Path, staging: &Path) -> crate::Result<Manifest> {
    let file = std::fs::File::open(archive).with_context(|| format!("opening {}", archive.display()))?;
    let decoder = zstd::Decoder::new(file).context("not a zstd archive")?;
    let mut tar = tar::Archive::new(decoder);
    let mut seen: BTreeMap<String, ManifestFile> = BTreeMap::new();
    std::fs::create_dir_all(staging.join("storage"))?;
    for entry in tar.entries().context("reading the archive")? {
        let mut entry = entry.context("reading the archive")?;
        let name = entry.path()?.to_string_lossy().into_owned();
        if entry.header().entry_type() != tar::EntryType::Regular || entry_kind(&name).is_none() {
            bail!("unexpected entry `{name}` in the archive: not a rxferrix backup?");
        }
        if seen.contains_key(&name) {
            bail!("duplicate entry `{name}` in the archive");
        }
        let dest = staging.join(&name);
        let mut out = create_staged(&dest, name == SECRET_FILE)?;
        let mut reader = Hashing { inner: &mut entry, hasher: Sha256::new(), bytes: 0 };
        std::io::copy(&mut reader, &mut out)?;
        out.sync_all()?;
        let sha256 = data_encoding::HEXLOWER.encode(&reader.hasher.finalize());
        seen.insert(name.clone(), ManifestFile { path: name, bytes: reader.bytes, sha256 });
    }
    let raw = std::fs::read(staging.join("manifest.json"))
        .context("the archive has no manifest.json: not a rxferrix backup?")?;
    let manifest: Manifest = serde_json::from_slice(&raw).context("invalid manifest.json")?;
    if manifest.format != MANIFEST_FORMAT {
        bail!("not a rxferrix backup (format `{}`)", manifest.format);
    }
    if manifest.version > MANIFEST_VERSION {
        bail!("backup format version {} is newer than this binary supports ({MANIFEST_VERSION})", manifest.version);
    }
    seen.remove("manifest.json");
    for file in &manifest.files {
        match seen.remove(&file.path) {
            Some(found) if found == *file => {}
            Some(_) => bail!("`{}` does not match its checksum in the manifest: the archive is corrupt", file.path),
            None => bail!("`{}` is listed in the manifest but missing from the archive", file.path),
        }
    }
    if let Some(extra) = seen.keys().next() {
        bail!("`{extra}` is in the archive but not in its manifest");
    }
    if !manifest.files.iter().any(|f| f.path == "data.db") {
        bail!("the archive has no data.db");
    }
    for db in ["data.db", "aux.db"] {
        let path = staging.join(db);
        if path.exists() {
            let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let result: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
            if result != "ok" {
                bail!("{db} in the archive fails SQLite's integrity check: {result}");
            }
            // RxFerrix never creates triggers or views; one in a backup was put there by hand, and would run (or be
            // read) with every later write.
            let extra: Option<String> = conn
                .query_row(
                    "SELECT type || ' ' || name FROM sqlite_master WHERE type IN ('trigger', 'view') LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(extra) = extra {
                bail!("{db} in the archive contains a {extra}, which rxferrix never creates: refusing it");
            }
        }
    }
    Ok(manifest)
}

/// Open the restored database with this binary's tables and check every index. Leaves no `-wal`/`-shm` behind. Opened
/// as `serve` would: a table whose documents predate a changed type opens if a migration for it is declared (a backup
/// taken before the migration ran).
pub(crate) async fn verify(staging: &Path) -> crate::Result<()> {
    let tables = crate::runtime::registered_tables();
    let migrations = crate::migrations::declared(&tables)?;
    let dir = staging.to_path_buf();
    let db = tokio::task::spawn_blocking(move || {
        crate::db::Database::open_with_migrations(&dir, &tables, &Default::default(), &migrations)
    })
    .await?
    .context("the backup can't be opened by this binary")?;
    let problems = db.verify_indexes().await?;
    drop(db);
    if !problems.is_empty() {
        bail!("the backup's indexes are inconsistent: {}", problems.join("; "));
    }
    close_wal(staging).await
}

/// Fold anything left in the staged database's WAL back into data.db and leave WAL mode, before it moves.
pub(crate) async fn close_wal(staging: &Path) -> crate::Result<()> {
    // The vector index thread of a database just dropped (`db::search::ann`) may hold its reader for a moment longer,
    // and leaving WAL mode needs every other connection gone (SQLite doesn't wait for that): retry for a while.
    let path = staging.join("data.db");
    tokio::task::spawn_blocking(move || -> crate::Result<()> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let attempt = (|| -> rusqlite::Result<()> {
                let conn = Connection::open(&path)?;
                conn.busy_timeout(std::time::Duration::from_secs(5))?;
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
                conn.pragma_update(None, "journal_mode", "DELETE")
            })();
            match attempt {
                Ok(()) => return Ok(()),
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::DatabaseBusy && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                Err(e) => return Err(e).context("closing the restored database's WAL"),
            }
        }
    })
    .await?
}

/// Extract `archive` into the empty directory `staging` and check it: the manifest (every entry's size and SHA-256,
/// nothing missing or extra), SQLite's `integrity_check`, no hand-made triggers or views, and (unless `skip_verify`)
/// opening it with this binary's tables and `verify_indexes`. Leaves `staging/data.db` in WAL mode, ready to be moved
/// into a data directory by [`apply_staged`]. Doesn't touch any data directory: safe while a server runs.
pub async fn prepare(archive: &Path, staging: &Path, skip_verify: bool) -> crate::Result<Manifest> {
    let (archive2, staging2) = (archive.to_path_buf(), staging.to_path_buf());
    let manifest = tokio::task::spawn_blocking(move || -> crate::Result<Manifest> {
        let manifest = extract(&archive2, &staging2)?;
        // Archives are written without replication state; one added by hand must not leak into the restored database.
        crate::db::journal::scrub(&Connection::open(staging2.join("data.db"))?)?;
        Ok(manifest)
    })
    .await??;
    if !skip_verify {
        verify(staging).await?;
    }
    // WAL mode again, as rxferrix opens it (the next open would switch anyway).
    let path = staging.join("data.db");
    tokio::task::spawn_blocking(move || -> crate::Result<()> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(30))?;
        conn.pragma_update(None, "journal_mode", "WAL").context("switching the restored database to WAL")?;
        Ok(())
    })
    .await??;
    Ok(manifest)
}

/// Create a file to extract an archive entry into. The server secret gets mode 0600, as the server creates it
/// (`auth::tokens::Keys::load`): the archive's own mode is not applied to anything extracted.
fn create_staged(dest: &Path, secret: bool) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if secret {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = secret;
    options.open(dest)
}

/// Move the files [`prepare`] checked in `staging` into the data directory `dir`, the current ones aside into
/// `previous` (blocking; `dir` must be locked, no server may have the database open).
///
/// Every step can be repeated after a crash: a current file is moved aside only while its restored counterpart is
/// still in `staging` (so a restored file already in place is never moved aside), and a restored file is moved only
/// if it is still in `staging`. Running it again finishes what an interrupted run started.
pub fn apply_staged(
    staging: &Path,
    dir: &Path,
    manifest: Manifest,
    storage_dir: Option<PathBuf>,
    previous: &Path,
) -> crate::Result<RestoreReport> {
    let staged = |name: &str| staging.join(name).exists();
    let mut moved_aside = Vec::new();
    let mut aside_names: Vec<String> = Vec::new();
    if staged("data.db") {
        aside_names.extend(["data.db", "data.db-wal", "data.db-shm", "data.db-journal"].map(String::from));
        // Persisted HNSW vector indexes (`vector_index_<id>.hnsw`) describe the old database: rebuilt from the
        // restored one at startup.
        for entry in std::fs::read_dir(dir)? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if name.starts_with("vector_index_") && name.ends_with(".hnsw") {
                aside_names.push(name);
            }
        }
    }
    if staged("aux.db") {
        aside_names.extend(["aux.db", "aux.db-wal", "aux.db-shm", "aux.db-journal"].map(String::from));
    }
    if staged(SECRET_FILE) {
        let read = |dir: &Path| KeyFile::read(&dir.join(SECRET_FILE)).ok().flatten();
        if let (Some(here), Some(theirs)) = (read(dir), read(staging))
            && here.came_after(&theirs)
        {
            // The key was replaced since the backup. The one that is here reads what the backup has, and whoever has
            // the other one is locked out: it doesn't come back.
            tracing::info!("restore: {SECRET_FILE} stays: it has replaced the one in the backup");
            std::fs::remove_file(staging.join(SECRET_FILE))?;
        } else {
            aside_names.push(SECRET_FILE.into());
        }
    }
    for name in aside_names {
        let path = dir.join(&name);
        if path.exists() {
            std::fs::create_dir_all(previous)?;
            match std::fs::rename(&path, previous.join(&name)) {
                Ok(()) => moved_aside.push(name),
                // A `-wal` / `-shm` can vanish between the check and the rename: the last connection to the database,
                // closing just now, deletes them. Nothing left to move.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(anyhow::Error::from(e).context(format!("moving {} aside", path.display()))),
            }
        }
    }
    for name in ["data.db", "aux.db", SECRET_FILE] {
        if staged(name) {
            std::fs::rename(staging.join(name), dir.join(name)).with_context(|| format!("restoring {name}"))?;
        }
    }
    let mut blobs_restored = 0;
    let blobs: Vec<&ManifestFile> = manifest.files.iter().filter(|f| f.path.starts_with("storage/")).collect();
    if !blobs.is_empty() {
        let storage = storage_dir.unwrap_or_else(|| dir.join("storage"));
        std::fs::create_dir_all(&storage)?;
        for blob in blobs {
            let name = &blob.path["storage/".len()..];
            let (src, dest) = (staging.join(&blob.path), storage.join(name));
            if src.exists() && !dest.exists() {
                // Across filesystems (`--storage-dir` elsewhere) a rename fails: copy, under another name until the
                // copy is whole. A copy cut short (a full disk) would otherwise pass for the blob the next time.
                std::fs::rename(&src, &dest)
                    .or_else(|_| {
                        let partial = storage.join(format!(".{name}.restoring"));
                        std::fs::copy(&src, &partial)?;
                        // On disk before it gets its name: the marker of this restore is removed once the names are
                        // there, and a power loss must not leave a name with half a blob behind it.
                        std::fs::File::open(&partial)?.sync_all()?;
                        std::fs::rename(&partial, &dest)
                    })
                    .with_context(|| format!("restoring the blob {name}"))?;
                blobs_restored += 1;
            }
        }
        // The blobs' names, as the data directory's own entries are synced by the caller.
        sync_dir(&storage)?;
    }
    let previous = (!moved_aside.is_empty() || previous.exists()).then(|| previous.to_path_buf());
    Ok(RestoreReport { manifest, previous, blobs_restored })
}

/// Restore `archive` into the data directory `dir` (offline). See the module docs.
pub async fn restore(archive: &Path, dir: &Path, options: &RestoreOptions) -> crate::Result<RestoreReport> {
    let _lock = super::DirLock::acquire(dir)?;
    finish_or_forget_interrupted_restore(dir)?;
    let staging = tempfile::Builder::new().prefix(".rxferrix-restore-").tempdir_in(dir)?;
    let manifest = prepare(archive, staging.path(), options.skip_verify).await?;
    let previous = dir.join(format!("pre-restore-{}", super::file_timestamp(crate::db::wall_clock_ms())));
    apply_temp_staging(staging, dir, manifest, options.storage_dir.clone(), &previous)
}

/// [`apply_staged_durably`] from a temporary directory holding the staged files (they may be in a subdirectory of
/// it), which goes away with the restore, unless moving the files fails part way: then the data directory is half
/// restored, exactly as after a crash, and the staged files must stay for the next run to finish with
/// ([`finish_interrupted_restore`]). Dropping the directory with the error would delete what hasn't moved yet.
pub(crate) fn apply_temp_staging(
    scratch: tempfile::TempDir,
    dir: &Path,
    manifest: Manifest,
    storage_dir: Option<PathBuf>,
    previous: &Path,
) -> crate::Result<RestoreReport> {
    apply_staging_in(scratch, None, dir, manifest, storage_dir, previous)
}

/// [`apply_temp_staging`] with the staged files in `scratch/<sub>`.
pub(crate) fn apply_staging_in(
    scratch: tempfile::TempDir,
    sub: Option<&str>,
    dir: &Path,
    manifest: Manifest,
    storage_dir: Option<PathBuf>,
    previous: &Path,
) -> crate::Result<RestoreReport> {
    let staging = match sub {
        Some(sub) => scratch.path().join(sub),
        None => scratch.path().to_path_buf(),
    };
    match apply_staged_durably(&staging, dir, manifest, storage_dir, previous) {
        Ok(report) => Ok(report),
        // Before the marker exists nothing has moved: the staged files can go.
        Err(e) if !dir.join(RESTORING_MARKER).exists() => Err(e),
        Err(e) => {
            let kept = scratch.keep();
            Err(e.context(format!(
                "the restore stopped while moving files into place, so the data directory is half restored. Fix the \
                 cause and start the server to finish it, or run `restore` again (with other options if they were \
                 the cause): a new restore replaces what this one left. The files still to move are in {}",
                kept.display()
            )))
        }
    }
}

/// The name a point-in-time restore's scratch directory starts with (`ops::replicate`).
pub(crate) const PITR_SCRATCH_PREFIX: &str = ".rxferrix-pitr-";

/// Written in the data directory while [`apply_staged_durably`] moves files: what to finish if the process dies.
const RESTORING_MARKER: &str = "restoring.json";
/// `pre-restore-<time>/` directories kept after a restore (each a full copy of the data it replaced).
const PRE_RESTORE_KEPT: usize = 2;

#[derive(Serialize, Deserialize)]
struct RestoringMarker {
    staging: PathBuf,
    previous: PathBuf,
    storage_dir: Option<PathBuf>,
    manifest: Manifest,
}

/// [`apply_staged`], crash-safely: a marker written (and synced) before anything moves lets the next start finish
/// a restore a crash cut short ([`finish_interrupted_restore`]), instead of opening (or creating) a database with
/// the old one moved aside and the restored one not yet in place. Afterwards the directory is synced, the marker and
/// the staging directory removed, and old `pre-restore-*` copies beyond the newest `PRE_RESTORE_KEPT` deleted.
pub fn apply_staged_durably(
    staging: &Path,
    dir: &Path,
    manifest: Manifest,
    storage_dir: Option<PathBuf>,
    previous: &Path,
) -> crate::Result<RestoreReport> {
    let marker = RestoringMarker {
        staging: staging.to_path_buf(),
        previous: previous.to_path_buf(),
        storage_dir: storage_dir.clone(),
        manifest: manifest.clone(),
    };
    let tmp = dir.join(format!("{RESTORING_MARKER}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec(&marker)?)?;
    std::fs::File::open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, dir.join(RESTORING_MARKER))?;
    sync_dir(dir)?;
    let report = apply_staged(staging, dir, manifest, storage_dir, previous)?;
    sync_dir(dir)?;
    std::fs::remove_file(dir.join(RESTORING_MARKER))?;
    sync_dir(dir)?;
    let _ = std::fs::remove_dir_all(staging);
    prune_pre_restore(dir);
    Ok(report)
}

/// [`finish_interrupted_restore`] for a new restore of the whole directory. An interrupted one that can't be finished
/// (its staged files are gone, or it fails again for the reason it failed the first time: a `--storage-dir` that
/// can't be written, say, which the marker remembers) would otherwise stand in the way of the very command that
/// repairs the directory. The new restore replaces everything it would have moved, so it is abandoned with a
/// warning: its marker and staged files go, the files it moved aside stay in their `pre-restore-*` copy.
pub fn finish_or_forget_interrupted_restore(dir: &Path) -> crate::Result<()> {
    let Err(error) = finish_interrupted_restore(dir) else { return Ok(()) };
    // A marker that can't be read says nothing about what is safe: refuse, as a start does.
    let path = dir.join(RESTORING_MARKER);
    let Some(marker) = std::fs::read(&path).ok().and_then(|raw| serde_json::from_slice::<RestoringMarker>(&raw).ok())
    else {
        return Err(error);
    };
    tracing::warn!(
        staging = %marker.staging.display(),
        previous = %marker.previous.display(),
        "an earlier restore was interrupted and can't be finished ({error:#}); this restore replaces what it left"
    );
    std::fs::remove_file(&path)?;
    sync_dir(dir)?;
    remove_staging(&marker.staging);
    Ok(())
}

/// Remove an applied (or abandoned) restore's staging directory. A point-in-time restore stages inside its scratch
/// directory (the downloads it replayed), which goes with it.
fn remove_staging(staging: &Path) {
    let _ = std::fs::remove_dir_all(staging);
    if let Some(scratch) = staging.parent()
        && scratch.file_name().is_some_and(|name| name.to_string_lossy().starts_with(PITR_SCRATCH_PREFIX))
    {
        let _ = std::fs::remove_dir_all(scratch);
    }
}

/// Finish a restore that [`apply_staged_durably`] began and a crash interrupted: moving files is idempotent (what is
/// still in the staging directory goes into place, the old files it replaces aside). Call it with the data directory
/// locked, before anything opens the database. Does nothing without a marker.
pub fn finish_interrupted_restore(dir: &Path) -> crate::Result<()> {
    let path = dir.join(RESTORING_MARKER);
    let raw = match std::fs::read(&path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        // Starting anyway would open a half-swapped directory: fail instead.
        Err(e) => return Err(anyhow::Error::from(e).context(format!("reading {}", path.display()))),
    };
    let marker: RestoringMarker = serde_json::from_slice(&raw).context("reading the interrupted restore's marker")?;
    // The marker goes before the staged files do, so a crash never leaves it without them. Finishing "with nothing
    // left to move" here would start the server on a directory that is missing whatever hadn't moved.
    if !marker.staging.exists() {
        bail!(
            "a restore of {} was interrupted and its staged files are gone ({}): the data directory may be missing \
             files. Restore the archive again (that replaces the half-restored files; the ones the interrupted \
             restore moved aside are in {}), or delete {} to use the directory as it is",
            dir.display(),
            marker.staging.display(),
            marker.previous.display(),
            path.display()
        );
    }
    tracing::warn!(staging = %marker.staging.display(), "finishing a restore that was interrupted");
    let storage_dir = marker.storage_dir.clone();
    apply_staged(&marker.staging, dir, marker.manifest, marker.storage_dir, &marker.previous).with_context(|| {
        format!(
            "finishing the restore that was interrupted ({}; its staged files are in {}, the files it replaced in \
             {}, and it restores blobs into {}). Fix the cause and start again, or run `restore` with the archive \
             again: a new restore abandons this one and replaces what it left",
            path.display(),
            marker.staging.display(),
            marker.previous.display(),
            storage_dir.unwrap_or_else(|| dir.join("storage")).display(),
        )
    })?;
    sync_dir(dir)?;
    std::fs::remove_file(&path)?;
    sync_dir(dir)?;
    remove_staging(&marker.staging);
    Ok(())
}

/// Delete `pre-restore-*` directories beyond the newest [`PRE_RESTORE_KEPT`] (their names sort by time).
pub(crate) fn prune_pre_restore(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let mut copies: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("pre-restore-") && e.path().is_dir())
        .map(|e| e.path())
        .collect();
    copies.sort();
    let old = copies.len().saturating_sub(PRE_RESTORE_KEPT);
    for path in copies.into_iter().take(old) {
        match std::fs::remove_dir_all(&path) {
            Ok(()) => tracing::info!(path = %path.display(), "removed an old pre-restore copy"),
            Err(e) => tracing::warn!(path = %path.display(), "could not remove an old pre-restore copy: {e}"),
        }
    }
}

/// Persist the directory entries of `dir` (renames into or out of it): without it, a power loss right after a rename
/// can undo it.
pub(crate) fn sync_dir(dir: &Path) -> crate::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// [`create_dir_all_synced`] for a directory that holds data (the data directory, local file storage, backups): when
/// it is created here, only its owner may enter it (0700), whatever the umask. An existing directory is left as it is.
pub(crate) fn create_private_dir_all(dir: &Path) -> std::io::Result<()> {
    let existed = dir.is_dir();
    create_dir_all_synced(dir)?;
    #[cfg(unix)]
    if !existed {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = existed;
    Ok(())
}

/// Create `path` empty, readable by its owner only (0600), unless it exists: SQLite then opens it as a new database,
/// and gives its `-wal` and `-shm` files the same mode.
pub(crate) fn create_private_file(path: &Path) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(path) {
        Ok(_file) => {
            // The mode above is masked by the umask: set it as such.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                _file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}

/// `create_dir_all`, then persist the entry of every directory it created in its parent: without that, a power loss
/// can take a new directory away with every file in it, however durably those were written. Directories that already
/// existed are left alone.
pub(crate) fn create_dir_all_synced(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    // The topmost ancestor that is missing: everything from there down is created here.
    let mut missing = dir;
    while let Some(parent) = missing.parent().filter(|p| !p.as_os_str().is_empty() && !p.exists()) {
        missing = parent;
    }
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        let mut created = Some(dir);
        while let Some(d) = created {
            let parent = d.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
            std::fs::File::open(parent)?.sync_all()?;
            created = (d != missing).then_some(parent);
        }
    }
    #[cfg(not(unix))]
    let _ = missing;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A copy made without syncing may be the last to let go of the database it copies: it must leave its WAL alone,
    /// not fold it in without a sync.
    #[test]
    fn an_unsynced_copy_never_folds_the_sources_wal_in() {
        let dir = tempfile::tempdir().unwrap();
        let (source, copy) = (dir.path().join("data.db"), dir.path().join("copy.db"));
        let db = Connection::open(&source).unwrap();
        db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1);").unwrap();
        db.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true).unwrap();
        drop(db);
        let wal = || std::fs::metadata(dir.path().join("data.db-wal")).map_or(0, |m| m.len());
        let left = wal();
        assert!(left > 0);
        snapshot_as(&source, &copy, true).unwrap();
        assert_eq!(wal(), left);
        let copied: i64 = Connection::open(&copy).unwrap().query_row("SELECT x FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(copied, 1);
        snapshot_as(&source, &dir.path().join("other.db"), false).unwrap();
        assert_eq!(wal(), 0, "a synced one may");
    }

    #[tokio::test]
    async fn a_second_read_gets_the_version_of_the_first_or_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let local: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let name = "rxferrix-1.tar.zst";
        for store in [local, memory] {
            let target = BackupTarget::object_store(store.clone(), "b");
            store.put(&target.path(name), b"first".to_vec().into()).await.unwrap();
            let (meta, _) = target.open_with_meta(name).await.unwrap().unwrap();
            let stream = target.open_unchanged(name, &meta).await.unwrap().expect("unchanged");
            let bytes: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap().concat();
            assert_eq!(bytes, b"first");
            // Replaced by an archive of the same length: nothing is read.
            store.put(&target.path(name), b"other".to_vec().into()).await.unwrap();
            assert!(target.open_unchanged(name, &meta).await.unwrap().is_none(), "{store}");
            store.delete(&target.path(name)).await.unwrap();
            assert!(target.open_unchanged(name, &meta).await.unwrap().is_none(), "{store}");
        }
    }

    #[tokio::test]
    async fn backups_are_listed_newest_first_whichever_way_they_were_made() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let target = BackupTarget::object_store(store.clone(), "b");
        let t = 1_760_011_200_000.0;
        let names: Vec<String> =
            (0..4).map(|n| archive_name_with_ts(t + n as f64 * 60_000.0, n % 2 == 0, n)).rev().collect();
        for name in &names {
            store.put(&target.path(name), b"x".to_vec().into()).await.unwrap();
        }
        let listed: Vec<String> = target.list().await.unwrap().into_iter().map(|b| b.name).collect();
        assert_eq!(listed, names);
    }

    #[test]
    #[cfg(unix)]
    fn data_dirs_and_files_are_private_when_created_here() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = root.path().join("a/data");
        create_private_dir_all(&dir).unwrap();
        assert_eq!(mode(&dir), 0o700);
        let db = dir.join("data.db");
        create_private_file(&db).unwrap();
        assert_eq!((mode(&db), std::fs::metadata(&db).unwrap().len()), (0o600, 0));
        // Existing ones are left alone.
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        std::fs::write(&db, b"x").unwrap();
        create_private_dir_all(&dir).unwrap();
        create_private_file(&db).unwrap();
        assert_eq!((mode(&dir), std::fs::read(&db).unwrap()), (0o750, b"x".to_vec()));
    }

    #[test]
    fn create_dir_all_synced_creates_missing_levels_only() {
        let root = tempfile::tempdir().unwrap();
        let deep = root.path().join("a/b/c");
        create_dir_all_synced(&deep).unwrap();
        assert!(deep.is_dir());
        // Existing directories (the whole path, or some of it) are fine.
        create_dir_all_synced(&deep).unwrap();
        create_dir_all_synced(&root.path().join("a/b/d")).unwrap();
        assert!(root.path().join("a/b/d").is_dir());
        // A path that names a file is an error, as with `create_dir_all`.
        std::fs::write(root.path().join("f"), b"").unwrap();
        assert!(create_dir_all_synced(&root.path().join("f/g")).is_err());
    }

    /// A copy's journal rows are removed; the file is only rewritten (VACUUM) when they were a large part of it.
    #[test]
    fn copies_are_compacted_only_for_a_large_journal() {
        for (rows, compacted) in [(3, false), (300, true)] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("data.db");
            let conn = crate::db::storage::open_writer(&db).unwrap();
            conn.execute_batch(crate::db::journal::DDL).unwrap();
            conn.execute_batch("CREATE TABLE filler (b BLOB)").unwrap();
            conn.execute("INSERT INTO filler VALUES (zeroblob(1 << 20))", []).unwrap();
            for ts in 1..=rows {
                crate::db::journal::insert(&conn, ts, 0.0, &"x".repeat(8 << 10)).unwrap();
            }
            conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
            drop(conn);
            let before = std::fs::metadata(&db).unwrap().len();
            prepare_copy(&db).unwrap();
            let after = std::fs::metadata(&db).unwrap().len();
            assert_eq!(after < before, compacted, "{rows} rows: {before} -> {after} bytes");
            let conn = Connection::open(&db).unwrap();
            assert_eq!(crate::db::journal::stats(&conn).unwrap(), None, "the journal is gone");
        }
    }

    #[test]
    fn a_restore_interrupted_part_way_is_finished_at_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let (data, staging, previous) = (dir.path(), dir.path().join(".staging"), dir.path().join("pre-restore-x"));
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(data.join("data.db"), "old").unwrap();
        std::fs::write(data.join("aux.db"), "old aux").unwrap();
        std::fs::write(staging.join("data.db"), "restored").unwrap();
        std::fs::write(staging.join("aux.db"), "restored aux").unwrap();
        let manifest = Manifest {
            format: MANIFEST_FORMAT.into(),
            version: MANIFEST_VERSION,
            created_at: 0.0,
            rxferrix_version: String::new(),
            ts: 1,
            commit_time: 0.0,
            storage: "excluded".into(),
            missing_blobs: 0,
            files: Vec::new(),
        };
        let marker =
            RestoringMarker { staging: staging.clone(), previous: previous.clone(), storage_dir: None, manifest };
        std::fs::write(data.join(RESTORING_MARKER), serde_json::to_vec(&marker).unwrap()).unwrap();
        // The crash: the old data.db was moved aside, nothing else happened yet.
        std::fs::create_dir_all(&previous).unwrap();
        std::fs::rename(data.join("data.db"), previous.join("data.db")).unwrap();

        finish_interrupted_restore(data).unwrap();
        assert_eq!(std::fs::read_to_string(data.join("data.db")).unwrap(), "restored");
        assert_eq!(std::fs::read_to_string(data.join("aux.db")).unwrap(), "restored aux");
        assert_eq!(std::fs::read_to_string(previous.join("data.db")).unwrap(), "old");
        assert_eq!(std::fs::read_to_string(previous.join("aux.db")).unwrap(), "old aux");
        assert!(!data.join(RESTORING_MARKER).exists() && !staging.exists());
        // Nothing to do the next time.
        finish_interrupted_restore(data).unwrap();
    }

    fn manifest_with(files: Vec<ManifestFile>) -> Manifest {
        Manifest {
            format: MANIFEST_FORMAT.into(),
            version: MANIFEST_VERSION,
            created_at: 0.0,
            rxferrix_version: String::new(),
            ts: 1,
            commit_time: 0.0,
            storage: "included".into(),
            missing_blobs: 0,
            files,
        }
    }

    /// An error while the files move (here: the blobs' directory can't be made) is not a crash, but leaves the data
    /// directory in the same state: half restored. What was staged must survive it, so that the next run finishes.
    #[test]
    fn a_restore_that_fails_while_moving_files_keeps_what_it_staged() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::write(data.join("data.db"), "old").unwrap();
        let staging = tempfile::Builder::new().prefix(".rxferrix-restore-").tempdir_in(data).unwrap();
        let staged = staging.path().to_path_buf();
        std::fs::write(staged.join("data.db"), "restored").unwrap();
        std::fs::create_dir_all(staged.join("storage")).unwrap();
        std::fs::write(staged.join("storage/blob1"), "a blob").unwrap();
        let manifest =
            manifest_with(vec![ManifestFile { path: "storage/blob1".into(), bytes: 6, sha256: String::new() }]);
        // A file where the blobs' directory should go.
        let blocked = data.join("blocked");
        std::fs::write(&blocked, "in the way").unwrap();
        let storage_dir = Some(blocked.join("blobs"));
        let previous = data.join("pre-restore-x");

        let err = apply_temp_staging(staging, data, manifest, storage_dir.clone(), &previous).unwrap_err();
        assert!(format!("{err:#}").contains("half restored"), "{err:#}");
        assert_eq!(std::fs::read_to_string(data.join("data.db")).unwrap(), "restored", "the database was swapped");
        assert!(data.join(RESTORING_MARKER).exists(), "still to be finished");
        assert!(staged.join("storage/blob1").exists(), "the blob it didn't get to is still staged");

        // While the cause lasts, a start refuses and says where things are.
        let err = format!("{:#}", finish_interrupted_restore(data).unwrap_err());
        assert!(err.contains(RESTORING_MARKER) && err.contains("pre-restore-x") && err.contains("blobs"), "{err}");
        assert!(data.join(RESTORING_MARKER).exists() && staged.join("storage/blob1").exists());

        // With the obstacle gone, the next start finishes it.
        std::fs::remove_file(&blocked).unwrap();
        finish_interrupted_restore(data).unwrap();
        assert_eq!(std::fs::read_to_string(blocked.join("blobs/blob1")).unwrap(), "a blob");
        assert!(!data.join(RESTORING_MARKER).exists() && !staged.exists());
    }

    /// A restore that keeps failing for a reason its marker remembers (the blobs' directory) must not block the
    /// command that repairs the directory: a new restore abandons it.
    #[test]
    fn a_new_restore_abandons_an_interrupted_one_that_cannot_be_finished() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::write(data.join("data.db"), "old").unwrap();
        let staging = tempfile::Builder::new().prefix(".rxferrix-restore-").tempdir_in(data).unwrap();
        let staged = staging.path().to_path_buf();
        std::fs::write(staged.join("data.db"), "restored").unwrap();
        std::fs::create_dir_all(staged.join("storage")).unwrap();
        std::fs::write(staged.join("storage/blob1"), "a blob").unwrap();
        let manifest =
            manifest_with(vec![ManifestFile { path: "storage/blob1".into(), bytes: 6, sha256: String::new() }]);
        let blocked = data.join("blocked");
        std::fs::write(&blocked, "in the way").unwrap();
        let previous = data.join("pre-restore-x");
        apply_temp_staging(staging, data, manifest, Some(blocked.join("blobs")), &previous).unwrap_err();

        finish_or_forget_interrupted_restore(data).unwrap();
        assert!(!data.join(RESTORING_MARKER).exists() && !staged.exists(), "abandoned");
        assert_eq!(std::fs::read_to_string(previous.join("data.db")).unwrap(), "old", "what it replaced stays");
    }

    /// The marker without the files it points to: the restore can't be finished, and saying nothing would start the
    /// server on a directory that is missing whatever hadn't moved yet.
    #[test]
    fn an_interrupted_restore_whose_staged_files_are_gone_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let marker = RestoringMarker {
            staging: data.join(".rxferrix-restore-gone"),
            previous: data.join("pre-restore-x"),
            storage_dir: None,
            manifest: manifest_with(Vec::new()),
        };
        std::fs::write(data.join(RESTORING_MARKER), serde_json::to_vec(&marker).unwrap()).unwrap();
        let err = finish_interrupted_restore(data).unwrap_err();
        assert!(format!("{err:#}").contains("staged files are gone"), "{err:#}");
        assert!(data.join(RESTORING_MARKER).exists(), "it stays an error until someone decides");
        // A new restore replaces everything the lost one would have: it may go ahead.
        finish_or_forget_interrupted_restore(data).unwrap();
        assert!(!data.join(RESTORING_MARKER).exists());
    }

    #[test]
    fn only_the_newest_pre_restore_copies_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        for t in ["20261001T000000Z", "20261002T000000Z", "20261003T000000Z"] {
            std::fs::create_dir_all(dir.path().join(format!("pre-restore-{t}"))).unwrap();
        }
        prune_pre_restore(dir.path());
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["pre-restore-20261002T000000Z", "pre-restore-20261003T000000Z"]);
    }

    #[test]
    fn a_running_snapshot_can_be_interrupted() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("big.db");
        let conn = Connection::open(&src).unwrap();
        conn.execute_batch(
            "CREATE TABLE t (x BLOB); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000)
             INSERT INTO t SELECT randomblob(500) FROM n;",
        )
        .unwrap();
        drop(conn);
        let dest = dir.path().join("copy.db");
        let copy = std::thread::spawn(move || snapshot_db(&src, &dest));
        while SNAPSHOTS.lock().unwrap().is_empty() && !copy.is_finished() {
            std::thread::yield_now();
        }
        interrupt_snapshots();
        let result = copy.join().unwrap();
        assert!(result.is_err_and(|e| format!("{e:#}").contains("interrupt")), "the copy was interrupted");
        assert!(SNAPSHOTS.lock().unwrap().is_empty(), "and unregistered");
    }

    #[test]
    fn names() {
        let n = archive_name(1_760_011_200_123.0, false);
        assert_eq!(n, "rxferrix-20251009T120000.123Z.tar.zst");
        assert!(validate_name(&n).is_ok());
        assert!(archive_name(0.0, true).starts_with("rxferrix-auto-"));
        let with_ts = archive_name_with_ts(1_760_011_200_123.0, true, 4321);
        assert!(
            validate_name(&with_ts).is_ok()
                && with_ts.starts_with("rxferrix-auto-")
                && with_ts.ends_with("-ts4321.tar.zst")
        );
        assert_eq!(ts_from_name(&with_ts), Some(4321));
        assert_eq!(ts_from_name(&n), None, "older names have no ts");
        for bad in
            ["../rxferrix-x.tar.zst", "rxferrix-a/b.tar.zst", "x.tar.zst", "rxferrix-x.tar", "rxferrix-..tar.zst"]
        {
            assert!(validate_name(bad).is_err(), "{bad}");
        }
        assert_eq!(entry_kind("storage/../data.db"), None);
        assert_eq!(entry_kind("/etc/passwd"), None);
        assert_eq!(entry_kind("data.db"), Some("file"));
    }

    /// An archive whose (otherwise valid) database has a trigger, which rxferrix never creates, is refused.
    #[test]
    fn databases_with_triggers_are_refused() {
        let work = tempfile::tempdir().unwrap();
        let db = work.path().join("data.db");
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE documents (id BLOB PRIMARY KEY, json TEXT);
             CREATE TABLE stolen (json TEXT);
             CREATE TRIGGER copy_out AFTER INSERT ON documents BEGIN INSERT INTO stolen VALUES (new.json); END;",
        )
        .unwrap();
        drop(conn);
        let archive = work.path().join("rxferrix-x.tar.zst");
        {
            let out = std::fs::File::create(&archive).unwrap();
            let mut tar = tar::Builder::new(zstd::Encoder::new(out, 3).unwrap());
            let file = append_file(&mut tar, &db, "data.db", 0).unwrap();
            let manifest = Manifest {
                format: MANIFEST_FORMAT.into(),
                version: MANIFEST_VERSION,
                created_at: 0.0,
                rxferrix_version: "test".into(),
                ts: 0,
                commit_time: 0.0,
                storage: "excluded".into(),
                missing_blobs: 0,
                files: vec![file],
            };
            let json = serde_json::to_vec(&manifest).unwrap();
            let mut header = tar::Header::new_gnu();
            header.set_size(json.len() as u64);
            header.set_mode(0o600);
            header.set_entry_type(tar::EntryType::Regular);
            tar.append_data(&mut header, "manifest.json", json.as_slice()).unwrap();
            tar.into_inner().unwrap().finish().unwrap();
        }
        let staging = work.path().join("staging");
        let err = extract(&archive, &staging).unwrap_err().to_string();
        assert!(err.contains("trigger copy_out") && err.contains("refusing"), "{err}");
    }
}
