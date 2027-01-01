//! Stored files of servers that elect their primary and have no storage that they share (`serve --servers` without
//! `--storage`): each has all of them, in its data directory.
//!
//! **A server that says it has a commit has its files.** Before a follower replays commits, it looks whether the files
//! whose documents they write are on its disk, and gets those that aren't from the primary ([`Files`]). Before it takes
//! a copy of the database for its own, it does the same for every file in there ([`fetch_missing`]). So whoever is
//! elected has the files of every write that was answered.
//!
//! **Big files go ahead of their commits** ([`Spread`]): all later ones would wait until a majority has them. The
//! primary sends them once they are uploaded, and writes the document when enough others have the file.
//!
//! **Deleted files.** A follower deletes one when a majority has the commit that did: until then, that may be undone.
//! What is left behind is removed by the sweep, which runs on each server ([`sweep`]).

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::Context;
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, oneshot, watch};

use super::link::{self, Backoff, Frames, Protocol, Tls};
use super::{FollowOptions, Wants, greet, send, send_frames, session};
use crate::db::journal::JournalEntry;
use crate::id::DocId;
use crate::ops::backup;
use crate::runtime::{App, AppOptions};
use crate::schema::Table;
use crate::storage::{StorageBackend, StoredFile};

/// A piece of a file: this, the length of its id, the id, the bytes.
const PIECE: u8 = b'f';
/// A file is whole: the same with its size instead (`u64`).
const WHOLE: u8 = b'F';
/// All that was asked for has been sent.
const DONE: u8 = b'.';
const PIECE_BYTES: usize = 256 << 10;
/// Files that are asked for at once.
const AT_ONCE: usize = 500;
/// Smaller ones go with their commits.
const BIG: u64 = 1 << 20;

type Out = mpsc::Sender<Vec<u8>>;

/// The directory with the files, if each of the servers has its own.
pub(crate) fn place(dir: &Path, options: &AppOptions) -> Option<PathBuf> {
    let own = options.elects && options.org.is_none() && matches!(options.storage.backend, StorageBackend::Local(None));
    own.then(|| backup::local_storage_dir(dir, &options.storage.backend)).flatten()
}

/// The files whose documents a commit wrote (true) or deleted (false).
pub(crate) fn stored_files(entry: &JournalEntry) -> crate::Result<Vec<(String, bool)>> {
    if !entry.changes.contains(StoredFile::NAME) {
        return Ok(Vec::new());
    }
    let changes = entry.parse_raw_changes()?;
    Ok(changes.into_iter().filter(|c| c.table == StoredFile::NAME).map(|c| (c.id, c.doc.is_some())).collect())
}

/// Before the app opens: what was being written when the server ended.
pub(crate) fn tidy(place: &Path) -> crate::Result<()> {
    let Ok(entries) = std::fs::read_dir(place) else { return Ok(()) };
    for entry in entries {
        let entry = entry?;
        let unfinished = |name: &str| name.split_once('#').is_some_and(|(id, _)| DocId::decode(id).is_ok());
        if entry.file_name().to_str().is_some_and(unfinished) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------------------
// Sending and receiving
// ---------------------------------------------------------------------------------------------------------------------

fn frame(kind: u8, id: &str, rest: &[u8]) -> crate::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(rest.len() + id.len() + 8);
    link::frame(&mut out, |out| {
        out.extend([kind, u8::try_from(id.len())?]);
        out.extend(id.as_bytes());
        out.extend(rest);
        Ok(())
    })?;
    Ok(out)
}

/// Send the file. False if it is gone (its document is too, then, or will be with the next commits).
async fn send_file(tx: &Out, place: &Path, id: &str) -> crate::Result<bool> {
    DocId::decode(id).map_err(|e| anyhow::anyhow!("not a file: {e}"))?;
    let mut file = match tokio::fs::File::open(place.join(id)).await {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e).with_context(|| format!("reading the file {id}")),
    };
    let size = file.metadata().await?.len();
    let mut left = size;
    while left > 0 {
        let mut piece = vec![0; left.min(PIECE_BYTES as u64) as usize];
        file.read_exact(&mut piece).await?;
        left -= piece.len() as u64;
        send_frames(tx, frame(PIECE, id, &piece)?).await?;
    }
    send_frames(tx, frame(WHOLE, id, &size.to_be_bytes())?).await?;
    Ok(true)
}

/// Puts files together as their pieces come.
struct Receiver {
    place: PathBuf,
    open: Option<Open>,
}

struct Open {
    id: String,
    path: PathBuf,
    file: std::fs::File,
    size: u64,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        if let Some(open) = self.open.take() {
            let _ = std::fs::remove_file(open.path);
        }
    }
}

impl Receiver {
    fn new(place: PathBuf) -> Receiver {
        Receiver { place, open: None }
    }

    /// The id, once the file is whole and on the disk.
    async fn take(&mut self, frame: Vec<u8>) -> crate::Result<Option<String>> {
        let (mut open, place) = (self.open.take(), self.place.clone());
        let taken = tokio::task::spawn_blocking(move || -> crate::Result<_> {
            use std::io::Write;
            let malformed = "a malformed piece of a file";
            let [kind, n, rest @ ..] = &frame[..] else { anyhow::bail!(malformed) };
            let (id, rest) = rest.split_at_checked(*n as usize).context(malformed)?;
            let id = std::str::from_utf8(id)?;
            // (It becomes a path.)
            DocId::decode(id).map_err(|e| anyhow::anyhow!("{malformed}: {e}"))?;
            if open.as_ref().is_none_or(|open| open.id != id) {
                backup::create_private_dir_all(&place)?;
                // (Files being written have a `#` in their names: nobody takes this for one that is there.)
                let path = place.join(format!("{id}#{}", rand::random::<u32>()));
                backup::create_private_file(&path)?;
                let file = std::fs::OpenOptions::new().write(true).open(&path)?;
                open = Some(Open { id: id.to_string(), path, file, size: 0 });
            }
            let mut open = open.expect("just opened");
            if *kind == PIECE {
                open.file.write_all(rest)?;
                open.size += rest.len() as u64;
                return Ok((Some(open), None));
            }
            let size = u64::from_be_bytes(rest.try_into().context(malformed)?);
            anyhow::ensure!(*kind == WHOLE && size == open.size, "{} of {size} bytes of {id} came", open.size);
            open.file.sync_all()?;
            std::fs::rename(&open.path, place.join(id))?;
            backup::sync_dir(&place)?;
            Ok((None, Some(open.id)))
        });
        let (open, whole) = taken.await??;
        self.open = open;
        Ok(whole)
    }
}

/// Ask for these files, and wait until they are here (but for those that the primary doesn't have either).
async fn get(read: &mut Frames, tx: &Out, place: &Path, ids: Vec<String>) -> crate::Result<()> {
    let mut receiver = Receiver::new(place.to_path_buf());
    for ids in ids.chunks(AT_ONCE) {
        send(tx, &ids).await?;
        loop {
            let frame = read.next().await?;
            if frame == [DONE] {
                break;
            }
            receiver.take(frame).await?;
        }
    }
    Ok(())
}

/// The primary's side of [`Wants::Files`].
pub(crate) async fn serve(app: &App, mut read: Frames, tx: Out) -> crate::Result<()> {
    let place = place(app.dir(), app.options()).context("the servers' files are in a storage that they share")?;
    loop {
        for id in read.next_json::<Vec<String>>().await? {
            send_file(&tx, &place, &id).await?;
        }
        let mut done = Vec::new();
        link::frame(&mut done, |out| {
            out.push(DONE);
            Ok(())
        })?;
        send_frames(&tx, done).await?;
    }
}

/// Those of the files that aren't in `place`.
async fn missing(place: &Path, ids: impl IntoIterator<Item = String> + Send + 'static) -> crate::Result<Vec<String>> {
    let place = place.to_path_buf();
    let look = move || ids.into_iter().filter(|id| !place.join(id).exists()).collect();
    Ok(tokio::task::spawn_blocking(look).await?)
}

/// A copy of the database is at `copy`: get its files into `place` too. From the primary at that address, of that term.
pub(super) async fn fetch_missing(
    copy: &Path,
    place: &Path,
    options: &FollowOptions,
    tls: &Tls,
    (address, term): (&str, u64),
) -> crate::Result<()> {
    let path = copy.to_path_buf();
    let read = move || -> crate::Result<Vec<String>> {
        let conn = super::read_only(&path)?;
        let sql = "SELECT id FROM documents WHERE table_number = (SELECT table_number FROM _tables WHERE name = ?1)";
        let mut stmt = conn.prepare(sql)?;
        let ids = stmt.query_map([StoredFile::NAME], |r| r.get::<_, [u8; 16]>(0))?;
        Ok(ids.map(|id| id.map(|id| DocId(id).encode())).collect::<Result<_, _>>()?)
    };
    let ids = missing(place, tokio::task::spawn_blocking(read).await??).await?;
    if ids.is_empty() {
        return Ok(());
    }
    tracing::info!(files = ids.len(), "copying the primary's files");
    let stream = tls.connect(address, Protocol::Frames, options.timing).await?;
    session(stream, options.timing, async |mut read, tx| {
        greet(&mut read, &tx, &options.hello(Wants::Files, term)).await?;
        get(&mut read, &tx, place, ids).await
    })
    .await
}

// ---------------------------------------------------------------------------------------------------------------------
// A follower
// ---------------------------------------------------------------------------------------------------------------------

type Request = (Vec<String>, oneshot::Sender<crate::Result<()>>);

/// A follower's own files, as it goes on.
pub(super) struct Files {
    place: PathBuf,
    ask: mpsc::Sender<Request>,
    /// Deleted by these commits.
    deleted: Mutex<Vec<(u64, String)>>,
}

impl Files {
    /// `None`: they aren't in this server's own directory. What the future does has to go on for the other calls.
    pub(super) fn new(
        app: &App,
        options: &FollowOptions,
        tls: Tls,
    ) -> (Option<Arc<Files>>, impl Future<Output = std::convert::Infallible>) {
        let place = place(app.dir(), app.options());
        let (ask, asked) = mpsc::channel(1);
        let files = place.map(|place| Arc::new(Files { place, ask, deleted: Mutex::default() }));
        let (app, options, own) = (app.clone(), options.clone(), files.clone());
        let work = async move {
            let Some(files) = own else { return std::future::pending().await };
            tokio::join!(
                fetching(&files.place, asked, &options, &tls),
                receiving(&files.place, &options, &tls),
                sweeping(&app),
            )
            .0
        };
        (files, work)
    }

    /// Before the commits are replayed: have their files. Returns those that they delete, for
    /// [`were_deleted`](Self::were_deleted).
    pub(super) async fn have(&self, entries: &[JournalEntry]) -> crate::Result<Vec<(u64, String)>> {
        let (mut ids, mut deleted) = (BTreeSet::new(), Vec::new());
        for entry in entries {
            for (id, there) in stored_files(entry)? {
                match there {
                    true => drop(ids.insert(id)),
                    false => {
                        ids.remove(&id);
                        deleted.push((entry.ts, id));
                    }
                }
            }
        }
        if ids.is_empty() {
            return Ok(deleted);
        }
        let ids = missing(&self.place, ids).await?;
        if ids.is_empty() {
            return Ok(deleted);
        }
        let (tx, rx) = oneshot::channel();
        self.ask.send((ids, tx)).await.ok().context("the server stops")?;
        rx.await?.context("getting the files of the primary's commits")?;
        Ok(deleted)
    }

    /// The commits have been replayed. (Not before: this server may not take them, and another primary have other ones
    /// with their ts.)
    pub(super) fn were_deleted(&self, files: Vec<(u64, String)>) {
        self.deleted().extend(files);
    }

    fn deleted(&self) -> MutexGuard<'_, Vec<(u64, String)>> {
        self.deleted.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Every commit up to `settled` stays.
    pub(super) async fn delete(&self, settled: u64, app: &App) {
        let now: Vec<_> = self.deleted().extract_if(.., |(ts, _)| *ts <= settled).collect();
        if app.storage().config().keep_deleted.is_some() {
            // (The sweep deletes them.)
            return;
        }
        for (_, id) in now {
            if let Err(e) = app.storage().delete_blob(&id).await {
                tracing::warn!("{e:#} (the sweep tries again)");
            }
        }
    }
}

/// Get what is asked for, over one connection for as long as it lasts.
async fn fetching(
    place: &Path,
    mut asked: mpsc::Receiver<Request>,
    options: &FollowOptions,
    tls: &Tls,
) -> std::convert::Infallible {
    let mut next = None;
    loop {
        if next.is_none() {
            next = asked.recv().await;
            if next.is_none() {
                return std::future::pending().await;
            }
        }
        let (address, term) = options.primary().await;
        let connection = async {
            let stream = tls.connect(&address, Protocol::Frames, options.timing).await?;
            session(stream, options.timing, async |mut read, tx| {
                greet(&mut read, &tx, &options.hello(Wants::Files, term)).await?;
                loop {
                    let ids = match &next {
                        Some((ids, _)) => ids.clone(),
                        None => tokio::select! {
                            more = asked.recv() => {
                                next = more;
                                continue;
                            }
                            r = read.next() => return Err(r.err().unwrap_or_else(|| anyhow::anyhow!("out of order"))),
                        },
                    };
                    get(&mut read, &tx, place, ids).await?;
                    if let Some((_, answer)) = next.take() {
                        let _ = answer.send(Ok(()));
                    }
                }
                #[allow(unreachable_code)]
                Ok::<_, crate::Error>(())
            })
            .await
        };
        let r = options.while_primary(term, connection).await;
        if let (Err(e), Some((_, answer))) = (r, next.take()) {
            let _ = answer.send(Err(e));
        }
    }
}

/// Take the files that the primary sends ahead of their commits.
async fn receiving(place: &Path, options: &FollowOptions, tls: &Tls) -> std::convert::Infallible {
    let mut backoff = Backoff::default();
    loop {
        let (address, term) = options.primary().await;
        let connection = async {
            let stream = tls.connect(&address, Protocol::Frames, options.timing).await?;
            session(stream, options.timing, async |mut read, tx| {
                greet(&mut read, &tx, &options.hello(Wants::NewFiles, term)).await?;
                backoff.reset();
                let mut receiver = Receiver::new(place.to_path_buf());
                loop {
                    let frame = read.next().await?;
                    if let Some(id) = receiver.take(frame).await? {
                        send(&tx, &id).await?;
                    }
                }
                #[allow(unreachable_code)]
                Ok::<_, crate::Error>(())
            })
            .await
        };
        if let Err(e) = options.while_primary(term, connection).await {
            tracing::debug!("no connection for new files: {e:#}");
        }
        options.pause(&mut backoff, term).await;
    }
}

/// What the cron does on the primary.
async fn sweeping(app: &App) {
    let Some(every) = app.storage().config().sweep_interval else { return };
    tokio::time::sleep(every.min(Duration::from_secs(300))).await;
    loop {
        if let Err(e) = app.storage().sweep(app).await {
            tracing::warn!("looking for files without a document: {e:#}");
        }
        tokio::time::sleep(every).await;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The primary: files ahead of their commits
// ---------------------------------------------------------------------------------------------------------------------

struct Sending {
    id: String,
    /// How many of the others have it, and how many may still get it.
    state: watch::Sender<(usize, usize)>,
}

/// Counts the server as one that may still get it, until it has or its connection ends.
struct Ticket(Arc<Sending>);

impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.state.send_modify(|(_, left)| *left -= 1);
    }
}

/// The connections of [`Wants::NewFiles`].
pub(crate) struct Spread {
    /// How many others make a majority with this one.
    enough: AtomicUsize,
    to: Mutex<HashMap<u64, mpsc::UnboundedSender<Ticket>>>,
}

impl Spread {
    pub(super) fn new(majority: usize) -> Spread {
        Spread { enough: AtomicUsize::new(majority - 1), to: Mutex::default() }
    }

    /// The servers have changed.
    pub(super) fn among(&self, majority: usize) {
        self.enough.store(majority - 1, Ordering::Relaxed);
    }

    fn to(&self) -> MutexGuard<'_, HashMap<u64, mpsc::UnboundedSender<Ticket>>> {
        self.to.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Send the file to the others, and wait until a majority has it, or can't have it this way.
    pub(crate) async fn send(&self, id: &str, size: u64) {
        if size < BIG {
            return;
        }
        let sending = Arc::new(Sending { id: id.to_string(), state: watch::Sender::new((0, 0)) });
        let mut state = sending.state.subscribe();
        for to in self.to().values() {
            sending.state.send_modify(|(_, left)| *left += 1);
            let _ = to.send(Ticket(sending.clone()));
        }
        let enough = self.enough.load(Ordering::Relaxed);
        let _ = state.wait_for(|(have, left)| *have >= enough || have + left < enough).await;
    }

    pub(super) async fn serve(&self, connection: u64, app: &App, mut read: Frames, tx: Out) -> crate::Result<()> {
        let place = place(app.dir(), app.options()).context("the servers' files are in a storage that they share")?;
        let (add, mut files) = mpsc::unbounded_channel::<Ticket>();
        self.to().insert(connection, add);
        struct Leave<'a>(&'a Spread, u64);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                self.0.to().remove(&self.1);
            }
        }
        let _leave = Leave(self, connection);
        loop {
            let ticket = tokio::select! {
                file = files.recv() => file.context("the server stops")?,
                r = read.next() => return Err(r.err().unwrap_or_else(|| anyhow::anyhow!("out of order"))),
            };
            let id = &ticket.0.id;
            if !send_file(&tx, &place, id).await? {
                continue;
            }
            let has: String = read.next_json().await?;
            anyhow::ensure!(has == *id, "out of order");
            ticket.0.state.send_modify(|(have, _)| *have += 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// This server may not take the commits after all, and the next primary have others with their ts.
    #[tokio::test]
    async fn files_go_only_once_the_commit_is_here() {
        let dir = tempfile::tempdir().unwrap();
        let (ask, _asked) = mpsc::channel(1);
        let files = Files { place: dir.path().to_path_buf(), ask, deleted: Mutex::default() };
        let id = DocId::new_random(1).encode();
        let changes = serde_json::json!([[StoredFile::NAME, id, null]]).to_string();
        let deleted = files.have(&[JournalEntry { ts: 7, time: 0.0, changes }]).await.unwrap();
        assert!(files.deleted().is_empty());
        files.were_deleted(deleted);
        assert_eq!(*files.deleted(), [(7, id)]);
    }
}
