//! Moving an org to another server while it is used.
//!
//! **Order.** The row says where to ([`Org::moving_to`]); the server it names then does the work, over the link that
//! followers use ([`Wants::Org`]):
//!
//! 1. It gets a copy: snapshots of `data.db` and `aux.db`, and the files, unless they are in a bucket. The org goes on
//!    meanwhile, and journals its commits.
//! 2. It opens the copy and replays the journal as it grows, until it is nearly up to date.
//! 3. The old server waits for running actions (a while), holds new requests back, lets those under way finish, ends
//!    the sockets (clients connect again at once, and wait), seals the database and sends what is left ([`Part::End`]).
//!    From here on the org can't be used: this is the pause.
//! 4. The new server makes the copy durable, puts it in place, and has the main database say that the org is its own.
//!    That transaction is the move ([`servers`]). It says so to the old one, which passes on the requests that waited.
//!
//! **If anything fails** before 4, the org is still the old server's, which opens it again. The old server never
//! concludes from silence: without an answer it asks the main database, which counts its asking as opening the org, so
//! that the new server can't have it any more.
//!
//! **What stays behind.** Log lines written after the copy (the job history and logs are in `aux.db`, which isn't
//! journaled). The old server's directory goes to `orgs-moved/` for [`KEEP_MOVED`].

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt as _;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_rustls::TlsStream;

use super::standby::Stamp;
use super::{CLOSE_GRACE, Open, Org, OrgApp, Registry, Slot, org_dir, org_options, servers, standby};
use crate::App;
use crate::db::{Database, dedup, journal, storage};
use crate::ops::backup;
use crate::ops::follow::link::{self, Frames, Protocol, Timing};
use crate::ops::follow::{self, Hello, Wants, Welcome, send_frames};
use crate::ops::takeover;

/// Files are sent in pieces of this size.
const PIECE: usize = 256 << 10;
/// How often the other side hears that a file is still coming.
const SAY_EVERY: Duration = Duration::from_millis(500);
/// Commits per frame, and per transaction on the new server.
pub(super) const BATCH: usize = 1024;
pub(super) const BATCH_BYTES: usize = 8 << 20;
/// The old server stops taking requests once the new one lacks no more commits than this.
pub(super) const NEARLY: u64 = 200;
/// How long the new server may take to get there, once it has the copy. A database that is written to faster than the
/// other server can replay can't be moved.
const CATCH_UP: Duration = Duration::from_secs(5 * 60);
/// How long a move waits for running actions before it interrupts them.
const ACTIONS: Duration = Duration::from_secs(30);
/// How long the old server waits to be told that the org has arrived, before it asks the main database.
const ARRIVAL: Duration = Duration::from_secs(20);
/// How long the old server's copy is kept.
const KEEP_MOVED: Duration = Duration::from_secs(24 * 3600);
/// How many orgs are fetched at once.
pub(super) const FETCHES: usize = 4;

const INCOMING: &str = "orgs-incoming";
const MOVED: &str = "orgs-moved";
/// What the new server says at the end, instead of the ts it has.
const ARRIVED: &[u8] = b"arrived";

/// What is sent of an org. Between them, journal rows as followers get them.
#[derive(Serialize, Deserialize)]
pub(super) enum Part {
    /// This many bytes of it follow.
    File { of: Place, path: String, bytes: u64 },
    /// That was the copy. Whether its files were in it (or are in a bucket). Commits follow once the other server says
    /// what it has.
    Copied { files: bool },
    /// Responses of mutations, for clients that didn't get them.
    Responses(Vec<(i64, dedup::Record)>),
    /// Everything has been sent, up to `ts`. `epoch`: the org's. `copies`: which servers have a copy of it, and the names
    /// of those ([`standby`]).
    End { ts: u64, epoch: i64, last_creation_time: f64, copies: Vec<(String, String)> },
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum Place {
    /// The org's directory.
    Dir,
    /// Its local file storage.
    Storage,
}

pub(super) type Out = mpsc::Sender<Vec<u8>>;

pub(super) async fn send_part(tx: &Out, part: &Part) -> crate::Result<()> {
    send_frames(tx, link::json_frame(part)?).await
}

// ---------------------------------------------------------------------------------------------------------------------
// The old server's side
// ---------------------------------------------------------------------------------------------------------------------

/// Answer the connection of another server that isn't to the primary.
pub(super) async fn serve(main: &App, stream: TlsStream<TcpStream>, timing: Timing) -> crate::Result<()> {
    follow::session(stream, timing, async |mut read, tx| {
        let hello: Hello = read.next_json().await?;
        if hello.build != follow::build() {
            let reason = format!("it runs {}, this one {}", follow::build(), hello.build);
            return follow::hang_up(read, tx, &Welcome::Incompatible(reason)).await;
        }
        match hello.wants {
            Wants::Org(name) => send(main, &name, read, tx).await,
            Wants::StandBy(copy) => standby::keep(main, hello.follower, copy, read, tx).await,
            _ => follow::hang_up(read, tx, &Welcome::Refused("this server isn't a primary".into())).await,
        }
    })
    .await
}

/// Send the org `name` to the server that asks for it, and let go of it.
pub(crate) async fn send(main: &App, name: &str, read: Frames, tx: Out) -> crate::Result<()> {
    let org = match main.org_registry() {
        Some(registry) => registry.get(name).await.map_err(crate::Error::from).map(|org| (registry.clone(), org)),
        None => Err(anyhow::anyhow!("this server has no orgs")),
    };
    let (registry, org) = match org {
        Ok(org) => org,
        Err(e) => return follow::hang_up(read, tx, &Welcome::Refused(format!("{e:#}"))).await,
    };
    let slot = org._lease.0.clone();
    if slot.leaving.swap(true, Ordering::SeqCst) {
        return follow::hang_up(read, tx, &Welcome::Refused("another server is fetching it".into())).await;
    }
    let leaving = Arc::new(Leaving(slot.clone()));
    let sending = Sending { registry, main: main.clone(), slot, leaving, tx };
    sending.run(org, read).await.with_context(|| format!("sending the org `{name}` to another server"))
}

struct Sending {
    registry: Arc<Registry>,
    main: App,
    slot: Arc<Slot>,
    leaving: Arc<Leaving>,
    tx: Out,
}

/// [`Slot::leaving`] is set, for as long as anyone has this.
struct Leaving(Arc<Slot>);

impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.leaving.store(false, Ordering::SeqCst);
    }
}

/// The org keeps every commit in its journal, for the other server. However the sending ends: when this is dropped, as
/// with the connection, it lets go of them, unless the org [`goes`](Self::goes).
struct Journaled {
    app: Option<App>,
    was_enabled: bool,
    leaving: Arc<Leaving>,
}

impl Journaled {
    /// Returns the ts before the first of them, too.
    async fn start(app: &App, leaving: Arc<Leaving>) -> crate::Result<(Journaled, u64)> {
        // (Before it begins: this may be dropped halfway.)
        let was_enabled = app.db().journal().is_enabled();
        let journaled = Journaled { app: Some(app.clone()), was_enabled, leaving };
        let (from, _) = takeover::keep_journal(app).await?;
        Ok((journaled, from))
    }

    fn goes(mut self) {
        self.app = None;
    }
}

impl Drop for Journaled {
    fn drop(&mut self) {
        let (Some(app), Ok(runtime)) = (self.app.take(), tokio::runtime::Handle::try_current()) else { return };
        let (was_enabled, leaving) = (self.was_enabled, self.leaving.clone());
        runtime.spawn(async move {
            if let Err(e) = takeover::drop_journal(&app, was_enabled).await {
                tracing::warn!(org = app.org(), "letting go of the commits kept for another server: {e:#}");
            }
            // Until now, no other server begins.
            drop(leaving);
        });
    }
}

/// What the new server has said: the ts it has, and that the org has arrived.
#[derive(Clone, Copy, Default)]
struct Heard {
    has: Option<u64>,
    arrived: bool,
}

impl Sending {
    async fn run(&self, org: OrgApp, mut read: Frames) -> crate::Result<()> {
        let app = org.app.clone();
        let epoch = match &*self.slot.open.read().await {
            Some(open) => open.epoch,
            None => anyhow::bail!("it was closed"),
        };
        follow::send(&self.tx, &Welcome::Go).await?;
        let (heard, hearing) = watch::channel(Heard::default());
        // Ends with the connection, which the others notice by it.
        let mut listening = JoinSet::new();
        listening.spawn(async move {
            while let Ok(frame) = read.next().await {
                heard.send_modify(|heard| match <[u8; 8]>::try_from(&frame[..]) {
                    Ok(ts) => heard.has = Some(u64::from_be_bytes(ts)),
                    Err(_) => heard.arrived |= frame == ARRIVED,
                });
            }
        });

        let (journaled, from) = Journaled::start(&app, self.leaving.clone()).await?;
        let feed = tokio::select! {
            r = self.feed_until_nearly_there(&app, from, hearing.clone()) => r?,
            _ = app.closed() => anyhow::bail!("it was closed"),
        };
        journaled.goes();
        drop(app);
        // To its end, whatever happens to the connection: the org has to be open again somewhere.
        let (registry, main, tx) = (self.registry.clone(), self.main.clone(), self.tx.clone());
        let (slot, leaving) = (self.slot.clone(), self.leaving.clone());
        tokio::spawn(async move {
            let _leaving = leaving;
            registry.hand_over_org(&main, slot, org, epoch, feed, hearing, tx).await
        })
        .await?
    }

    /// Send the copy, then commits, until the other server has nearly all.
    async fn feed_until_nearly_there(
        &self,
        app: &App,
        from: u64,
        mut hearing: watch::Receiver<Heard>,
    ) -> crate::Result<Feed> {
        let lost = || anyhow::anyhow!("the connection ended");
        let copied_at = crate::db::dedup::now_ms();
        let sent = send_copy(app, &self.tx).await?;
        // (Opening the copy can take a while: its vector indexes are built.)
        let has = hearing.wait_for(|heard| heard.has.is_some()).await.map_err(|_| lost())?.has.unwrap_or(0);
        anyhow::ensure!(has >= from, "the copy is older than the journal");
        let path = app.dir().join("data.db");
        let mut commits = app.db().write_log().subscribe();
        let (stop, stopping) = watch::channel(None);
        let mut task = JoinSet::new();
        task.spawn(feed(path, has, commits.clone(), stopping, self.tx.clone()));
        let nearly = async {
            loop {
                let latest = *commits.borrow_and_update();
                if latest.saturating_sub(hearing.borrow_and_update().has.unwrap_or(0)) <= NEARLY {
                    return Ok::<_, crate::Error>(());
                }
                hearing.changed().await.map_err(|_| lost())?;
            }
        };
        let ready = async {
            tokio::time::timeout(CATCH_UP, nearly)
                .await
                .map_err(|_| anyhow::anyhow!("it is written to faster than the other server can take it over"))??;
            let started = Instant::now();
            while app.has_running_actions() && started.elapsed() < ACTIONS {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, crate::Error>(())
        };
        tokio::select! {
            r = ready => r?,
            r = task.join_next() => {
                r.context("feeding")???;
                anyhow::bail!("the feed ended early");
            }
        }
        Ok(Feed { task, stop, copied_at, sent })
    }
}

/// Send the org's databases and files as they are now. Returns the storage files that were sent.
pub(super) async fn send_copy(app: &App, tx: &Out) -> crate::Result<Vec<String>> {
    let dir = app.dir().to_path_buf();
    let scratch = tokio::task::spawn_blocking({
        let dir = dir.clone();
        move || -> crate::Result<_> {
            let scratch = tempfile::Builder::new().prefix("moving-").tempdir_in(&dir)?;
            let copy = scratch.path().join("data.db");
            backup::snapshot_as(&dir.join("data.db"), &copy, true)?;
            let conn = rusqlite::Connection::open(&copy)?;
            journal::scrub(&conn)?;
            conn.close().map_err(|(_, e)| e)?;
            if dir.join("aux.db").exists() {
                backup::snapshot_as(&dir.join("aux.db"), &scratch.path().join("aux.db"), true)?;
            }
            Ok(scratch)
        }
    })
    .await??;
    for file in ["data.db", "aux.db"] {
        let path = scratch.path().join(file);
        if path.exists() {
            send_file(tx, Place::Dir, file.into(), &path, None).await?;
        }
    }
    let storage = backup::local_storage_dir(&dir, &app.options().storage.backend);
    let mut sent = Vec::new();
    if let Some(storage) = &storage {
        send_new_files(tx, storage, &mut sent).await?;
    }
    send_part(tx, &Part::Copied { files: storage.is_some() }).await?;
    Ok(sent)
}

/// A running [`feed`].
struct Feed {
    task: JoinSet<crate::Result<()>>,
    /// The ts it ends with.
    stop: watch::Sender<Option<u64>>,
    /// When the copy was begun (ms since the epoch), and the files in it.
    copied_at: i64,
    sent: Vec<String>,
}

/// Send the commits after `at` as they are made, up to the one that `stop` says is the last.
async fn feed(
    path: PathBuf,
    mut at: u64,
    mut commits: watch::Receiver<u64>,
    mut stop: watch::Receiver<Option<u64>>,
    tx: Out,
) -> crate::Result<()> {
    let mut conn = Some(follow::read_only(&path)?);
    loop {
        let last = *stop.borrow_and_update();
        if last.is_some_and(|last| at >= last) {
            return Ok(());
        }
        if *commits.borrow_and_update() <= at && last.is_none() {
            // (The app, and with it either sender, may be gone: then there is nothing more to wait for.)
            tokio::select! {
                r = commits.changed() => r?,
                r = stop.changed() => r?,
            }
            continue;
        }
        let source = conn.take().expect("put back after each read");
        let (source, entries) = tokio::task::spawn_blocking(move || {
            let entries = journal::read_after(&source, at, BATCH, BATCH_BYTES);
            (source, entries)
        })
        .await?;
        conn = Some(source);
        let entries = entries?;
        anyhow::ensure!(!entries.is_empty(), "commits after ts {at} are not in the journal");
        at = send_entries(&tx, &entries, at).await?;
    }
}

/// Send journal rows, which have to follow on `at`. Returns the last one's ts.
pub(super) async fn send_entries(tx: &Out, entries: &[journal::JournalEntry], mut at: u64) -> crate::Result<u64> {
    let mut out = Vec::new();
    link::frame(&mut out, |out| {
        for e in entries {
            anyhow::ensure!(e.ts == at + 1, "the journal has a gap after ts {at}");
            at = e.ts;
            writeln!(out, "{}\t{}\t{}", e.ts, e.time, e.changes)?;
        }
        Ok(())
    })?;
    send_frames(tx, out).await?;
    Ok(at)
}

/// Send `path`; one that has been deleted meanwhile is left out. `stamp`: what each piece begins with, if the other side
/// is to say something as they come ([`Incoming::file`]).
pub(super) async fn send_file(
    tx: &Out,
    of: Place,
    name: String,
    path: &Path,
    stamp: Option<&(dyn Fn() -> Stamp + Sync)>,
) -> crate::Result<()> {
    let mut file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    let bytes = file.metadata().await?.len();
    send_part(tx, &Part::File { of, path: name, bytes }).await?;
    let mut left = bytes;
    while left > 0 {
        let mut piece = vec![0; left.min(PIECE as u64) as usize];
        file.read_exact(&mut piece).await?;
        left -= piece.len() as u64;
        let mut out = Vec::with_capacity(piece.len() + 12);
        link::frame(&mut out, |out| {
            out.extend(stamp.iter().flat_map(|stamp| stamp().to_be_bytes()));
            out.extend_from_slice(&piece);
            Ok(())
        })?;
        send_frames(tx, out).await?;
    }
    Ok(())
}

/// Send the files in the storage directory `dir` that aren't in `sent` yet. (Files never change.)
async fn send_new_files(tx: &Out, dir: &Path, sent: &mut Vec<String>) -> crate::Result<()> {
    let (root, had) = (dir.to_path_buf(), std::mem::take(sent));
    let (new, all) = tokio::task::spawn_blocking(move || -> crate::Result<_> {
        let had: std::collections::HashSet<String> = had.into_iter().collect();
        let mut all = Vec::new();
        files_below(&root, "", &mut all)?;
        let new: Vec<String> = all.iter().filter(|f| !had.contains(*f)).cloned().collect();
        Ok((new, all))
    })
    .await??;
    for file in new {
        let path = dir.join(&file);
        send_file(tx, Place::Storage, file, &path, None).await?;
    }
    *sent = all;
    Ok(())
}

fn files_below(root: &Path, below: &str, out: &mut Vec<String>) -> crate::Result<()> {
    let entries = match std::fs::read_dir(root.join(below)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else { continue };
        // (One that is still being written has a `#` in its name.)
        if name.contains('#') {
            continue;
        }
        let path = if below.is_empty() { name } else { format!("{below}/{name}") };
        if entry.file_type()?.is_dir() {
            files_below(root, &path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}

impl Registry {
    /// The new server is nearly up to date: seal the org, send the rest, and find out whose it is.
    #[allow(clippy::too_many_arguments)]
    async fn hand_over_org(
        self: Arc<Self>,
        main: &App,
        slot: Arc<Slot>,
        org: OrgApp,
        epoch: i64,
        feed: Feed,
        hearing: watch::Receiver<Heard>,
        tx: Out,
    ) -> crate::Result<()> {
        let name = slot.name.clone();
        // New requests wait for this lock from here on.
        let mut guard = slot.open.clone().write_owned().await;
        anyhow::ensure!(guard.as_ref().is_some_and(|open| open.epoch == epoch), "it was closed");
        let pause = Instant::now();
        let dir = guard.as_ref().expect("just checked").app.dir().to_path_buf();
        let Open { app, epoch, router, lock, place, shipper } = guard.take().expect("just checked");
        app.begin_drain();
        app.scheduler_state().notify();
        app.begin_close();
        drop(org);
        while slot.using.load(Ordering::SeqCst) > 0 && pause.elapsed() < CLOSE_GRACE {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::join!(app.stop_tasks(CLOSE_GRACE), app.finish_running_actions(CLOSE_GRACE));
        let sent = send_rest(&app, epoch, feed, &tx, shipper.is_some()).await;
        let let_go = async {
            standby::finish(shipper, &app).await;
            self.let_go(&name, app, router, lock, place).await
        };
        let arrival = async {
            sent?;
            let mut hearing = hearing;
            let arrived = async { hearing.wait_for(|heard| heard.arrived).await.map(|_| ()) };
            tokio::select! {
                r = tokio::time::timeout(ARRIVAL, arrived) => {
                    r.map_err(|_| anyhow::anyhow!("no answer"))?.map_err(|_| anyhow::anyhow!("the connection ended"))
                }
                _ = self.stops() => Err(anyhow::anyhow!("the server is stopping")),
            }
        };
        let ((), arrived) = tokio::join!(let_go, arrival);
        let moved = match &arrived {
            Ok(()) => true,
            // Having asked, this server has it, or the other does: nothing can change that any more.
            Err(e) => match servers::book(main).claim(&name, &self.me).await {
                Ok(Some(org)) => org.server != self.me,
                Ok(None) => false,
                Err(asking) => {
                    self.note_closed(main, &name, epoch, Some(0.0)).await;
                    return Err(asking.context(format!("whose it is now isn't known ({e:#})")));
                }
            },
        };
        if moved {
            // Until it is known here too, who waits for the lock would be told that the org is this server's.
            self.wait_until_gone(main, &name).await;
            if let Err(e) = put_away(main.dir(), &dir) {
                tracing::warn!(org = &*name, "keeping the old copy of an org that has moved: {e:#}");
            }
            tracing::info!(org = &*name, pause = ?pause.elapsed(), "an org has moved to another server");
            return Ok(());
        }
        drop(guard);
        self.wake_up(main, &name).await;
        arrived.context("it stays on this server")
    }

    async fn wait_until_gone(&self, main: &App, name: &str) {
        let gone = async {
            let mut commits = main.db().write_log().subscribe();
            loop {
                commits.borrow_and_update();
                let lookup = name.to_string();
                let row = main.read(|db| async move { super::row(&db, &lookup).await }).await;
                if row.is_ok_and(|row| row.is_none_or(|org| org.server != self.me)) || commits.changed().await.is_err()
                {
                    return;
                }
            }
        };
        let _ = tokio::time::timeout(ARRIVAL, gone).await;
    }
}

/// Seal the org and send what the other server doesn't have yet.
async fn send_rest(app: &App, epoch: i64, feed: Feed, tx: &Out, copied: bool) -> crate::Result<()> {
    app.logs().flush().await?;
    let ts = app.db().seal().await?;
    // The other server can only go on with a copy that has all of it.
    let copies = if copied { standby::last_commits(app).await? } else { Vec::new() };
    let Feed { mut task, stop, copied_at, mut sent } = feed;
    stop.send_replace(Some(ts));
    task.join_next().await.context("feeding")???;
    if let Some(storage) = backup::local_storage_dir(app.dir(), &app.options().storage.backend) {
        send_new_files(tx, &storage, &mut sent).await?;
    }
    let path = app.dir().join("data.db");
    let (responses, last_creation_time) = tokio::task::spawn_blocking(move || -> crate::Result<_> {
        let conn = follow::read_only(&path)?;
        let last = storage::read_meta_f64(&conn, storage::META_LAST_CREATION_TIME)?;
        // (Those from before the copy are in it. A second more, for a clock that was set back a little.)
        Ok((dedup::read_since(&conn, copied_at - 1000)?, last))
    })
    .await??;
    for responses in responses.chunks(BATCH) {
        send_part(tx, &Part::Responses(responses.to_vec())).await?;
    }
    send_part(tx, &Part::End { ts, epoch, last_creation_time, copies }).await
}

/// Move an org's directory `dir`, which another server has now, to `orgs-moved/`.
pub(super) fn put_away(main: &Path, dir: &Path) -> crate::Result<()> {
    let (Some(name), true) = (dir.file_name().and_then(|n| n.to_str()), dir.exists()) else { return Ok(()) };
    let moved = main.join(MOVED);
    backup::create_private_dir_all(&moved)?;
    std::fs::rename(dir, moved.join(format!("{name}.{}", dedup::now_ms())))?;
    Ok(())
}

/// Delete what was put away long ago, and at the start what was being fetched.
pub(super) fn clean_up(main: &Path, start: bool) -> crate::Result<()> {
    if start {
        match std::fs::remove_dir_all(main.join(INCOMING)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    let Ok(entries) = std::fs::read_dir(main.join(MOVED)) else { return Ok(()) };
    for entry in entries {
        let path = entry?.path();
        let at = path.extension().and_then(|ms| ms.to_str()?.parse::<i64>().ok());
        if at.is_some_and(|at| dedup::now_ms() - at > KEEP_MOVED.as_millis() as i64) {
            std::fs::remove_dir_all(&path)?;
        }
    }
    Ok(())
}

/// Put away the directories in `orgs/` of orgs that another server has: one that was moved away just as this server
/// stopped.
pub(super) async fn put_strays_away(registry: &Registry, main: &App) -> crate::Result<()> {
    let Ok(entries) = std::fs::read_dir(main.dir().join("orgs")) else { return Ok(()) };
    let mut dirs: Vec<String> = entries.filter_map(|e| e.ok()?.file_name().into_string().ok()).collect();
    // Not those that are on their way here or away, or open.
    dirs.retain(|dir| {
        let name = dir.split_once('.').map_or("", |(name, _)| name);
        !registry.fetching().contains(name) && !registry.slots().contains_key(name)
    });
    for dir in servers::book(main).strays(dirs, &registry.me).await? {
        tracing::info!(dir, "another server has this org: putting its directory away");
        put_away(main.dir(), &main.dir().join("orgs").join(dir))?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------------------
// The new server's side
// ---------------------------------------------------------------------------------------------------------------------

impl Registry {
    /// Fetch `org`, which is to move here.
    pub(super) async fn fetch(self: &Arc<Self>, main: &App, org: &Org) {
        let started = Instant::now();
        match self.fetch_now(main, org).await {
            Ok(true) => {
                tracing::info!(org = org.name, from = org.server, took = ?started.elapsed(), "an org has moved here");
                // Its clients are coming.
                self.wake_up(main, &org.name).await;
            }
            Ok(false) => tracing::info!(org = org.name, "an org isn't to move here any more"),
            Err(e) => {
                tracing::warn!(org = org.name, from = org.server, "moving an org here failed: {e:#}");
                if let Err(e) = servers::book(main).gave_up(&org.name, &self.me, format!("{e:#}")).await {
                    tracing::warn!(org = org.name, "{e:#}");
                }
                // It failed after the org had become this server's, if so: what it has to do by itself is done here.
                let lookup = org.name.clone();
                let row = main.read(|db| async move { super::row(&db, &lookup).await }).await;
                if row.is_ok_and(|row| row.is_some_and(|org| org.server == self.me)) {
                    self.wake_up(main, &org.name).await;
                }
            }
        }
        let staging = main.dir().join(INCOMING).join(&org.dir);
        let _ = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(staging)).await;
    }

    async fn fetch_now(self: &Arc<Self>, main: &App, org: &Org) -> crate::Result<bool> {
        let (peers, dir) = (self.peers(main)?, org_dir(main, org)?);
        let address = peers.address(main, &org.server).await?;
        let staging = main.dir().join(INCOMING).join(&org.dir);
        let _ = std::fs::remove_dir_all(&staging);
        backup::create_private_dir_all(&staging)?;
        let storage = backup::local_storage_dir(&staging, &org_options(main, org).storage.backend);
        let incoming = Incoming { staging, storage };
        let hello = Hello {
            follower: self.me.clone(),
            build: follow::build().into(),
            wants: Wants::Org(org.name.clone()),
            member: None,
        };
        let stream = peers.tls.connect(&address, Protocol::Frames, peers.timing).await?;
        follow::session(stream, peers.timing, async |mut read, tx| {
            follow::greet(&mut read, &tx, &hello).await?;
            let (db, end) = incoming.receive(&mut read, &tx).await?;
            incoming.put_in_place(db, end, main.dir(), &dir).await?;
            let arrived = loop {
                match servers::book(main).arrived(&org.name, &self.me, end.epoch).await {
                    Ok(arrived) => break arrived,
                    // It may have gone through all the same: only an answer tells.
                    Err(e) => tracing::warn!(org = org.name, "telling that an org has arrived: {e:#}"),
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    _ = self.stops() => anyhow::bail!("the server is stopping"),
                }
            };
            if arrived {
                let mut out = Vec::new();
                link::frame(&mut out, |out| {
                    out.extend(ARRIVED);
                    Ok(())
                })?;
                // (It asks the main database if it doesn't hear this.)
                let _ = send_frames(&tx, out).await;
            } else {
                put_away(main.dir(), &dir)?;
            }
            Ok(arrived)
        })
        .await
    }
}

/// [`Part::End`].
#[derive(Clone, Copy)]
struct End {
    ts: u64,
    epoch: i64,
    last_creation_time: f64,
}

pub(super) struct Incoming {
    pub(super) staging: PathBuf,
    pub(super) storage: Option<PathBuf>,
}

type Received = (Database, End);

impl Incoming {
    /// Receive what [`send_copy`] sends.
    pub(super) async fn copy(&self, read: &mut Frames, dirs: &mut BTreeMap<PathBuf, ()>) -> crate::Result<()> {
        loop {
            match read.next_json().await? {
                Part::File { of, path, bytes } => self.file(read, of, &path, bytes, dirs, None).await?,
                Part::Copied { files } => {
                    anyhow::ensure!(
                        files == self.storage.is_some(),
                        "one of the two servers has its files in a bucket (--storage), the other doesn't"
                    );
                    return Ok(());
                }
                _ => anyhow::bail!("a part out of order"),
            }
        }
    }

    async fn receive(&self, read: &mut Frames, tx: &Out) -> crate::Result<Received> {
        let mut dirs = BTreeMap::new();
        self.copy(read, &mut dirs).await?;
        let staging = self.staging.clone();
        let open = move || takeover::open_staged(&staging, &crate::runtime::registered_tables(), false);
        let db = Arc::new(tokio::task::spawn_blocking(open).await??);
        let mut responses = Vec::new();
        let mut has = db.snapshot().await?.ts;
        ack(tx, has).await?;
        let (end, copies) = loop {
            let frame = read.next().await?;
            if frame[0] != b'{' {
                let (db, runtime) = (db.clone(), tokio::runtime::Handle::current());
                // Replaying doesn't yield: on a thread of its own.
                has = tokio::task::spawn_blocking(move || {
                    runtime.block_on(db.replay_batch(&follow::decode(&frame)?)).context("replaying its commits")
                })
                .await??;
                ack(tx, has).await?;
                continue;
            }
            match serde_json::from_slice(&frame)? {
                Part::File { of, path, bytes } => self.file(read, of, &path, bytes, &mut dirs, None).await?,
                Part::Responses(more) => responses.extend(more),
                Part::End { ts, epoch, last_creation_time, copies } => {
                    break (End { ts, epoch, last_creation_time }, copies);
                }
                Part::Copied { .. } => anyhow::bail!("a part out of order"),
            }
        };
        anyhow::ensure!(has == end.ts, "the copy is at ts {has}, the org at ts {}", end.ts);
        db.with_writer(move |c| {
            dedup::import(c, responses)?;
            standby::note_copies(c, copies)?;
            let last = storage::read_meta_f64(c, storage::META_LAST_CREATION_TIME)?.max(end.last_creation_time);
            storage::write_meta(c, storage::META_LAST_CREATION_TIME, rusqlite::types::Value::Real(last))
        })
        .await?;
        for dir in dirs.into_keys() {
            backup::sync_dir(&dir)?;
        }
        Ok((Arc::into_inner(db).context("the copy is still in use")?, end))
    }

    /// Receive a file. `dirs`: those with new entries. `progress`: what to say now and then, as it comes, with the stamp of
    /// the last piece.
    pub(super) async fn file(
        &self,
        read: &mut Frames,
        of: Place,
        path: &str,
        bytes: u64,
        dirs: &mut BTreeMap<PathBuf, ()>,
        progress: Option<&(dyn Fn(Stamp) -> BoxFuture<'static, crate::Result<()>> + Sync)>,
    ) -> crate::Result<()> {
        let below = Path::new(path);
        let safe = below.components().all(|c| matches!(c, Component::Normal(_))) && !path.is_empty();
        anyhow::ensure!(safe, "`{path}` is not a file's path");
        let root = match of {
            Place::Dir => &self.staging,
            Place::Storage => self.storage.as_ref().context("files of an org that has them in a bucket")?,
        };
        let path = root.join(below);
        let parent = path.parent().expect("below the root").to_path_buf();
        backup::create_private_dir_all(&parent)?;
        // Under another name until it is whole: with `--storage <dir>` the place is the final one.
        let partial = parent.join(format!("{}#moving", path.file_name().expect("a file").to_string_lossy()));
        backup::create_private_file(&partial)?;
        let mut file = std::fs::OpenOptions::new().write(true).truncate(true).open(&partial)?;
        let (mut left, mut said) = (bytes, Instant::now());
        while left > 0 {
            let mut piece = read.next().await?;
            let mut stamp = 0;
            if progress.is_some() {
                let (first, rest) = piece.split_first_chunk().context("a piece without a stamp")?;
                (stamp, piece) = (Stamp::from_be_bytes(*first), rest.to_vec());
            }
            left = left.checked_sub(piece.len() as u64).context("more than the whole file came")?;
            file = tokio::task::spawn_blocking(move || file.write_all(&piece).map(|()| file)).await??;
            if let Some(say) = progress.filter(|_| said.elapsed() > SAY_EVERY) {
                say(stamp).await?;
                said = Instant::now();
            }
        }
        tokio::task::spawn_blocking(move || {
            file.sync_all()?;
            std::fs::rename(partial, path)
        })
        .await??;
        dirs.insert(parent, ());
        Ok(())
    }

    /// Make the copy durable, and the org's directory.
    async fn put_in_place(&self, db: Database, end: End, main: &Path, dir: &Path) -> crate::Result<()> {
        let (staging, main, dir) = (self.staging.clone(), main.to_path_buf(), dir.to_path_buf());
        tokio::task::spawn_blocking(move || {
            drop(db);
            let copy = staging.join("data.db");
            takeover::fold_wal(&copy)?;
            let ts = storage::read_meta_u64(&follow::read_only(&copy)?, storage::META_TS)?;
            anyhow::ensure!(ts == end.ts, "the copy is at ts {ts}, the org at ts {}", end.ts);
            for suffix in ["-wal", "-shm"] {
                let _ = std::fs::remove_file(staging.join(format!("data.db{suffix}")));
            }
            std::fs::File::open(&copy)?.sync_all()?;
            backup::sync_dir(&staging)?;
            // (An attempt that didn't end with the org here left it.)
            put_away(&main, &dir)?;
            let orgs = main.join("orgs");
            backup::create_private_dir_all(&orgs)?;
            std::fs::rename(&staging, &dir)?;
            backup::sync_dir(&orgs)
        })
        .await?
    }
}

pub(super) async fn ack(tx: &Out, ts: u64) -> crate::Result<()> {
    let mut out = Vec::new();
    link::frame(&mut out, |out| {
        out.extend(ts.to_be_bytes());
        Ok(())
    })?;
    send_frames(tx, out).await
}
