//! Prototype: read-only followers. A follower is a second server with a copy of the database, which it keeps up to
//! date by replaying the primary's commits as they happen, and from which it answers queries and live subscriptions.
//! Clients' mutations and actions it sends to the primary; it refuses every other write (`UserError` `read_only`).
//!
//! **Feed.** The primary listens on a loopback address ([`Feed::start`]: there is no authentication yet, and the feed
//! carries the whole database). A follower connects and sends one line of JSON, [`Hello`]: who it is and the last
//! commit it has. The primary answers with one line, [`Welcome`]; for a follower without a database, a snapshot
//! follows (`VACUUM INTO`, streamed). Then the primary sends frames (`u32` length, then lines
//! `ts \t time \t changes`, consecutive journal rows) as commits land, and the follower sends the ts it has reached
//! (`u64`) after each batch it replays.
//!
//! **Journal.** Journaling is on while there are followers. A row is kept until every follower has applied the commit
//! *after* it, so a follower that reconnects can prove, with its last commit's ts and time, that its history is the
//! primary's: a primary restored to an earlier point reaches the same ts again with other commits. A follower that
//! stays away longer than [`GRACE`] no longer holds rows back. A follower the journal can't continue is told to start
//! over from a new copy ([`NeedsCopy`]).
//!
//! **Calls** ([`calls`]). While [`follow`] runs, clients' mutations and actions (`App::execute_mutation` and the like)
//! run on the primary, over a second connection to the same address. The follower answers once it has replayed the
//! commits the call made, so its clients read their writes as they would on the primary. That connection says who
//! each caller is and is believed: like the feed, it must stay out of reach of anyone else.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::App;
use crate::db::journal::{self, Consumer, JournalEntry};
use crate::db::storage;

pub(crate) mod calls;

/// How long a follower that is gone still holds back journal rows.
pub const GRACE: Duration = Duration::from_secs(60);
/// The most entries and bytes of changes per frame, and per transaction on the follower.
const BATCH: usize = 4096;
const BATCH_BYTES: usize = 8 << 20;
const RECONNECT_AFTER: Duration = Duration::from_millis(100);
/// Releasing journal rows takes the writer lock and ends its open group: not on every acknowledgement.
const RELEASE_EVERY: Duration = Duration::from_secs(1);

#[derive(Debug, Serialize, Deserialize)]
struct Hello {
    follower: String,
    /// `(ts, time)` of its last commit; `None`: it needs a copy.
    at: Option<(u64, f64)>,
    /// This connection carries its clients' calls ([`calls`]), not the feed.
    #[serde(default)]
    calls: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct Welcome {
    /// Bytes of the snapshot that follows.
    snapshot: Option<u64>,
    /// The journal can't continue this follower.
    needs_copy: Option<String>,
}

/// This follower's database can't be continued from the primary's journal: it needs a new copy.
#[derive(Debug)]
pub struct NeedsCopy(pub String);

impl std::fmt::Display for NeedsCopy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "this follower needs a new copy of the database: {}", self.0)
    }
}

impl std::error::Error for NeedsCopy {}

// ---------------------------------------------------------------------------------------------------------------------
// The primary's side
// ---------------------------------------------------------------------------------------------------------------------

struct Follower {
    /// Every commit up to it is applied there.
    acked: u64,
    /// The time of the commit it had when it connected, which may have no journal row (journaling began after it).
    joined: (u64, f64),
    /// `None` while connected.
    gone_since: Option<Instant>,
}

/// The primary's feed. Dropping it stops serving followers.
pub struct Feed {
    pub addr: SocketAddr,
    followers: Arc<Mutex<HashMap<String, Follower>>>,
    tasks: tokio::task::JoinSet<()>,
}

impl Feed {
    pub async fn start(app: &App, addr: SocketAddr) -> crate::Result<Feed> {
        anyhow::ensure!(addr.ip().is_loopback(), "the feed has no authentication: loopback addresses only");
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let followers: Arc<Mutex<HashMap<String, Follower>>> = Arc::default();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn({
            let (app, followers) = (app.clone(), followers.clone());
            async move {
                // Dropped with this task: its connections end too.
                let mut connections = tokio::task::JoinSet::new();
                while let Ok((stream, _)) = listener.accept().await {
                    let (app, followers) = (app.clone(), followers.clone());
                    connections.spawn(async move {
                        if let Err(e) = serve(&app, stream, &followers).await {
                            tracing::warn!("a follower's connection ended: {e:#}");
                        }
                    });
                    while connections.try_join_next().is_some() {}
                }
            }
        });
        tasks.spawn({
            let (app, followers) = (app.clone(), followers.clone());
            async move {
                loop {
                    tokio::time::sleep(RELEASE_EVERY).await;
                    if let Err(e) = release(&app, &followers).await {
                        tracing::warn!("releasing the followers' journal rows: {e:#}");
                    }
                }
            }
        });
        Ok(Feed { addr, followers, tasks })
    }

    /// Followers and the ts each has reached.
    pub fn followers(&self) -> Vec<(String, u64)> {
        self.followers.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(n, f)| (n.clone(), f.acked)).collect()
    }

    /// Stop serving followers, and wait until the app is no longer in use here.
    pub async fn stop(mut self) {
        self.tasks.shutdown().await;
    }
}

/// Let go of the journal rows no follower needs; without followers, of all of them.
async fn release(app: &App, followers: &Mutex<HashMap<String, Follower>>) -> crate::Result<()> {
    let journal = app.db().journal();
    if !journal.is_consumer(Consumer::Followers) {
        return Ok(());
    }
    app.db()
        .with_writer(|c| {
            // Under the writer lock, like the registration in `serve`: neither misses the other.
            let mut followers = followers.lock().unwrap_or_else(|e| e.into_inner());
            followers.retain(|_, f| f.gone_since.is_none_or(|t| t.elapsed() < GRACE));
            if let Some(acked) = followers.values().map(|f| f.acked).min() {
                journal::release(c, journal, Consumer::Followers, acked.saturating_sub(1))?;
                return Ok(());
            }
            journal.set_consumer(Consumer::Followers, false);
            if !journal.others_active(Consumer::Followers) {
                journal.set_enabled(false);
                journal.sub_pending_bytes(journal::trim(c, u64::MAX)?);
            }
            Ok(())
        })
        .await
}

fn read_only(path: &Path) -> crate::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.pragma_update(None, "busy_timeout", 10_000)?;
    Ok(conn)
}

/// Marks a follower as gone when its connection ends.
struct Connected<'a>(&'a Mutex<HashMap<String, Follower>>, String);

impl Drop for Connected<'_> {
    fn drop(&mut self) {
        if let Some(f) = self.0.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&self.1) {
            f.gone_since = Some(Instant::now());
        }
    }
}

async fn serve(app: &App, stream: TcpStream, followers: &Mutex<HashMap<String, Follower>>) -> crate::Result<()> {
    stream.set_nodelay(true)?;
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let mut line = String::new();
    read.read_line(&mut line).await?;
    let hello: Hello = serde_json::from_str(&line)?;
    if hello.calls {
        return calls::serve(app, read, write).await;
    }
    let name = hello.follower.clone();
    let journal = app.db().journal().clone();
    // Under the writer lock: from here on, every commit after `at` is journaled and kept.
    let accepted = app
        .db()
        .with_writer(|c| {
            let latest = storage::read_meta_u64(c, storage::META_TS)?;
            let latest_time = storage::read_meta_f64(c, storage::META_TIME)?;
            let joined = followers.lock().unwrap_or_else(|e| e.into_inner()).get(&name).map(|f| f.joined);
            let at = match hello.at {
                None => (latest, latest_time),
                Some((ts, time)) => {
                    let known: Option<f64> = if ts == latest {
                        Some(latest_time)
                    } else {
                        use rusqlite::OptionalExtension;
                        c.query_row("SELECT time FROM _journal WHERE ts = ?1", [ts as i64], |r| r.get(0))
                            .optional()?
                            .or(joined.filter(|(at, _)| *at == ts).map(|(_, time)| time))
                    };
                    match known {
                        Some(t) if t == time => (ts, time),
                        Some(_) => return Ok(Err(format!("commit {ts} is another one here"))),
                        None => return Ok(Err(format!("the journal no longer has commit {ts} (now at {latest})"))),
                    }
                }
            };
            let first = !journal.is_consumer(Consumer::Followers);
            journal.set_enabled(true);
            journal.set_consumer(Consumer::Followers, true);
            if first {
                let ts = rusqlite::types::Value::Integer(at.0.saturating_sub(1) as i64);
                storage::write_meta(c, journal::META_FOLLOWERS_TS, ts)?;
            }
            followers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(name.clone(), Follower { acked: at.0, joined: at, gone_since: None });
            Ok(Ok(at.0))
        })
        .await?;
    let _connected = Connected(followers, name.clone());
    let data = app.dir().join("data.db");
    let mut at = match accepted {
        Err(reason) => {
            let welcome = Welcome { snapshot: None, needs_copy: Some(reason) };
            write.write_all(format!("{}\n", serde_json::to_string(&welcome)?).as_bytes()).await?;
            return Ok(());
        }
        Ok(at) if hello.at.is_some() => {
            let welcome = Welcome { snapshot: None, needs_copy: None };
            write.write_all(format!("{}\n", serde_json::to_string(&welcome)?).as_bytes()).await?;
            at
        }
        Ok(_) => {
            let dir = tempfile::Builder::new().prefix("follower-copy-").tempdir_in(app.dir())?;
            let copy = dir.path().join("data.db");
            let (from, to) = (data.clone(), copy.clone());
            let ts = tokio::task::spawn_blocking(move || -> crate::Result<u64> {
                crate::ops::backup::snapshot_db(&from, &to)?;
                storage::read_meta_u64(&read_only(&to)?, storage::META_TS)
            })
            .await??;
            let mut file = tokio::fs::File::open(&copy).await?;
            let welcome = Welcome { snapshot: Some(file.metadata().await?.len()), needs_copy: None };
            write.write_all(format!("{}\n", serde_json::to_string(&welcome)?).as_bytes()).await?;
            tokio::io::copy(&mut file, &mut write).await?;
            ts
        }
    };
    tracing::info!(follower = name, ts = at, "a follower is connected");

    let acks = async {
        loop {
            let ts = read.read_u64().await?;
            if let Some(f) = followers.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&name) {
                f.acked = f.acked.max(ts);
            }
        }
        #[allow(unreachable_code)]
        Ok::<_, crate::Error>(())
    };
    let feed = async {
        let mut commits = app.db().write_log().subscribe();
        let mut conn = Some(read_only(&data)?);
        let mut frame = Vec::new();
        loop {
            commits.wait_for(|latest| *latest > at).await?;
            let source = conn.take().expect("put back after each read");
            let (source, entries) = tokio::task::spawn_blocking(move || {
                let entries = journal::read_after(&source, at, BATCH, BATCH_BYTES);
                (source, entries)
            })
            .await?;
            conn = Some(source);
            let entries = entries?;
            frame.clear();
            frame.extend([0; 4]);
            for e in &entries {
                anyhow::ensure!(e.ts == at + 1, "the journal has a gap after ts {at}");
                at = e.ts;
                // (The changes are compact JSON: no raw tab or newline.)
                frame.extend(format!("{}\t{}\t", e.ts, e.time).as_bytes());
                frame.extend(e.changes.as_bytes());
                frame.push(b'\n');
            }
            anyhow::ensure!(!entries.is_empty(), "commits after ts {at} are not in the journal");
            let len = u32::try_from(frame.len() - 4).context("a journal frame over 4 GiB")?;
            frame[..4].copy_from_slice(&len.to_be_bytes());
            write.write_all(&frame).await?;
        }
        #[allow(unreachable_code)]
        Ok::<_, crate::Error>(())
    };
    tokio::select! {
        r = acks => r,
        r = feed => r,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The follower's side
// ---------------------------------------------------------------------------------------------------------------------

async fn connect(primary: SocketAddr, hello: &Hello) -> crate::Result<(BufReader<TcpStream>, Welcome)> {
    let mut stream = TcpStream::connect(primary).await?;
    stream.set_nodelay(true)?;
    stream.write_all(format!("{}\n", serde_json::to_string(hello)?).as_bytes()).await?;
    let mut stream = BufReader::with_capacity(1 << 20, stream);
    let mut line = String::new();
    stream.read_line(&mut line).await?;
    let welcome: Welcome = serde_json::from_str(&line).context("the primary closed the connection")?;
    Ok((stream, welcome))
}

/// Get a copy of the primary's database into `dir`, unless it has a database already. Before `App::open` (with
/// `AppOptions::following`).
pub async fn copy_database(dir: &Path, name: &str, primary: SocketAddr) -> crate::Result<()> {
    let path = dir.join("data.db");
    if path.exists() {
        return Ok(());
    }
    std::fs::create_dir_all(dir)?;
    let hello = Hello { follower: name.into(), at: None, calls: false };
    let (stream, welcome) = connect(primary, &hello).await?;
    let len = welcome.snapshot.context("the primary sent no copy")?;
    let partial: PathBuf = dir.join("data.db.partial");
    crate::ops::backup::create_private_file(&partial)?;
    let mut file = tokio::fs::OpenOptions::new().write(true).truncate(true).open(&partial).await?;
    let copied = tokio::io::copy(&mut stream.take(len), &mut file).await?;
    anyhow::ensure!(copied == len, "the copy was cut short ({copied} of {len} bytes)");
    file.sync_all().await?;
    std::fs::rename(&partial, &path)?;
    Ok(())
}

/// What a follower has done so far.
#[derive(Debug, Default)]
pub struct Progress {
    /// Commits applied, transactions they were applied in, and times it connected.
    pub commits: AtomicU64,
    pub batches: AtomicU64,
    pub connections: AtomicU64,
}

/// Follow `primary` until the app closes, reconnecting as needed, and send it the clients' mutations and actions.
/// Fails with [`NeedsCopy`] if the primary can't continue this database, or if replaying fails; the app then closes
/// ([`App::begin_close`]: its clients reconnect, to another server), since what it serves would only grow older.
pub async fn follow(app: App, name: String, primary: SocketAddr, progress: Arc<Progress>) -> crate::Result<()> {
    anyhow::ensure!(app.options().following, "the app must be opened with `AppOptions::following`");
    let calls = calls::forward(&app, name.clone(), primary)?;
    let replaying = async {
        loop {
            match follow_once(&app, &name, primary, &progress).await {
                Ok(()) => {}
                Err(Ended::Connection(e)) => tracing::warn!("lost the primary, connecting again: {e:#}"),
                Err(Ended::For(e)) => return e,
            }
            tokio::time::sleep(RECONNECT_AFTER).await;
        }
    };
    tokio::select! {
        e = replaying => {
            app.begin_close();
            Err(e)
        }
        never = calls => match never {},
        _ = app.closed() => Ok(()),
    }
}

enum Ended {
    /// Worth another try.
    Connection(crate::Error),
    For(crate::Error),
}

async fn follow_once(app: &App, name: &str, primary: SocketAddr, progress: &Progress) -> Result<(), Ended> {
    let snapshot = app.db().snapshot().await.map_err(Ended::For)?;
    let at = (snapshot.ts, snapshot.time);
    drop(snapshot);
    let hello = Hello { follower: name.into(), at: Some(at), calls: false };
    let (stream, welcome) = connect(primary, &hello).await.map_err(Ended::Connection)?;
    if let Some(reason) = welcome.needs_copy {
        return Err(Ended::For(NeedsCopy(reason).into()));
    }
    progress.connections.fetch_add(1, Ordering::Relaxed);
    let (mut read, mut write) = tokio::io::split(stream);
    // Read ahead while a batch is replayed: the frames that arrive meanwhile make up the next one.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<JournalEntry>>(64);
    let reader = async {
        loop {
            let len = read.read_u32().await?;
            let mut frame = vec![0; len as usize];
            read.read_exact(&mut frame).await?;
            if tx.send(decode(&frame)?).await.is_err() {
                return Ok::<_, crate::Error>(());
            }
        }
    };
    let replayer = async {
        let mut next: Option<Vec<JournalEntry>> = None;
        loop {
            let Some(mut batch) = (match next.take() {
                Some(b) => Some(b),
                None => rx.recv().await,
            }) else {
                return Ok(());
            };
            let mut bytes: usize = batch.iter().map(|e| e.changes.len()).sum();
            while let Ok(more) = rx.try_recv() {
                let more_bytes: usize = more.iter().map(|e| e.changes.len()).sum();
                if batch.len() + more.len() > BATCH || bytes + more_bytes > BATCH_BYTES {
                    next = Some(more);
                    break;
                }
                bytes += more_bytes;
                batch.extend(more);
            }
            progress.commits.fetch_add(batch.len() as u64, Ordering::Relaxed);
            progress.batches.fetch_add(1, Ordering::Relaxed);
            let (app, runtime) = (app.clone(), tokio::runtime::Handle::current());
            // Replaying a batch doesn't yield: on a thread of its own.
            let ts = tokio::task::spawn_blocking(move || runtime.block_on(app.db().replay_batch(&batch)))
                .await
                .map_err(|e| Ended::For(e.into()))?
                .map_err(Ended::For)?;
            write.write_all(&ts.to_be_bytes()).await.map_err(|e| Ended::Connection(e.into()))?;
        }
    };
    tokio::select! {
        r = reader => r.map_err(Ended::Connection),
        r = replayer => r,
    }
}

fn decode(frame: &[u8]) -> crate::Result<Vec<JournalEntry>> {
    let text = std::str::from_utf8(frame)?;
    text.lines()
        .map(|line| {
            let mut parts = line.splitn(3, '\t');
            let mut next = || parts.next().context("a malformed journal frame");
            Ok(JournalEntry { ts: next()?.parse()?, time: next()?.parse()?, changes: next()?.to_string() })
        })
        .collect()
}
