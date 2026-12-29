//! How fast a copy of a database can follow it by replaying its journal, one entry per commit
//! (`Database::replay`) or many (`Database::replay_batch`), against how fast the original writes (ignored; run it in
//! release mode with `TMPDIR` on a real disk: on tmpfs an fsync is free):
//!
//! ```sh
//! TMPDIR=$PWD/target/bench-tmp scripts/bench.sh bench_replay
//! ```
//!
//! The primary is an app that journals and waits for the disk, written to by `BENCH_WRITERS` (1024) tasks with
//! idempotency keys, as over WebSockets. `BENCH_WORKLOAD`: `insert` (one small document with two indexes per commit) or
//! `transfer` (`bench_transfer`'s, two of 100,000 accounts read and patched).
//!
//! * `bench_replay_offline`: the primary writes for `BENCH_SECS` (2); then copies made before that replay its journal,
//!   each for at most `BENCH_REPLAY_SECS` (2), per batch size, with and without fsync. Medians of `BENCH_ROUNDS` (3).
//! * `bench_replay_live`: a copy follows while the primary writes for `BENCH_LIVE_SECS` (8), on a thread of its own in
//!   the same process and on the same disk: how far behind it is, and what it costs the primary.
//! * `bench_replay_restore`: a point-in-time restore of `BENCH_COMMITS` (100,000) inserts from a directory.
//!   `BENCH_SEGMENT` (10,000): commits per segment.
//! * `bench_replay_takeover`: a takeover of a server with `BENCH_WRITERS` writers inserting without a pause: how long
//!   it takes, and how long no write succeeds.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use rxferrix::db::{Database, OpenOptions, journal};
use rxferrix::ops::OpsOptions;
use rxferrix::ops::replicate::ReplicationOptions;
use rxferrix::testing::TestApp;
use rxferrix::{AppOptions, FunctionRef, IdempotencyKey, Identity};
use serde_json::{Value, json};

use crate::bench::{env, fns as bench_fns, percentile};
use crate::bench_transfer::fns as transfer_fns;

struct Primary {
    t: TestApp,
    /// The replication target (nothing is shipped to it: the journal keeps every row).
    _target: tempfile::TempDir,
    accounts: Arc<Vec<Value>>,
}

fn workload() -> String {
    std::env::var("BENCH_WORKLOAD").unwrap_or_else(|_| "insert".into())
}

async fn primary() -> Primary {
    let target = tempfile::tempdir().unwrap();
    let mut replication = ReplicationOptions::new(target.path().to_str().unwrap());
    replication.background = false;
    let ops = OpsOptions { replication: Some(replication), ..Default::default() };
    let t = TestApp::with_options(AppOptions { dev: false, ops, ..Default::default() }).await.unwrap();
    let mut accounts = Vec::new();
    if workload() == "transfer" {
        for _ in 0..100 {
            let args = json!({ "n": 1000, "balance": 1_000_000_000 });
            t.app().run_mutation(&transfer_fns::transfer_seed::path(), args, &Identity::default()).await.unwrap();
        }
        let ids = t.app().run_query(&transfer_fns::transfer_accounts::path(), json!({}), &Identity::default()).await;
        accounts = ids.result.unwrap().as_array().unwrap().clone();
    }
    Primary { t, _target: target, accounts: Arc::new(accounts) }
}

impl Primary {
    /// Writers back to back for `secs`. Returns mutations per second and their latencies, sorted.
    async fn write(&self, secs: u64) -> (f64, Vec<Duration>) {
        static RUN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let run = RUN.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let stop = started + Duration::from_secs(secs);
        let transfer = workload() == "transfer";
        let tasks: Vec<_> = (0..env("BENCH_WRITERS", 1024))
            .map(|w| {
                let (app, accounts) = (self.t.app().clone(), self.accounts.clone());
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    let mut request_id = 0;
                    while Instant::now() < stop {
                        let (path, args) = if transfer {
                            let from = rand::random_range(0..accounts.len());
                            let to = (from + rand::random_range(1..accounts.len())) % accounts.len();
                            let args = json!({ "from": accounts[from], "to": accounts[to], "amount": 1 });
                            (transfer_fns::transfer::path(), args)
                        } else {
                            (bench_fns::bench_insert::path(), json!({ "group": (w + request_id) % 10 }))
                        };
                        let key = IdempotencyKey { session_id: format!("bench-{run}-{w}"), request_id };
                        let t0 = Instant::now();
                        app.execute_mutation(&path, args, &Identity::default(), Some(&key)).await.result.unwrap();
                        latencies.push(t0.elapsed());
                        request_id += 1;
                    }
                    latencies
                })
            })
            .collect();
        let mut latencies = Vec::new();
        for task in tasks {
            latencies.extend(task.await.unwrap());
        }
        let rate = latencies.len() as f64 / started.elapsed().as_secs_f64();
        latencies.sort();
        (rate, latencies)
    }

    fn connect(&self) -> Connection {
        read_only(self.t.dir())
    }

    /// A copy of the database as it is now, made like a takeover's.
    fn copy(&self) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        self.connect().execute("VACUUM INTO ?1", [dir.path().join("data.db").to_str().unwrap()]).unwrap();
        dir
    }
}

fn read_only(dir: &Path) -> Connection {
    let conn = Connection::open_with_flags(dir.join("data.db"), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn
}

/// Write out what earlier runs left in the page cache, so that the next one doesn't pay for it.
fn settle() {
    let dir = std::env::temp_dir();
    assert!(std::process::Command::new("sync").arg("-f").arg(dir).status().unwrap().success());
}

fn open_replica(dir: &Path, fsync_commits: bool) -> Database {
    let options = OpenOptions { fsync_commits, ..Default::default() };
    Database::open_with(dir, &rxferrix::runtime::registered_tables(), &options).unwrap()
}

/// `batch` entries per commit; 0 is `Database::replay`, one by one.
async fn apply(db: &Database, entries: &[journal::JournalEntry], batch: usize) {
    if batch == 0 {
        for e in entries {
            db.replay(e).await.unwrap();
        }
    } else {
        for chunk in entries.chunks(batch) {
            db.replay_batch(chunk).await.unwrap();
        }
    }
}

fn name(batch: usize) -> String {
    if batch == 0 { "one by one".into() } else { format!("batches of {batch}") }
}

/// The replica holds exactly the primary's documents (with their commit ts), and its indexes are right.
async fn check_equal(p: &Primary, dir: &Path, db: &Database) {
    let (a, b) = (p.connect(), read_only(dir));
    let sql = "SELECT id, json, ts FROM documents ORDER BY id";
    let (mut a, mut b) = (a.prepare(sql).unwrap(), b.prepare(sql).unwrap());
    let (mut a, mut b) = (a.query([]).unwrap(), b.query([]).unwrap());
    let mut n = 0;
    type Row = (Vec<u8>, String, i64);
    let row = |r: &rusqlite::Row| -> Row { (r.get(0).unwrap(), r.get(1).unwrap(), r.get(2).unwrap()) };
    loop {
        let (x, y) = (a.next().unwrap().map(row), b.next().unwrap().map(row));
        assert_eq!(x, y);
        if x.is_none() {
            break;
        }
        n += 1;
    }
    assert_eq!(db.verify_indexes().await.unwrap(), Vec::<String>::new());
    println!("  checked: {n} documents equal, indexes consistent");
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_replay_offline() {
    let budget = Duration::from_secs(env("BENCH_REPLAY_SECS", 2));
    let configs = [(0, false), (1, false), (16, false), (64, false), (256, false), (1024, false), (4096, false)]
        .into_iter()
        .chain([(0, true), (256, true), (4096, true)]);
    let configs: Vec<(usize, bool)> = configs.collect();
    let mut primary_rates = Vec::new();
    let mut rates: BTreeMap<(bool, usize), Vec<f64>> = BTreeMap::new();
    for round in 0..env("BENCH_ROUNDS", 3) {
        let p = primary().await;
        let base_dir = p.copy();
        let base = open_replica(base_dir.path(), false).snapshot().await.unwrap().ts;
        settle();
        let (rate, latencies) = p.write(env("BENCH_SECS", 2)).await;
        primary_rates.push(rate);
        let entries = journal::read_after(&p.connect(), base, i64::MAX as usize, usize::MAX).unwrap();
        println!(
            "round {round}: primary {rate:.0} commits/s, p50 {:?} p99 {:?}, {} journal entries",
            percentile(&latencies, 0.5),
            percentile(&latencies, 0.99),
            entries.len()
        );
        for &(batch, fsync) in &configs {
            let dir = tempfile::tempdir().unwrap();
            std::fs::copy(base_dir.path().join("data.db"), dir.path().join("data.db")).unwrap();
            let db = open_replica(dir.path(), fsync);
            settle();
            let started = Instant::now();
            let mut done = 0;
            while done < entries.len() && started.elapsed() < budget {
                let end = (done + batch.max(1)).min(entries.len());
                apply(&db, &entries[done..end], batch).await;
                done = end;
            }
            let rate = done as f64 / started.elapsed().as_secs_f64();
            assert_eq!(db.snapshot().await.unwrap().ts, entries[done - 1].ts);
            rates.entry((fsync, batch)).or_default().push(rate);
            if round == 0 && done == entries.len() && batch == 4096 && !fsync {
                check_equal(&p, dir.path(), &db).await;
            }
        }
    }
    let primary = median(primary_rates);
    println!("\n[{}] medians; primary (fsync, journaling): {primary:.0} commits/s", workload());
    for ((fsync, batch), v) in rates {
        let (lo, hi) = (v.iter().copied().fold(f64::MAX, f64::min), v.iter().copied().fold(0.0, f64::max));
        let m = median(v);
        println!(
            "  replay {:<16} {:<9} {m:>8.0} commits/s ({lo:.0}-{hi:.0}) = {:.2}x the primary",
            name(batch),
            if fsync { "fsync" } else { "no fsync" },
            m / primary
        );
    }
}

/// What following did: per entry, the time from the mutation's start on the primary until a reader of the copy could
/// see it, in ms.
struct Followed {
    ages: Vec<f64>,
    commits: usize,
}

/// Follow `source` on this thread until `stop` is set and everything up to its last commit is applied.
fn follow(source: &Connection, db: &Database, batch: usize, stop: &AtomicBool) -> Followed {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let mut at = db.snapshot().await.unwrap().ts;
        let mut out = Followed { ages: Vec::new(), commits: 0 };
        loop {
            let stopping = stop.load(Ordering::SeqCst);
            let entries = journal::read_after(source, at, batch.max(256), 8 << 20).unwrap();
            let Some(last) = entries.last() else {
                if stopping {
                    return out;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            };
            at = last.ts;
            for chunk in entries.chunks(batch.max(1)) {
                apply(db, chunk, batch).await;
                out.commits += 1;
                let now = rxferrix::db::wall_clock_ms();
                out.ages.extend(chunk.iter().map(|e| now - e.time));
            }
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_replay_live() {
    let secs = env("BENCH_LIVE_SECS", 8);
    println!("[{}] live, {secs} s of writes", workload());
    for follower in [None, Some(4096), Some(0)] {
        let p = primary().await;
        settle();
        let Some(batch) = follower else {
            let (rate, l) = p.write(secs).await;
            println!("no follower: primary {rate:.0}/s, p50 {:?} p99 {:?}", percentile(&l, 0.5), percentile(&l, 0.99));
            continue;
        };
        let dir = p.copy();
        let db = Arc::new(open_replica(dir.path(), false));
        settle();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = std::thread::spawn({
            let (source, db, stop) = (p.connect(), db.clone(), stop.clone());
            move || follow(&source, &db, batch, &stop)
        });
        let (rate, l) = p.write(secs).await;
        let behind = p.t.app().db().write_log().latest() - db.write_log().latest();
        let stopped = Instant::now();
        stop.store(true, Ordering::SeqCst);
        let mut f = tokio::task::spawn_blocking(move || thread.join().unwrap()).await.unwrap();
        let caught_up = stopped.elapsed();
        f.ages.sort_by(f64::total_cmp);
        let age = |q: f64| f.ages[((f.ages.len() - 1) as f64 * q) as usize];
        println!(
            "follower, {}: primary {rate:.0}/s, p50 {:?} p99 {:?}; {behind} commits behind when the writes stopped, \
             caught up {caught_up:.2?} later; mutation start to visible p50 {:.0} ms p99 {:.0} ms max {:.0} ms; {:.0} entries \
             per commit",
            name(batch),
            percentile(&l, 0.5),
            percentile(&l, 0.99),
            age(0.5),
            age(0.99),
            age(1.0),
            f.ages.len() as f64 / f.commits as f64,
        );
        check_equal(&p, dir.path(), &db).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_replay_restore() {
    use rxferrix::ops::backup::RestoreOptions;
    use rxferrix::ops::replicate::{PointInTime, restore_point_in_time};

    let commits = env("BENCH_COMMITS", 100_000);
    let target = tempfile::tempdir().unwrap();
    let mut replication = ReplicationOptions::new(target.path().to_str().unwrap());
    replication.background = false;
    replication.segment_max_entries = env("BENCH_SEGMENT", 10_000) as usize;
    let backups = replication.store.clone();
    let ops = OpsOptions { replication: Some(replication), ..Default::default() };
    let t = TestApp::with_options(AppOptions { dev: false, ops, ..Default::default() }).await.unwrap();
    let replicator = t.app().replication().unwrap().clone();
    replicator.sync_now(t.app()).await.unwrap();
    let writers = env("BENCH_WRITERS", 1024);
    futures::future::join_all((0..writers).map(|w| {
        let app = t.app().clone();
        tokio::spawn(async move {
            for i in 0..commits / writers {
                let args = json!({ "group": (w + i) % 10 });
                app.run_mutation(&bench_fns::bench_insert::path(), args, &Identity::default()).await.unwrap();
            }
        })
    }))
    .await;
    replicator.sync_now(t.app()).await.unwrap();
    let from = backups.unwrap_or_else(|| replicator.target().clone());
    let mut times = Vec::new();
    for round in 0..env("BENCH_ROUNDS", 3) {
        let dir = tempfile::tempdir().unwrap();
        settle();
        let options = RestoreOptions { skip_verify: true, ..Default::default() };
        let started = Instant::now();
        let (_, info) = restore_point_in_time(&from, dir.path(), &PointInTime::default(), &options).await.unwrap();
        let secs = started.elapsed().as_secs_f64();
        println!("round {round}: {} commits, {} segments in {secs:.2} s", info.replayed, info.segments);
        times.push(secs);
    }
    println!("restore (without the final check): median {:.2} s", median(times));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
#[cfg(unix)] // like `crate::takeover`
async fn bench_replay_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let old = crate::takeover::start_old(dir.path()).await;
    let (app, addr) = (old.app.clone(), old.addr);
    let first = app.db().write_log().latest();
    let started = Instant::now();
    let writers: Vec<_> = (0..env("BENCH_WRITERS", 1024))
        .map(|w| {
            let app = app.clone();
            tokio::spawn(async move {
                let mut last = Instant::now();
                let args = json!({ "group": w % 10 });
                // Until the old server no longer takes writes.
                while app
                    .run_mutation(&bench_fns::bench_insert::path(), args.clone(), &Identity::default())
                    .await
                    .is_ok()
                {
                    last = Instant::now();
                }
                last
            })
        })
        .collect();
    drop((app, old.app));
    tokio::time::sleep(Duration::from_secs(1)).await;
    let t0 = Instant::now();
    let new = crate::takeover::take_over(dir.path(), addr, rxferrix::runtime::registered_tables()).await.unwrap();
    let done = Instant::now();
    let last = futures::future::join_all(writers).await.into_iter().map(|l| l.unwrap()).max().unwrap();
    old.stopped.await.unwrap();
    let commits = new.app.db().write_log().latest() - first;
    println!(
        "takeover: {:.2} s in all, no writes for {:.2} s of it; {:.0} commits/s before that",
        (done - t0).as_secs_f64(),
        (done - last).as_secs_f64(),
        commits as f64 / (last - started).as_secs_f64(),
    );
    assert_eq!(new.app.db().verify_indexes().await.unwrap(), Vec::<String>::new());
}
