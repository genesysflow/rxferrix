//! What is left after a power loss in the middle of heavy writes: every mutation whose caller was told it committed,
//! none half, none twice, and none without all those before it.
//!
//! Killing the process wouldn't show that: what it wrote and hadn't synced survives in the OS cache. So this binary
//! defines `pwrite`, `fsync`, `ftruncate` and `unlink` itself (which is why it is a test binary of its own), and SQLite, linked
//! into it, calls these. They keep, next to the real files, what a disk that lost power would hold: what was
//! synced, and any part of what wasn't. At random moments that image becomes a data directory, which must then open.
//!
//! glibc only: musl's `pwrite64` is a macro, so SQLite calls other names there.
#![cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rxferrix::{App, AppOptions, FunctionRef, IdempotencyKey, Identity};
use serde_json::json;

mod disk {
    use std::ffi::{CStr, c_char, c_int, c_void};

    use super::*;

    /// Files in directories whose path contains this are followed.
    pub const FOLLOWED: &str = "power-loss-";
    /// What a sync takes: group commit waits for more callers only where commits are slow.
    const SYNC: Duration = Duration::from_micros(1200);

    #[derive(Clone)]
    enum Op {
        Write(usize, Vec<u8>),
        Truncate(usize),
    }

    impl Op {
        fn apply(self, file: &mut Vec<u8>) {
            match self {
                Op::Write(at, bytes) => {
                    file.resize(file.len().max(at + bytes.len()), 0);
                    file[at..at + bytes.len()].copy_from_slice(&bytes);
                }
                Op::Truncate(len) => file.resize(len, 0),
            }
        }
    }

    #[derive(Default)]
    struct File {
        synced: Vec<u8>,
        /// Since then, and how many there were before them.
        pending: VecDeque<Op>,
        applied: usize,
    }

    /// How often SQLite started the WAL over.
    pub static WAL_STARTS: AtomicUsize = AtomicUsize::new(0);
    pub static WAL_SYNCS: AtomicUsize = AtomicUsize::new(0);
    static FILES: Mutex<BTreeMap<String, File>> = Mutex::new(BTreeMap::new());

    /// The path of an open file, if it is followed. (`-shm` is shared memory: rebuilt from the WAL.)
    fn followed(fd: c_int) -> Option<String> {
        let path = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?.into_os_string().into_string().ok()?;
        (path.contains(FOLLOWED) && !path.ends_with("-shm")).then_some(path)
    }

    fn record(fd: c_int, op: impl FnOnce() -> Op) {
        if let Some(path) = followed(fd) {
            let op = op();
            if matches!(op, Op::Write(0, _)) && path.ends_with("/data.db-wal") {
                WAL_STARTS.fetch_add(1, Ordering::Relaxed);
            }
            FILES.lock().unwrap().entry(path).or_default().pending.push_back(op);
        }
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn pwrite64(fd: c_int, buf: *const c_void, count: usize, offset: i64) -> isize {
        // SAFETY: as this function's.
        let n = unsafe { libc::syscall(libc::SYS_pwrite64, fd, buf, count, offset) };
        if n > 0 {
            // SAFETY: the kernel has just read as many bytes.
            let bytes = unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), n as usize) };
            record(fd, || Op::Write(offset as usize, bytes.to_vec()));
        }
        n as isize
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn ftruncate64(fd: c_int, len: i64) -> c_int {
        // SAFETY: no pointers.
        let result = unsafe { libc::syscall(libc::SYS_ftruncate, fd, len) };
        if result == 0 {
            record(fd, || Op::Truncate(len as usize));
        }
        result as c_int
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn unlink(path: *const c_char) -> c_int {
        // SAFETY: as this function's.
        let result = unsafe { libc::syscall(libc::SYS_unlinkat, libc::AT_FDCWD, path, 0) };
        if result == 0 {
            // SAFETY: a string, as the kernel found.
            let path = unsafe { CStr::from_ptr(path) }.to_string_lossy();
            FILES.lock().unwrap().remove(&*path);
        }
        result as c_int
    }

    /// Nothing reaches the real disk any sooner: only the image matters here.
    #[unsafe(no_mangle)]
    extern "C" fn fsync(fd: c_int) -> c_int {
        let Some(path) = followed(fd) else { return 0 };
        let until = FILES.lock().unwrap().get(&path).map_or(0, |f| f.applied + f.pending.len());
        if path.ends_with("/data.db-wal") {
            WAL_SYNCS.fetch_add(1, Ordering::Relaxed);
        }
        // What was written so far may be lost until the sync is over.
        std::thread::sleep(SYNC);
        if let Some(file) = FILES.lock().unwrap().get_mut(&path) {
            while file.applied < until
                && let Some(op) = file.pending.pop_front()
            {
                op.apply(&mut file.synced);
                file.applied += 1;
            }
        }
        0
    }

    #[unsafe(no_mangle)]
    extern "C" fn fdatasync(fd: c_int) -> c_int {
        fsync(fd)
    }

    /// Write to `to` what the disk would hold of `dir` if the power went now, with each write that wasn't synced on
    /// it with probability `kept`.
    pub fn lose_power(dir: &Path, to: &Path, kept: f64, rng: &mut StdRng) {
        let dir = dir.to_str().unwrap();
        // All files at one moment.
        let files: Vec<(String, Vec<u8>, Vec<Op>)> = FILES
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(path, f)| {
                let name = path.strip_prefix(dir)?.trim_start_matches('/').to_string();
                Some((name, f.synced.clone(), f.pending.iter().cloned().collect()))
            })
            .collect();
        assert!(files.iter().any(|(name, ..)| name == "data.db-wal"), "SQLite doesn't call the functions above");
        for (name, mut file, pending) in files {
            for op in pending {
                if rng.random_bool(kept) {
                    op.apply(&mut file);
                }
            }
            std::fs::write(to.join(name), file).unwrap();
        }
    }
}

mod fns {
    use rxferrix::prelude::*;

    #[table(name = "halves")]
    #[index(by_marker = [marker])]
    pub struct Half {
        pub marker: u64,
        pub padding: String,
    }

    async fn write(ctx: &MutationCtx, marker: u64, padding: usize, fail: bool) -> Result<()> {
        let padding = "x".repeat(padding);
        ctx.db.insert(Half { marker, padding: padding.clone() }).await?;
        ctx.db.insert(Half { marker, padding }).await?;
        if fail {
            return Err(UserError::new("planned", "failed on purpose").into());
        }
        Ok(())
    }

    /// Two documents, then fails if `fail`: either both stay or neither does.
    #[mutation]
    pub async fn write_halves(ctx: &MutationCtx, marker: u64, fail: bool) -> Result<()> {
        write(ctx, marker, 100, fail).await
    }

    /// The same with large documents. Under a name of its own: a function known to be slow gets a batch to itself.
    #[mutation]
    pub async fn write_large_halves(ctx: &MutationCtx, marker: u64, fail: bool) -> Result<()> {
        write(ctx, marker, 300_000, fail).await
    }

    #[query]
    pub async fn markers(ctx: &QueryCtx) -> Result<Vec<u64>> {
        Ok(ctx.db.query::<Half>().collect().await?.into_iter().map(|h| h.marker).collect())
    }

    #[query]
    pub async fn halves_of(ctx: &QueryCtx, marker: u64) -> Result<usize> {
        Ok(ctx.db.query::<Half>().with_index(Half::by_marker, |q| q.eq(Half::marker, marker)).collect().await?.len())
    }
}

/// Every 10th mutation fails, after its writes.
fn fails(marker: u64) -> bool {
    marker.is_multiple_of(10)
}

/// Some mutations are large, so that the WAL is checkpointed, and starts over, while they run: fewer later on, as a fast
/// machine would write gigabytes.
fn large(marker: u64) -> bool {
    marker.is_multiple_of(if marker < 2000 { 16 } else { 200 })
}

async fn write(app: &App, marker: u64) -> rxferrix::Result<u64> {
    let path = if large(marker) { fns::write_large_halves::path() } else { fns::write_halves::path() };
    let args = json!({ "marker": marker, "fail": fails(marker) });
    let key = IdempotencyKey { session_id: "power".into(), request_id: marker };
    let run = app.execute_mutation(&path, args, &Identity::default(), Some(&key)).await;
    run.result.map(|(_, ts)| ts)
}

/// What a power loss left.
struct Left {
    kept: f64,
    /// Answered before the power went, with their ts.
    confirmed: BTreeMap<u64, u64>,
    /// The database's ts, and how many documents of each mutation it has.
    ts: u64,
    found: BTreeMap<u64, usize>,
    /// Those begun last before the power went, sent again: the ts each got.
    again: Vec<(u64, Option<u64>)>,
}

/// Open what is left as a server would, and send the last mutations before `begun` again.
async fn examine(image: &Path, options: AppOptions, kept: f64, confirmed: BTreeMap<u64, u64>, begun: u64) -> Left {
    let app = App::open(image, options).await.unwrap_or_else(|e| panic!("keeping {kept}: {e:#}"));
    let conn = rusqlite::Connection::open(image.join("data.db")).unwrap();
    let check: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok", "keeping {kept}");
    let ts = app.db().snapshot().await.unwrap().ts;
    let run = app.run_query(&fns::markers::path(), json!({}), &Identity::default()).await;
    let mut found = BTreeMap::new();
    for marker in serde_json::from_value::<Vec<u64>>(run.result.unwrap()).unwrap() {
        *found.entry(marker).or_default() += 1;
    }
    let mut again = Vec::new();
    for marker in begun.saturating_sub(40).max(1)..begun {
        let result = write(&app, marker).await;
        assert_eq!(result.is_err(), fails(marker), "keeping {kept}: {marker}: {result:?}");
        let run = app.run_query(&fns::halves_of::path(), json!({ "marker": marker }), &Identity::default()).await;
        assert_eq!(run.result.unwrap(), if fails(marker) { 0 } else { 2 }, "keeping {kept}: {marker}, sent again");
        again.push((marker, result.ok()));
    }
    Left { kept, confirmed, ts, found, again }
}

/// Writers of every kind for a while, losing power `losses` times. Also returns the ts each mutation got in the end.
async fn write_through_losses(options: AppOptions, losses: usize, rng: &mut StdRng) -> (Vec<Left>, BTreeMap<u64, u64>) {
    let dir = tempfile::Builder::new().prefix(disk::FOLLOWED).tempdir().unwrap();
    let app = App::open(dir.path(), options.clone()).await.unwrap();
    let confirmed = Arc::new(Mutex::new(BTreeMap::new()));
    let next = Arc::new(AtomicU64::new(1));
    let stop = Arc::new(AtomicBool::new(false));
    // From one writer to 24, in loops and with pauses: batches of one, batches left open for a moment that others join
    // or don't, and full ones.
    let writers: Vec<_> = (0..24u64)
        .map(|w| {
            let (app, confirmed, next, stop) = (app.clone(), confirmed.clone(), next.clone(), stop.clone());
            let mut rng = StdRng::seed_from_u64(rng.random());
            tokio::spawn(async move {
                let began = std::time::Instant::now();
                while !stop.load(Ordering::Relaxed) {
                    // 1, 2, 4, 12 or all 24 at work, a new number of them every 10 ms.
                    let at_work = [1, 2, 4, 12, 24][(began.elapsed().as_millis() / 10 % 5) as usize];
                    if w >= at_work {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        continue;
                    }
                    if w % 3 == 2 {
                        tokio::time::sleep(Duration::from_micros(rng.random_range(0..3000))).await;
                    }
                    let marker = next.fetch_add(1, Ordering::SeqCst);
                    match write(&app, marker).await {
                        Ok(ts) => drop(confirmed.lock().unwrap().insert(marker, ts)),
                        Err(e) => assert!(fails(marker), "{marker} failed: {e:#}"),
                    }
                }
            })
        })
        .collect();
    let mut left = Vec::new();
    for i in 0..losses {
        tokio::time::sleep(Duration::from_micros(rng.random_range(20_000..90_000))).await;
        // Half of the times right when a caller is answered: if that were too early, what it wrote would be missing.
        let before = confirmed.lock().unwrap().len();
        let answered = rng.random_bool(0.5);
        while answered && confirmed.lock().unwrap().len() == before {
            tokio::task::yield_now().await;
        }
        let image = tempfile::Builder::new().prefix("image-").tempdir().unwrap();
        let kept = [0.0, 1.0, 0.5, 0.95][i % 4];
        // In this order: what is confirmed after the first line may be in the image, or not.
        let sure = confirmed.lock().unwrap().clone();
        disk::lose_power(dir.path(), image.path(), kept, rng);
        let begun = next.load(Ordering::SeqCst);
        // While the writers go on, so that nothing of it depends on them stopping.
        left.push(examine(image.path(), options.clone(), kept, sure, begun).await);
    }
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.unwrap();
    }
    let ts = confirmed.lock().unwrap().clone();
    (left, ts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_power_loss_keeps_every_confirmed_mutation_and_no_half_ones() {
    // `POWER_LOSS_SEED` repeats a run's choices (not its timing); `POWER_LOSSES=100` looks longer.
    let seed: u64 = std::env::var("POWER_LOSS_SEED").map_or_else(|_| rand::random(), |s| s.parse().unwrap());
    let losses = std::env::var("POWER_LOSSES").map_or(16, |n| n.parse().unwrap());
    println!("POWER_LOSS_SEED={seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let (left, all) = write_through_losses(AppOptions::default(), losses, &mut rng).await;
    let (starts, syncs) = (disk::WAL_STARTS.load(Ordering::Relaxed), disk::WAL_SYNCS.load(Ordering::Relaxed));
    println!("{} mutations; the WAL was synced {syncs} times and began {starts} times", all.len());
    // Or this tests less than it says.
    assert!(all.len() > syncs, "no mutations shared a commit");
    assert!(starts > 1, "the WAL never started over");
    for (i, Left { kept, confirmed, ts, found, again }) in left.into_iter().enumerate() {
        let at = format!("loss {i} (keeping {kept} of what wasn't synced)");
        println!("{at}: {} confirmed, {} found, ts {ts}", confirmed.len(), found.len());
        let missing: Vec<_> = confirmed.iter().filter(|(m, _)| !found.contains_key(m)).collect();
        assert!(missing.is_empty(), "{at}: confirmed, and gone (marker, ts): {missing:?}");
        assert!(found.values().all(|n| *n == 2), "{at}: half a mutation: {found:?}");
        // The writers went on, so the ts of those not confirmed yet is known as well: all up to one ts are there.
        let expected: BTreeSet<u64> = all.iter().filter(|(_, t)| **t <= ts).map(|(m, _)| *m).collect();
        assert_eq!(found.keys().copied().collect::<BTreeSet<_>>(), expected, "{at}: not all those up to ts {ts}");
        for (marker, again) in again {
            if found.contains_key(&marker) {
                assert_eq!(again, all.get(&marker).copied(), "{at}: {marker} ran again");
            }
        }
    }
}

/// The test above can tell: without waiting for the disk (`AppOptions::fsync_commits`), the last mutations are lost,
/// as documented, and the rest is whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_fsync_a_power_loss_takes_the_last_mutations() {
    let options = AppOptions { fsync_commits: false, ..Default::default() };
    let (left, _) = write_through_losses(options, 4, &mut StdRng::seed_from_u64(1)).await;
    assert!(left.iter().flat_map(|l| l.found.values()).all(|n| *n == 2));
    assert!(left.iter().any(|l| l.confirmed.keys().any(|m| !l.found.contains_key(m))));
}
