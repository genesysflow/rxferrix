//! Threads that commit for others ([`WriterShared::commit_elsewhere`](super::writer::WriterShared)).
//!
//! A commit that waits for the disk must not do so on one of the runtime's threads: at low load, the one that runs a
//! mutation is often the one that was waiting for the network, and until the disk is done no other thread reads what
//! clients send.
//!
//! Not `spawn_blocking`: what runs there may itself wait for the writer (`Handle::block_on` of a mutation), and with
//! every thread of that pool doing so, the commit they wait for would never get one. Here a commit always finds a
//! thread: a new one, unless one is idle. The process has one pool, for its databases have at most one commit each at a
//! time, and with a database for each organization, few of them write at the same moment.

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// How long a thread waits for another commit before it ends.
const IDLE: Duration = Duration::from_secs(10);

pub(super) type Job = Box<dyn FnOnce() + Send>;

struct Pool {
    jobs: VecDeque<Job>,
    /// Threads waiting for a job, those told of one and still waking up included.
    idle: usize,
}

static POOL: Mutex<Pool> = Mutex::new(Pool { jobs: VecDeque::new(), idle: 0 });
static NEW_JOB: Condvar = Condvar::new();

thread_local! {
    static OURS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn pool() -> MutexGuard<'static, Pool> {
    POOL.lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether this is a thread of the pool.
pub(super) fn is_current() -> bool {
    OURS.get()
}

/// Run `job` on a thread of the pool, or right here if there is none and none can be started.
pub(super) fn run(job: Job) {
    let mut pool = pool();
    pool.jobs.push_back(job);
    if pool.jobs.len() <= pool.idle {
        drop(pool);
        NEW_JOB.notify_one();
        return;
    }
    if let Err(e) = std::thread::Builder::new().name("rxferrix-commit".into()).spawn(work) {
        // (Nobody has taken it meanwhile: the pool is locked.)
        let job = pool.jobs.pop_back().expect("just added");
        drop(pool);
        tracing::warn!("no thread to commit on: {e}");
        job();
    }
}

fn work() {
    OURS.set(true);
    let mut pool = pool();
    loop {
        if let Some(job) = pool.jobs.pop_front() {
            drop(pool);
            // (A panic in a commit hook is reported by the panic hook; whoever waits for the commit gets an error.)
            let _ = std::panic::catch_unwind(AssertUnwindSafe(job));
            pool = self::pool();
            continue;
        }
        pool.idle += 1;
        pool = NEW_JOB.wait_timeout_while(pool, IDLE, |p| p.jobs.is_empty()).unwrap_or_else(|e| e.into_inner()).0;
        pool.idle -= 1;
        if pool.jobs.is_empty() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier, mpsc};

    /// Jobs that wait for each other all get a thread, and one that panics takes nobody's away.
    #[test]
    fn every_job_gets_a_thread_at_once() {
        for _ in 0..3 {
            let all = Arc::new(Barrier::new(9));
            super::run(Box::new(|| std::panic::resume_unwind(Box::new("as a hook may"))));
            for _ in 0..8 {
                let all = all.clone();
                super::run(Box::new(move || {
                    all.wait();
                }));
            }
            all.wait();
        }
        let (tx, rx) = mpsc::channel();
        super::run(Box::new(move || tx.send(super::is_current()).unwrap()));
        assert!(rx.recv().unwrap() && !super::is_current());
    }
}
