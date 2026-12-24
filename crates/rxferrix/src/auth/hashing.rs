//! Password hashing under a budget. argon2 is meant to be expensive (19 MiB and a core for tens of milliseconds), and
//! anyone can ask for a hash by trying to sign in: hashing on demand, a flood of sign-ins would take gigabytes.
//!
//! Every password hashed or checked for a request goes through the server's [`Hashing`], which keeps the memory of the
//! running ones within [`AuthConfig::password_hash_memory`](super::AuthConfig::password_hash_memory). The rest wait
//! their turn, in order. A sign-in waits in a line of limited length, for at most [`PATIENCE`], and one address gets
//! only part of the line; past that the answer is [`HashError::Busy`]: the password was not looked at, so it is neither
//! right nor wrong.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;

use super::password::{self, OWN_COST_KIB};
use super::service::AuthFailure;

/// How long a sign-in waits for room.
const PATIENCE: Duration = Duration::from_secs(5);
/// What a refused client is told to wait.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// The sign-ins hashing or waiting to, at least; more with a budget for many at once ([`LINE_PER_HASH`]).
const LINE: usize = 64;
/// Hashes the line holds for each one that can run: what [`PATIENCE`] is enough for, at tens of milliseconds each.
const LINE_PER_HASH: usize = 16;

/// Who a password is hashed for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum For<'a> {
    /// A client that has proven nothing yet, by its IP if known: it waits in the line.
    Client(Option<&'a str>),
    /// The app, an operator, or a client that proved who it is (a right password, a reset code that is spent by now):
    /// it waits for the memory like everyone, but isn't turned away.
    Trusted,
}

#[derive(Debug)]
pub(crate) enum HashError {
    /// All the hashing the server does at once is taken, and the line is full or didn't move in time.
    Busy,
    /// This address has its share of the line.
    ClientBusy,
    Failed(crate::Error),
}

impl std::fmt::Display for HashError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HashError::Busy | HashError::ClientBusy => f.write_str("too many passwords are being checked at once"),
            HashError::Failed(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for HashError {}

impl From<HashError> for AuthFailure {
    fn from(e: HashError) -> Self {
        let (status, code) = match e {
            HashError::Busy => (503, "busy"),
            HashError::ClientBusy => (429, "rate_limited"),
            HashError::Failed(e) => return e.into(),
        };
        let message = "Too many sign-ins at once; try again in a few seconds";
        AuthFailure { retry_after: Some(RETRY_AFTER), ..AuthFailure::new(status, code, message) }
    }
}

/// The memory hashes may take together unless the configuration says otherwise: one hash per core, but no more than a
/// quarter of the memory of the machine or container.
fn default_budget() -> u64 {
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get()) as u64;
    let per_core = cores * u64::from(OWN_COST_KIB) * 1024;
    crate::memory::system_memory().map_or(per_core, |m| per_core.min(m / 4))
}

pub(crate) struct Hashing {
    /// A permit per KiB.
    memory: Arc<Semaphore>,
    budget_kib: u32,
    line: Arc<Mutex<Line>>,
    longest: usize,
    /// `None`: no share per address (the app turned its rate limits off).
    per_client: Option<usize>,
    patience: Duration,
}

/// Who is hashing or waiting to.
#[derive(Default)]
struct Line {
    len: usize,
    clients: HashMap<String, usize>,
}

/// A place in the line, given up when dropped.
struct Place {
    line: Arc<Mutex<Line>>,
    client: Option<String>,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut line = self.line.lock().unwrap_or_else(|e| e.into_inner());
        line.len -= 1;
        if let Some(client) = &self.client
            && let Some(n) = line.clients.get_mut(client)
        {
            *n -= 1;
            if *n == 0 {
                line.clients.remove(client);
            }
        }
    }
}

impl Hashing {
    /// `memory`: the budget in bytes (default: [`default_budget`]), at least one hash's. `share`: one address gets a
    /// quarter of the line at most.
    pub fn new(memory: Option<u64>, share: bool) -> Hashing {
        let kib = memory.unwrap_or_else(default_budget) / 1024;
        // A semaphore can't hold more permits than that on a 32-bit machine.
        let kib = kib.clamp(u64::from(OWN_COST_KIB), 1 << 28) as u32;
        let longest = LINE.max((kib / OWN_COST_KIB) as usize * LINE_PER_HASH);
        Self::with(kib, longest, share.then_some(longest / 4), PATIENCE)
    }

    fn with(budget_kib: u32, longest: usize, per_client: Option<usize>, patience: Duration) -> Hashing {
        let memory = Arc::new(Semaphore::new(budget_kib as usize));
        Hashing { memory, budget_kib, line: Arc::default(), longest, per_client, patience }
    }

    /// Hash a password into an argon2id PHC string.
    pub async fn hash(&self, password: String, whom: For<'_>) -> Result<String, HashError> {
        self.run(OWN_COST_KIB, whom, move || password::hash_blocking(&password)).await
    }

    /// Whether `password` is the one behind `stored`; false, after as long, when there is none (an unknown account).
    pub async fn verify(&self, password: String, stored: Option<String>, whom: For<'_>) -> Result<bool, HashError> {
        let cost = password::cost_kib(stored.as_deref());
        self.run(cost, whom, move || password::verify_blocking(&password, stored.as_deref())).await
    }

    fn place(&self, ip: Option<&str>) -> Result<Place, HashError> {
        // An unknown address is no one in particular: only the line's own length holds it.
        let client = ip
            .filter(|_| self.per_client.is_some())
            .and_then(|ip| ip.parse().ok())
            .map(|ip| crate::settings::rate_limits::client_key(ip).to_string());
        let mut line = self.line.lock().unwrap_or_else(|e| e.into_inner());
        if line.len >= self.longest {
            return Err(HashError::Busy);
        }
        if let (Some(client), Some(share)) = (&client, self.per_client) {
            let n = line.clients.get(client).copied().unwrap_or(0);
            if n >= share {
                return Err(HashError::ClientBusy);
            }
            line.clients.insert(client.clone(), n + 1);
        }
        line.len += 1;
        Ok(Place { line: self.line.clone(), client })
    }

    /// Run `work`, which takes `cost` KiB, on the blocking pool once there is room for it.
    async fn run<T: Send + 'static>(
        &self,
        cost: u32,
        whom: For<'_>,
        work: impl FnOnce() -> crate::Result<T> + Send + 'static,
    ) -> Result<T, HashError> {
        // An imported hash dearer than the whole budget runs alone.
        let room = self.memory.clone().acquire_many_owned(cost.clamp(1, self.budget_kib));
        let (place, room) = match whom {
            For::Trusted => (None, room.await),
            For::Client(ip) => {
                let place = self.place(ip)?;
                let room = tokio::time::timeout(self.patience, room).await.map_err(|_| HashError::Busy)?;
                (Some(place), room)
            }
        };
        let room = room.map_err(|e| HashError::Failed(e.into()))?;
        // The room goes with the work, not with the request: a client that hangs up drops its request at once, while
        // the hash it started runs on and keeps its memory until it is done.
        let held = (room, place);
        let done = tokio::task::spawn_blocking(move || {
            let out = work();
            drop(held);
            out
        });
        done.await.map_err(|e| HashError::Failed(e.into()))?.map_err(HashError::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

    const A: For = For::Client(Some("203.0.113.1"));
    const B: For = For::Client(Some("203.0.113.2"));
    const UNKNOWN: For = For::Client(Some("unknown"));

    fn waiting(h: &Hashing) -> usize {
        h.line.lock().unwrap().len
    }

    /// Holds all of `h`'s memory for `A` until the returned sender is used or dropped.
    async fn hold(h: &Arc<Hashing>) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<Result<(), HashError>>) {
        let (go, wait) = std::sync::mpsc::channel::<()>();
        let held = h.clone();
        let task = tokio::spawn(async move {
            held.run(held.budget_kib, A, move || {
                let _ = wait.recv();
                Ok(())
            })
            .await
        });
        while h.memory.available_permits() > 0 {
            tokio::task::yield_now().await;
        }
        (go, task)
    }

    async fn until(done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("happens");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_memory_of_all_hashes_together_is_bounded() {
        let h = Arc::new(Hashing::with(100, 64, None, PATIENCE));
        let (now, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        // The last ones cost more than the whole budget: they run alone.
        let costs = std::iter::repeat_n(30, 30).chain([80, 80, 500, 500]);
        let all: Vec<_> = costs
            .map(|cost| {
                let (h, now, most) = (h.clone(), now.clone(), most.clone());
                tokio::spawn(async move {
                    h.run(cost, A, move || {
                        let cost = cost.min(100);
                        most.fetch_max(now.fetch_add(cost, SeqCst) + cost, SeqCst);
                        std::thread::sleep(Duration::from_millis(3));
                        now.fetch_sub(cost, SeqCst);
                        Ok(())
                    })
                    .await
                })
            })
            .collect();
        for t in all {
            t.await.unwrap().expect("the line held them all");
        }
        let most = most.load(SeqCst);
        assert!((90..=100).contains(&most), "{most} KiB at once");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_line_refuses_and_empties_again() {
        let h = Arc::new(Hashing::with(100, 4, Some(2), PATIENCE));
        let (go, held) = hold(&h).await;
        let start = |whom: For<'static>| {
            let h = h.clone();
            tokio::spawn(async move { h.run(10, whom, || Ok(())).await })
        };
        let second = start(A);
        until(|| waiting(&h) == 2).await;
        assert!(matches!(start(A).await.unwrap(), Err(HashError::ClientBusy)));
        let (third, fourth) = (start(B), start(UNKNOWN));
        until(|| waiting(&h) == 4).await;
        assert!(matches!(start(UNKNOWN).await.unwrap(), Err(HashError::Busy)));
        // Who proved who they are isn't in the line, nor turned away for its length.
        let trusted = start(For::Trusted);
        go.send(()).unwrap();
        for t in [held, second, third, fourth, trusted] {
            t.await.unwrap().unwrap();
        }
        assert_eq!(waiting(&h), 0);
        assert!(h.line.lock().unwrap().clients.is_empty());
        assert_eq!(h.memory.available_permits(), 100);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn waiting_ends_and_hanging_up_frees_nothing_early() {
        let h = Arc::new(Hashing::with(100, 4, Some(4), Duration::from_millis(30)));
        let (go, caller) = hold(&h).await;
        caller.abort();
        let _ = caller.await;
        // The client hung up; the hash runs on, and keeps its memory and its place.
        assert!(matches!(h.run(100, B, || Ok(())).await, Err(HashError::Busy)));
        assert_eq!((h.memory.available_permits(), waiting(&h)), (0, 1));
        go.send(()).unwrap();
        until(|| h.memory.available_permits() == 100).await;
        h.run(100, B, || Ok(())).await.unwrap();
    }

    #[test]
    fn budgets() {
        let own = u64::from(OWN_COST_KIB) * 1024;
        assert_eq!(Hashing::new(Some(1), true).budget_kib, OWN_COST_KIB, "room for one hash, always");
        let small = Hashing::new(Some(3 * own), true);
        assert_eq!((small.budget_kib, small.longest, small.per_client), (3 * OWN_COST_KIB, 64, Some(16)));
        let large = Hashing::new(Some(16 * own), true);
        assert_eq!((large.longest, large.per_client), (256, Some(64)));
        assert_eq!(Hashing::new(Some(own), false).per_client, None);
        assert!(default_budget() > 0);
    }

    #[test]
    fn a_refusal_says_when_to_try_again() {
        let f = AuthFailure::from(HashError::Busy);
        assert_eq!((f.status, f.error.code.as_str(), f.retry_after), (503, "busy", Some(RETRY_AFTER)));
        let f = AuthFailure::from(HashError::ClientBusy);
        assert_eq!((f.status, f.error.code.as_str(), f.retry_after), (429, "rate_limited", Some(RETRY_AFTER)));
    }
}
