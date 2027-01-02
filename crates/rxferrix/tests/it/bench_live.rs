//! What live queries cost when many sessions ask for the same (ignored; run it in release mode):
//!
//! ```sh
//! scripts/bench.sh bench_live
//! ```
//!
//! In-process sync workers, each signed in as a user of its own (`BENCH_CLIENTS`, 500).
//!
//! * `bench_live_signed_in`: everyone watches the same `BENCH_QUERIES` (10) queries, which list 100 documents and only
//!   ask that someone is signed in. `BENCH_RATE` (20) commits a second change them all, for `BENCH_SECS` (3).
//! * `bench_live_reconnect`: everyone, connected already, subscribes to the same new query at once, as after a deploy:
//!   one that lists 100 documents, and one that also takes `BENCH_SLOW_MS` (20) of blocking work. Reported: until the last
//!   one is answered, the median of `BENCH_ROUNDS` (7).
//! * `bench_live_counts`: everyone watches the number of documents in 5 groups of `BENCH_ITEMS` (20000), while 4 writers
//!   edit a field of those documents that isn't in the index, for `BENCH_SECS` (3). `BENCH_ELSEWHERE=1`: they watch other
//!   groups, which nobody edits.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rxferrix::auth::AuthConfig;
use rxferrix::sync::protocol::{ClientMessage, QuerySetModification, ServerMessage};
use rxferrix::sync::worker::{self, Inbound};
use rxferrix::testing::TestApp;
use rxferrix::{App, FunctionRef};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::bench::{env, fns as bench_fns, report};

static EXECUTIONS: AtomicU64 = AtomicU64::new(0);

mod fns {
    use rxferrix::auth::SignedIn;
    use rxferrix::prelude::*;

    use crate::common::items::Item;

    /// `salt` only makes otherwise identical queries distinct.
    #[query]
    pub async fn live_members(ctx: &QueryCtx, _user: SignedIn, salt: u32) -> Result<usize> {
        let _ = salt;
        super::EXECUTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(ctx.db.query::<Item>().with_index(Item::by_group_score, |q| q.eq(Item::group, 0)).collect().await?.len())
    }

    #[query]
    pub async fn live_list(ctx: &QueryCtx, ms: u32, salt: u32) -> Result<usize> {
        let _ = salt;
        super::EXECUTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(ms.into()));
        Ok(ctx.db.query::<Item>().with_index(Item::by_group_score, |q| q.eq(Item::group, 0)).collect().await?.len())
    }

    #[query]
    pub async fn live_count(ctx: &QueryCtx, group: i64) -> Result<u64> {
        super::EXECUTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ctx.db.query::<Item>().with_index(Item::by_group_score, |q| q.eq(Item::group, group)).count().await
    }

    #[query]
    pub async fn live_ids(ctx: &QueryCtx) -> Result<Vec<Id<Item>>> {
        Ok(ctx.db.query::<Item>().collect().await?.into_iter().map(|item| item.id).collect())
    }

    #[mutation]
    pub async fn live_rename(ctx: &MutationCtx, id: Id<Item>, name: String) -> Result<()> {
        ctx.db.patch(id, json!({ "name": name })).await
    }
}

/// The clients: what they send, and (client, end ts, when) for each time one is answered or told of a change.
struct Clients {
    inputs: Vec<mpsc::Sender<Inbound>>,
    news: mpsc::UnboundedReceiver<(usize, u64, u64, Instant)>,
    query_set: u64,
}

impl Clients {
    async fn connect(app: &App, t: &TestApp, n: u64) -> Clients {
        let (tell, news) = mpsc::unbounded_channel();
        let mut clients = Clients { inputs: Vec::new(), news, query_set: 0 };
        for c in 0..n as usize {
            let user = t.create_user(&format!("live{c}@example.com"), None).await.unwrap();
            let token = app.auth().sign_in_as(app, user).await.unwrap().access_token;
            let (tx, mut rx) = worker::spawn(app.clone());
            let authenticate = ClientMessage::Authenticate { base_version: 0, token: Some(token) };
            tx.send(Inbound::Message(authenticate)).await.unwrap();
            clients.inputs.push(tx);
            let tell = tell.clone();
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    if let ServerMessage::Transition { end_version, .. } = msg {
                        let _ = tell.send((c, end_version.query_set, end_version.ts, Instant::now()));
                    }
                }
            });
        }
        for _ in 0..n {
            clients.news.recv().await.unwrap();
        }
        clients
    }

    /// Everyone subscribes to `queries` at once. Returns how long it took until the last one had the results.
    async fn subscribe(&mut self, queries: &[(String, Value)]) -> Duration {
        let first = self.query_set * 100;
        let add = |(i, (path, args)): (usize, &(String, Value))| QuerySetModification::Add {
            query_id: first + i as u64,
            udf_path: path.clone(),
            args: args.clone(),
            have: None,
        };
        let started = Instant::now();
        for input in &self.inputs {
            let modifications = queries.iter().enumerate().map(add).collect();
            let (base_version, new_version) = (self.query_set, self.query_set + 1);
            let message = ClientMessage::ModifyQuerySet { base_version, new_version, modifications };
            input.send(Inbound::Message(message)).await.unwrap();
        }
        self.query_set += 1;
        let mut answered = vec![false; self.inputs.len()];
        while answered.contains(&false) {
            let (c, query_set, ..) = self.news.recv().await.unwrap();
            answered[c] |= query_set == self.query_set;
        }
        started.elapsed()
    }
}

/// An app with `groups` groups of `items` items.
async fn app_with(groups: u64, items: u64) -> TestApp {
    let auth = AuthConfig::password().rate_limits(None);
    let t = TestApp::with_options(rxferrix::AppOptions { dev: false, auth, ..Default::default() }).await.unwrap();
    for group in 0..groups as i64 {
        for from in (0..items).step_by(500) {
            t.mutation::<bench_fns::bench_insert_many>((group, (items - from).min(500) as u32)).await.unwrap();
        }
    }
    t
}

/// Seconds of CPU this process has used (Linux only, else 0).
fn cpu() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let ticks = |i: usize| -> f64 {
        stat.rsplit(") ").next().and_then(|s| s.split(' ').nth(i)).and_then(|v| v.parse().ok()).unwrap_or(0.0)
    };
    (ticks(11) + ticks(12)) / 100.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_live_signed_in() {
    let (n, queries, rate, secs) =
        (env("BENCH_CLIENTS", 500), env("BENCH_QUERIES", 10), env("BENCH_RATE", 20), env("BENCH_SECS", 3));
    let t = app_with(1, 100).await;
    let app = t.app().clone();
    let mut clients = Clients::connect(&app, &t, n).await;
    let watched: Vec<_> = (0..queries).map(|q| (fns::live_members::path(), json!({ "salt": q }))).collect();
    let first = clients.subscribe(&watched).await;

    let (before, busy, started) = (EXECUTIONS.load(Ordering::Relaxed), cpu(), Instant::now());
    let mut commits = Vec::new();
    let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / rate as f64));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    for _ in 0..rate * secs {
        tick.tick().await;
        let ((), ts) = t.mutation_ts::<bench_fns::bench_insert>((0,)).await.unwrap();
        commits.push((ts, Instant::now()));
    }
    let last = commits.last().unwrap().0;
    let mut receipts = vec![Vec::new(); n as usize];
    let mut behind = n;
    while behind > 0 {
        let (c, _, ts, at) = clients.news.recv().await.unwrap();
        receipts[c].push((ts, at));
        behind -= u64::from(ts >= last);
    }
    println!(
        "[live signed in] {n} users x {queries} queries, first results in {first:.1?}; {:.1} runs per commit, {:.2} cores; {}",
        (EXECUTIONS.load(Ordering::Relaxed) - before) as f64 / commits.len() as f64,
        (cpu() - busy) / started.elapsed().as_secs_f64(),
        report("", &receipts, &commits),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_live_reconnect() {
    let (n, rounds) = (env("BENCH_CLIENTS", 500), env("BENCH_ROUNDS", 7));
    let t = app_with(1, 100).await;
    let mut clients = Clients::connect(t.app(), &t, n).await;
    for ms in [0, env("BENCH_SLOW_MS", 20)] {
        let before = EXECUTIONS.load(Ordering::Relaxed);
        let mut took = Vec::new();
        for round in 0..rounds {
            took.push(clients.subscribe(&[(fns::live_list::path(), json!({ "ms": ms, "salt": round }))]).await);
        }
        took.sort();
        println!(
            "[live reconnect] {n} sessions, a query of {ms} ms more: all answered in {:.2?} (at most {:.2?}), {:.0} runs",
            took[took.len() / 2],
            took[took.len() - 1],
            (EXECUTIONS.load(Ordering::Relaxed) - before) as f64 / rounds as f64,
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_live_counts() {
    const GROUPS: u64 = 5;
    let (n, items, secs) = (env("BENCH_CLIENTS", 500), env("BENCH_ITEMS", 20_000), env("BENCH_SECS", 3));
    let t = app_with(GROUPS, items).await;
    let app = t.app().clone();
    let first = if env("BENCH_ELSEWHERE", 0) == 0 { 0 } else { GROUPS };
    let ids = Arc::new(t.query::<fns::live_ids>(()).await.unwrap());
    let mut clients = Clients::connect(&app, &t, n).await;
    let watched: Vec<_> = (0..GROUPS).map(|g| (fns::live_count::path(), json!({ "group": g + first }))).collect();
    clients.subscribe(&watched).await;

    let (before, busy, started) = (EXECUTIONS.load(Ordering::Relaxed), cpu(), Instant::now());
    let until = started + Duration::from_secs(secs);
    let writers = (0..4usize).map(|w| {
        let (app, ids) = (app.clone(), ids.clone());
        tokio::spawn(async move {
            let mut edits = 0usize;
            while Instant::now() < until {
                let id = ids[(edits * 7919 + w * 25_013) % ids.len()];
                let args = json!({ "id": id, "name": format!("{w}-{edits}") });
                app.run_mutation(&fns::live_rename::path(), args, &Default::default()).await.unwrap();
                edits += 1;
            }
            edits
        })
    });
    let edits: usize = futures::future::join_all(writers).await.into_iter().map(|w| w.unwrap()).sum();
    let secs = started.elapsed().as_secs_f64();
    println!(
        "[live counts] {GROUPS} counts of {items}: {:.0} edits/s, {} runs, {:.2} cores, {:.1} us of CPU per edit",
        edits as f64 / secs,
        EXECUTIONS.load(Ordering::Relaxed) - before,
        (cpu() - busy) / secs,
        (cpu() - busy) * 1e6 / edits as f64,
    );
}
