//! Read-only followers (`rxferrix::ops::follow`; `serve` with them: `scripts/follow-e2e.ts`). The first test compares
//! every update a follower's subscriber gets with what the primary held at that ts, through lost connections and
//! restarts; others send mutations and actions through a follower, which the primary runs, and break the connection in
//! different ways. The benchmarks (`bench_follow_*`, ignored) run primary, follower and clients as separate processes
//! on separate cores:
//!
//! ```sh
//! scripts/bench.sh bench_follow
//! ```

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rxferrix::ops::follow::{self, Feed, FeedOptions, FollowOptions, NeedsCopy, Progress, Role, Timing, WrongKey};
use rxferrix::ops::tls::{self, Listen};
use rxferrix::testing::TestApp;
use rxferrix::{App, AppOptions, FunctionRef, Id};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::authkit::{self, Http, Ws};
use crate::replication::pitr::{Note, pitr_all, pitr_op};

pub(crate) mod fns {
    use rxferrix::prelude::*;

    use super::Note;

    /// `(id, n)` of every note, by an index.
    #[query]
    pub async fn follow_notes(ctx: &QueryCtx) -> Result<Vec<(Id<Note>, i64)>> {
        Ok(ctx.db.query::<Note>().collect().await?.into_iter().map(|d| (d.id, d.value.n)).collect())
    }

    #[query]
    pub async fn follow_owned(ctx: &QueryCtx, owner: i64) -> Result<usize> {
        Ok(ctx.db.query::<Note>().with_index(Note::by_owner, |q| q.eq(Note::owner, owner)).collect().await?.len())
    }

    /// Notes `n` for the caller; returns who that is. `n` < 0: writes, then fails.
    #[mutation]
    pub async fn follow_write(ctx: &MutationCtx, n: i64) -> Result<Option<String>> {
        ctx.db.insert(Note { owner: 9, body: String::new(), embedding: vec![0.0, 0.0, 1.0], n }).await?;
        match n {
            -1 => Err(UserError::new("negative", "no negative notes")
                .with_data(serde_json::json!({ "n": [n, 0.1] }))
                .into()),
            -2 => Err(rxferrix::Error::msg("a secret reason")),
            _ => Ok(ctx.auth.user_id().map(|id| id.to_string())),
        }
    }

    #[action]
    pub async fn follow_act(ctx: &ActionCtx, n: i64) -> Result<Option<String>> {
        ctx.run_mutation::<follow_write>((n,)).await
    }

    pub static STARTED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// Slow enough to lose the connection while it runs.
    #[mutation]
    pub async fn follow_slow_write(ctx: &MutationCtx, n: i64) -> Result<i64> {
        STARTED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        ctx.db.insert(Note { owner: 9, body: String::new(), embedding: vec![0.0, 0.0, 1.0], n }).await?;
        Ok(n)
    }
}

pub(crate) fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// An app that may have followers.
async fn primary() -> TestApp {
    TestApp::configured_with(rxferrix::RxFerrix::new(), |o| o.role = Role::Primary).await.unwrap()
}

pub(crate) async fn feed_at(t: &TestApp, addr: SocketAddr) -> Feed {
    Feed::start(t.app(), addr, FeedOptions::default()).await.unwrap()
}

/// A follower's data directory, with the primary's key.
pub(crate) fn follower_dir(t: &TestApp) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::copy(t.dir().join("auth_secret.key"), dir.path().join("auth_secret.key")).unwrap();
    dir
}

pub(crate) fn options(dir: &Path, primary: SocketAddr) -> FollowOptions {
    FollowOptions::new(follow::prepare_dir(dir).unwrap(), primary.to_string())
}

pub(crate) fn follower_app(dev: bool) -> AppOptions {
    AppOptions { dev, role: Role::Follower, fsync_commits: false, ..Default::default() }
}

pub(crate) struct Following {
    pub(crate) app: App,
    pub(crate) addr: SocketAddr,
    progress: Arc<Progress>,
    replay: tokio::task::JoinHandle<rxferrix::Result<()>>,
    server: tokio::task::JoinHandle<()>,
}

/// Start (or restart) a follower in `dir`.
async fn follower(dir: &Path, primary: SocketAddr) -> Following {
    follower_with(options(dir, primary), dir, true).await
}

async fn follower_with(options: FollowOptions, dir: &Path, dev: bool) -> Following {
    follower_opened(options, dir, follower_app(dev)).await
}

pub(crate) async fn follower_opened(options: FollowOptions, dir: &Path, app: AppOptions) -> Following {
    follow::copy_database(dir, &options).await.unwrap();
    let app = App::open(dir, app).await.unwrap();
    let progress = Arc::new(Progress::default());
    let following = follow::follow(app.clone(), options, progress.clone());
    let replay = tokio::spawn(async move { following.await.inspect_err(|e| eprintln!("stopped following: {e:#}")) });
    let server = tls::start(rxferrix::server::router(app.clone()), &Listen::Http(local())).await.unwrap();
    let addr = server.addr;
    let closing = app.clone();
    let server = tokio::spawn(async move { server.run_until(async move { closing.closed().await }).await.unwrap() });
    Following { app, addr, progress, replay, server }
}

impl Following {
    pub(crate) async fn reaches(&self, ts: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while self.app.db().write_log().latest() < ts {
            assert!(tokio::time::Instant::now() < deadline, "at {} of {ts}", self.app.db().write_log().latest());
            if self.replay.is_finished() {
                panic!("stopped following at {}", self.app.db().write_log().latest());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    pub(crate) async fn stop(self) {
        self.app.begin_close();
        self.replay.await.unwrap().unwrap();
        self.server.await.unwrap();
    }
}

type Seen = Vec<(u64, BTreeMap<u64, Value>)>;

/// Subscribe to `queries` at `addr`; returns, per Transition until the socket closes, its ts and every query's value.
async fn watch(
    addr: SocketAddr,
    queries: Vec<(String, Value)>,
) -> (tokio::task::JoinHandle<Seen>, Arc<std::sync::atomic::AtomicU64>) {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
    let connect = json!({ "type": "Connect", "sessionId": "watch", "connectionCount": 0, "lastCloseReason": null,
        "clientVersion": "0.1.0", "features": [] });
    let add: Vec<Value> = queries
        .iter()
        .enumerate()
        .map(|(i, (path, args))| json!({ "type": "Add", "queryId": i, "udfPath": path, "args": args }))
        .collect();
    let modify = json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": add });
    ws.send(Message::text(connect.to_string())).await.unwrap();
    ws.send(Message::text(modify.to_string())).await.unwrap();
    let at = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen_ts = at.clone();
    let (ready, first) = tokio::sync::oneshot::channel();
    let mut ready = Some(ready);
    let task = tokio::spawn(async move {
        let (mut seen, mut values) = (Seen::new(), BTreeMap::new());
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(text) = msg else { continue };
            let frame: Value = serde_json::from_str(text.as_str()).unwrap();
            assert_ne!(frame["type"], "FatalError", "{text}");
            if frame["type"] != "Transition" {
                continue;
            }
            for m in frame["modifications"].as_array().unwrap() {
                assert_eq!(m["type"], "QueryUpdated", "{m}");
                values.insert(m["queryId"].as_u64().unwrap(), m["value"].clone());
            }
            if frame["endVersion"]["querySet"] == 1 {
                let ts = frame["endVersion"]["ts"].as_u64().unwrap();
                seen.push((ts, values.clone()));
                seen_ts.store(ts, Ordering::SeqCst);
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
            }
        }
        seen
    });
    first.await.unwrap();
    (task, at)
}

/// Every update a follower's subscribers get is the state the primary had at that ts, for all their queries at once,
/// in order, up to the last commit; across a lost feed and a restart. The follower writes nothing of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_serve_the_primarys_states() {
    let t = primary().await;
    let mut rng = StdRng::seed_from_u64(11);
    let mut live: Vec<Id<Note>> = Vec::new();
    let queries = [
        (fns::follow_notes::path(), json!({})),
        (fns::follow_owned::path(), json!({ "owner": 1 })),
        (fns::follow_owned::path(), json!({ "owner": 2 })),
    ];
    // What each query answers on the primary, from this ts on. (One writer: nothing commits in between.)
    let mut history: BTreeMap<u64, BTreeMap<u64, Value>> = BTreeMap::new();
    let mut write = async |history: &mut BTreeMap<_, _>, n: i64| {
        for i in 0..n {
            let at = rng.random_range(0..live.len().max(1));
            let (owner, body) = (rng.random_range(0..4i64), format!("alpha {i}"));
            let (what, id) = match rng.random_range(0..10) {
                0..4 if !live.is_empty() => ("patch", Some(live[at])),
                4 | 5 if !live.is_empty() => ("delete", Some(live.swap_remove(at))),
                _ => ("insert", None),
            };
            let (id, ts) = t.mutation_ts::<pitr_op>((what.to_string(), id, owner, body, i)).await.unwrap();
            live.extend(id);
            let mut answers = BTreeMap::new();
            for (q, (path, args)) in queries.iter().enumerate() {
                let run = t.app().run_query(path, args.clone(), &rxferrix::Identity::default()).await;
                answers.insert(q as u64, run.result.unwrap());
            }
            history.insert(ts, answers);
        }
    };
    write(&mut history, 30).await;
    let feed = feed_at(&t, local()).await;
    let feed_addr = feed.addr;
    let dir = follower_dir(&t);
    let latest = || t.app().db().write_log().latest();

    let f = follower(dir.path(), feed_addr).await;
    let (first, _) = watch(f.addr, queries.to_vec()).await;
    write(&mut history, 150).await;
    f.reaches(latest()).await;
    // The feed goes away for a while, with commits meanwhile; the same journal continues it.
    feed.stop().await;
    write(&mut history, 40).await;
    assert!(f.app.db().write_log().latest() < latest());
    let feed = feed_at(&t, feed_addr).await;
    f.reaches(latest()).await;
    assert_eq!(f.progress.connections.load(Ordering::Relaxed), 2);

    // Reads, but no writes of its own (clients' go to the primary: `a_followers_clients_write_on_the_primary`).
    let client = reqwest::Client::new();
    let call = async |kind: &str, path: String| -> Value {
        let body = json!({ "path": path, "args": {} });
        client.post(format!("http://{}/api/{kind}", f.addr)).json(&body).send().await.unwrap().json().await.unwrap()
    };
    assert_eq!(call("query", fns::follow_notes::path()).await["value"], history.values().last().unwrap()[&0]);
    assert_eq!(f.app.db().write_log().latest(), latest());

    // A restart carries on from the follower's own database.
    f.app.begin_close();
    f.replay.await.unwrap().unwrap();
    f.server.await.unwrap();
    let mut seen = first.await.unwrap();
    drop(f.app);
    write(&mut history, 40).await;
    let f = follower(dir.path(), feed_addr).await;
    let (second, at) = watch(f.addr, queries.to_vec()).await;
    write(&mut history, 60).await;
    f.reaches(latest()).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while at.load(Ordering::SeqCst) < latest() {
        assert!(tokio::time::Instant::now() < deadline, "the subscriber never got the last commit");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(f.app.db().verify_indexes().await.unwrap(), Vec::<String>::new());
    let documents = |dir: &Path| -> Vec<(String, String, i64)> {
        let conn = rusqlite::Connection::open(dir.join("data.db")).unwrap();
        let mut stmt = conn.prepare("SELECT hex(id), json, ts FROM documents ORDER BY id").unwrap();
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        rows.map(|r| r.unwrap()).collect()
    };
    assert_eq!(documents(dir.path()), documents(t.dir()));
    assert_eq!(f.app.query::<pitr_all>(()).await.unwrap().len(), t.query::<pitr_all>(()).await.unwrap().len());
    f.app.begin_close();
    f.replay.await.unwrap().unwrap();
    f.server.await.unwrap();
    let second = second.await.unwrap();

    for seen in [&seen, &second] {
        assert!(seen.is_sorted_by_key(|(ts, _)| *ts));
        for (ts, values) in seen {
            let (_, expected) = history.range(..=ts).next_back().unwrap();
            assert_eq!(values, expected, "at ts {ts}");
        }
    }
    assert_eq!(second.last().unwrap().0, latest());
    seen.dedup_by_key(|(ts, _)| *ts);
    assert!(seen.len() > 20, "{} updates", seen.len());
    feed.stop().await;
}

/// The `n` of every note at the primary, in order.
async fn notes(t: &TestApp) -> Vec<i64> {
    let mut n: Vec<i64> = t.query::<fns::follow_notes>(()).await.unwrap().into_iter().map(|(_, n)| n).collect();
    n.sort();
    n
}

fn mutation(request_id: u64, path: String, args: Value) -> Value {
    json!({ "type": "Mutation", "requestId": request_id, "udfPath": path, "args": args })
}

/// Until the answer to `request_id`; returns it.
async fn answer(ws: &mut Ws, request_id: u64) -> Value {
    loop {
        let m = ws.recv_within(Duration::from_secs(20)).await.expect("no answer");
        if m["type"].as_str().unwrap().ends_with("Response") && m["requestId"] == request_id {
            return m;
        }
    }
}

/// Mutations and actions sent to a follower, by a signed-in client over a WebSocket and by others over HTTP: the
/// primary runs them once, as that client; the answers are the primary's own; and what they wrote is there to read on
/// the follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_followers_clients_write_on_the_primary() {
    let auth = rxferrix::auth::AuthConfig::password().rate_limits(None);
    let t = TestApp::with_options(AppOptions { auth, dev: false, role: Role::Primary, ..Default::default() })
        .await
        .unwrap();
    let user = t.create_user("ann@example.com", Some("correct horse battery")).await.unwrap().to_string();
    let primary_addr = t.serve().await.unwrap();
    let primary = Http::new(primary_addr);
    let token = authkit::token(&primary.sign_in("ann@example.com", "correct horse battery").await, "accessToken");
    let feed = feed_at(&t, local()).await;
    let dir = follower_dir(&t);
    let f = follower_with(options(dir.path(), feed.addr), dir.path(), false).await;
    let http = Http::new(f.addr);

    // Over a WebSocket, signed in: the answer, then an update at or past its ts that has the write.
    let mut ws = Ws::connect(f.addr).await;
    ws.send(json!({ "type": "Connect", "sessionId": "ann", "connectionCount": 1, "lastCloseReason": null })).await;
    ws.authenticate(Some(&token)).await;
    let (query, first) = ws.subscribe(&fns::follow_notes::path(), json!({})).await;
    assert_eq!(first, json!([]));
    let mut value = first;
    for n in 0..50 {
        ws.send(mutation(n, fns::follow_write::path(), json!({ "n": n }))).await;
        let (mut committed, mut at) = (None, 0);
        while committed.is_none_or(|ts| at < ts) {
            let m = ws.recv().await;
            match m["type"].as_str().unwrap() {
                "MutationResponse" => {
                    assert_eq!((&m["success"], &m["result"]), (&json!(true), &json!(user)), "{m}");
                    committed = m["ts"].as_u64();
                    assert!(f.app.db().write_log().latest() >= committed.unwrap());
                }
                "Transition" => {
                    at = m["endVersion"]["ts"].as_u64().unwrap();
                    value = Ws::value_of(&m, query).unwrap_or(value);
                }
                other => panic!("{other}: {m}"),
            }
        }
        assert_eq!(value.as_array().unwrap().len() as u64, n + 1);
        assert_eq!(committed.unwrap(), t.app().db().write_log().latest());
    }

    // The same request again gets the same answer, wherever it is sent, and doesn't run again.
    ws.send(mutation(7, fns::follow_write::path(), json!({ "n": 7 }))).await;
    let again = answer(&mut ws, 7).await;
    let mut direct = Ws::connect(primary_addr).await;
    direct.send(json!({ "type": "Connect", "sessionId": "ann", "connectionCount": 2, "lastCloseReason": null })).await;
    direct.authenticate(Some(&token)).await;
    direct.send(mutation(7, fns::follow_write::path(), json!({ "n": 7 }))).await;
    assert_eq!(answer(&mut direct, 7).await, again);
    assert_eq!(notes(&t).await, (0..50).collect::<Vec<_>>());

    // What a call wrote is there for the next request, whatever kind of call it was.
    let count = async |http: &Http| {
        let (_, all) = http.call("query", &fns::follow_notes::path(), json!({}), None).await;
        all["value"].as_array().unwrap().len()
    };
    for n in 50..150 {
        let (kind, path) =
            [("mutation", fns::follow_write::path()), ("action", fns::follow_act::path())][n % 2].clone();
        let (status, done) = http.call(kind, &path, json!({ "n": n }), Some(&token)).await;
        assert_eq!((status, &done["value"]), (200, &json!(user)), "{done}");
        assert_eq!(count(&http).await, n + 1);
    }

    // Every refusal is the primary's own: a function's error with its data, one that is not for clients, arguments
    // that don't decode, a function that isn't there, one that isn't public.
    for (path, args, code) in [
        (fns::follow_write::path(), json!({ "n": -1 }), 400),
        (fns::follow_write::path(), json!({ "n": -2 }), 500),
        (fns::follow_write::path(), json!({ "n": "x" }), 400),
        ("follow:nothing".into(), json!({}), 404),
        (pitr_op::path(), json!({}), 404),
    ] {
        for kind in ["mutation", "action"] {
            let here = http.call(kind, &path, args.clone(), None).await;
            assert_eq!(here, primary.call(kind, &path, args.clone(), None).await);
            assert!(!here.1.to_string().contains("secret"), "{}", here.1);
            if kind == "mutation" {
                assert_eq!(here.0, code, "{}", here.1);
            }
        }
    }
    assert_eq!(notes(&t).await.len(), 150);

    // The app's own code on the follower, which may call internal functions too: the same.
    f.app.mutation::<pitr_op>(("insert".to_string(), None, 9, "from a route".to_string(), 150)).await.unwrap();
    assert_eq!(f.app.query::<fns::follow_notes>(()).await.unwrap().len(), 151);
    assert_eq!(f.app.action::<fns::follow_act>((151,)).await.unwrap(), None);
    assert_eq!(f.app.query::<fns::follow_notes>(()).await.unwrap().len(), 152);
    let e = f.app.mutation::<fns::follow_write>((-1,)).await.unwrap_err();
    let e = rxferrix::UserError::of(&e).expect("the function's own error");
    assert_eq!((e.code.as_str(), &e.data), ("negative", &json!({ "n": [-1, 0.1] })));
    assert_eq!(notes(&t).await.len(), 152);
    f.app.begin_close();
    f.replay.await.unwrap().unwrap();
    feed.stop().await;
}

/// The connection to the primary is lost while calls run, and is gone for a while: a socket's mutation is answered
/// once it is back, having run once; a call without an idempotency key is answered at once if it may have run, and
/// waits for a while if it was never sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_through_a_follower_survive_a_lost_primary() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let feed_addr = feed.addr;
    let dir = follower_dir(&t);
    let f = follower(dir.path(), feed_addr).await;
    let mut ws = Ws::connect(f.addr).await;
    ws.send(mutation(0, fns::follow_slow_write::path(), json!({ "n": 0 }))).await;
    while fns::STARTED.load(Ordering::SeqCst) < 1 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let addr = f.addr;
    let unkeyed = async |n: i64| {
        let (_, e) = Http::new(addr).call("mutation", &fns::follow_write::path(), json!({ "n": n }), None).await;
        authkit::code_of(&e).to_string()
    };
    // (It waits for the slow one to let go of the writer.)
    let lost = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        feed.stop().await;
    };
    assert_eq!(tokio::join!(unkeyed(1), lost).0, "primary_lost");
    // Sent while the primary is away: the one that can wait does.
    ws.send(mutation(1, fns::follow_write::path(), json!({ "n": 2 }))).await;
    assert_eq!(unkeyed(3).await, "primary_unavailable");
    assert!(ws.recv_within(Duration::from_millis(1000)).await.is_none());
    assert_eq!(notes(&t).await, [0, 1], "both ended on the primary, without the connection");
    let back = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        feed_at(&t, feed_addr).await
    };
    let (sent, feed) = tokio::join!(unkeyed(4), back);
    assert_eq!(sent, "", "it waited");
    let slow = answer(&mut ws, 0).await;
    assert_eq!((&slow["success"], &slow["result"]), (&json!(true), &json!(0)), "{slow}");
    assert_eq!(fns::STARTED.load(Ordering::SeqCst), 1, "its answer was recorded: it did not run again");

    // Many at once, while the feed comes and goes: each is answered and runs once.
    let sockets = (0..8i64).map(|s| {
        tokio::spawn(async move {
            let mut ws = Ws::connect(addr).await;
            for n in 0..150u64 {
                ws.send(mutation(n, fns::follow_write::path(), json!({ "n": 1000 * (s + 1) + n as i64 }))).await;
            }
            let mut answered = std::collections::BTreeSet::new();
            while answered.len() < 150 {
                let m = ws.recv_within(Duration::from_secs(20)).await.expect("an answer is missing");
                if m["type"] == "MutationResponse" {
                    assert_eq!(m["success"], true, "{m}");
                    assert!(answered.insert(m["requestId"].as_u64().unwrap()), "answered twice: {m}");
                }
            }
        })
    });
    let sockets: Vec<_> = sockets.collect();
    let mut feed = Some(feed);
    while !sockets.iter().all(|s| s.is_finished()) {
        tokio::time::sleep(Duration::from_millis(15)).await;
        feed.take().unwrap().stop().await;
        feed = Some(feed_at(&t, feed_addr).await);
        // Time to connect again and get some of them through.
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    for s in sockets {
        s.await.unwrap();
    }
    let mut expected = vec![0, 1, 2, 4];
    expected.extend((0..8).flat_map(|s| (0..150).map(move |n| 1000 * (s + 1) + n)));
    assert_eq!(notes(&t).await, expected);
    f.reaches(t.app().db().write_log().latest()).await;
    f.app.begin_close();
    f.replay.await.unwrap().unwrap();
    feed.unwrap().stop().await;
}

/// A request whose client has gone away while it waited for the primary isn't sent any more: nobody would know that it
/// ran after all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_nobody_waits_for_isnt_sent_later() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let feed_addr = feed.addr;
    let dir = follower_dir(&t);
    let f = follower(dir.path(), feed_addr).await;
    t.mutation::<fns::follow_write>((0,)).await.unwrap();
    f.reaches(t.app().db().write_log().latest()).await;
    feed.stop().await;
    // (The follower knows by then.)
    tokio::time::sleep(Duration::from_millis(500)).await;
    let http = Http::new(f.addr);
    for (kind, path) in [("mutation", fns::follow_write::path()), ("action", fns::follow_act::path())] {
        let call = http.call(kind, &path, json!({ "n": 1 }), None);
        assert!(tokio::time::timeout(Duration::from_millis(300), call).await.is_err(), "it waits");
    }
    let waits =
        tokio::spawn(async move { http.call("mutation", &fns::follow_write::path(), json!({ "n": 2 }), None).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let feed = feed_at(&t, feed_addr).await;
    assert_eq!(waits.await.unwrap().0, 200);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(notes(&t).await, [0, 2]);
    f.stop().await;
    feed.stop().await;
}

/// The tables have other numbers in the follower's database, which is part of every id: only a new copy helps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_with_other_table_numbers_gets_a_new_copy() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let dir = follower_dir(&t);
    let options = options(dir.path(), feed.addr);
    follow::copy_database(dir.path(), &options).await.unwrap();
    let conn = rusqlite::Connection::open(dir.path().join("data.db")).unwrap();
    let name = <Note as rxferrix::schema::Table>::NAME;
    let other = "SELECT max(table_number) FROM _tables WHERE name != ?1";
    let other: i64 = conn.query_row(other, [name], |r| r.get(0)).unwrap();
    conn.execute("DELETE FROM _tables WHERE table_number = ?1", [other]).unwrap();
    conn.execute("DELETE FROM _indexes WHERE table_number = ?1", [other]).unwrap();
    conn.execute("UPDATE _tables SET table_number = ?1 WHERE name = ?2", rusqlite::params![other, name]).unwrap();
    drop(conn);
    let app = App::open(dir.path(), follower_app(true)).await.unwrap();
    let following = tokio::spawn(follow::follow(app, options, Default::default()));
    t.mutation::<fns::follow_write>((1,)).await.unwrap();
    let e = tokio::time::timeout(Duration::from_secs(20), following).await.unwrap().unwrap().unwrap_err();
    assert!(e.downcast_ref::<NeedsCopy>().is_some_and(|e| e.0.contains("table number")), "{e:#}");
    feed.stop().await;
}

/// A follower the primary can't continue is told so: one whose commits are not the primary's, and one that has
/// commits the primary doesn't (a primary restored to an earlier point looks like both).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_of_another_history_is_refused() {
    let (a, b) = (primary().await, primary().await);
    std::fs::copy(a.dir().join("auth_secret.key"), b.dir().join("auth_secret.key")).unwrap();
    let b = b.restart().await.unwrap();
    let write = async |t: &TestApp, to: u64| {
        while t.app().db().write_log().latest() < to {
            t.mutation::<pitr_op>(("insert".to_string(), None, 1, String::new(), 0)).await.unwrap();
        }
    };
    let start = a.app().db().write_log().latest().max(b.app().db().write_log().latest());
    let (feed_a, feed_b) = (feed_at(&a, local()).await, feed_at(&b, local()).await);
    write(&a, start + 20).await;
    for (at, why) in
        [(start + 5, "no longer has"), (start + 20, "is another one here"), (start + 40, "is another one here")]
    {
        write(&b, at).await;
        // (Someone else's follower, so that `b` keeps the journal.)
        let other = follower_dir(&b);
        follow::copy_database(other.path(), &options(other.path(), feed_b.addr)).await.unwrap();
        let dir = follower_dir(&a);
        let mut options = options(dir.path(), feed_a.addr);
        follow::copy_database(dir.path(), &options).await.unwrap();
        options.primary = feed_b.addr.to_string();
        let app = App::open(dir.path(), follower_app(true)).await.unwrap();
        let e = follow::follow(app, options, Default::default()).await.unwrap_err();
        // At `start + 40`, `b` still has the commit it had at `start + 20`, where the second follower's copy began.
        assert!(e.downcast_ref::<NeedsCopy>().is_some_and(|e| e.0.contains(why)), "at {at}: {e:#}");
    }
}

/// Whoever can reach the port may open connections and say nothing: that doesn't keep a follower out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strangers_who_hold_connections_keep_nobody_out() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let mut strangers = Vec::new();
    for _ in 0..600 {
        strangers.push(tokio::net::TcpStream::connect(feed.addr).await.unwrap());
    }
    let dir = follower_dir(&t);
    let f = tokio::time::timeout(Duration::from_secs(4), follower(dir.path(), feed.addr)).await.expect("it gets in");
    t.mutation::<pitr_op>(("insert".to_string(), None, 1, String::new(), 0)).await.unwrap();
    f.reaches(t.app().db().write_log().latest()).await;
    drop(strangers);
    f.stop().await;
}

/// The primary restarts, with commits before its followers are back: they carry on where they were, without a new copy.
/// Also one that only had its copy, and had never got a commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_outlast_a_restart_of_the_primary() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let feed_addr = feed.addr;
    let (one, two) = (follower_dir(&t), follower_dir(&t));
    let f = follower(one.path(), feed_addr).await;
    t.mutation::<fns::follow_write>((1,)).await.unwrap();
    f.reaches(t.app().db().write_log().latest()).await;
    follow::copy_database(two.path(), &options(two.path(), feed_addr)).await.unwrap();
    feed.stop().await;
    let t = t.restart().await.unwrap();
    for n in 2..30 {
        t.mutation::<fns::follow_write>((n,)).await.unwrap();
    }
    // Long enough for the journal to be released, if nobody were waited for.
    let feed = feed_at(&t, feed_addr).await;
    f.reaches(t.app().db().write_log().latest()).await;
    let t = {
        feed.stop().await;
        t.restart().await.unwrap()
    };
    t.mutation::<fns::follow_write>((30,)).await.unwrap();
    let feed = feed_at(&t, feed_addr).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let g = follower(two.path(), feed_addr).await;
    let latest = t.app().db().write_log().latest();
    for f in [&f, &g] {
        f.reaches(latest).await;
        assert_eq!(
            f.app.query::<fns::follow_notes>(()).await.unwrap(),
            t.query::<fns::follow_notes>(()).await.unwrap()
        );
    }
    // A copy another version of the app made is replaced.
    f.stop().await;
    let marker = one.path().join(follow::MARKER);
    let made = std::fs::read_to_string(&marker).unwrap();
    assert!(made.contains(env!("CARGO_PKG_VERSION")), "{made}");
    std::fs::write(&marker, made.replace(env!("CARGO_PKG_VERSION"), "0.0.1")).unwrap();
    let modified = || std::fs::metadata(one.path().join("data.db")).unwrap().created().unwrap();
    let old = modified();
    let f = follower(one.path(), feed_addr).await;
    assert_ne!(modified(), old);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), made);
    f.reaches(latest).await;
    // Served by itself again, it has no followers to keep a journal for.
    f.stop().await;
    g.stop().await;
    feed.stop().await;
    let alone = AppOptions { fsync_commits: false, ..Default::default() };
    let t = t.restart_with(alone.clone()).await.unwrap();
    t.mutation::<fns::follow_write>((31,)).await.unwrap();
    assert_eq!(journal_rows(t.dir()), 0);
    // And back: what was committed meanwhile isn't journaled, so the follower needs a copy.
    let t = t.restart_with(AppOptions { role: Role::Primary, ..alone }).await.unwrap();
    let feed = feed_at(&t, local()).await;
    let app = App::open(one.path(), follower_app(true)).await.unwrap();
    let e = follow::follow(app, options(one.path(), feed.addr), Default::default()).await.unwrap_err();
    assert!(e.is::<NeedsCopy>(), "{e:#}");
}

/// The connection is lost again and again while a follower catches up, in the middle of a batch too: it goes on after
/// that batch, and applies every commit once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_catches_up_over_a_bad_connection() {
    let t = primary().await;
    let mut feed = feed_at(&t, local()).await;
    let feed_addr = feed.addr;
    let dir = follower_dir(&t);
    follow::copy_database(dir.path(), &options(dir.path(), feed_addr)).await.unwrap();
    let write = async |from: i64| {
        futures::stream::iter(from..from + 4000)
            .for_each_concurrent(200, async |n| drop(t.mutation::<fns::follow_write>((n,)).await.unwrap()))
            .await
    };
    write(0).await;
    let f = follower(dir.path(), feed_addr).await;
    let latest = || t.app().db().write_log().latest();
    for round in 1..=2 {
        while f.app.db().write_log().latest() < latest() {
            assert!(!f.replay.is_finished(), "stopped following");
            tokio::time::sleep(Duration::from_millis(100)).await;
            feed.stop().await;
            feed = feed_at(&t, feed_addr).await;
        }
        write(round * 4000).await;
    }
    f.reaches(latest()).await;
    assert_eq!(f.progress.commits.load(Ordering::Relaxed), 12_000);
    f.stop().await;
}

fn journal_rows(dir: &Path) -> i64 {
    let conn = rusqlite::Connection::open(dir.join("data.db")).unwrap();
    conn.query_row("SELECT COUNT(*) FROM _journal", [], |r| r.get(0)).unwrap()
}

/// The journal doesn't grow without end for a follower that is gone, or too far behind; that one needs a new copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_absent_follower_is_given_up() {
    let away = FeedOptions { grace: Duration::from_secs(3), ..Default::default() };
    let behind = FeedOptions { max_pending: 20_000, ..Default::default() };
    for feed_options in [away, behind] {
        let t = primary().await;
        let feed = Feed::start(t.app(), local(), feed_options).await.unwrap();
        let dir = follower_dir(&t);
        let f = follower(dir.path(), feed.addr).await;
        t.mutation::<fns::follow_write>((1,)).await.unwrap();
        f.reaches(t.app().db().write_log().latest()).await;
        f.stop().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut n = 0;
        while !feed.followers().is_empty() {
            assert!(tokio::time::Instant::now() < deadline, "{n} commits, and it is still waited for");
            n += 1;
            t.mutation::<fns::follow_write>((n,)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(journal_rows(t.dir()) < 50, "{} rows of {n} commits", journal_rows(t.dir()));
        let app = App::open(dir.path(), follower_app(true)).await.unwrap();
        let e = follow::follow(app.clone(), options(dir.path(), feed.addr), Default::default()).await.unwrap_err();
        assert!(e.is::<NeedsCopy>(), "{e:#}");
        // It closed, for its clients to go elsewhere. A new copy, and it is a follower again.
        app.closed().await;
        drop(app);
        follow::discard_copy(dir.path()).unwrap();
        let f = follower(dir.path(), feed.addr).await;
        t.mutation::<fns::follow_write>((-3,)).await.unwrap();
        f.reaches(t.app().db().write_log().latest()).await;
        assert_eq!(
            f.app.query::<fns::follow_notes>(()).await.unwrap(),
            t.query::<fns::follow_notes>(()).await.unwrap()
        );
        f.stop().await;
    }
}

/// Forwards connections to `to` until it is stalled: then it moves nothing, and closes nothing.
async fn proxy(to: SocketAddr) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stalled, is_stalled) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        loop {
            let (from, _) = listener.accept().await.unwrap();
            let is_stalled = is_stalled.clone();
            tokio::spawn(async move {
                let to = tokio::net::TcpStream::connect(to).await.unwrap();
                let ((mut a_read, mut a_write), (mut b_read, mut b_write)) = (from.into_split(), to.into_split());
                let pump = async |read: &mut tokio::net::tcp::OwnedReadHalf,
                                  write: &mut tokio::net::tcp::OwnedWriteHalf| {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let (mut buf, mut is_stalled) = (vec![0; 16 << 10], is_stalled.clone());
                    loop {
                        let Ok(n @ 1..) = read.read(&mut buf).await else { return };
                        // What was under way when the network failed is lost, with all that follows.
                        if *is_stalled.borrow_and_update() {
                            std::future::pending::<()>().await;
                        }
                        if write.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::select! {
                    () = pump(&mut a_read, &mut b_write) => {}
                    () = pump(&mut b_read, &mut a_write) => {}
                }
            });
        }
    });
    (addr, stalled)
}

/// The network between the two servers fails without a word: both notice, `/api/health` says so, a call is answered, and
/// once it works again the follower catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_connection_is_noticed() {
    let timing = Timing {
        heartbeat: Duration::from_millis(100),
        silence: Duration::from_secs(1),
        connect: Duration::from_secs(1),
    };
    let t = primary().await;
    let feed = Feed::start(t.app(), local(), FeedOptions { timing, ..Default::default() }).await.unwrap();
    let (via, stalled) = proxy(feed.addr).await;
    let dir = follower_dir(&t);
    let stale_after = Some(Duration::from_secs(2));
    let f = follower_with(FollowOptions { timing, stale_after, ..options(dir.path(), via) }, dir.path(), true).await;
    let http = Http::new(f.addr);
    let health = async |expected: u16| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let (status, body) = http.get("/api/health", None).await;
            if status == expected {
                return body;
            }
            assert!(tokio::time::Instant::now() < deadline, "{status}: {body}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    health(200).await;
    // Quiet for longer than `silence`: the heartbeats keep the connections.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(f.progress.connections.load(Ordering::Relaxed), 1);

    stalled.send_replace(true);
    let started = tokio::time::Instant::now();
    let (_, e) = http.call("mutation", &fns::follow_write::path(), json!({ "n": 1 }), None).await;
    assert_eq!(authkit::code_of(&e), "primary_lost");
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    assert_eq!(health(503).await["status"], "stale");
    t.mutation::<fns::follow_write>((2,)).await.unwrap();
    // It still answers what it has.
    assert_eq!(f.app.query::<fns::follow_notes>(()).await.unwrap().len(), 0);
    stalled.send_replace(false);
    f.reaches(t.app().db().write_log().latest()).await;
    health(200).await;
    // Calls have a connection of their own, which comes back with this one.
    let started = tokio::time::Instant::now();
    loop {
        let (status, e) = http.call("mutation", &fns::follow_write::path(), json!({ "n": 3 }), None).await;
        if status == 200 {
            break;
        }
        assert_eq!(authkit::code_of(&e), "primary_unavailable");
        assert!(started.elapsed() < Duration::from_secs(2), "calls still fail");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(notes(&t).await, [2, 3], "the call in the dead connection never arrived");
    f.stop().await;
}

/// Without the primary's key there is nothing to get, and a follower with another key doesn't go on trying.
#[tokio::test]
async fn a_follower_needs_the_primarys_key() {
    let t = primary().await;
    let feed = feed_at(&t, local()).await;
    let dir = tempfile::tempdir().unwrap();
    assert!(follow::prepare_dir(dir.path()).unwrap_err().to_string().contains("auth_secret.key"));
    drop(App::open(dir.path(), AppOptions::default()).await.unwrap());
    // A database of its own is never replaced, nor thrown away.
    assert!(follow::prepare_dir(dir.path()).unwrap_err().to_string().contains("a follower would replace it"));
    assert!(follow::discard_copy(dir.path()).is_err());
    assert!(dir.path().join("data.db").exists());
    std::fs::remove_file(dir.path().join("data.db")).unwrap();
    let e = follow::copy_database(dir.path(), &options(dir.path(), feed.addr)).await.unwrap_err();
    assert!(e.is::<WrongKey>(), "{e:#}");
    assert!(!dir.path().join("data.db").exists());

    // Speaking the protocol without TLS: the connection ends, with nothing said but that (a TLS alert).
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(feed.addr).await.unwrap();
    let hello = br#"{"follower":"x","build":"x","wants":"Copy"}"#;
    stream.write_all(&(hello.len() as u32).to_be_bytes()).await.unwrap();
    stream.write_all(hello).await.unwrap();
    let mut said = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut said)).await.unwrap();
    assert!(said.len() < 10, "{said:?}");
    assert_eq!(feed.followers(), []);
}

/// What an administrator changes on the primary applies on its followers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settings_reach_followers() {
    let auth = rxferrix::auth::AuthConfig::password().rate_limits(None);
    let t = TestApp::with_options(AppOptions { auth, role: Role::Primary, ..Default::default() }).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    t.app().auth().create_admin(t.app(), "admin@example.com", "admin password".into()).await.unwrap();
    let admin = authkit::token(&http.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let feed = feed_at(&t, local()).await;
    let dir = follower_dir(&t);
    let f = follower_with(options(dir.path(), feed.addr), dir.path(), false).await;
    let allowed = async || {
        let get = reqwest::Client::new().get(format!("http://{}/api/health", f.addr));
        let res = get.header("Origin", "https://app.example.com").send().await.unwrap();
        res.headers().get("access-control-allow-origin").is_some_and(|v| v == "https://app.example.com")
    };
    for origins in [json!(["https://app.example.com"]), json!(["https://other.example.com"])] {
        let expected = origins[0] == "https://app.example.com";
        http.ok("action", "_system/settings:update", json!({ "corsOrigins": origins }), &admin).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while allowed().await != expected {
            assert!(tokio::time::Instant::now() < deadline, "{origins} never applied");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    f.stop().await;
}

// ---------------------------------------------------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------------------------------------------------

mod bench {
    //! The primary is this process; the follower and the clients are children running [`bench_follow_child`]. Each is
    //! pinned to its own CPUs (`taskset`), so the follower brings its own, as a second machine would.
    //! `BENCH_PRIMARY_CPUS`, `BENCH_FOLLOWER_CPUS`, `BENCH_CLIENT_CPUS`: lists for `taskset -c`.

    use std::io::{BufRead, Write};
    use std::process::{Child, Command, Stdio};
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    use rxferrix::Identity;

    use super::*;
    use crate::bench::{env, fns as bench_fns, percentile};

    fn now_us() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
    }

    fn cpus(who: &str) -> String {
        let default = match who {
            "PRIMARY" => "4-6,16-18",
            "FOLLOWER" => "7-9,19-21",
            _ => "0-3,10-15,22,23",
        };
        std::env::var(format!("BENCH_{who}_CPUS")).unwrap_or_else(|_| default.into())
    }

    /// Pin this process, before it starts any thread that matters.
    fn pinned_runtime(cpus: &str) -> tokio::runtime::Runtime {
        let pid = std::process::id().to_string();
        assert!(Command::new("taskset").args(["-acp", cpus, &pid]).stdout(Stdio::null()).status().unwrap().success());
        let threads = std::thread::available_parallelism().unwrap().get();
        tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build().unwrap()
    }

    /// A child process in a role, and the lines it prints.
    struct Process(Child, std::io::Lines<std::io::BufReader<std::process::ChildStdout>>);

    impl Process {
        fn start(role: &str, vars: &[(&str, String)]) -> Process {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["follow::bench::bench_follow_child", "--exact", "--ignored", "--nocapture"])
                .env("BENCH_ROLE", role)
                .envs(vars.iter().map(|(k, v)| (*k, v)))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
            Process(child, lines)
        }

        /// The next line it says to this process.
        fn says(&mut self) -> String {
            loop {
                let line = self.1.next().expect("the child ended").unwrap();
                if let Some((_, said)) = line.split_once("SAY ") {
                    return said.to_string();
                }
            }
        }

        fn tell(&mut self, line: &str) {
            writeln!(self.0.stdin.as_mut().unwrap(), "{line}").unwrap();
        }
    }

    impl Drop for Process {
        fn drop(&mut self) {
            // It removes its files before it ends.
            for _ in 0..500 {
                if self.0.try_wait().is_ok_and(|s| s.is_some()) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn follower_process(t: &TestApp, feed: &Feed) -> Process {
        let key = t.dir().join("auth_secret.key").display().to_string();
        Process::start("follower", &[("BENCH_FEED", feed.addr.to_string()), ("BENCH_KEY", key)])
    }

    fn cpu_of(pid: u32) -> f64 {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        let fields: Vec<&str> = stat.rsplit(')').next().unwrap().split_whitespace().collect();
        (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
    }

    #[test]
    #[ignore = "a process of the benchmarks below"]
    fn bench_follow_child() {
        let Ok(role) = std::env::var("BENCH_ROLE") else { return };
        let told = || std::io::stdin().lines().next().unwrap().unwrap();
        match role.as_str() {
            "follower" => {
                let primary: SocketAddr = std::env::var("BENCH_FEED").unwrap().parse().unwrap();
                pinned_runtime(&cpus("FOLLOWER")).block_on(async {
                    let dir = tempfile::tempdir().unwrap();
                    std::fs::copy(std::env::var("BENCH_KEY").unwrap(), dir.path().join("auth_secret.key")).unwrap();
                    let options = options(dir.path(), primary);
                    follow::copy_database(dir.path(), &options).await.unwrap();
                    let app = App::open(dir.path(), follower_app(false)).await.unwrap();
                    let progress = Arc::new(Progress::default());
                    let mut replay = tokio::spawn(follow::follow(app.clone(), options, progress.clone()));
                    let router = rxferrix::server::router(app.clone());
                    let server = tls::start(router, &Listen::Http(local())).await.unwrap();
                    println!("SAY {}", server.addr);
                    let done = tokio::task::spawn_blocking(told);
                    tokio::select! {
                        r = &mut replay => panic!("stopped following: {r:?}"),
                        _ = done => {}
                    }
                    let (commits, batches) =
                        (progress.commits.load(Ordering::Relaxed), progress.batches.load(Ordering::Relaxed));
                    println!("SAY {:.1} commits per transaction", commits as f64 / batches.max(1) as f64);
                    // `dir` is removed when the process is told to end; the parent kills it otherwise.
                    app.begin_close();
                    let _ = replay.await;
                });
            }
            // `BENCH_FOLLOWERS` followers that acknowledge every commit and replay none.
            "receivers" => {
                let primary: SocketAddr = std::env::var("BENCH_FEED").unwrap().parse().unwrap();
                pinned_runtime(&cpus("CLIENT")).block_on(async {
                    let mut running = Vec::new();
                    for _ in 0..env("BENCH_FOLLOWERS", 1) {
                        let dir = tempfile::tempdir().unwrap();
                        std::fs::copy(std::env::var("BENCH_KEY").unwrap(), dir.path().join("auth_secret.key")).unwrap();
                        let options =
                            FollowOptions { discard: true, stale_after: None, ..options(dir.path(), primary) };
                        follow::copy_database(dir.path(), &options).await.unwrap();
                        let app = App::open(dir.path(), follower_app(false)).await.unwrap();
                        let progress = Arc::new(Progress::default());
                        tokio::spawn(follow::follow(app.clone(), options, progress.clone()));
                        while progress.connections.load(Ordering::Relaxed) == 0 {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        running.push((app, dir));
                    }
                    println!("SAY ready");
                    tokio::task::spawn_blocking(told).await.unwrap();
                    running.iter().for_each(|(app, _)| app.begin_close());
                });
            }
            "clients" => {
                // `BENCH_TARGETS`: `name=addr*sockets,...`
                let targets = std::env::var("BENCH_TARGETS").unwrap();
                let queries: Vec<Value> = (0..env("BENCH_QUERIES", 50))
                    .map(|q| {
                        json!({ "type": "Add", "queryId": q, "udfPath": bench_fns::bench_group::path(),
                            "args": { "group": 0, "salt": q } })
                    })
                    .collect();
                pinned_runtime(&cpus("CLIENT")).block_on(async {
                    let mut groups = Vec::new();
                    for target in targets.split(',') {
                        let (name, rest) = target.split_once('=').unwrap();
                        let (addr, n) = rest.split_once('*').unwrap();
                        let sockets = futures::stream::iter(0..n.parse::<usize>().unwrap())
                            .map(|_| connect(addr.to_string(), &queries))
                            .buffered(64)
                            .collect::<Vec<_>>()
                            .await;
                        groups.push((name.to_string(), sockets));
                    }
                    println!("SAY ready");
                    let line = tokio::task::spawn_blocking(told).await.unwrap();
                    let commits: Vec<(u64, u64)> = serde_json::from_str(&line).unwrap();
                    let last = commits.last().unwrap().0;
                    let deadline = Instant::now() + Duration::from_secs(20);
                    let behind = |at: &std::sync::atomic::AtomicU64| at.load(Ordering::Relaxed) < last;
                    while Instant::now() < deadline && groups.iter().any(|(_, s)| s.iter().any(|(_, at)| behind(at))) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    for (name, sockets) in groups {
                        let (n, mut updates, mut missing) = (sockets.len(), 0, 0);
                        let mut latencies = Vec::new();
                        for (receipts, _) in sockets {
                            let receipts = receipts.lock().unwrap();
                            updates += receipts.len();
                            for (ts, committed) in &commits {
                                match receipts.get(receipts.partition_point(|(t, _)| t < ts)) {
                                    Some((_, at)) => {
                                        latencies.push(Duration::from_micros(at.saturating_sub(*committed)))
                                    }
                                    None => missing += 1,
                                }
                            }
                        }
                        latencies.sort();
                        println!(
                            "SAY {name}: {n} sockets, commit to client p50 {:.1?} p99 {:.1?} max {:.1?}; {:.0} of {} \
                             commits got an update of their own{}",
                            percentile(&latencies, 0.5),
                            percentile(&latencies, 0.99),
                            percentile(&latencies, 1.0),
                            updates as f64 / n as f64,
                            commits.len(),
                            if missing > 0 { format!("; {missing} never arrived") } else { String::new() }
                        );
                    }
                    println!("SAY end");
                });
            }
            "callers" => {
                // Each socket sends a mutation, waits until a client would resolve it (its answer, and an update at or
                // past its ts), and sends the next.
                let addr = std::env::var("BENCH_ADDR").unwrap();
                let callers: usize = std::env::var("BENCH_CALLERS").unwrap().parse().unwrap();
                let secs = env("BENCH_SECS", 4);
                pinned_runtime(&cpus("CLIENT")).block_on(async {
                    let sockets = futures::stream::iter(0..callers)
                        .map(|_| authkit::Ws::connect(addr.parse().unwrap()))
                        .buffered(64)
                        .collect::<Vec<_>>()
                        .await;
                    let started = Instant::now();
                    // Not counted before: the first calls find everything cold.
                    let (from, stop) = (started + Duration::from_millis(500), started + Duration::from_secs(secs));
                    let calls: Vec<_> = sockets
                        .into_iter()
                        .map(|mut ws| {
                            tokio::spawn(async move {
                                let mut took = Vec::new();
                                for id in 0.. {
                                    let sent = Instant::now();
                                    if sent >= stop {
                                        break;
                                    }
                                    ws.send(mutation(id, bench_fns::bench_insert::path(), json!({ "group": 1 }))).await;
                                    let (mut committed, mut at) = (None, 0);
                                    while committed.is_none_or(|ts| at < ts) {
                                        let m = ws.recv().await;
                                        match m["type"].as_str() {
                                            Some("MutationResponse") => {
                                                committed = Some(m["ts"].as_u64().unwrap_or_else(|| panic!("{m}")))
                                            }
                                            Some("Transition") => at = m["endVersion"]["ts"].as_u64().unwrap(),
                                            _ => panic!("{m}"),
                                        }
                                    }
                                    if sent >= from {
                                        took.push(sent.elapsed());
                                    }
                                }
                                took
                            })
                        })
                        .collect();
                    let mut took: Vec<Duration> = Vec::new();
                    for c in calls {
                        took.extend(c.await.unwrap());
                    }
                    took.sort();
                    println!(
                        "SAY {:.0} mutations/s, each p50 {:.2?} p99 {:.2?}",
                        took.len() as f64 / (secs as f64 - 0.5),
                        percentile(&took, 0.5),
                        percentile(&took, 0.99)
                    );
                });
            }
            other => panic!("role {other}"),
        }
    }

    /// Every Transition's ts and when it came (µs since the epoch), and the last ts.
    type Receipts = (Arc<std::sync::Mutex<Vec<(u64, u64)>>>, Arc<std::sync::atomic::AtomicU64>);

    /// A socket watching `queries`, once it has their first results.
    async fn connect(addr: String, queries: &[Value]) -> Receipts {
        #[derive(serde::Deserialize)]
        struct Frame {
            #[serde(rename = "type")]
            kind: String,
            #[serde(rename = "endVersion")]
            end: Option<End>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct End {
            query_set: u64,
            ts: u64,
        }
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
        let connect = json!({ "type": "Connect", "sessionId": "bench", "connectionCount": 0, "lastCloseReason": null,
            "clientVersion": "0.1.0", "features": [] });
        let modify = json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": queries });
        ws.send(Message::text(connect.to_string())).await.unwrap();
        ws.send(Message::text(modify.to_string())).await.unwrap();
        let out: Receipts = Default::default();
        let (receipts, at) = out.clone();
        let (ready, first) = tokio::sync::oneshot::channel();
        let mut ready = Some(ready);
        tokio::spawn(async move {
            while let Some(Ok(msg)) = ws.next().await {
                let Message::Text(text) = msg else { continue };
                let frame: Frame = serde_json::from_str(text.as_str()).unwrap();
                assert_ne!(frame.kind, "FatalError", "{text}");
                let Some(end) = frame.end.filter(|e| e.query_set == 1) else { continue };
                receipts.lock().unwrap().push((end.ts, now_us()));
                at.store(end.ts, Ordering::Relaxed);
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
            }
        });
        first.await.unwrap();
        out
    }

    /// `BENCH_CONNS` (4000) sockets watch `BENCH_QUERIES` (50) queries that every commit changes, at `BENCH_RATE` (50)
    /// commits per second for `BENCH_SECS` (4): all on the primary, half on a follower, all on the follower.
    #[test]
    #[ignore = "benchmark; run with --release --ignored --nocapture"]
    fn bench_follow_fanout() {
        let (conns, rate, secs) = (env("BENCH_CONNS", 4000), env("BENCH_RATE", 50), env("BENCH_SECS", 4));
        let runtime = pinned_runtime(&cpus("PRIMARY"));
        println!("{conns} sockets x {} queries, {rate} commits/s", env("BENCH_QUERIES", 50));
        for on_follower in [0, conns / 2, conns] {
            runtime.block_on(async {
                let options = AppOptions { role: Role::Primary, max_sockets_per_ip: Some(0), ..Default::default() };
                let t = TestApp::with_options(options).await.unwrap();
                let addr = t.serve().await.unwrap();
                let feed = feed_at(&t, local()).await;
                let mut follower = (on_follower > 0).then(|| follower_process(&t, &feed));
                let mut targets = Vec::new();
                if on_follower < conns {
                    targets.push(format!("primary={addr}*{}", conns - on_follower));
                }
                if let Some(f) = &mut follower {
                    targets.push(format!("follower={}*{on_follower}", f.says()));
                }
                let mut clients = Process::start("clients", &[("BENCH_TARGETS", targets.join(","))]);
                assert_eq!(clients.says(), "ready");
                let pids: Vec<(&str, u32)> = [("primary", std::process::id())]
                    .into_iter()
                    .chain(follower.as_ref().map(|f| ("follower", f.0.id())))
                    .chain([("clients", clients.0.id())])
                    .collect();
                let before: Vec<f64> = pids.iter().map(|(_, pid)| cpu_of(*pid)).collect();
                let started = Instant::now();
                let mut commits: Vec<(u64, u64)> = Vec::new();
                let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / rate as f64));
                for _ in 0..rate * secs {
                    tick.tick().await;
                    let ((), ts) = t.mutation_ts::<bench_fns::bench_insert>((0,)).await.unwrap();
                    commits.push((ts, now_us()));
                }
                let took = started.elapsed().as_secs_f64();
                let used: Vec<String> = std::iter::zip(&pids, before)
                    .map(|((who, pid), before)| format!("{who} {:.1}", (cpu_of(*pid) - before) / took))
                    .collect();
                println!(
                    "-- {} on the primary, {on_follower} on a follower; cores used: {}",
                    conns - on_follower,
                    used.join(", ")
                );
                clients.tell(&serde_json::to_string(&commits).unwrap());
                loop {
                    match clients.says().as_str() {
                        "end" => break,
                        line => println!("   {line}"),
                    }
                }
                if let Some(f) = &mut follower {
                    f.tell("stop");
                    println!("   follower: {}", f.says());
                }
                drop(follower);
                feed.stop().await;
            });
        }
    }

    /// `BENCH_WRITERS` (1024) tasks insert without a pause for `BENCH_SECS` (4), without and with a follower: what it
    /// costs the primary, and how far behind the follower is.
    #[test]
    #[ignore = "benchmark; run with --release --ignored --nocapture"]
    fn bench_follow_writes() {
        let runtime = pinned_runtime(&cpus("PRIMARY"));
        for following in [false, true, false, true] {
            runtime.block_on(async {
                // (Without a follower: as a server that has none, without a journal.)
                let role = if following { Role::Primary } else { Role::Alone };
                let t = TestApp::with_options(AppOptions { role, ..Default::default() }).await.unwrap();
                let feed = if following { Some(feed_at(&t, local()).await) } else { None };
                let mut follower = feed.as_ref().map(|feed| follower_process(&t, feed));
                if let Some(f) = &mut follower {
                    f.says();
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                let first = t.app().db().write_log().latest();
                let started = Instant::now();
                let stop = started + Duration::from_secs(env("BENCH_SECS", 4));
                let writers: Vec<_> = (0..env("BENCH_WRITERS", 1024))
                    .map(|w| {
                        let app = t.app().clone();
                        tokio::spawn(async move {
                            while Instant::now() < stop {
                                let args = json!({ "group": w % 10 });
                                app.run_mutation(&bench_fns::bench_insert::path(), args, &Identity::default()).await.unwrap();
                            }
                        })
                    })
                    .collect();
                // The primary's ts and the follower's, every millisecond.
                let mut samples: Vec<(Instant, u64, u64)> = Vec::new();
                let acked = || feed.as_ref().and_then(|f| f.followers().first().map(|(_, ts)| *ts)).unwrap_or(0);
                while Instant::now() < stop {
                    samples.push((Instant::now(), t.app().db().write_log().latest(), acked()));
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                futures::future::join_all(writers).await;
                let took = started.elapsed().as_secs_f64();
                let latest = t.app().db().write_log().latest();
                println!("-- {}: {:.0} commits/s", if following { "with a follower" } else { "alone" }, (latest - first) as f64 / took);
                if let Some(f) = &mut follower {
                    let (stopped, behind) = (Instant::now(), latest - acked());
                    while acked() < latest {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    let caught_up = stopped.elapsed();
                    // How long ago the oldest commit the follower didn't have yet was made.
                    let mut lags: Vec<Duration> = samples
                        .iter()
                        .filter(|(_, latest, acked)| acked < latest)
                        .map(|(at, _, acked)| *at - samples[samples.partition_point(|(_, l, _)| l <= acked)].0)
                        .collect();
                    lags.sort();
                    f.tell("stop");
                    println!(
                        "   lag p50 {:.1?} p99 {:.1?} max {:.1?}; {behind} commits behind at the end, applied {caught_up:.1?} later; {}",
                        percentile(&lags, 0.5),
                        percentile(&lags, 0.99),
                        percentile(&lags, 1.0),
                        f.says()
                    );
                }
                drop(follower);
                if let Some(feed) = feed {
                    feed.stop().await;
                }
            });
        }
    }

    /// What each follower costs the primary, without what it does itself: `BENCH_MANY` ("none,0,1,2,4,8,16"; `none` is
    /// a server without a journal) that only acknowledge commits. `BENCH_WRITERS` (1024) tasks insert without a pause, or, with
    /// `BENCH_RATE`, mutations arrive that often; for `BENCH_SECS` (4).
    #[test]
    #[ignore = "benchmark; run with --release --ignored --nocapture"]
    fn bench_follow_many() {
        let runtime = pinned_runtime(&cpus("PRIMARY"));
        let many = std::env::var("BENCH_MANY").unwrap_or_else(|_| "none,0,1,2,4,8,16".into());
        for many in many.split(',') {
            runtime.block_on(async {
                let n: usize = many.parse().unwrap_or(0);
                let role = if many == "none" { Role::Alone } else { Role::Primary };
                let t = TestApp::with_options(AppOptions { role, ..Default::default() }).await.unwrap();
                let feed = feed_at_if(&t, many != "none").await;
                let mut receivers = feed.as_ref().filter(|_| n > 0).map(|feed| {
                    let key = t.dir().join("auth_secret.key").display().to_string();
                    let vars = [("BENCH_FEED", feed.addr.to_string()), ("BENCH_KEY", key), ("BENCH_FOLLOWERS", n.to_string())];
                    Process::start("receivers", &vars)
                });
                if let (Some(r), Some(feed)) = (&mut receivers, &feed) {
                    r.says();
                    assert_eq!(feed.followers().len(), n);
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                let first = t.app().db().write_log().latest();
                let cpu = cpu_of(std::process::id());
                let started = Instant::now();
                let stop = started + Duration::from_secs(env("BENCH_SECS", 4));
                let rate = env("BENCH_RATE", 0);
                let insert = |app: App, group: u64| async move {
                    let args = json!({ "group": group % 10 });
                    app.run_mutation(&bench_fns::bench_insert::path(), args, &Identity::default()).await.unwrap();
                };
                let writers: Vec<_> = (0..if rate == 0 { env("BENCH_WRITERS", 1024) } else { 1 })
                    .map(|w| {
                        let app = t.app().clone();
                        tokio::spawn(async move {
                            let mut tick = (rate > 0).then(|| tokio::time::interval(Duration::from_secs_f64(1.0 / rate as f64)));
                            while Instant::now() < stop {
                                match &mut tick {
                                    Some(tick) => {
                                        tick.tick().await;
                                        tokio::spawn(insert(app.clone(), w));
                                    }
                                    None => insert(app.clone(), w).await,
                                }
                            }
                        })
                    })
                    .collect();
                // The primary's ts and that of the follower furthest behind, every millisecond.
                let mut samples: Vec<(Instant, u64, u64)> = Vec::new();
                let latest = || t.app().db().write_log().latest();
                let acked = || feed.as_ref().and_then(|f| f.followers().iter().map(|(_, ts)| *ts).min()).unwrap_or(0);
                while Instant::now() < stop {
                    samples.push((Instant::now(), latest(), acked()));
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                futures::future::join_all(writers).await;
                let took = started.elapsed().as_secs_f64();
                let (commits, cpu) = ((latest() - first) as f64 / took, (cpu_of(std::process::id()) - cpu) / took);
                let mut lags: Vec<Duration> = samples
                    .iter()
                    .filter(|(_, latest, acked)| n > 0 && acked < latest)
                    .map(|(at, _, acked)| *at - samples[samples.partition_point(|(_, l, _)| l <= acked)].0)
                    .collect();
                lags.sort();
                println!(
                    "-- followers {many:>4}: {commits:.0} commits/s, {cpu:.2} cores; the last one's lag p50 {:.1?} p99 {:.1?}",
                    percentile(&lags, 0.5),
                    percentile(&lags, 0.99),
                );
                if let Some(r) = &mut receivers {
                    r.tell("stop");
                }
                drop(receivers);
                if let Some(feed) = feed {
                    feed.stop().await;
                }
            });
        }
    }

    async fn feed_at_if(t: &TestApp, on: bool) -> Option<Feed> {
        if on { Some(feed_at(t, local()).await) } else { None }
    }

    /// One socket, then `BENCH_WRITERS` (1024), send one mutation after another for `BENCH_SECS` (4), to the primary or through a follower (which
    /// runs in both cases): what the way through it costs.
    #[test]
    #[ignore = "benchmark; run with --release --ignored --nocapture"]
    fn bench_follow_calls() {
        let runtime = pinned_runtime(&cpus("PRIMARY"));
        let many = env("BENCH_WRITERS", 1024);
        for (callers, through) in [(1, false), (1, true), (many, false), (many, true)].repeat(2) {
            runtime.block_on(async {
                let options = AppOptions { role: Role::Primary, max_sockets_per_ip: Some(0), ..Default::default() };
                let t = TestApp::with_options(options).await.unwrap();
                let primary = t.serve().await.unwrap().to_string();
                let feed = feed_at(&t, local()).await;
                let mut follower = follower_process(&t, &feed);
                let addr = follower.says();
                let addr = if through { addr } else { primary };
                let vars = [("BENCH_ADDR", addr), ("BENCH_CALLERS", callers.to_string())];
                let mut clients = Process::start("callers", &vars);
                let who = if through { "through the follower" } else { "to the primary" };
                println!("{callers} callers {who}: {}", tokio::task::block_in_place(|| clients.says()));
                follower.tell("stop");
                follower.says();
                drop((follower, clients));
                feed.stop().await;
            });
        }
    }
}
