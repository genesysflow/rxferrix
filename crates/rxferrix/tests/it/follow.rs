//! Prototype: read-only followers (`rxferrix::ops::follow`). The test compares every update a follower's subscriber
//! gets with what the primary held at that ts, through lost connections and restarts; the benchmarks
//! (`bench_follow_*`, ignored) run primary, follower and clients as separate processes on separate cores:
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
use rxferrix::ops::follow::{self, Feed, NeedsCopy, Progress};
use rxferrix::ops::tls::{self, Listen};
use rxferrix::testing::TestApp;
use rxferrix::{App, AppOptions, FunctionRef, Id};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::replication::pitr::{Note, pitr_all, pitr_op};

mod fns {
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

    #[mutation]
    pub async fn follow_write(ctx: &MutationCtx) -> Result<()> {
        ctx.db.insert(Note { owner: 9, body: String::new(), embedding: vec![0.0, 0.0, 1.0], n: 0 }).await?;
        Ok(())
    }
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

struct Following {
    app: App,
    addr: SocketAddr,
    progress: Arc<Progress>,
    replay: tokio::task::JoinHandle<rxferrix::Result<()>>,
    server: tokio::task::JoinHandle<()>,
}

/// Start (or restart) a follower in `dir`.
async fn follower(dir: &Path, primary: SocketAddr) -> Following {
    follow::copy_database(dir, "f1", primary).await.unwrap();
    let options = AppOptions { dev: true, following: true, fsync_commits: false, ..Default::default() };
    let app = App::open(dir, options).await.unwrap();
    let progress = Arc::new(Progress::default());
    let replay = tokio::spawn(follow::follow(app.clone(), "f1".into(), primary, progress.clone()));
    let server = tls::start(rxferrix::server::router(app.clone()), &Listen::Http(local())).await.unwrap();
    let addr = server.addr;
    let closing = app.clone();
    let server = tokio::spawn(async move { server.run_until(async move { closing.closed().await }).await.unwrap() });
    Following { app, addr, progress, replay, server }
}

impl Following {
    async fn reaches(&self, ts: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while self.app.db().write_log().latest() < ts {
            assert!(tokio::time::Instant::now() < deadline, "at {} of {ts}", self.app.db().write_log().latest());
            assert!(!self.replay.is_finished(), "stopped following");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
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
    let t = TestApp::new().await.unwrap();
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
    let feed = Feed::start(t.app(), local()).await.unwrap();
    let feed_addr = feed.addr;
    let dir = tempfile::tempdir().unwrap();
    let latest = || t.app().db().write_log().latest();

    let f = follower(dir.path(), feed_addr).await;
    let (first, _) = watch(f.addr, queries.to_vec()).await;
    write(&mut history, 150).await;
    f.reaches(latest()).await;
    // The feed goes away for a while, with commits meanwhile; the same journal continues it.
    feed.stop().await;
    write(&mut history, 40).await;
    assert!(f.app.db().write_log().latest() < latest());
    let feed = Feed::start(t.app(), feed_addr).await.unwrap();
    f.reaches(latest()).await;
    assert_eq!(f.progress.connections.load(Ordering::Relaxed), 2);

    // Reads, but no writes: not by clients, nor by the server itself.
    let client = reqwest::Client::new();
    let call = async |kind: &str, path: String| -> Value {
        let body = json!({ "path": path, "args": {} });
        client.post(format!("http://{}/api/{kind}", f.addr)).json(&body).send().await.unwrap().json().await.unwrap()
    };
    assert_eq!(call("query", fns::follow_notes::path()).await["value"], history.values().last().unwrap()[&0]);
    let refused = call("mutation", fns::follow_write::path()).await;
    assert!(refused.to_string().contains("read_only"), "{refused}");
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

/// A follower the primary can't continue is told so: one whose commits are not the primary's, and one that has
/// commits the primary doesn't (a primary restored to an earlier point looks like both).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_of_another_history_is_refused() {
    let (a, b) = (TestApp::new().await.unwrap(), TestApp::new().await.unwrap());
    let write = async |t: &TestApp, n| {
        for i in 0..n {
            t.mutation::<pitr_op>(("insert".to_string(), None, 1, String::new(), i)).await.unwrap();
        }
    };
    write(&a, 10).await;
    let dir = tempfile::tempdir().unwrap();
    let feed_a = Feed::start(a.app(), local()).await.unwrap();
    let f = follower(dir.path(), feed_a.addr).await;
    write(&a, 5).await;
    let ts = a.app().db().write_log().latest();
    f.reaches(ts).await;
    f.app.begin_close();
    f.replay.await.unwrap().unwrap();

    let feed_b = Feed::start(b.app(), local()).await.unwrap();
    for (more, why) in [(2, "no longer has"), (40, "no longer has")] {
        write(&b, more).await;
        let options = AppOptions { dev: true, following: true, ..Default::default() };
        let copy = tempfile::tempdir().unwrap();
        std::fs::copy(dir.path().join("data.db"), copy.path().join("data.db")).unwrap();
        let app = App::open(copy.path(), options).await.unwrap();
        let e = follow::follow(app, "f2".into(), feed_b.addr, Default::default()).await.unwrap_err();
        assert!(e.downcast_ref::<NeedsCopy>().is_some_and(|e| e.0.contains(why)), "{e:#}");
    }
    // Journaled there at the same ts: told apart by the commit's time.
    let other = tempfile::tempdir().unwrap();
    follow::copy_database(other.path(), "f3", feed_b.addr).await.unwrap();
    while b.app().db().write_log().latest() < ts + 60 {
        write(&b, 1).await;
    }
    while a.app().db().write_log().latest() < ts + 50 {
        write(&a, 1).await;
    }
    let ahead = tempfile::tempdir().unwrap();
    follow::copy_database(ahead.path(), "f4", feed_a.addr).await.unwrap();
    let options = AppOptions { dev: true, following: true, ..Default::default() };
    let app = App::open(ahead.path(), options).await.unwrap();
    let e = follow::follow(app, "f4".into(), feed_b.addr, Default::default()).await.unwrap_err();
    assert!(e.downcast_ref::<NeedsCopy>().is_some_and(|e| e.0.contains("is another one here")), "{e:#}");
}
