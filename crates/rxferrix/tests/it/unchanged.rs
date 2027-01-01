//! A client that connects again says which results it still has (`have`, docs/PROTOCOL.md), and isn't sent those that
//! haven't changed. The client here knows only what is on the wire.

use std::collections::BTreeMap;
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rxferrix::sync::worker::{self, Inbound};
use rxferrix::testing::TestApp;
use rxferrix::{App, FunctionRef};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::common::todos;

/// What a client keeps from one socket to the next.
#[derive(Default)]
struct Held {
    results: BTreeMap<u64, Value>,
    hashes: BTreeMap<u64, String>,
}

struct Socket {
    tx: mpsc::Sender<Inbound>,
    rx: mpsc::Receiver<rxferrix::sync::protocol::ServerMessage>,
    version: u64,
    ts: u64,
    /// The modifications of the last Transition.
    last: Vec<Value>,
}

impl Socket {
    async fn open(app: &App, features: &[&str]) -> Socket {
        let (tx, rx) = worker::spawn(app.clone());
        let mut s = Socket { tx, rx, version: 0, ts: 0, last: vec![] };
        s.send(json!({ "type": "Connect", "sessionId": "s", "features": features })).await;
        s
    }

    async fn send(&mut self, message: Value) {
        self.tx.send(Inbound::Message(serde_json::from_value(message).unwrap())).await.unwrap();
    }

    /// The next Transition, applied to `held`.
    async fn next(&mut self, held: &mut Held) {
        loop {
            let message = tokio::time::timeout(Duration::from_secs(30), self.rx.recv()).await.unwrap().unwrap();
            let message: Value = serde_json::from_str(&message.to_text()).unwrap();
            match message["type"].as_str().unwrap() {
                "Ping" => continue,
                "Transition" => {}
                _ => panic!("{message}"),
            }
            self.ts = message["endVersion"]["ts"].as_u64().unwrap();
            self.version = message["endVersion"]["querySet"].as_u64().unwrap();
            self.last = message["modifications"].as_array().unwrap().clone();
            for m in &self.last {
                let id = m["queryId"].as_u64().unwrap();
                if m["type"] != "QueryUpdated" {
                    held.results.remove(&id);
                    held.hashes.remove(&id);
                    continue;
                }
                if m.get("unchanged").is_some() {
                    assert_eq!(m["unchanged"], true);
                    assert!(held.hashes.contains_key(&id) && m.get("hash").is_none(), "{m}");
                    continue;
                }
                let value = match m.get("diff") {
                    Some(diff) => rxferrix::sync::diff::apply(&held.results[&id], diff).unwrap(),
                    None => m["value"].clone(),
                };
                held.results.insert(id, value);
                match m.get("hash") {
                    Some(hash) => held.hashes.insert(id, hash.as_str().unwrap().into()),
                    None => held.hashes.remove(&id),
                };
            }
            return;
        }
    }

    /// Subscribe to `queries` (all of them in one message), and get the first results.
    async fn add(&mut self, queries: &[(u64, String, Value)], held: &mut Held) {
        let adds: Vec<Value> = queries
            .iter()
            .map(|(id, path, args)| {
                let mut add = json!({ "type": "Add", "queryId": id, "udfPath": path, "args": args });
                if let Some(hash) = held.hashes.get(id) {
                    add["have"] = json!(hash);
                }
                add
            })
            .collect();
        let version = self.version;
        self.send(json!({
            "type": "ModifyQuerySet", "baseVersion": version, "newVersion": version + 1, "modifications": adds
        }))
        .await;
        while self.version == version {
            self.next(held).await;
        }
    }

    /// How the last Transition brought each query's result.
    fn came(&self) -> Vec<&'static str> {
        let how = |m: &Value| ["unchanged", "diff", "value"].into_iter().find(|k| m.get(k).is_some()).unwrap_or("none");
        self.last.iter().map(how).collect()
    }
}

const FEATURES: &[&str] = &["diffs", "hashes"];

fn list(id: u64) -> (u64, String, Value) {
    (id, todos::list::path(), json!({}))
}

fn latest(id: u64, n: u64) -> (u64, String, Value) {
    (id, todos::latest::path(), json!({ "n": n }))
}

/// Adds a todo and returns the commit's ts.
async fn add(app: &App, text: &str) -> u64 {
    app.run_mutation(&todos::add::path(), json!({ "text": text }), &Default::default()).await.unwrap().1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_has_not_changed_is_not_sent_again_after_a_restart() {
    let t = TestApp::new().await.unwrap();
    for i in 0..6 {
        add(t.app(), &format!("todo {i}")).await;
    }
    let mut held = Held::default();
    // The second one is short: it isn't worth a hash.
    let queries = [list(1), latest(2, 1), latest(3, 5)];
    let mut s = Socket::open(t.app(), FEATURES).await;
    s.add(&queries, &mut held).await;
    assert_eq!(s.came(), ["value"; 3]);
    assert_eq!(held.hashes.keys().collect::<Vec<_>>(), [&1, &3]);
    let hash = held.hashes[&1].clone();
    assert_eq!(hash.len(), 16);
    // A diff brings the hash of what it makes.
    add(t.app(), "one more").await;
    s.next(&mut held).await;
    assert!(s.came().contains(&"diff"), "{:?}", s.last);
    assert_ne!(held.hashes[&1], hash);
    drop(s);

    let t = t.restart().await.unwrap();
    let before = held.results.clone();
    let mut s = Socket::open(t.app(), FEATURES).await;
    s.add(&queries, &mut held).await;
    assert_eq!(s.came(), ["unchanged", "value", "unchanged"]);
    assert_eq!(held.results, before);
    // What follows is a change to the result the client kept.
    add(t.app(), "after the restart").await;
    s.next(&mut held).await;
    assert!(s.came().contains(&"diff"), "{:?}", s.last);
    let all = held.results[&1].as_array().unwrap().len();
    assert_eq!(all, 8);
    drop(s);

    // Changed while the client was away. (On a busy machine, the subscriptions may not have seen the commit yet: then the
    // results are still the ones from before it, as the Transition's ts says, and the change follows.)
    let ts = add(t.app(), "meanwhile").await;
    let mut s = Socket::open(t.app(), FEATURES).await;
    s.add(&queries, &mut held).await;
    if s.ts >= ts {
        assert_eq!(s.came(), ["value"; 3]);
    } else {
        assert_eq!(s.came(), ["unchanged", "value", "unchanged"]);
        assert_eq!(held.results[&1].as_array().unwrap().len(), 8);
        s.next(&mut held).await;
        assert!(s.ts >= ts && s.came().contains(&"diff"), "{:?}", s.last);
    }
    assert_eq!(held.results[&1].as_array().unwrap().len(), 9);
}

/// Nothing but the hash of the result there is counts, and clients that don't know of hashes don't see any.
#[tokio::test]
async fn a_hash_is_only_good_for_its_result() {
    let t = TestApp::new().await.unwrap();
    for i in 0..6 {
        add(t.app(), &format!("todo {i}")).await;
    }
    let mut held = Held::default();
    let mut s = Socket::open(t.app(), FEATURES).await;
    s.add(&[list(1), latest(2, 5)], &mut held).await;
    let right = held.hashes[&1].clone();
    let other = held.hashes[&2].clone();
    assert_ne!(right, other);
    let long = right.repeat(1000);
    for (id, hash) in [other, String::new(), right[..15].into(), long, "é".repeat(8)].into_iter().enumerate() {
        let id = 10 + id as u64;
        held.hashes.insert(id, hash);
        s.add(&[list(id)], &mut held).await;
        assert_eq!(s.came(), ["value"]);
        assert_eq!(held.hashes[&id], right);
    }
    for features in [&["diffs"][..], &[]] {
        let mut old = Held { hashes: [(1, right.clone())].into(), ..Default::default() };
        let mut s = Socket::open(t.app(), features).await;
        s.add(&[list(1)], &mut old).await;
        assert_eq!(s.came(), ["value"]);
        assert!(old.hashes.is_empty());
    }
    // Without diffs, hashes work as well.
    let mut s = Socket::open(t.app(), &["hashes"]).await;
    s.add(&[list(1)], &mut held).await;
    assert_eq!(s.came(), ["unchanged"]);
    add(t.app(), "one more").await;
    s.next(&mut held).await;
    assert!(s.came().iter().all(|how| *how == "value"));
    assert_eq!(held.results[&1].as_array().unwrap().len(), 7);
}

/// "Load more" subscribes to the page on screen again, up to where the next one starts: the same result, which the
/// client has under the other id.
#[tokio::test]
async fn the_page_that_load_more_pins_is_not_sent_again() {
    use crate::{pagination, search_pages};
    let t = TestApp::new().await.unwrap();
    let app = t.app();
    let seed = json!({ "group": 1, "start": 0, "n": 60 });
    app.run_mutation(&pagination::pages::seed::path(), seed, &Default::default()).await.unwrap();
    let bodies: Vec<String> = (0..60).map(|i| format!("lamp {}{i}", "and a lamp ".repeat(i % 7))).collect();
    let add = json!({ "channel": "c", "bodies": bodies });
    app.run_mutation(&search_pages::pages::add_many::path(), add, &Default::default()).await.unwrap();
    let lists = [
        (pagination::pages::by_score::path(), json!({ "group": 1, "desc": false })),
        (pagination::pages::by_score::path(), json!({ "group": 1, "desc": true })),
        (pagination::pages::by_score::path(), json!({ "group": 1, "desc": true, "minScore": 17 })),
        (pagination::pages::newest::path(), json!({})),
        (search_pages::pages::page::path(), json!({ "text": "lamp" })),
        (search_pages::pages::page::path(), json!({ "text": "lamp", "channel": "c", "minLen": 20 })),
    ];
    for (path, args) in lists {
        let mut held = Held::default();
        let mut s = Socket::open(app, FEATURES).await;
        let page = |id: u64, opts: Value| {
            let mut args = args.clone();
            args["paginationOpts"] = opts;
            (id, path.clone(), args)
        };
        let mut cursor = Value::Null;
        for i in 0..3 {
            let (open, pinned) = (2 * i, 2 * i + 1);
            s.add(&[page(open, json!({ "numItems": 10, "cursor": cursor }))], &mut held).await;
            assert_eq!(s.came(), ["value"], "{path} {args}");
            let end = held.results[&open]["continueCursor"].clone();
            held.hashes.insert(pinned, held.hashes[&open].clone());
            held.results.insert(pinned, held.results[&open].clone());
            s.add(&[page(pinned, json!({ "numItems": 10, "cursor": cursor, "endCursor": end }))], &mut held).await;
            assert_eq!(s.came(), ["unchanged"], "{path} {args}");
            assert_eq!(held.results[&pinned]["page"].as_array().unwrap().len(), 10);
            cursor = end;
        }
    }
}

/// A query that is removed before its first result, or subscribed to under another identity before it, doesn't leave its
/// hash to a later result.
#[tokio::test]
async fn a_hash_goes_with_its_subscription() {
    let t = TestApp::new().await.unwrap();
    for i in 0..6 {
        add(t.app(), &format!("todo {i}")).await;
    }
    let mut held = Held::default();
    let mut s = Socket::open(t.app(), FEATURES).await;
    s.add(&[list(1)], &mut held).await;
    let hash = held.hashes[&1].clone();
    let mut s = Socket::open(t.app(), FEATURES).await;
    let add = |have: Option<&str>| json!({ "type": "Add", "queryId": 1, "udfPath": todos::list::path(), "args": {}, "have": have });
    let remove = json!({ "type": "Remove", "queryId": 1 });
    let set = |base: u64, m: Vec<Value>| json!({ "type": "ModifyQuerySet", "baseVersion": base, "newVersion": base + 1, "modifications": m });
    s.send(set(0, vec![add(Some(&hash)), remove, add(None)])).await;
    s.next(&mut held).await;
    assert_eq!(s.came(), ["value"]);
}

/// Clients come and go while others write: whatever way a result came, the client has what the server has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whatever_is_kept_is_what_the_server_has() {
    let seed: u64 = std::env::var("SEED").ok().and_then(|s| s.parse().ok()).unwrap_or_else(|| rand::rng().random());
    println!("SEED={seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let t = TestApp::new().await.unwrap();
    let mut ts = 0;
    for i in 0..8 {
        ts = add(t.app(), &format!("todo {i}")).await;
    }
    let queries = [list(1), latest(2, 1), latest(3, 4), latest(4, 20)];
    let mut held = Held::default();
    let mut came: BTreeMap<&str, usize> = BTreeMap::new();
    for _ in 0..60 {
        let mut s = Socket::open(t.app(), FEATURES).await;
        // Sometimes as it comes back, sometimes before.
        let meanwhile = rng.random_range(0..3);
        let writer = tokio::spawn({
            let (app, text) = (t.app().clone(), format!("late {}", rng.random_range(0..1000)));
            async move {
                let mut ts = 0;
                for _ in 0..meanwhile {
                    ts = add(&app, &text).await;
                }
                ts
            }
        });
        if rng.random_bool(0.5) {
            ts = ts.max(writer.await.unwrap());
            s.add(&queries, &mut held).await;
            s.came().into_iter().for_each(|how| *came.entry(how).or_default() += 1);
        } else {
            s.add(&queries, &mut held).await;
            s.came().into_iter().for_each(|how| *came.entry(how).or_default() += 1);
            ts = ts.max(writer.await.unwrap());
        }
        for _ in 0..rng.random_range(0..4) {
            ts = add(t.app(), &format!("new {}", rng.random_range(0..1000))).await;
        }
        while s.ts < ts {
            s.next(&mut held).await;
        }
        for (id, path, args) in &queries {
            let now = t.app().run_query(path, args.clone(), &Default::default()).await.result.unwrap();
            assert_eq!(held.results[id], now, "{path} {args}");
        }
    }
    println!("{came:?}");
    assert!(came["unchanged"] > 20 && came["value"] > 20, "{came:?}");
}
