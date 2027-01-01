//! Resource limits that keep a long-running server's memory bounded whatever its clients do: queued runs of dropped
//! queries are dropped with them, a connection's query count is capped, queries time out, and silent clients are
//! disconnected.

use std::time::Duration;

use rxferrix::sync::protocol::{ClientMessage, QuerySetModification, ServerMessage};
use rxferrix::sync::worker::{self, Inbound};
use rxferrix::testing::TestApp;
use rxferrix::{AppOptions, FunctionRef, Identity};
use serde_json::json;

use crate::shared::{Client, fns};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_added_and_removed_leave_no_queued_runs() {
    let t = TestApp::new().await.unwrap();
    let app = t.app().clone();
    let mut c = Client::new(&app).await;
    // Each slow query is queued when added; removing it at once must take its queued run along.
    for i in 0..300u64 {
        let add = QuerySetModification::Add {
            query_id: i,
            udf_path: fns::slow_count::path(),
            args: json!({ "ms": 500 + i }),
            have: None,
        };
        c.modify(vec![add, QuerySetModification::Remove { query_id: i }]).await;
    }
    let s = app.subscription_stats();
    // Only the runs already started can remain (a runner per reader at most).
    assert!(s.jobs <= 16, "{} query runs still queued or running for queries nobody has: {s:?}", s.jobs);
    assert_eq!((s.subscriptions, s.shared_queries), (0, 0), "{s:?}");
}

#[tokio::test]
async fn a_connection_has_at_most_1024_queries() {
    let t = TestApp::new().await.unwrap();
    let mut c = Client::new(t.app()).await;
    let modifications = (0..=worker::MAX_QUERIES as u64)
        .map(|i| QuerySetModification::Add {
            query_id: i,
            udf_path: fns::everyone::path(),
            args: json!({}),
            have: None,
        })
        .collect();
    c.send(ClientMessage::ModifyQuerySet { base_version: 0, new_version: 1, modifications }).await;
    loop {
        match c.recv().await {
            ServerMessage::FatalError { error } => {
                assert!(error.contains("too many queries"), "{error}");
                return;
            }
            ServerMessage::Transition { .. } => panic!("1025 queries were accepted"),
            _ => {}
        }
    }
}

/// While a connection waits for a slow query, the modifications it sends queue up in the manager. The cap on a
/// connection's live arguments is checked as they arrive, and replacing one large query by the next keeps "live"
/// small, so the queue needs a cap of its own (`MAX_QUEUED_MODIFY_BYTES`, 16 MiB): otherwise it holds up to a
/// mailbox of messages of the largest size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_modifications_count_towards_the_argument_cap() {
    let t = TestApp::new().await.unwrap();
    let mut c = Client::new(t.app()).await;
    // Its first query takes a while: everything after it waits.
    let slow = QuerySetModification::Add {
        query_id: 0,
        udf_path: fns::slow_count::path(),
        args: json!({ "ms": 30_000 }),
        have: None,
    };
    c.send(ClientMessage::ModifyQuerySet { base_version: 0, new_version: 1, modifications: vec![slow] }).await;
    // Twenty megabytes of arguments, one megabyte live at a time.
    let megabyte = "x".repeat(1 << 20);
    for i in 1..=20u64 {
        let mut modifications = Vec::new();
        if i > 1 {
            modifications.push(QuerySetModification::Remove { query_id: i - 1 });
        }
        let args = json!({ "ms": 1, "padding": megabyte });
        modifications.push(QuerySetModification::Add {
            query_id: i,
            udf_path: fns::slow_count::path(),
            args,
            have: None,
        });
        c.send(ClientMessage::ModifyQuerySet { base_version: i, new_version: i + 1, modifications }).await;
    }
    let dropped = async {
        loop {
            if let ServerMessage::FatalError { error } = c.recv().await {
                return error;
            }
        }
    };
    // Well before the slow query ends, with room for sending 20 MB on a loaded machine (a 3 s query with a 2 s
    // window failed there).
    let error =
        tokio::time::timeout(Duration::from_secs(20), dropped).await.expect("dropped before the slow query ends");
    assert!(error.contains("too many query-set changes"), "{error}");
}

/// Read-your-writes: each mutation a connection commits asks the manager to cover its ts. While the connection waits
/// for a slow query (a `ModifyQuerySet` not answered yet), its later commands wait too; Covers queued there one per
/// mutation, and past `MAILBOX_LIMIT` of them the connection was dropped, as too slow: a bulk import while a query
/// loads did it. A Cover changes no version, so it needn't wait its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covers_while_waiting_for_a_query_never_pile_up() {
    use rxferrix::sync::subscriptions::MAILBOX_LIMIT;

    let t = TestApp::new().await.unwrap();
    let app = t.app().clone();
    let (conn, mailbox, mut doorbell) = app.subscriptions().connect().await.unwrap();
    let slow = QuerySetModification::Add {
        query_id: 0,
        udf_path: fns::slow_count::path(),
        args: json!({ "ms": 1500 }),
        have: None,
    };
    conn.modify(1, vec![slow], 0).await.unwrap();
    let (identity, add) = (Identity::default(), crate::common::todos::add::path());
    let mut last = 0;
    for i in 0..MAILBOX_LIMIT + 10 {
        // A few real commits; the rest cover the last one again, as a client's many quick mutations would.
        if i % 256 == 0 {
            let args = json!({ "text": format!("todo {i}") });
            last = app.execute_mutation(&add, args, &identity, None).await.result.unwrap().1;
        }
        conn.cover(last).await.unwrap();
    }
    // The first update answers the ModifyQuerySet; one follows (or it is the one) that covers the mutations.
    let updates = tokio::time::timeout(Duration::from_secs(20), async {
        let mut updates = Vec::new();
        while updates.last().is_none_or(|u: &rxferrix::sync::subscriptions::Update| u.ts < last) {
            let (update, _, overflowed) = mailbox.take_one();
            assert!(!overflowed, "dropped: {:?}", mailbox.dropped_because());
            match update {
                Some(update) => updates.push(update),
                None => drop(doorbell.recv().await),
            }
        }
        updates
    })
    .await
    .expect("answered and covered");
    assert_eq!(updates[0].query_set, 1);
}

#[tokio::test]
async fn queries_time_out() {
    let options = AppOptions { query_timeout: Duration::from_millis(100), ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let run = t.app().run_query(&fns::slow_count::path(), json!({ "ms": 5_000 }), &Identity::default()).await;
    let err = run.result.unwrap_err();
    assert!(err.downcast_ref::<rxferrix::QueryTimeout>().is_some(), "{err:#}");
    // Fast ones are unaffected.
    let run = t.app().run_query(&fns::slow_count::path(), json!({ "ms": 1 }), &Identity::default()).await;
    assert_eq!(run.result.unwrap(), json!(0));
}

pub mod slow_until {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use rxferrix::prelude::*;

    pub static RELEASED: AtomicBool = AtomicBool::new(false);

    /// Slower than the test's query timeout until `RELEASED` is set.
    #[query]
    pub async fn slow_until_released(_ctx: &QueryCtx) -> Result<bool> {
        if !RELEASED.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(true)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_that_timed_out_runs_again() {
    let options = AppOptions { query_timeout: Duration::from_millis(100), ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let mut c = Client::new(t.app()).await;
    let first = c.subscribe(1, &slow_until::slow_until_released::path(), json!({})).await;
    assert!(first.is_err(), "it times out");
    // Nothing is committed, so no commit would ever invalidate the error: a timer runs it again.
    slow_until::RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), c.until(|c| c.results[&1].is_ok())).await.expect("retried");
    assert_eq!(c.value(1), json!(true));
}

pub mod slow_todos {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use rxferrix::prelude::*;

    use crate::common::todos::Todo;

    pub static RELEASED: AtomicBool = AtomicBool::new(false);

    /// How many todos there are; slower than the test's query timeout until `RELEASED` is set.
    #[query]
    pub async fn count_when_released(ctx: &QueryCtx) -> Result<usize> {
        if !RELEASED.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(ctx.db.query::<Todo>().collect().await?.len())
    }
}

/// The retry of a timed-out query runs at a later ts when something was committed meanwhile: its result must take the
/// error's place, not stand next to it (the error would come back at the next commit the query depends on).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_after_a_commit_replaces_the_timeout() {
    let options = AppOptions { query_timeout: Duration::from_millis(100), ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let mut c = Client::new(t.app()).await;
    let first = c.subscribe(1, &slow_todos::count_when_released::path(), json!({})).await;
    assert!(first.is_err(), "it times out");
    // A commit the query doesn't depend on (it timed out before reading anything): the error stays, the ts moves on.
    t.mutation::<crate::common::items::insert>((1, 1, "one".to_string())).await.unwrap();
    slow_todos::RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), c.until(|c| c.results[&1].is_ok())).await.expect("retried");
    assert_eq!(c.value(1), json!(0));
    // Commits it does depend on: every update is a count, never the old error again.
    for n in 1..=3 {
        t.mutation::<crate::common::todos::add>((format!("todo {n}"),)).await.unwrap();
        while c.value(1) != json!(n) {
            c.recv().await;
            assert!(c.results[&1].is_ok(), "the timeout came back: {:?}", c.results[&1]);
        }
    }
}

pub mod stalling_todos {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use rxferrix::prelude::*;

    use crate::common::todos::Todo;

    pub static STALL_MS: AtomicU64 = AtomicU64::new(0);

    /// How many todos there are, read at once; then it takes `STALL_MS` to answer.
    #[query]
    pub async fn count_then_stall(ctx: &QueryCtx) -> Result<usize> {
        let n = ctx.db.query::<Todo>().collect().await?.len();
        tokio::time::sleep(Duration::from_millis(STALL_MS.load(Ordering::SeqCst))).await;
        Ok(n)
    }
}

/// A run that timed out keeps what it read until then, so a commit to that can end the error's validity while the
/// retry is in flight, at a ts past the retry's own: the two versions must not overlap (`apply_run` asserts it in
/// debug builds; the manager's own invariant check only sees it while a connection that is behind keeps the older
/// version from being trimmed). If the commit misses the retry's flight on a slow machine, this passes without
/// having shown anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_overtaken_by_a_commit_it_depends_on_still_fits() {
    use std::sync::atomic::Ordering;
    let options = AppOptions { query_timeout: Duration::from_millis(500), ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let mut c = Client::new(t.app()).await;
    stalling_todos::STALL_MS.store(3000, Ordering::SeqCst);
    let first = c.subscribe(1, &stalling_todos::count_then_stall::path(), json!({})).await;
    assert!(first.is_err(), "it times out, having read the todos");
    // A commit it doesn't depend on: the error stays, and the retry (a second after the timeout) runs at this ts.
    t.mutation::<crate::common::items::insert>((1, 1, "one".to_string())).await.unwrap();
    // The retry answers in time, after 400 ms in flight; a todo is added in the middle of those.
    stalling_todos::STALL_MS.store(400, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    t.mutation::<crate::common::todos::add>(("during the retry".to_string(),)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), c.until(|c| c.results[&1] == Ok(json!(1)))).await.expect("retried");
    stalling_todos::STALL_MS.store(0, Ordering::SeqCst);
}

/// A client that stops reading gets the latest state when it reads again, not a frame per commit it missed: updates
/// wait in its mailbox, merging, while the socket's queue is full (`worker::OUT_QUEUE`).
#[tokio::test]
async fn a_client_that_stops_reading_gets_merged_updates() {
    let t = TestApp::new().await.unwrap();
    let mut c = Client::new(t.app()).await;
    assert_eq!(c.subscribe(1, &fns::everyone::path(), json!({})).await, Ok(json!(0)));
    let before = c.transitions;
    // Spaced out, so that each commit gets an update of its own.
    for i in 0..50 {
        t.mutation::<crate::common::todos::add>((format!("todo {i}"),)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    c.until(|c| c.value(1) == json!(50)).await;
    let read = c.transitions - before;
    assert!(read <= worker::OUT_QUEUE + 2, "{read} Transitions for 50 commits the client didn't read");
}

#[tokio::test(start_paused = true)]
async fn silent_clients_are_disconnected() {
    let t = TestApp::new().await.unwrap();
    let (tx, mut rx) = worker::spawn(t.app().clone());
    let connect = ClientMessage::Connect {
        session_id: "s".into(),
        connection_count: 0,
        last_close_reason: None,
        client_version: None,
        features: vec![],
    };
    tx.send(Inbound::Message(connect)).await.unwrap();
    // Answering pings keeps it open...
    let mut pings = 0;
    while pings < 5 {
        if let ServerMessage::Ping = tokio::time::timeout(Duration::from_secs(60), rx.recv()).await.unwrap().unwrap() {
            pings += 1;
            tx.send(Inbound::Message(ClientMessage::Pong)).await.unwrap();
        }
    }
    // ...and saying nothing closes it, within the limit (and a ping interval).
    let silent_from = tokio::time::Instant::now();
    loop {
        match tokio::time::timeout(Duration::from_secs(120), rx.recv()).await.expect("still open").unwrap() {
            ServerMessage::Ping => {}
            ServerMessage::FatalError { error } => {
                assert!(error.contains("silent"), "{error}");
                let waited = silent_from.elapsed();
                assert!(waited >= worker::SILENCE_LIMIT - worker::PING_INTERVAL, "closed after {waited:?}");
                assert!(waited <= worker::SILENCE_LIMIT + worker::PING_INTERVAL, "closed after {waited:?}");
                return;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

/// Actions that wait until the test lets them finish.
mod gated {
    use rxferrix::prelude::*;

    pub static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

    /// `gate` is only there to keep other callers out: the protocol fuzzer (`fuzz.rs`) calls every registered function
    /// with random arguments, and never one named `gate`. A call of its that got through would wait here and take one of
    /// the permits the test below counts on, leaving the test's last action waiting for good.
    #[action]
    pub async fn wait_for_gate(_ctx: &ActionCtx, gate: u32) -> Result<()> {
        let _ = gate;
        GATE.acquire().await?.forget();
        Ok(())
    }
}

/// A connection with every mutation/action slot taken holds the next request, but stays
/// alive: query updates keep coming, the held request runs once a slot frees up, and revocation still ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_with_every_slot_taken_keeps_serving_updates_and_revocation() {
    use rxferrix::auth::AuthConfig;

    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let (_user, token) = crate::shared::sign_up(&app, "full@example.com").await;
    let mut c = Client::new(&app).await;
    c.authenticate(Some(&token)).await;
    assert_eq!(c.subscribe(1, &fns::slow_count::path(), json!({ "ms": 0 })).await, Ok(json!(0)));

    let actions = worker::MAX_IN_FLIGHT as u64 + 1;
    for request_id in 0..actions {
        let udf_path = gated::wait_for_gate::path();
        c.send(ClientMessage::Action { request_id, udf_path, args: json!({ "gate": 1 }) }).await;
    }
    // Every slot is taken and one action is held. A write elsewhere still reaches this socket.
    tokio::time::sleep(Duration::from_millis(100)).await;
    app.run_mutation(&crate::common::todos::add::path(), json!({ "text": "x" }), &Identity::default()).await.unwrap();
    c.until(|c| c.results.get(&1) == Some(&Ok(json!(1)))).await;

    // Letting the actions finish frees slots: all of them answer, the held one included.
    gated::GATE.add_permits(actions as usize);
    let mut answered = std::collections::BTreeSet::new();
    while answered.len() < actions as usize {
        if let ServerMessage::ActionResponse { request_id, result, .. } = c.recv().await {
            assert!(result.is_ok(), "{result:?}");
            answered.insert(request_id);
        }
    }

    // Full again: signing out still ends the socket at once.
    for request_id in actions..2 * actions {
        let udf_path = gated::wait_for_gate::path();
        c.send(ClientMessage::Action { request_id, udf_path, args: json!({ "gate": 1 }) }).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    app.auth().sign_out(&app, None, Some(&token)).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let ServerMessage::AuthError { .. } = c.recv().await {
                return;
            }
        }
    })
    .await;
    gated::GATE.add_permits(actions as usize);
    ended.expect("the socket ends when its session does, even with every slot taken");
}

/// Send `messages` to a new worker; the reason it closes the connection with.
async fn fatal_after(app: &rxferrix::App, messages: Vec<ClientMessage>) -> String {
    let (tx, mut rx) = worker::spawn(app.clone());
    for m in messages {
        if tx.send(Inbound::Message(m)).await.is_err() {
            break;
        }
    }
    loop {
        match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await.expect("timed out").expect("closed") {
            ServerMessage::FatalError { error } => return error,
            ServerMessage::Ping | ServerMessage::Transition { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
    }
}

fn connect(session_id: String) -> ClientMessage {
    ClientMessage::Connect {
        session_id,
        connection_count: 0,
        last_close_reason: None,
        client_version: None,
        features: vec![],
    }
}

/// The session id goes into the idempotency key every mutation records (in the same transaction as its writes, failed
/// ones too): a 2 MB one made each call write 2 MB. It is a UUID; anything much longer is refused.
#[tokio::test]
async fn a_long_session_id_is_refused() {
    let t = TestApp::new().await.unwrap();
    let long = "s".repeat(worker::MAX_SESSION_ID_BYTES + 1);
    let error = fatal_after(t.app(), vec![connect(long)]).await;
    assert!(error.contains("sessionId"), "{error}");
    // A UUID (and the cap itself) is fine: the socket goes on to answer a mutation.
    let (tx, mut rx) = worker::spawn(t.app().clone());
    tx.send(Inbound::Message(connect("s".repeat(worker::MAX_SESSION_ID_BYTES)))).await.unwrap();
    let mutation = ClientMessage::Mutation {
        request_id: 1,
        udf_path: crate::common::todos::add::path(),
        args: json!({ "text": "x" }),
    };
    tx.send(Inbound::Message(mutation)).await.unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await.unwrap().unwrap() {
            ServerMessage::MutationResponse { result, .. } => break assert!(result.is_ok(), "{result:?}"),
            ServerMessage::FatalError { error } => panic!("{error}"),
            _ => {}
        }
    }
}

/// A function path is short, but a query's path was counted against no budget: 1024 queries with 2 MB paths each held
/// gigabytes, in shared queries whose error repeated the path. Paths over the cap name no function and are refused,
/// in queries, mutations and actions alike.
#[tokio::test]
async fn a_long_function_path_is_refused() {
    let t = TestApp::new().await.unwrap();
    let long = format!("common/todos:{}", "x".repeat(worker::MAX_UDF_PATH_BYTES));
    let add = QuerySetModification::Add { query_id: 1, udf_path: long.clone(), args: json!({}), have: None };
    let modify = ClientMessage::ModifyQuerySet { base_version: 0, new_version: 1, modifications: vec![add] };
    let mutation = ClientMessage::Mutation { request_id: 1, udf_path: long.clone(), args: json!({}) };
    let action = ClientMessage::Action { request_id: 1, udf_path: long, args: json!({}) };
    for message in [modify, mutation, action] {
        let error = fatal_after(t.app(), vec![connect("s".into()), message]).await;
        assert!(error.contains("function path"), "{error}");
    }
    crate::shared::assert_manager_empty(t.app()).await;
}

/// Every other limit is per socket; `max_sockets` bounds them all together, and `max_sockets_per_ip` one client's.
/// Past either, the upgrade is refused with 503, and a socket that closes makes room again.
#[tokio::test]
async fn open_sockets_are_capped() {
    use tokio_tungstenite::tungstenite::Error;

    async fn status(addr: std::net::SocketAddr) -> Result<impl Sized, u16> {
        match tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await {
            Ok((ws, _)) => Ok(ws),
            Err(Error::Http(response)) => Err(response.status().as_u16()),
            Err(e) => panic!("{e}"),
        }
    }
    for (max_sockets, max_sockets_per_ip) in [(2, Some(0)), (0, Some(2))] {
        let options = AppOptions { max_sockets, max_sockets_per_ip, ..Default::default() };
        let t = TestApp::with_options(options).await.unwrap();
        let addr = t.serve().await.unwrap();
        let first = status(addr).await.expect("first");
        let _second = status(addr).await.expect("second");
        assert_eq!(status(addr).await.err(), Some(503), "{max_sockets}, {max_sockets_per_ip:?}");
        drop(first);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match status(addr).await {
                Ok(_) => break,
                Err(503) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(status) => panic!("{max_sockets}, {max_sockets_per_ip:?}: still refused ({status})"),
            }
        }
    }
}

/// `RxFerrix::without_admin` and `without_api`: what an app doesn't serve isn't there, and an administrator's token from
/// before is worth nothing.
#[tokio::test]
async fn endpoints_an_app_turns_off() {
    use rxferrix::Api;
    use rxferrix::auth::AuthConfig;

    let options = |api| AppOptions { api, auth: AuthConfig::password(), ..Default::default() };
    let mut t = TestApp::with_options(options(Api::Full)).await.unwrap();
    t.app().auth().create_admin(t.app(), "admin@example.com", "a long enough password".into()).await.unwrap();
    let http = reqwest::Client::new();
    let body = serde_json::json!({ "email": "admin@example.com", "password": "a long enough password" });
    let base = format!("http://{}", t.serve().await.unwrap());
    let signed_in = http.post(format!("{base}/api/auth/admin/signin")).json(&body).send().await.unwrap();
    let tokens: serde_json::Value = signed_in.json().await.unwrap();
    let token = tokens["accessToken"].as_str().unwrap().to_string();

    let admin = ["/api/admin/stats", "/api/admin/backups", "/api/auth/admin/setup", "/_/setup"];
    let client = ["/api/sync", "/api/query", "/api/auth/providers", "/api/storage/x"];
    for (api, admin_on, client_on) in
        [(Api::Full, true, true), (Api::WithoutAdmin, false, true), (Api::Off, false, false)]
    {
        t = t.restart_with(options(api)).await.unwrap();
        let base = format!("http://{}", t.serve().await.unwrap());
        let get = async |path: &str| {
            let r = http.get(format!("{base}{path}")).bearer_auth(&token).send().await.unwrap();
            // An unknown path has an empty body; a missing file says so.
            (r.status().as_u16(), r.text().await.unwrap().is_empty())
        };
        assert_eq!(get("/api/health").await.0, 200, "{api:?}");
        for (paths, on) in [(admin, admin_on), (client, client_on)] {
            for path in paths {
                assert_eq!(get(path).await != (404, true), on, "{api:?} {path}");
            }
        }
        assert_eq!(t.app().auth().authenticate(t.app(), &token).await.is_ok(), admin_on, "{api:?}");
    }
    let refresh = tokens["refreshToken"].as_str().unwrap();
    assert!(t.app().auth().refresh(t.app(), refresh, Default::default()).await.is_err());
}

/// The per-IP limit counts IPv6 clients by their /64, as the rate limits do: one subscriber usually has a whole one, and
/// would otherwise get the limit anew with every address in it.
#[tokio::test]
async fn an_ipv6_client_has_one_socket_limit_for_its_whole_64() {
    use tokio_tungstenite::tungstenite::{Error, client::IntoClientRequest};

    let auth = rxferrix::auth::AuthConfig::default().trust_proxy(true);
    let t =
        TestApp::with_options(AppOptions { max_sockets_per_ip: Some(2), auth, ..Default::default() }).await.unwrap();
    let addr = t.serve().await.unwrap();
    let connect = async |client: &str| {
        let mut request = format!("ws://{addr}/api/sync").into_client_request().unwrap();
        request.headers_mut().insert("x-forwarded-for", client.parse().unwrap());
        match tokio_tungstenite::connect_async(request).await {
            Ok((ws, _)) => Ok(ws),
            Err(Error::Http(response)) => Err(response.status().as_u16()),
            Err(e) => panic!("{e}"),
        }
    };
    let _first = connect("2001:db8:0:1::1").await.expect("first");
    let _second = connect("2001:db8:0:1::2").await.expect("second, from another address of the /64");
    assert_eq!(connect("2001:db8:0:1:ffff::3").await.err(), Some(503), "a third address of the /64");
    let _other = connect("2001:db8:0:2::1").await.expect("another /64");
}

/// Actions that wait until the test lets them finish, for the tests below (their own permits: tests run in parallel).
mod held {
    use rxferrix::prelude::*;

    pub static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
    pub static SILENT_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
    pub static BIG_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
    pub static OTHER_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

    /// `gate` keeps the protocol fuzzer out, as in `gated::wait_for_gate`; it picks the semaphore.
    #[action]
    pub async fn wait_held(_ctx: &ActionCtx, gate: u32) -> Result<()> {
        let gate = match gate {
            0 => &GATE,
            1 => &SILENT_GATE,
            2 => &BIG_GATE,
            _ => &OTHER_GATE,
        };
        gate.acquire().await?.forget();
        Ok(())
    }

    /// Who it runs as (`gate` keeps the fuzzer out).
    #[mutation]
    pub async fn who_held(ctx: &MutationCtx, gate: u32) -> Result<String> {
        let _ = gate;
        Ok(ctx.auth.user_id().map_or_else(|| "anonymous".into(), |u| u.to_string()))
    }
}

fn held_action(request_id: u64, gate: u32) -> ClientMessage {
    ClientMessage::Action { request_id, udf_path: held::wait_held::path(), args: json!({ "gate": gate }) }
}

/// Guarantee 9: a client that sent a fresher token before its token's `exp` keeps its socket. With every mutation and
/// action slot taken, the server held the next call and read nothing behind it, so the fresh token waited unread
/// while the old one expired: the socket ended with AuthError, and the calls in flight with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_refreshed_while_every_slot_is_taken_keeps_the_socket() {
    use rxferrix::auth::AuthConfig;

    // Token `exp`s are whole seconds: wide margins.
    let ttl = Duration::from_secs(6);
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None).access_token_ttl(ttl)).await.unwrap();
    let app = t.app().clone();
    let (user, token) = crate::shared::sign_up(&app, "held-refresh@example.com").await;
    let started = tokio::time::Instant::now();
    let mut c = Client::new(&app).await;
    c.authenticate(Some(&token)).await;
    let actions = worker::MAX_IN_FLIGHT as u64 + 2;
    for request_id in 0..actions {
        c.send(held_action(request_id, 0)).await;
    }
    tokio::time::sleep_until(started + Duration::from_secs(3)).await;
    let fresh = app.auth().sign_in_as(&app, user.parse().unwrap()).await.unwrap().access_token;
    c.send(ClientMessage::Authenticate { base_version: 1, token: Some(fresh) }).await;
    // Past the first token's expiry, the socket is still open.
    let past_expiry = started + ttl + Duration::from_millis(1500);
    while let Ok(msg) = tokio::time::timeout_at(past_expiry, c.recv()).await {
        assert!(!matches!(msg, ServerMessage::AuthError { .. } | ServerMessage::FatalError { .. }), "{msg:?}");
    }
    held::GATE.add_permits(actions as usize);
    let mut answered = 0;
    while answered < actions {
        match c.recv().await {
            ServerMessage::ActionResponse { result, .. } => {
                assert!(result.is_ok(), "{result:?}");
                answered += 1;
            }
            msg @ (ServerMessage::AuthError { .. } | ServerMessage::FatalError { .. }) => panic!("{msg:?}"),
            _ => {}
        }
    }
}

/// Time with a call held doesn't count as silence (the client's answers may wait unread), and when the held calls
/// start, the silence is counted from then: not from the client's last message before the hold.
#[tokio::test(start_paused = true)]
async fn a_client_is_not_silent_for_the_time_its_calls_were_held() {
    let t = TestApp::new().await.unwrap();
    let (tx, mut rx) = worker::spawn(t.app().clone());
    tx.send(Inbound::Message(connect("s".into()))).await.unwrap();
    let actions = worker::MAX_IN_FLIGHT as u64 + 1;
    for request_id in 0..actions {
        tx.send(Inbound::Message(held_action(request_id, 1))).await.unwrap();
    }
    // Held for longer than the silence limit, with nothing heard: still open.
    let until = tokio::time::Instant::now() + 2 * worker::SILENCE_LIMIT;
    while let Ok(msg) = tokio::time::timeout_at(until, rx.recv()).await {
        assert!(matches!(msg, Some(ServerMessage::Ping)), "{msg:?}");
    }
    held::SILENT_GATE.add_permits(actions as usize);
    let mut answered = 0;
    while answered < actions {
        match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await.unwrap().unwrap() {
            ServerMessage::ActionResponse { .. } => answered += 1,
            ServerMessage::Ping => {}
            other => panic!("{other:?}"),
        }
    }
    // From here on the client answers every ping: it is never closed for the time before.
    let until = tokio::time::Instant::now() + 2 * worker::SILENCE_LIMIT;
    while let Ok(msg) = tokio::time::timeout_at(until, rx.recv()).await {
        match msg.unwrap() {
            ServerMessage::Ping => tx.send(Inbound::Message(ClientMessage::Pong)).await.unwrap(),
            other => panic!("{other:?}"),
        }
    }
}

/// With every slot taken, the server reads on behind the held calls (for an Authenticate or a Pong), but only within
/// a budget of unread bytes: messages past it wait in the client and TCP, not parsed in the server's memory, where
/// the 64 its queue held, of up to 2 MiB each (a parsed `[0,0,...]` takes some 16 times its text), held gigabytes
/// over a few sockets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unread_messages_behind_held_calls_are_bounded_by_bytes() {
    use tokio_tungstenite::tungstenite::Message;

    let t = TestApp::new().await.unwrap();
    let addr = t.serve().await.unwrap();
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
    use futures::{SinkExt, StreamExt};
    let (mut sink, mut stream) = ws.split();
    let text = |m: &ClientMessage| Message::text(serde_json::to_string(m).unwrap());
    sink.send(text(&connect("s".into()))).await.unwrap();
    let actions = worker::MAX_IN_FLIGHT as u64;
    for request_id in 0..actions {
        sink.send(text(&held_action(request_id, 2))).await.unwrap();
    }
    // 60 MB more: nearly 2 MiB calls, each held behind the ones before.
    let big = "x".repeat(worker::MAX_MESSAGE_BYTES - 1024);
    let more = 30u64;
    let sends = async {
        for request_id in actions..actions + more {
            let call = ClientMessage::Action {
                request_id,
                udf_path: held::wait_held::path(),
                args: json!({ "gate": 2, "padding": big }),
            };
            sink.send(text(&call)).await.unwrap();
        }
    };
    // The server reads a few of them, and the sockets' buffers take a few more; then sending waits.
    let sent = tokio::time::timeout(Duration::from_secs(5), sends).await;
    assert!(sent.is_err(), "the server read 60 MB behind calls it holds");
    // Every call goes through once let through (the server's writes need reading: drain them).
    held::BIG_GATE.add_permits((actions + more) as usize);
    let reader = tokio::spawn(async move {
        let mut answered = 0;
        while answered < actions {
            let msg = stream.next().await.unwrap().unwrap();
            let Message::Text(msg) = msg else { continue };
            if serde_json::from_str::<serde_json::Value>(msg.as_str()).unwrap()["type"] == "ActionResponse" {
                answered += 1;
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(30), reader).await.expect("answered").unwrap();
}

/// A call held for a slot runs as the identity the socket had when it arrived, though the worker reads (and applies)
/// an `Authenticate` sent after it before it starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_call_runs_as_the_identity_it_arrived_under() {
    use rxferrix::auth::AuthConfig;

    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let (alice, alice_token) = crate::shared::sign_up(&app, "held-alice@example.com").await;
    let (bob, bob_token) = crate::shared::sign_up(&app, "held-bob@example.com").await;
    let mut c = Client::new(&app).await;
    c.authenticate(Some(&alice_token)).await;
    let actions = worker::MAX_IN_FLIGHT as u64;
    for request_id in 0..actions {
        c.send(held_action(request_id, 3)).await;
    }
    let who = |request_id| ClientMessage::Mutation {
        request_id,
        udf_path: held::who_held::path(),
        args: json!({ "gate": 0 }),
    };
    c.send(who(1000)).await;
    c.send(ClientMessage::Authenticate { base_version: 1, token: Some(bob_token) }).await;
    c.send(who(1001)).await;
    // Bob's identity is applied while both mutations wait (its Transition comes), then they run.
    c.until(|c| c.version.identity == 2).await;
    held::OTHER_GATE.add_permits(actions as usize);
    let mut ran_as = std::collections::BTreeMap::new();
    while ran_as.len() < 2 {
        if let ServerMessage::MutationResponse { request_id, result, .. } = c.recv().await {
            ran_as.insert(request_id, result.unwrap().0);
        }
    }
    assert_eq!(ran_as[&1000], json!(alice));
    assert_eq!(ran_as[&1001], json!(bob));
}
