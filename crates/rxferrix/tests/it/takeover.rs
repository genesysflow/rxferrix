//! Zero-downtime takeover (`serve --takeover`, `rxferrix::ops::takeover`), in one process: an "old" server serving
//! and a "new" one taking over the same data directory. Under write load nothing is refused or lost, WebSockets are
//! told to reconnect (1012), the commit ts carries on, and a second takeover works too. A new version that can't
//! serve the data (a changed type that existing documents fail, or documents the old server writes during the
//! takeover) gives up and the old server carries on, with its journal off again. An interrupted swap is finished.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use rxferrix::ops::DirLock;
use rxferrix::ops::takeover::{self, Control};
use rxferrix::ops::tls::{self, Listen};
use rxferrix::{App, AppOptions, FunctionRef, TableDef};
use serde_json::{Value, json};

use crate::common::todos;

/// A server as `serve` runs it: lock, app, listener, control socket; it stops when a new process takes over.
pub(crate) struct Serving {
    pub(crate) app: App,
    pub(crate) addr: SocketAddr,
    pub(crate) stopped: tokio::task::JoinHandle<()>,
}

/// For a test to act at the moment a new process asks a server for its sockets (it has copied and caught up with
/// the database by then): the server says so, and goes on serving until told (or for 10 s).
struct AtHandover {
    reached: tokio::sync::oneshot::Receiver<()>,
    go_on: tokio::sync::oneshot::Sender<()>,
}

async fn serve(dir: &Path, lock: DirLock, app: App, listen: Listen, inherited: tls::Inherited) -> Serving {
    serve_pausing(dir, lock, app, listen, inherited, false).await.0
}

async fn serve_pausing(
    dir: &Path,
    lock: DirLock,
    app: App,
    listen: Listen,
    inherited: tls::Inherited,
    pause: bool,
) -> (Serving, Option<AtHandover>) {
    let server = tls::start_with(rxferrix::server::router(app.clone()), &listen, inherited).await.unwrap();
    let addr = server.addr;
    let control = Control::start(app.clone(), dir, server.listener_fds(), server.listener_addrs()).await.unwrap();
    let pauser = server.pauser();
    let a = app.clone();
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_on, go_on_rx) = tokio::sync::oneshot::channel();
    let at_handover = pause.then_some(AtHandover { reached: reached_rx, go_on });
    let stopped = tokio::spawn(async move {
        server
            .run_until(async {
                control.handover_requested().await;
                if pause {
                    let _ = reached.send(());
                    let _ = tokio::time::timeout(Duration::from_secs(10), go_on_rx).await;
                }
                a.begin_drain();
                pauser.stop_accepting();
                tokio::time::sleep(Duration::from_millis(100)).await;
                a.begin_close();
                a.close_orgs().await;
            })
            .await
            .unwrap();
        a.logs().flush().await.unwrap();
        a.db().seal().await.unwrap();
        drop(control);
        drop(a);
        drop(lock);
    });
    (Serving { app, addr, stopped }, at_handover)
}

pub(crate) async fn start_old(dir: &Path) -> Serving {
    start_old_with(dir, AppOptions { dev: true, ..Default::default() }).await
}

pub(crate) async fn start_old_with(dir: &Path, options: AppOptions) -> Serving {
    let lock = DirLock::acquire(dir).unwrap();
    let app = App::open(dir, options).await.unwrap();
    serve(dir, lock, app, Listen::Http("127.0.0.1:0".parse().unwrap()), Vec::new()).await
}

/// Take over `dir` with `tables` and serve on the inherited socket.
pub(crate) async fn take_over(dir: &Path, addr: SocketAddr, tables: Vec<TableDef>) -> rxferrix::Result<Serving> {
    take_over_as(dir, addr, tables, AppOptions { dev: true, ..Default::default() }).await
}

pub(crate) async fn take_over_as(
    dir: &Path,
    addr: SocketAddr,
    tables: Vec<TableDef>,
    mut options: AppOptions,
) -> rxferrix::Result<Serving> {
    let incoming = takeover::take_over_with(dir, &[("main".to_string(), addr)], tables).await?;
    assert!(incoming.migrating.is_some(), "the copy was swapped in");
    options.prechecked_schema = incoming.migrating;
    let app = App::open(dir, options).await?;
    Ok(serve(dir, incoming.lock, app, Listen::Http(addr), incoming.listeners).await)
}

async fn add(client: &reqwest::Client, addr: SocketAddr, text: &str) -> Result<Value, String> {
    let res = client
        .post(format!("http://{addr}/api/mutation"))
        .json(&json!({ "path": todos::add::path(), "args": { "text": text } }))
        .send()
        .await
        .map_err(|e| format!("{e}"))?;
    let body: Value = res.json().await.map_err(|e| format!("{e}"))?;
    if body["status"] == "success" { Ok(body) } else { Err(body.to_string()) }
}

/// Send a mutation over a WebSocket as session `session` with `request_id`; returns the MutationResponse.
async fn ws_mutation(addr: SocketAddr, session: &str, request_id: u64, text: &str) -> Value {
    try_ws_mutation(addr, session, request_id, text).await.expect("no MutationResponse")
}

/// [`ws_mutation`], or `None` if the connection failed or closed before the response (a server handing over).
async fn try_ws_mutation(addr: SocketAddr, session: &str, request_id: u64, text: &str) -> Option<Value> {
    tokio::time::timeout(Duration::from_secs(10), ws_mutation_once(addr, session, request_id, text)).await.ok()?
}

async fn ws_mutation_once(addr: SocketAddr, session: &str, request_id: u64, text: &str) -> Option<Value> {
    use futures::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.ok()?;
    let connect = json!({ "type": "Connect", "sessionId": session, "connectionCount": 0, "lastCloseReason": null,
                          "clientVersion": "0.1.0" });
    ws.send(Message::text(connect.to_string())).await.ok()?;
    let mutation = json!({ "type": "Mutation", "requestId": request_id, "udfPath": todos::add::path(),
                           "args": { "text": text } });
    ws.send(Message::text(mutation.to_string())).await.ok()?;
    while let Some(frame) = ws.next().await {
        if let Ok(Message::Text(t)) = frame {
            let v: Value = serde_json::from_str(t.as_str()).unwrap();
            if v["type"] == "MutationResponse" {
                return Some(v);
            }
        }
    }
    None
}

async fn count(app: &App) -> usize {
    app.query::<todos::count>(()).await.unwrap()
}

/// The registered tables with `todos` replaced by `with`.
fn tables_with(todos_def: TableDef) -> Vec<TableDef> {
    rxferrix::runtime::registered_tables()
        .into_iter()
        .map(|t| if t.name == "todos" { todos_def.clone() } else { t })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_under_load_refuses_nothing_loses_nothing_and_can_happen_again() {
    let dir = tempfile::tempdir().unwrap();
    let lock = DirLock::acquire(dir.path()).unwrap();
    let app = App::open(dir.path(), AppOptions { dev: true, ..Default::default() }).await.unwrap();
    let listen = Listen::Http("127.0.0.1:0".parse().unwrap());
    let (old, at_handover) = serve_pausing(dir.path(), lock, app, listen, Vec::new(), true).await;
    let at_handover = at_handover.unwrap();
    let addr = old.addr;
    for i in 0..48 {
        add(&reqwest::Client::new(), addr, &format!("before {i}")).await.unwrap();
    }
    // A WebSocket mutation leaves a dedup record (session, request id): it must survive the takeover.
    let first = ws_mutation(addr, "dedup-session", 7, "over the socket").await;
    assert_eq!(first["success"], true, "{first}");

    // A WebSocket client: told to reconnect (1012) when the old server hands over.
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
    let ws_closed = tokio::spawn(async move {
        while let Some(frame) = ws.next().await {
            if let Ok(tokio_tungstenite::tungstenite::Message::Close(Some(close))) = frame {
                return u16::from(close.code);
            }
        }
        0
    });

    // Writers for the whole takeover, each on its own keep-alive connection.
    let ok = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let (ok, failures, stop) = (ok.clone(), failures.clone(), stop.clone());
            tokio::spawn(async move {
                let client = reqwest::Client::new();
                let mut n = 0;
                while !stop.load(Ordering::SeqCst) {
                    match add(&client, addr, &format!("w{w} {n}")).await {
                        Ok(_) => ok.fetch_add(1, Ordering::SeqCst),
                        Err(e) => {
                            failures.lock().unwrap().push(e);
                            0
                        }
                    };
                    n += 1;
                }
            })
        })
        .collect();
    // And mutations over WebSockets, one after the other, as a client sends them: their responses are recorded while
    // the new process already has its copy of the database, and must be carried over too. One the old server didn't
    // answer any more is sent again below, as a client does after reconnecting.
    let over_sockets = tokio::spawn({
        let stop = stop.clone();
        async move {
            let mut sent = Vec::new();
            while !stop.load(Ordering::SeqCst) {
                let request = 100 + sent.len() as u64;
                let answer = try_ws_mutation(addr, "during-session", request, &format!("socket {request}")).await;
                sent.push((request, answer.filter(|a| a["success"] == true)));
            }
            sent
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // When the new process asks for the sockets, it has its copy of the database: the response of a mutation the old
    // server answers from then on is only in the old database, for the new process to carry over at the end.
    let (new, at_the_handover) =
        tokio::join!(take_over(dir.path(), addr, rxferrix::runtime::registered_tables()), async {
            at_handover.reached.await.unwrap();
            let response = ws_mutation(addr, "dedup-session", 8, "at the handover").await;
            at_handover.go_on.send(()).unwrap();
            response
        });
    let new = new.unwrap();
    assert_eq!(at_the_handover["success"], true, "{at_the_handover}");
    old.stopped.await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    for w in writers {
        w.await.unwrap();
    }
    let over_sockets = over_sockets.await.unwrap();
    let failures = failures.lock().unwrap().clone();
    assert!(failures.is_empty(), "{} request(s) failed: {:?}", failures.len(), &failures[..failures.len().min(3)]);
    // Every socket mutation again with its key: the ones that were answered get the same answer, the others run now
    // unless they had committed. Either way each ran exactly once: one todo with its text (`find` fails on two),
    // the one the answer names.
    let mut sent: Vec<(&str, u64, String, Option<Value>)> = vec![
        ("dedup-session", 7, "over the socket".into(), Some(first.clone())),
        ("dedup-session", 8, "at the handover".into(), Some(at_the_handover)),
    ];
    sent.extend(over_sockets.iter().map(|(r, answer)| ("during-session", *r, format!("socket {r}"), answer.clone())));
    for (session, request, text, answer) in &sent {
        let again = ws_mutation(addr, session, *request, text).await;
        assert_eq!(again["success"], true, "request {request}: {again}");
        if let Some(answer) = answer {
            let same = (&again["result"], &again["ts"]) == (&answer["result"], &answer["ts"]);
            assert!(same, "request {request} got another answer after the takeover: {again} for {answer}");
        }
        let todo = new.app.query::<todos::find>((text.clone(),)).await;
        let todo = todo.unwrap_or_else(|e| panic!("request {request} ({text}) didn't run exactly once: {e:#}"));
        assert_eq!(json!(todo.id.to_string()), again["result"], "request {request}");
    }
    assert_eq!(
        count(&new.app).await,
        50 + ok.load(Ordering::SeqCst) + over_sockets.len(),
        "every acknowledged write is there, and every socket mutation once"
    );
    // The client retries its mutation after reconnecting: answered from the dedup record, not run again.
    let before = count(&new.app).await;
    let retried = ws_mutation(addr, "dedup-session", 7, "over the socket").await;
    assert_eq!((retried["success"].clone(), retried["result"].clone()), (json!(true), first["result"].clone()));
    assert_eq!(count(&new.app).await, before, "the retried mutation didn't run twice");
    assert_eq!(ws_closed.await.unwrap(), 1012);
    assert!(!dir.path().join(takeover::STAGING_DIR).join("data.db").exists());
    assert!(dir.path().join(takeover::STAGING_DIR).join("previous").join("data.db").exists());

    // The new server carries on (commit ts after the old one's), and can itself be taken over.
    let before = count(&new.app).await;
    add(&reqwest::Client::new(), addr, "after the takeover").await.unwrap();
    // `--takeover=auto` probes first: the probe must not count as a takeover in progress.
    assert!(takeover::server_running(dir.path()).await);
    let newer = take_over(dir.path(), addr, rxferrix::runtime::registered_tables()).await.unwrap();
    new.stopped.await.unwrap();
    assert_eq!(count(&newer.app).await, before + 1);
    add(&reqwest::Client::new(), addr, "after the second takeover").await.unwrap();
    assert_eq!(count(&newer.app).await, before + 2);
}

/// `todos` with a stricter type: documents whose text starts with `legacy:` don't match. `changed_type` also changes
/// the rendered type (so the startup schema check revalidates the table).
fn stricter_todos(changed_type: bool) -> TableDef {
    let mut def = <todos::Todo as rxferrix::Table>::table_def();
    def.validate = |v| {
        if v["text"].as_str().is_some_and(|t| t.starts_with("legacy:")) {
            return Err("`legacy:` texts are not allowed any more".into());
        }
        rxferrix::__private::validate_doc::<todos::Todo>(v)
    };
    if changed_type {
        def.ts = || "{ text: string; done: boolean; createdBy: string | null; /* v2 */ }".to_string();
    }
    def
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_version_that_cant_serve_the_data_gives_up_and_the_old_server_carries_on() {
    let dir = tempfile::tempdir().unwrap();
    let old = start_old(dir.path()).await;
    let client = reqwest::Client::new();
    add(&client, old.addr, "legacy: an old document").await.unwrap();

    let err = take_over(dir.path(), old.addr, tables_with(stricter_todos(true))).await.err().expect("refused");
    let msg = format!("{err:#}");
    assert!(msg.contains("can't take over") && msg.contains("legacy:"), "{msg}");
    // Still serving, journal off again, nothing left behind; a later takeover can happen.
    add(&client, old.addr, "still served").await.unwrap();
    // The old server turns its journal off once it sees the new process's connection close, which can be just after
    // `take_over` returned.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while old.app.db().journal().is_enabled() {
        assert!(std::time::Instant::now() < deadline, "the old server's journal is still on 5 s after the refusal");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!dir.path().join(takeover::STAGING_DIR).exists());
    assert!(!old.stopped.is_finished());
    let new = take_over(dir.path(), old.addr, rxferrix::runtime::registered_tables()).await.unwrap();
    old.stopped.await.unwrap();
    assert_eq!(count(&new.app).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn documents_written_during_the_takeover_are_checked_against_the_new_type() {
    let dir = tempfile::tempdir().unwrap();
    let old = start_old(dir.path()).await;
    let addr = old.addr;
    for i in 0..20 {
        add(&reqwest::Client::new(), addr, &format!("fine {i}")).await.unwrap();
    }
    // The old server keeps writing documents the new type refuses while the new process catches up. (Same rendered
    // type: the copy's schema check passes; the replayed documents are what fail.)
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let s = stop.clone();
    let writer = tokio::spawn(async move {
        let client = reqwest::Client::new();
        let mut n = 0;
        while !s.load(Ordering::SeqCst) {
            let _ = add(&client, addr, &format!("legacy: {n}")).await;
            n += 1;
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = take_over(dir.path(), addr, tables_with(stricter_todos(false))).await.err().expect("refused");
    stop.store(true, Ordering::SeqCst);
    writer.await.unwrap();
    let msg = format!("{err:#}");
    assert!(msg.contains("doesn't match the table's type"), "{msg}");
    add(&reqwest::Client::new(), addr, "still served").await.unwrap();
    assert!(!old.stopped.is_finished());
}

#[test]
fn an_interrupted_swap_is_finished_on_the_next_start() {
    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join(takeover::STAGING_DIR);
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(staging.join("data.db"), b"the new copy").unwrap();
    std::fs::write(staging.join("swapping"), b"").unwrap();
    takeover::recover(dir.path()).unwrap();
    assert_eq!(std::fs::read(dir.path().join("data.db")).unwrap(), b"the new copy");
    assert!(!staging.join("swapping").exists());
    // Nothing to do the next time.
    takeover::recover(dir.path()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_opens_a_copy_like_a_takeover_while_the_server_runs() {
    let dir = tempfile::tempdir().unwrap();
    let old = start_old(dir.path()).await;
    add(&reqwest::Client::new(), old.addr, "x").await.unwrap();
    let report = takeover::check(dir.path()).await.unwrap();
    assert!(report.ts > 0 && report.migrating.is_empty(), "{report:?}");
    assert!(
        std::fs::read_dir(dir.path()).unwrap().all(|e| !e.unwrap().file_name().to_string_lossy().starts_with("check-"))
    );
    // A takeover without a running server says so.
    drop(old);
    let other = tempfile::tempdir().unwrap();
    let err = takeover::take_over(other.path(), &[]).await.err().unwrap();
    assert!(format!("{err:#}").contains("no running server to take over"), "{err:#}");
}

/// A takeover onto data with a pending `#[migration(on_read)]`: the table stays migrating (the schema check isn't
/// repeated), typed reads work at once, and the migration runs on the new server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_keeps_a_pending_migration_pending_and_reads_working() {
    use crate::migrations::m::{add_note, note_tags, notes};
    let dir = tempfile::tempdir().unwrap();
    {
        let app = App::open(dir.path(), AppOptions { dev: true, ..Default::default() }).await.unwrap();
        for (title, tag) in [("a", "x"), ("b", "y")] {
            app.mutation::<add_note>((title.to_string(), vec![tag.to_string()])).await.unwrap();
        }
    }
    crate::migrations::rewrite_documents(dir.path(), "mig_notes", |doc| {
        let tag = doc["tags"][0].clone();
        doc.remove("tags");
        doc.insert("tag".into(), tag);
    });
    let old = start_old(dir.path()).await;
    assert!(old.app.db().catalog().is_migrating("mig_notes"));
    let new = take_over(dir.path(), old.addr, rxferrix::runtime::registered_tables()).await.unwrap();
    old.stopped.await.unwrap();
    assert!(new.app.db().catalog().is_migrating("mig_notes"));
    let expected = vec![("a".to_string(), vec!["x".to_string()]), ("b".to_string(), vec!["y".to_string()])];
    assert_eq!(new.app.query::<notes>(()).await.unwrap(), expected);
    let r = new.app.run_migration::<note_tags>(Default::default()).await.unwrap();
    assert_eq!(r.schema_check.as_deref(), Some("passed"));
    assert!(!new.app.db().catalog().is_migrating("mig_notes"));
}

/// The journal moves with the data: commits made before and during the takeover that weren't replicated yet ship from
/// the new process, in the same generation, with no gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unshipped_commits_ship_from_the_new_process() {
    use rxferrix::ops::OpsOptions;
    use rxferrix::ops::backup::BackupTarget;
    use rxferrix::ops::replicate::{self, ReplicationOptions};
    let dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let target = BackupTarget::parse(target_dir.path().to_str().unwrap(), dir.path()).unwrap();
    let replication = || {
        let mut r = ReplicationOptions::with_target(target.clone());
        r.background = false;
        Some(r)
    };
    let options = |prechecked_schema| AppOptions {
        dev: true,
        prechecked_schema,
        ops: OpsOptions { replication: replication(), ..Default::default() },
        ..Default::default()
    };
    let lock = DirLock::acquire(dir.path()).unwrap();
    let app = App::open(dir.path(), options(None)).await.unwrap();
    let old = serve(dir.path(), lock, app, Listen::Http("127.0.0.1:0".parse().unwrap()), Vec::new()).await;
    old.app.replication().unwrap().sync_now(&old.app).await.unwrap();
    let generation = old.app.replication().unwrap().status(&old.app).await.generation.unwrap();
    let client = reqwest::Client::new();
    for i in 0..5 {
        add(&client, old.addr, &format!("before {i}")).await.unwrap();
    }
    // Writes keep coming while the new process copies and catches up.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (client, addr, stop) = (client.clone(), old.addr, stop.clone());
        tokio::spawn(async move {
            let mut n = 0;
            while !stop.load(Ordering::SeqCst) {
                if add(&client, addr, &format!("during {n}")).await.is_ok() {
                    n += 1;
                }
            }
        })
    };
    let addr = old.addr;
    let incoming =
        takeover::take_over_with(dir.path(), &[("main".to_string(), addr)], rxferrix::runtime::registered_tables())
            .await
            .unwrap();
    stop.store(true, Ordering::SeqCst);
    old.stopped.await.unwrap();
    let app = App::open(dir.path(), options(incoming.migrating)).await.unwrap();
    let new = serve(dir.path(), incoming.lock, app, Listen::Http(addr), incoming.listeners).await;
    // Its last request may wait in the handed-over socket for the new server.
    tokio::time::timeout(Duration::from_secs(30), writer).await.expect("the writer finishes").unwrap();
    let rep = new.app.replication().unwrap();
    rep.sync_now(&new.app).await.unwrap();
    let status = rep.status(&new.app).await;
    assert_eq!(status.generation.as_deref(), Some(generation.as_str()), "the same generation goes on");
    let latest = new.app.db().write_log().latest();
    assert_eq!((status.shipped_ts, status.lag_commits), (latest, 0));
    let gens = replicate::list_generations(&target).await.unwrap();
    assert_eq!(gens.len(), 1);
    let g = &gens[0];
    let mut next = g.snapshots[0].ts + 1;
    for seg in &g.segments {
        assert!(seg.from <= next && seg.to >= next - 1, "no gap before ts {next}: {:?}", g.segments);
        next = next.max(seg.to + 1);
    }
    assert_eq!(next, latest + 1, "every commit shipped");
}
