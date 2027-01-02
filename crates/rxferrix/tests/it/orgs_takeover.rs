//! `serve --takeover` with orgs (`rxferrix::orgs`): each org's database is checked before the running server hands
//! over, and goes on where it was in the new one.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rxferrix::ops::takeover;
use rxferrix::runtime::App;
use rxferrix::{FunctionRef, TableDef};
use serde_json::json;

use crate::authkit::Http;
use crate::orgs::{app, config, options, until};
use crate::orgs_keep::{keys, replicated};
use crate::replication::FlakyStore;
use crate::takeover::{start_old_with, take_over_as};

async fn create(main: &App, name: &str, text: &str) {
    main.mutation::<app::create_empty>((name.to_string(),)).await.unwrap();
    add(main, name, text).await;
}

async fn add(main: &App, name: &str, text: &str) {
    main.org_app(name).await.unwrap().mutation::<app::add>((text.to_string(),)).await.unwrap();
}

async fn notes(main: &App, name: &str) -> Vec<String> {
    main.org_app(name).await.unwrap().query::<app::notes>(()).await.unwrap()
}

/// The registered tables, with one that refuses notes that start with `legacy:`.
fn stricter(changed_type: bool, validate: fn(&serde_json::Value) -> Result<(), String>) -> Vec<TableDef> {
    let mut tables = rxferrix::runtime::registered_tables();
    let notes = tables.iter_mut().find(|t| t.name == "org_notes").unwrap();
    notes.validate = validate;
    if changed_type {
        notes.ts = || "{ text: string; by: string | null; /* v2 */ }".to_string();
    }
    tables
}

fn no_legacy(note: &serde_json::Value) -> Result<(), String> {
    match note["text"].as_str().is_some_and(|t| t.starts_with("legacy:")) {
        true => Err("`legacy:` notes are not allowed any more".into()),
        false => Ok(()),
    }
}

async fn refused(dir: &Path, addr: SocketAddr, tables: Vec<TableDef>) -> String {
    let refused = take_over_as(dir, addr, tables, options(config())).await.err().expect("refused");
    format!("{refused:#}")
}

/// Clients write to their orgs all along: what was acknowledged is there, once, and nothing else is refused than what
/// the old server gets while it closes the orgs. Commits the bucket didn't take from the old server come from the
/// new one, though nobody uses that org.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orgs_go_on_in_the_new_process() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FlakyStore::default());
    let old = start_old_with(dir.path(), replicated(config(), &store)).await;
    old.app.start_scheduler().await.unwrap();
    let addr = old.addr;
    create(&old.app, "quiet", "shipped").await;
    until("shipped", async || !keys(&store, "/orgs/quiet.").await.is_empty()).await;
    let tokens = Http::new(addr).sign_up("ann@example.com", "a long enough password").await;
    let ann = tokens["accessToken"].as_str().unwrap().to_string();
    for name in ["acme", "globex"] {
        Http::new(addr).ok("mutation", &app::create::path(), json!({ "org": name }), &ann).await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = ["acme", "globex"]
        .into_iter()
        .map(|name| {
            let (stop, ann) = (stop.clone(), ann.clone());
            tokio::spawn(async move {
                let mut http = Http::new(addr);
                http.base = format!("{}/api/orgs/{name}", http.base);
                let (mut written, mut gap) = (Vec::new(), Duration::ZERO);
                let mut last = Instant::now();
                while !stop.load(Ordering::SeqCst) {
                    let text = format!("{name} {}", written.len());
                    let (status, body) =
                        http.call("mutation", &app::add::path(), json!({ "text": text }), Some(&ann)).await;
                    match status {
                        200 => {
                            written.push(text);
                            gap = gap.max(last.elapsed());
                            last = Instant::now();
                        }
                        503 => tokio::time::sleep(Duration::from_millis(5)).await,
                        _ => panic!("{status} {body}"),
                    }
                }
                (name, written, gap)
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(200)).await;
    // An org's first use asks the bucket for a replica: before it fails.
    for name in ["acme", "globex"] {
        until("written to", async || !notes(&old.app, name).await.is_empty()).await;
    }
    store.mode.store(1, Ordering::SeqCst);
    let shipped = keys(&store, "/orgs/quiet.").await.len();
    add(&old.app, "quiet", "not shipped").await;

    let started = Instant::now();
    let tables = rxferrix::runtime::registered_tables();
    let new = take_over_as(dir.path(), addr, tables, replicated(config(), &store)).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(8), "didn't wait for the bucket: {:?}", started.elapsed());
    old.stopped.await.unwrap();
    new.app.start_scheduler().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    for writer in writers {
        let (name, written, gap) = writer.await.unwrap();
        println!("{name}: {} notes, at most {gap:?} without one", written.len());
        assert_eq!(notes(&new.app, name).await, written);
    }
    store.mode.store(0, Ordering::SeqCst);
    new.app.db().clock().advance(Duration::from_secs(61));
    until("shipped by the new one", async || keys(&store, "/orgs/quiet.").await.len() > shipped).await;
    new.app.close_orgs().await;
}

/// An org with documents the new version can't read stops it before the running server is told anything, unless it was
/// last opened with the same tables: then it isn't even copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_org_the_new_version_cant_open_stops_the_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let old = start_old_with(dir.path(), options(config())).await;
    create(&old.app, "fine", "a note").await;
    create(&old.app, "acme", "legacy: a note").await;
    old.app.mutation::<app::create_empty>(("unused".to_string(),)).await.unwrap();

    let message = refused(dir.path(), old.addr, stricter(true, no_legacy)).await;
    assert!(message.contains("can't take over") && message.contains("org `acme`"), "{message}");
    assert!(message.contains("notes are not allowed any more") && !message.contains("`fine`"), "{message}");
    assert!(!dir.path().join(takeover::STAGING_DIR).exists());
    add(&old.app, "acme", "still served").await;
    let report = takeover::check(dir.path()).await.unwrap();
    assert_eq!((report.orgs, report.orgs_migrating.len()), (2, 0));

    let new = take_over_as(dir.path(), old.addr, stricter(false, no_legacy), options(config())).await.unwrap();
    old.stopped.await.unwrap();
    assert_eq!(notes(&new.app, "acme").await, ["legacy: a note", "still served"]);
    new.app.close_orgs().await;
}

/// A document written to an org after its copy was made is looked at before the handover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_org_written_to_during_the_takeover_is_checked_again() {
    static CHECKING: AtomicBool = AtomicBool::new(false);
    static WRITTEN: AtomicBool = AtomicBool::new(false);
    fn slow(note: &serde_json::Value) -> Result<(), String> {
        CHECKING.store(true, Ordering::SeqCst);
        while !WRITTEN.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        no_legacy(note)
    }
    let dir = tempfile::tempdir().unwrap();
    let old = start_old_with(dir.path(), options(config())).await;
    create(&old.app, "acme", "a note").await;
    let (message, ()) = tokio::join!(refused(dir.path(), old.addr, stricter(true, slow)), async {
        until("the copy is checked", async || CHECKING.load(Ordering::SeqCst)).await;
        add(&old.app, "acme", "legacy: written meanwhile").await;
        WRITTEN.store(true, Ordering::SeqCst);
    });
    assert!(message.contains("org `acme`") && message.contains("not allowed any more"), "{message}");
    assert!(!old.stopped.is_finished());
    old.app.close_orgs().await;
}
