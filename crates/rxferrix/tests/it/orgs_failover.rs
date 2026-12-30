//! Orgs that go to another server when theirs is gone (`rxferrix::orgs::Failover`), without losing a write that was
//! answered.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rxferrix::FunctionRef;
use rxferrix::orgs::servers::{self, PRIMARY};
use rxferrix::orgs::{Failover, OrgsConfig};
use serde_json::json;

use crate::orgs::{app, config, until};
use crate::orgs_servers::{Client, Primary, at, fleet, has_dir, notes, server, write_through};

fn covered(after: Duration) -> OrgsConfig {
    config().failover(Failover { after })
}

/// Never by itself.
const NEVER: Duration = Duration::from_secs(3600);

impl Primary {
    /// Wait until the org's standby has everything; which server that is.
    async fn in_sync(&self, org: &str) -> String {
        until("the standby is in sync", async || self.row(org).await.in_sync).await;
        self.row(org).await.standby.expect("in sync, with no standby")
    }

    async fn create_on(&self, org: &str, server: &str, token: &str) {
        self.http.ok("mutation", &app::create::path(), json!({ "org": org }), token).await;
        at(self.addr, org).ok("mutation", &app::add::path(), json!({ "text": "first" }), token).await;
        if self.row(org).await.server != server {
            self.moved(org, server).await;
        }
    }
}

fn copy_of(dir: &std::path::Path, org: &str) -> Option<std::path::PathBuf> {
    let entries = std::fs::read_dir(dir.join("orgs-standby")).into_iter().flatten().flatten();
    entries.map(|e| e.path()).find(|p| p.file_stem().is_some_and(|stem| stem == org))
}

#[track_caller]
fn all_there_once(notes: Vec<String>, clients: &[Client], others: &[&str]) {
    let mut there: BTreeMap<String, usize> = BTreeMap::new();
    for note in notes {
        *there.entry(note).or_default() += 1;
    }
    for text in clients.iter().flat_map(|c| &c.acked) {
        assert_eq!(there.remove(text), Some(1), "{text}");
    }
    for other in others {
        assert_eq!(there.remove(*other), Some(1), "{other}");
    }
    assert_eq!(there, BTreeMap::new(), "nothing else");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_org_goes_to_its_standby_when_its_server_is_gone() {
    let p = Primary::start(covered(Duration::from_secs(1))).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    let to = p.in_sync("acme").await;
    assert_eq!(to, "c", "rather than the primary");
    assert!(copy_of(b.dir.path(), "acme").is_none());
    // Files from before and after the copy, one of them deleted again, and a job that is due once it has moved.
    let org = b.f.app.org_app("acme").await.unwrap();
    let file = org.action::<app::save>(()).await.unwrap();
    org.mutation::<app::add_later>(("later".to_string(), 3000)).await.unwrap();
    drop(org);
    let everywhere = [p.addr, c.f.addr];
    let stop = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..6)
        .map(|i| {
            let url = format!("ws://{}/api/orgs/acme", everywhere[i % 2]);
            tokio::spawn(write_through(url, ann.clone(), format!("client-{i}"), stop.clone()))
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // An org that nobody uses goes along.
    p.create_on("globex", "b", &ann).await;
    p.in_sync("globex").await;
    let dir = b.stop().await;
    until("the orgs are on other servers", async || {
        p.row("acme").await.server == to && p.row("globex").await.server != "b"
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    let clients: Vec<Client> =
        futures::future::join_all(clients).await.into_iter().map(|client| client.unwrap()).collect();
    println!("the longest took {:?}", clients.iter().map(|c| c.longest).max().unwrap());
    let has = &c.f.app;
    until("the job has run", async || notes(has, "acme").await.contains(&"later".to_string())).await;
    all_there_once(notes(has, "acme").await, &clients, &["first", "later"]);
    let url = has.org_app("acme").await.unwrap().query::<app::file_url>((file,)).await.unwrap().unwrap();
    let got = reqwest::get(format!("http://{}{}", p.addr, &url[url.find("/api/orgs/").unwrap()..])).await.unwrap();
    assert_eq!(got.bytes().await.unwrap(), &b"contents"[..]);
    assert_eq!(at(p.addr, "globex").ok("query", &app::notes::path(), json!({}), &ann).await, json!(["first"]));
    assert_eq!(p.in_sync("acme").await, PRIMARY, "the only one left");

    // It is back: what it had is put away, and it has copies of others.
    let b = p.member_in(dir, server("b", "default")).await;
    until("the old copies are put away", async || !b.has("acme") && !b.has("globex")).await;
    // The primary's orgs are moved to where they are covered.
    p.http.ok("mutation", &app::create::path(), json!({ "org": "hooli" }), &ann).await;
    assert_ne!(p.row("hooli").await.server, PRIMARY);
    at(p.addr, "hooli").ok("mutation", &app::add::path(), json!({ "text": "first" }), &ann).await;
    p.moved("hooli", PRIMARY).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(p.row("hooli").await.server, PRIMARY, "an administrator wants it there");
    p.t.mutation::<app::put_in>(("hooli".to_string(), None)).await.unwrap();
    until("it is moved", async || p.row("hooli").await.server != PRIMARY).await;
    p.in_sync("hooli").await;
    b.stop().await;
    c.stop().await;
}

/// The org's server is there all the time, and doesn't know that the org is another's now: whatever it answers counts.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_lost_an_org_unawares_answers_nothing() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let d = p.member("d", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    p.in_sync("acme").await;
    let everywhere = [p.addr, b.f.addr, c.f.addr, d.f.addr];
    let stop = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..12)
        .map(|i| {
            let url = format!("ws://{}/api/orgs/acme", everywhere[i % 4]);
            tokio::spawn(write_through(url, ann.clone(), format!("client-{i}"), stop.clone()))
        })
        .collect();
    let mut times = 0;
    let started = std::time::Instant::now();
    while times < 5 {
        assert!(started.elapsed() < Duration::from_secs(40), "only {times} times");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let row = p.row("acme").await;
        if row.server == PRIMARY {
            p.moved("acme", "b").await;
            continue;
        }
        let to = p.t.action::<servers::fail_over>(("acme".to_string(), row.epoch)).await.unwrap();
        if row.in_sync && to.is_some() {
            times += 1;
        }
    }
    stop.store(true, Ordering::SeqCst);
    let clients: Vec<Client> =
        futures::future::join_all(clients).await.into_iter().map(|client| client.unwrap()).collect();
    let acked: usize = clients.iter().map(|c| c.acked.len()).sum();
    let longest = clients.iter().map(|c| c.longest).max().unwrap();
    println!("{times} times, {acked} writes, the longest took {longest:?}");
    // (An org also comes back to a server that is still closing what it had: nothing may hold that up.)
    assert!(longest < Duration::from_secs(5), "{longest:?}");
    let on = p.row("acme").await.server;
    let has = [(PRIMARY, p.t.app()), ("b", &b.f.app), ("c", &c.f.app), ("d", &d.f.app)];
    let has = has.into_iter().find(|(name, _)| *name == on).unwrap().1;
    all_there_once(notes(has, "acme").await, &clients, &["first"]);
    for member in [b, c, d] {
        member.stop().await;
    }
}

/// Without its standby an org goes on, and isn't given to a copy that lacks something; the copy is brought up to date
/// once the standby is back.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_fell_behind_is_never_used() {
    let p = Primary::start(covered(Duration::from_secs(1))).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    assert_eq!(p.in_sync("acme").await, "c");
    p.as_admin::<servers::drain>((PRIMARY.to_string(), true)).await.unwrap();
    let marker = copy_of(c.dir.path(), "acme").unwrap().join("standby.json");
    let made = std::fs::read(&marker).unwrap();
    let write = async |text: &str| {
        at(p.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": text }), &ann).await;
    };
    write("both").await;
    let c = c.stop().await;
    let started = std::time::Instant::now();
    write("alone").await;
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    assert!(!p.row("acme").await.in_sync);
    // Its server is gone now, too, and only the other comes back.
    let b = b.stop().await;
    let c = p.member_in(c, server("c", "default")).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let row = p.row("acme").await;
    assert_eq!((row.server.as_str(), row.standby.as_deref(), row.in_sync), ("b", Some("c"), false));
    assert_eq!(at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await.0, 503);

    let b = p.member_in(b, server("b", "default")).await;
    until("the org is there again", async || {
        at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await.0 == 200
    })
    .await;
    p.in_sync("acme").await;
    assert_eq!(std::fs::read(&marker).unwrap(), made, "it got only what it lacked");
    write("both again").await;
    b.stop().await;
    p.is_on("acme", "c").await;
    assert_eq!(notes(&c.f.app, "acme").await, ["first", "both", "alone", "both again"]);
    c.stop().await;
}

/// Orgs that nobody uses get a copy as well, and go along.
#[tokio::test(flavor = "multi_thread")]
async fn closed_orgs_are_covered() {
    const ORGS: usize = 12;
    let p = Primary::start(covered(Duration::from_secs(1)).idle(Duration::from_millis(200))).await;
    let (ann, _) = p.user("ann").await;
    let b = p.member("b", "default").await;
    // Nobody can be the standby yet.
    p.as_admin::<servers::drain>((PRIMARY.to_string(), true)).await.unwrap();
    let names: Vec<String> = (0..ORGS).map(|n| format!("org-{n}")).collect();
    for org in &names {
        p.create_on(org, "b", &ann).await;
    }
    until("all are closed", async || b.f.app.org_stats().open == 0).await;
    let c = p.member("c", "default").await;
    until("all have a copy", async || {
        let rows = p.t.query::<fleet::rows>(()).await.unwrap();
        rows.iter().all(|org| org.in_sync && org.standby.as_deref() == Some("c"))
    })
    .await;
    until("all are closed again", async || b.f.app.org_stats().open == 0).await;
    b.stop().await;
    for org in &names {
        p.is_on(org, "c").await;
        assert_eq!(notes(&c.f.app, org).await, ["first"]);
        assert!(has_dir(c.dir.path(), org) && copy_of(c.dir.path(), org).is_none());
    }
    c.stop().await;
}

/// A server that comes back without its data takes nothing from an older replica while there is a copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_lost_its_disk_leaves_the_org_to_the_copy() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    p.in_sync("acme").await;
    at(p.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": "last" }), &ann).await;
    let dir = b.stop().await;
    let place = dir.path().join("orgs").join(p.row("acme").await.dir);
    std::fs::rename(&place, dir.path().join("lost")).unwrap();
    let b = p.member_in(dir, server("b", "default")).await;
    until("the org is there again", async || {
        let (status, body) = at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await;
        assert!(status != 200 || body["value"] == json!(["first", "last"]), "{body}");
        status == 200
    })
    .await;
    b.stop().await;
}

/// A server in a list that all have (`serve --servers`) comes back under its name with a new disk: it has orgs again,
/// and those that it had are where their copies are.
#[tokio::test(flavor = "multi_thread")]
async fn a_listed_server_comes_back_with_an_empty_disk() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    for (org, on) in [("acme", "b"), ("globex", "c")] {
        p.create_on(org, on, &ann).await;
        p.in_sync(org).await;
    }
    b.stop().await;
    let new = rxferrix::orgs::servers::ServerOptions { listed: true, ..server("b", "default") };
    let b = p.member_in(crate::follow::follower_dir(&p.t), new).await;
    for org in ["acme", "globex"] {
        until("the org is there again", async || {
            let (status, body) = at(p.addr, org).call("query", &app::notes::path(), json!({}), Some(&ann)).await;
            assert!(status != 200 || body["value"] == json!(["first"]), "{body}");
            status == 200
        })
        .await;
        p.in_sync(org).await;
    }
    // It serves orgs like any other.
    p.create_on("hooli", "b", &ann).await;
    assert_eq!(notes(&b.f.app, "hooli").await, ["first"]);
    b.stop().await;
    c.stop().await;
}
