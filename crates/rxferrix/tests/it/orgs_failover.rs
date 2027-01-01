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

/// A server that reaches neither the org's standby nor the primary can't tell whether the org is still its own: it
/// closes it all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_is_cut_off_can_close_its_orgs() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    p.in_sync("acme").await;
    let Primary { t, feed, .. } = p;
    feed.stop().await;
    drop(c.listener);
    c.f.app.close_orgs().await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let closing = tokio::time::timeout(Duration::from_secs(30), b.f.app.close_orgs()).await;
    assert!(closing.is_ok(), "it waits for good");
    drop(t);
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

/// Notes every state of an org's row in which no other server had every write.
struct Watched {
    task: tokio::task::JoinHandle<Vec<String>>,
    stop: Arc<AtomicBool>,
}

impl Primary {
    fn watch(&self, org: &'static str) -> Watched {
        let (app, stop) = (self.t.app().clone(), Arc::new(AtomicBool::new(false)));
        let stopping = stop.clone();
        let task = tokio::spawn(async move {
            let mut alone = Vec::new();
            while !stopping.load(Ordering::SeqCst) {
                let rows = app.query::<fleet::rows>(()).await.unwrap();
                let row = rows.into_iter().find(|row| row.name == org).unwrap();
                if !row.in_sync {
                    alone.push(format!("on {}, copy on {:?}", row.server, row.standby));
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            alone.dedup();
            alone
        });
        Watched { task, stop }
    }

    fn writers(&self, org: &str, token: &str, n: usize, to: &[std::net::SocketAddr]) -> Writers {
        let stop = Arc::new(AtomicBool::new(false));
        let write = |i: usize| {
            let url = format!("ws://{}/api/orgs/{org}", to[i % to.len()]);
            tokio::spawn(write_through(url, token.to_string(), format!("client-{i}"), stop.clone()))
        };
        Writers { clients: (0..n).map(write).collect(), stop }
    }
}

impl Watched {
    async fn never_alone(self) {
        self.stop.store(true, Ordering::SeqCst);
        assert_eq!(self.task.await.unwrap(), Vec::<String>::new());
    }
}

struct Writers {
    clients: Vec<tokio::task::JoinHandle<Client>>,
    stop: Arc<AtomicBool>,
}

impl Writers {
    async fn done(self) -> Vec<Client> {
        self.stop.store(true, Ordering::SeqCst);
        futures::future::join_all(self.clients).await.into_iter().map(|client| client.unwrap()).collect()
    }
}

fn copy_made(dir: &std::path::Path, org: &str) -> Vec<u8> {
    std::fs::read(copy_of(dir, org).unwrap().join("standby.json")).unwrap()
}

/// A server that is to go keeps its copies until others have them: there is one with every write all the time.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_stays_until_there_is_another() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    assert_eq!(p.in_sync("acme").await, "c");
    let d = p.member("d", "default").await;
    let watched = p.watch("acme");
    let writers = p.writers("acme", &ann, 6, &[p.addr, b.f.addr]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    p.as_admin::<servers::drain>(("c".to_string(), true)).await.unwrap();
    until("there is another copy", async || p.row("acme").await.standby.as_deref() == Some("d")).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let clients = writers.done().await;
    let longest = clients.iter().map(|c| c.longest).max().unwrap();
    println!("{} writes, the longest took {longest:?}", clients.iter().map(|c| c.acked.len()).sum::<usize>());
    assert!(longest < Duration::from_secs(1), "{longest:?}");
    watched.never_alone().await;
    c.stop().await;

    // The server that has it now, and the owner, go on with that copy when they start again.
    let made = copy_made(d.dir.path(), "acme");
    let d = p.member_in(d.stop().await, server("d", "default")).await;
    p.in_sync("acme").await;
    let write = async |text: &str| {
        at(p.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": text }), &ann).await;
    };
    write("both again").await;
    let watched = p.watch("acme");
    let b = p.member_in(b.stop().await, server("b", "default")).await;
    until("the org is there again", async || {
        at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await.0 == 200
    })
    .await;
    write("and again").await;
    watched.never_alone().await;
    assert_eq!(copy_made(d.dir.path(), "acme"), made, "it got only what it lacked");

    // Its server loses its disk.
    drop(b.stop().await);
    let epoch = p.row("acme").await.epoch;
    p.t.action::<servers::fail_over>(("acme".to_string(), epoch)).await.unwrap().unwrap();
    all_there_once(notes(&d.f.app, "acme").await, &clients, &["first", "both again", "and again"]);
    d.stop().await;
}

/// An org's copy stays where it is when the org moves, and goes on from there; if it moves to its copy, there is another
/// first.
#[tokio::test(flavor = "multi_thread")]
async fn an_org_that_moves_keeps_its_copy() {
    let p = Primary::start(covered(NEVER)).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    assert_eq!(p.in_sync("acme").await, "c");
    let d = p.member("d", "default").await;
    let made = copy_made(c.dir.path(), "acme");
    let watched = p.watch("acme");
    let writers = p.writers("acme", &ann, 6, &[p.addr, b.f.addr, c.f.addr, d.f.addr]);
    for to in ["d", "b", "d"] {
        tokio::time::sleep(Duration::from_millis(300)).await;
        p.moved("acme", to).await;
        assert_eq!(p.row("acme").await.standby.as_deref(), Some("c"));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(copy_made(c.dir.path(), "acme"), made, "no other copy was made");
    // To its copy, and on.
    for to in ["c", "b", "c", "d"] {
        p.moved("acme", to).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let clients = writers.done().await;
    println!("the longest took {:?}", clients.iter().map(|c| c.longest).max().unwrap());
    watched.never_alone().await;
    drop(d.stop().await);
    let row = p.row("acme").await;
    p.t.action::<servers::fail_over>(("acme".to_string(), row.epoch)).await.unwrap().unwrap();
    let has = [(PRIMARY, p.t.app()), ("b", &b.f.app), ("c", &c.f.app)];
    let has = has.into_iter().find(|(name, _)| Some(*name) == row.standby.as_deref()).unwrap().1;
    all_there_once(notes(has, "acme").await, &clients, &["first"]);
    b.stop().await;
    c.stop().await;
}

/// Orgs that nobody uses are opened for it.
#[tokio::test(flavor = "multi_thread")]
async fn copies_of_closed_orgs_go_elsewhere_too() {
    const ORGS: usize = 12;
    let p = Primary::start(covered(NEVER).idle(Duration::from_millis(200))).await;
    let (ann, _) = p.user("ann").await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    for n in 0..ORGS {
        p.create_on(&format!("org-{n}"), "b", &ann).await;
        assert_eq!(p.in_sync(&format!("org-{n}")).await, "c");
    }
    until("all are closed", async || b.f.app.org_stats().open == 0).await;
    let d = p.member("d", "default").await;
    let watched = p.watch("org-7");
    p.as_admin::<servers::drain>(("c".to_string(), true)).await.unwrap();
    until("all have another copy", async || {
        let rows = p.t.query::<fleet::rows>(()).await.unwrap();
        rows.iter().all(|org| org.in_sync && org.standby.as_deref() == Some("d"))
    })
    .await;
    watched.never_alone().await;
    until("all are closed again", async || b.f.app.org_stats().open == 0).await;
    for member in [b, c, d] {
        member.stop().await;
    }
}

/// The server that is getting another copy goes, and then the one that has the copy goes while the next one gets it.
#[tokio::test(flavor = "multi_thread")]
async fn another_copy_can_fail() {
    let p = Primary::start(covered(Duration::from_secs(1))).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.create_on("acme", "b", &ann).await;
    assert_eq!(p.in_sync("acme").await, "c");
    // Enough for a copy to take a moment.
    for n in 0..60 {
        let text = format!("{n}-{}", "x".repeat(500_000));
        at(p.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": text }), &ann).await;
    }
    let d = p.member("d", "default").await;
    let watched = p.watch("acme");
    let writers = p.writers("acme", &ann, 4, &[p.addr, c.f.addr]);
    let seen = async |what: &str, is: &dyn Fn(&rxferrix::orgs::Org) -> bool| {
        let mut commits = p.t.app().db().write_log().subscribe();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !is(&p.row("acme").await) {
                commits.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}"));
    };
    p.as_admin::<servers::drain>(("c".to_string(), true)).await.unwrap();
    seen("d is the next", &|row| row.next_standby.as_deref() == Some("d")).await;
    let d = d.stop().await;
    // Meanwhile the old one goes on; then it is the primary's turn.
    seen("another is the next", &|row| {
        row.next_standby.as_deref() == Some(PRIMARY) || row.standby.as_deref() == Some(PRIMARY)
    })
    .await;
    seen("the primary has the copy", &|row| row.in_sync && row.standby.as_deref() == Some(PRIMARY)).await;
    watched.never_alone().await;

    let d = p.member_in(d, server("d", "default")).await;
    p.as_admin::<servers::drain>(("c".to_string(), false)).await.unwrap();
    p.as_admin::<servers::drain>((PRIMARY.to_string(), true)).await.unwrap();
    seen("there is a next one", &|row| row.next_standby.is_some()).await;
    // Its own server goes at any moment of that.
    b.stop().await;
    seen("the org has settled elsewhere", &|row| {
        row.in_sync && row.moving_to.is_none() && row.server != "b" && row.server != PRIMARY
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let clients = writers.done().await;
    let on = p.row("acme").await.server;
    let has = [(PRIMARY, p.t.app()), ("c", &c.f.app), ("d", &d.f.app)];
    let has = has.into_iter().find(|(name, _)| *name == on).unwrap().1;
    let mut there = notes(has, "acme").await;
    there.retain(|note| note.len() < 1000);
    all_there_once(there, &clients, &["first"]);
    c.stop().await;
    d.stop().await;
}
