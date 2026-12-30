//! Orgs on several servers (`rxferrix::orgs::servers`): every server serves every org, and an org moves from one to
//! another while it is used.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rxferrix::auth::Identity;
use rxferrix::ops::follow::Role;
use rxferrix::orgs::proxy::Listener;
use rxferrix::orgs::servers::{self, ServerOptions};
use rxferrix::orgs::{Org, OrgsConfig};
use rxferrix::runtime::{App, AppOptions};
use rxferrix::testing::{AssertUserError, TestApp};
use rxferrix::{FunctionRef, MutationFunction};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::authkit::{Http, Ws, code_of, token};
use crate::follow::{Following, feed_at, follower_dir, follower_opened, local, options as following};
use crate::orgs::{app, config, options, until};

mod fleet {
    use rxferrix::orgs::Org;
    use rxferrix::orgs::servers::OrgServer;
    use rxferrix::prelude::*;

    #[internal_query]
    pub async fn servers(ctx: &QueryCtx) -> Result<Vec<OrgServer>> {
        Ok(ctx.db.query::<OrgServer>().collect().await?.into_iter().map(|s| s.value).collect())
    }

    #[internal_query]
    pub async fn rows(ctx: &QueryCtx) -> Result<Vec<Org>> {
        Ok(ctx.db.query::<Org>().collect().await?.into_iter().map(|org| org.value).collect())
    }
}

fn server(name: &str, group: &str) -> ServerOptions {
    let mut server = ServerOptions::new(name, format!("id of {name}"));
    (server.group, server.report_every) = (group.into(), Duration::from_millis(100));
    server
}

struct Primary {
    t: TestApp,
    _feed: rxferrix::ops::follow::Feed,
    feed: SocketAddr,
    addr: SocketAddr,
    http: Http,
    orgs: OrgsConfig,
}

struct Member {
    f: Following,
    dir: tempfile::TempDir,
    _listener: Listener,
}

impl Primary {
    async fn start(orgs: OrgsConfig) -> Primary {
        let main = server(servers::PRIMARY, servers::DEFAULT_GROUP);
        let options = AppOptions { role: Role::Primary, org_server: Some(main), ..options(orgs.clone()) };
        let t = TestApp::with_options(options).await.unwrap();
        t.start_scheduler().await.unwrap();
        let addr = t.serve().await.unwrap();
        let feed = feed_at(&t, local()).await;
        Primary { feed: feed.addr, _feed: feed, addr, http: Http::new(addr), t, orgs }
    }

    async fn member(&self, name: &str, group: &str) -> Member {
        let member = self.member_in(follower_dir(&self.t), server(name, group)).await;
        self.knows(name).await;
        member
    }

    async fn member_in(&self, dir: tempfile::TempDir, mut server: ServerOptions) -> Member {
        let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
        server.address = Some(listener.local_addr().unwrap().to_string());
        let options = AppOptions { role: Role::Follower, org_server: Some(server), ..options(self.orgs.clone()) };
        let f = follower_opened(following(dir.path(), self.feed), dir.path(), options).await;
        Member { _listener: Listener::serve(&f.app, listener).unwrap(), f, dir }
    }

    /// Wait until the server `name` can have orgs.
    async fn knows(&self, name: &str) {
        until("the server is registered", async || {
            self.t.query::<fleet::servers>(()).await.unwrap().iter().any(|s| s.name == name)
        })
        .await;
    }

    async fn user(&self, name: &str) -> (String, String) {
        let tokens = self.http.sign_up(&format!("{name}@example.com"), "a long enough password").await;
        (token(&tokens, "accessToken"), token(&tokens, "userId"))
    }

    async fn row(&self, org: &str) -> Org {
        let all = self.t.query::<fleet::rows>(()).await.unwrap();
        all.into_iter().find(|o| o.name == org).expect("no such org")
    }

    async fn as_admin<F: MutationFunction>(&self, args: impl Into<F::Args>) -> rxferrix::Result<F::Output> {
        let admin = Identity { admin_id: Some(rxferrix::id::DocId::new_random(1).encode()), ..Default::default() };
        self.t.mutation_as::<F>(&admin, args).await
    }

    async fn begin_move(&self, org: &str, to: &str) -> rxferrix::Result<()> {
        self.as_admin::<servers::move_to>((org.to_string(), to.to_string())).await
    }

    async fn moved(&self, org: &str, to: &str) {
        self.begin_move(org, to).await.unwrap();
        self.is_on(org, to).await;
    }

    async fn is_on(&self, org: &str, server: &str) {
        until(&format!("{org} is on {server}"), async || {
            let row = self.row(org).await;
            assert_eq!(row.move_error, None, "moving {org} to {server}");
            row.server == server && row.moving_to.is_none()
        })
        .await;
    }
}

impl Member {
    fn has(&self, org: &str) -> bool {
        has_dir(self.dir.path(), org)
    }

    async fn stop(self) -> tempfile::TempDir {
        self.f.app.close_orgs().await;
        self.f.stop().await;
        self.dir
    }
}

fn has_dir(dir: &std::path::Path, org: &str) -> bool {
    let entries = std::fs::read_dir(dir.join("orgs")).into_iter().flatten().flatten();
    entries.into_iter().any(|e| e.path().file_stem().is_some_and(|stem| stem == org))
}

/// A client's view of `org` through the server at `addr`.
fn at(addr: SocketAddr, org: &str) -> Http {
    let mut http = Http::new(addr);
    http.base = format!("{}/api/orgs/{org}", http.base);
    http
}

#[tokio::test(flavor = "multi_thread")]
async fn every_server_serves_every_org() {
    let p = Primary::start(config()).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, ann_id) = p.user("ann").await;
    let (bob, _) = p.user("bob").await;
    let everywhere = [p.addr, b.f.addr, c.f.addr];
    for (i, server) in ["main", "b", "c"].into_iter().enumerate() {
        let org = format!("acme-{server}");
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        if p.row(&org).await.server != server {
            // Nothing in it yet: it just changes hands.
            p.moved(&org, server).await;
        }
        // From the server that was asked right after the org was made.
        let through = at(everywhere[i], &org);
        assert_eq!(through.ok("query", &app::notes::path(), json!({}), &ann).await, json!([]));
        for (n, addr) in everywhere.into_iter().enumerate() {
            let http = at(addr, &org);
            http.ok("mutation", &app::add::path(), json!({ "text": n.to_string() }), &ann).await;
            assert_eq!(http.ok("query", &app::whoami::path(), json!({}), &ann).await, json!([org, ann_id]));
            assert_eq!(http.get("/api/health", None).await.0, 200);
            let (status, body) = http.call("query", &app::notes::path(), json!({}), Some(&bob)).await;
            assert_eq!((status, code_of(&body)), (403, "org_access_denied"), "{body}");
            // Files are where the org is.
            let id = http.ok("mutation", &app::upload_url::path(), json!({}), &ann).await;
            let url = id.as_str().unwrap();
            assert!(url.contains(&format!("/api/orgs/{org}/")), "{url}");
            let path = &url[url.find("/api/orgs/").unwrap()..];
            let client = reqwest::Client::new();
            let sent = client.post(format!("http://{addr}{path}")).body(vec![n as u8; 100_000]).send().await.unwrap();
            assert_eq!(sent.status(), 200);
            let file: Value = sent.json().await.unwrap();
            let url = http.ok("query", &app::file_url::path(), json!({ "id": file["storageId"] }), &ann).await;
            let url = url.as_str().unwrap();
            let got = client.get(format!("http://{addr}{}", &url[url.find("/api/orgs/").unwrap()..]));
            let got = got.send().await.unwrap();
            assert_eq!(got.status(), 200, "{url}");
            assert_eq!(got.bytes().await.unwrap(), vec![n as u8; 100_000]);
        }
        // Live, through another server than the one written through.
        let mut ws = Ws::connect_to(&format!("ws://{}/api/orgs/{org}", everywhere[(i + 1) % 3])).await;
        ws.authenticate(Some(&ann)).await;
        let (notes, first) = ws.subscribe(&app::notes::path(), json!({})).await;
        assert_eq!(first, json!(["0", "1", "2"]));
        let http = at(everywhere[(i + 2) % 3], &org);
        http.ok("mutation", &app::add::path(), json!({ "text": "live" }), &ann).await;
        assert_eq!(ws.next_value(notes).await, json!(["0", "1", "2", "live"]));
        let on = [has_dir(p.t.dir(), &org), b.has(&org), c.has(&org)];
        assert_eq!(on, [server == "main", server == "b", server == "c"], "{org}");
    }
    // In the app's own code, an org is only at hand on its server.
    p.t.app().org_app("acme-b").await.map(|_| ()).assert_user_error("org_elsewhere");
    b.f.app.org_app("acme-b").await.unwrap();
    assert_eq!(at(b.f.addr, "nope").call("query", &app::notes::path(), json!({}), Some(&ann)).await.0, 403);

    // Deleted where it is.
    for org in ["acme-main", "acme-b", "acme-c"] {
        p.t.mutation::<app::delete>((org.to_string(),)).await.unwrap();
    }
    until("the orgs are deleted", async || p.t.query::<app::orgs>(()).await.unwrap() == 0).await;
    assert!(!b.has("acme-b") && !c.has("acme-c"));
    b.stop().await;
    c.stop().await;
}

/// A client as ours: it connects again when its socket ends, and sends again what wasn't answered.
struct Client {
    /// Texts whose mutation was answered.
    acked: Vec<String>,
    /// The longest wait for an answer.
    longest: Duration,
    sockets: usize,
    lagged_close: usize,
}

async fn write_through(url: String, token: String, name: String, stop: Arc<AtomicBool>) -> Client {
    let mut done = Client { acked: Vec::new(), longest: Duration::ZERO, sockets: 0, lagged_close: 0 };
    let mut n = 0u64;
    let mut since = None;
    'sockets: loop {
        done.sockets += 1;
        let Ok((mut ws, _)) = tokio_tungstenite::connect_async(format!("{url}/api/sync")).await else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        };
        let hello = [
            json!({ "type": "Connect", "sessionId": name, "connectionCount": 0, "lastCloseReason": null }),
            json!({ "type": "Authenticate", "baseVersion": 0, "token": token }),
        ];
        for m in hello {
            if ws.send(Message::text(m.to_string())).await.is_err() {
                continue 'sockets;
            }
        }
        loop {
            // (Not before the one that was cut off is answered.)
            if stop.load(Ordering::SeqCst) && since.is_none() {
                return done;
            }
            let text = format!("{name}/{n}");
            let call =
                json!({ "type": "Mutation", "requestId": n, "udfPath": app::add::path(), "args": { "text": text } });
            let sent = *since.get_or_insert_with(std::time::Instant::now);
            if ws.send(Message::text(call.to_string())).await.is_err() {
                continue 'sockets;
            }
            loop {
                match tokio::time::timeout(Duration::from_secs(30), ws.next()).await.expect("no answer") {
                    Some(Ok(Message::Text(m))) => {
                        let m: Value = serde_json::from_str(&m).unwrap();
                        assert!(m["type"] != "FatalError" && m["type"] != "AuthError", "{m}");
                        if m["type"] == "MutationResponse" && m["requestId"] == n {
                            assert_eq!(m["success"], true, "{m}");
                            break;
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let code = frame.map(|f| u16::from(f.code));
                        done.lagged_close += usize::from(code != Some(1012));
                        continue 'sockets;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => {
                        done.lagged_close += 1;
                        continue 'sockets;
                    }
                }
            }
            done.longest = done.longest.max(sent.elapsed());
            since = None;
            done.acked.push(text);
            n += 1;
        }
    }
}

/// The notes of the org on whichever server has it.
async fn notes(app: &App, org: &str) -> Vec<String> {
    app.org_app(org).await.unwrap().query::<app::notes>(()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_org_moves_while_it_is_used() {
    let p = Primary::start(config()).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    if p.row("acme").await.server != "main" {
        p.moved("acme", "main").await;
    }
    // Files, a job that is due later, and clients of every server.
    let org = p.t.app().org_app("acme").await.unwrap();
    let file = org.action::<app::save>(()).await.unwrap();
    org.mutation::<app::add_later>(("later".to_string(), 1500)).await.unwrap();
    drop(org);
    let stop = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..12)
        .map(|i| {
            let addr = [p.addr, b.f.addr, c.f.addr][i % 3];
            let url = format!("ws://{addr}/api/orgs/acme");
            tokio::spawn(write_through(url, ann.clone(), format!("client-{i}"), stop.clone()))
        })
        .collect();
    // Calls over HTTP are held back during the pause; none fails.
    let calls = Arc::new(AtomicUsize::new(0));
    let caller = tokio::spawn({
        let (http, ann, stop, calls) = (at(b.f.addr, "acme"), ann.clone(), stop.clone(), calls.clone());
        async move {
            while !stop.load(Ordering::SeqCst) {
                let text = format!("http/{}", calls.load(Ordering::SeqCst));
                http.ok("mutation", &app::add::path(), json!({ "text": text }), &ann).await;
                calls.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    let mut epoch = p.row("acme").await.epoch;
    for to in ["b", "c", "b", "main", "c", "main", "b"] {
        tokio::time::sleep(Duration::from_millis(300)).await;
        p.moved("acme", to).await;
        let row = p.row("acme").await;
        assert!(row.epoch > epoch && row.pinned, "{row:?}");
        epoch = row.epoch;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    caller.await.unwrap();
    let mut clients = futures::future::join_all(clients).await.into_iter().map(|c| c.unwrap()).collect::<Vec<_>>();
    let longest = clients.iter().map(|c| c.longest).max().unwrap();
    let acked: usize = clients.iter().map(|c| c.acked.len()).sum();
    println!(
        "{acked} mutations over WebSockets, {} over HTTP; the longest took {longest:?}",
        calls.load(Ordering::SeqCst)
    );

    let app = &b.f.app;
    until("the job has run", async || notes(app, "acme").await.contains(&"later".to_string())).await;
    let mut there: BTreeMap<String, usize> = BTreeMap::new();
    for note in notes(app, "acme").await {
        *there.entry(note).or_default() += 1;
    }
    for text in clients.iter_mut().flat_map(|c| std::mem::take(&mut c.acked)) {
        assert_eq!(there.remove(&text), Some(1), "{text}");
    }
    for n in 0..calls.load(Ordering::SeqCst) {
        assert_eq!(there.remove(&format!("http/{n}")), Some(1), "http/{n}");
    }
    assert_eq!(there.remove("later"), Some(1));
    assert_eq!(there, BTreeMap::new(), "nothing else");
    for c in &clients {
        assert_eq!(c.lagged_close, 0, "each is told to connect again at once");
        assert!(c.sockets >= 8, "{} sockets", c.sockets);
    }
    // Its files came along, and nothing is left behind but the copy that is put away.
    let url = app.org_app("acme").await.unwrap().query::<app::file_url>((file,)).await.unwrap().unwrap();
    let got = reqwest::get(format!("http://{}{}", c.f.addr, &url[url.find("/api/orgs/").unwrap()..])).await.unwrap();
    assert_eq!(got.bytes().await.unwrap(), &b"contents"[..]);
    assert!(b.has("acme") && !c.has("acme") && !has_dir(p.t.dir(), "acme"));
    assert!(p.t.dir().join("orgs-moved").exists());
    assert_eq!(std::fs::read_dir(b.dir.path().join("orgs-incoming")).unwrap().count(), 0);
    // It opens again from what is on the disk.
    b.f.app.close_orgs().await;
}
