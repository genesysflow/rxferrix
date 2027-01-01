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

pub(crate) mod fleet {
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

pub(crate) fn server(name: &str, group: &str) -> ServerOptions {
    let mut server = ServerOptions::new(name, format!("id of {name}"));
    (server.group, server.report_every) = (group.into(), Duration::from_millis(100));
    server
}

pub(crate) struct Primary {
    pub(crate) t: TestApp,
    pub(crate) feed: rxferrix::ops::follow::Feed,
    pub(crate) addr: SocketAddr,
    pub(crate) http: Http,
    pub(crate) orgs: OrgsConfig,
}

pub(crate) struct Member {
    pub(crate) f: Following,
    pub(crate) dir: tempfile::TempDir,
    pub(crate) listener: Listener,
}

impl Primary {
    pub(crate) async fn start(orgs: OrgsConfig) -> Primary {
        Primary::start_with(options(orgs)).await
    }

    async fn start_with(options: AppOptions) -> Primary {
        let orgs = options.orgs.clone().unwrap();
        let main = server(servers::PRIMARY, servers::DEFAULT_GROUP);
        let options = AppOptions { role: Role::Primary, org_server: Some(main), ..options };
        let t = TestApp::with_options(options).await.unwrap();
        t.start_scheduler().await.unwrap();
        let addr = t.serve().await.unwrap();
        let feed = feed_at(&t, local()).await;
        Primary { feed, addr, http: Http::new(addr), t, orgs }
    }

    pub(crate) async fn member(&self, name: &str, group: &str) -> Member {
        let member = self.member_in(follower_dir(&self.t), server(name, group)).await;
        self.knows(name).await;
        member
    }

    pub(crate) async fn member_in(&self, dir: tempfile::TempDir, server: ServerOptions) -> Member {
        self.member_with(dir, server, options(self.orgs.clone())).await
    }

    async fn member_with(&self, dir: tempfile::TempDir, mut server: ServerOptions, options: AppOptions) -> Member {
        let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
        server.address = Some(listener.local_addr().unwrap().to_string());
        let options = AppOptions { role: Role::Follower, org_server: Some(server), ..options };
        let f = follower_opened(following(dir.path(), self.feed.addr), dir.path(), options).await;
        Member { listener: Listener::serve(&f.app, listener).unwrap(), f, dir }
    }

    /// Wait until the server `name` can have orgs.
    pub(crate) async fn knows(&self, name: &str) {
        until("the server is registered", async || {
            self.t.query::<fleet::servers>(()).await.unwrap().iter().any(|s| s.name == name)
        })
        .await;
    }

    pub(crate) async fn user(&self, name: &str) -> (String, String) {
        let tokens = self.http.sign_up(&format!("{name}@example.com"), "a long enough password").await;
        (token(&tokens, "accessToken"), token(&tokens, "userId"))
    }

    pub(crate) async fn row(&self, org: &str) -> Org {
        let all = self.t.query::<fleet::rows>(()).await.unwrap();
        all.into_iter().find(|o| o.name == org).expect("no such org")
    }

    pub(crate) async fn as_admin<F: MutationFunction>(&self, args: impl Into<F::Args>) -> rxferrix::Result<F::Output> {
        let admin = Identity { admin_id: Some(rxferrix::id::DocId::new_random(1).encode()), ..Default::default() };
        self.t.mutation_as::<F>(&admin, args).await
    }

    pub(crate) async fn begin_move(&self, org: &str, to: &str) -> rxferrix::Result<()> {
        self.as_admin::<servers::move_to>((org.to_string(), to.to_string())).await
    }

    pub(crate) async fn moved(&self, org: &str, to: &str) {
        self.begin_move(org, to).await.unwrap();
        self.is_on(org, to).await;
    }

    pub(crate) async fn is_on(&self, org: &str, server: &str) {
        until(&format!("{org} is on {server}"), async || {
            let row = self.row(org).await;
            assert_eq!(row.move_error, None, "moving {org} to {server}");
            row.server == server && row.moving_to.is_none()
        })
        .await;
    }
}

impl Member {
    pub(crate) fn has(&self, org: &str) -> bool {
        has_dir(self.dir.path(), org)
    }

    pub(crate) async fn stop(self) -> tempfile::TempDir {
        self.f.app.close_orgs().await;
        self.f.stop().await;
        self.dir
    }
}

pub(crate) fn has_dir(dir: &std::path::Path, org: &str) -> bool {
    let entries = std::fs::read_dir(dir.join("orgs")).into_iter().flatten().flatten();
    entries.into_iter().any(|e| e.path().file_stem().is_some_and(|stem| stem == org))
}

/// A client's view of `org` through the server at `addr`.
pub(crate) fn at(addr: SocketAddr, org: &str) -> Http {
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

    // An administrator runs a function as someone there, with a session that ends with it.
    let main = p.t.app();
    main.auth().create_admin(main, "admin@example.com", "admin password".into()).await.unwrap();
    let admin = token(&p.http.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let user = json!({ "user": ann_id });
    let sessions = p.http.ok("query", "_system/dashboard:user_sessions", user.clone(), &admin).await;
    for org in ["acme-main", "acme-b"] {
        for addr in [p.addr, b.f.addr] {
            let run = json!({ "path": app::whoami::path(), "args": {}, "asUser": ann_id });
            let ran = at(addr, org).ok("action", "_system/dashboard:run_function", run, &admin).await;
            assert_eq!(ran["value"], json!([org, ann_id]), "{ran}");
        }
    }
    assert_eq!(p.http.ok("query", "_system/dashboard:user_sessions", user, &admin).await, sessions);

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
pub(crate) struct Client {
    /// Texts whose mutation was answered.
    pub(crate) acked: Vec<String>,
    /// The longest wait for an answer.
    pub(crate) longest: Duration,
    pub(crate) sockets: usize,
    pub(crate) lagged_close: usize,
    /// How often no socket was given.
    pub(crate) refused: usize,
}

pub(crate) async fn write_through(url: String, token: String, name: String, stop: Arc<AtomicBool>) -> Client {
    let mut done = Client { acked: Vec::new(), longest: Duration::ZERO, sockets: 0, lagged_close: 0, refused: 0 };
    let mut n = 0u64;
    let mut since = None;
    'sockets: loop {
        done.sockets += 1;
        let Ok((mut ws, _)) = tokio_tungstenite::connect_async(format!("{url}/api/sync")).await else {
            done.refused += 1;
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
pub(crate) async fn notes(app: &App, org: &str) -> Vec<String> {
    // (A server hears a moment later than the primary that it has an org.)
    until(&format!("{org} is known to be there"), async || match app.org_app(org).await {
        Ok(_) => true,
        Err(e) => {
            Err::<(), _>(e).assert_user_error("org_elsewhere");
            false
        }
    })
    .await;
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
    let upload = org.mutation::<app::upload_url>(()).await.unwrap();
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
        assert_eq!(c.refused, 0, "and can");
        assert!(c.sockets >= 8, "{} sockets", c.sockets);
    }
    // Its files came along, and nothing is left behind but the copy that is put away.
    let url = app.org_app("acme").await.unwrap().query::<app::file_url>((file,)).await.unwrap().unwrap();
    let got = reqwest::get(format!("http://{}{}", c.f.addr, &url[url.find("/api/orgs/").unwrap()..])).await.unwrap();
    assert_eq!(got.bytes().await.unwrap(), &b"contents"[..]);
    // What the org signed on another server is good on this one.
    let upload = format!("http://{}{}", c.f.addr, &upload[upload.find("/api/orgs/").unwrap()..]);
    let sent = reqwest::Client::new().post(upload).body("more").send().await.unwrap();
    assert_eq!(sent.status(), 200);
    assert!(b.has("acme") && !c.has("acme") && !has_dir(p.t.dir(), "acme"));
    assert!(p.t.dir().join("orgs-moved").exists());
    let incoming = || std::fs::read_dir(b.dir.path().join("orgs-incoming")).unwrap().count();
    until("what had arrived is deleted", async || incoming() == 0).await;
    // No server made a key of its own for it.
    let dirs = std::fs::read_dir(b.dir.path().join("orgs")).unwrap();
    assert!(dirs.map(|dir| dir.unwrap().path().join("auth_secret.key")).all(|key| !key.exists()));
    // It opens again from what is on the disk.
    b.f.app.close_orgs().await;
}

/// Orgs go to a server of their group by themselves, off one that is drained, and only where there is room.
#[tokio::test(flavor = "multi_thread")]
async fn orgs_follow_their_group_and_leave_a_drained_server() {
    let p = Primary::start(config()).await;
    let quiet = {
        let mut quiet = server("quiet-1", "quiet");
        quiet.max_orgs = Some(1);
        p.member_in(follower_dir(&p.t), quiet).await
    };
    p.knows("quiet-1").await;
    let (ann, _) = p.user("ann").await;
    for org in ["acme", "globex"] {
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        at(p.addr, org).ok("mutation", &app::add::path(), json!({ "text": org }), &ann).await;
        assert_eq!(p.row(org).await.server, "main", "the quiet server is for others");
    }
    let put_in = async |org: &str, group: Option<&str>| {
        p.t.mutation::<app::put_in>((org.to_string(), group.map(String::from))).await
    };
    put_in("acme", Some("Quiet!")).await.assert_user_error("invalid_group");
    // One pays for more.
    put_in("acme", Some("quiet")).await.unwrap();
    p.is_on("acme", "quiet-1").await;
    assert_eq!(notes(&quiet.f.app, "acme").await, ["acme"]);
    // There is no room for another, until there is another server.
    put_in("globex", Some("quiet")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((p.row("globex").await.server, p.row("globex").await.moving_to), ("main".into(), None));
    let second = p.member("quiet-2", "quiet").await;
    p.is_on("globex", "quiet-2").await;
    // Drained, with the only other one full: it stays, and is there to be used.
    p.as_admin::<servers::drain>(("quiet-2".to_string(), true)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(p.row("globex").await.server, "quiet-2");
    p.as_admin::<servers::remove_server>(("quiet-2".to_string(),)).await.assert_user_error("server_has_orgs");
    // Back among the others.
    put_in("acme", None).await.unwrap();
    p.is_on("acme", "main").await;
    p.is_on("globex", "quiet-1").await;
    assert_eq!(at(p.addr, "globex").ok("query", &app::notes::path(), json!({}), &ann).await, json!(["globex"]));
    second.stop().await;
    p.as_admin::<servers::remove_server>(("quiet-2".to_string(),)).await.unwrap();
    // By hand: to where it isn't, and to no one.
    p.begin_move("acme", "main").await.assert_user_error("already_there");
    p.begin_move("acme", "nowhere").await.assert_user_error("server_not_found");
    p.begin_move("nobody", "main").await.assert_user_error("org_not_found");
    p.t.mutation::<servers::move_to>(("acme".to_string(), "quiet-1".to_string()))
        .await
        .assert_user_error("unauthenticated");
}

/// A member that is stopped and started again has its orgs, their jobs, and nothing else.
/// An upload to `org` through the server at `addr` that goes on until the sender is dropped, and its answer.
async fn upload(
    addr: SocketAddr,
    org: &str,
    user: &str,
) -> (futures::channel::mpsc::UnboundedSender<Result<Vec<u8>, std::io::Error>>, tokio::task::JoinHandle<(u16, Value)>) {
    let url = at(addr, org).ok("mutation", &app::upload_url::path(), json!({}), user).await;
    let url = url.as_str().unwrap();
    let url = format!("http://{addr}{}", &url[url.find("/api/orgs/").unwrap()..]);
    let (tx, rx) = futures::channel::mpsc::unbounded();
    tx.unbounded_send(Ok(vec![1; 1000])).unwrap();
    let sent = reqwest::Client::new().post(url).body(reqwest::Body::wrap_stream(rx)).send();
    let answer = tokio::spawn(async move {
        let response = sent.await.unwrap();
        (response.status().as_u16(), response.json().await.unwrap())
    });
    // (Until it is under way on the other server.)
    tokio::time::sleep(Duration::from_millis(300)).await;
    (tx, answer)
}

/// A server that stops answers what others have passed on to it, and is then gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closing_server_finishes_the_requests_of_others() {
    let p = Primary::start(config()).await;
    let b = p.member("b", "default").await;
    let c = p.member("c", "default").await;
    let (ann, _) = p.user("ann").await;
    for (org, server) in [("acme", "b"), ("globex", servers::PRIMARY)] {
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        if p.row(org).await.server != server {
            p.moved(org, server).await;
        }
    }
    let finishes = async |app: &App, org: &str, through: SocketAddr, stops: futures::future::BoxFuture<'static, ()>| {
        let (body, answer) = upload(through, org, &ann).await;
        app.begin_close();
        let stopping = tokio::spawn(stops);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!stopping.is_finished(), "{org}");
        body.unbounded_send(Ok(vec![2; 1000])).unwrap();
        drop(body);
        let (status, file) = answer.await.unwrap();
        assert_eq!(status, 200, "{file}");
        // Without waiting for connections that have nothing to do.
        tokio::time::timeout(Duration::from_secs(3), stopping).await.unwrap().unwrap();
    };
    let (app, listener) = (b.f.app.clone(), b.listener);
    let stops = async move {
        rxferrix::orgs::proxy::answered(&app, Duration::from_secs(10)).await;
        drop(listener);
    };
    finishes(&b.f.app, "acme", p.addr, Box::pin(stops)).await;
    let (main, feed) = (p.t.app().clone(), p.feed);
    finishes(&main, "globex", c.f.addr, Box::pin(feed.stop())).await;
}

/// Who may ask again is told apart from who may have been heard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_answer_says_that_the_request_may_have_run() {
    let p = Primary::start(config()).await;
    let b = p.member("b", "default").await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    if p.row("acme").await.server != "b" {
        p.moved("acme", "b").await;
    }
    let (_body, answer) = upload(p.addr, "acme", &ann).await;
    // Gone without a word.
    drop(b.listener);
    let (status, body) = answer.await.unwrap();
    assert_eq!((status, code_of(&body)), (503, "org_lost"), "{body}");
    // By now nothing gets there.
    for (kind, path, args) in
        [("query", app::notes::path(), json!({})), ("mutation", app::add::path(), json!({ "text": "never" }))]
    {
        let (status, body) = at(p.addr, "acme").call(kind, &path, args, Some(&ann)).await;
        assert_eq!((status, code_of(&body)), (503, "org_unavailable"), "{body}");
    }
    assert_eq!(notes(&b.f.app, "acme").await, Vec::<String>::new());
}

/// A server that lacks commits of the main database that the asking one has doesn't know who may still do what.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_is_behind_refuses_the_requests_of_others() {
    let p = Primary::start(config()).await;
    let b = p.member("b", "default").await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    if p.row("acme").await.server != "b" {
        p.moved("acme", "b").await;
    }
    let (acme, notes) = (at(p.addr, "acme"), app::notes::path());
    acme.ok("query", &notes, json!({}), &ann).await;
    // It gets no more commits.
    let Primary { t, feed, http, .. } = p;
    feed.stop().await;
    http.sign_up("bob@example.com", "a long enough password").await;
    let (status, body) = acme.call("query", &notes, json!({}), Some(&ann)).await;
    assert_eq!((status, code_of(&body)), (503, "org_unavailable"), "{body}");
    drop((b, t));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_comes_back_to_its_orgs() {
    let p = Primary::start(config().idle(Duration::from_millis(200))).await;
    let b = p.member("b", "default").await;
    let (ann, _) = p.user("ann").await;
    for org in ["acme", "globex"] {
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        if p.row(org).await.server != "b" {
            p.moved(org, "b").await;
        }
        at(p.addr, org).ok("mutation", &app::add::path(), json!({ "text": org }), &ann).await;
    }
    // A job of an org that is closed when it is due.
    let later = json!({ "text": "later", "ms": 1500 });
    at(p.addr, "acme").ok("mutation", &app::add_later::path(), later.clone(), &ann).await;
    until("the org is closed", async || !p.row("acme").await.open).await;
    assert!(p.row("acme").await.next_wake.is_some());
    let written = async |org: &str| at(p.addr, org).ok("query", &app::notes::path(), json!({}), &ann).await;
    let has_later = async |org: &str| {
        let row = p.row(org).await;
        !row.open && row.next_wake.is_none()
    };
    until("the job has run", async || has_later("acme").await).await;
    assert_eq!(written("acme").await, json!(["acme", "later"]));

    // Due while the server is away.
    at(p.addr, "globex").ok("mutation", &app::add_later::path(), later, &ann).await;
    let dir = b.stop().await;
    let (status, body) = at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await;
    assert_eq!((status, code_of(&body)), (503, "org_unavailable"), "{body}");
    // The directory of an org that another server has by now goes aside; one that isn't known stays.
    let orgs = dir.path().join("orgs");
    let acme = std::fs::read_dir(&orgs).unwrap().flatten().find(|e| e.path().file_stem().unwrap() == "acme").unwrap();
    std::fs::create_dir(orgs.join("unknown.0")).unwrap();
    // Under another name, or with another's: refused, and nothing of it is touched.
    let (mut renamed, mut twin) = (server("c", "default"), server("b", "default"));
    (renamed.id, twin.id) = ("id of b".into(), "another".into());
    let mut dir = Some(dir);
    for wrong in [renamed, twin] {
        let member = p.member_in(dir.take().unwrap(), wrong).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let there = at(member.f.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await;
        assert_eq!(there.0, 503, "{}", there.1);
        assert!(acme.path().exists());
        dir = Some(member.stop().await);
    }
    let b = p.member_in(dir.take().unwrap(), server("b", "default")).await;
    until("the job has run", async || has_later("globex").await).await;
    assert_eq!(written("globex").await, json!(["globex", "later"]));
    assert_eq!(written("acme").await, json!(["acme", "later"]));
    assert!(orgs.join("unknown.0").exists());
    b.stop().await;
}

/// A move that can't be done leaves the org where it is, in use.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_that_fails_changes_nothing() {
    let p = Primary::start(config()).await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    let acme = at(p.addr, "acme");
    acme.ok("mutation", &app::add::path(), json!({ "text": "1" }), &ann).await;
    // Its new server has its files elsewhere.
    let b = {
        let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
        let mut server = server("b", "default");
        server.address = Some(listener.local_addr().unwrap().to_string());
        let mut options = AppOptions { role: Role::Follower, org_server: Some(server), ..options(p.orgs.clone()) };
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        options.storage.backend = rxferrix::storage::StorageBackend::Custom { store, prefix: String::new() };
        let dir = follower_dir(&p.t);
        let f = follower_opened(following(dir.path(), p.feed.addr), dir.path(), options).await;
        Member { listener: Listener::serve(&f.app, listener).unwrap(), f, dir }
    };
    p.knows("b").await;
    p.begin_move("acme", "b").await.unwrap();
    until("the move fails", async || p.row("acme").await.move_error.is_some()).await;
    let row = p.row("acme").await;
    assert!(row.move_error.as_ref().unwrap().contains("--storage"), "{row:?}");
    assert_eq!((row.server.as_str(), row.moving_to), ("main", None));
    acme.ok("mutation", &app::add::path(), json!({ "text": "2" }), &ann).await;
    assert_eq!(notes(p.t.app(), "acme").await, ["1", "2"]);
    assert!(!b.has("acme"));
    let incoming = b.dir.path().join("orgs-incoming");
    until("what came of it is gone", async || std::fs::read_dir(&incoming).unwrap().count() == 0).await;

    // It is deleted while it moves.
    let c = p.member("c", "default").await;
    for n in 0..20 {
        let org = format!("gone-{n}");
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        at(p.addr, &org).ok("mutation", &app::add::path(), json!({ "text": "1" }), &ann).await;
        let to = if p.row(&org).await.server == "main" { "c" } else { "main" };
        p.begin_move(&org, to).await.unwrap();
        tokio::time::sleep(Duration::from_millis(n * 5)).await;
        p.t.mutation::<app::delete>((org.clone(),)).await.unwrap();
    }
    until("all are gone", async || p.t.query::<app::orgs>(()).await.unwrap() == 1).await;
    until("and their files", async || {
        let left = |dir: &std::path::Path| (0..20).any(|n| has_dir(dir, &format!("gone-{n}")));
        !left(p.t.dir()) && !left(c.dir.path())
    })
    .await;
    c.stop().await;
    b.stop().await;
}

/// The connection breaks while an org is sent: the org doesn't keep its commits for the other server for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_cut_off_during_the_copy_leaves_nothing_on() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let p = Primary::start(config()).await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    let acme = at(p.addr, "acme");
    // (More than fits in the buffers in between.)
    for n in 0..48 {
        let text = format!("{n}{}", "x".repeat(900_000));
        acme.ok("mutation", &app::add::path(), json!({ "text": text }), &ann).await;
    }

    // In between, a connection that has brought much stands still, until all of them break.
    let (feed, between) = (p.feed.addr, tokio::net::TcpListener::bind(local()).await.unwrap());
    let through = between.local_addr().unwrap();
    let (full, mut is_full) = tokio::sync::mpsc::unbounded_channel();
    let wires = tokio::spawn(async move {
        let mut wires = tokio::task::JoinSet::new();
        loop {
            let (mut c, _) = between.accept().await.unwrap();
            let full = full.clone();
            wires.spawn(async move {
                let mut main = tokio::net::TcpStream::connect(feed).await.unwrap();
                let ((mut from_c, mut to_c), (mut from_main, mut to_main)) = (c.split(), main.split());
                let there = async {
                    let (mut buf, mut brought) = (vec![0; 64 << 10], 0);
                    while brought < 8_000_000 {
                        let Ok(n @ 1..) = from_main.read(&mut buf).await else { return };
                        brought += n;
                        if to_c.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                    full.send(()).unwrap();
                    std::future::pending().await
                };
                tokio::select! {
                    _ = there => {}
                    _ = tokio::io::copy(&mut from_c, &mut to_main) => {}
                }
            });
        }
    });
    let dir = follower_dir(&p.t);
    let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
    let c = ServerOptions { address: Some(listener.local_addr().unwrap().to_string()), ..server("c", "default") };
    let options = AppOptions { role: Role::Follower, org_server: Some(c), ..options(p.orgs.clone()) };
    let f = follower_opened(following(dir.path(), through), dir.path(), options).await;
    let c = Member { listener: Listener::serve(&f.app, listener).unwrap(), f, dir };
    p.knows("c").await;

    let org = p.t.app().org_app("acme").await.unwrap();
    p.begin_move("acme", "c").await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), is_full.recv()).await.expect("it is sent");
    assert!(org.db().journal().is_enabled());
    // (Until nothing more fits.)
    tokio::time::sleep(Duration::from_millis(300)).await;
    wires.abort();
    until("its commits aren't kept any more", async || !org.db().journal().is_enabled()).await;
    acme.ok("mutation", &app::add::path(), json!({ "text": "still here" }), &ann).await;
    assert_eq!(p.row("acme").await.server, "main");
    c.stop().await;
}

/// With `--storage <dir>` and no directory that they share, an org leaves its files on each server that it was on: they
/// go when it is deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_orgs_files_go_on_every_server() {
    let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let stored = |dir: &tempfile::TempDir| {
        let mut options = options(config());
        options.storage.backend = rxferrix::storage::StorageBackend::Local(Some(dir.path().to_path_buf()));
        options
    };
    let p = Primary::start_with(stored(&here)).await;
    let b = p.member_with(follower_dir(&p.t), server("b", "default"), stored(&there)).await;
    p.knows("b").await;
    let (ann, _) = p.user("ann").await;
    for org in ["acme", "globex"] {
        p.http.ok("mutation", &app::create::path(), json!({ "org": org }), &ann).await;
        at(p.addr, org).ok("mutation", &app::add::path(), json!({ "text": "1" }), &ann).await;
        for to in ["b", servers::PRIMARY, "b"] {
            if p.row(org).await.server != to {
                p.moved(org, to).await;
            }
            let on = if to == "b" { &b.f.app } else { p.t.app() };
            on.org_app(org).await.unwrap().action::<app::save>(()).await.unwrap();
        }
    }
    let (acme, globex) = (p.row("acme").await.dir, p.row("globex").await.dir);
    let files = |dir: &tempfile::TempDir, org: &str| {
        std::fs::read_dir(dir.path().join("orgs").join(org)).map_or(0, |entries| entries.count())
    };
    assert!(files(&here, &acme) > 0 && files(&there, &acme) > 0);
    p.t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap();
    until("its files are gone", async || files(&here, &acme) == 0 && files(&there, &acme) == 0).await;
    assert!(files(&here, &globex) > 0 && files(&there, &globex) > 0);
    b.stop().await;
}

/// Backups and replicas of orgs on another server than the primary.
#[tokio::test(flavor = "multi_thread")]
async fn orgs_are_backed_up_and_replicated_where_they_are() {
    let bucket = tempfile::tempdir().unwrap();
    let to = |what: &str| bucket.path().join(what).to_str().unwrap().to_string();
    let replication = || {
        let mut replication = rxferrix::ops::replicate::ReplicationOptions::new(to("replica"));
        replication.every = Duration::from_millis(50);
        Some(replication)
    };
    let mut p = Primary::start(config()).await;
    let _ = &mut p;
    let b = {
        let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
        let mut server = server("b", "default");
        server.address = Some(listener.local_addr().unwrap().to_string());
        let mut options = AppOptions { role: Role::Follower, org_server: Some(server), ..options(p.orgs.clone()) };
        options.ops.replication = replication();
        options.ops.backup_target = Some(to("backups"));
        let dir = follower_dir(&p.t);
        let f = follower_opened(following(dir.path(), p.feed.addr), dir.path(), options).await;
        Member { listener: Listener::serve(&f.app, listener).unwrap(), f, dir }
    };
    p.knows("b").await;
    let (ann, _) = p.user("ann").await;
    p.http.ok("mutation", &app::create::path(), json!({ "org": "acme" }), &ann).await;
    if p.row("acme").await.server != "b" {
        p.moved("acme", "b").await;
    }
    at(p.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": "kept" }), &ann).await;
    let dir = p.row("acme").await.dir;
    let schedule = rxferrix::ops::backup::ScheduledBackup {
        to: Some(to("backups")),
        keep: 2,
        include_aux: false,
        include_files: false,
    };
    p.t.action::<rxferrix::ops::backup::run_scheduled>((schedule,)).await.unwrap();
    let archives = std::fs::read_dir(bucket.path().join("backups/orgs").join(&dir)).unwrap().count();
    assert_eq!(archives, 1);
    // Its server is lost with its disk: another of the same name gets the org from the replica.
    until("the org is replicated", async || bucket.path().join("replica/orgs").join(&dir).exists()).await;
    let b = b.stop().await;
    let place = b.path().join("orgs").join(&dir);
    std::fs::rename(&place, b.path().join("lost")).unwrap();
    let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
    let mut again = server("b", "default");
    again.address = Some(listener.local_addr().unwrap().to_string());
    let mut options = AppOptions { role: Role::Follower, org_server: Some(again), ..options(p.orgs.clone()) };
    options.ops.replication = replication();
    let f = follower_opened(following(b.path(), p.feed.addr), b.path(), options).await;
    let _listener = Listener::serve(&f.app, listener).unwrap();
    until("the org is back", async || {
        let (status, body) = at(p.addr, "acme").call("query", &app::notes::path(), json!({}), Some(&ann)).await;
        status == 200 && body["value"] == json!(["kept"])
    })
    .await;
    // Deleted, its replica stays for as long as restores may need it.
    p.t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap();
    until("the org is deleted", async || p.t.query::<app::orgs>(()).await.unwrap() == 0).await;
    let main = p.t.app();
    main.auth().create_admin(main, "admin@example.com", "admin password".into()).await.unwrap();
    let admin = token(&p.http.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let ask = json!({ "table": "_org_remains", "paginationOpts": { "numItems": 10, "cursor": null } });
    let left = p.http.ok("query", "_system/dashboard:documents", ask, &admin).await;
    let (at, deleted) = (&left["page"][0]["at"], &left["page"][0]["deletedAt"]);
    let kept = replication().unwrap().keep.as_secs_f64() * 1000.0;
    assert!(kept > 0.0 && (at.as_f64().unwrap() - deleted.as_f64().unwrap() - kept).abs() < 1.0, "{left}");
    f.app.close_orgs().await;
    f.stop().await;
}
