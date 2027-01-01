//! A database per org (`rxferrix::orgs`): who gets in, that orgs don't see each other, opening and closing on demand,
//! scheduled jobs of closed orgs, and deleting one.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use rxferrix::auth::{AuthConfig, Identity};
use rxferrix::runtime::AppOptions;
use rxferrix::scheduler::SchedulerOptions;
use rxferrix::testing::{AssertUserError, TestApp};
use rxferrix::{CronSpec, FunctionRef, OrgsConfig};
use serde_json::{Value, json};

use crate::authkit::{Http, Ws, code_of, token};

pub mod app {
    use std::time::Duration;

    use rxferrix::auth::User;
    use rxferrix::prelude::*;

    #[table(name = "org_members")]
    #[index(by_org_user = [org, user])]
    pub struct Member {
        pub org: String,
        pub user: String,
    }

    #[table(name = "org_usage")]
    pub struct Usage {
        pub org: String,
    }

    #[table(name = "org_notes")]
    pub struct Note {
        pub text: String,
        pub by: Option<String>,
    }

    #[query]
    pub async fn can_open(ctx: &QueryCtx, org: String) -> Result<bool> {
        let Some(user) = ctx.auth.user_id() else { return Ok(false) };
        let q = ctx.db.query::<Member>();
        let member = q.with_index(Member::by_org_user, |q| q.eq(Member::org, org).eq(Member::user, user.to_string()));
        Ok(member.first().await?.is_some())
    }

    #[mutation]
    pub async fn create(ctx: &MutationCtx, SignedIn(user): SignedIn, org: String) -> Result<()> {
        ctx.orgs.create(&org).await?;
        ctx.db.insert(Member { org, user: user.to_string() }).await?;
        Ok(())
    }

    /// Only the row of the org: no members.
    #[internal_mutation]
    pub async fn create_empty(ctx: &MutationCtx, org: String) -> Result<()> {
        ctx.orgs.create(&org).await
    }

    #[internal_mutation]
    pub async fn put_in(ctx: &MutationCtx, org: String, group: Option<String>) -> Result<()> {
        ctx.orgs.set_group(&org, group.as_deref()).await
    }

    #[internal_mutation]
    pub async fn delete(ctx: &MutationCtx, org: String) -> Result<bool> {
        ctx.orgs.delete(&org).await
    }

    #[internal_mutation]
    pub async fn join(ctx: &MutationCtx, org: String, user: String) -> Result<()> {
        ctx.db.insert(Member { org, user }).await?;
        Ok(())
    }

    #[internal_mutation]
    pub async fn leave(ctx: &MutationCtx, org: String, user: String) -> Result<()> {
        for m in ctx.db.query::<Member>().collect().await? {
            if m.org == org && m.user == user {
                ctx.db.delete(m.id).await?;
            }
        }
        Ok(())
    }

    #[internal_mutation]
    pub async fn record_usage(ctx: &MutationCtx, org: String) -> Result<()> {
        ctx.db.insert(Usage { org }).await?;
        Ok(())
    }

    #[internal_query]
    pub async fn orgs(ctx: &QueryCtx) -> Result<usize> {
        Ok(ctx.db.query::<rxferrix::orgs::Org>().collect().await?.len())
    }

    #[internal_query]
    pub async fn row(ctx: &QueryCtx, org: String) -> Result<rxferrix::orgs::Org> {
        let all = ctx.db.query::<rxferrix::orgs::Org>().collect().await?;
        Ok(all.into_iter().find(|o| o.name == org).expect("no such org").value)
    }

    #[internal_query]
    pub async fn usage(ctx: &QueryCtx) -> Result<Vec<String>> {
        Ok(ctx.db.query::<Usage>().collect().await?.into_iter().map(|u| u.value.org).collect())
    }

    #[query(org)]
    pub async fn notes(ctx: &QueryCtx) -> Result<Vec<String>> {
        Ok(ctx.db.query::<Note>().collect().await?.into_iter().map(|n| n.value.text).collect())
    }

    #[query(org)]
    pub async fn whoami(ctx: &QueryCtx) -> Result<(Option<String>, Option<String>)> {
        Ok((ctx.org().map(String::from), ctx.auth.user_id().map(|u| u.to_string())))
    }

    #[query(org)]
    pub async fn setting(ctx: &QueryCtx, name: String) -> Result<Option<String>> {
        ctx.env.get(&name).await
    }

    /// Who wrote the notes, by name.
    #[query(org)]
    pub async fn authors(ctx: &QueryCtx) -> Result<Vec<Option<String>>> {
        let mut names = Vec::new();
        for note in ctx.db.query::<Note>().collect().await? {
            let Some(by) = &note.by else { continue };
            names.push(ctx.db.get(by.parse::<Id<User>>()?).await?.and_then(|user| user.value.name));
        }
        Ok(names)
    }

    #[mutation(org)]
    pub async fn delete_user(ctx: &MutationCtx, user: Id<User>) -> Result<()> {
        ctx.users.delete(user).await?;
        Ok(())
    }

    #[mutation(org)]
    pub async fn add(ctx: &MutationCtx, text: String) -> Result<()> {
        ctx.db.insert(Note { text, by: ctx.auth.user_id().map(|u| u.to_string()) }).await?;
        Ok(())
    }

    #[mutation(org)]
    pub async fn add_later(ctx: &MutationCtx, text: String, ms: u32) -> Result<()> {
        ctx.scheduler.run_after::<add>(Duration::from_millis(ms.into()), (text,)).await?;
        Ok(())
    }

    /// Reports to the main database, from an org's action.
    #[action(org)]
    pub async fn report(ctx: &ActionCtx) -> Result<()> {
        ctx.main_app().mutation::<record_usage>((ctx.org().unwrap().to_string(),)).await
    }

    /// Writes into an org, from an action of the main database.
    #[internal_action]
    pub async fn seed(ctx: &ActionCtx, org: String) -> Result<()> {
        ctx.org_app(&org).await?.mutation::<add>(("seeded".to_string(),)).await
    }

    #[internal_mutation(org)]
    pub async fn tick(ctx: &MutationCtx) -> Result<()> {
        ctx.db.insert(Note { text: format!("tick {}", ctx.org().unwrap()), by: None }).await?;
        Ok(())
    }

    #[internal_mutation]
    pub async fn main_tick(ctx: &MutationCtx) -> Result<()> {
        ctx.db.insert(Usage { org: "tick".into() }).await?;
        Ok(())
    }

    #[mutation(org)]
    pub async fn upload_url(ctx: &MutationCtx) -> Result<String> {
        ctx.storage.generate_upload_url().await
    }

    #[internal_action(org)]
    pub async fn save(ctx: &ActionCtx) -> Result<Id<rxferrix::storage::StoredFile>> {
        ctx.storage.store(b"contents".to_vec(), None).await
    }

    #[query(org)]
    pub async fn file_url(ctx: &QueryCtx, id: Id<rxferrix::storage::StoredFile>) -> Result<Option<String>> {
        ctx.storage.get_url(id).await
    }
}

pub fn config() -> OrgsConfig {
    OrgsConfig::new::<app::can_open>()
}

pub fn options(orgs: OrgsConfig) -> AppOptions {
    AppOptions {
        dev: true,
        fsync_commits: false,
        auth: AuthConfig::password().rate_limits(None),
        orgs: Some(orgs),
        ..Default::default()
    }
}

struct Server {
    t: TestApp,
    addr: SocketAddr,
    http: Http,
}

/// A client's view of one org.
fn org(addr: SocketAddr, name: &str) -> Http {
    let mut http = Http::new(addr);
    http.base = format!("{}/api/orgs/{name}", http.base);
    http
}

impl Server {
    async fn start(options: AppOptions) -> Server {
        let t = TestApp::with_options(options).await.unwrap();
        t.start_scheduler().await.unwrap();
        let addr = t.serve().await.unwrap();
        Server { t, addr, http: Http::new(addr) }
    }

    async fn user(&self, name: &str) -> (String, String) {
        let tokens = self.http.sign_up(&format!("{name}@example.com"), "a long enough password").await;
        (token(&tokens, "accessToken"), token(&tokens, "userId"))
    }

    async fn create(&self, name: &str, token: &str) {
        self.http.ok("mutation", &app::create::path(), json!({ "org": name }), token).await;
    }

    async fn ws(&self, name: &str) -> Ws {
        Ws::connect_to(&format!("ws://{}/api/orgs/{name}", self.addr)).await
    }

    /// The org's directory (one that doesn't exist, if it has none).
    fn dir(&self, name: &str) -> std::path::PathBuf {
        org_dir(&self.t, name)
    }
}

pub fn org_dir(t: &TestApp, name: &str) -> std::path::PathBuf {
    let orgs = t.dir().join("orgs");
    let entries = std::fs::read_dir(&orgs).into_iter().flatten().flatten();
    let named = |dir: &std::path::PathBuf| dir.file_stem().is_some_and(|stem| stem == name);
    entries.map(|entry| entry.path()).find(named).unwrap_or(orgs.join(name))
}

pub async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(20), "waited too long: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_sign_in_and_separate_data() {
    let s = Server::start(options(config())).await;
    let ((ann, ann_id), (bob, _)) = (s.user("ann").await, s.user("bob").await);
    s.create("acme", &ann).await;
    s.create("globex", &bob).await;
    let (acme, globex) = (org(s.addr, "acme"), org(s.addr, "globex"));
    acme.ok("mutation", &app::add::path(), json!({ "text": "acme's" }), &ann).await;
    globex.ok("mutation", &app::add::path(), json!({ "text": "globex's" }), &bob).await;
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &ann).await, json!(["acme's"]));
    assert_eq!(globex.ok("query", &app::notes::path(), json!({}), &bob).await, json!(["globex's"]));
    assert_eq!(acme.ok("query", &app::whoami::path(), json!({}), &ann).await, json!(["acme", ann_id]));

    // Neither the other's members nor guests get in, whatever they call.
    for (kind, path, args) in [
        ("query", app::notes::path(), json!({})),
        ("mutation", app::add::path(), json!({ "text": "x" })),
        ("action", app::report::path(), json!({})),
    ] {
        for token in [Some(bob.as_str()), None] {
            let (status, body) = acme.call(kind, &path, args.clone(), token).await;
            assert_eq!((status, code_of(&body)), (403, "org_access_denied"), "{kind} {body}");
        }
        let (status, body) = acme.call(kind, &path, args.clone(), Some("not a token")).await;
        assert_eq!((status, code_of(&body)), (401, "invalid_token"), "{kind} {body}");
    }
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &ann).await, json!(["acme's"]));

    // Functions run in the database they are for.
    let (status, body) = acme.call("mutation", &app::create::path(), json!({ "org": "x" }), Some(&ann)).await;
    assert_eq!(status, 404, "{body}");
    assert!(body["errorMessage"].as_str().unwrap().contains("runs in the main database"), "{body}");
    let (status, body) = s.http.call("mutation", &app::add::path(), json!({ "text": "x" }), Some(&ann)).await;
    assert_eq!(status, 404, "{body}");
    assert!(body["errorMessage"].as_str().unwrap().contains("runs in an org's database"), "{body}");

    // An org's sign-in endpoints are the main app's.
    let tokens = acme.sign_in("ann@example.com", "a long enough password").await;
    let again = token(&tokens, "accessToken");
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &again).await, json!(["acme's"]));
    assert_eq!(s.http.post("/api/auth/signout", Some(&again), tokens.clone()).await.0, 200);
    assert_eq!(acme.call("query", &app::notes::path(), json!({}), Some(&again)).await.0, 401, "signed out everywhere");
    s.t.app().close_orgs().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_and_bad_names_create_nothing() {
    let s = Server::start(options(config())).await;
    let (ann, _) = s.user("ann").await;
    for bad in ["Acme", "-a", "a.b", ""] {
        let (status, body) = s.http.call("mutation", &app::create::path(), json!({ "org": bad }), Some(&ann)).await;
        assert_eq!((status, code_of(&body)), (400, "invalid_org_name"), "{bad:?} {body}");
    }
    s.create("acme", &ann).await;
    let (_, body) = s.http.call("mutation", &app::create::path(), json!({ "org": "acme" }), Some(&ann)).await;
    assert_eq!(code_of(&body), "org_exists");
    assert!(!s.t.dir().join("orgs").exists(), "made when it is first used");

    s.t.mutation::<app::join>(("ghost".to_string(), "nobody".to_string())).await.unwrap();
    for name in ["ghost", "..", "%2e%2e", "..%2f..%2fx", "ACME", "a%00b", "a%2fb"] {
        for path in ["/api/health", "/api/sync", "/api/storage/x", "/api/admin/logs", "/api/nothing", "/x", ""] {
            let (status, _) = s.http.get(&format!("/api/orgs/{name}{path}"), Some(&ann)).await;
            assert!((400..500).contains(&status), "{name}{path}: {status}");
        }
    }
    s.t.app().org_app("ghost").await.map(|_| ()).assert_user_error("org_not_found");
    assert_eq!(s.t.app().org_stats().opened, 0);
    assert!(!s.t.dir().join("orgs").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn sockets_follow_their_org_and_their_access() {
    let s = Server::start(options(config())).await;
    let ((ann, _), (bob, bob_id)) = (s.user("ann").await, s.user("bob").await);
    s.create("acme", &ann).await;
    s.create("globex", &ann).await;

    let mut acme = s.ws("acme").await;
    acme.authenticate(Some(&ann)).await;
    let (notes, first) = acme.subscribe(&app::notes::path(), json!({})).await;
    assert_eq!(first, json!([]));
    let acme_app = s.t.app().org_app("acme").await.unwrap();
    let reruns = acme_app.subscription_stats().reruns;
    // A write in another org isn't seen here, and doesn't make anything run again.
    s.t.app().org_app("globex").await.unwrap().mutation::<app::add>(("elsewhere".to_string(),)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(acme_app.subscription_stats().reruns, reruns);
    acme_app.mutation::<app::add>(("here".to_string(),)).await.unwrap();
    assert_eq!(acme.next_value(notes).await, json!(["here"]));

    // Without access: queries and calls are refused, the socket stays.
    let mut theirs = s.ws("acme").await;
    theirs.authenticate(Some(&bob)).await;
    theirs
        .send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 7, "udfPath": app::notes::path(), "args": {} }] }))
        .await;
    let failed = recv_until(&mut theirs, |m| m["type"] == "Transition" && m["endVersion"]["querySet"] == 1).await;
    assert_eq!(failed["modifications"][0]["type"], "QueryFailed", "{failed}");
    assert_eq!(failed["modifications"][0]["errorData"]["code"], "org_access_denied", "{failed}");
    theirs
        .send(json!({ "type": "Mutation", "requestId": 1, "udfPath": app::add::path(), "args": { "text": "no" } }))
        .await;
    let refused = recv_until(&mut theirs, |m| m["type"] == "MutationResponse").await;
    assert_eq!(refused["errorData"]["code"], "org_access_denied", "{refused}");
    theirs.send(json!({ "type": "Action", "requestId": 2, "udfPath": app::report::path(), "args": {} })).await;
    let refused = recv_until(&mut theirs, |m| m["type"] == "ActionResponse").await;
    assert_eq!(refused["errorData"]["code"], "org_access_denied", "{refused}");
    assert_eq!(acme_app.query::<app::notes>(()).await.unwrap(), ["here"]);

    // Let in: the server ends the socket, and the next one gets the data.
    s.t.mutation::<app::join>(("acme".to_string(), bob_id.clone())).await.unwrap();
    let ended = recv_until(&mut theirs, |m| m["type"] == "FatalError").await;
    assert!(ended["error"].as_str().unwrap().contains("access"), "{ended}");
    let mut theirs = s.ws("acme").await;
    theirs.authenticate(Some(&bob)).await;
    assert_eq!(theirs.subscribe(&app::notes::path(), json!({})).await.1, json!(["here"]));

    // Out again: the same, at once.
    s.t.mutation::<app::leave>(("acme".to_string(), bob_id)).await.unwrap();
    recv_until(&mut theirs, |m| m["type"] == "FatalError").await;
    // Signing out of the main app ends the sockets on every org.
    s.http.post("/api/auth/signout", Some(&ann), json!({})).await;
    recv_until(&mut acme, |m| m["type"] == "AuthError").await;
    drop(acme_app);
    s.t.app().close_orgs().await;
}

/// A guest's queries, then a sign-in on the same socket: what they asked for as a guest isn't left unanswered.
#[tokio::test(flavor = "multi_thread")]
async fn signing_in_on_a_refused_socket_starts_it_over() {
    let s = Server::start(options(config())).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    let mut ws = s.ws("acme").await;
    ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::notes::path(), "args": {} }] }))
        .await;
    let failed = recv_until(&mut ws, |m| m["type"] == "Transition" && m["endVersion"]["querySet"] == 1).await;
    assert_eq!(failed["modifications"][0]["type"], "QueryFailed", "{failed}");
    ws.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": ann })).await;
    recv_until(&mut ws, |m| m["type"] == "FatalError").await;
}

/// Sockets of those who aren't let in, whatever they send, don't open the org, nor keep a member out.
#[tokio::test(flavor = "multi_thread")]
async fn outsiders_sockets_open_nothing() {
    let s = Server::start(options(config().max_open(1))).await;
    let ((ann, _), (bob, bob_id)) = (s.user("ann").await, s.user("bob").await);
    s.create("acme", &ann).await;
    s.create("globex", &ann).await;
    let add = json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::notes::path(), "args": {} }] });
    let mut outside = Vec::new();
    for (org, token) in [("acme", Some(&bob)), ("globex", Some(&bob)), ("acme", None), ("globex", None)] {
        let mut ws = s.ws(org).await;
        if let Some(token) = token {
            ws.authenticate(Some(token)).await;
        }
        ws.send(add.clone()).await;
        let failed = recv_until(&mut ws, |m| m["type"] == "Transition" && m["endVersion"]["querySet"] == 1).await;
        assert_eq!(failed["modifications"][0]["errorData"]["code"], "org_access_denied", "{failed}");
        // A function of the main database isn't reached through it either.
        for (id, path) in [(1, app::add::path()), (2, app::create::path())] {
            let args = json!({ "text": "x", "org": "sneaky" });
            ws.send(json!({ "type": "Mutation", "requestId": id, "udfPath": path, "args": args })).await;
            let refused = recv_until(&mut ws, |m| m["type"] == "MutationResponse" && m["requestId"] == id).await;
            assert_eq!(refused["errorData"]["code"], "org_access_denied", "{refused}");
        }
        outside.push(ws);
    }
    let mut bad = s.ws("acme").await;
    bad.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": "nonsense" })).await;
    recv_until(&mut bad, |m| m["type"] == "AuthError").await;
    assert_eq!(s.http.get("/api/orgs/acme/api/health", None).await.0, 200);
    assert_eq!(s.t.app().org_stats().opened, 0);

    // The one place is free for a member, on each org in turn.
    for name in ["acme", "globex"] {
        let mut ws = s.ws(name).await;
        ws.authenticate(Some(&ann)).await;
        assert_eq!(ws.subscribe(&app::notes::path(), json!({})).await.1, json!([]));
    }
    assert_eq!(s.t.app().org_stats().opened, 2);
    // Let in, the refused socket ends too.
    s.t.mutation::<app::join>(("acme".to_string(), bob_id)).await.unwrap();
    recv_until(&mut outside[0], |m| m["type"] == "FatalError").await;
    s.t.app().close_orgs().await;
}

/// Deleting an org ends its sockets.
#[tokio::test(flavor = "multi_thread")]
async fn sockets_end_with_their_org() {
    let s = Server::start(options(config())).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    let mut ws = s.ws("acme").await;
    ws.authenticate(Some(&ann)).await;
    ws.subscribe(&app::notes::path(), json!({})).await;
    s.t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), ws.drain_until_closed()).await.expect("the socket ends");
    until("deleted", async || !s.dir("acme").exists()).await;
}

pub async fn recv_until(ws: &mut Ws, is: impl Fn(&Value) -> bool) -> Value {
    let next = async {
        loop {
            let m = ws.recv().await;
            if is(&m) {
                return m;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), next).await.expect("no such message")
}

/// Orgs that close as soon as nobody uses them, under constant requests: none fails, and no write is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_and_opening_under_load_loses_nothing() {
    let s = Server::start(options(config().idle(Duration::ZERO).max_open(3))).await;
    let (ann, _) = s.user("ann").await;
    let names: Vec<String> = (0..5).map(|n| format!("org{n}")).collect();
    for name in &names {
        s.create(name, &ann).await;
    }
    let written: Arc<Vec<AtomicU64>> = Arc::new(names.iter().map(|_| AtomicU64::new(0)).collect());
    let busy = Arc::new(AtomicU64::new(0));
    // Until orgs have come and gone often, which takes a busy machine longer.
    let started = Instant::now();
    let app = s.t.app().clone();
    let clients = (0..6usize).map(|c| {
        let (addr, names, written, busy, ann) = (s.addr, names.clone(), written.clone(), busy.clone(), ann.clone());
        let app = app.clone();
        tokio::spawn(async move {
            let mut n = c;
            let ran = |secs| started.elapsed() > Duration::from_secs(secs);
            while !ran(5) || (app.org_stats().closed <= 20 && !ran(60)) {
                n = n.wrapping_mul(31).wrapping_add(7);
                let i = n % names.len();
                let http = org(addr, &names[i]);
                let args = json!({ "text": n.to_string() });
                let (status, body) = http.call("mutation", &app::add::path(), args, Some(&ann)).await;
                match status {
                    200 => written[i].fetch_add(1, Ordering::Relaxed),
                    // All of `max_open` are in use.
                    503 => busy.fetch_add(1, Ordering::Relaxed),
                    _ => panic!("{status} {body}"),
                };
                tokio::time::sleep(Duration::from_millis((n % 40) as u64)).await;
            }
        })
    });
    for client in futures::future::join_all(clients).await {
        client.unwrap();
    }
    let stats = s.t.app().org_stats();
    println!("{stats:?}, {} refused, {written:?}", busy.load(Ordering::Relaxed));
    assert!(stats.closed > 20, "it must have closed and opened often: {stats:?}");
    assert!(stats.open <= 3, "{stats:?}");
    for (name, written) in names.iter().zip(written.iter()) {
        let org = s.t.app().org_app(name).await.unwrap();
        assert_eq!(org.query::<app::notes>(()).await.unwrap().len() as u64, written.load(Ordering::Relaxed), "{name}");
    }
    until("all closed", async || s.t.app().org_stats().open == 0).await;
    for name in &names {
        assert!(!rxferrix::ops::DirLock::is_locked(&s.dir(name)), "{name} is let go of");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_socket_keeps_its_org_open() {
    let s = Server::start(options(config().idle(Duration::from_millis(50)))).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    let mut ws = s.ws("acme").await;
    ws.authenticate(Some(&ann)).await;
    let (notes, _) = ws.subscribe(&app::notes::path(), json!({})).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((s.t.app().org_stats().open, s.t.app().org_stats().closed), (1, 0));
    org(s.addr, "acme").ok("mutation", &app::add::path(), json!({ "text": "hi" }), &ann).await;
    assert_eq!(ws.next_value(notes).await, json!(["hi"]));
    drop(ws);
    until("closed once the socket is gone", async || s.t.app().org_stats().open == 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_org_is_opened_for_its_jobs() {
    let s = Server::start(options(config().idle(Duration::from_millis(50)))).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    org(s.addr, "acme").ok("mutation", &app::add_later::path(), json!({ "text": "later", "ms": 6500 }), &ann).await;
    until("closed", async || s.t.app().org_stats().open == 0).await;
    assert_eq!(s.t.app().org_stats().opened, 1);
    until("opened by the job", async || s.t.app().org_stats().opened == 2).await;
    until("closed again", async || s.t.app().org_stats().open == 0).await;
    let acme = s.t.app().org_app("acme").await.unwrap();
    assert_eq!(acme.query::<app::notes>(()).await.unwrap(), ["later"]);
}

/// The server stops without closing its orgs (a crash): the next one runs what they had scheduled, unasked.
#[tokio::test(flavor = "multi_thread")]
async fn jobs_of_orgs_open_at_a_crash_run_after_the_restart() {
    let t = TestApp::with_options(options(config())).await.unwrap();
    t.start_scheduler().await.unwrap();
    t.mutation::<app::create_empty>(("acme".to_string(),)).await.unwrap();
    let acme = t.app().org_app("acme").await.unwrap();
    acme.mutation::<app::add_later>(("after".to_string(), 60_000)).await.unwrap();
    // The files as a crash would leave them.
    let copy = tempfile::tempdir().unwrap();
    let ok = std::process::Command::new("cp").arg("-a").arg(t.dir().join(".")).arg(copy.path()).status().unwrap();
    assert!(ok.success());
    drop(acme);
    t.app().close_orgs().await;

    let app = rxferrix::App::open(copy.path(), options(config().idle(Duration::from_millis(50)))).await.unwrap();
    app.start_scheduler().await.unwrap();
    until("looked into", async || app.org_stats().closed == 1).await;
    // Closed with the time of its job noted: it is opened for it.
    app.db().clock().advance(Duration::from_secs(61));
    until("run", async || app.org_stats().closed == 2).await;
    assert_eq!(app.org_app("acme").await.unwrap().query::<app::notes>(()).await.unwrap(), ["after"]);
    app.close_orgs().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn crons_run_where_their_function_does() {
    let scheduler = SchedulerOptions::default()
        .interval::<app::tick>("tick", Duration::from_secs(3600), ())
        .interval::<app::main_tick>("main tick", Duration::from_secs(3600), ());
    let t = TestApp::with_options(AppOptions { scheduler, ..options(config().idle(Duration::from_millis(50))) })
        .await
        .unwrap();
    t.start_scheduler().await.unwrap();
    for name in ["acme", "globex"] {
        t.mutation::<app::create_empty>((name.to_string(),)).await.unwrap();
        t.app().org_app(name).await.unwrap();
    }
    until("both closed", async || t.app().org_stats().open == 0).await;
    t.app().db().clock().advance(Duration::from_secs(3601));
    until("both ran", async || t.app().org_stats().closed == 4).await;
    for name in ["acme", "globex"] {
        let org = t.app().org_app(name).await.unwrap();
        assert_eq!(org.query::<app::notes>(()).await.unwrap(), [format!("tick {name}")]);
    }
    t.run_due_jobs().await.unwrap();
    assert_eq!(t.query::<app::usage>(()).await.unwrap(), ["tick"]);
    t.app().close_orgs().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_an_org_deletes_its_files_only() {
    let s = Server::start(options(config())).await;
    let (ann, _) = s.user("ann").await;
    for name in ["acme", "globex"] {
        s.create(name, &ann).await;
        org(s.addr, name).ok("mutation", &app::add::path(), json!({ "text": name }), &ann).await;
    }
    let mut ws = s.ws("acme").await;
    ws.authenticate(Some(&ann)).await;
    assert!(s.t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap());
    assert!(!s.t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap());
    until("deleted", async || !s.dir("acme").exists()).await;
    assert!(s.dir("globex").join("data.db").exists());
    let gone = async || s.t.app().org_app("acme").await.is_err_and(|e| e.to_string().contains("no such organization"));
    until("gone", gone).await;
    // The name can be used again, for an empty org.
    until("free", async || s.t.mutation::<app::create_empty>(("acme".to_string(),)).await.is_ok()).await;
    let acme = org(s.addr, "acme");
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &ann).await, json!([]));
    let globex = org(s.addr, "globex");
    assert_eq!(globex.ok("query", &app::notes::path(), json!({}), &ann).await, json!(["globex"]));
    s.t.app().close_orgs().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn actions_reach_the_other_database_and_files_stay_in_theirs() {
    let mut options = options(config());
    options.auth = options.auth.public_url("http://test.invalid");
    options.storage.public_url = Some(String::new());
    let s = Server::start(options).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    s.create("globex", &ann).await;
    s.t.action::<app::seed>(("acme".to_string(),)).await.unwrap();
    let acme = org(s.addr, "acme");
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &ann).await, json!(["seeded"]));
    acme.ok("action", &app::report::path(), json!({}), &ann).await;
    assert_eq!(s.t.query::<app::usage>(()).await.unwrap(), ["acme"]);

    let url = acme.ok("mutation", &app::upload_url::path(), json!({}), &ann).await;
    let url = url.as_str().unwrap();
    assert!(url.starts_with("/api/orgs/acme/api/storage/"), "{url}");
    // Signed for this org only.
    for elsewhere in [url.replace("/orgs/acme/", "/orgs/globex/"), url.replace("/api/orgs/acme/", "/")] {
        let sent = s.http.client.post(format!("{}{elsewhere}", s.http.base)).body("contents").send().await.unwrap();
        assert_eq!(sent.status(), 403, "{elsewhere}");
    }
    let sent = s.http.client.post(format!("{}{url}", s.http.base)).body("contents").send().await.unwrap();
    assert_eq!(sent.status(), 200);
    let id = sent.json::<Value>().await.unwrap()["storageId"].clone();
    let url = acme.ok("query", &app::file_url::path(), json!({ "id": id }), &ann).await;
    let got = s.http.client.get(format!("{}{}", s.http.base, url.as_str().unwrap())).send().await.unwrap();
    assert_eq!((got.status().as_u16(), got.text().await.unwrap().as_str()), (200, "contents"));
    // Not under another org's URL, nor the main app's.
    for base in ["/api/orgs/globex", ""] {
        let url = format!("{}{base}/api/storage/{}", s.http.base, id.as_str().unwrap());
        assert_eq!(s.http.client.get(url).send().await.unwrap().status(), 404, "{base}");
    }
    assert!(s.dir("acme").join("storage").join(id.as_str().unwrap()).exists());
    s.t.app().close_orgs().await;
}

/// A client that goes away while its org is being opened doesn't leave it half open.
#[tokio::test(flavor = "multi_thread")]
async fn a_canceled_request_doesnt_break_the_opening() {
    let t = TestApp::with_options(options(config().idle(Duration::ZERO))).await.unwrap();
    t.start_scheduler().await.unwrap();
    t.mutation::<app::create_empty>(("acme".to_string(),)).await.unwrap();
    let failed = AtomicBool::new(false);
    for n in 0..60 {
        let app = t.app().clone();
        let _ = tokio::time::timeout(Duration::from_millis(n % 20), async move { app.org_app("acme").await }).await;
        if n % 10 == 9 {
            let org = t.app().org_app("acme").await.unwrap();
            failed.fetch_or(org.mutation::<app::add>((n.to_string(),)).await.is_err(), Ordering::Relaxed);
        }
    }
    assert!(!failed.into_inner());
    let org = t.app().org_app("acme").await.unwrap();
    assert_eq!(org.query::<app::notes>(()).await.unwrap().len(), 6);
    let guest = org.run_query(&app::notes::path(), json!({}), &Identity::default()).await;
    assert!(guest.result.is_ok(), "server code isn't asked");
    drop(org);
    until("closed", async || t.app().org_stats().open == 0).await;
}

/// More at once than may be open: they wait their turn, and only a limit that stays reached is an error.
#[tokio::test(flavor = "multi_thread")]
async fn requests_wait_for_room() {
    let t = TestApp::with_options(options(config().max_open(3))).await.unwrap();
    t.start_scheduler().await.unwrap();
    for n in 0..30 {
        t.mutation::<app::create_empty>((format!("org{n}"),)).await.unwrap();
    }
    let all = futures::stream::iter(0..30).map(|n| {
        let app = t.app();
        async move { app.org_app(&format!("org{n}")).await?.mutation::<app::add>(("x".to_string(),)).await }
    });
    for result in all.buffer_unordered(6).collect::<Vec<_>>().await {
        result.unwrap();
    }
    assert!(t.app().org_stats().open <= 3);
    let mut held = Vec::new();
    for n in 0..3 {
        held.push(t.app().org_app(&format!("org{n}")).await.unwrap());
    }
    let refused = t.app().org_app("org3").await.map(|_| ()).unwrap_err();
    assert!(refused.to_string().contains("too many orgs"), "{refused:#}");
    held.pop();
    t.app().org_app("org3").await.unwrap();
}

/// Nothing of a closed org stays behind in memory.
#[tokio::test(flavor = "multi_thread")]
async fn closed_orgs_are_gone() {
    let t = TestApp::with_options(options(config().idle(Duration::ZERO))).await.unwrap();
    t.start_scheduler().await.unwrap();
    t.mutation::<app::create_empty>(("acme".to_string(),)).await.unwrap();
    let files = || std::fs::read_dir("/proc/self/fd").into_iter().flatten().flatten();
    let open_files = || {
        let of_ours =
            |f: &std::fs::DirEntry| std::fs::read_link(f.path()).is_ok_and(|p| p.starts_with(t.dir().join("orgs")));
        files().filter(of_ours).count()
    };
    for n in 0..5 {
        let org = t.app().org_app("acme").await.unwrap();
        org.mutation::<app::add>((n.to_string(),)).await.unwrap();
        assert!(!cfg!(target_os = "linux") || open_files() > 0);
        drop(org);
        until("closed", async || t.app().org_stats().open == 0).await;
        until("its files closed", async || open_files() == 0).await;
    }
}

#[test]
fn org_crons_need_no_orgs_to_be_declared() {
    // Only that a `CronSpec` of an org's function builds like any other.
    let _ = CronSpec::interval::<app::tick>("tick", Duration::from_secs(60), ());
}

/// An org's functions read the environment variables and the users that are set in the main database, live.
#[tokio::test(flavor = "multi_thread")]
async fn orgs_have_the_variables_and_users_of_the_main_database() {
    let s = Server::start(options(config())).await;
    let main = s.t.app();
    let ((ann, ann_id), (bob, bob_id)) = (s.user("ann").await, s.user("bob").await);
    let set = async |name: &str, value: Option<&str>| {
        let (path, args) = match value {
            Some(value) => ("_system/env:set", json!({ "name": name, "value": value })),
            None => ("_system/env:remove", json!({ "name": name })),
        };
        let admin = Identity { admin_id: Some(ADMIN.into()), ..Default::default() };
        main.execute_mutation(path, args, &admin, None).await.result.unwrap();
    };
    let rename = async |token: &str, name: &str| {
        s.http.ok("mutation", "_system/auth:update_profile", json!({ "name": name }), token).await;
    };
    set("KEY", Some("one")).await;
    rename(&ann, "Ann").await;
    s.create("acme", &ann).await;
    s.t.mutation::<app::join>(("acme".to_string(), bob_id.clone())).await.unwrap();

    let mut ws = s.ws("acme").await;
    ws.authenticate(Some(&ann)).await;
    let (key, first) = ws.subscribe(&app::setting::path(), json!({ "name": "KEY" })).await;
    assert_eq!(first, json!("one"));
    let (me, first) = ws.subscribe("_system/auth:me", json!({})).await;
    assert_eq!((&first["_id"], &first["name"]), (&json!(ann_id), &json!("Ann")));
    set("KEY", Some("two")).await;
    assert_eq!(ws.next_value(key).await, json!("two"));
    set("KEY", None).await;
    assert_eq!(ws.next_value(key).await, Value::Null);
    set("KEY", Some("three")).await;
    assert_eq!(ws.next_value(key).await, json!("three"));
    rename(&ann, "Anna").await;
    assert_eq!(ws.next_value(me).await["name"], "Anna");

    // Someone who comes in with a request, and what they write.
    let acme = org(s.addr, "acme");
    rename(&bob, "Bob").await;
    let bobs = acme.ok("query", "_system/auth:me", json!({}), &bob).await;
    assert_eq!((&bobs["_id"], &bobs["name"]), (&json!(bob_id), &json!("Bob")));
    acme.ok("mutation", &app::add::path(), json!({ "text": "hi" }), &bob).await;
    let (authors, mut names) = ws.subscribe(&app::authors::path(), json!({})).await;
    if names == json!([]) {
        // Another connection's write can be a moment behind the first answer.
        names = ws.next_value(authors).await;
    }
    assert_eq!(names, json!(["Bob"]));
    // Accounts aren't an org's to change.
    let (status, body) = acme.call("mutation", &app::delete_user::path(), json!({ "user": ann_id }), Some(&ann)).await;
    assert_eq!(status, 500, "{body}");
    assert!(body["errorMessage"].as_str().unwrap().contains("ctx.users works in the main database"), "{body}");
    main.auth().delete_user(main, bob_id.parse().unwrap()).await.unwrap().unwrap();
    assert_eq!(ws.next_value(authors).await, json!([null]));

    s.t.app().close_orgs().await;
}

/// The same, for an org that is closed while they change.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_org_catches_up_with_the_main_database() {
    let s = Server::start(options(config().idle(Duration::from_millis(30)))).await;
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    let acme = org(s.addr, "acme");
    let name = async || acme.ok("query", "_system/auth:me", json!({}), &ann).await["name"].clone();
    assert_eq!(name().await, Value::Null);
    until("closed", async || s.t.app().org_stats().open == 0).await;
    s.http.ok("mutation", "_system/auth:update_profile", json!({ "name": "Ann" }), &ann).await;
    assert_eq!(name().await, "Ann");
    s.t.app().close_orgs().await;
}

/// An id of an administrator that needs no row: the system functions only ask whether there is one.
const ADMIN: &str = "00000000000000000000000000";

/// System functions about what is only in the main database say so on an org's URL; the others work there.
#[tokio::test(flavor = "multi_thread")]
async fn system_functions_of_the_main_database_arent_an_orgs() {
    let s = Server::start(options(config())).await;
    let app = s.t.app();
    app.auth().create_admin(app, "admin@example.com", "admin password".into()).await.unwrap();
    let admin = token(&s.http.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let (ann, ann_id) = s.user("ann").await;
    s.create("acme", &ann).await;
    let acme = org(s.addr, "acme");
    acme.ok("mutation", &app::add::path(), json!({ "text": "hi" }), &ann).await;
    for (kind, path, args) in [
        ("query", "_system/env:list", json!({})),
        ("mutation", "_system/env:set", json!({ "name": "A", "value": "b" })),
        ("action", "_system/settings:get", json!({})),
        ("mutation", "_system/dashboard:delete_user", json!({ "user": ann_id })),
        ("query", "_system/dashboard:my_sessions", json!({})),
        ("query", "_system/orgs/servers:list_servers", json!({})),
        ("mutation", "_system/orgs/servers:move_to", json!({ "name": "acme", "to": "main" })),
    ] {
        let (status, body) = acme.call(kind, path, args, Some(&admin)).await;
        assert_eq!(status, 404, "{path} {body}");
        assert!(body["errorMessage"].as_str().unwrap().contains("runs in the main database"), "{path} {body}");
    }
    let edit = json!({ "id": ann_id, "patch": { "name": "Not Ann" } });
    let (_, body) = acme.call("mutation", "_system/dashboard:patch_document", edit, Some(&admin)).await;
    assert_eq!(code_of(&body), "read_only_table", "{body}");

    let tables = acme.ok("query", "_system/dashboard:tables", json!({}), &admin).await;
    let notes = tables.as_array().unwrap().iter().find(|t| t["name"] == "org_notes").unwrap();
    assert_eq!(notes["documents"], 1, "{notes}");
    let run = json!({ "path": app::whoami::path(), "args": {}, "asUser": ann_id });
    let ran = acme.ok("action", "_system/dashboard:run_function", run, &admin).await;
    assert_eq!(ran["value"], json!(["acme", ann_id]), "{ran}");
    s.t.app().close_orgs().await;
}

/// The dashboard of one org: the administrators' endpoints below its URL are about its database alone, and only for
/// them; what is about the server stays with the main one.
#[tokio::test(flavor = "multi_thread")]
async fn administrators_look_into_an_org() {
    let mut options = options(config());
    let to = tempfile::tempdir().unwrap();
    options.ops.backup_target = Some(to.path().to_str().unwrap().into());
    let s = Server::start(options).await;
    let app = s.t.app();
    app.auth().create_admin(app, "admin@example.com", "admin password".into()).await.unwrap();
    let (ann, _) = s.user("ann").await;
    for name in ["acme", "acorn", "globex"] {
        s.create(name, &ann).await;
    }
    let acme = org(s.addr, "acme");
    // Its sign-in works at the org's URL too.
    let admin = token(&acme.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let page = json!({ "search": "ac", "paginationOpts": { "numItems": 10, "cursor": null } });
    let listed = s.http.ok("query", "_system/orgs:list", page.clone(), &admin).await;
    let names: Vec<&str> = listed["page"].as_array().unwrap().iter().map(|o| o["name"].as_str().unwrap()).collect();
    assert_eq!((names, &listed["page"][0]["used"]), (vec!["acme", "acorn"], &json!(false)));
    let (_, refused) = s.http.call("query", "_system/orgs:list", page.clone(), Some(&ann)).await;
    assert_eq!(code_of(&refused), "forbidden");
    let status = s.http.get("/api/admin/orgs", Some(&admin)).await.1;
    assert_eq!((&status["enabled"], &status["open"]), (&json!(true), &json!(0)));

    // Refused before the org is opened.
    for (token, expected) in [(None, 401), (Some(ann.as_str()), 403)] {
        assert_eq!(acme.get("/api/admin/logs", token).await.0, expected);
    }
    assert_eq!(org(s.addr, "none").get("/api/admin/logs", Some(&admin)).await.0, 404);
    assert_eq!(s.t.app().org_stats().opened, 0);

    assert_eq!(acme.call("query", "_system/orgs:list", page, Some(&admin)).await.0, 404);
    acme.ok("mutation", &app::add::path(), json!({ "text": "one" }), &ann).await;
    app.org_app("acme").await.unwrap().logs().flush().await.unwrap();
    let (code, logs) = acme.get("/api/admin/logs?excludeSystem=true", Some(&admin)).await;
    let paths: Vec<&str> = logs["entries"].as_array().unwrap().iter().map(|e| e["path"].as_str().unwrap()).collect();
    assert_eq!((code, paths), (200, vec![app::add::path().as_str()]));
    let counts = acme.get("/api/admin/stats/table-documents", Some(&admin)).await.1;
    assert_eq!((&counts["documents"]["org_notes"], &counts["documents"]["_orgs"]), (&json!(1), &json!(0)));
    for path in ["client-ip", "orgs", "olap"] {
        assert_eq!(acme.get(&format!("/api/admin/{path}"), Some(&admin)).await.0, 404, "{path}");
    }

    // A backup of it alone, restored while the others are used: it closes for it, and opens again.
    let (code, made) = acme.post("/api/admin/backups", Some(&admin), json!({})).await;
    assert_eq!(code, 201, "{made}");
    acme.ok("mutation", &app::add::path(), json!({ "text": "two" }), &ann).await;
    let name = made["name"].as_str().unwrap();
    let (code, staged) = acme.post(&format!("/api/admin/backups/{name}/restore"), Some(&admin), json!({})).await;
    assert_eq!((code, &staged["restart"]["available"]), (200, &json!(true)), "{staged}");
    assert!(s.http.get("/api/admin/restore", Some(&admin)).await.1["pendingRestore"].is_null());
    let globex = s.t.app().org_app("globex").await.unwrap();
    let (code, body) = acme.post("/api/admin/restore/restart", Some(&admin), json!({})).await;
    assert!((200..300).contains(&code), "{code} {body}");
    until("restored", async || {
        let (code, body) = acme.get("/api/admin/restore", Some(&admin)).await;
        code == 200 && body["pendingRestore"].is_null()
    })
    .await;
    assert_eq!(acme.ok("query", &app::notes::path(), json!({}), &ann).await, json!(["one"]));
    globex.mutation::<app::add>(("still open".to_string(),)).await.unwrap();
    drop(globex);
    s.t.app().close_orgs().await;
}

/// A second org of a deleted one's name has nothing of the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_can_be_used_again() {
    let t = TestApp::with_options(options(config())).await.unwrap();
    t.start_scheduler().await.unwrap();
    let mut dirs = Vec::new();
    for text in ["first", "second"] {
        t.mutation::<app::create_empty>(("acme".to_string(),)).await.unwrap();
        let acme = t.app().org_app("acme").await.unwrap();
        assert!(acme.query::<app::notes>(()).await.unwrap().is_empty());
        acme.mutation::<app::add>((text.to_string(),)).await.unwrap();
        dirs.push(org_dir(&t, "acme"));
        drop(acme);
        t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap();
        until("deleted", async || !org_dir(&t, "acme").exists()).await;
        until("its name is free", async || t.mutation::<app::create_empty>(("acme".to_string(),)).await.is_ok()).await;
        t.mutation::<app::delete>(("acme".to_string(),)).await.unwrap();
        until("deleted again", async || t.query::<app::orgs>(()).await.unwrap() == 0).await;
    }
    assert_ne!(dirs[0], dirs[1]);
}

/// An org whose files are gone isn't started over with an empty database.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_database_isnt_replaced_by_an_empty_one() {
    let t = TestApp::with_options(options(config().idle(Duration::from_millis(20)))).await.unwrap();
    t.start_scheduler().await.unwrap();
    t.mutation::<app::create_empty>(("acme".to_string(),)).await.unwrap();
    let acme = t.app().org_app("acme").await.unwrap();
    acme.mutation::<app::add>(("x".to_string(),)).await.unwrap();
    drop(acme);
    until("closed", async || t.app().org_stats().open == 0).await;
    let dir = org_dir(&t, "acme");
    std::fs::rename(&dir, t.dir().join("elsewhere")).unwrap();
    for _ in 0..2 {
        let refused = t.app().org_app("acme").await.map(|_| ()).unwrap_err();
        assert!(format!("{refused:#}").contains("its database is gone"), "{refused:#}");
        // What it has to do by itself doesn't wait for the next request: it is tried again.
        let row = t.query::<app::row>(("acme".to_string(),)).await.unwrap();
        assert!(!row.open && row.next_wake.is_some(), "{row:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::rename(t.dir().join("elsewhere"), &dir).unwrap();
    assert_eq!(t.app().org_app("acme").await.unwrap().query::<app::notes>(()).await.unwrap(), ["x"]);
}

/// The rate limits set in the dashboard, which are the main database's, count what is sent to an org's URL.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_apply_to_orgs() {
    let s = Server::start(options(config())).await;
    let app = s.t.app().clone();
    app.auth().create_admin(&app, "admin@example.com", "admin password".into()).await.unwrap();
    let admin = token(&s.http.admin_sign_in("admin@example.com", "admin password").await, "accessToken");
    let (ann, _) = s.user("ann").await;
    s.create("acme", &ann).await;
    let acme = org(s.addr, "acme");
    let limit = async |label: &str| {
        let rules = json!([{ "label": label, "maxRequests": 2, "intervalSecs": 3600, "audience": "all" }]);
        let settings = json!({ "rateLimits": { "enabled": true, "rules": rules } });
        s.http.ok("action", "_system/settings:update", settings, &admin).await;
    };
    let add = async |token: &str| acme.call("mutation", &app::add::path(), json!({ "text": "x" }), Some(token)).await.0;
    for label in ["/api/mutation".to_string(), app::add::path()] {
        limit(&label).await;
        assert_eq!((add(&ann).await, add(&ann).await, add(&ann).await), (200, 200, 429), "{label}");
        assert_eq!(add(&admin).await, 200, "{label}: never an administrator");
    }
}
