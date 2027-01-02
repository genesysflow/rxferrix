//! Replacing the server's key (`auth_secret.key`): nobody is signed out and nothing stored is lost, on one server and on
//! several that go on meanwhile, and the old key is of no use after it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD, HEXLOWER};
use rxferrix::auth::tokens::{AccessClaims, Keys};
use rxferrix::auth::totp::{code_at, step_at};
use rxferrix::auth::{AuthConfig, MemoryMailer};
use rxferrix::runtime::AppOptions;
use rxferrix::testing::TestApp;
use rxferrix::{FunctionRef, RxFerrix};
use serde_json::{Value, json};

use crate::authkit::{Http, code_of, token};
use crate::orgs::app as org;
#[cfg(unix)] // like `crate::servers`
use crate::servers::{NAMES, Servers, write};
use crate::storage::app as files;

const PASSWORD: &str = "a long enough password";

fn key(dir: &Path, args: &[&str]) -> rxferrix::Result<()> {
    let dir = dir.display().to_string();
    let args = ["app", "key"].iter().chain(args).chain(&["--dir", &dir]).map(Into::into).collect::<Vec<_>>();
    RxFerrix::new().run_args(args)
}

fn file(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("auth_secret.key")).unwrap()
}

/// The first line's keys: of the key in use.
fn keys_in(dir: &Path) -> Keys {
    Keys::from_secret(&HEXLOWER.decode(file(dir).lines().next().unwrap().as_bytes()).unwrap())
}

fn now_s() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
}

/// What someone with `keys` and a copy of the database makes: a token for the session that `access` is of.
fn forged(keys: &Keys, access: &str) -> String {
    let payload = BASE64URL_NOPAD.decode(access.split('.').nth(1).unwrap().as_bytes()).unwrap();
    let real: AccessClaims = serde_json::from_slice(&payload).unwrap();
    keys.sign(&AccessClaims::new(real.sub, real.sid, real.adm, now_s(), 600))
}

/// A user, a client of the server, and what they have from it.
struct Before {
    access: String,
    refresh: String,
    /// The refresh token before `refresh`: the answer to its refresh was lost.
    lost: String,
    /// Another session's, which nobody uses until the key was replaced.
    asleep: String,
    totp: Vec<u8>,
    recovery: Vec<String>,
    magic: String,
    file: String,
    file_url: String,
    upload_url: String,
    org_url: String,
}

struct App {
    t: TestApp,
    http: Http,
    addr: SocketAddr,
    mailer: Arc<MemoryMailer>,
}

impl App {
    async fn start() -> App {
        let mailer = MemoryMailer::new();
        let mut options = AppOptions { dev: true, ..crate::orgs::options(crate::orgs::config()) };
        options.auth = AuthConfig::password()
            .magic_link()
            .mailer(mailer.clone())
            .rate_limits(None)
            .refresh_reuse_grace(Duration::from_secs(60))
            .redirect_url("http://app.test");
        let t = TestApp::with_options(options).await.unwrap();
        App::of(t, mailer).await
    }

    async fn of(t: TestApp, mailer: Arc<MemoryMailer>) -> App {
        t.start_scheduler().await.unwrap();
        let addr = t.serve().await.unwrap();
        App { t, http: Http::new(addr), addr, mailer }
    }

    async fn restart(self) -> App {
        // (The server of the one before is still there, in this process.)
        self.t.app().close_orgs().await;
        App::of(self.t.restart().await.unwrap(), self.mailer).await
    }

    fn org(&self) -> Http {
        let mut http = Http::new(self.addr);
        http.base = format!("{}/api/orgs/acme", http.base);
        http
    }

    async fn email(&self, to: &str, key: &str) -> String {
        let key = format!("#{key}=");
        for _ in 0..500 {
            if let Some(mail) = self.mailer.emails().iter().rfind(|m| m.to == to && m.body.contains(&key)) {
                let rest = mail.body.split(&key).nth(1).unwrap();
                return rest.split(|c: char| !c.is_ascii_alphanumeric() && !"-_".contains(c)).next().unwrap().into();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no such email")
    }

    async fn refresh(&self, refresh: &str) -> (u16, Value) {
        self.http.post("/api/auth/refresh", None, json!({ "refreshToken": refresh })).await
    }

    async fn status(&self, url: &str) -> u16 {
        let path = &url[url.find("/api/").unwrap()..];
        reqwest::get(format!("http://{}{path}", self.addr)).await.unwrap().status().as_u16()
    }

    async fn admin(&self) -> String {
        token(&self.http.admin_sign_in("admin@example.com", PASSWORD).await, "accessToken")
    }

    /// A user called `name`, with one of everything that has to do with the key.
    async fn prepare(&self, name: &str) -> Before {
        let email = format!("{name}@example.com");
        let up = self.http.sign_up(&email, PASSWORD).await;
        let access = token(&up, "accessToken");
        let verify = json!({ "token": self.email(&email, "rxferrix_verify_token").await });
        assert_eq!(self.http.post("/api/auth/verify-email/confirm", Some(&access), verify).await.0, 200);
        let asleep = token(&self.http.sign_in(&email, PASSWORD).await, "refreshToken");
        let lost = token(&up, "refreshToken");
        let (status, next) = self.refresh(&lost).await;
        assert_eq!(status, 200, "{next}");
        let access = token(&next, "accessToken");

        let setup = json!({ "password": PASSWORD });
        let (_, setup) = self.http.post("/api/auth/mfa/totp/setup", Some(&access), setup).await;
        let totp = BASE32_NOPAD.decode(token(&setup, "secret").as_bytes()).unwrap();
        // (An earlier step's: the sign-ins later need newer ones.)
        let code = json!({ "code": code_at(&totp, step_at(now_s()) - 1) });
        let (status, confirmed) = self.http.post("/api/auth/mfa/totp/confirm", Some(&access), code).await;
        assert_eq!(status, 200, "{confirmed}");
        let recovery = serde_json::from_value(confirmed["recoveryCodes"].clone()).unwrap();

        self.http.post("/api/auth/magic/request", None, json!({ "email": email })).await;
        let magic = self.email(&email, "rxferrix_magic_token").await;

        let file = self.t.action::<files::store_text>((name.to_string(),)).await.unwrap();
        let file_url = self.t.action::<files::signed_url_a>((file, 3600)).await.unwrap().unwrap();
        let upload_url = self.http.ok("mutation", &files::upload_url::path(), json!({}), &access).await;
        self.t.mutation::<org::join>(("acme".into(), token(&up, "userId"))).await.unwrap();
        let org_url = self.org().ok("mutation", &org::upload_url::path(), json!({}), &access).await;
        Before {
            access,
            refresh: token(&next, "refreshToken"),
            lost,
            asleep,
            totp,
            recovery,
            magic,
            file: file.to_string(),
            file_url,
            upload_url: upload_url.as_str().unwrap().into(),
            org_url: org_url.as_str().unwrap().into(),
        }
    }

    /// Two-factor sign-in with that code.
    async fn second_factor(&self, email: &str, code: &str) -> (u16, Value) {
        let body = json!({ "email": email, "password": PASSWORD });
        let (_, first) = self.http.post("/api/auth/signin", None, body).await;
        let verify = json!({ "mfaToken": token(&first, "mfaToken"), "code": code });
        self.http.post("/api/auth/mfa/verify", None, verify).await
    }

    /// All that the user had before goes on. `signed`: also what the server had signed with the key then.
    async fn goes_on(&self, name: &str, before: Before, signed: bool) {
        let email = format!("{name}@example.com");
        // A client shows its token, and refreshes when it is refused.
        let (status, me) = self.http.call("query", "_system/auth:me", json!({}), Some(&before.access)).await;
        assert_eq!((status, code_of(&me)), if signed { (200, "") } else { (401, "invalid_token") }, "{me}");
        // The answer to its last refresh was lost: it asks again.
        let (status, again) = self.refresh(&before.lost).await;
        assert_eq!((status, token(&again, "refreshToken")), (200, before.refresh.clone()), "the same answer");
        let (status, next) = self.refresh(&before.refresh).await;
        assert_eq!(status, 200, "{next}");
        let access = token(&next, "accessToken");
        assert_eq!(self.http.ok("query", "_system/auth:me", json!({}), &access).await["email"], email);
        self.org().ok("query", &org::whoami::path(), json!({}), &access).await;
        // (Two behind: still known, or the session wouldn't end if it was stolen.)
        assert_eq!(code_of(&self.refresh(&before.lost).await.1), "stale_refresh_token");
        assert_eq!(self.refresh(&token(&next, "refreshToken")).await.0, 200);
        assert_eq!(self.refresh(&before.asleep).await.0, 200, "after a long time away");

        let (status, magic) = self.http.post("/api/auth/magic/verify", None, json!({ "token": before.magic })).await;
        assert_eq!((status, &magic["mfaRequired"]), (200, &json!(true)), "the link in an email: {magic}");
        let (status, v) = self.second_factor(&email, &code_at(&before.totp, step_at(now_s()) + 1)).await;
        assert_eq!(status, 200, "{v}");
        let (status, v) = self.second_factor(&email, &before.recovery[0]).await;
        assert_eq!(status, 200, "{v}");
        let (status, _) = self.second_factor(&email, &before.recovery[0]).await;
        assert_eq!(status, 400, "a recovery code works once");

        let fresh = self.t.action::<files::signed_url_a>((before.file.parse().unwrap(), 3600)).await.unwrap().unwrap();
        assert_eq!(self.status(&fresh).await, 200);
        assert_eq!(self.status(&before.file_url).await, if signed { 200 } else { 403 });
        for url in [&before.upload_url, &before.org_url] {
            let path = &url[url.find("/api/").unwrap()..];
            let to = reqwest::Client::new().post(format!("http://{}{path}", self.addr)).body("x");
            let status = to.send().await.unwrap().status().as_u16();
            assert_eq!(status == 200, signed, "{status} {path}");
        }
    }
}

const SMTP: &str = "smtp password 1";

/// Each stage with a restart in between. All that a client had from the server at the stage before goes on, and what the
/// server had encrypted is still readable. `at_once`: `key replace`.
async fn on_one_server(at_once: bool) {
    let mut s = App::start().await;
    let app = s.t.app().clone();
    app.auth().create_admin(&app, "admin@example.com", PASSWORD.into()).await.unwrap();
    drop(app);
    let admin = s.admin().await;
    let smtp = json!({ "url": "smtps://m@mail.example.com:465", "from": "a@example.com", "password": SMTP });
    s.http.ok("action", "_system/settings:update", json!({ "smtp": smtp }), &admin).await;
    s.http.ok("mutation", "_system/env:set", json!({ "name": "GREETING", "value": "hello" }), &admin).await;
    let owner = token(&s.http.sign_up("owner@example.com", PASSWORD).await, "accessToken");
    s.http.ok("mutation", &org::create::path(), json!({ "org": "acme" }), &owner).await;

    let old = keys_in(s.t.dir());
    let steps: &[&str] = if at_once { &["replace"] } else { &["new", "use", "finish"] };
    let mut users = BTreeMap::new();
    for (n, step) in steps.iter().enumerate() {
        let name = format!("user{n}");
        let before = s.prepare(&name).await;
        let user = token(&s.http.sign_up(&format!("other{n}@example.com"), PASSWORD).await, "refreshToken");
        users.insert(n, user);
        let running = file(s.t.dir());
        key(s.t.dir(), &[step]).unwrap();
        assert_ne!(file(s.t.dir()), running);
        s = s.restart().await;
        s.goes_on(&name, before, !at_once).await;
        let admin = s.admin().await;
        let shown = s.http.ok("query", "_system/env:list", json!({}), &admin).await;
        assert_eq!(shown[0]["value"], "hello", "{shown}");
        let settings = s.http.ok("action", "_system/settings:get", json!({}), &admin).await;
        assert_eq!(settings["effective"]["emailConfigured"], true, "{settings}");
    }
    // Those who came at an earlier stage, or before the first, and slept since.
    for refresh in users.values() {
        assert_eq!(s.refresh(refresh).await.0, 200);
    }

    // The old key is of no use, with a copy of the database.
    let next = s.http.sign_up("last@example.com", PASSWORD).await;
    let access = token(&next, "accessToken");
    let (status, v) = s.http.call("query", "_system/auth:me", json!({}), Some(&forged(&old, &access))).await;
    assert_eq!((status, code_of(&v)), (401, "invalid_token"), "{v}");
    let new = keys_in(s.t.dir());
    let with_new = forged(&new, &access);
    assert_eq!(s.http.call("query", "_system/auth:me", json!({}), Some(&with_new)).await.0, 200, "forged as it should");
    let admin = s.admin().await;
    assert_eq!(s.http.get("/api/admin/backups", Some(&forged(&old, &admin))).await.0, 401);
    let (_, next) = s.refresh(&token(&next, "refreshToken")).await;
    assert_ne!(token(&next, "refreshToken"), old.next_refresh_token(&token(&next, "refreshToken")));

    // Once more, and what the first key encrypted is still there.
    key(s.t.dir(), &["replace"]).unwrap();
    assert_eq!(file(s.t.dir()).matches("stored ").count(), 2);
    let s = s.restart().await;
    let admin = s.admin().await;
    assert_eq!(s.http.ok("query", "_system/env:list", json!({}), &admin).await[0]["value"], "hello");
}

#[tokio::test(flavor = "multi_thread")]
async fn at_once() {
    on_one_server(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn step_by_step() {
    on_one_server(false).await;
}

/// A stage is never skipped or repeated, and a file that can't be used isn't.
#[test]
fn the_steps_have_an_order() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let refused = |step: &str| format!("{:#}", key(dir, &[step]).unwrap_err());
    assert!(refused("new").contains("a server makes it when it starts"));
    Keys::load_or_create(dir).unwrap();
    let first = file(dir);
    assert!(refused("use").contains("there is no new key yet") && refused("finish").contains("no key is being"));
    key(dir, &["new", "--print"]).unwrap();
    assert_eq!(file(dir), first, "only printed");
    key(dir, &["new"]).unwrap();
    assert!(refused("new").contains("being replaced already") && refused("finish").contains("isn't in use yet"));
    assert!(refused("replace").contains("being replaced already"));
    key(dir, &["use"]).unwrap();
    assert!(refused("use").contains("in use already") && file(dir).contains(&first), "{}", file(dir));
    key(dir, &["finish"]).unwrap();
    assert!(!file(dir).contains(&first), "the old key is gone");
    key(dir, &["status"]).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("auth_secret.key");
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::read_dir(dir).unwrap().count(), 1, "nothing is left over");
        // (As Kubernetes has it.)
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        key(dir, &["replace"]).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o640);
    }
    // Kept elsewhere, with a link to it.
    #[cfg(unix)]
    {
        let (elsewhere, linked) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let real = elsewhere.path().join("my-app.key");
        std::fs::copy(dir.join("auth_secret.key"), &real).unwrap();
        std::os::unix::fs::symlink(&real, linked.path().join("auth_secret.key")).unwrap();
        key(linked.path(), &["replace"]).unwrap();
        assert!(linked.path().join("auth_secret.key").is_symlink());
        assert_ne!(std::fs::read_to_string(&real).unwrap(), file(dir));
    }
    let good = file(dir);
    for bad in ["", "xyz", "abcd", &format!("{good}next zz\n"), &format!("{good}{first}\n"), &format!("{good}{good}")] {
        std::fs::write(dir.join("auth_secret.key"), bad).unwrap();
        let why = format!("{:#}", Keys::load_or_create(dir).err().unwrap());
        assert!(why.contains("auth_secret.key") && !why.contains(&first), "{why}");
    }
}

/// A client of several servers: any of them, and another one when one doesn't answer.
#[cfg(unix)]
struct Client {
    to: [SocketAddr; 5],
    at: usize,
    access: String,
    refresh: String,
    refused: Vec<String>,
}

#[cfg(unix)]
impl Client {
    async fn ask(&mut self, path: &str, token: Option<&str>, body: &Value) -> (u16, Value) {
        let started = std::time::Instant::now();
        loop {
            assert!(started.elapsed() < Duration::from_secs(30), "nobody answers");
            self.at += 1;
            let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
            let mut asked = http.post(format!("http://{}{path}", self.to[self.at % 3])).json(body);
            if let Some(token) = token {
                asked = asked.bearer_auth(token);
            }
            if let Ok(answer) = asked.send().await
                && answer.status().as_u16() < 500
                && let status = answer.status().as_u16()
                && let Ok(v) = answer.json().await
            {
                return (status, v);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn renew(&mut self) {
        let (status, v) = self.ask("/api/auth/refresh", None, &json!({ "refreshToken": self.refresh })).await;
        assert_eq!(status, 200, "signed out: {v}");
        (self.access, self.refresh) = (token(&v, "accessToken"), token(&v, "refreshToken"));
    }

    /// Until told to stop. Returns how often its token was refused, and it refreshed.
    async fn go_on(mut self, stop: Arc<AtomicBool>) -> Vec<String> {
        let me = json!({ "path": "_system/auth:me", "args": {} });
        for n in 0.. {
            let access = self.access.clone();
            let (status, v) = self.ask("/api/query", Some(&access), &me).await;
            if status == 401 {
                self.refused.push(format!("{:?}: {v}", std::time::SystemTime::now()));
                self.renew().await;
                let access = self.access.clone();
                let (status, v) = self.ask("/api/query", Some(&access), &me).await;
                assert_eq!(status, 200, "refused after a refresh as well: {v}");
            } else {
                assert_eq!((status, v["value"]["email"].is_string()), (200, true), "{v}");
            }
            if n % 7 == 6 {
                self.renew().await;
            }
            if stop.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        self.refused
    }
}

/// While they are used, the servers get another key one after another. After that nobody gets in with the old one.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn several_servers_go_on_meanwhile() {
    let mut s = Servers::new();
    s.orgs = true;
    s.make_admin();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    s.are(&["a", "b", "c"]).await;
    let old = keys_in(&s.dir(0));

    let (stop, all) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writers: Vec<_> =
        (0..3).map(|i| tokio::spawn(write(s.http, i * 1_000_000, stop.clone(), all.clone()))).collect();
    let mut clients = Vec::new();
    for i in 0..4 {
        let up = Http::new(s.http[i % 3]).sign_up(&format!("u{i}@example.com"), PASSWORD).await;
        let (access, refresh) = (token(&up, "accessToken"), token(&up, "refreshToken"));
        let client = Client { to: s.http, at: i, access, refresh, refused: Vec::new() };
        clients.push(tokio::spawn(client.go_on(stop.clone())));
    }
    let admin = s.admin(1).await;
    let var = json!({ "name": "GREETING", "value": "hello" });
    Http::new(s.http[1]).ok("mutation", "_system/env:set", var, &admin).await;

    async fn restart_all(s: &mut Servers) {
        for i in 0..3 {
            s.signal(i, "TERM");
            assert!(s.ends(i).await, "{}", s.logs());
            s.start(i);
            s.until("it is back", async || s.answers(i).await).await;
            s.are(&["a", "b", "c"]).await;
        }
    }
    let copy = |s: &Servers| {
        for i in 1..3 {
            std::fs::copy(s.dir(0).join("auth_secret.key"), s.dir(i).join("auth_secret.key")).unwrap();
        }
    };
    let refused = async |s: &Servers, args: &[&str], why: &str| {
        let (done, said) = s.command(0, args).await;
        assert!(!done && said.contains(why), "{said}");
    };

    refused(&s, &["key", "replace"], "this is one of several servers").await;
    assert!(s.command(0, &["key", "new"]).await.0);
    refused(&s, &["key", "use"], "isn't that far").await;
    copy(&s);
    refused(&s, &["key", "use"], "isn't that far").await;
    restart_all(&mut s).await;
    // Each by itself makes the same file of it.
    for i in 0..3 {
        let (done, said) = s.command(i, &["key", "use"]).await;
        assert!(done, "{said}");
    }
    assert_eq!(file(&s.dir(0)), file(&s.dir(2)));
    refused(&s, &["key", "finish"], "isn't that far").await;
    restart_all(&mut s).await;
    let (_, said) = s.command(1, &["list"]).await;
    assert!(said.contains("The key is being replaced") && said.contains("accepts"), "{said}");
    // The old key still works here, and must not after the last step.
    let admin = s.admin(0).await;
    let backups =
        async |s: &Servers, i: usize, token: &str| Http::new(s.http[i]).get("/api/admin/servers", Some(token)).await.0;
    assert_eq!(backups(&s, 0, &forged(&old, &admin)).await, 200);
    for i in 0..3 {
        assert!(s.command(i, &["key", "finish"]).await.0);
    }
    restart_all(&mut s).await;

    stop.store(true, Ordering::SeqCst);
    for client in clients {
        let refused = client.await.unwrap();
        assert!(refused.is_empty(), "{refused:?}{}", s.logs());
    }
    let mut written = Vec::new();
    for (i, writer) in writers.into_iter().enumerate() {
        let (done, longest) = writer.await.unwrap_or_else(|e| panic!("{e:?}{}", s.logs()));
        assert!(longest < Duration::from_secs(20), "{longest:?}{}", s.logs());
        written.extend((0..done).map(|n| i as i64 * 1_000_000 + n));
    }
    for i in 0..3 {
        s.until("it has all", async || s.notes(i, 9).await.len() >= written.len()).await;
        let mut there = s.notes(i, 9).await;
        there.sort();
        assert_eq!(there, written, "each is there once");
        let admin = s.admin(i).await;
        assert_eq!(backups(&s, i, &admin).await, 200);
        assert_eq!(backups(&s, i, &forged(&old, &admin)).await, 401);
        let vars = Http::new(s.http[i]).ok("query", "_system/env:list", json!({}), &admin).await;
        assert_eq!(vars[0]["value"], "hello");
    }

    // With the old key nobody is told anything, or joins; with the new one another server does.
    let at = s.peers[1].to_string();
    s.n = 4;
    s.join = true;
    let (done, said) = s.command(3, &["list", "--at", &at]).await;
    assert!(!done && said.contains("another auth_secret.key"), "{said}");
    s.start(3);
    assert!(!s.ends(3).await, "{}", s.log(3));
    assert!(s.log(3).contains("another auth_secret.key"), "{}", s.log(3));
    s.empty(3);
    std::fs::copy(s.dir(0).join("auth_secret.key"), s.dir(3).join("auth_secret.key")).unwrap();
    s.start(3);
    s.are(&NAMES[..4]).await;
}

/// What the dashboard asks for, and that no answer has a key in it.
struct Dashboard<'a> {
    http: Http,
    admin: String,
    /// Of the keys that there have been.
    secrets: &'a mut Vec<String>,
}

impl Dashboard<'_> {
    fn secret(&mut self, dir: &Path) {
        let lines = file(dir);
        self.secrets.extend(lines.lines().map(|line| line.split(' ').next_back().unwrap()[..32].to_string()));
    }

    fn told(&self, (status, answer): (u16, Value)) -> (u16, Value) {
        let text = answer.to_string();
        assert!(self.secrets.iter().all(|key| !text.contains(key)), "a key was told: {text}");
        (status, answer)
    }

    async fn stands(&self) -> (u16, Value) {
        self.told(self.http.get("/api/admin/key", Some(&self.admin)).await)
    }

    async fn begin(&self, password: &str) -> (u16, Value) {
        self.told(self.http.post("/api/admin/key", Some(&self.admin), json!({ "password": password })).await)
    }

    async fn next(&self) -> (u16, Value) {
        self.told(self.http.post("/api/admin/key/next", Some(&self.admin), json!({})).await)
    }
}

/// The only server, from the dashboard.
#[tokio::test(flavor = "multi_thread")]
async fn one_server_from_the_dashboard() {
    let s = App::start().await;
    let app = s.t.app().clone();
    app.auth().create_admin(&app, "admin@example.com", PASSWORD.into()).await.unwrap();
    drop(app);
    let user = token(&s.http.sign_up("user@example.com", PASSWORD).await, "accessToken");
    for path in ["/api/admin/key", "/api/admin/key/next"] {
        assert_eq!(s.http.post(path, Some(&user), json!({ "password": PASSWORD })).await.0, 403);
        assert_eq!(s.http.post(path, None, json!({ "password": PASSWORD })).await.0, 401);
    }
    let mut secrets = Vec::new();
    let admin = s.admin().await;
    let mut d = Dashboard { http: Http::new(s.addr), admin, secrets: &mut secrets };
    d.secret(s.t.dir());
    let (old, before) = (keys_in(s.t.dir()), file(s.t.dir()));

    let (_, now) = d.stands().await;
    assert_eq!((&now["several"], &now["next"]["do"]), (&json!(false), &json!("begin")), "{now}");
    // Whoever has the old key makes themselves a token, but doesn't know the password.
    let (status, e) = d.begin("not the password").await;
    assert_eq!((status, code_of(&e)), (400, "invalid_current_password"));
    assert_eq!(code_of(&d.begin("").await.1), "password_required");
    assert_eq!((file(s.t.dir()), d.next().await.1), (before, json!({ "done": false })));

    let (status, now) = d.begin(PASSWORD).await;
    d.secret(s.t.dir());
    assert_eq!((status, &now["next"]), (200, &json!({ "do": "restart", "server": "this server", "itself": false })));
    assert_eq!(code_of(&d.begin(PASSWORD).await.1), "key_not_ready", "once is enough");
    assert_eq!(d.next().await.1, json!({ "done": false }), "a person restarts it");
    let s = s.restart().await;
    let admin = s.admin().await;
    let d = Dashboard { http: Http::new(s.addr), admin, secrets: &mut secrets };
    let (_, after) = d.stands().await;
    assert_eq!(after["next"]["do"], "begin");
    assert_eq!(after["servers"][0]["key"]["runs"], now["servers"][0]["key"]["file"]);
    assert_eq!(s.http.get("/api/admin/key", Some(&forged(&old, &d.admin))).await.0, 401);
    let log = s
        .http
        .ok("query", "_system/audit:list", json!({ "paginationOpts": { "numItems": 10, "cursor": null } }), &d.admin)
        .await;
    assert!(log.to_string().contains("key_replace"), "{log}");
    d.told((200, log));
}

/// Several, which are used meanwhile: a person copies the file, and they do the rest.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn several_servers_from_the_dashboard() {
    let mut s = Servers::new();
    s.make_admin();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    s.are(&["a", "b", "c"]).await;
    let old = keys_in(&s.dir(0));
    let (stop, all) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writer = tokio::spawn(write(s.http, 0, stop.clone(), all));

    // (Of any of them: it asks the primary.)
    let mut secrets = Vec::new();
    let mut d = Dashboard { http: Http::new(s.http[1]), admin: s.admin(1).await, secrets: &mut secrets };
    d.secret(&s.dir(0));
    let mut now = Value::Null;
    s.until("it can begin", async || {
        now = d.stands().await.1;
        now["next"]["do"] == "begin"
    })
    .await;
    let (status, now) = d.begin(PASSWORD).await;
    assert_eq!(status, 200, "{now}");
    (0..3).for_each(|i| d.secret(&s.dir(i)));
    assert_eq!((&now["next"]["do"], now["next"]["to"].as_array().unwrap().len()), (&json!("copy"), 2), "{now}");
    let from = now["next"]["from"].as_str().unwrap();
    let from = NAMES.iter().position(|name| *name == from).unwrap();
    assert!(file(&s.dir(from)).contains("next "));
    assert_eq!(d.next().await.1["done"], false, "nobody gets the file from here");
    for i in (0..3).filter(|i| *i != from) {
        assert!(!file(&s.dir(i)).contains("next "));
        std::fs::copy(s.dir(from).join("auth_secret.key"), s.dir(i).join("auth_secret.key")).unwrap();
    }

    // As the page does: until there is nothing to do. Any server may be the one that starts again right now.
    let ask = async |method: reqwest::Method, path: &str, token: &str| {
        for http in s.http {
            let client = reqwest::Client::builder().timeout(Duration::from_secs(8)).build().unwrap();
            let asked = client.request(method.clone(), format!("http://{http}{path}")).bearer_auth(token);
            if let Ok(answer) = asked.json(&json!({ "email": "ann@example.com", "password": PASSWORD })).send().await
                && answer.status().as_u16() < 500
                && let status = answer.status().as_u16()
                && let Ok(answer) = answer.json::<Value>().await
            {
                return d.told((status, answer));
            }
        }
        (503, Value::Null)
    };
    let (mut admin, mut refused, mut did) = (d.admin.clone(), 0, Vec::new());
    let started = std::time::Instant::now();
    loop {
        assert!(started.elapsed() < Duration::from_secs(90), "{did:?}{}", s.logs());
        let (status, now) = ask(reqwest::Method::GET, "/api/admin/key", &admin).await;
        if status == 401 {
            refused += 1;
            let (status, v) = ask(reqwest::Method::POST, "/api/auth/admin/signin", "").await;
            if status == 200 {
                admin = token(&v, "accessToken");
            }
        } else if status == 200 && now["next"]["do"] == "begin" {
            break;
        } else if status == 200 && now["next"]["do"] != "wait" {
            did.push(now["next"].to_string());
            ask(reqwest::Method::POST, "/api/admin/key/next", &admin).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(refused, 1, "the token from before is of the old key: the dashboard gets itself another one");
    stop.store(true, Ordering::SeqCst);
    let (done, longest) = writer.await.unwrap_or_else(|e| panic!("{e:?}{}", s.logs()));
    assert!(done > 0 && longest < Duration::from_secs(20), "{longest:?}{}", s.logs());
    s.are(&["a", "b", "c"]).await;
    assert_eq!(file(&s.dir(0)), file(&s.dir(1)));
    assert_eq!(file(&s.dir(0)), file(&s.dir(2)));
    for i in 0..3 {
        let admin = s.admin(i).await;
        let http = Http::new(s.http[i]);
        assert_eq!(http.get("/api/admin/key", Some(&admin)).await.0, 200);
        assert_eq!(http.get("/api/admin/key", Some(&forged(&old, &admin))).await.0, 401, "the old key");
        s.until("it has all", async || s.notes(i, 9).await.len() as i64 >= done).await;
    }
}
