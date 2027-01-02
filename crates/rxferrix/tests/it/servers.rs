//! Servers that elect their primary (`serve --servers`): each a process, which can be killed and suspended. The rules by
//! which they do have a simulation of their own (`src/ops/cluster/votes/simulation.rs`).
#![cfg(unix)]

use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use rxferrix::auth::AuthConfig;
use rxferrix::ops::follow::Role;
use rxferrix::scheduler::SchedulerOptions;
use rxferrix::storage::{StorageConfig, StorageId};
use rxferrix::{App, AppOptions, FunctionRef, RxFerrix};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::authkit::{Http, code_of, token};
use crate::follow::fns;
use crate::replication::pitr::Note;

pub const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
const PASSWORD: &str = "a long enough password";
/// Of the notes a start hook leaves; `n` is whose.
const STARTED: i64 = 77;
/// Of those that a job leaves.
const LATER: i64 = 78;

pub struct Servers {
    /// How many of [`NAMES`] there are.
    pub n: usize,
    pub root: tempfile::TempDir,
    children: [Option<Child>; 5],
    pub http: [SocketAddr; 5],
    pub peers: [SocketAddr; 5],
    /// They have a directory for files that is all of theirs.
    shared: bool,
    /// The first three began; those after them join.
    pub join: bool,
    more_args: Vec<String>,
    /// The app has a database per org.
    pub orgs: bool,
    /// And a second copy of each.
    copies: bool,
    /// The app is built `without_admin`.
    no_admin: bool,
    /// `--primary-after`.
    after: &'static str,
}

/// Addresses that nothing listens on. (Not of the ports that connections are made from, and never the same twice: a server
/// that isn't started yet, or again, must find its own free. The tests that run beside this one are kept off them by a
/// UDP socket on each, which is in nobody else's way.)
fn free() -> [SocketAddr; 5] {
    static NEXT: std::sync::LazyLock<AtomicUsize> =
        std::sync::LazyLock::new(|| AtomicUsize::new(std::process::id() as usize * 97));
    static KEPT: std::sync::Mutex<Vec<std::net::UdpSocket>> = std::sync::Mutex::new(Vec::new());
    [(); 5].map(|()| {
        loop {
            let port = 10_240 + NEXT.fetch_add(1, Ordering::SeqCst) % 22_000;
            let Ok(kept) = std::net::UdpSocket::bind(("127.0.0.1", port as u16)) else { continue };
            if let Ok(listener) = TcpListener::bind(("127.0.0.1", port as u16)) {
                KEPT.lock().unwrap().push(kept);
                return listener.local_addr().unwrap();
            }
        }
    })
}

/// As [`Servers::command`]; `None`: it doesn't end.
pub async fn command(dir: PathBuf, args: &[&str]) -> Option<(bool, String)> {
    let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    let dir = ["--dir".to_string(), dir.display().to_string()];
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command.args(["servers::a_server", "--exact", "--ignored", "--nocapture"]);
    command.env("SERVERS_ARGS", serde_json::to_string(&[args, dir.to_vec()].concat()).unwrap());
    let ended = tokio::time::timeout(Duration::from_secs(40), command.stdin(Stdio::null()).output());
    let ended = ended.await.ok()?.unwrap();
    Some((ended.status.success(), String::from_utf8_lossy(&ended.stdout).into_owned()))
}

impl Servers {
    /// None of them started yet.
    pub fn new() -> Servers {
        let (root, http, peers) = (tempfile::tempdir().unwrap(), free(), free());
        std::fs::create_dir(root.path().join("files")).unwrap();
        let servers = Servers {
            n: 3,
            root,
            children: [None, None, None, None, None],
            http,
            peers,
            shared: true,
            join: false,
            more_args: Vec::new(),
            orgs: false,
            copies: false,
            no_admin: false,
            after: "1s",
        };
        for i in 0..5 {
            servers.empty(i);
        }
        servers
    }

    /// A new disk, with the servers' key.
    pub fn empty(&self, i: usize) {
        let _ = std::fs::remove_dir_all(self.dir(i));
        std::fs::create_dir(self.dir(i)).unwrap();
        std::fs::write(self.dir(i).join("auth_secret.key"), "ab".repeat(32)).unwrap();
    }

    pub fn dir(&self, i: usize) -> PathBuf {
        self.root.path().join(NAMES[i])
    }

    fn args(&self, i: usize) -> Vec<String> {
        let begin = if self.join { 3 } else { self.n };
        let list = NAMES[..begin].iter().zip(self.peers).map(|(name, at)| format!("{name}={at}")).collect::<Vec<_>>();
        let there = self.peers[..3].iter().map(SocketAddr::to_string).collect::<Vec<_>>();
        let which = match i < begin {
            true => vec![("--servers", list.join(","))],
            false => vec![("--join", there.join(",")), ("--server-address", self.peers[i].to_string())],
        };
        let (dir, files) = (self.dir(i), self.root.path().join("files"));
        let args = [
            ("--http", self.http[i].to_string()),
            ("--dir", dir.display().to_string()),
            ("--server-name", NAMES[i].into()),
            ("--primary-after", self.after.into()),
            ("--lock-wait", "10s".into()),
        ];
        let shared = self.shared.then(|| ("--storage", files.display().to_string()));
        let args = args.into_iter().chain(which).chain(shared).flat_map(|(flag, value)| [flag.to_string(), value]);
        args.chain(self.more_args.clone()).collect()
    }

    pub fn start(&mut self, i: usize) {
        self.start_as(i, self.args(i));
    }

    /// With these arguments instead of those that say which servers there are.
    pub fn start_with(&mut self, i: usize, args: &[&str]) {
        let mut all = self.args(i);
        for flag in
            ["--servers", "--join", "--server-address"].iter().chain(args.iter().filter(|a| a.starts_with("--")))
        {
            if let Some(at) = all.iter().position(|arg| arg == flag) {
                all.drain(at..at + 2);
            }
        }
        all.extend(args.iter().map(|arg| arg.to_string()));
        self.start_as(i, all);
    }

    fn start_as(&mut self, i: usize, args: Vec<String>) {
        let log = self.root.path().join(format!("{}.log", NAMES[i]));
        let log = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["servers::a_server", "--exact", "--ignored", "--nocapture"])
            .env("SERVER_ARGS", serde_json::to_string(&args).unwrap())
            .env("SERVER_ORGS", if self.orgs { "1" } else { "" })
            .env("SERVER_COPIES", if self.copies { "1" } else { "" })
            .env("SERVER_NO_ADMIN", if self.no_admin { "1" } else { "" })
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn();
        self.children[i] = Some(child.unwrap());
    }

    /// `servers` with these arguments, in the data directory of `i`: whether it did it, and what it said.
    /// An administrator in the first one's data directory, before it starts.
    pub fn make_admin(&self) {
        let made = Command::new(std::env::current_exe().unwrap())
            .args(["servers::an_admin", "--exact", "--ignored"])
            .env("SERVER_DIR", self.dir(0))
            .status();
        assert!(made.unwrap().success());
    }

    /// Their token, from server `i`.
    pub async fn admin(&self, i: usize) -> String {
        let body = json!({ "email": "ann@example.com", "password": PASSWORD });
        let (status, v) = Http::new(self.http[i]).post("/api/auth/admin/signin", None, body).await;
        assert_eq!(status, 200, "{v}");
        v["accessToken"].as_str().unwrap().to_string()
    }

    pub async fn command(&self, i: usize, args: &[&str]) -> (bool, String) {
        command(self.dir(i), args).await.unwrap_or_else(|| panic!("the command goes on{}", self.logs()))
    }

    /// Until these are the servers, all with everything, as every server says that is asked.
    pub async fn are(&self, names: &[&str]) {
        let ask = names.iter().map(|name| NAMES.iter().position(|n| n == name).unwrap());
        for i in ask {
            self.until("they are the servers", async || {
                let (done, said) = self.command(i, &["list"]).await;
                let lines: Vec<&str> = said.lines().filter(|l| l.contains("127.0.0.1")).collect();
                let fine =
                    |l: &&str| l.ends_with(" primary") || l.ends_with("up to date") || l.ends_with("commits behind");
                let there = |name: &&str| lines.iter().any(|l| l.split(' ').next() == Some(name));
                done && lines.len() == names.len() && lines.iter().all(fine) && names.iter().all(there)
            })
            .await;
        }
    }

    pub fn signal(&self, i: usize, signal: &str) {
        let pid = self.children[i].as_ref().unwrap().id().to_string();
        assert!(Command::new("kill").args([format!("-{signal}"), pid]).status().unwrap().success());
    }

    fn kill(&mut self, i: usize) {
        if let Some(mut child) = self.children[i].take() {
            let _ = child.kill();
            child.wait().unwrap();
        }
    }

    /// The end of a server that ends by itself, or was asked to.
    pub async fn ends(&mut self, i: usize) -> bool {
        let mut child = self.children[i].take().unwrap();
        let started = Instant::now();
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status.success();
            }
            assert!(started.elapsed() < Duration::from_secs(20), "it goes on: {}", self.logs());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub fn log(&self, i: usize) -> String {
        std::fs::read_to_string(self.root.path().join(format!("{}.log", NAMES[i]))).unwrap_or_default()
    }

    pub fn logs(&self) -> String {
        (0..self.n).map(|i| format!("\n{}:\n{}", NAMES[i], self.log(i))).collect()
    }

    /// Whether the server answers, of those that are asked.
    pub async fn answers(&self, i: usize) -> bool {
        let asked = reqwest::Client::new().get(format!("http://{}/api/health", self.http[i]));
        let asked = asked.timeout(Duration::from_secs(1)).send().await;
        asked.is_ok_and(|r| r.status().is_success())
    }

    pub async fn until(&self, what: &str, is: impl AsyncFnMut() -> bool) {
        self.until_within(Duration::from_secs(30), what, is).await;
    }

    pub async fn until_within(&self, limit: Duration, what: &str, mut is: impl AsyncFnMut() -> bool) {
        let started = Instant::now();
        while !is().await {
            assert!(started.elapsed() < limit, "not in time: {what}{}", self.logs());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn all_answer(&self) {
        for i in 0..self.n {
            self.until("all answer", async || self.answers(i).await).await;
        }
    }

    /// The one that serves as the primary: of those that run, the last to say so.
    pub fn primary(&self) -> usize {
        let term = |i: usize| {
            let log = self.log(i);
            let said = log.lines().rfind(|l| l.contains("serving as the primary"))?;
            let term = said.split("term").nth(1)?;
            term.split(|c: char| !c.is_ascii_digit()).find(|n| !n.is_empty())?.parse::<u64>().ok()
        };
        (0..self.n).max_by_key(|i| term(*i)).unwrap()
    }

    /// `n` of every note of `owner` that server `i` has.
    pub async fn notes(&self, i: usize, owner: i64) -> Vec<i64> {
        let path = notes_of::path();
        let (status, v) = Http::new(self.http[i]).call("query", &path, json!({ "owner": owner }), None).await;
        assert_eq!(status, 200, "{v}");
        serde_json::from_value(v["value"].clone()).unwrap()
    }
}

/// Files, and jobs that are done.
impl Servers {
    /// Whether these are the notes there. (A server that has just answered may be about to close what it has.)
    async fn has_notes(&self, i: usize, owner: i64, notes: &[i64]) -> bool {
        let body = json!({ "path": notes_of::path(), "args": { "owner": owner } });
        let asked = reqwest::Client::new().post(format!("http://{}/api/query", self.http[i])).json(&body).send().await;
        let Ok(answer) = asked else { return false };
        answer.json::<Value>().await.is_ok_and(|v| v["value"] == json!(notes))
    }

    /// A mutation's value, once a primary has answered it.
    async fn mutate(&self, i: usize, path: String, args: Value) -> Value {
        let mut value = Value::Null;
        self.until("it writes", async || {
            // (A server that becomes the primary may refuse a connection meanwhile.)
            let call = json!({ "path": path, "args": args });
            let Ok((status, v)) = Http::new(self.http[i]).try_post("/api/mutation", None, call).await else {
                return false;
            };
            value = v["value"].clone();
            status == 200
        })
        .await;
        value
    }

    async fn upload_url(&self, i: usize) -> String {
        let url = self.mutate(i, crate::storage::app::upload_url::path(), json!({})).await;
        let url = url.as_str().unwrap();
        url[url.find("/api/storage/").unwrap()..].to_string()
    }

    async fn post(&self, i: usize, url: &str, bytes: Vec<u8>) -> (u16, Value) {
        let sent = reqwest::Client::new().post(format!("http://{}{url}", self.http[i])).body(bytes).send().await;
        let sent = sent.unwrap_or_else(|e| panic!("{e:?}{}", self.logs()));
        (sent.status().as_u16(), sent.json().await.unwrap())
    }

    async fn upload(&self, i: usize, bytes: Vec<u8>) -> String {
        let (status, v) = self.post(i, &self.upload_url(i).await, bytes).await;
        assert_eq!(status, 200, "{v}{}", self.logs());
        v["storageId"].as_str().unwrap().to_string()
    }

    async fn download(&self, i: usize, id: &str) -> Option<Vec<u8>> {
        let got = reqwest::get(format!("http://{}/api/storage/{id}", self.http[i])).await.unwrap();
        match got.status().as_u16() {
            200 => Some(got.bytes().await.unwrap().to_vec()),
            404 => None,
            status => panic!("{status}{}", self.logs()),
        }
    }

    fn file(&self, i: usize, id: &str) -> PathBuf {
        self.dir(i).join("storage").join(id)
    }

    /// Whether the server `name` is drained, and whether it is joining, as server `i` knows it.
    fn drained(&self, i: usize, name: &str) -> Option<(bool, bool)> {
        let db = rusqlite::Connection::open(self.dir(i).join("data.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let of = "SELECT json FROM documents WHERE table_number = (SELECT table_number FROM _tables WHERE name = '_servers')";
        let mut servers = db.prepare(of).unwrap();
        let mut servers = servers.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap);
        let server = servers.find_map(|s| serde_json::from_str::<Value>(&s).ok().filter(|s| s["name"] == name))?;
        Some((server["draining"].as_bool()?, server["joining"].as_bool()?))
    }

    fn history(&self, i: usize) -> Vec<String> {
        let db = rusqlite::Connection::open(self.dir(i).join("aux.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let mut ids = db.prepare("SELECT id FROM _job_history ORDER BY id").unwrap();
        ids.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        for i in 0..self.n {
            self.kill(i);
        }
    }
}

#[rxferrix::query]
pub async fn notes_of(ctx: &rxferrix::QueryCtx, owner: i64) -> rxferrix::Result<Vec<i64>> {
    let of = ctx.db.query::<Note>().with_index(Note::by_owner, |q| q.eq(Note::owner, owner));
    Ok(of.collect().await?.into_iter().map(|d| d.value.n).collect())
}

#[rxferrix::mutation]
pub async fn note_of(ctx: &rxferrix::MutationCtx, owner: i64, n: i64) -> rxferrix::Result<()> {
    ctx.db.insert(Note { owner, body: String::new(), embedding: vec![0.0, 0.0, 1.0], n }).await.map(|_| ())
}

#[rxferrix::mutation]
pub async fn note_later(ctx: &rxferrix::MutationCtx, n: i64) -> rxferrix::Result<String> {
    Ok(ctx.scheduler.run_after::<note_of>(Duration::ZERO, (LATER, n)).await?.to_string())
}

/// Goes on until another run of it has begun, also when it is told to stop. Each run adds lines to `file`: its name, and
/// what it does.
#[rxferrix::internal_action]
pub async fn keeps_on(ctx: &rxferrix::ActionCtx, file: String) -> rxferrix::Result<()> {
    let name = rand::random::<u64>().to_string();
    let add = |what: &str| {
        let mut file = std::fs::OpenOptions::new().append(true).create(true).open(&file)?;
        std::io::Write::write_all(&mut file, format!("{name} {what}\n").as_bytes())
    };
    while std::fs::read_to_string(&file).unwrap_or_default().lines().all(|l| l.starts_with(&name)) {
        add(if ctx.is_canceled() { "was told to stop" } else { "runs" })?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for _ in 0..50 {
        add("runs after another")?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(add("is done")?)
}

#[rxferrix::mutation]
pub async fn keep_on(ctx: &rxferrix::MutationCtx, file: String) -> rxferrix::Result<String> {
    Ok(ctx.scheduler.with_retries(3).run_after::<keeps_on>(Duration::ZERO, (file,)).await?.to_string())
}

#[rxferrix::mutation]
pub async fn delete_file(ctx: &rxferrix::MutationCtx, id: StorageId) -> rxferrix::Result<()> {
    ctx.storage.delete(id).await
}

/// Not a test: a server of the tests below.
#[test]
#[ignore = "a process of the tests below"]
fn a_server() {
    if let Ok(args) = std::env::var("SERVERS_ARGS") {
        let args: Vec<String> = serde_json::from_str(&args).unwrap();
        // (`key` is a command of its own.)
        let servers = (args[0] != "key").then_some("servers");
        let args = ["server"].into_iter().chain(servers).map(String::from).chain(args);
        if let Err(e) = RxFerrix::new().run_args(args.map(Into::into)) {
            println!("refused: {e:#}");
            std::process::exit(1);
        }
        std::process::exit(0);
    }
    let Ok(args) = std::env::var("SERVER_ARGS") else { return };
    // (So that a write beyond `prlimit --fsize` fails, like one to a full disk.)
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
    }
    let args: Vec<String> = serde_json::from_str(&args).unwrap();
    let started = |app: App| async move { app.mutation::<note_of>((STARTED, 0)).await };
    let args = ["server", "serve"].into_iter().map(String::from).chain(args);
    let scheduler = SchedulerOptions {
        history_after: Some(Duration::from_millis(500)),
        cleanup_interval: Duration::from_millis(200),
        ..Default::default()
    };
    let storage = StorageConfig::default().sweep_interval(Some(Duration::from_secs(1)));
    let mut app = RxFerrix::new().scheduler(scheduler).storage(storage);
    if std::env::var("SERVER_ORGS").is_ok_and(|orgs| !orgs.is_empty()) {
        let mut orgs = crate::orgs::config();
        if std::env::var("SERVER_COPIES").is_ok_and(|copies| !copies.is_empty()) {
            orgs = orgs.failover(rxferrix::orgs::Failover { after: Duration::from_secs(1) });
        }
        app = app.auth(AuthConfig::password().rate_limits(None)).orgs(orgs);
    }
    if std::env::var("SERVER_NO_ADMIN").is_ok_and(|no| !no.is_empty()) {
        app = app.without_admin();
    }
    let ended = app.on_start(started).run_args(args.map(Into::into));
    if let Err(e) = ended {
        println!("ended: {e:#}");
        std::process::exit(1);
    }
    std::process::exit(0);
}

/// Writes `n` = `first`, `first` + 1.. until told to stop, each until it is answered, asking another server when one
/// doesn't. Returns how many, and the longest wait.
pub async fn write(to: [SocketAddr; 5], first: i64, stop: Arc<AtomicBool>, all: Arc<AtomicUsize>) -> (i64, Duration) {
    let (mut done, mut longest, mut since, mut at) = (0, Duration::ZERO, Instant::now(), first as usize);
    let session = format!("00000000-0000-4000-8000-{first:012}");
    'socket: loop {
        at += 1;
        let connecting = tokio_tungstenite::connect_async(format!("ws://{}/api/sync", to[at % 3]));
        let Ok(Ok((mut ws, _))) = tokio::time::timeout(Duration::from_secs(2), connecting).await else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        };
        let hello = json!({ "type": "Connect", "sessionId": session, "connectionCount": 0, "lastCloseReason": null });
        if ws.send(Message::text(hello.to_string())).await.is_err() {
            continue;
        }
        loop {
            let call = json!({ "type": "Mutation", "requestId": done, "udfPath": fns::follow_write::path(),
                "args": { "n": first + done } });
            if ws.send(Message::text(call.to_string())).await.is_err() {
                continue 'socket;
            }
            loop {
                let Ok(Some(Ok(next))) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await else {
                    continue 'socket;
                };
                let Message::Text(next) = next else { continue };
                let next: Value = serde_json::from_str(&next).unwrap();
                if next["type"] == "MutationResponse" && next["requestId"] == done {
                    assert_eq!(next["success"], true, "{next}");
                    break;
                }
            }
            longest = longest.max(since.elapsed());
            done += 1;
            all.fetch_add(1, Ordering::SeqCst);
            if stop.load(Ordering::SeqCst) {
                return (done, longest);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            since = Instant::now();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn another_server_is_the_primary_when_it_is_gone() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    assert_eq!(s.primary(), 0, "the first one's database is the one they start with");

    let (stop, all) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writers: Vec<_> =
        (0..6).map(|i| tokio::spawn(write(s.http, i * 1_000_000, stop.clone(), all.clone()))).collect();
    let more = async |s: &Servers| {
        let before = all.load(Ordering::SeqCst);
        s.until("writes go on", async || all.load(Ordering::SeqCst) > before + 20).await;
    };
    more(&s).await;

    // Killed: another one goes on.
    s.kill(0);
    more(&s).await;
    let second = s.primary();
    assert_ne!(second, 0);
    s.start(0);
    s.all_answer().await;

    // Suspended, and back while another one is the primary: it follows that one. (Its start hooks can't run twice in a
    // process: it is another one from then on.)
    s.signal(second, "STOP");
    more(&s).await;
    let third = s.primary();
    assert_ne!(third, second);
    s.signal(second, "CONT");
    let again = async || s.log(second).contains("starting again, not as the primary");
    s.until("it starts again", again).await;
    s.all_answer().await;
    more(&s).await;

    // All of them at once.
    (0..3).for_each(|i| s.kill(i));
    let first = third;
    s.start(first);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(!s.answers(first).await, "by itself it can't know what counts");
    (0..3).filter(|i| *i != first).for_each(|i| s.start(i));
    s.all_answer().await;
    more(&s).await;

    // Told to stop, the primary leaves at once, having given the others its last commits.
    let primary = s.primary();
    s.signal(primary, "TERM");
    assert!(s.ends(primary).await);
    let stopped = Instant::now();
    more(&s).await;
    assert!(stopped.elapsed() < Duration::from_secs(5), "{:?}", stopped.elapsed());
    s.start(primary);
    s.all_answer().await;

    stop.store(true, Ordering::SeqCst);
    let mut written = Vec::new();
    for (i, writer) in writers.into_iter().enumerate() {
        let (done, longest) = tokio::time::timeout(Duration::from_secs(30), writer).await.unwrap().unwrap();
        assert!(longest < Duration::from_secs(20), "{longest:?}{}", s.logs());
        written.extend((0..done).map(|n| i as i64 * 1_000_000 + n));
    }
    for (i, name) in NAMES[..3].iter().enumerate() {
        // (`follow_write`'s owner.) Each answered write is there once.
        s.until("it has all", async || s.notes(i, 9).await.len() >= written.len()).await;
        let mut there = s.notes(i, 9).await;
        there.sort();
        assert_eq!(there, written, "on {name}");
        assert!(s.notes(i, STARTED).await.len() >= 5, "one for each primary there was");
    }
}

/// A primary that is cut off from the others stops the scheduled actions it runs, as the next one runs them again.
#[tokio::test(flavor = "multi_thread")]
async fn a_primary_that_is_cut_off_stops_its_actions() {
    let mut s = Servers::new();
    // (Long enough to tell apart what stops at once from what only ends with the process.)
    s.after = "4s";
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let first = s.primary();
    let file = s.root.path().join("runs");
    s.mutate(first, keep_on::path(), json!({ "file": file })).await;
    let lines = || -> Vec<(String, String)> {
        let lines = std::fs::read_to_string(&file).unwrap_or_default();
        lines.lines().filter_map(|l| l.split_once(' ')).map(|(name, what)| (name.into(), what.into())).collect()
    };
    s.until("it runs", async || lines().len() > 10).await;

    let others = (0..3).filter(|i| *i != first).collect::<Vec<_>>();
    others.iter().for_each(|i| s.signal(*i, "STOP"));
    s.until("it steps down", async || s.log(first).contains("this server isn't the primary any more")).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let ran = lines();
    assert!(ran.iter().any(|(_, what)| what == "was told to stop"), "{ran:?}{}", s.logs());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(lines().len(), ran.len(), "it goes on{}", s.logs());

    // It wasn't done: it runs again, by itself.
    others.iter().for_each(|i| s.signal(*i, "CONT"));
    s.until("it is done", async || lines().last().is_some_and(|(_, what)| what == "is done")).await;
    let all = lines();
    assert!(all[ran.len()..].iter().all(|(name, _)| *name == all.last().unwrap().0 && *name != ran[0].0), "{all:?}");
}

/// Two more servers, and three fewer: all are stopped, and go on with what the last primary had.
#[tokio::test(flavor = "multi_thread")]
async fn there_can_be_more_servers_or_fewer() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let mut written = Vec::new();
    for (step, servers) in [5, 3].into_iter().enumerate() {
        let n = step as i64;
        s.mutate(0, fns::follow_write::path(), json!({ "n": n })).await;
        written.push(n);
        // One lacks the last writes.
        let last = s.primary();
        let behind = (0..s.n).find(|i| *i != last).unwrap();
        s.kill(behind);
        s.mutate(last, fns::follow_write::path(), json!({ "n": 10 + n })).await;
        written.push(10 + n);
        (0..s.n).for_each(|i| s.kill(i));
        begin(s.dir(last));
        // (When there are fewer, the last primary has to be one of them: it is the first.)
        if last >= servers {
            let (from, to) = (s.dir(last), s.dir(0));
            std::fs::remove_dir_all(&to).unwrap();
            std::fs::rename(from, to).unwrap();
        }
        s.n = servers;
        (0..s.n).for_each(|i| s.start(i));
        s.all_answer().await;
        for i in 0..s.n {
            s.until("it has all", async || s.notes(i, 9).await == written).await;
        }
    }
    // Any of them can be gone.
    let primary = s.primary();
    s.kill(primary);
    s.until("another primary", async || s.primary() != primary).await;
    s.mutate(s.primary(), fns::follow_write::path(), json!({ "n": 20 })).await;
}

/// Servers join and leave, also the primary, and one that is gone, while clients write. The others don't notice.
#[tokio::test(flavor = "multi_thread")]
async fn servers_join_and_leave_while_they_are_used() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    s.join = true;
    let (stop, all) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writers: Vec<_> =
        (0..4).map(|i| tokio::spawn(write(s.http, i * 1_000_000, stop.clone(), all.clone()))).collect();
    let more = async |s: &Servers| {
        let before = all.load(Ordering::SeqCst);
        s.until("writes go on", async || all.load(Ordering::SeqCst) > before + 20).await;
    };
    let opened = |s: &Servers, i: usize| s.log(i).matches("rxferrix listening on").count();
    more(&s).await;

    // Two of three have to be left when one is gone.
    let (removed, said) = s.command(1, &["remove", "b"]).await;
    assert!(!removed && said.contains("add another one first"), "{said}");
    let (removed, said) = s.command(1, &["remove", "x"]).await;
    assert!(!removed && said.contains("there is no server `x`, only a, b, c"), "{said}");

    // A fourth: it counts from the moment it has everything.
    s.n = 4;
    s.start(3);
    s.all_answer().await;
    s.are(&["a", "b", "c", "d"]).await;
    more(&s).await;
    // One of the first three is gone for good, and is taken away without having been there.
    let primary = s.primary();
    let gone = (0..3).find(|i| *i != primary).unwrap();
    let stays = (0..3).find(|i| *i != primary && *i != gone).unwrap();
    s.kill(gone);
    more(&s).await;
    let (removed, said) = s.command(3, &["remove", NAMES[gone]]).await;
    assert!(removed && said.contains("is gone from the servers"), "{said}{}", s.logs());
    s.are(&[NAMES[primary], NAMES[stays], "d"]).await;
    more(&s).await;
    // When it comes back, it is told so, and stops. It isn't taken for one of them again, until its directory is empty.
    s.start(gone);
    assert!(s.ends(gone).await);
    s.start(gone);
    assert!(!s.ends(gone).await);
    assert!(s.log(gone).contains("was removed from the servers"), "{}", s.log(gone));

    // A fifth, then the primary leaves: it stops by itself, and another one takes over.
    s.n = 5;
    s.start(4);
    s.until("the fifth answers", async || s.answers(4).await).await;
    s.are(&[NAMES[primary], NAMES[stays], "d", "e"]).await;
    assert_eq!((opened(&s, primary), opened(&s, stays), opened(&s, 3)), (1, 1, 1), "nobody noticed{}", s.logs());
    let (removed, said) = s.command(stays, &["remove", NAMES[primary]]).await;
    assert!(removed && said.contains("is gone from the servers"), "{said}{}", s.logs());
    assert!(s.ends(primary).await);
    more(&s).await;
    s.are(&[NAMES[stays], "d", "e"]).await;
    s.start(primary);
    assert!(!s.ends(primary).await);

    // Of the first three only one is left. Another comes back, with nothing.
    s.empty(gone);
    let http = s.http;
    s.start_with(gone, &["--join", &s.peers[3].to_string(), "--server-address", &s.peers[gone].to_string()]);
    s.are(&[NAMES[gone], NAMES[stays], "d", "e"]).await;
    more(&s).await;
    // All at once: they know each other, whatever they were started with.
    let left = [gone, stays, 3, 4];
    left.iter().for_each(|i| s.kill(*i));
    left.iter().for_each(|i| s.start(*i));
    for i in left {
        s.until("it answers", async || s.answers(i).await).await;
    }
    more(&s).await;

    stop.store(true, Ordering::SeqCst);
    let mut written = Vec::new();
    for (i, writer) in writers.into_iter().enumerate() {
        let (done, longest) = tokio::time::timeout(Duration::from_secs(30), writer).await.unwrap().unwrap();
        assert!(longest < Duration::from_secs(20), "{longest:?}{}", s.logs());
        written.extend((0..done).map(|n| i as i64 * 1_000_000 + n));
    }
    assert_eq!(http, s.http);
    for i in left {
        s.until("it has all", async || s.notes(i, 9).await.len() >= written.len()).await;
        let mut there = s.notes(i, 9).await;
        there.sort();
        assert_eq!(there, written, "on {}", NAMES[i]);
    }
}

/// The orgs of a server that is to go move to others first, while they are used; also those of one that wasn't there.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_with_orgs_leaves_once_they_have_moved() {
    let mut s = Servers::new();
    (s.orgs, s.n) = (true, 5);
    (0..5).for_each(|i| s.start(i));
    s.all_answer().await;
    let user = Http::new(s.http[0]).sign_up("ann@example.com", "a long enough password").await;
    let user = token(&user, "accessToken");
    let mut notes: Vec<(String, Vec<String>)> = Vec::new();
    let org = |s: &Servers, i: usize, name: &str| {
        let mut http = Http::new(s.http[i]);
        http.base = format!("{}/api/orgs/{name}", http.base);
        http
    };
    // What was asked for more than once: over HTTP, a call whose answer got lost with the server that it was passed on
    // to may have run, and runs again.
    let again = std::sync::Mutex::new(Vec::<(String, String)>::new());
    let add = async |s: &Servers, name: &str, text: &str| {
        s.until("a note in an org", async || {
            let asked = (0..5).rev().find(|i| s.children[*i].is_some()).unwrap();
            let add = crate::orgs::app::add::path();
            let (status, body) = org(s, asked, name).call("mutation", &add, json!({ "text": text }), Some(&user)).await;
            // (These two say that it didn't.)
            if status != 200 && !["org_unavailable", "primary_unavailable"].contains(&code_of(&body)) {
                again.lock().unwrap().push((name.to_string(), text.to_string()));
            }
            status == 200
        })
        .await;
    };
    // (Where each goes is chosen by its name, and by how busy they are.)
    s.until("the servers are known", async || s.log(s.primary()).contains("serving as the primary")).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mine = |s: &Servers, i: usize| org_dirs(s.dir(i)).len();
    for n in 0..12 {
        let name = format!("org{n}");
        let create = crate::orgs::app::create::path();
        s.until("an org", async || {
            Http::new(s.http[1]).call("mutation", &create, json!({ "org": name }), Some(&user)).await.0 == 200
        })
        .await;
        add(&s, &name, "first").await;
        notes.push((name, vec!["first".into()]));
    }
    let primary = s.primary();
    let having: Vec<usize> = (0..5).filter(|i| *i != primary && mine(&s, *i) > 0).collect();
    let [first, second, ..] = having[..] else { panic!("they are all on one") };
    assert!(mine(&s, first) + mine(&s, second) < 12);

    // One that is there: its orgs go on meanwhile.
    let leaves = tokio::spawn(leave(s.dir(primary), NAMES[first]));
    let mut n = 0;
    while !leaves.is_finished() {
        for (name, texts) in &mut notes {
            n += 1;
            let text = format!("note {n}");
            let asked = Instant::now();
            add(&s, name, &text).await;
            assert!(asked.elapsed() < Duration::from_secs(5), "{:?}{}", asked.elapsed(), s.logs());
            texts.push(text);
        }
    }
    let (removed, said) = leaves.await.unwrap();
    assert!(removed && said.contains("is gone from the servers"), "{said}{}", s.logs());
    assert!(s.ends(first).await);

    // It comes back under its name, with nothing. (As one that is there for good, it can have orgs.)
    s.empty(first);
    let at = s.peers[primary].to_string();
    s.start_with(first, &["--join", &at, "--server-address", &s.peers[first].to_string()]);
    s.are(&NAMES).await;
    s.until("it may have orgs", async || s.drained(primary, NAMES[first]) == Some((false, false))).await;

    // One that isn't there: only it has its orgs, so it has to come back for that. Not any more, if it is to stay.
    s.kill(second);
    let leaves = tokio::spawn(leave(s.dir(primary), NAMES[second]));
    s.until("it is waited for", async || s.log(s.primary()).contains("start it, for them to move")).await;
    s.until("it is drained", async || s.drained(primary, NAMES[second]) == Some((true, false))).await;
    let (stays, said) = s.command(primary, &["remove", NAMES[second], "--cancel"]).await;
    assert!(stays && said.contains("stays"), "{said}");
    assert!(!leaves.await.unwrap().0, "it stays after all");
    s.until("it may have orgs", async || s.drained(primary, NAMES[second]) == Some((false, false))).await;
    let leaves = tokio::spawn(leave(s.dir(primary), NAMES[second]));
    s.until("it is drained", async || s.drained(primary, NAMES[second]) == Some((true, false))).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!leaves.is_finished());
    s.start(second);
    let (removed, said) = leaves.await.unwrap();
    assert!(removed && said.contains("start it, for them to move"), "{said}{}", s.logs());
    assert!(s.ends(second).await);

    let left: Vec<usize> = (0..5).filter(|i| *i != second).collect();
    assert!(mine(&s, first) > 0, "it got some of them");
    for (name, texts) in &notes {
        let path = crate::orgs::app::notes::path();
        let started = Instant::now();
        loop {
            let there = org(&s, left[0], name).call("query", &path, json!({}), Some(&user)).await.1["value"].take();
            let mut once: Vec<String> = serde_json::from_value(there.clone()).unwrap_or_default();
            once.dedup_by(|a, b| a == b && again.lock().unwrap().contains(&(name.clone(), a.clone())));
            if once == *texts {
                break;
            }
            let late = started.elapsed() > Duration::from_secs(30);
            assert!(!late, "{name} has {there}, not {texts:?} (asked for again: {again:?}){}", s.logs());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let on = left.iter().filter(|i| org_dirs(s.dir(**i)).iter().any(|dir| dir.starts_with(&format!("{name}."))));
        assert_eq!(on.count(), 1, "{name}");
    }
}

impl Servers {
    /// The rows of the orgs, as server `i` knows them.
    fn org_rows(&self, i: usize) -> Vec<Value> {
        let db = rusqlite::Connection::open(self.dir(i).join("data.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let of =
            "SELECT json FROM documents WHERE table_number = (SELECT table_number FROM _tables WHERE name = '_orgs')";
        let mut orgs = db.prepare(of).unwrap();
        let orgs = orgs.query_map([], |r| r.get::<_, String>(0)).unwrap();
        orgs.map(|org| serde_json::from_str(&org.unwrap()).unwrap()).collect()
    }
}

/// A server leaves only once what it had copies of has another: right after it, any other can lose its disk.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_leaves_every_org_with_two_copies() {
    const ORGS: usize = 9;
    let mut s = Servers::new();
    (s.orgs, s.copies, s.n) = (true, true, 5);
    (0..5).for_each(|i| s.start(i));
    s.all_answer().await;
    let user = Http::new(s.http[0]).sign_up("ann@example.com", "a long enough password").await;
    let user = token(&user, "accessToken");
    let org = |s: &Servers, i: usize, name: &str| {
        let mut http = Http::new(s.http[i]);
        http.base = format!("{}/api/orgs/{name}", http.base);
        http
    };
    s.until("the servers are known", async || {
        let primary = s.primary();
        NAMES.iter().all(|name| s.drained(primary, name) == Some((false, false)))
    })
    .await;
    for n in 0..ORGS {
        let (name, create) = (format!("org{n}"), crate::orgs::app::create::path());
        s.until("an org", async || {
            Http::new(s.http[1]).call("mutation", &create, json!({ "org": name }), Some(&user)).await.0 == 200
        })
        .await;
        s.until("a note in it", async || {
            let add = crate::orgs::app::add::path();
            org(&s, 1, &name).call("mutation", &add, json!({ "text": "first" }), Some(&user)).await.0 == 200
        })
        .await;
    }
    let covered = |s: &Servers, i: usize| s.org_rows(i).iter().filter(|org| org["inSync"] == true).count();
    s.until("all have a second copy", async || covered(&s, s.primary()) == ORGS).await;
    // The one that keeps most copies.
    let rows = s.org_rows(s.primary());
    let keeps = |i: usize| rows.iter().filter(|org| org["standby"] == NAMES[i]).count();
    let goes = (0..5).max_by_key(|i| keeps(*i)).unwrap();
    assert!(keeps(goes) > 0);
    let asked = (0..5).find(|i| *i != goes).unwrap();
    let leaves = tokio::spawn(leave(s.dir(asked), NAMES[goes]));
    assert!(s.ends(goes).await);
    // At this very moment:
    let rows = s.org_rows(s.primary());
    for org in &rows {
        assert!(org["inSync"] == true && org["standby"] != NAMES[goes] && org["server"] != NAMES[goes], "{org}");
    }
    let having = |i: usize| rows.iter().filter(|org| org["server"] == NAMES[i]).count();
    let lost = (0..5).filter(|i| *i != goes).max_by_key(|i| having(*i)).unwrap();
    s.kill(lost);
    s.empty(lost);
    let (removed, said) = leaves.await.unwrap();
    // (Asked of the one that is lost, it may not get to hear that.)
    assert!(removed || lost == asked, "{said}{}", s.logs());
    let left = (0..5).find(|i| *i != goes && *i != lost).unwrap();
    for n in 0..ORGS {
        let ask = json!({ "path": crate::orgs::app::notes::path(), "args": {} });
        s.until("the org has all", async || {
            // (While it becomes the primary, in place of the one that is lost, it takes no connections.)
            let asked = org(&s, left, &format!("org{n}")).try_post("/api/query", Some(&user), ask.clone()).await;
            asked.is_ok_and(|(_, said)| said["value"] == json!(["first"]))
        })
        .await;
    }
}

/// As in a StatefulSet: all have the same list of three, and each says where it is itself. The fourth joins them.
#[tokio::test(flavor = "multi_thread")]
async fn every_server_can_have_the_same_list() {
    let mut s = Servers::new();
    let list: Vec<_> = (0..3).map(|i| format!("{}={}", NAMES[i], s.peers[i])).collect();
    let start = |s: &mut Servers, i: usize| {
        let at = s.peers[i].to_string();
        s.start_with(i, &["--servers", &list.join(","), "--server-address", &at]);
    };
    s.n = 4;
    (0..4).for_each(|i| start(&mut s, i));
    s.all_answer().await;
    s.mutate(3, fns::follow_write::path(), json!({ "n": 1 })).await;
    s.are(&NAMES[..4]).await;
    // With the same command line again, it is one of them already.
    s.kill(3);
    start(&mut s, 3);
    s.all_answer().await;
    assert!(s.has_notes(3, 0, &[]).await);
    s.are(&NAMES[..4]).await;
}

/// With the link that the primary prints, through any server.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_administrator() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let link = |s: &Servers, i: usize| {
        let log = s.log(i);
        log.rsplit_once("/_/setup#token=").map(|(_, link)| link.lines().next().unwrap().to_string())
    };
    let primary = s.primary();
    s.until("a link", async || link(&s, primary).is_some()).await;
    let old = link(&s, primary).unwrap();
    // Another primary has another one.
    s.kill(primary);
    s.until("another one is the primary", async || s.primary() != primary && s.answers(s.primary()).await).await;
    let next = s.primary();
    s.until("another link", async || link(&s, next).is_some()).await;
    let follower = (0..3).find(|i| *i != primary && *i != next).unwrap();
    let setup = |token: String| json!({ "token": token, "email": "ann@example.com", "password": PASSWORD });
    let http = Http::new(s.http[follower]);
    let (status, said) = http.post("/api/auth/admin/setup", None, setup(old)).await;
    assert_eq!(status, 401, "{said}");
    let (status, said) = http.post("/api/auth/admin/setup", None, setup(link(&s, next).unwrap())).await;
    assert_eq!(status, 200, "{said}");
    s.admin(next).await;

    // An app without administrators has none.
    let mut s = Servers::new();
    s.no_admin = true;
    (0..3).for_each(|i| s.start(i));
    s.until("a primary", async || s.logs().contains("serving as the primary")).await;
    assert!(!s.logs().contains("setup#token="), "{}", s.logs());
}

/// As the dashboard does it: through any server, and also for the primary itself.
#[tokio::test(flavor = "multi_thread")]
async fn an_administrator_has_servers_leave() {
    let mut s = Servers::new();
    (s.n, s.shared) = (5, false);
    s.make_admin();
    (0..5).for_each(|i| s.start(i));
    s.all_answer().await;
    let admin = s.admin(0).await;
    let ask = async |s: &Servers, i: usize, method: &str, path: &str| {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let url = format!("http://{}/api/admin/servers{path}", s.http[i]);
        let asked = reqwest::Client::new().request(method, url).bearer_auth(&admin).send().await.unwrap();
        (asked.status().as_u16(), asked.json::<Value>().await.unwrap())
    };
    let part = async |s: &Servers, i: usize, name: &str| {
        let (_, all) = ask(s, i, "GET", "").await;
        let servers = all["servers"].as_array()?.clone();
        Some(servers.iter().find(|server| server["name"] == name).map(|server| server["part"].clone()))
    };
    let primary = s.primary();
    let others: Vec<usize> = (0..5).filter(|i| *i != primary).collect();
    let (status, all) = ask(&s, others[0], "GET", "").await;
    assert_eq!((status, &all["enabled"], &all["fewest"]), (200, &json!(true), &json!(3)), "{all}");
    let of = all["servers"].as_array().unwrap().iter().find(|server| server["name"] == NAMES[primary]).unwrap();
    assert_eq!((&of["primary"], &of["part"], &of["behind"]), (&json!(true), &json!("member"), &json!(0)));
    let without = reqwest::get(format!("http://{}/api/admin/servers", s.http[others[0]])).await.unwrap();
    assert_eq!(without.status(), 401);
    let (status, refused) = ask(&s, others[0], "DELETE", "/nobody").await;
    assert_eq!((status, code_of(&refused)), (400, "server_change_refused"), "{refused}");
    let (status, kept) = ask(&s, others[0], "POST", &format!("/{}/keep", NAMES[others[1]])).await;
    assert_eq!((status, &kept["done"]), (200, &json!(true)), "it stays anyway: {kept}");

    // One of the others, asked through one that isn't the primary; then the primary.
    for goes in [others[1], primary] {
        let (status, done) = ask(&s, others[0], "DELETE", &format!("/{}", NAMES[goes])).await;
        assert_eq!((status, &done["done"]), (200, &json!(true)), "{done}{}", s.logs());
        assert!(s.ends(goes).await, "{}", s.logs());
        s.until("it is off the list", async || part(&s, others[0], NAMES[goes]).await == Some(None)).await;
    }
    let (status, refused) = ask(&s, others[0], "DELETE", &format!("/{}", NAMES[others[2]])).await;
    assert_eq!((status, code_of(&refused)), (400, "server_change_refused"), "three have to stay: {refused}");
    let removed = "SELECT count(*) FROM documents WHERE json LIKE '%server_remove%' AND table_number = \
                   (SELECT table_number FROM _tables WHERE name = '_audit_log')";
    // (Whoever said last that it is the primary may be another one's follower by now, and a moment behind.)
    s.until("both are in the audit log", async || {
        let db = rusqlite::Connection::open(s.dir(s.primary()).join("data.db")).unwrap();
        db.query_row(removed, [], |r| r.get::<_, u32>(0)).unwrap() == 2
    })
    .await;
}

/// `servers remove`, asked in the data directory `dir`.
async fn leave(dir: PathBuf, name: &'static str) -> (bool, String) {
    command(dir, &["remove", name]).await.unwrap_or((false, "the command goes on".into()))
}

/// The directories of the orgs in the data directory `dir`.
fn org_dirs(dir: PathBuf) -> Vec<String> {
    let there = std::fs::read_dir(dir.join("orgs")).into_iter().flatten().flatten();
    there.map(|e| e.file_name().into_string().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn not_every_server_can_join() {
    let mut s = Servers::new();
    s.join = true;
    s.n = 4;
    // Nobody there yet: it waits, and joins when they have begun.
    s.start(3);
    s.until("it asks", async || s.log(3).contains("not one of the servers yet, asking again")).await;
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    s.are(&["a", "b", "c", "d"]).await;

    // Another one of the same name, while that one runs.
    let join =
        |s: &Servers| ["--join".into(), s.peers[1].to_string(), "--server-address".into(), s.peers[4].to_string()];
    let args = join(&s);
    let args: Vec<&str> = args.iter().map(String::as_str).chain(["--server-name", "d"]).collect();
    s.start_with(4, &args);
    assert!(!s.ends(4).await);
    assert!(s.log(4).contains("there is a server called `d`, and it runs"), "{}", s.log(4));
    // One with data of its own.
    s.empty(4);
    let app = App::open(s.dir(4), AppOptions { role: Role::Alone, ..Default::default() }).await.unwrap();
    app.db().seal().await.unwrap();
    drop(app);
    s.start(4);
    assert!(!s.ends(4).await);
    assert!(s.log(4).contains("isn't a copy of the others'"), "{}", s.log(4));

    // One that lost its disk gets another copy, and is what it was.
    s.kill(3);
    s.empty(3);
    s.start(3);
    s.are(&["a", "b", "c", "d"]).await;
    // One that is to leave stays after all.
    let (kept, said) = s.command(0, &["remove", "d", "--cancel"]).await;
    assert!(kept && said.contains("d stays"), "{said}");
}

/// The servers are told one after another where one of them is now, while they are used.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_gets_another_address() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let (stop, all) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writer = tokio::spawn(write(s.http, 0, stop.clone(), all.clone()));
    let moves = (s.primary() + 1) % 3;
    s.peers[moves] = free()[0];
    // The primary at last.
    for i in [moves, (moves + 1) % 3, (moves + 2) % 3] {
        let before = all.load(Ordering::SeqCst);
        s.until("writes go on", async || all.load(Ordering::SeqCst) > before + 20).await;
        s.signal(i, "TERM");
        assert!(s.ends(i).await);
        s.start(i);
        // (It is away for the primary until that one is told.)
        for i in (0..3).filter(|i| *i != moves) {
            s.until("the others answer", async || s.answers(i).await).await;
        }
    }
    s.all_answer().await;
    stop.store(true, Ordering::SeqCst);
    let (done, longest) = tokio::time::timeout(Duration::from_secs(30), writer).await.unwrap().unwrap();
    assert!(longest < Duration::from_secs(10), "{longest:?}{}", s.logs());
    // Also the one that was moved is followed.
    while s.primary() != moves {
        let primary = s.primary();
        s.signal(primary, "TERM");
        assert!(s.ends(primary).await);
        s.until("another primary", async || s.primary() != primary).await;
        s.start(primary);
        s.all_answer().await;
    }
    for i in 0..3 {
        s.until("it has all", async || s.notes(i, 9).await.len() as i64 == done).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_of_its_own_is_never_replaced() {
    let mut s = Servers::new();
    let open = async |dir: PathBuf| {
        let app = App::open(dir, AppOptions { role: Role::Alone, ..Default::default() }).await?;
        app.mutation::<note_of>((1, 7)).await?;
        app.db().seal().await.map(|_| ())
    };
    // The first one's is what they start with; another one with data was started with the wrong list, or directory.
    open(s.dir(0)).await.unwrap();
    open(s.dir(1)).await.unwrap();
    // (It was a follower once, and serves on its own since.)
    let marker = s.dir(0).join(rxferrix::ops::follow::MARKER);
    std::fs::write(&marker, "{}").unwrap();
    (0..3).for_each(|i| s.start(i));
    assert!(!s.ends(1).await);
    assert!(s.log(1).contains("isn't a copy of the others'"), "{}", s.logs());
    // (To begin with, all have to be there: one that isn't might know better.)
    assert!(!s.answers(0).await && !s.answers(2).await);
    s.empty(1);
    s.start(1);
    s.all_answer().await;
    assert_eq!(s.notes(2, 1).await, [7]);
    assert!(!marker.exists(), "its database is no copy, whatever it is started with from here on");

    // Two are enough from then on. The third isn't opened by anything else: what that wrote, the others wouldn't have.
    s.kill(2);
    let e = open(s.dir(2)).await.unwrap_err().to_string();
    assert!(e.contains("one of several servers"), "{e}");

    // The first one, with a database from before, comes to servers that have one already.
    s.start(2);
    s.all_answer().await;
    s.kill(0);
    std::fs::remove_file(s.dir(0).join("servers.json")).unwrap();
    s.start(0);
    assert!(!s.ends(0).await);
    assert!(s.log(0).contains("a database of its own"), "{}", s.logs());
}

/// `servers begin`, as the command line does it.
fn begin(dir: PathBuf) {
    let args = ["server", "servers", "begin", "--yes", "--dir"].into_iter().map(Into::into);
    RxFerrix::new().run_args(args.chain([dir.into_os_string()])).unwrap();
}

/// They wait for those that are missing, until someone says which database counts.
#[tokio::test(flavor = "multi_thread")]
async fn they_begin_without_all_and_go_on_with_what_is_left() {
    let mut s = Servers::new();
    let write = async |s: &Servers, i: usize, n: i64| {
        s.mutate(i, fns::follow_write::path(), json!({ "n": n })).await;
    };
    // The third never came.
    (0..2).for_each(|i| s.start(i));
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!s.answers(0).await && !s.answers(1).await);
    s.kill(0);
    let there = std::panic::catch_unwind(|| begin(s.dir(0)));
    assert!(there.is_err(), "there is no database yet, or it isn't said");
    let app = App::open(s.dir(0).join("x"), AppOptions::default()).await.unwrap();
    app.db().seal().await.unwrap();
    drop(app);
    std::fs::rename(s.dir(0).join("x/data.db"), s.dir(0).join("data.db")).unwrap();
    begin(s.dir(0));
    s.start(0);
    for i in 0..2 {
        s.until("two are enough", async || s.answers(i).await).await;
    }
    write(&s, 1, 1).await;
    s.start(2);
    s.all_answer().await;
    s.until("it has a copy", async || s.notes(2, 9).await == [1]).await;

    // Two lose their disks at once.
    let others: Vec<usize> = (0..3).filter(|i| *i != s.primary()).collect();
    let left = others[0];
    write(&s, left, 2).await;
    s.until("it is there", async || s.notes(left, 9).await == [1, 2]).await;
    (0..3).for_each(|i| s.kill(i));
    let lost: Vec<usize> = (0..3).filter(|i| *i != left).collect();
    lost.iter().for_each(|i| s.empty(*i));
    (0..3).for_each(|i| s.start(i));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!s.answers(left).await, "it can't know that nobody has more");
    s.kill(left);
    begin(s.dir(left));
    s.start(left);
    s.all_answer().await;
    write(&s, lost[0], 3).await;
    for i in 0..3 {
        s.until("all have it", async || s.notes(i, 9).await == [1, 2, 3]).await;
    }

    // While the others go on, it is of no use: they have more.
    let behind = (0..3).find(|i| *i != s.primary()).unwrap();
    s.kill(behind);
    write(&s, s.primary(), 4).await;
    begin(s.dir(behind));
    s.start(behind);
    s.all_answer().await;
    for i in 0..3 {
        s.until("nothing is lost", async || s.notes(i, 9).await == [1, 2, 3, 4]).await;
    }
}

/// Two of the first three were replaced, and the new ones then lose their disks: it goes on with those, whatever the
/// command lines say.
#[tokio::test(flavor = "multi_thread")]
async fn they_begin_with_the_servers_there_were_last() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    s.mutate(0, fns::follow_write::path(), json!({ "n": 1 })).await;
    (s.join, s.n) = (true, 5);
    (3..5).for_each(|i| s.start(i));
    s.all_answer().await;
    s.are(&["a", "b", "c", "d", "e"]).await;
    for gone in ["b", "c"] {
        let (removed, said) = s.command(0, &["remove", gone]).await;
        assert!(removed, "{said}{}", s.logs());
    }
    for i in 1..3 {
        assert!(s.ends(i).await);
    }
    s.are(&["a", "d", "e"]).await;
    [0, 3, 4].iter().for_each(|i| s.kill(*i));
    (3..5).for_each(|i| s.empty(i));
    begin(s.dir(0));
    [0, 3, 4].iter().for_each(|i| s.start(*i));
    for i in [0, 3, 4] {
        s.until("it answers", async || s.answers(i).await).await;
    }
    s.mutate(0, fns::follow_write::path(), json!({ "n": 2 })).await;
    for i in [0, 3, 4] {
        s.until("all have it", async || s.notes(i, 9).await == [1, 2]).await;
    }
    s.are(&["a", "d", "e"]).await;
}

/// The primary's disk is full: it can't write, but it runs, and the others hear from it. Another one takes its place.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_primary_that_cant_write_makes_way() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let full = s.primary();
    let pid = s.children[full].as_ref().unwrap().id().to_string();
    // No file of its grows beyond this: as on a full disk, for what is large.
    let limited = Command::new("prlimit").args(["--pid", &pid, "--fsize=400000"]).status().unwrap();
    assert!(limited.success());
    let other = (0..3).find(|i| *i != full).unwrap();
    let large = json!({ "op": "insert", "id": null, "owner": 5, "body": "x".repeat(700_000), "n": 1 });
    let call = json!({ "path": crate::replication::pitr::pitr_op::path(), "args": large });
    // (It may have noticed by itself before that, and accept no connection while it starts again.)
    let answer = Http::new(s.http[full]).try_post("/api/mutation", None, call).await;
    assert!(answer.as_ref().map_or(true, |(status, _)| *status != 200), "{answer:?}");
    s.until("another one is the primary", async || {
        let (_, said) = s.command(other, &["list"]).await;
        said.lines().any(|l| l.ends_with(" primary") && !l.starts_with(NAMES[full]))
    })
    .await;
    s.mutate(other, fns::follow_write::path(), json!({ "n": 1 })).await;
    assert!(s.log(full).contains("another server is to be the primary"), "{}", s.log(full));
}

/// A new process that can't go on must not have the one that runs stop for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_that_cant_read_the_key_changes_nothing() {
    let mut s = Servers::new();
    let (dir, at) = (s.dir(0).display().to_string(), s.http[0].to_string());
    let args = ["--dir", &dir, "--http", &at].map(String::from).to_vec();
    s.start_as(0, args.clone());
    s.until("it answers", async || s.answers(0).await).await;
    let key = s.dir(0).join("auth_secret.key");
    let good = std::fs::read(&key).unwrap();
    std::fs::write(&key, "not a key\n").unwrap();
    s.start_as(1, [args, vec!["--takeover".into()]].concat());
    assert!(!s.ends(1).await);
    assert!(s.log(1).contains("can't read the key"), "{}", s.log(1));
    assert!(s.answers(0).await, "{}", s.log(0));
    std::fs::write(&key, good).unwrap();
}

/// A backup is restored on one of them, from the dashboard and by the command: all go on with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_backup_is_every_servers_database() {
    let mut s = Servers::new();
    s.shared = false;
    s.make_admin();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let write = async |s: &Servers, i: usize, n: i64| {
        s.mutate(i, fns::follow_write::path(), json!({ "n": n })).await;
    };
    let file = s.upload(0, content(1, 200_000)).await;
    write(&s, 0, 1).await;
    let token = s.admin(0).await;
    let client = reqwest::Client::new();
    let post = async |s: &Servers, i: usize, path: &str, token: &str| {
        let body = if path.ends_with("backups") { json!({ "includeFiles": true }) } else { json!({}) };
        let sent = client.post(format!("http://{}{path}", s.http[i])).bearer_auth(token).json(&body).send();
        let sent = sent.await.unwrap();
        (sent.status().as_u16(), sent.json::<Value>().await.unwrap())
    };
    let (status, backup) = post(&s, 0, "/api/admin/backups", &token).await;
    assert_eq!(status, 201, "{backup}");
    let name = backup["name"].as_str().unwrap().to_string();
    write(&s, 1, 2).await;
    s.mutate(0, delete_file::path(), json!({ "id": file })).await;
    for i in 0..3 {
        s.until("it is deleted", async || !s.file(i, &file).exists()).await;
    }
    let (status, staged) = post(&s, 0, &format!("/api/admin/backups/{name}/restore"), &token).await;
    assert!(status < 300, "{staged}");
    write(&s, 1, 3).await;
    // Not while one is missing: should it go wrong, the others must have everything.
    let primary = s.primary();
    let away = (primary + 1) % 3;
    s.kill(away);
    s.until("its end is noticed", async || {
        let (_, said) = s.command(primary, &["list"]).await;
        said.lines().any(|l| l.starts_with(NAMES[away]) && l.ends_with("not there"))
    })
    .await;
    s.until("it is missed", async || {
        let (status, v) = post(&s, primary, "/api/admin/restore/restart", &token).await;
        assert!(status >= 400, "{v}");
        code_of(&v) == "servers_missing"
    })
    .await;
    s.start(away);
    s.all_answer().await;
    s.until("it is restored", async || post(&s, 0, "/api/admin/restore/restart", &token).await.0 == 202).await;
    for i in 0..3 {
        s.until("it has the backup", async || s.has_notes(i, 9, &[1]).await).await;
        s.until("with the file", async || s.file(i, &file).exists()).await;
        assert!(s.download(i, &file).await == Some(content(1, 200_000)));
    }
    write(&s, 2, 4).await;
    // Another one is the primary then, with the same.
    let primary = s.primary();
    s.kill(primary);
    s.until("another one is the primary", async || s.primary() != primary && s.answers(s.primary()).await).await;
    let other = s.primary();
    assert_eq!(s.notes(other, 9).await, [1, 4]);
    s.start(primary);
    s.all_answer().await;

    // By the command, with all of them stopped; on another one, to which the archive was copied.
    let archive = (0..3).map(|i| s.dir(i).join("backups").join(&name)).find(|p| p.exists()).unwrap();
    let copied = s.root.path().join(&name);
    std::fs::copy(archive, &copied).unwrap();
    (0..3).for_each(|i| s.kill(i));
    let args = ["server".into(), "restore".into(), copied.into_os_string(), "--dir".into(), s.dir(other).into()];
    tokio::task::spawn_blocking(move || RxFerrix::new().run_args(args)).await.unwrap().unwrap();
    // First, or the other two would go on with what they have.
    s.start(other);
    s.until("it is there", async || tokio::net::TcpStream::connect(s.peers[other]).await.is_ok()).await;
    (0..3).filter(|i| *i != other).for_each(|i| s.start(i));
    for i in 0..3 {
        s.until("it has the backup", async || s.has_notes(i, 9, &[1]).await).await;
    }
    write(&s, 0, 5).await;
    for i in 0..3 {
        s.until("they go on", async || s.notes(i, 9).await == [1, 5]).await;
    }
}

/// Not a test: makes an administrator for one.
#[test]
#[ignore = "a process of a test above"]
fn an_admin() {
    let Ok(dir) = std::env::var("SERVER_DIR") else { return };
    let args = ["server", "admin", "create", "ann@example.com", "--password", PASSWORD, "--dir", &dir];
    RxFerrix::new().run_args(args.map(Into::into)).unwrap();
}

fn content(n: usize, size: usize) -> Vec<u8> {
    (0..size).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8 ^ n as u8).collect()
}

/// Each has all files on its own disk before an upload is answered; also a server that comes with an empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_are_on_every_servers_disk() {
    const SIZES: [usize; 5] = [0, 10, 300_000, 1 << 20, 5_000_000];
    let mut s = Servers::new();
    s.shared = false;
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let primary = s.primary();
    let mut ids = Vec::new();
    for (n, size) in SIZES.into_iter().enumerate() {
        ids.push(s.upload(n % 3, content(n, size)).await);
    }
    // Two of three have it when it is answered.
    let last = ids.last().unwrap();
    assert!((0..3).filter(|i| s.file(*i, last).exists()).count() >= 2);
    let used = s.upload_url(primary).await;
    let id = s.post(primary, &used, content(5, 100_000)).await.1["storageId"].as_str().unwrap().to_string();
    ids.push(id);

    // The primary and its disk are gone at once.
    s.kill(primary);
    s.empty(primary);
    let other = (primary + 1) % 3;
    s.until("another one is the primary", async || s.primary() != primary && s.answers(s.primary()).await).await;
    let has = async |s: &Servers, i: usize| {
        for (n, id) in ids.iter().enumerate() {
            let size = SIZES.get(n).copied().unwrap_or(100_000);
            assert!(s.download(i, id).await == Some(content(n, size)), "{n} on {i}{}", s.logs());
        }
    };
    has(&s, other).await;
    // A link works once, whoever is the primary.
    s.mutate(other, note_of::path(), json!({ "owner": 1, "n": 1 })).await;
    let (status, body) = s.post(other, &used, content(5, 100_000)).await;
    assert_eq!((status, &body["errorData"]["code"]), (403, &json!("upload_url_used")), "{body}");
    s.start(primary);
    s.all_answer().await;
    for i in 0..3 {
        has(&s, i).await;
        for (n, id) in ids.iter().enumerate() {
            let size = SIZES.get(n).copied().unwrap_or(100_000);
            assert!(std::fs::read(s.file(i, id)).unwrap() == content(n, size), "{n} on the disk of {i}");
        }
    }
    // Many at once, and other writes go on.
    let uploads = (0..30).map(|n| s.upload(n % 3, content(n, if n % 10 == 0 { 3_000_000 } else { 20_000 })));
    let more = futures::future::join_all(uploads).await;
    for i in 0..3 {
        s.until("it has all", async || more.iter().all(|id| s.file(i, id).exists())).await;
    }
    // Deleted ones go everywhere; the others stay.
    for id in &more {
        s.mutate(1, delete_file::path(), json!({ "id": id })).await;
    }
    for i in 0..3 {
        s.until("they are deleted", async || more.iter().all(|id| !s.file(i, id).exists())).await;
        has(&s, i).await;
        let left = std::fs::read_dir(s.dir(i).join("storage")).unwrap().map(|e| e.unwrap().file_name());
        let left: Vec<_> = left.filter(|name| !ids.iter().any(|id| name == id.as_str())).collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

/// The history of finished jobs is on each server that was there.
#[tokio::test(flavor = "multi_thread")]
async fn finished_jobs_are_in_every_servers_history() {
    let mut s = Servers::new();
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let mut jobs = Vec::new();
    for n in 0..5 {
        jobs.push(s.mutate(n % 3, note_later::path(), json!({ "n": n })).await.as_str().unwrap().to_string());
    }
    for i in 0..3 {
        s.until("they are in the history", async || jobs.iter().all(|id| s.history(i).contains(id))).await;
    }
    let first = s.primary();
    s.kill(first);
    let other = (first + 1) % 3;
    s.until("another one is the primary", async || s.primary() != first && s.answers(s.primary()).await).await;
    jobs.push(s.mutate(other, note_later::path(), json!({ "n": 5 })).await.as_str().unwrap().to_string());
    for i in (0..3).filter(|i| *i != first) {
        s.until("it goes on", async || jobs.iter().all(|id| s.history(i).contains(id))).await;
    }
}

/// How many notes the analytics copy has, once it has everything.
#[cfg(feature = "olap")]
#[rxferrix::action]
pub async fn copied_notes(ctx: &rxferrix::ActionCtx, owner: i64) -> rxferrix::Result<i64> {
    let rows = ctx.olap.latest().query("SELECT count(*) AS n FROM pitr_notes WHERE owner = ?", (owner,)).await?;
    Ok(rows.rows[0]["n"].as_i64().unwrap())
}

/// Each has an analytics copy, which is there as soon as another server is the primary.
#[cfg(feature = "olap")]
#[tokio::test(flavor = "multi_thread")]
async fn every_server_has_its_analytics_copy() {
    let mut s = Servers::new();
    s.more_args = vec!["--olap".into(), "--olap-memory".into(), "100MB".into(), "--olap-threads".into(), "1".into()];
    (0..3).for_each(|i| s.start(i));
    s.all_answer().await;
    let mut written = 0;
    let mut write = async |s: &Servers, i: usize| {
        for _ in 0..10 {
            s.mutate(i, note_of::path(), json!({ "owner": 5, "n": written })).await;
            written += 1;
        }
        // (Every table is copied first, by all servers at once: on a busy machine that alone can take over a minute.)
        s.until_within(Duration::from_secs(200), "the copy has all", async || {
            let counted = Http::new(s.http[i]).call("action", &copied_notes::path(), json!({ "owner": 5 }), None).await;
            // (A write whose answer was lost may be there twice.)
            assert!(counted.0 != 200 || counted.1["value"].as_i64().unwrap() >= written, "{counted:?}");
            counted.0 == 200
        })
        .await;
    };
    let made = |s: &Servers, i: usize| s.log(i).matches("olap: rebuilding every table").count();
    write(&s, 0).await;
    for i in 0..3 {
        s.until("each has made one", async || made(&s, i) == 1).await;
    }
    // Suspended, it goes on in the same process, as one of the others.
    let first = s.primary();
    s.signal(first, "STOP");
    let other = (first + 1) % 3;
    s.until("another one is the primary", async || s.primary() != first && s.answers(s.primary()).await).await;
    write(&s, other).await;
    s.signal(first, "CONT");
    s.until("it isn't the primary any more", async || s.log(first).contains("stopped being the primary")).await;
    s.all_answer().await;
    let second = s.primary();
    s.kill(second);
    let other = (second + 1) % 3;
    s.until("another one is the primary", async || s.primary() != second && s.answers(s.primary()).await).await;
    write(&s, other).await;
    s.start(second);
    s.all_answer().await;
    for i in (0..3).filter(|i| *i != first && *i != second) {
        assert_eq!(made(&s, i), 1, "it goes on with the one it has{}", s.log(i));
    }
}
