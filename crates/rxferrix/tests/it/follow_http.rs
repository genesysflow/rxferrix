//! What a follower passes on to its primary (`rxferrix::ops::follow`): a client that only ever talks to the follower
//! signs in and out, uploads and downloads files, and administers the app, with the primary's answers; also when the
//! connection between the two is lost.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use futures::StreamExt;
use rxferrix::auth::jwt::JwtProvider;
use rxferrix::auth::{AuthConfig, Oidc};
use rxferrix::ops::follow::{Feed, FeedOptions, FollowOptions, Role, Timing};
use rxferrix::storage::StorageConfig;
use rxferrix::testing::TestApp;
use rxferrix::{Api, AppOptions, FunctionRef};
use serde_json::{Value, json};

use crate::authkit::{Http, Ws, code_of, token};
use crate::follow::{Following, feed_at, fns, follower_app, follower_dir, follower_opened, local, options};

const PASSWORD: &str = "correct horse battery";

/// A primary, its feed, and a follower with the same options.
struct Two {
    t: TestApp,
    feed: Feed,
    f: Following,
    primary: Http,
    http: Http,
    _dir: tempfile::TempDir,
}

fn app_options(auth: AuthConfig) -> AppOptions {
    AppOptions { auth, ..follower_app(true) }
}

async fn two(options_of: impl Fn() -> AppOptions) -> Two {
    let t = TestApp::with_options(AppOptions { role: Role::Primary, ..options_of() }).await.unwrap();
    let primary = Http::new(t.serve().await.unwrap());
    let feed = feed_at(&t, local()).await;
    let dir = follower_dir(&t);
    let f = follower_opened(options(dir.path(), feed.addr), dir.path(), options_of()).await;
    let http = Http::new(f.addr);
    Two { t, feed, f, primary, http, _dir: dir }
}

impl Two {
    async fn stop(self) {
        self.f.stop().await;
        self.feed.stop().await;
    }
}

async fn subscribed(addr: SocketAddr, token: &str) -> Ws {
    let mut ws = Ws::connect(addr).await;
    ws.authenticate(Some(token)).await;
    ws.subscribe(&fns::follow_notes::path(), json!({})).await;
    ws
}

/// Until the socket ends; returns the error it ended with.
async fn ended(ws: &mut Ws) -> Value {
    loop {
        let m = ws.recv().await;
        if m["type"] != "Transition" {
            return m;
        }
    }
}

/// Signing up, in, refreshing and out: each answer is good at the follower as soon as it is there, for HTTP and for
/// sockets, and every refusal is the primary's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_sign_in_and_out_on_a_follower() {
    let two = two(|| app_options(AuthConfig::password().rate_limits(None))).await;
    let (http, addr) = (&two.http, two.f.addr);
    let me =
        async |token: &str| http.call("mutation", &fns::follow_write::path(), json!({ "n": 1 }), Some(token)).await;
    let signed_up = http.sign_up("ann@example.com", PASSWORD).await;
    let user = signed_up["userId"].clone();
    // Commits meanwhile, so that the follower is behind when the answers come.
    let busy = tokio::spawn({
        let app = two.t.app().clone();
        async move {
            loop {
                app.mutation::<fns::follow_write>((5,)).await.unwrap();
                // (All of them are read below, each time.)
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    });
    for _ in 0..20 {
        let tokens = http.sign_in("ann@example.com", PASSWORD).await;
        let (access, refresh) = (token(&tokens, "accessToken"), token(&tokens, "refreshToken"));
        let query = http.call("query", &fns::follow_notes::path(), json!({}), Some(&access)).await;
        assert_eq!(query.0, 200, "{}", query.1);
        let (status, refreshed) = http.post("/api/auth/refresh", None, json!({ "refreshToken": refresh })).await;
        assert_eq!(status, 200, "{refreshed}");
        let access = token(&refreshed, "accessToken");
        let mut ws = subscribed(addr, &access).await;
        assert_eq!(me(&access).await.1["value"], user);
        let refresh = json!({ "refreshToken": refreshed["refreshToken"] });
        assert_eq!(http.post("/api/auth/signout", None, refresh.clone()).await.0, 200);
        // Signed out here, now.
        let (status, e) = http.call("query", &fns::follow_notes::path(), json!({}), Some(&access)).await;
        assert_eq!((status, code_of(&e)), (401, "invalid_token"), "{e}");
        assert_eq!(ended(&mut ws).await["type"], "AuthError");
        assert_eq!(http.post("/api/auth/refresh", None, refresh).await.0, 401);
    }
    busy.abort();

    // The same answers as at the primary, errors and unknown endpoints included.
    let access = token(&http.sign_in("ann@example.com", PASSWORD).await, "accessToken");
    for (path, body) in [
        ("signin", json!({ "email": "ann@example.com", "password": "wrong password" })),
        ("signup", json!({ "email": "ann@example.com", "password": PASSWORD })),
        ("signin", json!("nonsense")),
        ("refresh", json!({ "refreshToken": "made-up" })),
        ("providers", json!({})),
        ("no/such/thing", json!({})),
    ] {
        let path = format!("/api/auth/{path}");
        let (here, there) =
            (http.post(&path, None, body.clone()).await, two.primary.post(&path, None, body.clone()).await);
        assert_eq!(here, there, "{path}");
        assert!(here.0 >= 400, "{path}: {}", here.1);
    }
    for path in ["/api/auth/providers", "/api/auth/mfa"] {
        let here = http.get(path, Some(&access)).await;
        assert_eq!((here.0, &here), (200, &two.primary.get(path, Some(&access)).await));
    }

    // CORS is the follower's part, once.
    let url = format!("{}/api/auth/signin", http.base);
    let origin = |r: reqwest::RequestBuilder| r.header("origin", "https://app.example.com");
    let res = origin(http.client.post(&url)).json(&json!({})).send().await.unwrap();
    let all = |name: &str| res.headers().get_all(name).iter().count();
    assert_eq!((res.status().as_u16(), all("access-control-allow-origin")), (400, 1), "{:?}", res.headers());
    assert!(!res.headers().keys().any(|k| k.as_str().starts_with("x-rxferrix")), "{:?}", res.headers());
    let preflight = origin(http.client.request(reqwest::Method::OPTIONS, &url))
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "content-type")
        .send();
    let preflight = preflight.await.unwrap();
    assert!(preflight.status().is_success());
    assert_eq!(preflight.headers()["access-control-allow-origin"], "https://app.example.com");
    two.stop().await;
}

/// The redirects and the cookie of an OAuth sign-in pass through, and the tokens it ends with are good at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_goes_through_a_follower() {
    let (provider, mock) = crate::auth::start_mock_oidc().await;
    let two = two(|| {
        let oidc = Oidc::new("mock", format!("http://{provider}"), "client-1", "secret-1");
        app_options(AuthConfig::password().rate_limits(None).redirect_url("http://app.test").oauth(oidc))
    })
    .await;
    let client = &two.http.client;
    let start = format!("{}/api/auth/oauth/mock?redirect_to=http://app.test/after", two.http.base);
    let start = client.get(start).send().await.unwrap();
    assert_eq!(start.status(), 302);
    let cookie = start.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_string();
    let authorize = url::Url::parse(start.headers()["location"].to_str().unwrap()).unwrap();
    let q: std::collections::HashMap<String, String> = authorize.query_pairs().into_owned().collect();
    let profile = json!({ "sub": "u-1", "email": "kim@example.com", "email_verified": true });
    let grant = (q["code_challenge"].clone(), q["redirect_uri"].clone(), profile);
    mock.lock().unwrap().codes.insert("the-code".into(), grant);
    // (The public URL is the primary's here; a proxy in front of both would send this to either.)
    let back = client
        .get(format!("{}/api/auth/oauth/mock/callback", two.http.base))
        .query(&[("code", "the-code"), ("state", &q["state"])])
        .header("cookie", cookie);
    let back = back.send().await.unwrap();
    assert_eq!(back.status(), 302);
    let landed = url::Url::parse(back.headers()["location"].to_str().unwrap()).unwrap();
    let fragment = landed.fragment().unwrap_or_default().to_string();
    let tokens: std::collections::HashMap<String, String> =
        url::form_urlencoded::parse(fragment.as_bytes()).into_owned().collect();
    let access = tokens.get("rxferrix_access_token").unwrap_or_else(|| panic!("no token: {landed}"));
    let (status, me) = two.http.call("mutation", &fns::follow_write::path(), json!({ "n": 1 }), Some(access)).await;
    assert_eq!(status, 200, "{me}");
    assert!(me["value"].is_string());
    two.stop().await;
}

/// The primary goes by the address the follower saw, for its records and its limits; what a client says about itself
/// counts at neither server, unless it comes through a proxy that is trusted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_primary_knows_the_clients_address() {
    const FORGED: &[(&str, &str)] = &[("x-rxferrix-client-ip", "192.0.2.66"), ("x-rxferrix-seen", "99999999")];
    for trusted in [false, true] {
        let two = two(|| app_options(AuthConfig::password().rate_limits(None).trust_proxy(trusted))).await;
        let user = two.t.create_user("ann@example.com", Some(PASSWORD)).await.unwrap().to_string();
        two.t.app().auth().create_admin(two.t.app(), "root@example.com", PASSWORD.into()).await.unwrap();
        let admin = token(&two.http.admin_sign_in("root@example.com", PASSWORD).await, "accessToken");
        let mut expected = Vec::new();
        for (server, forwarded) in [
            (&two.http, None),
            (&two.http, Some("192.0.2.9, 203.0.113.9")),
            (&two.primary, Some("192.0.2.9, 203.0.113.10")),
        ] {
            let mut sign_in = server.client.post(format!("{}/api/auth/signin", server.base));
            for (name, value) in FORGED {
                sign_in = sign_in.header(*name, *value);
            }
            if let Some(list) = forwarded {
                sign_in = sign_in.header("x-forwarded-for", list);
            }
            // A connection header must not take the follower's own word away.
            let sign_in = sign_in.header("connection", "x-rxferrix-client-ip").header("user-agent", "browser");
            let res = sign_in.json(&json!({ "email": "ann@example.com", "password": PASSWORD })).send().await.unwrap();
            assert_eq!(res.status(), 200);
            let proxied = forwarded.filter(|_| trusted).map(|l| l.rsplit(' ').next().unwrap());
            expected.push(json!(["browser", proxied.unwrap_or("127.0.0.1")]));
        }
        // (One of them signed in at the primary.)
        two.f.reaches(two.t.app().db().write_log().latest()).await;
        let sessions = two.http.ok("query", "_system/dashboard:user_sessions", json!({ "user": user }), &admin).await;
        let mut seen: Vec<Value> =
            sessions.as_array().unwrap().iter().map(|s| json!([s["userAgent"], s["ip"]])).collect();
        seen.sort_by_key(|v| v.to_string());
        expected.sort_by_key(|v| v.to_string());
        assert_eq!(seen, expected, "trusted: {trusted}");
        two.stop().await;
    }
}

/// Files are uploaded to and served by the primary, streamed through the follower: whole, in ranges, and with every
/// refusal. Clients that don't read, and clients that give up, are no trouble to the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_go_through_a_follower() {
    const SIZE: usize = 24 << 20;
    let two = two(|| {
        let storage = StorageConfig::default().max_upload_size(SIZE as u64);
        AppOptions { storage, ..app_options(AuthConfig::password().rate_limits(None)) }
    })
    .await;
    two.http.sign_up("ann@example.com", PASSWORD).await;
    let client = &two.http.client;
    let upload_url = async || {
        let url = two.http.call("mutation", &crate::storage::app::upload_url::path(), json!({}), None).await.1;
        let url = url["value"].as_str().unwrap().to_string();
        let path = url.find("/api/storage/").map(|at| url[at..].to_string()).unwrap();
        format!("{}{path}", two.http.base)
    };
    let bytes: Vec<u8> = (0..SIZE as u32 / 4).flat_map(|n| n.wrapping_mul(2654435761).to_le_bytes()).collect();
    // Without a length, in pieces.
    let pieces: Vec<Result<Vec<u8>, std::io::Error>> = bytes.chunks(100_000).map(|c| Ok(c.to_vec())).collect();
    let url = upload_url().await;
    let upload = client.post(&url).header("content-type", "image/png");
    let res = upload.body(reqwest::Body::wrap_stream(futures::stream::iter(pieces))).send().await.unwrap();
    assert_eq!(res.status(), 200);
    let id = res.json::<Value>().await.unwrap()["storageId"].as_str().unwrap().to_string();
    let used = client.post(&url).body("again").send().await.unwrap();
    assert_eq!((used.status().as_u16(), code_of(&used.json().await.unwrap())), (403, "upload_url_used"));
    // Refused before it is sent, and only once it is.
    let too_large = client.post(upload_url().await).body(vec![0; SIZE + 1]).send().await;
    if let Ok(res) = too_large {
        assert_eq!(res.status(), 413);
    }
    let pieces = futures::stream::iter((0..=SIZE / 100_000).map(|_| Ok::<_, std::io::Error>(vec![0; 100_000])));
    let too_large = client.post(upload_url().await).body(reqwest::Body::wrap_stream(pieces)).send().await;
    if let Ok(res) = too_large {
        assert_eq!(res.status(), 413);
    }

    let file = format!("{}/api/storage/{id}", two.http.base);
    let whole = client.get(&file).send().await.unwrap();
    assert_eq!(whole.headers()["content-length"], SIZE.to_string().as_str());
    assert_eq!(whole.headers()["content-type"], "image/png");
    let etag = whole.headers()["etag"].to_str().unwrap().to_string();
    assert!(whole.bytes().await.unwrap() == bytes);
    let head = client.head(&file).send().await.unwrap();
    assert_eq!((head.status().as_u16(), &head.headers()["content-length"]), (200, &SIZE.to_string().parse().unwrap()));
    assert_eq!(client.get(&file).header("if-none-match", &etag).send().await.unwrap().status(), 304);
    let part = client.get(&file).header("range", "bytes=1000000-1000999").send().await.unwrap();
    assert_eq!(part.status(), 206);
    assert_eq!(part.headers()["content-range"], format!("bytes 1000000-1000999/{SIZE}").as_str());
    assert!(part.bytes().await.unwrap() == bytes[1_000_000..1_001_000]);
    assert_eq!(client.get(format!("{file}x")).send().await.unwrap().status(), 404);

    // More of them than would fit an ordinary connection's window.
    let mut unread = Vec::new();
    for _ in 0..100 {
        let res = client.get(&file).send().await.unwrap();
        assert_eq!(res.status(), 200);
        unread.push(res);
    }
    let signed_in = tokio::time::timeout(Duration::from_secs(10), two.http.sign_in("ann@example.com", PASSWORD));
    signed_in.await.expect("the unread downloads hold up everyone");
    let mut read = unread.pop().unwrap().bytes_stream();
    let mut n = 0;
    while let Some(piece) = read.next().await {
        n += piece.unwrap().len();
    }
    assert_eq!(n, SIZE);
    drop(unread);
    // (HTTP/2 ends a connection on which too many requests are canceled: 20 not looked at yet, 1024 in all.)
    for _ in 0..30 {
        let burst = (0..100).map(|i| {
            let get = client.get(&file).send();
            tokio::time::timeout(Duration::from_micros(i * 50), get)
        });
        futures::future::join_all(burst).await;
    }
    assert_eq!(client.get(&file).send().await.unwrap().bytes().await.unwrap().len(), SIZE);
    two.stop().await;
}

/// Files in a bucket are served by the follower itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_serves_a_buckets_files() {
    let (storage, _bucket, _) = crate::storage::s3_storage().await;
    let two = two(|| AppOptions { storage: storage.clone(), ..app_options(AuthConfig::password()) }).await;
    let url = two.http.call("mutation", &crate::storage::app::upload_url::path(), json!({}), None).await.1;
    let url = url["value"].as_str().unwrap().to_string();
    let url = format!("{}{}", two.http.base, &url[url.find("/api/storage/").unwrap()..]);
    let res = two.http.client.post(url).header("content-type", "text/plain").body("in a bucket").send().await.unwrap();
    assert_eq!(res.status(), 200);
    let id = res.json::<Value>().await.unwrap()["storageId"].as_str().unwrap().to_string();
    two.feed.stop().await;
    let file = two.http.client.get(format!("{}/api/storage/{id}", two.http.base)).header("range", "bytes=3-");
    let file = file.send().await.unwrap();
    assert_eq!(file.status(), 206);
    assert_eq!(file.text().await.unwrap(), "a bucket");
    two.f.stop().await;
}

/// What the network between the servers does to a connection.
const FINE: u8 = 0;
/// Nothing the primary sends arrives, on connections that this has once happened to.
const NO_ANSWERS: u8 = 1;

async fn network(to: SocketAddr) -> (SocketAddr, Arc<AtomicU8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind(local()).await.unwrap();
    let (addr, state) = (listener.local_addr().unwrap(), Arc::new(AtomicU8::new(FINE)));
    let shared = state.clone();
    tokio::spawn(async move {
        loop {
            let (from, _) = listener.accept().await.unwrap();
            let state = shared.clone();
            tokio::spawn(async move {
                let Ok(to) = tokio::net::TcpStream::connect(to).await else { return };
                let ((mut a_read, mut a_write), (mut b_read, mut b_write)) = (from.into_split(), to.into_split());
                let answers = async {
                    let (mut buf, mut lost) = (vec![0; 64 << 10], false);
                    while let Ok(n @ 1..) = b_read.read(&mut buf).await {
                        lost |= state.load(Ordering::SeqCst) == NO_ANSWERS;
                        if !lost && a_write.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::select! {
                    _ = tokio::io::copy(&mut a_read, &mut b_write) => {}
                    () = answers => {}
                }
            });
        }
    });
    (addr, state)
}

/// An answer that is lost with the connection: a refresh, whose token the primary has replaced by then, is asked for
/// again, so the client stays signed in; a sign-in is reported as unknown; and what was not sent waits for a while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_answer_signs_no_one_out() {
    let timing = Timing {
        heartbeat: Duration::from_millis(200),
        silence: Duration::from_secs(1),
        connect: Duration::from_secs(1),
    };
    let auth = || app_options(AuthConfig::password().rate_limits(None));
    let t = TestApp::with_options(AppOptions { role: Role::Primary, ..auth() }).await.unwrap();
    let at_feed = |timing| FeedOptions { timing, ..Default::default() };
    let feed = Feed::start(t.app(), local(), at_feed(timing)).await.unwrap();
    let feed_addr = feed.addr;
    let (via, state) = network(feed_addr).await;
    let dir = follower_dir(&t);
    let f = follower_opened(FollowOptions { timing, ..options(dir.path(), via) }, dir.path(), auth()).await;
    let http = Http::new(f.addr);
    http.sign_up("ann@example.com", PASSWORD).await;
    let latest = || t.app().db().write_log().latest();
    // Cut the answers off, and let them through again once the primary has carried the request out.
    let while_answers_are_lost = async |path: &str, body: Value| {
        let before = latest();
        state.store(NO_ANSWERS, Ordering::SeqCst);
        let healed = async {
            while latest() == before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // (Its answer is on its way.)
            tokio::time::sleep(Duration::from_millis(100)).await;
            state.store(FINE, Ordering::SeqCst);
        };
        tokio::join!(http.post(path, None, body), healed).0
    };
    for _ in 0..3 {
        let refresh = http.sign_in("ann@example.com", PASSWORD).await["refreshToken"].clone();
        let (status, tokens) = while_answers_are_lost("/api/auth/refresh", json!({ "refreshToken": refresh })).await;
        assert_eq!(status, 200, "{tokens}");
        assert_ne!(tokens["refreshToken"], refresh);
        let access = token(&tokens, "accessToken");
        assert_eq!(http.call("query", &fns::follow_notes::path(), json!({}), Some(&access)).await.0, 200);
        // Good for the next one too: the session was not revoked.
        let next = json!({ "refreshToken": tokens["refreshToken"] });
        assert_eq!(http.post("/api/auth/refresh", None, next).await.0, 200);
    }
    let body = json!({ "email": "ann@example.com", "password": PASSWORD });
    let (status, e) = while_answers_are_lost("/api/auth/signin", body.clone()).await;
    assert_eq!((status, code_of(&e)), (503, "primary_lost"), "{e}");
    // What is sent before the follower has noticed that a connection has ended is lost with it.
    let noticed = async || tokio::time::sleep(Duration::from_millis(500)).await;
    noticed().await;
    http.sign_in("ann@example.com", PASSWORD).await;

    // Away for a moment, as in a restart: nothing is lost. Away for longer: said so.
    feed.stop().await;
    noticed().await;
    let back = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        Feed::start(t.app(), feed_addr, at_feed(timing)).await.unwrap()
    };
    let (_, feed) = tokio::join!(http.sign_in("ann@example.com", PASSWORD), back);
    feed.stop().await;
    noticed().await;
    let started = tokio::time::Instant::now();
    let (status, e) = http.post("/api/auth/signin", None, body).await;
    assert_eq!((status, code_of(&e)), (503, "primary_unavailable"), "{e}");
    assert!(started.elapsed() < Duration::from_secs(8), "{:?}", started.elapsed());
    f.stop().await;
}

/// A primary that shuts down answers what it has begun to, and is then gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closing_primary_finishes_requests() {
    let two = two(|| app_options(AuthConfig::password())).await;
    let path = crate::storage::app::upload_url::path();
    let url = two.http.call("mutation", &path, json!({}), None).await.1["value"].as_str().unwrap().to_string();
    let url = format!("{}{}", two.http.base, &url[url.find("/api/storage/").unwrap()..]);
    let (tx, rx) = futures::channel::mpsc::unbounded::<Result<Vec<u8>, std::io::Error>>();
    tx.unbounded_send(Ok(vec![1; 1000])).unwrap();
    let upload = two.http.client.post(url).body(reqwest::Body::wrap_stream(rx)).send();
    let closing = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        two.t.app().begin_close();
        let stopping = tokio::spawn(two.feed.stop());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!stopping.is_finished());
        tx.unbounded_send(Ok(vec![2; 1000])).unwrap();
        drop(tx);
        stopping.await.unwrap();
    };
    let (res, ()) = tokio::join!(upload, closing);
    let res = res.unwrap();
    assert_eq!(res.status(), 200, "{}", res.text().await.unwrap());
    two.f.stop().await;
}

/// Users of an external identity provider are created by the primary the first time they come, wherever they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_users_first_come_to_a_follower() {
    let (issuer, idp) = crate::jwt::mock_idp().await;
    let two = two(|| {
        let provider = JwtProvider::new(&issuer).audience("my-api");
        app_options(AuthConfig::password().rate_limits(None).jwt(provider))
    })
    .await;
    let key = crate::jwt::TestKey::ed("k1");
    idp.lock().unwrap().jwks = vec![key.jwk()];
    let jwt = |sub: &str| key.sign(&crate::jwt::claims(&issuer, sub));
    let who = async |http: &Http, sub: &str| {
        let (status, me) = http.call("query", &crate::jwt::app::jwt_whoami::path(), json!({}), Some(&jwt(sub))).await;
        assert_eq!(status, 200, "{me}");
        me["value"][0].as_str().unwrap().to_string()
    };
    // Many requests of one new user at once: one user.
    let ids = futures::future::join_all((0..10).map(|_| who(&two.http, "ann"))).await;
    assert_eq!(ids, vec![who(&two.primary, "ann").await; 10]);
    // By a socket.
    let mut ws = Ws::connect(two.f.addr).await;
    ws.authenticate(Some(&jwt("ben"))).await;
    let (_, me) = ws.subscribe(&crate::jwt::app::jwt_whoami::path(), json!({})).await;
    assert_eq!(me[0], who(&two.primary, "ben").await);
    assert_ne!(me[0], ids[0]);
    // Known now: the follower needs no one.
    two.feed.stop().await;
    assert_eq!(who(&two.http, "ann").await, ids[0]);
    let (status, e) = two.http.call("query", &crate::jwt::app::jwt_whoami::path(), json!({}), Some(&jwt("new"))).await;
    // (Its token is good: a client that was told otherwise would sign its user out.)
    assert_eq!((status, code_of(&e)), (503, "primary_unavailable"), "{e}");
    let mut ws = Ws::connect(two.f.addr).await;
    ws.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": jwt("new") })).await;
    // (It asks the primary for 10 seconds.)
    let answer = ws.recv_within(Duration::from_secs(20)).await.expect("no answer");
    assert_eq!(answer["type"], "FatalError", "{answer}");
    two.f.stop().await;
}

/// Administrators sign in and work on a follower: they see the primary's logs, and what they change is there to see.
/// With administration turned off, it is off there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_has_the_dashboard() {
    let two = two(|| app_options(AuthConfig::password().rate_limits(None))).await;
    two.t.app().auth().create_admin(two.t.app(), "root@example.com", PASSWORD.into()).await.unwrap();
    let (http, primary) = (&two.http, &two.primary);
    let admin = token(&http.admin_sign_in("root@example.com", PASSWORD).await, "accessToken");
    let mut ws = subscribed(two.f.addr, &admin).await;
    http.ok("action", "_system/settings:update", json!({ "emailTemplates": { "appName": "Followed" } }), &admin).await;
    let settings = |view: Value| view["effective"]["appName"].clone();
    for server in [http, primary] {
        let view = server.ok("action", "_system/settings:get", json!({}), &admin).await;
        assert_eq!(settings(view), "Followed");
        let me = server.ok("query", "_system/dashboard:me", json!({}), &admin).await;
        assert_eq!(me["email"], "root@example.com");
    }
    // A mutation from here is in the primary's log; that is the one shown.
    http.ok("mutation", &fns::follow_write::path(), json!({ "n": 1 }), &admin).await;
    let logged = async {
        loop {
            let (status, logs) = http.get("/api/admin/logs?limit=50", Some(&admin)).await;
            assert_eq!(status, 200, "{logs}");
            if logs["entries"].as_array().unwrap().iter().any(|e| e["path"] == fns::follow_write::path().as_str()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), logged).await.expect("not in the log");
    assert_eq!(http.get("/api/admin/stats", Some(&admin)).await.0, 200);
    assert_eq!(http.get("/api/admin/stats", None).await.0, 401);
    // About the server the browser talks to.
    let ip = http.client.get(format!("{}/api/admin/client-ip", http.base)).bearer_auth(&admin);
    let ip: Value = ip.header("x-forwarded-for", "203.0.113.9").send().await.unwrap().json().await.unwrap();
    assert_eq!(ip["proxyHeaders"][0]["value"], "203.0.113.9");
    assert!(http.client.get(format!("{}/_/", http.base)).send().await.unwrap().status().as_u16() < 400);

    // Another follower, without.
    let dir = follower_dir(&two.t);
    let without = AppOptions { api: Api::WithoutAdmin, ..app_options(AuthConfig::password()) };
    let f = follower_opened(options(dir.path(), two.feed.addr), dir.path(), without).await;
    let other = Http::new(f.addr);
    let sign_in = json!({ "email": "root@example.com", "password": PASSWORD });
    assert_eq!(other.post("/api/auth/admin/signin", None, sign_in).await.0, 404);
    assert_eq!(other.get("/api/admin/stats", Some(&admin)).await.0, 404);
    assert_eq!(other.call("query", "_system/dashboard:me", json!({}), Some(&admin)).await.0, 401);
    other.sign_up("ann@example.com", PASSWORD).await;
    f.stop().await;
    ws.send(json!({ "type": "Ping" })).await;
    two.stop().await;
}

/// Its followers need the key too, and nobody knows whether they have it: not from the dashboard, wherever it is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_of_a_server_with_followers_is_replaced_by_hand() {
    let two = two(|| app_options(AuthConfig::password().rate_limits(None))).await;
    two.t.app().auth().create_admin(two.t.app(), "root@example.com", PASSWORD.into()).await.unwrap();
    let file = || std::fs::read(two.t.dir().join("auth_secret.key")).unwrap();
    let before = file();
    for server in [&two.http, &two.primary] {
        let admin = token(&server.admin_sign_in("root@example.com", PASSWORD).await, "accessToken");
        let (status, now) = server.get("/api/admin/key", Some(&admin)).await;
        assert_eq!((status, &now["next"]["do"]), (200, &json!("hand")), "{now}");
        assert!(now["next"]["why"].as_str().unwrap().contains("followers"), "{now}");
        let (status, e) = server.post("/api/admin/key", Some(&admin), json!({ "password": PASSWORD })).await;
        assert_eq!((status, code_of(&e)), (409, "key_not_ready"), "{e}");
    }
    #[cfg(unix)] // (As `crate::servers`.)
    {
        // Nor does the command do it at once. (Once the server has noted which followers there are.)
        let dir = two.t.dir().to_path_buf();
        let refused = async |args: &[&str]| {
            let (done, said) = crate::servers::command(dir.clone(), args).await.unwrap();
            !done && said.contains("this server has followers")
        };
        let noted = async {
            while !refused(&["key", "replace", "--print"]).await {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), noted).await.expect("it is refused");
        assert!(refused(&["key", "replace"]).await);
    }
    assert_eq!(file(), before);
    two.f.stop().await;
}
