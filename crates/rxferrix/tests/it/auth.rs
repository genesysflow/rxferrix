//! Auth end to end over real HTTP and WebSockets: password sign-up/sign-in, refresh rotation and reuse detection,
//! sign-out, expiry, `ctx.auth` in queries/mutations/actions, email flows (captured with `MemoryMailer`), OAuth
//! against a mock OIDC provider, admins and the setup token, and rate limiting.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rxferrix::FunctionRef;
use rxferrix::auth::{AuthConfig, Identity, MemoryMailer, Oidc, RateLimits};
use rxferrix::testing::TestApp;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// App functions that depend on the caller's identity.
mod app {
    use rxferrix::auth::User;
    use rxferrix::prelude::*;

    /// A note only its owner can see.
    #[table(name = "private_notes")]
    #[index(by_owner = [owner])]
    pub struct PrivateNote {
        pub owner: Id<User>,
        pub text: String,
    }

    /// The signed-in user's email (read through the db, so it reacts to profile changes).
    #[query]
    pub async fn whoami(ctx: &QueryCtx) -> Result<Option<String>> {
        Ok(ctx.auth.user(&ctx.db).await?.and_then(|u| u.value.email))
    }

    #[query]
    pub async fn my_notes(ctx: &QueryCtx) -> Result<Vec<String>> {
        let Some(me) = ctx.auth.user_id() else { return Ok(Vec::new()) };
        let mut notes = ctx
            .db
            .query::<PrivateNote>()
            .with_index(PrivateNote::by_owner, |q| q.eq(PrivateNote::owner, me))
            .collect()
            .await?;
        notes.sort_by(|a, b| a.creation_time.total_cmp(&b.creation_time));
        Ok(notes.into_iter().map(|n| n.value.text).collect())
    }

    #[mutation]
    pub async fn add_note(ctx: &MutationCtx, text: String) -> Result<Id<PrivateNote>> {
        let owner = ctx.auth.require_user()?;
        ctx.db.insert(PrivateNote { owner, text }).await
    }

    /// Identity flows from an action into `run_mutation`.
    #[action]
    pub async fn add_note_via_action(ctx: &ActionCtx, text: String) -> Result<Id<PrivateNote>> {
        ctx.run_mutation::<add_note>((text,)).await
    }

    /// App email through the server's mailer.
    #[action]
    pub async fn send_welcome(ctx: &ActionCtx, to: String) -> Result<()> {
        ctx.send_email(rxferrix::auth::Email::new(to, "Welcome", "Hello").html("<p>Hello</p>")).await
    }

    #[query]
    pub async fn admin_only(ctx: &QueryCtx) -> Result<String> {
        let admin = ctx.auth.require_admin()?;
        Ok(admin.to_string())
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------------------------------

struct Http {
    client: reqwest::Client,
    base: String,
}

impl Http {
    fn new(addr: SocketAddr) -> Http {
        let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
        Http { client, base: format!("http://{addr}") }
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        self.post_with(path, None, body).await
    }

    async fn post_with(&self, path: &str, token: Option<&str>, body: Value) -> (u16, Value) {
        let mut req = self.client.post(format!("{}{path}", self.base)).json(&body);
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        let res = req.send().await.unwrap();
        let status = res.status().as_u16();
        (status, res.json().await.unwrap_or(Value::Null))
    }

    /// Call a function over the HTTP API.
    async fn call(&self, kind: &str, path: &str, args: Value, token: Option<&str>) -> (u16, Value) {
        self.post_with(&format!("/api/{kind}"), token, json!({ "path": path, "args": args })).await
    }

    async fn sign_up(&self, email: &str, password: &str) -> Value {
        let (status, body) = self.post("/api/auth/signup", json!({ "email": email, "password": password })).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn sign_in(&self, email: &str, password: &str) -> (u16, Value) {
        self.post("/api/auth/signin", json!({ "email": email, "password": password })).await
    }
}

fn token(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap_or_else(|| panic!("no {key} in {v}")).to_string()
}

fn code_of(v: &Value) -> &str {
    v["errorData"]["code"].as_str().unwrap_or("")
}

fn config(mailer: &Arc<MemoryMailer>) -> AuthConfig {
    AuthConfig::password().magic_link().mailer(mailer.clone()).rate_limits(None).redirect_url("http://app.test")
}

async fn wait_for_email(mailer: &MemoryMailer, to: &str, count: usize) -> rxferrix::auth::Email {
    for _ in 0..200 {
        let mine: Vec<_> = mailer.emails().into_iter().filter(|e| e.to == to).collect();
        if mine.len() >= count {
            return mine[count - 1].clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no email #{count} to {to}");
}

/// The 6-digit code in an email body.
fn email_code(body: &str) -> String {
    let at = body.find("Your code: ").expect("code in email") + "Your code: ".len();
    body[at..at + 6].to_string()
}

/// The link token (`#<key>=<token>`) in an email body.
fn email_token(body: &str, key: &str) -> String {
    let marker = format!("#{key}=");
    let at = body.find(&marker).unwrap_or_else(|| panic!("no {key} link in {body}")) + marker.len();
    body[at..].split_whitespace().next().unwrap().to_string()
}

struct Ws {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Ws {
    async fn connect(addr: SocketAddr) -> Ws {
        Self::connect_session(addr, &format!("s-{}", rand_suffix())).await
    }

    async fn connect_session(addr: SocketAddr, session_id: &str) -> Ws {
        let (stream, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
        let mut ws = Ws { stream };
        ws.send(json!({ "type": "Connect", "sessionId": session_id, "connectionCount": 0, "lastCloseReason": null }))
            .await;
        ws
    }

    /// Authenticate (identity version `base` → `base + 1`) and wait for the confirming Transition.
    async fn authenticate(&mut self, base: u64, token: Option<&str>) {
        self.send(json!({ "type": "Authenticate", "baseVersion": base, "token": token })).await;
        loop {
            let t = self.recv().await;
            if t["type"] == "Transition" && t["endVersion"]["identity"] == base + 1 {
                return;
            }
            assert_ne!(t["type"], "AuthError", "{t}");
        }
    }

    /// Send a mutation and return its MutationResponse.
    async fn mutate(&mut self, request_id: u64, path: &str, args: Value) -> Value {
        self.send(json!({ "type": "Mutation", "requestId": request_id, "udfPath": path, "args": args })).await;
        loop {
            let v = self.recv().await;
            if v["type"] == "MutationResponse" {
                assert_eq!(v["requestId"], request_id);
                return v;
            }
        }
    }

    async fn send(&mut self, v: Value) {
        self.stream.send(Message::text(v.to_string())).await.unwrap();
    }

    async fn recv(&mut self) -> Value {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(10), self.stream.next())
                .await
                .expect("timed out waiting for a message")
                .expect("socket closed")
                .unwrap();
            let Message::Text(text) = msg else { continue };
            let v: Value = serde_json::from_str(text.as_str()).unwrap();
            if v["type"] != "Ping" {
                return v;
            }
        }
    }

    async fn recv_type(&mut self, ty: &str) -> Value {
        let v = self.recv().await;
        assert_eq!(v["type"], ty, "unexpected message {v}");
        v
    }

    async fn expect_closed(&mut self) {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), self.stream.next()).await.expect("socket not closed") {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                Some(Ok(_)) => continue,
            }
        }
    }

    /// Value of query `query_id` in a Transition, if it was updated (None for other messages).
    fn value_of(t: &Value, query_id: u64) -> Option<Value> {
        t["modifications"]
            .as_array()?
            .iter()
            .find(|m| m["queryId"] == query_id && m["type"] == "QueryUpdated")
            .map(|m| m["value"].clone())
    }

    /// Receive messages until a Transition gives query `query_id` a new value; returns it.
    async fn next_value(&mut self, query_id: u64) -> Value {
        loop {
            let t = self.recv().await;
            assert!(matches!(t["type"].as_str(), Some("Transition" | "MutationResponse")), "unexpected {t}");
            if let Some(v) = Self::value_of(&t, query_id) {
                return v;
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Password, refresh, sign-out
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn password_sign_up_sign_in_and_identity_in_functions() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());

    let up = http.sign_up(" Ada@Example.com ", "correct horse").await;
    assert_eq!(up["expiresIn"], 900);
    let user_id = token(&up, "userId");
    assert!(up.get("adminId").is_none());

    // Duplicate (case-insensitive), weak password, bad email.
    let (s, b) = http.post("/api/auth/signup", json!({ "email": "ada@example.com", "password": "another one" })).await;
    assert_eq!((s, code_of(&b)), (400, "email_in_use"));
    let (s, b) = http.post("/api/auth/signup", json!({ "email": "bob@example.com", "password": "short" })).await;
    assert_eq!((s, code_of(&b)), (400, "weak_password"));
    let (s, b) = http.post("/api/auth/signup", json!({ "email": "not an email", "password": "long enough" })).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_email"));

    // Wrong password and unknown account give the same answer.
    let (s1, b1) = http.sign_in("ada@example.com", "wrong password").await;
    let (s2, b2) = http.sign_in("nobody@example.com", "wrong password").await;
    assert_eq!((s1, code_of(&b1)), (401, "invalid_credentials"));
    assert_eq!((s1, &b1), (s2, &b2));

    let (s, signed_in) = http.sign_in("ADA@example.com", "correct horse").await;
    assert_eq!(s, 200, "{signed_in}");
    assert_eq!(token(&signed_in, "userId"), user_id);
    let access = token(&signed_in, "accessToken");

    // ctx.auth through the HTTP API.
    let whoami = app::whoami::path();
    assert_eq!(
        http.call("query", &whoami, json!({}), None).await,
        (200, json!({ "status": "success", "value": null, "logLines": [] }))
    );
    let (s, b) = http.call("query", &whoami, json!({}), Some(&access)).await;
    assert_eq!((s, &b["value"]), (200, &json!("ada@example.com")));
    let (s, b) = http.call("mutation", &app::add_note::path(), json!({ "text": "anon" }), None).await;
    assert_eq!((s, code_of(&b)), (400, "unauthenticated"));
    let (s, b) = http.call("query", &whoami, json!({}), Some("not.a.token")).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_token"));
    assert_eq!(http.call("mutation", &app::add_note::path(), json!({ "text": "one" }), Some(&access)).await.0, 200);
    assert_eq!(
        http.call("action", &app::add_note_via_action::path(), json!({ "text": "two" }), Some(&access)).await.0,
        200
    );
    let (_, b) = http.call("query", &app::my_notes::path(), json!({}), Some(&access)).await;
    assert_eq!(b["value"], json!(["one", "two"]));
    let (_, b) = http.call("query", &app::my_notes::path(), json!({}), None).await;
    assert_eq!(b["value"], json!([]));

    // Built-in system functions.
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&access)).await;
    assert_eq!(me["value"]["_id"], json!(user_id));
    assert_eq!(me["value"]["email"], "ada@example.com");
    assert_eq!(me["value"]["emailVerified"], false);
    let text = me.to_string();
    assert!(!text.contains("argon2") && !text.contains("passwordHash"), "no secrets in {text}");
    let (s, _) = http.call("mutation", "_system/auth:update_profile", json!({ "name": "Ada" }), Some(&access)).await;
    assert_eq!(s, 200);
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&access)).await;
    assert_eq!(me["value"]["name"], "Ada");
    let (s, b) = http.call("mutation", "_system/auth:update_profile", json!({ "name": "x" }), None).await;
    assert_eq!((s, code_of(&b)), (400, "unauthenticated"));

    // TestApp helpers: identity in direct calls, and actions pass it on to run_mutation.
    let me: rxferrix::Id<rxferrix::auth::User> = user_id.parse().unwrap();
    let ident = Identity::user(me, None);
    t.action_as::<app::add_note_via_action>(&ident, ("three".to_string(),)).await.unwrap();
    assert_eq!(t.query_as::<app::my_notes>(&ident, ()).await.unwrap(), vec!["one", "two", "three"]);
    let err = t.mutation::<app::add_note>(("x".to_string(),)).await.unwrap_err();
    assert_eq!(err.downcast_ref::<rxferrix::UserError>().unwrap().code, "unauthenticated");

    // A disabled method answers 404.
    let plain = TestApp::new().await.unwrap();
    let http2 = Http::new(plain.serve().await.unwrap());
    let (s, b) = http2.post("/api/auth/signup", json!({ "email": "a@b.co", "password": "long enough" })).await;
    assert_eq!((s, code_of(&b)), (404, "not_enabled"));
    let (s, b) = http2.post("/api/auth/magic/request", json!({ "email": "a@b.co" })).await;
    assert_eq!((s, code_of(&b)), (404, "not_enabled"));
}

#[tokio::test]
async fn refresh_rotation_reuse_detection_and_sign_out() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer).refresh_reuse_grace(Duration::ZERO)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let whoami = app::whoami::path();

    let first = http.sign_up("carol@example.com", "correct horse").await;
    let r1 = token(&first, "refreshToken");
    let (s, second) = http.post("/api/auth/refresh", json!({ "refreshToken": r1 })).await;
    assert_eq!(s, 200, "{second}");
    let r2 = token(&second, "refreshToken");
    assert_ne!(r1, r2, "refresh tokens rotate");
    assert_eq!(
        http.call("query", &whoami, json!({}), Some(&token(&second, "accessToken"))).await.1["value"],
        "carol@example.com"
    );

    // Reusing r1 (already rotated) revokes the whole session: r2 and the access tokens stop working.
    let (s, b) = http.post("/api/auth/refresh", json!({ "refreshToken": r1 })).await;
    assert_eq!((s, code_of(&b)), (401, "refresh_token_reused"));
    let (s, b) = http.post("/api/auth/refresh", json!({ "refreshToken": r2 })).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_refresh_token"));
    let (s, b) = http.call("query", &whoami, json!({}), Some(&token(&second, "accessToken"))).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_token"));
    assert!(b["errorMessage"].as_str().unwrap().contains("session"));
    let (s, b) = http.post("/api/auth/refresh", json!({ "refreshToken": "garbage" })).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_refresh_token"));

    // Sign-out with the refresh token ends the session.
    let (_, session) = http.sign_in("carol@example.com", "correct horse").await;
    let (s, _) = http.post("/api/auth/signout", json!({ "refreshToken": token(&session, "refreshToken") })).await;
    assert_eq!(s, 200);
    let (s, _) = http.post("/api/auth/refresh", json!({ "refreshToken": token(&session, "refreshToken") })).await;
    assert_eq!(s, 401);
    assert_eq!(http.call("query", &whoami, json!({}), Some(&token(&session, "accessToken"))).await.0, 401);

    // Sign-out with only the access token works too; signing out twice is harmless.
    let (_, session) = http.sign_in("carol@example.com", "correct horse").await;
    let access = token(&session, "accessToken");
    assert_eq!(http.post_with("/api/auth/signout", Some(&access), json!({})).await.0, 200);
    assert_eq!(http.post_with("/api/auth/signout", Some(&access), json!({})).await.0, 200);
    assert_eq!(http.call("query", &whoami, json!({}), Some(&access)).await.0, 401);

    // Within the grace window, refreshing a just-rotated token again gives the same new refresh token and does NOT
    // revoke the session: the answer was lost on the way, or two tabs refreshed at once.
    let t2 = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http2 = Http::new(t2.serve().await.unwrap());
    let a = http2.sign_up("dave@example.com", "correct horse").await;
    let (_, b) = http2.post("/api/auth/refresh", json!({ "refreshToken": token(&a, "refreshToken") })).await;
    assert_ne!(token(&b, "refreshToken"), token(&a, "refreshToken"), "rotated");
    for _ in 0..2 {
        let (s, again) = http2.post("/api/auth/refresh", json!({ "refreshToken": token(&a, "refreshToken") })).await;
        assert_eq!(s, 200, "{again}");
        assert_eq!(token(&again, "refreshToken"), token(&b, "refreshToken"), "the same successor");
        assert_eq!(http2.call("query", &whoami, json!({}), Some(&token(&again, "accessToken"))).await.0, 200);
    }
    // Once its successor was rotated too, it is two steps behind: stale, and the session still survives.
    let (s, c) = http2.post("/api/auth/refresh", json!({ "refreshToken": token(&b, "refreshToken") })).await;
    assert_eq!(s, 200);
    let (s, stale) = http2.post("/api/auth/refresh", json!({ "refreshToken": token(&a, "refreshToken") })).await;
    assert_eq!((s, code_of(&stale)), (401, "stale_refresh_token"));
    let (s, _) = http2.post("/api/auth/refresh", json!({ "refreshToken": token(&c, "refreshToken") })).await;
    assert_eq!(s, 200, "the session survives");
    // Past the window, a rotated token is reuse: the session is revoked, its current token included.
    let brief = config(&mailer).refresh_reuse_grace(Duration::from_millis(300));
    let t3 = TestApp::with_auth(brief).await.unwrap();
    let http3 = Http::new(t3.serve().await.unwrap());
    let first = http3.sign_up("erin@example.com", "correct horse").await;
    let (_, next) = http3.post("/api/auth/refresh", json!({ "refreshToken": token(&first, "refreshToken") })).await;
    let (s, _) = http3.post("/api/auth/refresh", json!({ "refreshToken": token(&first, "refreshToken") })).await;
    assert_eq!(s, 200, "inside the window");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (s, reused) = http3.post("/api/auth/refresh", json!({ "refreshToken": token(&first, "refreshToken") })).await;
    assert_eq!((s, code_of(&reused)), (401, "refresh_token_reused"));
    let (s, _) = http3.post("/api/auth/refresh", json!({ "refreshToken": token(&next, "refreshToken") })).await;
    assert_eq!(s, 401, "revoked");

    // Sessions don't share successors: another session's tokens are its own.
    let other = http2.sign_in("dave@example.com", "correct horse").await.1;
    let (_, other_next) =
        http2.post("/api/auth/refresh", json!({ "refreshToken": token(&other, "refreshToken") })).await;
    assert_ne!(token(&other_next, "refreshToken"), token(&b, "refreshToken"));
}

#[tokio::test]
async fn access_token_and_session_expiry() {
    let mailer = MemoryMailer::new();
    // Expiry has second granularity, so a 2s token is valid for 1-2s.
    let auth = config(&mailer).access_token_ttl(Duration::from_secs(2)).session_ttl(Duration::from_millis(1500));
    let t = TestApp::with_auth(auth).await.unwrap();
    let addr = t.serve().await.unwrap();
    let http = Http::new(addr);
    let up = http.sign_up("erin@example.com", "correct horse").await;
    let access = token(&up, "accessToken");

    // The socket's identity ends with AuthError when the token expires.
    let mut ws = Ws::connect(addr).await;
    ws.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": access })).await;
    ws.recv_type("Transition").await;
    let err = ws.recv_type("AuthError").await;
    assert_eq!(err["error"], "access token expired");
    ws.expect_closed().await;

    // By now (>= 1s) wait until the 1.5s session is over too.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let (s, b) = http.call("query", &app::whoami::path(), json!({}), Some(&access)).await;
    assert_eq!((s, b["errorMessage"].as_str().unwrap()), (401, "access token expired"));
    let (s, b) = http.post("/api/auth/refresh", json!({ "refreshToken": token(&up, "refreshToken") })).await;
    assert_eq!((s, code_of(&b)), (401, "session_expired"));
}

// ---------------------------------------------------------------------------------------------------------------------
// WebSocket Authenticate
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn websocket_authenticate_reruns_identity_dependent_queries() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let addr = t.serve().await.unwrap();
    let http = Http::new(addr);
    let up = http.sign_up("frank@example.com", "correct horse").await;
    let access = token(&up, "accessToken");

    let mut ws = Ws::connect(addr).await;
    ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::whoami::path(), "args": {} },
        { "type": "Add", "queryId": 1, "udfPath": app::my_notes::path(), "args": {} },
        { "type": "Add", "queryId": 2, "udfPath": "_system/auth:me", "args": {} },
    ] }))
    .await;
    let first = ws.recv_type("Transition").await;
    assert_eq!(Ws::value_of(&first, 0), Some(Value::Null));
    assert_eq!(Ws::value_of(&first, 2), Some(Value::Null));

    // A valid token: identity version 1, and the identity-dependent queries rerun.
    ws.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": access })).await;
    let t1 = ws.recv_type("Transition").await;
    assert_eq!(t1["endVersion"]["identity"], 1);
    assert_eq!(Ws::value_of(&t1, 0), Some(json!("frank@example.com")));
    assert_eq!(Ws::value_of(&t1, 2).unwrap()["email"], "frank@example.com");
    assert_eq!(Ws::value_of(&t1, 1), None, "unchanged results are not resent");

    // Mutations on this socket run as the user; `user()` reads are tracked, so a profile change pushes `me`.
    ws.send(json!({ "type": "Mutation", "requestId": 0, "udfPath": app::add_note::path(), "args": { "text": "hi" } }))
        .await;
    assert_eq!(ws.next_value(1).await, json!(["hi"]));
    http.call("mutation", "_system/auth:update_profile", json!({ "name": "Frank" }), Some(&access)).await;
    assert_eq!(ws.next_value(2).await["name"], "Frank");

    // Clearing the token makes the socket anonymous again.
    ws.send(json!({ "type": "Authenticate", "baseVersion": 1, "token": null })).await;
    let t2 = loop {
        let t = ws.recv().await;
        if t["type"] == "Transition" && t["endVersion"]["identity"] == 2 {
            break t;
        }
    };
    assert_eq!(Ws::value_of(&t2, 0), Some(Value::Null));
    assert_eq!(Ws::value_of(&t2, 1), Some(json!([])));

    // An invalid token: AuthError, then the server closes the socket.
    let mut bad = Ws::connect(addr).await;
    bad.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": "eyJ.bad.token" })).await;
    assert_eq!(bad.recv_type("AuthError").await["error"], "malformed access token");
    bad.expect_closed().await;

    // After sign-out, the (unexpired) access token is rejected on new sockets.
    http.post_with("/api/auth/signout", Some(&access), json!({})).await;
    let mut after = Ws::connect(addr).await;
    after.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": access })).await;
    assert_eq!(after.recv_type("AuthError").await["error"], "session has ended");
    after.expect_closed().await;
}

/// Mutation dedup is keyed by `(identity, sessionId, requestId)`: a replay only ever returns a response recorded for
/// the same identity.
#[tokio::test]
async fn mutation_dedup_never_crosses_identities() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let addr = t.serve().await.unwrap();
    let http = Http::new(addr);
    let alice = token(&http.sign_up("alice@example.com", "correct horse").await, "accessToken");
    let mallory = token(&http.sign_up("mallory@example.com", "correct horse").await, "accessToken");
    let add = app::add_note::path();

    // Alice runs request 0 of session "shared"; resending it (a reconnect) replays the same response.
    let mut a = Ws::connect_session(addr, "shared").await;
    a.authenticate(0, Some(&alice)).await;
    let first = a.mutate(0, &add, json!({ "text": "alice's secret" })).await;
    assert_eq!(first["success"], true, "{first}");
    let mut a2 = Ws::connect_session(addr, "shared").await;
    a2.authenticate(0, Some(&alice)).await;
    let replay = a2.mutate(0, &add, json!({ "text": "alice's secret" })).await;
    assert_eq!(replay["result"], first["result"], "same identity: replayed");

    // Mallory (and an anonymous socket) reusing Alice's session id and request id run their own mutation instead.
    let mut m = Ws::connect_session(addr, "shared").await;
    m.authenticate(0, Some(&mallory)).await;
    let theirs = m.mutate(0, &add, json!({ "text": "mallory's" })).await;
    assert_eq!(theirs["success"], true, "{theirs}");
    assert_ne!(theirs["result"], first["result"], "another identity must not get Alice's response");
    let mut anon = Ws::connect_session(addr, "shared").await;
    let anon_resp = anon.mutate(0, &add, json!({ "text": "anon" })).await;
    assert_eq!(
        (anon_resp["success"].clone(), anon_resp["errorData"]["code"].clone()),
        (json!(false), json!("unauthenticated"))
    );

    let (_, notes) = http.call("query", &app::my_notes::path(), json!({}), Some(&alice)).await;
    assert_eq!(notes["value"], json!(["alice's secret"]), "Alice's mutation ran exactly once");
    let (_, notes) = http.call("query", &app::my_notes::path(), json!({}), Some(&mallory)).await;
    assert_eq!(notes["value"], json!(["mallory's"]));
}

fn rand_suffix() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

// ---------------------------------------------------------------------------------------------------------------------
// Email flows
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn email_verification_password_reset_and_magic_link() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let email = "gina@example.com";

    // Sign-up sends a verification email with a link to the default app URL and a code.
    let up = http.sign_up(email, "correct horse").await;
    let access = token(&up, "accessToken");
    let verify = wait_for_email(&mailer, email, 1).await;
    assert_eq!(verify.subject, "Verify your email address");
    assert!(verify.body.contains("http://app.test/#rxferrix_verify_token="), "{}", verify.body);
    let (s, b) = http.post("/api/auth/verify-email/confirm", json!({ "token": "wrong" })).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_code"));
    let vt = email_token(&verify.body, "rxferrix_verify_token");
    // Confirmed by the signed-in account itself (the same browser).
    assert_eq!(http.post_with("/api/auth/verify-email/confirm", Some(&access), json!({ "token": vt })).await.0, 200);
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&access)).await;
    assert_eq!(me["value"]["emailVerified"], true);
    let (s, _) = http.post_with("/api/auth/verify-email/confirm", Some(&access), json!({ "token": vt })).await;
    assert_eq!(s, 400, "one use only");

    // Password reset: same answer for unknown emails, and no email is sent for them.
    let (s, b) = http.post("/api/auth/reset/request", json!({ "email": "nobody@example.com" })).await;
    assert_eq!((s, b), (200, json!({})));
    let (s, b) =
        http.post("/api/auth/reset/request", json!({ "email": email, "redirectTo": "http://app.test/reset" })).await;
    assert_eq!((s, b), (200, json!({})));
    let reset = wait_for_email(&mailer, email, 2).await;
    assert_eq!(reset.subject, "Reset your password");
    assert!(reset.body.contains("http://app.test/reset#rxferrix_reset_token="), "{}", reset.body);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(mailer.emails().iter().all(|e| e.to != "nobody@example.com"));
    // A redirect outside the allowlist is refused outright.
    let (s, b) =
        http.post("/api/auth/reset/request", json!({ "email": email, "redirectTo": "https://evil.test/" })).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_redirect"));

    // Confirm with the numeric code; earlier sessions end, the new password works, the old one doesn't.
    let code = email_code(&reset.body);
    let (s, b) =
        http.post("/api/auth/reset/confirm", json!({ "email": email, "code": code, "password": "short" })).await;
    assert_eq!((s, code_of(&b)), (400, "weak_password"), "policy is checked before the code is used up");
    let (s, b) = http
        .post("/api/auth/reset/confirm", json!({ "email": email, "code": code, "password": "new password!" }))
        .await;
    assert_eq!(s, 200, "{b}");
    assert!(b["accessToken"].is_string());
    assert_eq!(http.call("query", &app::whoami::path(), json!({}), Some(&access)).await.0, 401, "old sessions ended");
    assert_eq!(http.sign_in(email, "correct horse").await.0, 401);
    assert_eq!(http.sign_in(email, "new password!").await.0, 200);

    // Wrong codes burn the code after 5 attempts.
    http.post("/api/auth/reset/request", json!({ "email": email })).await;
    let reset2 = wait_for_email(&mailer, email, 3).await;
    let good = email_code(&reset2.body);
    let wrong = if good == "000000" { "000001" } else { "000000" };
    for _ in 0..5 {
        let (s, b) = http
            .post("/api/auth/reset/confirm", json!({ "email": email, "code": wrong, "password": "x password 2" }))
            .await;
        assert_eq!((s, code_of(&b)), (400, "invalid_code"));
    }
    let (s, _) =
        http.post("/api/auth/reset/confirm", json!({ "email": email, "code": good, "password": "x password 2" })).await;
    assert_eq!(s, 400, "the code is burned");

    // Magic link: signs in an existing user by link, and creates a new (verified) user by code.
    http.post("/api/auth/magic/request", json!({ "email": email })).await;
    let magic = wait_for_email(&mailer, email, 4).await;
    let mt = email_token(&magic.body, "rxferrix_magic_token");
    let (s, b) = http.post("/api/auth/magic/verify", json!({ "token": mt })).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(token(&b, "userId"), token(&up, "userId"));

    let newbie = "hank@example.com";
    assert_eq!(http.post("/api/auth/magic/request", json!({ "email": newbie })).await.0, 200);
    let magic = wait_for_email(&mailer, newbie, 1).await;
    let (s, b) = http
        .post("/api/auth/magic/verify", json!({ "email": "HANK@example.com", "code": email_code(&magic.body) }))
        .await;
    assert_eq!(s, 200, "{b}");
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&token(&b, "accessToken"))).await;
    assert_eq!((me["value"]["email"].clone(), me["value"]["emailVerified"].clone()), (json!(newbie), json!(true)));
}

#[tokio::test]
async fn new_codes_keep_the_guess_budget() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let email = "kim@example.com";
    http.sign_up(email, "correct horse").await;
    let mut sent = 1;
    let mut request = async || {
        http.post("/api/auth/reset/request", json!({ "email": email, "redirectTo": "http://app.test/reset" })).await;
        sent += 1;
        wait_for_email(&mailer, email, sent).await
    };
    let guess = async |code: &str| {
        let body = json!({ "email": email, "code": code, "password": "new password!" });
        http.post("/api/auth/reset/confirm", body).await
    };
    let wrong = |good: &str| if good == "000000" { "000001".to_string() } else { "000000".to_string() };

    // 4 wrong guesses, then a new code: the 4 still count (10 an hour per email and purpose).
    let first = email_code(&request().await.body);
    for _ in 0..4 {
        assert_eq!(code_of(&guess(&wrong(&first)).await.1), "invalid_code");
    }
    // 5 more burn the second code (5 per code).
    let second = email_code(&request().await.body);
    for _ in 0..5 {
        assert_eq!(code_of(&guess(&wrong(&second)).await.1), "invalid_code");
    }
    assert_eq!(guess(&second).await.0, 400, "the second code is burned");
    // The 10th failure in the hour: a fresh code is refused even when it's right, but its link still works.
    let third = request().await;
    let code = email_code(&third.body);
    assert_eq!(code_of(&guess(&wrong(&code)).await.1), "invalid_code");
    assert_eq!(guess(&code).await.0, 400, "no more codes for this email this hour");
    let token = email_token(&third.body, "rxferrix_reset_token");
    let (s, b) = http.post("/api/auth/reset/confirm", json!({ "token": token, "password": "new password!" })).await;
    assert_eq!(s, 200, "{b}");
}

#[tokio::test]
async fn required_email_verification_and_disabled_signups() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer).require_email_verification(true)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let (s, b) =
        http.post("/api/auth/signup", json!({ "email": "ivy@example.com", "password": "correct horse" })).await;
    assert_eq!((s, b), (200, json!({ "verificationRequired": true })));
    let (s, b) = http.sign_in("ivy@example.com", "correct horse").await;
    assert_eq!((s, code_of(&b)), (403, "email_not_verified"));
    let mail = wait_for_email(&mailer, "ivy@example.com", 1).await;
    let code = email_code(&mail.body);
    let (s, b) = http.post("/api/auth/verify-email/confirm", json!({ "email": "ivy@example.com", "code": code })).await;
    assert_eq!((s, code_of(&b)), (400, "password_required"), "no session to show: the password");
    let confirm = json!({ "email": "ivy@example.com", "code": code, "password": "correct horse" });
    assert_eq!(http.post("/api/auth/verify-email/confirm", confirm).await.0, 200, "the code was still good");
    assert_eq!(http.sign_in("ivy@example.com", "correct horse").await.0, 200);

    let closed = TestApp::with_auth(config(&mailer).signups(false)).await.unwrap();
    let http = Http::new(closed.serve().await.unwrap());
    let (s, b) = http.post("/api/auth/signup", json!({ "email": "jo@example.com", "password": "correct horse" })).await;
    assert_eq!((s, code_of(&b)), (403, "signups_disabled"));
    // Magic links for unknown emails are silently not sent.
    assert_eq!(http.post("/api/auth/magic/request", json!({ "email": "jo@example.com" })).await.0, 200);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(mailer.last_to("jo@example.com").is_none());
}

// ---------------------------------------------------------------------------------------------------------------------
// OAuth against a mock OIDC provider
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Default)]
pub(crate) struct MockOidc {
    /// code → (PKCE challenge, redirect_uri, profile)
    pub(crate) codes: HashMap<String, (String, String, Value)>,
    /// access token → profile
    tokens: HashMap<String, Value>,
    token_requests: usize,
}

pub(crate) type Mock = Arc<Mutex<MockOidc>>;

pub(crate) async fn start_mock_oidc() -> (SocketAddr, Mock) {
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::{get, post};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let mock: Mock = Arc::default();
    let discovery = json!({
        "issuer": base,
        "authorization_endpoint": format!("{base}/authorize"),
        "token_endpoint": format!("{base}/token"),
        "userinfo_endpoint": format!("{base}/userinfo"),
    });
    let router = axum::Router::new()
        .route("/.well-known/openid-configuration", get(move || async move { axum::Json(discovery) }))
        .route(
            "/token",
            post(|State(mock): State<Mock>, axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                let mut m = mock.lock().unwrap();
                m.token_requests += 1;
                let ok = form.get("grant_type").map(String::as_str) == Some("authorization_code")
                    && form.get("client_id").map(String::as_str) == Some("client-1")
                    && form.get("client_secret").map(String::as_str) == Some("secret-1");
                let entry = form.get("code").and_then(|c| m.codes.remove(c));
                let Some((challenge, redirect_uri, profile)) = entry.filter(|_| ok) else {
                    return axum::Json(json!({ "error": "invalid_grant" }));
                };
                // PKCE: the verifier must hash to the challenge sent with the authorization request.
                let verifier = form.get("code_verifier").cloned().unwrap_or_default();
                use sha2::Digest;
                let computed = data_encoding::BASE64URL_NOPAD.encode(&sha2::Sha256::digest(verifier.as_bytes()));
                if computed != challenge || form.get("redirect_uri") != Some(&redirect_uri) {
                    return axum::Json(json!({ "error": "invalid_grant" }));
                }
                let access = format!("at-{}", m.tokens.len());
                m.tokens.insert(access.clone(), profile);
                axum::Json(json!({ "access_token": access, "token_type": "Bearer" }))
            }),
        )
        .route(
            "/userinfo",
            get(|State(mock): State<Mock>, headers: HeaderMap| async move {
                let token =
                    headers.get("authorization").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
                let profile = token.and_then(|t| mock.lock().unwrap().tokens.get(t).cloned());
                match profile {
                    Some(p) => (axum::http::StatusCode::OK, axum::Json(p)),
                    None => (axum::http::StatusCode::UNAUTHORIZED, axum::Json(json!({}))),
                }
            }),
        )
        .with_state(mock.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (addr, mock)
}

/// Run the whole browser flow for `profile`; returns the final redirect URL (to the app).
async fn oauth_flow(http: &Http, mock: &Mock, profile: Value, redirect_to: &str, send_cookie: bool) -> url::Url {
    oauth_flow_with(http, mock, profile, &[("redirect_to", redirect_to)], send_cookie).await
}

/// [`oauth_flow`] with the start's query given (`redirect_to`, `client_state`).
async fn oauth_flow_with(
    http: &Http,
    mock: &Mock,
    profile: Value,
    query: &[(&str, &str)],
    send_cookie: bool,
) -> url::Url {
    let start = http.client.get(format!("{}/api/auth/oauth/mock", http.base)).query(query).send().await.unwrap();
    assert_eq!(start.status(), 302);
    let cookie = start.headers()["set-cookie"].to_str().unwrap().to_string();
    assert!(cookie.contains("HttpOnly") && cookie.contains("SameSite=Lax"), "{cookie}");
    let authorize = url::Url::parse(start.headers()["location"].to_str().unwrap()).unwrap();
    let q: HashMap<String, String> = authorize.query_pairs().into_owned().collect();
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["client_id"], "client-1");
    assert_eq!(q["code_challenge_method"], "S256");
    assert_eq!(q["scope"], "openid email profile");
    assert!(q["redirect_uri"].ends_with("/api/auth/oauth/mock/callback"));

    // The "user" approves at the provider, which redirects back with a code.
    let code = format!("code-{}", q["state"]);
    mock.lock().unwrap().codes.insert(code.clone(), (q["code_challenge"].clone(), q["redirect_uri"].clone(), profile));
    let mut req = http.client.get(&q["redirect_uri"]).query(&[("code", code.as_str()), ("state", q["state"].as_str())]);
    if send_cookie {
        req = req.header("cookie", cookie.split(';').next().unwrap());
    }
    let back = req.send().await.unwrap();
    assert_eq!(back.status(), 302);
    assert_eq!(back.headers()["cache-control"], "no-store");
    url::Url::parse(back.headers()["location"].to_str().unwrap()).unwrap()
}

fn fragment(url: &url::Url) -> HashMap<String, String> {
    url::form_urlencoded::parse(url.fragment().unwrap_or_default().as_bytes()).into_owned().collect()
}

#[tokio::test]
async fn oauth_with_mock_oidc_provider() {
    let (mock_addr, mock) = start_mock_oidc().await;
    let mailer = MemoryMailer::new();
    let auth = config(&mailer).oauth(Oidc::new("mock", format!("http://{mock_addr}"), "client-1", "secret-1"));
    let t = TestApp::with_auth(auth).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());

    let res = http.client.get(format!("{}/api/auth/providers", http.base)).send().await.unwrap();
    let providers: Value = res.json().await.unwrap();
    assert_eq!(providers["oauth"], json!(["mock"]));

    let profile = json!({ "sub": "u-1", "email": "Kim@Example.com", "email_verified": true, "name": "Kim", "picture": "https://img.test/k.png" });
    let landed = oauth_flow(&http, &mock, profile.clone(), "http://app.test/after?x=1", true).await;
    assert_eq!(landed.as_str().split('#').next().unwrap(), "http://app.test/after?x=1");
    let f = fragment(&landed);
    assert_eq!(f["rxferrix_expires_in"], "900");
    let access = f["rxferrix_access_token"].clone();
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&access)).await;
    assert_eq!(me["value"]["email"], "kim@example.com");
    assert_eq!(me["value"]["emailVerified"], true);
    assert_eq!(me["value"]["name"], "Kim");
    assert_eq!(me["value"]["image"], "https://img.test/k.png");
    // The refresh token from the fragment works.
    let (s, _) = http.post("/api/auth/refresh", json!({ "refreshToken": f["rxferrix_refresh_token"] })).await;
    assert_eq!(s, 200);

    // Signing in again finds the same user through the linked account.
    let again = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    assert_eq!(again["rxferrix_user_id"], f["rxferrix_user_id"]);

    // Without the state cookie (a callback URL replayed into another browser), sign-in is refused.
    let replayed = oauth_flow(&http, &mock, json!({ "sub": "u-2" }), "http://app.test/", false).await;
    assert_eq!(fragment(&replayed)["rxferrix_error"], "state_mismatch");
    assert!(!fragment(&replayed).contains_key("rxferrix_access_token"));
    // An older callback arriving with the cookie of a newer sign-in goes back to where the older flow started, and
    // leaves that cookie to its own flow; a state nobody started gets a plain refusal.
    let start = |to: &'static str| {
        http.client.get(format!("{}/api/auth/oauth/mock", http.base)).query(&[("redirect_to", to)]).send()
    };
    let older = start("http://app.test/older").await.unwrap();
    let older = url::Url::parse(older.headers()["location"].to_str().unwrap()).unwrap();
    let older_state = older.query_pairs().find(|(k, _)| k == "state").unwrap().1.into_owned();
    let newer = start("http://app.test/newer").await.unwrap();
    let cookie = newer.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_string();
    let callback = |state: String| {
        http.client
            .get(format!("{}/api/auth/oauth/mock/callback", http.base))
            .query(&[("code", "x"), ("state", state.as_str())])
            .header("cookie", &cookie)
            .send()
    };
    let res = callback(older_state).await.unwrap();
    assert_eq!(res.status(), 302);
    let location = res.headers()["location"].to_str().unwrap();
    assert!(location.starts_with("http://app.test/older#"), "{location}");
    assert!(location.contains("rxferrix_error=state_mismatch"), "{location}");
    assert!(!res.headers().contains_key("set-cookie"), "the newer flow's cookie stays");
    let res = callback("unknown".into()).await.unwrap();
    assert_eq!(res.status(), 400);
    assert!(!res.headers().contains_key("set-cookie"), "the newer flow's cookie stays");

    // Redirects outside the allowlist are refused before leaving for the provider.
    let res = http
        .client
        .get(format!("{}/api/auth/oauth/mock?redirect_to=https://evil.test/", http.base))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    // Unknown provider; unknown state.
    assert_eq!(http.client.get(format!("{}/api/auth/oauth/nope", http.base)).send().await.unwrap().status(), 404);
    let res =
        http.client.get(format!("{}/api/auth/oauth/mock/callback?code=x&state=y", http.base)).send().await.unwrap();
    assert_eq!(res.status(), 400);

    // Linking by verified email takes over an unverified password account (and removes its password).
    http.sign_up("lee@example.com", "attacker pass").await;
    let profile = json!({ "sub": "u-3", "email": "lee@example.com", "email_verified": "true" });
    let linked = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    assert!(linked.contains_key("rxferrix_access_token"), "{linked:?}");
    assert_eq!(http.sign_in("lee@example.com", "attacker pass").await.0, 401);
    // An unverified provider email can't claim an existing account.
    http.sign_up("max@example.com", "correct horse").await;
    let profile = json!({ "sub": "u-4", "email": "max@example.com", "email_verified": false });
    let refused = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    assert_eq!(refused["rxferrix_error"], "email_in_use");
    // ...and is not stored on a new account either: the provider never checked whose address it is.
    let profile = json!({ "sub": "u-5", "email": "sky@example.com", "email_verified": false, "name": "Sky" });
    let f = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&f["rxferrix_access_token"])).await;
    assert_eq!(
        (&me["value"]["email"], &me["value"]["emailVerified"], &me["value"]["name"]),
        (&Value::Null, &json!(false), &json!("Sky"))
    );
    assert_eq!(mock.lock().unwrap().token_requests, 5, "the replayed callback never reached the provider");

    // A picture that isn't an https URL isn't kept (it ends up in <img src>).
    let odd =
        json!({ "sub": "u-pic", "email": "lou@example.com", "email_verified": true, "picture": "javascript:alert(1)" });
    let access =
        fragment(&oauth_flow(&http, &mock, odd, "http://app.test/", true).await)["rxferrix_access_token"].clone();
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&access)).await;
    assert_eq!(me["value"]["image"], Value::Null);
}

/// `before_sign_up` and the allowlists for OAuth: they run only when the callback would create an account, see the
/// flow's app URL and a provider-verified address only, and a refusal reaches the app in the redirect's fragment.
#[tokio::test]
async fn oauth_sign_ups_go_through_the_sign_up_check() {
    let (mock_addr, mock) = start_mock_oidc().await;
    let mailer = MemoryMailer::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let auth = config(&mailer)
        .oauth(Oidc::new("mock", format!("http://{mock_addr}"), "client-1", "secret-1"))
        .allowed_domains(["team.test"])
        .before_sign_up(move |_app, attempt| {
            let recorded = recorded.clone();
            async move {
                let invited = attempt.redirect_to.as_deref().is_some_and(|r| r.contains("invite=yes"));
                recorded.lock().unwrap().push(attempt);
                if !invited {
                    return Err(rxferrix::UserError::new("invite_required", "You need an invite to sign up").into());
                }
                Ok(())
            }
        });
    let t = TestApp::with_auth(auth).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());

    let profile = json!({ "sub": "o-1", "email": "Ola@Team.test", "email_verified": true, "name": "Ola" });
    let refused = fragment(&oauth_flow(&http, &mock, profile.clone(), "http://app.test/join", true).await);
    assert_eq!(refused["rxferrix_error"], "invite_required", "{refused:?}");
    assert_eq!(refused["rxferrix_error_description"], "You need an invite to sign up");
    assert!(!refused.contains_key("rxferrix_access_token"));

    let invited = fragment(&oauth_flow(&http, &mock, profile.clone(), "http://app.test/join?invite=yes", true).await);
    assert!(invited.contains_key("rxferrix_access_token"), "{invited:?}");
    {
        let seen = seen.lock().unwrap();
        let last = seen.last().unwrap();
        assert_eq!((last.email.as_deref(), last.email_verified), (Some("ola@team.test"), true));
        assert_eq!(last.method, rxferrix::auth::SignUpMethod::OAuth("mock".into()));
        assert_eq!(last.name.as_deref(), Some("Ola"));
        assert_eq!(last.redirect_to.as_deref(), Some("http://app.test/join?invite=yes"));
    }
    // Signing in again (a linked account) doesn't ask.
    let calls = seen.lock().unwrap().len();
    let again = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    assert_eq!(again["rxferrix_user_id"], invited["rxferrix_user_id"]);
    assert_eq!(seen.lock().unwrap().len(), calls);

    // The allowlist wants a verified address at an allowed domain, and is checked first.
    let unverified = json!({ "sub": "o-2", "email": "pat@team.test", "email_verified": false });
    let f = fragment(&oauth_flow(&http, &mock, unverified, "http://app.test/?invite=yes", true).await);
    assert_eq!(f["rxferrix_error"], "signup_not_allowed");
    let elsewhere = json!({ "sub": "o-3", "email": "pat@example.com", "email_verified": true });
    let f = fragment(&oauth_flow(&http, &mock, elsewhere, "http://app.test/?invite=yes", true).await);
    assert_eq!(f["rxferrix_error"], "signup_not_allowed");
    assert_eq!(seen.lock().unwrap().len(), calls, "the hook never saw them");
}

/// A provider account linked to a user whose email was never verified (data an older version could have created)
/// goes away when the address's owner claims the account, whether through a provider that verified the address or
/// through the verification link: the previous holder can't come back in through the link.
#[tokio::test]
async fn claiming_an_unverified_account_removes_its_linked_providers() {
    use rxferrix::ops::export::{self, ImportMode, ImportOptions};
    let (mock_addr, mock) = start_mock_oidc().await;
    let mailer = MemoryMailer::new();
    let auth = config(&mailer).oauth(Oidc::new("mock", format!("http://{mock_addr}"), "client-1", "secret-1"));
    let t = TestApp::with_auth(auth).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    async fn import(t: &TestApp, table: &str, row: Value) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(format!("{table}.jsonl"));
        std::fs::write(&file, format!("{row}\n")).unwrap();
        let import =
            ImportOptions { mode: ImportMode::Upsert, batch_size: 10, allow_system_tables: true, format: None };
        export::import_path(t.app(), &file, Some(table), &import).await.unwrap();
    }
    async fn link(t: &TestApp, user: &str, sub: &str) {
        import(t, "_accounts", json!({ "user": user, "provider": "mock", "providerAccountId": sub })).await;
    }
    let signed_in_as = |profile: Value| async {
        let f = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
        assert!(f.contains_key("rxferrix_access_token"), "{f:?}");
        f["rxferrix_user_id"].clone()
    };

    // Claimed through a provider that verified the address.
    let pat = token(&http.sign_up("pat@example.com", "attacker pass").await, "userId");
    link(&t, &pat, "u-attacker").await;
    assert_eq!(
        signed_in_as(json!({ "sub": "u-owner", "email": "pat@example.com", "email_verified": true })).await,
        pat
    );
    let back = signed_in_as(json!({ "sub": "u-attacker", "email_verified": false })).await;
    assert_ne!(back, pat, "the stale link is gone: a fresh account, not the owner's");

    // Verified through the link (which only the address's owner receives) with the account's password: whoever
    // knows both holds the account, and providers linked while the address was unproven go.
    let sam = token(&http.sign_up("sam@example.com", "sam's pass").await, "userId");
    link(&t, &sam, "u-attacker-2").await;
    let verify = wait_for_email(&mailer, "sam@example.com", 1).await;
    let vt = email_token(&verify.body, "rxferrix_verify_token");
    let confirm = json!({ "token": vt, "password": "sam's pass" });
    assert_eq!(http.post("/api/auth/verify-email/confirm", confirm).await.0, 200);
    let back = signed_in_as(json!({ "sub": "u-attacker-2", "email_verified": false })).await;
    assert_ne!(back, sam);

    // Claimed through a password reset: a second factor the previous holder set up goes too (enrolling needs a
    // verified email, so it's imported here, like one enrolled before that rule).
    let lee = token(&http.sign_up("lee@example.com", "attacker pass").await, "userId");
    let factor = json!({
        "user": lee, "admin": null, "kind": "totp", "secretEncrypted": "x", "confirmed": true,
        "recoveryCodeHashes": [], "lastUsedStep": null, "failedAttempts": 0, "lockedUntil": null,
    });
    import(&t, "_mfa_factors", factor).await;
    let (s, b) = http.sign_in("lee@example.com", "attacker pass").await;
    assert_eq!((s, &b["mfaRequired"]), (200, &json!(true)), "{b}");
    http.post("/api/auth/reset/request", json!({ "email": "lee@example.com" })).await;
    let reset = wait_for_email(&mailer, "lee@example.com", 2).await;
    let rt = email_token(&reset.body, "rxferrix_reset_token");
    let (s, b) = http.post("/api/auth/reset/confirm", json!({ "token": rt, "password": "owner password" })).await;
    assert_eq!(s, 200, "{b}");
    assert!(b["accessToken"].is_string(), "the previous holder's second factor is gone: {b}");
    assert_eq!(http.sign_in("lee@example.com", "attacker pass").await.0, 401);
}

// ---------------------------------------------------------------------------------------------------------------------
// Admins
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn admins_setup_token_and_admin_identity() {
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let http = Http::new(t.serve().await.unwrap());

    // No admin yet: a setup token exists, and only it can create the first admin.
    let res = http.client.get(format!("{}/api/auth/admin/setup", http.base)).send().await.unwrap();
    assert_eq!(res.json::<Value>().await.unwrap(), json!({ "needsSetup": true }));
    let setup = app.auth().create_setup_token(&app).await.unwrap().expect("no admin yet");
    // The printed link opens the dashboard's setup page (the SPA; a stand-alone page without the `dashboard` feature).
    let page = http.client.get(format!("{}/_/setup", http.base)).send().await.unwrap();
    assert_eq!(page.status(), 200);
    assert!(page.headers()["content-type"].to_str().unwrap().starts_with("text/html"));
    let (s, b) = http
        .post(
            "/api/auth/admin/setup",
            json!({ "token": "wrong", "email": "root@example.com", "password": "admin password" }),
        )
        .await;
    assert_eq!((s, code_of(&b)), (401, "invalid_setup_token"));
    let (s, b) = http
        .post(
            "/api/auth/admin/setup",
            json!({ "token": setup, "email": "Root@example.com", "password": "admin password" }),
        )
        .await;
    assert_eq!(s, 200, "{b}");
    assert!(b["adminId"].is_string() && b.get("userId").is_none());
    let (s, _) = http
        .post(
            "/api/auth/admin/setup",
            json!({ "token": setup, "email": "x@example.com", "password": "admin password" }),
        )
        .await;
    assert_eq!(s, 401, "the setup token works once");
    assert!(app.auth().create_setup_token(&app).await.unwrap().is_none());

    // Admin sign-in issues tokens with the admin claim; functions see is_admin().
    app.auth().create_admin(&app, "ops@example.com", "ops password".into()).await.unwrap();
    assert!(app.auth().create_admin(&app, "ops@example.com", "ops password".into()).await.is_err());
    let (s, b) =
        http.post("/api/auth/admin/signin", json!({ "email": "ops@example.com", "password": "wrong password" })).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_credentials"));
    let (s, admin) =
        http.post("/api/auth/admin/signin", json!({ "email": "ops@example.com", "password": "ops password" })).await;
    assert_eq!(s, 200);
    let admin_access = token(&admin, "accessToken");
    let (s, b) = http.call("query", &app::admin_only::path(), json!({}), Some(&admin_access)).await;
    assert_eq!((s, &b["value"]), (200, &admin["adminId"]));
    // Admins are not users.
    assert_eq!(http.call("query", &app::whoami::path(), json!({}), Some(&admin_access)).await.1["value"], Value::Null);
    // Admin refresh works like user refresh.
    let (s, refreshed) = http.post("/api/auth/refresh", json!({ "refreshToken": token(&admin, "refreshToken") })).await;
    assert_eq!((s, &refreshed["adminId"]), (200, &admin["adminId"]));

    // Users and anonymous callers are refused.
    let user = http.sign_up("user@example.com", "user password").await;
    let (s, b) = http.call("query", &app::admin_only::path(), json!({}), Some(&token(&user, "accessToken"))).await;
    assert_eq!((s, code_of(&b)), (400, "forbidden"));
    let (_, b) = http.call("query", &app::admin_only::path(), json!({}), None).await;
    assert_eq!(code_of(&b), "unauthenticated");
    // A user can't use the admin sign-in.
    let (s, _) =
        http.post("/api/auth/admin/signin", json!({ "email": "user@example.com", "password": "user password" })).await;
    assert_eq!(s, 401);

    // reset-password (the CLI path) ends the admin's sessions.
    app.auth().reset_admin_password(&app, "ops@example.com", "new ops password".into()).await.unwrap();
    assert_eq!(
        http.call("query", &app::admin_only::path(), json!({}), Some(&token(&refreshed, "accessToken"))).await.0,
        401
    );
    let (s, _) = http
        .post("/api/auth/admin/signin", json!({ "email": "ops@example.com", "password": "new ops password" }))
        .await;
    assert_eq!(s, 200);
    assert!(app.auth().reset_admin_password(&app, "nobody@example.com", "whatever pw".into()).await.is_err());
}

// ---------------------------------------------------------------------------------------------------------------------
// Rate limiting
// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn auth_endpoints_are_rate_limited() {
    let limits = RateLimits { credential_burst: 3, credential_per_minute: 1, ..Default::default() };
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(Some(limits))).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    for _ in 0..3 {
        assert_eq!(http.sign_in("a@example.com", "whatever pw").await.0, 401);
    }
    let res = http
        .client
        .post(format!("{}/api/auth/signin", http.base))
        .json(&json!({ "email": "a@example.com", "password": "whatever pw" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers()["retry-after"].to_str().unwrap().parse::<u64>().unwrap() >= 1);
    let body: Value = res.json().await.unwrap();
    assert_eq!(code_of(&body), "rate_limited");
    assert!(body["errorData"]["data"]["retryAfterSecs"].as_u64().unwrap() >= 1, "{body}");
    // Other endpoint groups have their own buckets.
    assert_eq!(http.post("/api/auth/refresh", json!({ "refreshToken": "x" })).await.0, 401);
}

#[tokio::test]
async fn password_guesses_are_limited_per_account_as_well_as_per_address() {
    let limits = RateLimits { credential_burst: 3, credential_per_minute: 1, ..Default::default() };
    let auth = AuthConfig::password().rate_limits(Some(limits)).trust_proxy(true);
    let t = TestApp::with_auth(auth).await.unwrap();
    let app = t.app().clone();
    app.auth().create_admin(&app, "root@example.com", "admin password".into()).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let http = &http;
    let attempt = |path: &'static str, ip: &'static str, email: &'static str| async move {
        http.client
            .post(format!("{}{path}", http.base))
            .header("x-forwarded-for", ip)
            .json(&json!({ "email": email, "password": "a guess" }))
            .send()
            .await
            .unwrap()
    };
    // One address runs out before the account does: it can't keep the owner out.
    for _ in 0..3 {
        assert_eq!(attempt("/api/auth/signin", "203.0.113.1", "ana@example.com").await.status(), 401);
    }
    assert_eq!(attempt("/api/auth/signin", "203.0.113.1", "ana@example.com").await.status(), 429);
    assert_eq!(attempt("/api/auth/signin", "203.0.113.2", "ana@example.com").await.status(), 401);
    // Guesses at one account from different addresses: each address has budget left, the account doesn't.
    for ip in ["203.0.113.2", "203.0.113.3"] {
        for _ in 0..(if ip == "203.0.113.2" { 2 } else { 3 }) {
            assert_eq!(attempt("/api/auth/signin", ip, "Ana@example.com").await.status(), 401);
        }
    }
    let res = attempt("/api/auth/signin", "203.0.113.4", "ana@example.com").await;
    assert_eq!(res.status(), 429);
    assert!(res.headers().contains_key("retry-after"));
    assert_eq!(code_of(&res.json().await.unwrap()), "rate_limited");
    // The limit is on the account: the same address can still try another one.
    assert_eq!(attempt("/api/auth/signin", "203.0.113.4", "bo@example.com").await.status(), 401);

    // Administrators too, with a budget of their own: guesses at a user with the admin's email don't count.
    for ip in ["203.0.113.5", "203.0.113.6", "203.0.113.7"] {
        for _ in 0..3 {
            assert_eq!(attempt("/api/auth/signin", ip, "root@example.com").await.status(), 401);
        }
    }
    for ip in ["203.0.113.8", "203.0.113.9", "203.0.113.10"] {
        for _ in 0..3 {
            assert_eq!(attempt("/api/auth/admin/signin", ip, "root@example.com").await.status(), 401);
        }
    }
    assert_eq!(attempt("/api/auth/admin/signin", "203.0.113.11", "root@example.com").await.status(), 429);
}

#[tokio::test]
async fn sign_out_is_rate_limited() {
    let limits = RateLimits { refresh_burst: 2, refresh_per_minute: 1, ..Default::default() };
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(Some(limits))).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    // Sign-out takes any body, so it shares the refresh budget rather than being a free way to the writer.
    for _ in 0..2 {
        assert_eq!(http.post("/api/auth/signout", json!({ "refreshToken": "garbage" })).await.0, 200);
    }
    let (s, b) = http.post("/api/auth/signout", json!({ "refreshToken": "garbage" })).await;
    assert_eq!((s, code_of(&b)), (429, "rate_limited"));
}

#[tokio::test]
async fn actions_send_email_through_the_server_mailer() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    t.action::<app::send_welcome>(("Ana Pop <ana@example.com>".to_string(),)).await.unwrap();
    let sent = mailer.last_to("Ana Pop <ana@example.com>").expect("sent");
    assert_eq!((sent.subject.as_str(), sent.body.as_str()), ("Welcome", "Hello"));
    assert_eq!(sent.html.as_deref(), Some("<p>Hello</p>"));
}

/// The only credential, as exported (one JSONL line), and the export's directory.
async fn exported_credential(t: &TestApp) -> (Value, tempfile::TempDir) {
    use rxferrix::ops::export::{self, ExportFormat, ExportOptions};
    let out = tempfile::tempdir().unwrap();
    let options =
        ExportOptions { tables: Some(vec!["_credentials".into()]), format: ExportFormat::Jsonl, include_files: false };
    export::export_to_dir(t.dir(), None, out.path(), &options).await.unwrap();
    let jsonl = std::fs::read_to_string(out.path().join("_credentials.jsonl")).unwrap();
    let mut lines = jsonl.lines();
    let line = serde_json::from_str(lines.next().expect("one credential")).unwrap();
    assert!(lines.next().is_none());
    (line, out)
}

#[tokio::test]
async fn imported_bcrypt_password_signs_in_and_becomes_argon2() {
    use rxferrix::ops::export::{self, ImportMode, ImportOptions};
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    t.create_user("ana@example.com", Some("placeholder")).await.unwrap();
    let (_, other) = http.sign_in("ana@example.com", "placeholder").await;
    let other_refresh = token(&other, "refreshToken");

    let (mut credential, out) = exported_credential(&t).await;
    let bcrypt = bcrypt::hash("correct horse", 4).unwrap().replacen("$2b$", "$2a$", 1);
    credential["passwordHash"] = json!(bcrypt);
    let file = out.path().join("bcrypt.jsonl");
    std::fs::write(&file, format!("{credential}\n")).unwrap();
    let import = ImportOptions { mode: ImportMode::Upsert, batch_size: 10, allow_system_tables: true, format: None };
    export::import_path(t.app(), &file, Some("_credentials"), &import).await.unwrap();
    assert_eq!(exported_credential(&t).await.0["passwordHash"], bcrypt);

    let (s, b) = http.sign_in("ana@example.com", "wrong horse").await;
    assert_eq!((s, code_of(&b)), (401, "invalid_credentials"));
    assert_eq!(exported_credential(&t).await.0["passwordHash"], bcrypt, "a wrong password changes nothing");

    let (s, b) = http.sign_in("ana@example.com", "correct horse").await;
    assert_eq!(s, 200, "{b}");
    let upgraded = exported_credential(&t).await.0["passwordHash"].as_str().unwrap().to_string();
    assert!(upgraded.starts_with("$argon2id$"), "{upgraded}");
    // Same password, new hash; the user's other sessions keep working.
    assert_eq!(http.sign_in("ana@example.com", "correct horse").await.0, 200);
    assert_eq!(http.post("/api/auth/refresh", json!({ "refreshToken": other_refresh })).await.0, 200);
}

#[tokio::test]
async fn on_sign_in_runs_after_each_user_sign_in() {
    use rxferrix::auth::{SignIn, SignInMethod};
    let mailer = MemoryMailer::new();
    let seen: Arc<Mutex<Vec<SignIn>>> = Arc::default();
    let hook_seen = seen.clone();
    let config = config(&mailer).on_sign_in(move |_app, sign_in| {
        let seen = hook_seen.clone();
        async move { seen.lock().unwrap().push(sign_in) }
    });
    let t = TestApp::with_auth(config).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());

    let up = http.sign_up("ana@example.com", "correct horse").await;
    assert_eq!(http.sign_in("ana@example.com", "wrong horse").await.0, 401);
    let (s, signed_in) = http.sign_in("ana@example.com", "correct horse").await;
    assert_eq!(s, 200);
    // Neither a refresh nor a credential-less session (`sign_in_as`) is a sign-in.
    assert_eq!(
        http.post("/api/auth/refresh", json!({ "refreshToken": token(&signed_in, "refreshToken") })).await.0,
        200
    );
    let user = token(&up, "userId").parse().unwrap();
    t.app().auth().sign_in_as(t.app(), user).await.unwrap();

    let seen = seen.lock().unwrap().clone();
    let methods: Vec<_> = seen.iter().map(|s| s.method.clone()).collect();
    assert_eq!(methods, [SignInMethod::SignUp, SignInMethod::Password]);
    assert!(seen.iter().all(|s| s.user.to_string() == token(&up, "userId")));
    assert_ne!(seen[0].session, seen[1].session, "each sign-in starts its own session");
    assert_eq!(SignInMethod::OAuth("google".into()).to_string(), "oauth:google");
}

#[tokio::test]
async fn change_password_keeps_this_session_and_ends_the_others() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let here = http.sign_up("ana@example.com", "correct horse").await;
    let (_, elsewhere) = http.sign_in("ana@example.com", "correct horse").await;
    let access = token(&here, "accessToken");
    let change = |current: &str, new: &str| json!({ "currentPassword": current, "newPassword": new });

    let (s, b) =
        http.post_with("/api/auth/password/change", Some(&access), change("wrong horse", "brand new pass")).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_current_password"));
    let (s, b) = http.post_with("/api/auth/password/change", Some(&access), change("correct horse", "short")).await;
    assert_eq!((s, code_of(&b)), (400, "weak_password"));
    let (s, b) = http.post("/api/auth/password/change", change("correct horse", "brand new pass")).await;
    assert_eq!((s, code_of(&b)), (401, "unauthenticated"), "needs a session");

    let (s, b) =
        http.post_with("/api/auth/password/change", Some(&access), change("correct horse", "brand new pass")).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(http.sign_in("ana@example.com", "correct horse").await.0, 401);
    assert_eq!(http.sign_in("ana@example.com", "brand new pass").await.0, 200);
    let refresh = |v: &Value| json!({ "refreshToken": token(v, "refreshToken") });
    assert_eq!(http.post("/api/auth/refresh", refresh(&here)).await.0, 200, "this session stays");
    assert_eq!(http.post("/api/auth/refresh", refresh(&elsewhere)).await.0, 401, "the others end");
}

/// With a stolen access token and many addresses, the endpoints that confirm the current password (changing it,
/// starting a second-factor setup) are no faster a way to guess it than signing in: each account has a budget.
#[tokio::test]
async fn password_confirmations_are_limited_per_account() {
    let limits = RateLimits { credential_burst: 3, credential_per_minute: 1, ..Default::default() };
    let mailer = MemoryMailer::new();
    let auth = config(&mailer).rate_limits(Some(limits)).trust_proxy(true);
    let t = TestApp::with_auth(auth).await.unwrap();
    let app = t.app().clone();
    let http = Http::new(t.serve().await.unwrap());
    let http = &http;
    let ana = t.create_user("ana@example.com", Some("correct horse")).await.unwrap();
    let user = app.auth().sign_in_as(&app, ana).await.unwrap();
    let access = user.access_token.clone();
    let access = access.as_str();
    let attempt = |path: &'static str, ip: String, body: Value| async move {
        let res = http
            .client
            .post(format!("{}{path}", http.base))
            .header("x-forwarded-for", ip)
            .bearer_auth(access)
            .json(&body)
            .send()
            .await
            .unwrap();
        res.status().as_u16()
    };
    // Three addresses' worth of guesses (each address stays under its own limit) use up the account's budget.
    let change = json!({ "currentPassword": "a guess", "newPassword": "brand new pass" });
    let mut statuses = Vec::new();
    for ip in 1..=4 {
        for _ in 0..3 {
            statuses.push(attempt("/api/auth/password/change", format!("203.0.113.{ip}"), change.clone()).await);
        }
    }
    assert_eq!(statuses[..9], [400; 9], "{statuses:?}");
    assert_eq!(statuses[9..], [429; 3], "{statuses:?}");
    // A second-factor setup confirms the password from a budget of its own kind, per account as well.
    let setup = json!({ "password": "a guess" });
    let mut statuses = Vec::new();
    for ip in 11..=14 {
        for _ in 0..3 {
            statuses.push(attempt("/api/auth/mfa/totp/setup", format!("203.0.113.{ip}"), setup.clone()).await);
        }
    }
    assert!(statuses.contains(&429), "{statuses:?}");
    assert_eq!(statuses.iter().filter(|s| **s == 400).count(), 0, "the shared budget was already spent: {statuses:?}");
}

/// Guesses from enough addresses empty an account's sign-in budget, which would keep its owner out too. A browser
/// that signed in to the account before shows the device token it got then, and is counted on a budget of its own.
#[tokio::test]
async fn a_known_device_signs_in_while_the_account_budget_is_spent() {
    let limits = RateLimits { credential_burst: 3, credential_per_minute: 1, ..Default::default() };
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer).rate_limits(Some(limits)).trust_proxy(true)).await.unwrap();
    let app = t.app().clone();
    t.create_user("ana@example.com", Some("correct horse")).await.unwrap();
    t.create_user("bo@example.com", Some("correct horse")).await.unwrap();
    app.auth().create_admin(&app, "root@example.com", "admin password".into()).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let http = &http;
    let sign_in = |path: &'static str,
                   ip: String,
                   email: &'static str,
                   password: &'static str,
                   device: Option<String>| async move {
        let mut body = json!({ "email": email, "password": password });
        if let Some(d) = device {
            body["deviceToken"] = json!(d);
        }
        let res = http
            .client
            .post(format!("{}{path}", http.base))
            .header("x-forwarded-for", ip)
            .json(&body)
            .send()
            .await
            .unwrap();
        (res.status().as_u16(), res.json::<Value>().await.unwrap_or(Value::Null))
    };
    // The owner signs in once: the answer carries a device token (users and administrators alike).
    let (s, ana) = sign_in("/api/auth/signin", "198.51.100.1".into(), "ana@example.com", "correct horse", None).await;
    assert_eq!(s, 200, "{ana}");
    let device = token(&ana, "deviceToken");
    let (_, bo) = sign_in("/api/auth/signin", "198.51.100.2".into(), "bo@example.com", "correct horse", None).await;
    let bo_device = token(&bo, "deviceToken");
    let (s, root) =
        sign_in("/api/auth/admin/signin", "198.51.100.3".into(), "root@example.com", "admin password", None).await;
    assert_eq!(s, 200, "{root}");
    let root_device = token(&root, "deviceToken");
    // Guesses from four addresses spend both accounts' budgets.
    for ip in 1..=4 {
        for _ in 0..3 {
            sign_in("/api/auth/signin", format!("203.0.113.{ip}"), "ana@example.com", "a guess", None).await;
            sign_in("/api/auth/admin/signin", format!("203.0.113.1{ip}"), "root@example.com", "a guess", None).await;
        }
    }
    let fresh = |n: u8| format!("192.0.2.{n}");
    let (s, _) = sign_in("/api/auth/signin", fresh(1), "ana@example.com", "correct horse", None).await;
    assert_eq!(s, 429, "a browser that never signed in waits");
    let (s, _) =
        sign_in("/api/auth/signin", fresh(2), "ana@example.com", "correct horse", Some("garbage".into())).await;
    assert_eq!(s, 429, "a made-up token is no token");
    let (s, _) = sign_in("/api/auth/signin", fresh(3), "ana@example.com", "correct horse", Some(bo_device)).await;
    assert_eq!(s, 429, "another account's token is no token");
    let (s, again) =
        sign_in("/api/auth/signin", fresh(4), "ana@example.com", "correct horse", Some(device.clone())).await;
    assert_eq!(s, 200, "the owner's browser gets in: {again}");
    assert!(again["deviceToken"].is_string(), "renewed on every sign-in");
    let (s, _) = sign_in("/api/auth/admin/signin", fresh(5), "root@example.com", "admin password", None).await;
    assert_eq!(s, 429);
    let (s, _) =
        sign_in("/api/auth/admin/signin", fresh(6), "root@example.com", "admin password", Some(device.clone())).await;
    assert_eq!(s, 429, "a user's token doesn't stand for an administrator with the same address");
    let (s, b) =
        sign_in("/api/auth/admin/signin", fresh(7), "root@example.com", "admin password", Some(root_device)).await;
    assert_eq!(s, 200, "{b}");
    // A known device's budget is its own, and limited too: a stolen token is no unlimited way in.
    let mut statuses = Vec::new();
    for n in 10..20 {
        statuses
            .push(sign_in("/api/auth/signin", fresh(n), "ana@example.com", "a guess", Some(device.clone())).await.0);
    }
    assert_eq!(statuses[..2], [401; 2], "{statuses:?}");
    assert!(statuses[2..].iter().all(|s| *s == 429), "{statuses:?}");
    // A new password retires the device tokens given before it: whoever knew the old password (and collected
    // tokens, a budget each) meets the account's budget like everyone else.
    let unspent = token(&again, "deviceToken");
    let access = token(&again, "accessToken");
    app.auth().change_password(&app, &access, "correct horse".into(), "a new password".into()).await.unwrap();
    let (s, _) = sign_in("/api/auth/signin", fresh(30), "ana@example.com", "a new password", Some(unspent)).await;
    assert_eq!(s, 429, "a token from before the change is no token");
}

/// Pre-hijacking through verification: someone signs up with another person's address and keeps the password and
/// session. The address's owner clicking the verification link (sent at sign-up, or again on request) must not
/// verify that account for them: it takes the account's password, or its own session, and the link stays usable.
/// The owner takes the account over with a password reset instead, which ends the earlier holder's access.
#[tokio::test]
async fn verifying_an_address_does_not_verify_someone_elses_account() {
    let mailer = MemoryMailer::new();
    let t = TestApp::with_auth(config(&mailer)).await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let attacker = http.sign_up("victim@example.com", "attacker pass").await;
    let attacker_access = token(&attacker, "accessToken");
    let vt = email_token(&wait_for_email(&mailer, "victim@example.com", 1).await.body, "rxferrix_verify_token");

    // The owner's browser opens the link: no session of the account, no password.
    let (s, b) = http.post("/api/auth/verify-email/confirm", json!({ "token": vt })).await;
    assert_eq!((s, code_of(&b)), (400, "password_required"), "{b}");
    // Signed in as someone else is no better.
    let other = http.sign_up("other@example.com", "other pass").await;
    let (s, b) = http
        .post_with("/api/auth/verify-email/confirm", Some(&token(&other, "accessToken")), json!({ "token": vt }))
        .await;
    assert_eq!((s, code_of(&b)), (400, "password_required"), "{b}");
    let (s, b) = http.post("/api/auth/verify-email/confirm", json!({ "token": vt, "password": "a guess" })).await;
    assert_eq!((s, code_of(&b)), (401, "invalid_credentials"), "{b}");
    let (_, me) = http.call("query", "_system/auth:me", json!({}), Some(&attacker_access)).await;
    assert_eq!(me["value"]["emailVerified"], false, "still unverified");

    // The owner resets the password instead: the earlier holder's password and session end.
    http.post("/api/auth/reset/request", json!({ "email": "victim@example.com" })).await;
    let rt = email_token(&wait_for_email(&mailer, "victim@example.com", 2).await.body, "rxferrix_reset_token");
    let (s, b) = http.post("/api/auth/reset/confirm", json!({ "token": rt, "password": "owner's pass" })).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(http.sign_in("victim@example.com", "attacker pass").await.0, 401);
    let (s, _) = http.call("query", "_system/auth:me", json!({}), Some(&attacker_access)).await;
    assert_eq!(s, 401, "the earlier holder's session ended");
    // The link didn't get used up by the refused tries; the account is verified already by the reset.
    let (s, _) = http.post("/api/auth/verify-email/confirm", json!({ "token": vt, "password": "owner's pass" })).await;
    assert_eq!(s, 200);
}

/// The page that starts an OAuth sign-in passes a random `client_state` and gets it back with the tokens, so it can
/// refuse tokens it didn't ask for (a URL someone else made, to sign it into their account). Impersonation links,
/// which no page started, are marked in a way only the server can produce.
#[tokio::test]
async fn oauth_returns_the_client_state_and_impersonation_tokens_are_marked() {
    let (mock_addr, mock) = start_mock_oidc().await;
    let mailer = MemoryMailer::new();
    let auth = config(&mailer).oauth(Oidc::new("mock", format!("http://{mock_addr}"), "client-1", "secret-1"));
    let t = TestApp::with_auth(auth).await.unwrap();
    let app = t.app().clone();
    let http = Http::new(t.serve().await.unwrap());
    let profile = json!({ "sub": "u-cs", "email": "cs@example.com", "email_verified": true });
    let state = "Zm9vYmFyYmF6cXV4cXV1eGNvcmdlZ3JhdWx0";
    let landed = oauth_flow_with(
        &http,
        &mock,
        profile.clone(),
        &[("redirect_to", "http://app.test/"), ("client_state", state)],
        true,
    )
    .await;
    let f = fragment(&landed);
    assert_eq!(f["rxferrix_state"], state);
    assert!(f.contains_key("rxferrix_access_token"));
    // Without one, the fragment has none (the TS client refuses such tokens).
    let f = fragment(&oauth_flow(&http, &mock, profile, "http://app.test/", true).await);
    assert!(f.contains_key("rxferrix_access_token") && !f.contains_key("rxferrix_state"), "{f:?}");
    // A malformed one is refused at the start.
    for bad in ["short", "has spaces in it, which isn't base64url", &"x".repeat(129)] {
        let res = http
            .client
            .get(format!("{}/api/auth/oauth/mock", http.base))
            .query(&[("redirect_to", "http://app.test/"), ("client_state", bad)])
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "{bad}");
    }

    // Impersonation tokens carry `imp` and a refresh token only impersonation sessions get, also once rotated.
    let decode = |jwt: &str| -> Value {
        let payload = jwt.split('.').nth(1).unwrap();
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(payload.as_bytes()).unwrap()).unwrap()
    };
    let user = t.create_user("imp@example.com", Some("correct horse")).await.unwrap();
    let admin = app.auth().create_admin(&app, "root@example.com", "admin password".into()).await.unwrap();
    let signed_in = app.auth().sign_in_as(&app, user).await.unwrap();
    assert!(!signed_in.refresh_token.starts_with("imp.") && decode(&signed_in.access_token).get("imp").is_none());
    let minted = http
        .post_with("/api/admin/impersonate", Some(&admin_token(&http).await), json!({ "user": user.to_string() }))
        .await
        .1;
    assert!(token(&minted, "refreshToken").starts_with("imp."), "{minted}");
    assert_eq!(decode(&token(&minted, "accessToken"))["imp"], true);
    let (s, rotated) = http.post("/api/auth/refresh", json!({ "refreshToken": token(&minted, "refreshToken") })).await;
    assert_eq!(s, 200, "{rotated}");
    assert!(token(&rotated, "refreshToken").starts_with("imp."));
    assert_eq!(decode(&token(&rotated, "accessToken"))["imp"], true);
    // The client can't check a token's signature, so it trusts the marks: an ordinary session's refresh token with
    // the prefix put in front by hand must be worth nothing, or a crafted link would pass for an impersonation one
    // and carry someone's real session into another browser.
    let forged = format!("imp.{}", signed_in.refresh_token);
    let (s, refused) = http.post("/api/auth/refresh", json!({ "refreshToken": forged })).await;
    assert_eq!(s, 401, "{refused}");
    let _ = admin;
}

async fn admin_token(http: &Http) -> String {
    let (s, b) =
        http.post("/api/auth/admin/signin", json!({ "email": "root@example.com", "password": "admin password" })).await;
    assert_eq!(s, 200, "{b}");
    token(&b, "accessToken")
}
