//! The dashboard backend over real HTTP and WebSockets: admin gating of the `_system/dashboard:*` functions and the
//! `/api/admin/*` endpoints, untyped CRUD with schema validation, live `documents` pages, secret masking, running
//! functions as a user, the logs history and SSE tail, user and session management, and stats.

use std::net::SocketAddr;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rxferrix::FunctionRef;
use rxferrix::auth::AuthConfig;
use rxferrix::testing::TestApp;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

mod app {
    use rxferrix::log;
    use rxferrix::prelude::*;

    #[table(name = "dash_items")]
    #[index(by_category = [category, rank])]
    pub struct DashItem {
        pub title: String,
        pub category: String,
        pub rank: i64,
        pub note: Option<String>,
    }

    #[mutation]
    pub async fn add_item(ctx: &MutationCtx, title: String, category: String, rank: i64) -> Result<Id<DashItem>> {
        ctx.db.insert(DashItem { title, category, rank, note: None }).await
    }

    #[query]
    pub async fn all_items(ctx: &QueryCtx) -> Result<Vec<Doc<DashItem>>> {
        ctx.db.query::<DashItem>().collect().await
    }

    /// `all_items` after `ms` of blocking work: a commit can land while it runs.
    #[query]
    pub async fn slow_items(ctx: &QueryCtx, ms: u32) -> Result<Vec<Doc<DashItem>>> {
        std::thread::sleep(std::time::Duration::from_millis(ms.into()));
        ctx.db.query::<DashItem>().collect().await
    }

    /// Adds an item through a nested mutation: a trace of two executions.
    #[action]
    pub async fn add_traced(ctx: &ActionCtx, title: String) -> Result<Id<DashItem>> {
        let id = ctx.run_mutation::<add_item>((title, "traced".to_string(), 0)).await?;
        log::step("notify", async {}).await;
        Ok(id)
    }

    /// Internal, so only reachable from the dashboard's runner (or other functions).
    #[internal_mutation]
    pub async fn whoami_logged(ctx: &MutationCtx, greeting: String) -> Result<String> {
        let me = ctx.auth.require_user()?;
        log::info!(user = %me, "{greeting}");
        Ok(me.to_string())
    }
}

const D: &str = "_system/dashboard";

fn path(name: &str) -> String {
    format!("{D}:{name}")
}

struct Http {
    client: reqwest::Client,
    base: String,
}

impl Http {
    fn new(addr: SocketAddr) -> Http {
        Http { client: reqwest::Client::new(), base: format!("http://{addr}") }
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> (u16, Value) {
        let mut req = self.client.post(format!("{}{path}", self.base)).json(&body);
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str, token: Option<&str>) -> (u16, Value) {
        let mut req = self.client.get(format!("{}{path}", self.base));
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    }

    async fn call(&self, kind: &str, path: &str, args: Value, token: Option<&str>) -> (u16, Value) {
        self.post(&format!("/api/{kind}"), token, json!({ "path": path, "args": args })).await
    }

    /// Call a function that must succeed; returns its value.
    async fn ok(&self, kind: &str, path: &str, args: Value, token: &str) -> Value {
        let (s, b) = self.call(kind, path, args, Some(token)).await;
        assert_eq!(s, 200, "{path}: {b}");
        b["value"].clone()
    }
}

fn code_of(v: &Value) -> &str {
    v["errorData"]["code"].as_str().unwrap_or("")
}

/// An app with password auth, an admin and a user; returns (app, http, admin token, user token, user id).
async fn setup() -> (TestApp, Http, String, String, String) {
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let http = Http::new(t.serve().await.unwrap());
    app.auth().create_admin(&app, "admin@example.com", "admin password".into()).await.unwrap();
    let (s, admin) = http
        .post("/api/auth/admin/signin", None, json!({ "email": "admin@example.com", "password": "admin password" }))
        .await;
    assert_eq!(s, 200, "{admin}");
    let (s, user) =
        http.post("/api/auth/signup", None, json!({ "email": "user@example.com", "password": "user password" })).await;
    assert_eq!(s, 200, "{user}");
    let admin_token = admin["accessToken"].as_str().unwrap().to_string();
    let user_token = user["accessToken"].as_str().unwrap().to_string();
    let user_id = user["userId"].as_str().unwrap().to_string();
    (t, http, admin_token, user_token, user_id)
}

fn page(table: &str) -> Value {
    json!({ "table": table, "paginationOpts": { "numItems": 50, "cursor": null } })
}

// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn system_functions_and_admin_endpoints_are_admin_only() {
    let (t, http, admin, user, user_id) = setup().await;
    let calls = [
        ("query", "tables", json!({})),
        ("query", "migrations", json!({})),
        ("query", "documents", page("dash_items")),
        ("query", "document", json!({ "id": user_id })),
        ("query", "functions", json!({})),
        ("query", "users", json!({ "paginationOpts": { "numItems": 10, "cursor": null } })),
        ("query", "user_sessions", json!({ "user": user_id })),
        ("query", "me", json!({})),
        ("query", "my_sessions", json!({})),
        ("mutation", "insert_document", json!({ "table": "dash_items", "document": {} })),
        ("mutation", "patch_document", json!({ "id": user_id, "patch": {} })),
        ("mutation", "replace_document", json!({ "id": user_id, "document": {} })),
        ("mutation", "delete_documents", json!({ "ids": [user_id] })),
        ("mutation", "revoke_session", json!({ "session": user_id })),
        ("mutation", "delete_user", json!({ "user": user_id })),
        ("action", "run_function", json!({ "path": app::all_items::path() })),
    ];
    for (kind, name, args) in &calls {
        let (s, b) = http.call(kind, &path(name), args.clone(), None).await;
        assert_eq!((s, code_of(&b)), (400, "unauthenticated"), "anonymous {name}: {b}");
        let (s, b) = http.call(kind, &path(name), args.clone(), Some(&user)).await;
        assert_eq!((s, code_of(&b)), (400, "forbidden"), "user {name}: {b}");
    }
    // The user still exists: nothing above ran.
    let me = http.ok("query", &path("me"), json!({}), &admin).await;
    assert_eq!(me["email"], "admin@example.com");
    for name in ["tables", "functions"] {
        http.ok("query", &path(name), json!({}), &admin).await;
    }

    for endpoint in [
        "/api/admin/logs",
        "/api/admin/stats",
        "/api/admin/stats/large-documents",
        "/api/admin/stats/table-documents",
        "/api/admin/logs/stream",
        "/api/admin/reruns?ts=1",
    ] {
        let (s, b) = http.get(endpoint, None).await;
        assert_eq!((s, code_of(&b)), (401, "unauthenticated"), "{endpoint}");
        let (s, b) = http.get(endpoint, Some(&user)).await;
        assert_eq!((s, code_of(&b)), (403, "forbidden"), "{endpoint}");
        let (s, b) = http.get(endpoint, Some("not.a.token")).await;
        assert_eq!((s, code_of(&b)), (401, "invalid_token"), "{endpoint}");
    }
    t.app().logs().flush().await.unwrap();
    let (s, b) = http.get("/api/admin/stats", Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let o = &b["overview"];
    assert!(o["ts"].as_u64().unwrap() > 0 && o["documents"].as_u64().unwrap() >= 3, "{o}");
    assert_eq!(o["files"][0]["name"], "data.db");
    assert!(o["files"][0]["bytes"].as_u64().unwrap() > 0);
    assert!(b["functions"].as_array().unwrap().iter().any(|f| f["path"] == path("tables")));
}

/// The sizes of each table's documents, and the largest documents, for finding what makes a database large.
#[tokio::test]
async fn large_documents_are_listed() {
    let (_t, http, admin, _, _) = setup().await;
    let insert = path("insert_document");
    let mut ids = Vec::new();
    for (title, len) in [("small", 10), ("big", 100_000), ("medium", 5_000), ("bigger", 200_000)] {
        let doc = json!({ "title": title, "category": "x".repeat(len), "rank": 1 });
        ids.push(http.ok("mutation", &insert, json!({ "table": "dash_items", "document": doc }), &admin).await);
    }
    let large = |limit: u32| {
        let http = &http;
        let admin = admin.clone();
        async move {
            let (s, b) = http.get(&format!("/api/admin/stats/large-documents?limit={limit}"), Some(&admin)).await;
            assert_eq!(s, 200, "{b}");
            b
        }
    };
    // Over 64 KiB only, largest first; `count` is all of them.
    let b = large(1).await;
    assert_eq!((&b["warnBytes"], &b["count"]), (&json!(65536), &json!(2)), "{b}");
    let largest = b["largest"].as_array().unwrap();
    assert_eq!(largest.len(), 1, "{b}");
    assert_eq!((&largest[0]["table"], &largest[0]["id"]), (&json!("dash_items"), &ids[3]), "{b}");
    assert!(largest[0]["bytes"].as_u64().unwrap() > 200_000);
    let b = large(20).await;
    let listed: Vec<_> = b["largest"].as_array().unwrap().iter().map(|d| d["id"].clone()).collect();
    assert_eq!(listed, [ids[3].clone(), ids[1].clone()], "{b}");

    // The audit log keeps no copy of an inserted document, and only the size and digest of a large changed field: none
    // of its entries is large.
    let patch = json!({ "id": ids[1], "patch": { "category": "y".repeat(100_000) } });
    http.ok("mutation", &path("patch_document"), patch, &admin).await;
    assert_eq!(large(20).await["count"], 2);
    let args = json!({ "target": ids[1], "paginationOpts": { "numItems": 10, "cursor": null } });
    let entries = http.ok("query", "_system/audit:list", args, &admin).await;
    let [patched, inserted] = &entries["page"].as_array().unwrap()[..] else { panic!("{entries}") };
    assert_eq!((&inserted["before"], &inserted["after"]), (&Value::Null, &Value::Null), "{inserted}");
    let (old, new) = (&patched["before"]["category"]["$omitted"], &patched["after"]["category"]["$omitted"]);
    assert_eq!((&old["bytes"], &new["bytes"]), (&json!(100_000), &json!(100_000)), "{patched}");
    assert_ne!(old["sha256"], new["sha256"]);
    let (s, b) = http.get("/api/admin/stats/large-documents?limit=x", Some(&admin)).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_request"), "{b}");
}

#[tokio::test]
async fn untyped_crud_validates_against_the_schema() {
    let (t, http, admin, _, _) = setup().await;
    let insert = path("insert_document");
    let ins =
        |doc: Value| http.call("mutation", &insert, json!({ "table": "dash_items", "document": doc }), Some(&admin));

    let (s, b) = ins(json!({ "title": "one", "category": "a", "rank": 1 })).await;
    assert_eq!(s, 200, "{b}");
    let id = b["value"].as_str().unwrap().to_string();
    // System fields from an editor are ignored on insert.
    let (s, b) =
        ins(json!({ "_id": "x", "_creationTime": 1, "title": "two", "category": "a", "rank": 2, "note": "n" })).await;
    assert_eq!(s, 200, "{b}");
    let id2 = b["value"].as_str().unwrap().to_string();

    // Schema validation: wrong type, missing field, unknown table, non-object.
    let (s, b) = ins(json!({ "title": 5, "category": "a", "rank": 1 })).await;
    assert_eq!((s, code_of(&b)), (400, "invalid_document"), "{b}");
    assert!(b["errorMessage"].as_str().unwrap().contains("does not match table `dash_items`"), "{b}");
    let (_, b) = ins(json!({ "title": "x", "category": "a" })).await;
    assert!(b["errorMessage"].as_str().unwrap().contains("missing field `rank`"), "{b}");
    let (_, b) =
        http.call("mutation", &path("insert_document"), json!({ "table": "nope", "document": {} }), Some(&admin)).await;
    assert_eq!(code_of(&b), "invalid_document", "{b}");
    let (_, b) = ins(json!([1])).await;
    assert_eq!(code_of(&b), "invalid_document");

    // Read back through the untyped and the typed API.
    let doc = http.ok("query", &path("document"), json!({ "id": id }), &admin).await;
    assert_eq!(doc["table"], "dash_items");
    assert_eq!(doc["document"]["title"], "one");
    assert_eq!(doc["document"]["_id"], id.as_str());

    // Patch: merged, validated.
    http.ok("mutation", &path("patch_document"), json!({ "id": id, "patch": { "rank": 10, "note": "hi" } }), &admin)
        .await;
    let (_, b) = http
        .call("mutation", &path("patch_document"), json!({ "id": id, "patch": { "rank": "ten" } }), Some(&admin))
        .await;
    assert_eq!(code_of(&b), "invalid_document");
    assert!(b["errorMessage"].as_str().unwrap().contains("patched document"), "{b}");
    let (_, b) = http
        .call("mutation", &path("patch_document"), json!({ "id": id, "patch": { "title": null } }), Some(&admin))
        .await;
    assert_eq!(code_of(&b), "invalid_document", "nulling a required field: {b}");

    // Replace: the editor's whole document, system fields included; `_id` must match.
    let mut edited = http.ok("query", &path("document"), json!({ "id": id }), &admin).await["document"].clone();
    edited["title"] = json!("one (edited)");
    edited["category"] = json!("b");
    http.ok("mutation", &path("replace_document"), json!({ "id": id, "document": edited.clone() }), &admin).await;
    edited["_id"] = json!(id2);
    let (_, b) =
        http.call("mutation", &path("replace_document"), json!({ "id": id, "document": edited }), Some(&admin)).await;
    assert_eq!(code_of(&b), "invalid_document");

    let items = http.ok("query", &app::all_items::path(), json!({}), &admin).await;
    let one = items.as_array().unwrap().iter().find(|d| d["_id"] == id.as_str()).unwrap();
    assert_eq!(
        (&one["title"], &one["category"], &one["rank"], &one["note"]),
        (&json!("one (edited)"), &json!("b"), &json!(10), &json!("hi"))
    );

    // Index filters and order in `documents`.
    let res = http
        .ok(
            "query",
            &path("documents"),
            json!({ "table": "dash_items", "index": "by_category", "filters": [{ "field": "category", "op": "eq", "value": "a" }],
                    "order": "desc", "paginationOpts": { "numItems": 10, "cursor": null } }),
            &admin,
        )
        .await;
    let titles: Vec<_> = res["page"].as_array().unwrap().iter().map(|d| d["title"].clone()).collect();
    assert_eq!(titles, vec![json!("two")]);
    let (_, b) = http
        .call("query", &path("documents"), json!({ "table": "dash_items", "index": "by_category",
            "filters": [{ "field": "rank", "op": "eq", "value": 1 }], "paginationOpts": { "numItems": 10, "cursor": null } }), Some(&admin))
        .await;
    assert_eq!(code_of(&b), "invalid_query", "filters must follow the index fields: {b}");
    let (_, b) = http.call("query", &path("documents"), page("nope"), Some(&admin)).await;
    assert_eq!(code_of(&b), "unknown_table");

    // Delete (atomically, several at once).
    let n = http.ok("mutation", &path("delete_documents"), json!({ "ids": [id, id2] }), &admin).await;
    assert_eq!(n, 2);
    assert_eq!(http.ok("query", &path("document"), json!({ "id": id }), &admin).await, Value::Null);
    let (_, b) = http.call("mutation", &path("delete_documents"), json!({ "ids": [id] }), Some(&admin)).await;
    assert_eq!(code_of(&b), "not_found");
    let (_, b) = http.call("query", &path("document"), json!({ "id": "nonsense" }), Some(&admin)).await;
    assert_eq!(code_of(&b), "invalid_id");

    assert_eq!(t.app().db().verify_indexes().await.unwrap(), Vec::<String>::new(), "untyped writes maintain indexes");
}

struct Ws {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Ws {
    async fn connect(addr: SocketAddr, token: &str) -> Ws {
        let (stream, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/sync")).await.unwrap();
        let mut ws = Ws { stream };
        ws.send(json!({ "type": "Connect", "sessionId": "dash", "connectionCount": 0, "lastCloseReason": null })).await;
        ws.send(json!({ "type": "Authenticate", "baseVersion": 0, "token": token })).await;
        ws.recv_type("Transition").await;
        ws
    }

    async fn send(&mut self, v: Value) {
        self.stream.send(Message::text(v.to_string())).await.unwrap();
    }

    async fn recv(&mut self) -> Value {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(10), self.stream.next())
                .await
                .expect("timeout")
                .unwrap()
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
        assert_eq!(v["type"], ty, "{v}");
        v
    }

    /// The next value of query 0.
    async fn next_value(&mut self) -> Value {
        loop {
            let t = self.recv_type("Transition").await;
            if let Some(m) = t["modifications"].as_array().unwrap().iter().find(|m| m["queryId"] == 0) {
                assert_eq!(m["type"], "QueryUpdated", "{m}");
                return m["value"].clone();
            }
        }
    }

    /// No update for query 0 within `ms` (other messages are fine).
    async fn quiet(&mut self, ms: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
        while let Ok(Some(Ok(Message::Text(text)))) = tokio::time::timeout_at(deadline, self.stream.next()).await {
            let v: Value = serde_json::from_str(text.as_str()).unwrap();
            let touched = v["modifications"].as_array().is_some_and(|m| m.iter().any(|m| m["queryId"] == 0));
            assert!(!touched, "unexpected update {v}");
        }
    }
}

#[tokio::test]
async fn documents_subscription_is_live() {
    let (t, http, admin, _, _) = setup().await;
    let addr: SocketAddr = http.base.trim_start_matches("http://").parse().unwrap();
    let mut ws = Ws::connect(addr, &admin).await;
    ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": path("documents"), "args": {
            "table": "dash_items", "index": "by_category", "filters": [{ "field": "category", "op": "eq", "value": "live" }],
            "paginationOpts": { "numItems": 10, "cursor": null } } }
    ] }))
    .await;
    let first = ws.next_value().await;
    assert_eq!(first["page"], json!([]));

    // A typed mutation (from an anonymous client) shows up in the admin's untyped page.
    let (s, b) = http
        .call("mutation", &app::add_item::path(), json!({ "title": "x", "category": "live", "rank": 1 }), None)
        .await;
    assert_eq!(s, 200, "{b}");
    let v = ws.next_value().await;
    assert_eq!(v["page"][0]["title"], "x");
    assert_eq!(v["page"][0]["_id"], b["value"]);

    // Writes outside the read range (another category) don't rerun it.
    http.call("mutation", &app::add_item::path(), json!({ "title": "y", "category": "other", "rank": 1 }), None).await;
    ws.quiet(300).await;

    // A dashboard write updates it too.
    let id = b["value"].as_str().unwrap();
    http.ok("mutation", &path("patch_document"), json!({ "id": id, "patch": { "title": "x2" } }), &admin).await;
    assert_eq!(ws.next_value().await["page"][0]["title"], "x2");

    // Subscriptions are counted for the overview.
    let (_, stats) = http.get("/api/admin/stats", Some(&admin)).await;
    assert!(stats["overview"]["sockets"].as_u64().unwrap() >= 1);
    assert!(stats["overview"]["subscriptions"].as_u64().unwrap() >= 1);
    drop(t);
}

/// What the dashboard keeps subscribed on every page does not rerun on writes: with the document counts, each write
/// would count every table again. The counts come from an endpoint.
#[tokio::test]
async fn the_table_and_migration_lists_without_counts_do_not_rerun_on_writes() {
    let (_t, http, admin, _, _) = setup().await;
    let addr: SocketAddr = http.base.trim_start_matches("http://").parse().unwrap();
    let counts = async || {
        let (s, b) = http.get("/api/admin/stats/table-documents", Some(&admin)).await;
        assert_eq!(s, 200, "{b}");
        b["documents"].clone()
    };
    let subscribe = async |udf: &str, args: Value| {
        let mut ws = Ws::connect(addr, &admin).await;
        ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
            { "type": "Add", "queryId": 0, "udfPath": udf, "args": args }
        ] }))
        .await;
        let first = ws.next_value().await;
        (ws, first)
    };
    let item =
        |tables: &Value| tables.as_array().unwrap().iter().find(|t| t["name"] == "dash_items").expect("listed").clone();

    let (mut tables, first) = subscribe(&path("tables"), json!({ "counts": false })).await;
    assert_eq!(item(&first)["documents"], Value::Null);
    let (mut migrations, first) = subscribe(&path("migrations"), json!({})).await;
    let first = first.as_array().unwrap().clone();
    assert!(!first.is_empty() && first.iter().all(|m| m.get("documents").is_none()), "{first:?}");
    // With the counts, which these return, both are live.
    let (mut counted, first) = subscribe(&path("tables"), json!({})).await;
    assert_eq!(item(&first)["documents"], 0);
    let slow = |list: &Value| list.as_array().unwrap().iter().find(|m| m["name"] == "slow").expect("listed").clone();
    let (mut counted_migrations, first) = subscribe("_system/migrations:list", json!({})).await;
    assert_eq!(slow(&first)["documents"], 0);

    let before = counts().await;
    assert_eq!((&before["dash_items"], &before["_users"], &before["_admins"]), (&json!(0), &json!(1), &json!(1)));
    let new = json!({ "title": "x", "category": "c", "rank": 1 });
    let (s, b) = http.call("mutation", &app::add_item::path(), new, None).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(item(&counted.next_value().await)["documents"], 1);
    assert_eq!(counts().await["dash_items"], 1);
    // A table with a migration.
    let (s, b) = http.call("mutation", &crate::migrations::m::add_slow::path(), json!({}), None).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(slow(&counted_migrations.next_value().await)["documents"], 1);
    tables.quiet(300).await;
    migrations.quiet(300).await;
}

/// A committed mutation's log entry carries its commit ts, under which the subscription reruns it caused are listed.
#[tokio::test]
async fn a_commit_lists_the_reruns_it_caused() {
    let (t, http, admin, _, _) = setup().await;
    let addr: SocketAddr = http.base.trim_start_matches("http://").parse().unwrap();
    let mut ws = Ws::connect(addr, &admin).await;
    ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::all_items::path(), "args": {} }
    ] }))
    .await;
    assert_eq!(ws.next_value().await, json!([]));

    let (s, b) =
        http.call("mutation", &app::add_item::path(), json!({ "title": "x", "category": "c", "rank": 1 }), None).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(ws.next_value().await.as_array().unwrap().len(), 1);
    t.app().logs().flush().await.unwrap();
    let (_, logs) = http.get(&format!("/api/admin/logs?path={}", app::add_item::path()), Some(&admin)).await;
    let ts = logs["entries"][0]["commitTs"].as_u64().expect("a commit ts");

    // The rerun is recorded once its run is done, which the update above follows.
    let (s, b) = http.get(&format!("/api/admin/reruns?ts={ts}"), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!((b["ts"].as_u64(), b["total"].as_u64(), b["partial"].as_bool()), (Some(ts), Some(1), Some(false)));
    let r = &b["reruns"][0];
    assert_eq!(r["path"], app::all_items::path());
    assert_eq!(r["args"], "{}");
    assert_eq!(r["index"], "dash_items.by_creation_time", "{r}");
    assert_eq!(
        (r["subscribers"].as_u64(), r["changed"].as_bool(), r["failed"].as_bool()),
        (Some(1), Some(true), Some(false))
    );
    assert_eq!(r["runs"], 1);
    let us = |k: &str| r[k].as_u64().unwrap();
    assert!(us("queuedUs") <= us("startedUs") && us("startedUs") <= us("finishedUs"), "{r}");
    assert_eq!(b["history"], json!([{ "path": app::all_items::path(), "args": "{}", "reruns": 1, "changed": 1 }]));

    // A mutation that wrote nothing has no commit ts; a commit nothing read caused no reruns.
    let (_, logs) = http.get("/api/admin/logs?limit=500", Some(&admin)).await;
    let reads = logs["entries"].as_array().unwrap().iter().find(|e| e["kind"] == "query").unwrap().clone();
    assert!(reads.get("commitTs").is_none_or(Value::is_null), "{reads}");
    let (_, b) = http.get(&format!("/api/admin/reruns?ts={}", ts + 1000), Some(&admin)).await;
    assert_eq!((b["total"].as_u64(), b["reruns"].as_array().map(Vec::len)), (Some(0), Some(0)));
    let (s, _) = http.get("/api/admin/reruns", Some(&admin)).await;
    assert_eq!(s, 400);
    drop(t);
}

/// A commit that lands while a query's first run is going on (before the manager knows what it reads) is credited
/// with the rerun it causes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_during_a_first_run_is_credited() {
    let (t, http, admin, _, _) = setup().await;
    let addr: SocketAddr = http.base.trim_start_matches("http://").parse().unwrap();
    let mut ws = Ws::connect(addr, &admin).await;
    ws.send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::slow_items::path(), "args": { "ms": 400 } }
    ] }))
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (s, b) =
        http.call("mutation", &app::add_item::path(), json!({ "title": "x", "category": "c", "rank": 1 }), None).await;
    assert_eq!(s, 200, "{b}");
    // The first result may be the run from before the commit; the rerun brings the item.
    loop {
        if ws.next_value().await.as_array().is_some_and(|items| items.len() == 1) {
            break;
        }
    }
    t.app().logs().flush().await.unwrap();
    let (_, logs) = http.get(&format!("/api/admin/logs?path={}", app::add_item::path()), Some(&admin)).await;
    let ts = logs["entries"][0]["commitTs"].as_u64().expect("a commit ts");
    let (_, b) = http.get(&format!("/api/admin/reruns?ts={ts}"), Some(&admin)).await;
    assert_eq!(b["total"], 1, "{b}");
    assert_eq!(
        (b["reruns"][0]["path"].as_str(), b["reruns"][0]["changed"].as_bool()),
        (Some(&*app::slow_items::path()), Some(true))
    );
    drop(t);
}

#[tokio::test]
async fn secrets_are_masked_and_system_tables_protected() {
    let (_t, http, admin, user, user_id) = setup().await;
    // A refresh creates a `_used_refresh_tokens` row.
    let (s, signin) =
        http.post("/api/auth/signin", None, json!({ "email": "user@example.com", "password": "user password" })).await;
    assert_eq!(s, 200);
    let (s, _) = http.post("/api/auth/refresh", None, json!({ "refreshToken": signin["refreshToken"] })).await;
    assert_eq!(s, 200);

    let tables = http.ok("query", &path("tables"), json!({}), &admin).await;
    let find = |name: &str| tables.as_array().unwrap().iter().find(|t| t["name"] == name).unwrap().clone();
    assert_eq!(find("_credentials")["secretFields"], json!(["passwordHash"]));
    assert_eq!(find("_sessions")["access"], "readOnly");
    assert_eq!(find("_users")["access"], "limited");
    assert_eq!(find("dash_items")["access"], "readWrite");
    assert_eq!(find("_users")["documents"], 1);
    let first_system = tables.as_array().unwrap().iter().position(|t| t["system"] == true).unwrap();
    assert!(tables.as_array().unwrap()[first_system..].iter().all(|t| t["system"] == true), "app tables come first");
    let session_indexes = find("_sessions")["indexes"].clone();
    let by_hash = session_indexes.as_array().unwrap().iter().find(|i| i["name"] == "by_refresh_token_hash").unwrap();
    assert_eq!(by_hash["usable"], false);
    // The analytics copy's columns, from the Rust types; tables with secrets are not in it.
    let columns: Vec<(String, String)> = find("dash_items")["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["name"].as_str().unwrap().into(), c["sqlType"].as_str().unwrap().into()))
        .collect();
    assert_eq!(
        &columns[..4],
        &[
            ("_id".into(), "VARCHAR".into()),
            ("_creationTime".into(), "DOUBLE".into()),
            ("_created".into(), "TIMESTAMP".into()),
            ("_ts".into(), "BIGINT".into())
        ]
    );
    assert!(columns.contains(&("rank".into(), "BIGINT".into())), "{columns:?}");
    assert_eq!(
        (find("dash_items")["analytics"].clone(), find("_users")["analytics"].clone()),
        (json!(true), json!(true))
    );
    assert_eq!(
        (find("_credentials")["analytics"].clone(), find("_credentials")["columns"].clone()),
        (json!(false), json!([]))
    );

    for (table, fields) in [
        ("_credentials", vec!["passwordHash"]),
        ("_admins", vec!["passwordHash"]),
        ("_sessions", vec!["refreshTokenHash"]),
        ("_used_refresh_tokens", vec!["tokenHash"]),
    ] {
        let (s, raw) = http.call("query", &path("documents"), page(table), Some(&admin)).await;
        assert_eq!(s, 200, "{raw}");
        let docs = raw["value"]["page"].as_array().unwrap();
        assert!(!docs.is_empty(), "{table}");
        for d in docs {
            for f in &fields {
                assert_eq!(d[f], "••••", "{table}.{f}");
            }
        }
        let text = raw.to_string();
        assert!(!text.contains("argon2"), "{table} leaked a password hash");
        // One document by id is masked too.
        let doc = http.ok("query", &path("document"), json!({ "id": docs[0]["_id"] }), &admin).await;
        assert_eq!(doc["document"][fields[0]], "••••");
    }
    // Hash indexes can't be used to probe hashes.
    let (_, b) = http
        .call("query", &path("documents"), json!({ "table": "_sessions", "index": "by_refresh_token_hash",
            "filters": [{ "field": "refreshTokenHash", "op": "gt", "value": "8" }], "paginationOpts": { "numItems": 5, "cursor": null } }), Some(&admin))
        .await;
    assert_eq!(code_of(&b), "index_not_allowed", "{b}");

    // System tables are read-only, except the profile fields of `_users`.
    let cred = http.ok("query", &path("documents"), page("_credentials"), &admin).await["page"][0]["_id"].clone();
    for (kind, name, args) in [
        (
            "insert_document",
            "insert",
            json!({ "table": "_credentials", "document": { "user": user_id, "passwordHash": "x" } }),
        ),
        ("patch_document", "update", json!({ "id": cred, "patch": { "passwordHash": "x" } })),
        ("replace_document", "replace", json!({ "id": cred, "document": { "user": user_id, "passwordHash": "x" } })),
        ("delete_documents", "delete", json!({ "ids": [cred] })),
        ("delete_documents", "delete", json!({ "ids": [user_id] })),
        ("insert_document", "insert", json!({ "table": "_users", "document": { "emailVerified": true } })),
    ] {
        let (_, b) = http.call("mutation", &path(kind), args, Some(&admin)).await;
        assert_eq!(code_of(&b), "read_only_table", "{kind} {name}: {b}");
    }
    http.ok(
        "mutation",
        &path("patch_document"),
        json!({ "id": user_id, "patch": { "name": "Ada", "emailVerified": true } }),
        &admin,
    )
    .await;
    let (_, b) = http
        .call(
            "mutation",
            &path("patch_document"),
            json!({ "id": user_id, "patch": { "email": "evil@example.com" } }),
            Some(&admin),
        )
        .await;
    assert_eq!(code_of(&b), "read_only_field", "{b}");
    // A full-document save from the editor works when only editable fields changed.
    let mut doc = http.ok("query", &path("document"), json!({ "id": user_id }), &admin).await["document"].clone();
    doc["name"] = json!("Ada L.");
    http.ok("mutation", &path("replace_document"), json!({ "id": user_id, "document": doc.clone() }), &admin).await;
    doc["email"] = json!("other@example.com");
    let (_, b) =
        http.call("mutation", &path("replace_document"), json!({ "id": user_id, "document": doc }), Some(&admin)).await;
    assert_eq!(code_of(&b), "read_only_field");
    let (_, b) = http
        .call(
            "mutation",
            &path("patch_document"),
            json!({ "id": user_id, "patch": { "image": "javascript:alert(1)" } }),
            Some(&admin),
        )
        .await;
    assert_eq!(code_of(&b), "invalid_image");
    let me = http.ok("query", "_system/auth:me", json!({}), &user).await;
    assert_eq!(
        (&me["name"], &me["email"], &me["emailVerified"]),
        (&json!("Ada L."), &json!("user@example.com"), &json!(true))
    );
}

#[tokio::test]
async fn run_function_as_admin_or_as_a_user() {
    let (t, http, admin, _, user_id) = setup().await;
    let run_path = path("run_function");
    let run = |args: Value| http.ok("action", &run_path, args, &admin);

    // A public mutation as the admin.
    let r = run(json!({ "path": app::add_item::path(), "args": { "title": "r", "category": "c", "rank": 1 } })).await;
    assert_eq!((&r["success"], &r["kind"]), (&json!(true), &json!("mutation")), "{r}");
    assert!(r["value"].is_string() && r["ts"].as_u64().unwrap() > 0 && r["durationMs"].as_f64().unwrap() >= 0.0);
    assert!(r["identity"].as_str().unwrap().starts_with("admin:"));

    // An internal function as a user: identity, log lines and result.
    let r =
        run(json!({ "path": app::whoami_logged::path(), "args": { "greeting": "hello" }, "asUser": user_id })).await;
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(r["value"], user_id.as_str());
    assert_eq!(r["identity"], format!("user:{user_id}"));
    assert!(r["logLines"][0].as_str().unwrap().starts_with("[INFO] hello"), "{r}");
    // A system function as the user.
    let r = run(json!({ "path": "_system/auth:me", "asUser": user_id })).await;
    assert_eq!(r["value"]["email"], "user@example.com");

    // Failures are results, not errors: the same internal function as the admin is unauthenticated.
    let r = run(json!({ "path": app::whoami_logged::path(), "args": { "greeting": "x" } })).await;
    assert_eq!((&r["success"], &r["error"]["code"]), (&json!(false), &json!("unauthenticated")), "{r}");
    let r = run(json!({ "path": app::add_item::path(), "args": { "title": 1 } })).await;
    assert!(r["error"]["message"].as_str().unwrap().contains("Invalid args"), "{r}");

    // Bad requests are errors.
    let (_, b) = http.call("action", &path("run_function"), json!({ "path": "nope:nothing" }), Some(&admin)).await;
    assert_eq!(code_of(&b), "not_found");
    let (_, b) = http
        .call(
            "action",
            &path("run_function"),
            json!({ "path": app::all_items::path(), "asUser": "garbage" }),
            Some(&admin),
        )
        .await;
    assert_eq!(code_of(&b), "invalid_id");
    let (_, b) = http
        .call(
            "action",
            &path("run_function"),
            json!({ "path": app::all_items::path(), "asUser": "00000000000000000000000000" }),
            Some(&admin),
        )
        .await;
    assert_eq!(code_of(&b), "not_found", "{b}");

    // The internal function's execution is in the log, attributed to the user.
    t.app().logs().flush().await.unwrap();
    let (s, logs) = http
        .get(
            &format!("/api/admin/logs?pathPrefix={}&identity=user:{user_id}", app::whoami_logged::path()),
            Some(&admin),
        )
        .await;
    assert_eq!(s, 200, "{logs}");
    assert_eq!(logs["entries"].as_array().unwrap().len(), 1, "{logs}");
}

#[tokio::test]
async fn background_work_can_be_left_out() {
    let (t, http, admin, _, _) = setup().await;
    let path = app::add_item::path();
    let now = rxferrix::db::wall_clock_ms() as i64;
    for identity in [Some("user:u1"), None, Some("scheduler"), Some("scheduler")] {
        t.app().logs().record(rxferrix::LogEntry {
            id: 0,
            timestamp: now,
            path: path.to_string(),
            kind: rxferrix::FunctionKind::Mutation,
            identity: identity.map(Into::into),
            duration_us: 10,
            outcome: rxferrix::LogOutcome::Success,
            error: None,
            log_lines: Vec::new(),
            args: "{}".into(),
            args_truncated: false,
            trace: Default::default(),
        });
    }
    t.app().logs().flush().await.unwrap();

    let identities =
        |b: &Value| b["entries"].as_array().unwrap().iter().map(|e| e["identity"].clone()).collect::<Vec<_>>();
    let (s, b) = http.get(&format!("/api/admin/logs?path={path}&excludeBackground=true"), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(identities(&b), vec![json!(null), json!("user:u1")], "anonymous clients are kept");
    let (_, b) = http.get(&format!("/api/admin/logs?path={path}"), Some(&admin)).await;
    assert_eq!(identities(&b).len(), 4);

    let calls =
        |b: &Value| b["functions"].as_array().unwrap().iter().find(|f| f["path"] == path).unwrap()["calls"].clone();
    let (_, b) = http.get("/api/admin/stats?excludeBackground=true", Some(&admin)).await;
    assert_eq!(calls(&b), 2);
    let (_, b) = http.get("/api/admin/stats", Some(&admin)).await;
    assert_eq!(calls(&b), 4);

    let series = format!("/api/admin/stats/timeseries?path={path}&bucket=1h&since={}", now - 1000);
    let (s, b) = http.get(&format!("{series}&excludeBackground=true"), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(b["points"][0]["calls"], 2);
    let (_, b) = http.get(&series, Some(&admin)).await;
    assert_eq!(b["points"][0]["calls"], 4);
}

/// `topLevel` leaves nested calls out of the log; `/api/admin/logs/trace/{id}` reads a whole trace.
#[tokio::test]
async fn traces_of_nested_calls() {
    let (t, http, admin, _, _) = setup().await;
    let (s, b) = http.call("action", &app::add_traced::path(), json!({ "title": "t" }), None).await;
    assert_eq!(s, 200, "{b}");
    t.app().logs().flush().await.unwrap();
    let (s, b) = http.get("/api/admin/logs?topLevel=true&excludeSystem=true", Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let entries = b["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "the nested mutation is left out: {b}");
    let root = &entries[0];
    assert_eq!(root["path"], app::add_traced::path());
    assert_eq!(root["steps"].as_array().unwrap().len(), 2, "{root}");
    assert_eq!(
        (root["steps"][0]["kind"].as_str(), root["steps"][1]["name"].as_str()),
        (Some("mutation"), Some("notify"))
    );
    let span = root["spanId"].as_u64().unwrap();
    assert_eq!(root["traceId"].as_u64(), Some(span));

    let (_, b) = http.get("/api/admin/logs?excludeSystem=true", Some(&admin)).await;
    assert_eq!(b["entries"].as_array().unwrap().len(), 2, "both without topLevel: {b}");

    let (s, b) = http.get(&format!("/api/admin/logs/trace/{span}"), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let paths: Vec<_> =
        b["entries"].as_array().unwrap().iter().map(|e| e["path"].as_str().unwrap().to_string()).collect();
    assert_eq!(paths, vec![app::add_item::path(), app::add_traced::path()], "oldest first: the nested call ends first");
    assert_eq!(b["entries"][0]["parentId"].as_u64(), Some(span));
    assert!(b["entries"][0]["waitUs"].is_u64() && b["entries"][0]["commitUs"].is_u64(), "{b}");

    // A function the dashboard's runner ran is a top-level call (not hidden under the runner, a system function).
    let r = http.ok("action", &path("run_function"), json!({ "path": app::all_items::path() }), &admin).await;
    assert_eq!(r["success"], true, "{r}");
    t.app().logs().flush().await.unwrap();
    let logs_of = |top: bool| format!("/api/admin/logs?topLevel={top}&path={}", app::all_items::path());
    let (_, b) = http.get(&logs_of(false), Some(&admin)).await;
    let ran = b["entries"].as_array().unwrap();
    assert_eq!(ran.len(), 1, "{b}");
    assert!(ran[0].get("parentId").is_none() && ran[0].get("traceId").is_none(), "{b}");
    let (_, b) = http.get(&logs_of(true), Some(&admin)).await;
    assert_eq!(b["entries"].as_array().unwrap().len(), 1, "listed as a top-level call: {b}");

    let (s, _) = http.get(&format!("/api/admin/logs/trace/{span}"), None).await;
    assert_eq!(s, 401);
    let (s, b) = http.get("/api/admin/logs/trace/abc", Some(&admin)).await;
    assert_eq!((s, b["errorData"]["code"].as_str()), (400, Some("invalid_request")), "{b}");
    let (s, b) = http.get("/api/admin/logs/trace/12345", Some(&admin)).await;
    assert_eq!((s, b["entries"].as_array().map(Vec::len)), (200, Some(0)));
}

#[tokio::test]
async fn logs_history_and_live_tail() {
    let (t, http, admin, _, _) = setup().await;
    for i in 0..3 {
        http.call(
            "mutation",
            &app::add_item::path(),
            json!({ "title": format!("l{i}"), "category": "logs", "rank": i }),
            None,
        )
        .await;
    }
    http.call("mutation", &app::add_item::path(), json!({ "title": 1 }), None).await;
    t.app().logs().flush().await.unwrap();

    let (s, b) = http.get(&format!("/api/admin/logs?pathPrefix={}&limit=2", app::add_item::path()), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let entries = b["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[0]["id"].as_i64() > entries[1]["id"].as_i64(), "newest first");
    let (_, b) = http.get("/api/admin/logs?outcome=userError&kind=mutation", Some(&admin)).await;
    assert!(b["entries"].as_array().unwrap().iter().all(|e| e["outcome"] == "userError" && e["kind"] == "mutation"));
    assert!(!b["entries"].as_array().unwrap().is_empty());
    let (_, b) = http.get("/api/admin/logs?excludeSystem=true&limit=1000", Some(&admin)).await;
    assert!(b["entries"].as_array().unwrap().iter().all(|e| !e["path"].as_str().unwrap().starts_with("_system")));
    let (s, _) = http.get("/api/admin/logs?limit=lots", Some(&admin)).await;
    assert_eq!(s, 400);

    // Live tail over SSE with the bearer token.
    let res = http
        .client
        .get(format!("{}/api/admin/logs/stream?excludeSystem=true&pathPrefix={}", http.base, app::add_item::path()))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.headers()["content-type"].to_str().unwrap().starts_with("text/event-stream"));
    let mut body = res;
    let mut buf = String::new();
    let mut next_event = async || -> (String, String) {
        loop {
            if let Some(end) = buf.find("\n\n") {
                let raw: String = buf.drain(..end + 2).collect();
                let mut event = String::new();
                let mut data = String::new();
                for line in raw.lines() {
                    if let Some(e) = line.strip_prefix("event: ") {
                        event = e.to_string();
                    } else if let Some(d) = line.strip_prefix("data: ") {
                        data.push_str(d);
                    }
                }
                if !event.is_empty() {
                    return (event, data);
                }
                continue;
            }
            let chunk = tokio::time::timeout(Duration::from_secs(10), body.chunk())
                .await
                .expect("sse timeout")
                .unwrap()
                .unwrap();
            buf.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    };
    assert_eq!(next_event().await.0, "ready");
    // Not matching the filter: skipped. Matching: delivered with its id.
    http.call("query", &app::all_items::path(), json!({}), None).await;
    http.call("mutation", &app::add_item::path(), json!({ "title": "tail", "category": "logs", "rank": 9 }), None)
        .await;
    let (event, data) = next_event().await;
    assert_eq!(event, "log");
    let entry: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(entry["path"], app::add_item::path());
    assert!(entry["args"].as_str().unwrap().contains("tail"));
    assert!(entry["id"].as_i64().unwrap() > 0);
}

#[tokio::test]
async fn the_execution_log_can_be_cleared() {
    let (t, http, admin, user, _) = setup().await;
    let clear = async |query: &str, token: Option<&str>| -> (u16, Value) {
        let mut req = http.client.delete(format!("{}/api/admin/logs{query}", http.base));
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap())
    };
    let (add, list) = (app::add_item::path(), app::all_items::path());
    for i in 0..3 {
        http.call("mutation", &add, json!({ "title": format!("c{i}"), "category": "logs", "rank": i }), None).await;
        http.call("query", &list, json!({}), None).await;
    }
    let paths = async || -> Vec<String> {
        t.app().logs().flush().await.unwrap();
        let (_, b) = http.get("/api/admin/logs?excludeSystem=true&limit=1000", Some(&admin)).await;
        assert_eq!(b["clearing"], false);
        b["entries"].as_array().unwrap().iter().map(|e| e["path"].as_str().unwrap().to_string()).collect()
    };

    // Refused, and nothing is deleted: not an admin, or a parameter that would not narrow what is deleted.
    let (s, b) = clear("", None).await;
    assert_eq!((s, code_of(&b)), (401, "unauthenticated"));
    let (s, b) = clear("", Some(&user)).await;
    assert_eq!((s, code_of(&b)), (403, "forbidden"));
    for query in ["?path=", "?pathPrefix=x", "?outcome=success"] {
        let (s, b) = clear(query, Some(&admin)).await;
        assert_eq!((s, code_of(&b)), (400, "invalid_request"), "{query}: {b}");
    }
    assert_eq!(paths().await.len(), 6);

    // One function, then all of them: the stats go with the entries, the data stays.
    let (s, b) = clear(&format!("?path={add}"), Some(&admin)).await;
    assert_eq!((s, &b["deleted"]), (200, &json!(3)), "{b}");
    assert_eq!(paths().await, vec![list.clone(); 3]);
    let (s, b) = clear("", Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    assert!(b["deleted"].as_u64().unwrap() >= 3, "{b}");
    assert!(paths().await.is_empty());
    let (_, b) = http.get("/api/admin/stats", Some(&admin)).await;
    assert!(!b["functions"].as_array().unwrap().iter().any(|f| f["path"] == add || f["path"] == list), "{b}");
    let (_, b) = http.call("query", &list, json!({}), None).await;
    assert_eq!(b["value"].as_array().unwrap().len(), 3, "{b}");
    assert_eq!(paths().await, [list]);

    // Who cleared what stays in the audit log.
    let args = json!({ "action": "logs_clear", "paginationOpts": { "numItems": 10, "cursor": null } });
    let audit = http.ok("query", "_system/audit:list", args, &admin).await;
    let entries = audit["page"].as_array().unwrap();
    assert_eq!(entries.len(), 2, "{audit}");
    assert_eq!(entries[0]["details"]["path"], Value::Null);
    assert_eq!(entries[1]["details"], json!({ "path": add, "deleted": 3 }));
    assert_eq!(entries[1]["adminEmail"], "admin@example.com");
}

#[tokio::test]
async fn users_sessions_revoke_and_delete() {
    let (t, http, admin, user_token, user_id) = setup().await;
    let (_, second) =
        http.post("/api/auth/signin", None, json!({ "email": "user@example.com", "password": "user password" })).await;

    let users =
        http.ok("query", &path("users"), json!({ "paginationOpts": { "numItems": 10, "cursor": null } }), &admin).await;
    let u = &users["page"][0];
    assert_eq!(
        (&u["_id"], &u["email"], &u["hasPassword"], &u["sessions"]),
        (&json!(user_id), &json!("user@example.com"), &json!(true), &json!(2))
    );
    assert_eq!(u["providers"], json!([]));
    let found = http
        .ok(
            "query",
            &path("users"),
            json!({ "search": "USER@", "paginationOpts": { "numItems": 10, "cursor": null } }),
            &admin,
        )
        .await;
    assert_eq!(found["page"].as_array().unwrap().len(), 1);
    let none = http
        .ok(
            "query",
            &path("users"),
            json!({ "search": "zzz", "paginationOpts": { "numItems": 10, "cursor": null } }),
            &admin,
        )
        .await;
    assert_eq!(none["page"], json!([]));

    let sessions = http.ok("query", &path("user_sessions"), json!({ "user": user_id }), &admin).await;
    let sessions = sessions.as_array().unwrap();
    assert_eq!(sessions.len(), 2);
    assert!(sessions.iter().all(|s| s.get("refreshTokenHash").is_none() && s["expired"] == false));

    // Revoke the second session: its refresh token stops working; the first still works.
    // The most recently used session is the second sign-in's.
    let sid = sessions[0]["_id"].clone();
    http.ok("mutation", &path("revoke_session"), json!({ "session": sid }), &admin).await;
    let (_, b) = http.call("mutation", &path("revoke_session"), json!({ "session": sid }), Some(&admin)).await;
    assert_eq!(code_of(&b), "not_found");
    let remaining = http.ok("query", &path("user_sessions"), json!({ "user": user_id }), &admin).await;
    assert_eq!(remaining.as_array().unwrap().len(), 1);
    let statuses = [
        http.call("query", "_system/auth:me", json!({}), Some(&user_token)).await.0,
        http.call("query", "_system/auth:me", json!({}), Some(second["accessToken"].as_str().unwrap())).await.0,
    ];
    assert_eq!(
        statuses.iter().filter(|s| **s == 401).count(),
        1,
        "exactly the revoked session is refused: {statuses:?}"
    );

    // Delete the user with everything that belongs to them.
    let deleted = http.ok("mutation", &path("delete_user"), json!({ "user": user_id }), &admin).await;
    assert_eq!((&deleted["sessions"], &deleted["credentials"]), (&json!(1), &json!(1)), "{deleted}");
    let (s, _) =
        http.post("/api/auth/signin", None, json!({ "email": "user@example.com", "password": "user password" })).await;
    assert_eq!(s, 401);
    let users =
        http.ok("query", &path("users"), json!({ "paginationOpts": { "numItems": 10, "cursor": null } }), &admin).await;
    assert_eq!(users["page"], json!([]));
    for table in ["_credentials", "_used_refresh_tokens"] {
        assert_eq!(http.ok("query", &path("documents"), page(table), &admin).await["page"], json!([]), "{table}");
    }
    let sessions = http.ok("query", &path("documents"), page("_sessions"), &admin).await;
    assert!(sessions["page"].as_array().unwrap().iter().all(|s| s["user"].is_null()), "only admin sessions remain");
    assert_eq!(t.app().db().verify_indexes().await.unwrap(), Vec::<String>::new());
}

#[tokio::test]
async fn admin_lists_and_revokes_own_sessions() {
    let (_t, http, first, _user, _) = setup().await;
    let (s, second) = http
        .post("/api/auth/admin/signin", None, json!({ "email": "admin@example.com", "password": "admin password" }))
        .await;
    assert_eq!(s, 200, "{second}");
    let second = second["accessToken"].as_str().unwrap().to_string();

    // Both tokens see the same two sessions (the user's is not among them), each with its own marked current.
    let current_of = |list: &Value| {
        let list = list.as_array().unwrap();
        assert_eq!(list.len(), 2, "{list:?}");
        assert!(list.iter().all(|s| s.get("refreshTokenHash").is_none() && s["expired"] == false));
        let current: Vec<_> = list.iter().filter(|s| s["current"] == true).map(|s| s["_id"].clone()).collect();
        assert_eq!(current.len(), 1, "{list:?}");
        current[0].clone()
    };
    let mine = current_of(&http.ok("query", &path("my_sessions"), json!({}), &first).await);
    let theirs = current_of(&http.ok("query", &path("my_sessions"), json!({}), &second).await);
    assert_ne!(mine, theirs);

    // Revoking the other session signs it out; the list keeps only the caller's.
    http.ok("mutation", &path("revoke_session"), json!({ "session": theirs }), &first).await;
    let left = http.ok("query", &path("my_sessions"), json!({}), &first).await;
    assert_eq!(
        left.as_array().unwrap().iter().map(|s| (&s["_id"], &s["current"])).collect::<Vec<_>>(),
        [(&mine, &json!(true))]
    );
    let (s, b) = http.call("query", &path("my_sessions"), json!({}), Some(&second)).await;
    assert_eq!(s, 401, "{b}");
}

#[tokio::test]
async fn stats_timeseries_and_overview_counters() {
    let (t, http, admin, user, _) = setup().await;
    for i in 0..4 {
        http.call(
            "mutation",
            &app::add_item::path(),
            json!({ "title": format!("ts{i}"), "category": "ts", "rank": i }),
            None,
        )
        .await;
    }
    http.call("mutation", &app::add_item::path(), json!({ "title": 1 }), None).await; // a user error
    t.app().logs().flush().await.unwrap();

    let endpoint = format!("/api/admin/stats/timeseries?path={}&bucket=1m", app::add_item::path());
    let (s, b) = http.get(&endpoint, None).await;
    assert_eq!((s, code_of(&b)), (401, "unauthenticated"));
    let (s, b) = http.get(&endpoint, Some(&user)).await;
    assert_eq!((s, code_of(&b)), (403, "forbidden"));

    let (s, b) = http.get(&endpoint, Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!((b["path"].as_str(), b["bucket"].as_i64()), (Some(app::add_item::path().as_str()), Some(60_000)));
    assert_eq!(b["since"].as_i64().unwrap() % 60_000, 0, "aligned to the bucket");
    let points = b["points"].as_array().unwrap();
    let calls: u64 = points.iter().map(|p| p["calls"].as_u64().unwrap()).sum();
    let errors: u64 = points.iter().map(|p| p["errors"].as_u64().unwrap()).sum();
    assert_eq!((calls, errors), (5, 1), "{b}");
    let p = &points[0];
    assert!(p["t"].as_i64().unwrap() >= b["since"].as_i64().unwrap());
    assert!(p["p95Us"].as_u64().unwrap() >= p["p50Us"].as_u64().unwrap() && p["maxUs"].as_u64() >= p["p95Us"].as_u64());

    // Without a path: every app function; system functions (the admin's own calls) are left out.
    http.ok("query", &path("tables"), json!({}), &admin).await;
    t.app().logs().flush().await.unwrap();
    let (s, b) = http.get("/api/admin/stats/timeseries?bucket=3600000", Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let calls: u64 = b["points"].as_array().unwrap().iter().map(|p| p["calls"].as_u64().unwrap()).sum();
    assert_eq!(calls, 5, "{b}");
    // An unknown function has no points.
    let (_, b) = http.get("/api/admin/stats/timeseries?path=nope:nothing", Some(&admin)).await;
    assert_eq!(b["points"], json!([]));

    for bad in ["bucket=0", "bucket=5x", "bucket=1s&since=0", "since=10&until=5", "since=abc"] {
        let (s, b) = http.get(&format!("/api/admin/stats/timeseries?{bad}"), Some(&admin)).await;
        assert_eq!((s, code_of(&b)), (400, "invalid_request"), "{bad}: {b}");
    }

    // The overview's live counters.
    let (s, b) = http.get("/api/admin/stats", Some(&admin)).await;
    assert_eq!(s, 200);
    let o = &b["overview"];
    for field in ["commitsPerSecond", "queueDepth", "runningJobs", "subscriptionRounds", "queryReruns"] {
        assert!(o[field].is_number(), "{field}: {o}");
    }
    assert!(o["commitsPerSecond"].as_f64().unwrap() > 0.0, "{o}");
    assert_eq!(o["metricsEnabled"], false);
}
