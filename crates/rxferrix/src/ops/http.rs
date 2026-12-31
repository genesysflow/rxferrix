//! HTTP endpoints of the operations features. Every `/api/admin/*` endpoint requires an admin access token
//! (`Authorization: Bearer`, as in `crate::dashboard::http`): 401 `unauthenticated` / `invalid_token`, 403
//! `forbidden` for a user's token. Errors have the auth endpoints' shape; responses carry `Cache-Control: no-store`.
//!
//! - `GET /api/admin/backups` → `{ target, backups: BackupInfo[] }`, newest first.
//! - `POST /api/admin/backups` with `{ includeAux?, includeFiles? }` → `BackupInfo` (201), once the archive is stored.
//! - `GET /api/admin/backups/{name}` → the archive (`application/zstd`, attachment).
//! - `DELETE /api/admin/backups/{name}` → `{ deleted: true }`, or 404 `not_found`.
//! - `GET /api/admin/export/{table}?format=jsonl|csv` → the table, streamed from one consistent snapshot (secrets of
//!   system tables masked as in the dashboard). With `format=csv&spreadsheet=true`, text a spreadsheet would run as
//!   a formula gets a leading `'`.
//! - `POST /api/admin/import/{table}?mode=insert|upsert|replace&format=jsonl|csv` with a JSONL or CSV body (at most
//!   256 MiB) → `ImportReport`. App tables only.
//! - `GET /api/admin/olap` → `{ enabled: false }` or `{ enabled: true, ...OlapStatus }` (`crate::olap`);
//!   `POST /api/admin/olap/rebuild` → 202: every table is rebuilt from a snapshot in the background;
//!   `POST /api/admin/olap/query` `{ sql, params?, format? }` → an `OlapResult` (`format` json, the default), or the
//!   whole result as a CSV or Parquet download (`format` csv / parquet); the same sandbox as `ctx.olap`, audited.
//! - `GET /api/admin/replication` → `{ enabled: false }` or `{ enabled: true, ...ReplicationStatus }`
//!   (`super::replicate`); `POST /api/admin/replication/snapshot` → `SnapshotInfo` (201).
//! - `POST /api/admin/restore/point-in-time` with `{ toTs?, toTime?, generation? }` → `{ pendingRestore, restart }`:
//!   a point-in-time restore from the replication target, checked and staged like an archive.
//! - `GET /api/admin/servers` → `{ enabled: false }`, or with `--servers` `{ enabled: true, fewest, servers }`: which there
//!   are (`super::cluster`); `DELETE /api/admin/servers/{name}` has one leave, `POST /api/admin/servers/{name}/keep` has it
//!   stay after all.
//! - `GET /metrics` → Prometheus text (404 unless enabled; bearer token if configured). See [`super::metrics`].

use std::io::Write;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use subtle::ConstantTimeEq;

use super::backup::{self, BackupSpec, BackupTarget};
use super::cluster::members::{Reply as Asked, Request};
use super::export::{self, ExportFormat, ImportMode, ImportOptions};
use super::restore;
use crate::audit;
use crate::auth::{Admin, AuthFailure};
use crate::dashboard::http::AsAdmin;
use crate::id::Id;
use crate::runtime::App;

/// Largest accepted import body.
pub const MAX_IMPORT_BYTES: u64 = 256 << 20;

/// `/metrics`, which a server without the administrators' API has too.
pub fn metrics_routes() -> Router<App> {
    Router::new().route("/metrics", get(metrics))
}

/// The administrators' routes, merged into the main router by `server::router`.
pub fn routes() -> Router<App> {
    database_routes()
        .route("/api/admin/servers", get(list_servers))
        .route("/api/admin/servers/{name}", axum::routing::delete(remove_server))
        .route("/api/admin/servers/{name}/keep", post(keep_server))
        .route("/api/admin/key", get(key_standing).post(replace_key))
        .route("/api/admin/key/next", post(key_next))
        .route("/api/admin/olap", get(olap_status))
        .route("/api/admin/olap/rebuild", post(olap_rebuild))
        .route("/api/admin/olap/query", post(olap_query))
}

/// Those about one database, which an org's has too (`crate::orgs`).
pub(crate) fn database_routes() -> Router<App> {
    Router::new()
        .route("/api/admin/backups", get(list_backups).post(create_backup))
        .route("/api/admin/backups/{name}", get(download_backup).delete(delete_backup))
        .route("/api/admin/backups/{name}/restore", post(stage_backup))
        .route("/api/admin/restore", get(get_restore).post(stage_upload).delete(cancel_restore))
        .route("/api/admin/restore/restart", post(restart))
        .route("/api/admin/restore/point-in-time", post(stage_point_in_time))
        .route("/api/admin/replication", get(replication_status))
        .route("/api/admin/replication/snapshot", post(replication_snapshot))
        .route("/api/admin/export/{table}", get(export_table))
        .route("/api/admin/import/{table}", post(import_table))
}

fn no_store() -> [(header::HeaderName, &'static str); 1] {
    [(header::CACHE_CONTROL, "no-store")]
}

/// What an endpoint answers when it fails.
struct Failure(AuthFailure);

type Reply = Result<Response, Failure>;

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        self.0.into_response()
    }
}

impl From<AuthFailure> for Failure {
    fn from(f: AuthFailure) -> Self {
        Failure(f)
    }
}

impl<E: Into<crate::Error>> From<E> for Failure {
    fn from(e: E) -> Self {
        Failure(failure(e.into()))
    }
}

/// User errors are 400 with their code, anything else 500 with the full message (only admins reach these endpoints).
fn failure(e: crate::Error) -> AuthFailure {
    if let Some(u) = e.chain().find_map(|c| c.downcast_ref::<crate::UserError>()) {
        let status = match u.code.as_str() {
            "not_found" => 404,
            "restore_pending" | "no_pending_restore" => 409,
            "replication_off" | "olap_off" => 404,
            _ => 400,
        };
        return AuthFailure::new(status, &u.code, u.message.clone());
    }
    tracing::error!("admin operation failed: {e:#}");
    AuthFailure::new(500, "server_error", format!("{e:#}"))
}

fn not_found(what: impl Into<String>) -> AuthFailure {
    AuthFailure::new(404, "not_found", what)
}

// ---------------------------------------------------------------------------------------------------------------------
// /metrics
// ---------------------------------------------------------------------------------------------------------------------

async fn metrics(State(app): State<App>, headers: HeaderMap) -> Response {
    let options = &app.options().ops.metrics;
    if !options.enabled {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    if let Some(token) = options.token.as_deref().filter(|t| !t.is_empty()) {
        let given = crate::auth::http::bearer_token(&headers).unwrap_or("");
        if !bool::from(given.as_bytes().ct_eq(token.as_bytes())) {
            return (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, "Bearer")], "unauthorized").into_response();
        }
    }
    match super::metrics::render(&app).await {
        Ok(text) => (
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8"), (header::CACHE_CONTROL, "no-store")],
            text,
        )
            .into_response(),
        Err(e) => {
            tracing::error!("rendering metrics failed: {e:#}");
            (StatusCode::INTERNAL_SERVER_ERROR, "metrics failed").into_response()
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Backups
// ---------------------------------------------------------------------------------------------------------------------

/// The pending restore and whether the server can restart itself, as `GET /api/admin/backups` and
/// `GET /api/admin/restore` report them.
fn restore_state(app: &App) -> crate::Result<serde_json::Value> {
    let restart = &app.options().ops.restart;
    let mut state = json!({
        "pendingRestore": restore::pending(app.dir())?.map(restore::PendingRestore::public),
        "restart": { "available": restart.exit_code().is_some(), "exitCode": restart.exit_code() },
    });
    if app.options().elects && app.options().org.is_none() {
        // It isn't a restart: this one of several servers puts the backup in place, and goes on.
        state["restart"]["servers"] = json!(true);
    }
    Ok(state)
}

async fn list_backups(State(app): State<App>, _: AsAdmin) -> Reply {
    let target = BackupTarget::for_app(&app)?;
    let backups = target.list().await?;
    let mut body = restore_state(&app)?;
    body["target"] = json!(target.location);
    body["backups"] = json!(backups);
    body["replication"] = match app.replication() {
        Some(r) => json!(r.status(&app).await),
        None => serde_json::Value::Null,
    };
    Ok((no_store(), axum::Json(body)).into_response())
}

async fn create_backup(State(app): State<App>, _: AsAdmin, body: Bytes) -> Reply {
    let spec: BackupSpec = if body.is_empty() {
        BackupSpec::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(s) => s,
            Err(e) => return Err(AuthFailure::new(400, "invalid_request", format!("Invalid body: {e}")).into()),
        }
    };
    if spec.include_secret {
        return Err(AuthFailure::new(
            400,
            "invalid_request",
            "auth_secret.key is never included in backups made over HTTP; use the app's `backup --include-secret` command",
        ).into());
    }
    let target = BackupTarget::for_app(&app)?;
    let info = backup::create(&app, &spec, &target, false).await?;
    crate::orgs::keep::back_up(&app, &spec, &target, None).await?;
    Ok((StatusCode::CREATED, no_store(), axum::Json(info)).into_response())
}

async fn download_backup(State(app): State<App>, _: AsAdmin, Path(name): Path<String>) -> Reply {
    let target = BackupTarget::for_app(&app)?;
    let Some((checked, mut stream)) = target.open_with_meta(&name).await? else {
        return Err(not_found(format!("Backup {name} does not exist")).into());
    };
    // The archive is read through once before it is served: one written with `backup --include-secret` holds
    // auth_secret.key, which never leaves the server over HTTP. Nothing is staged on disk for it.
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(4);
    let scan = tokio::task::spawn_blocking(move || backup::holds_secret(ChannelReader { rx, chunk: Bytes::new() }));
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(crate::Error::from)?;
        // The scan stops reading once it has its answer.
        if tx.send(chunk).await.is_err() {
            break;
        }
    }
    drop(tx);
    match scan.await {
        Ok(Ok(false)) => {}
        Ok(Ok(true)) => {
            return Err(AuthFailure::new(
                403,
                "secret_in_backup",
                format!("{name} holds auth_secret.key: it can only be copied from the server's disk"),
            )
            .into());
        }
        Ok(Err(e)) => return Err(e.into()),
        Err(e) => return Err(anyhow::anyhow!("checking the archive: {e}").into()),
    }
    // The same version is served: if the archive changed meanwhile, nothing is.
    let Some(stream) = target.open_unchanged(&name, &checked).await? else {
        return Err(anyhow::anyhow!("backup {name} changed while it was being checked; try again").into());
    };
    let size = checked.size;
    let body = stream.map(|r| r.map_err(std::io::Error::other));
    let mut response = Response::new(Body::from_stream(body));
    let h = response.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/zstd"));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{name}\"")) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(response)
}

/// A blocking reader over chunks sent from async code.
struct ChannelReader {
    rx: tokio::sync::mpsc::Receiver<Bytes>,
    chunk: Bytes,
}

impl std::io::Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.chunk.is_empty() {
            match self.rx.blocking_recv() {
                Some(chunk) => self.chunk = chunk,
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.chunk.len());
        buf[..n].copy_from_slice(&self.chunk.split_to(n));
        Ok(n)
    }
}

async fn delete_backup(State(app): State<App>, _: AsAdmin, Path(name): Path<String>) -> Reply {
    let target = BackupTarget::for_app(&app)?;
    if !target.delete(&name).await? {
        return Err(not_found(format!("Backup {name} does not exist")).into());
    }
    Ok((no_store(), axum::Json(json!({ "deleted": true }))).into_response())
}

// ---------------------------------------------------------------------------------------------------------------------
// Several servers (`super::cluster`)
// ---------------------------------------------------------------------------------------------------------------------

async fn list_servers(State(app): State<App>, _: AsAdmin) -> Reply {
    let Some(leads) = app.leads().get() else {
        return Ok((no_store(), axum::Json(json!({ "enabled": false }))).into_response());
    };
    let Asked::Servers(servers) = leads.ask(&app, Request::List).await? else {
        return Err(anyhow::anyhow!("an answer to something else").into());
    };
    let fewest = super::cluster::members::FEWEST;
    Ok((no_store(), axum::Json(json!({ "enabled": true, "fewest": fewest, "servers": servers }))).into_response())
}

async fn change_servers(
    app: App,
    admin: Option<Id<Admin>>,
    action: &'static str,
    name: &str,
    request: Request,
) -> Reply {
    let Some(leads) = app.leads().get() else {
        let why = "This is the only server: there are several with `serve --servers`";
        return Err(AuthFailure::new(404, "servers_off", why).into());
    };
    match leads.ask(&app, request).await {
        Ok(Asked::Done) => {}
        Ok(Asked::Refused(why)) => return Err(AuthFailure::new(400, "server_change_refused", why).into()),
        Ok(other) => return Err(anyhow::anyhow!("an answer to something else: {other:?}").into()),
        // Asking for the same once more changes nothing.
        Err(e) => {
            tracing::warn!("a change of the servers: {e:#}");
            let why = "Another server is becoming the primary, or too few of them are there. Look at the list of \
                       servers, and try again if it doesn't show the change.";
            return Err(AuthFailure::new(503, "primary_unavailable", why).into());
        }
    }
    audit_ops(&app, admin, action, json!({ "server": name })).await;
    Ok((no_store(), axum::Json(json!({ "done": true }))).into_response())
}

/// `DELETE /api/admin/servers/{name}`: it leaves once its orgs are elsewhere, which the list shows.
async fn remove_server(State(app): State<App>, AsAdmin(admin): AsAdmin, Path(name): Path<String>) -> Reply {
    change_servers(app, admin, "server_remove", &name, Request::Remove { name: name.clone() }).await
}

async fn keep_server(State(app): State<App>, AsAdmin(admin): AsAdmin, Path(name): Path<String>) -> Reply {
    change_servers(app, admin, "server_keep", &name, Request::Keep { name: name.clone() }).await
}

// ---------------------------------------------------------------------------------------------------------------------
// The server's key (`super::key::online`)

/// `GET /api/admin/key`: which keys the servers go by, and what there is to do next. Only the keys' ids.
async fn key_standing(State(app): State<App>, _: AsAdmin) -> Reply {
    Ok((no_store(), axum::Json(super::key::online::standing(&app).await?)).into_response())
}

#[derive(Deserialize)]
struct ReplaceKey {
    #[serde(default)]
    password: String,
}

/// `POST /api/admin/key` with `{ password }`: make a new key. (The password: whoever has the old key can make themselves
/// a token.)
async fn replace_key(State(app): State<App>, AsAdmin(admin): AsAdmin, body: Bytes) -> Reply {
    let body: ReplaceKey = serde_json::from_slice(&body)
        .map_err(|e| AuthFailure::new(400, "invalid_request", format!("Invalid body: {e}")))?;
    let Some(id) = admin else { return Err(not_found("no such administrator").into()) };
    app.auth().confirm_admin(&app, id, body.password).await?;
    let keys = super::key::online::begin(&app).await?;
    tracing::warn!("an administrator replaces the server's key: {keys}");
    audit_ops(&app, admin, "key_replace", keys).await;
    key_standing(State(app), AsAdmin(admin)).await
}

/// `POST /api/admin/key/next`: do the next thing, if the servers can.
async fn key_next(State(app): State<App>, AsAdmin(admin): AsAdmin) -> Reply {
    let done = super::key::online::go_on(&app).await?;
    if let Some((action, details)) = &done {
        audit_ops(&app, admin, action, details.clone()).await;
    }
    Ok((no_store(), axum::Json(json!({ "done": done.is_some() }))).into_response())
}

// ---------------------------------------------------------------------------------------------------------------------
// Staged restores (`super::restore`)
// ---------------------------------------------------------------------------------------------------------------------

/// Largest archive accepted by `POST /api/admin/restore`.
pub const MAX_RESTORE_UPLOAD_BYTES: u64 = 64 << 30;

/// Record an operations action in the audit log (best effort: the action already happened).
pub(crate) async fn audit_ops(app: &App, admin: Option<Id<Admin>>, action: &'static str, details: serde_json::Value) {
    let rec = audit::Record::new(action).details(details);
    if let Err(e) = app.write(move |db| async move { audit::record(&db, admin, rec).await }).await {
        tracing::warn!("recording `{action}` in the audit log failed: {e:#}");
    }
}

async fn staged(app: &App, admin: Option<Id<Admin>>, archive: &std::path::Path, source: &str) -> Reply {
    let marker = restore::stage(app.dir(), archive, source, admin.map(|a| a.to_string())).await;
    staged_marker(app, admin, marker).await
}

async fn staged_marker(app: &App, admin: Option<Id<Admin>>, marker: crate::Result<restore::PendingRestore>) -> Reply {
    let marker = marker?;
    let details = json!({
        "source": marker.source,
        "ts": marker.ts,
        "secretIgnored": marker.secret_ignored,
        "pointInTime": marker.point_in_time,
    });
    audit_ops(app, admin, "restore_stage", details).await;
    let mut body = restore_state(app)?;
    body["pendingRestore"] = json!(marker.public());
    Ok((no_store(), axum::Json(body)).into_response())
}

/// `POST /api/admin/backups/{name}/restore`: stage a backup of the target.
async fn stage_backup(State(app): State<App>, AsAdmin(admin): AsAdmin, Path(name): Path<String>) -> Reply {
    backup::validate_name(&name)?;
    let target = BackupTarget::for_app(&app)?;
    let work = tempfile::Builder::new().prefix(".rxferrix-download-").tempdir_in(app.dir())?;
    let local = work.path().join(&name);
    if target.open(&name).await?.is_none() {
        return Err(not_found(format!("Backup {name} does not exist")).into());
    }
    target.download(&name, &local).await?;
    staged(&app, admin, &local, &name).await
}

/// A request's body in a temporary file (deleted when dropped) in the data directory, and its size.
async fn spooled(
    app: &App,
    prefix: &str,
    body: Body,
    max: u64,
    too_large: impl Fn() -> String,
) -> Result<(tempfile::NamedTempFile, u64), Failure> {
    let spool = tempfile::Builder::new().prefix(prefix).tempfile_in(app.dir())?;
    let mut file = tokio::fs::File::create(spool.path()).await?;
    let mut stream = body.into_data_stream();
    let mut size = 0u64;
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|e| AuthFailure::new(400, "invalid_request", format!("reading the body failed: {e}")))?;
        size += chunk.len() as u64;
        if size > max {
            return Err(AuthFailure::new(413, "too_large", too_large()).into());
        }
        tokio::io::AsyncWriteExt::write_all(&mut file, &chunk).await?;
    }
    tokio::io::AsyncWriteExt::flush(&mut file).await?;
    Ok((spool, size))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct UploadQuery {
    name: Option<String>,
}

/// Which server has an org, and which one its copy, is in the main database: with that of another time, it isn't true.
fn one_server(app: &App) -> Result<(), Failure> {
    if app.options().elects && app.org_registry().is_some() {
        let message = "The main database of several servers (--servers) with organizations can't be restored here: what \
                       it says about which server has which organization would be out of date";
        return Err(crate::UserError::new("restore_unavailable", message).into());
    }
    Ok(())
}

/// `POST /api/admin/restore?name=<file name>` with a backup archive as the body: stage it.
async fn stage_upload(
    State(app): State<App>,
    AsAdmin(admin): AsAdmin,
    q: Result<Query<UploadQuery>, axum::extract::rejection::QueryRejection>,
    body: Body,
) -> Reply {
    let name = q.ok().and_then(|Query(q)| q.name).unwrap_or_default();
    let mut source: String =
        name.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')).take(200).collect();
    if source.is_empty() {
        source = "uploaded archive".into();
    }
    one_server(&app)?;
    if restore::pending(app.dir()).ok().flatten().is_some() {
        return Err(crate::UserError::new("restore_pending", "A restore is staged already; cancel it first").into());
    }
    let too_large = || {
        format!(
            "uploaded archives are limited to {} GiB; use the app's `restore` command",
            MAX_RESTORE_UPLOAD_BYTES >> 30
        )
    };
    let (spool, size) = spooled(&app, ".rxferrix-upload-", body, MAX_RESTORE_UPLOAD_BYTES, too_large).await?;
    if size == 0 {
        return Err(AuthFailure::new(400, "invalid_request", "send the backup archive as the request body").into());
    }
    staged(&app, admin, spool.path(), &source).await
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct PointInTimeBody {
    to_ts: Option<u64>,
    /// RFC 3339, or ms since the epoch.
    to_time: Option<serde_json::Value>,
    generation: Option<String>,
}

fn replication_off() -> AuthFailure {
    let message = "Replication is off: start the server with --replicate-to <directory | s3://bucket/prefix>";
    AuthFailure::new(404, "replication_off", message)
}

/// `POST /api/admin/restore/point-in-time`: stage the state of a past commit (or time) from the replication target.
async fn stage_point_in_time(State(app): State<App>, AsAdmin(admin): AsAdmin, body: Bytes) -> Reply {
    let replicator = app.replication().cloned().ok_or_else(replication_off)?;
    let body: PointInTimeBody = if body.is_empty() {
        PointInTimeBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(e) => return Err(AuthFailure::new(400, "invalid_request", format!("Invalid body: {e}")).into()),
        }
    };
    let to_time = match &body.to_time {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Number(n)) => n.as_f64(),
        Some(serde_json::Value::String(s)) => match super::parse_time(s) {
            Ok(t) => Some(t),
            Err(e) => return Err(AuthFailure::new(400, "invalid_request", e).into()),
        },
        Some(_) => {
            return Err(AuthFailure::new(400, "invalid_request", "toTime must be an RFC 3339 string or ms").into());
        }
    };
    one_server(&app)?;
    if restore::pending(app.dir()).ok().flatten().is_some() {
        return Err(crate::UserError::new("restore_pending", "A restore is staged already; cancel it first").into());
    }
    // The newest commits first, so "the newest point" includes them (best effort: the target may be down).
    if let Err(e) = replicator.flush(&app).await {
        tracing::warn!("replication: shipping before a point-in-time restore failed: {e:#}");
    }
    let point = super::replicate::PointInTime { to_ts: body.to_ts, to_time, generation: body.generation };
    let marker =
        restore::stage_point_in_time(app.dir(), replicator.target(), &point, admin.map(|a| a.to_string())).await;
    staged_marker(&app, admin, marker).await
}

/// The status of an optional feature: `{ enabled: false }`, or `enabled: true` with its own fields.
fn status_of(status: Option<serde_json::Value>) -> Response {
    let enabled = status.is_some();
    let mut body = status.unwrap_or_else(|| json!({}));
    body["enabled"] = json!(enabled);
    (no_store(), axum::Json(body)).into_response()
}

/// `GET /api/admin/replication`.
async fn replication_status(State(app): State<App>, _: AsAdmin) -> Reply {
    let status = match app.replication() {
        Some(r) => Some(json!(r.status(&app).await)),
        None => None,
    };
    Ok(status_of(status))
}

async fn olap_status(State(app): State<App>, _: AsAdmin) -> Reply {
    let status = match app.olap() {
        Some(o) => Some(json!(o.status(&app).await)),
        None => None,
    };
    Ok(status_of(status))
}

fn olap_off() -> AuthFailure {
    AuthFailure::new(404, "olap_off", "Analytics are off: start the server with --olap")
}

/// `POST /api/admin/olap/rebuild`: rebuild the analytics copy from a snapshot, in the background (202).
async fn olap_rebuild(State(app): State<App>, AsAdmin(admin): AsAdmin) -> Reply {
    let olap = app.olap().cloned().ok_or_else(olap_off)?;
    olap.request_rebuild("an administrator asked for it");
    audit_ops(&app, admin, "olap_rebuild", json!({})).await;
    Ok((StatusCode::ACCEPTED, no_store(), axum::Json(json!({ "rebuilding": true }))).into_response())
}

#[derive(Deserialize)]
struct OlapQueryBody {
    sql: String,
    #[serde(default)]
    params: Vec<serde_json::Value>,
    #[serde(default)]
    format: Option<String>,
}

/// `POST /api/admin/olap/query`: one SELECT over the analytics copy, as JSON or as a CSV / Parquet download.
async fn olap_query(State(app): State<App>, AsAdmin(admin): AsAdmin, body: Bytes) -> Reply {
    use crate::olap::{OlapExportFormat, OlapValue};
    let olap = app.olap().cloned().ok_or_else(olap_off)?;
    let req: OlapQueryBody = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return Err(
                AuthFailure::new(400, "invalid_request", format!("Expected {{ sql, params?, format? }}: {e}")).into()
            );
        }
    };
    let params: Vec<OlapValue> = req.params.into_iter().map(OlapValue::from_json).collect();
    let logged: String = req.sql.chars().take(2000).collect();
    let format = match req.format.as_deref().unwrap_or("json") {
        "json" => None,
        "csv" => Some(OlapExportFormat::Csv),
        "parquet" => Some(OlapExportFormat::Parquet),
        other => {
            return Err(AuthFailure::new(
                400,
                "invalid_request",
                format!("Unknown format `{other}` (json, csv or parquet)"),
            )
            .into());
        }
    };
    let Some(format) = format else {
        let result = olap.admin_query(&req.sql, params).await?;
        audit_ops(&app, admin, "olap_query", json!({ "sql": logged, "rows": result.rows.len() })).await;
        return Ok((no_store(), axum::Json(result)).into_response());
    };
    // Written to a temporary file next to the data (deleted once sent), then streamed.
    let file = tempfile::Builder::new()
        .prefix(".olap-export-")
        .suffix(&format!(".{}", format.extension()))
        .tempfile_in(app.dir())?;
    let export = olap.export(&req.sql, params, format, file.path()).await?;
    audit_ops(&app, admin, "olap_export", json!({ "sql": logged, "rows": export.rows, "format": format.extension() }))
        .await;
    let reader = tokio::fs::File::open(file.path()).await?;
    let size = reader.metadata().await?.len();
    let stream = futures::stream::unfold((reader, file, false), |(mut reader, file, done)| async move {
        use tokio::io::AsyncReadExt;
        if done {
            return None;
        }
        let mut buf = vec![0u8; 64 << 10];
        match reader.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<_, std::io::Error>(Bytes::from(buf)), (reader, file, false)))
            }
            Err(e) => Some((Err(e), (reader, file, true))),
        }
    });
    let mut response = Response::new(Body::from_stream(stream));
    let h = response.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(format.content_type()));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"query.{}\"", format.extension())) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    h.insert("x-rxferrix-rows", HeaderValue::from(export.rows));
    h.insert("x-rxferrix-as-of-ts", HeaderValue::from(export.as_of_ts));
    Ok(response)
}

/// `POST /api/admin/replication/snapshot`: take a snapshot of the current generation now.
async fn replication_snapshot(State(app): State<App>, AsAdmin(admin): AsAdmin) -> Reply {
    let replicator = app.replication().cloned().ok_or_else(replication_off)?;
    let snapshot = replicator.snapshot_now(&app).await?;
    audit_ops(&app, admin, "replication_snapshot", json!({ "name": snapshot.name, "ts": snapshot.ts })).await;
    Ok((StatusCode::CREATED, no_store(), axum::Json(snapshot)).into_response())
}

/// `GET /api/admin/restore`: `{ pendingRestore, restart }`.
async fn get_restore(State(app): State<App>, _: AsAdmin) -> Reply {
    Ok((no_store(), axum::Json(restore_state(&app)?)).into_response())
}

/// `DELETE /api/admin/restore`: cancel the pending restore.
async fn cancel_restore(State(app): State<App>, AsAdmin(admin): AsAdmin) -> Reply {
    let before = restore::pending(app.dir())?;
    if !restore::cancel(app.dir())? {
        return Err(not_found("No restore is staged").into());
    }
    audit_ops(&app, admin, "restore_cancel", json!({ "source": before.map(|p| p.source) })).await;
    Ok((no_store(), axum::Json(json!({ "canceled": true }))).into_response())
}

/// `POST /api/admin/restore/restart`: shut down gracefully and exit with `--restart-exit-code`, so the supervisor
/// starts the server again and the staged restore is applied.
async fn restart(State(app): State<App>, AsAdmin(admin): AsAdmin) -> Reply {
    let handle = app.options().ops.restart.clone();
    let Some(code) = handle.exit_code() else {
        let message = "This server can't restart itself (start it with --restart-exit-code under systemd or Docker); \
                       restart it by hand to apply the restore";
        return Err(AuthFailure::new(400, "restart_unavailable", message).into());
    };
    match restore::pending(app.dir())? {
        None => return Err(crate::UserError::new("no_pending_restore", "No restore is staged").into()),
        Some(p) if p.error.is_some() => {
            return Err(
                AuthFailure::new(400, "invalid_backup", "The staged restore can't be applied; cancel it").into()
            );
        }
        Some(_) => {}
    }
    handle.check()?;
    audit_ops(&app, admin, "restore_restart", json!({ "exitCode": code })).await;
    tracing::warn!("restart requested by an administrator to apply the staged restore; exiting with code {code}");
    // Answer first; the shutdown lets open requests finish.
    let response =
        (StatusCode::ACCEPTED, no_store(), axum::Json(json!({ "restarting": true, "exitCode": code }))).into_response();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        handle.request();
    });
    Ok(response)
}

// ---------------------------------------------------------------------------------------------------------------------
// Export and import
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct ExportQuery {
    format: Option<ExportFormat>,
    /// CSV only: for opening in a spreadsheet (`export::defuse_formulas`).
    spreadsheet: bool,
}

/// A `Write` that sends 64 KiB chunks into a channel (from a blocking task to a streamed response body).
struct ChannelWriter {
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    buf: Vec<u8>,
}

impl Write for ChannelWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(data);
        if self.buf.len() >= 64 * 1024 {
            self.flush()?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            let chunk = Bytes::from(std::mem::take(&mut self.buf));
            self.tx.blocking_send(Ok(chunk)).map_err(|_| std::io::Error::other("client went away"))?;
        }
        Ok(())
    }
}

async fn export_table(
    State(app): State<App>,
    _: AsAdmin,
    Path(table): Path<String>,
    q: Result<Query<ExportQuery>, axum::extract::rejection::QueryRejection>,
) -> Reply {
    let Ok(Query(q)) = q else {
        let message = "format must be jsonl or csv, and spreadsheet true or false";
        return Err(AuthFailure::new(400, "invalid_request", message).into());
    };
    let format = q.format.unwrap_or_default();
    let spreadsheet = q.spreadsheet;
    if spreadsheet && format != ExportFormat::Csv {
        return Err(AuthFailure::new(400, "invalid_request", "spreadsheet applies to format=csv").into());
    }
    let Ok(info) = app.db().catalog().table(&table).cloned() else {
        return Err(not_found(format!("Table `{table}` does not exist")).into());
    };
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    let dir = app.dir().to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut out = ChannelWriter { tx: tx.clone(), buf: Vec::new() };
        let name = info.name.clone();
        let system = crate::dashboard::secrets::is_system_table(&info.name);
        let rewrite = move |doc: serde_json::Value| {
            let doc = if system { crate::dashboard::secrets::mask(&name, doc) } else { doc };
            if spreadsheet { export::defuse_formulas(doc) } else { doc }
        };
        let transform: Option<&dyn Fn(serde_json::Value) -> serde_json::Value> =
            if system || spreadsheet { Some(&rewrite) } else { None };
        let result = export::ReadTxn::open(&dir)
            .and_then(|txn| export::write_table(txn.conn(), info.number, format, transform, &mut out))
            .and_then(|_| Ok(out.flush()?));
        if let Err(e) = result {
            tracing::warn!("export of `{}` failed: {e:#}", info.name);
            let _ = tx.blocking_send(Err(std::io::Error::other(format!("{e:#}"))));
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
    let mut response = Response::new(Body::from_stream(stream));
    let h = response.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(format.content_type()));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    // A name of its own for the spreadsheet variant: importing it as the table's CSV would write its `'`s back.
    let variant = if spreadsheet { ".sheet" } else { "" };
    let file = format!("{table}{variant}.{}", format.extension());
    let safe: String = file.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')).collect();
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{safe}\"")) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(response)
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ImportQuery {
    mode: Option<ImportMode>,
    format: Option<ExportFormat>,
}

async fn import_table(
    State(app): State<App>,
    _: AsAdmin,
    Path(table): Path<String>,
    q: Result<Query<ImportQuery>, axum::extract::rejection::QueryRejection>,
    body: Body,
) -> Reply {
    let Ok(Query(q)) = q else {
        return Err(AuthFailure::new(
            400,
            "invalid_request",
            "mode must be insert, upsert or replace; format jsonl or csv",
        )
        .into());
    };
    if table.starts_with('_') {
        return Err(AuthFailure::new(
            400,
            "read_only_table",
            format!("`{table}` is a system table; it can't be imported"),
        )
        .into());
    }
    if app.db().catalog().table(&table).is_err() {
        return Err(not_found(format!("Table `{table}` does not exist")).into());
    }
    // Spool the body to a file (the import reads it twice: validation, then writes).
    let too_large = || format!("imports over HTTP are limited to {} MiB", MAX_IMPORT_BYTES >> 20);
    let (spool, _) = spooled(&app, ".rxferrix-import-", body, MAX_IMPORT_BYTES, too_large).await?;
    let format = q.format.unwrap_or_default();
    let options = ImportOptions { mode: q.mode.unwrap_or_default(), format: Some(format), ..Default::default() };
    let mut report = export::ImportReport::default();
    let result =
        export::import_file(&app, &table, spool.path(), None, &export::IdRemap::default(), &options, &mut report).await;
    report.tables.push(result.map_err(|e| AuthFailure::new(400, "import_failed", format!("{e:#}")))?);
    Ok((no_store(), axum::Json(report)).into_response())
}
