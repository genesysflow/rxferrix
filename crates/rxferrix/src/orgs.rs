//! A database per organization, for an app whose customers each have their own data ([`crate::RxFerrix::orgs`]).
//!
//! ```ignore
//! /// In the main database: who may use an org. Runs for every connection, and again when what it read changes.
//! #[query]
//! pub async fn can_open(ctx: &QueryCtx, org: String) -> Result<bool> {
//!     let Some(user) = ctx.auth.user_id() else { return Ok(false) };
//!     Ok(ctx.db.query::<Member>().by(Member::by_org_user, (org, user)).first().await?.is_some())
//! }
//!
//! #[mutation]
//! pub async fn create_org(ctx: &MutationCtx, SignedIn(user): SignedIn, name: String) -> Result<()> {
//!     ctx.orgs.create(&name).await?;                       // the database is made when it is first used
//!     ctx.db.insert(Member { org: name, user }).await?;
//!     Ok(())
//! }
//!
//! /// In the org's database: only its own documents are there, so nothing has to be filtered by org.
//! #[query(org)]
//! pub async fn tasks(ctx: &QueryCtx) -> Result<Vec<Doc<Task>>> { .. }
//!
//! RxFerrix::new().orgs(OrgsConfig::new::<can_open>())
//! ```
//!
//! **Two kinds of database.** The *main* one has the accounts, sessions and settings, and whatever the app keeps about
//! its orgs (members, plans); it also lists the orgs (`_orgs`). Each org has a database of its own, in
//! `<dir>/orgs/<name>`, with its documents, files, scheduled jobs and execution log. All of them have the binary's
//! tables; a function runs in the main database, or, marked `org` (`#[query(org)]`), in the org's it was called on.
//!
//! **Clients** use an org through `<server>/api/orgs/<name>`: an ordinary server URL for the client libraries. Its
//! `/api/auth/*` is the main database's, and so are the access tokens. Administrators find each org's data, jobs, logs
//! and backups in the dashboard, at `/_/orgs/<name>`.
//!
//! **Opened when used, closed when idle.** A request opens the org's database if it isn't open (~15 ms). After
//! [`OrgsConfig::idle`] without a request, socket or running action it is closed, and what it would do next by itself
//! (a scheduled job, a cron) is noted in `_orgs`, so that it is opened again in time.
//!
//! **One [`App`] per directory.** An org's [`Slot`] has a lock that opening and closing hold for writing, in a task of
//! their own (a client that goes away doesn't cancel them). A request first counts itself in (`leases`), then waits for
//! the lock: an org is only closed while nobody is counted, and whoever comes during the closing finds it closed and
//! opens it again.

mod balance;
mod check;
mod failover;
pub(crate) mod keep;
mod mirror;
pub(crate) mod moving;
pub mod proxy;
pub mod servers;
pub(crate) mod standby;

pub use balance::Balance;
pub use failover::Failover;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use serde_json::Value;
use tokio::sync::{Notify, OwnedRwLockWriteGuard, OwnedSemaphorePermit, RwLock, Semaphore};
use tower::ServiceExt as _;

use crate::auth::AuthFailure;
pub(crate) use check::Checked;
pub(crate) use mirror::welcome;

use crate::db::query::MutationDb;
use crate::guard::Origin;
use crate::ops::follow::Role;
use crate::ops::replicate::ReplicationOptions;
use crate::prelude::*;
use crate::runtime::{App, Identity, QueryOutcome, WeakApp};
use crate::storage::StorageBackend;
use crate::sync::protocol::{QuerySetModification, StateModification};
use crate::sync::subscriptions::{Connection, Mailbox};
use crate::{FunctionRef, QueryFunction, UserError};

/// How long an org that is asked for waits for this server to be registered.
const REGISTERING: Duration = Duration::from_secs(2);

/// How many orgs are opened (for their jobs) or closed at once by the background task.
const PARALLEL: usize = 8;
/// An org opened only for its jobs is closed again once it had nothing to do for this long.
const WOKEN_IDLE: Duration = Duration::from_secs(5);
/// How long closing an org waits for its running requests, services and actions.
const CLOSE_GRACE: Duration = Duration::from_secs(5);
/// How long closing an org waits for its last commits to be shipped; when the server stops, all of them together.
const SHIP_WAIT: Duration = Duration::from_secs(10);
/// How long a request waits for others to be closed, with [`OrgsConfig::max_open`] open.
const ROOM_WAIT: Duration = Duration::from_secs(5);
/// How often what moves have left is cleaned up.
const SWEEP_EVERY: Duration = Duration::from_secs(3600);
/// How long a new socket waits for its org to have moved to another server.
const MOVE_WAIT: Duration = Duration::from_secs(15);
/// How long an org that is to move to where its copy is waits for another copy.
const ANOTHER_COPY_MS: f64 = 120_000.0;
/// An org that can't be opened for its jobs is tried again after this.
const RETRY_WAKE_MS: f64 = 60_000.0;

/// An org's database (in the main one). `ctx.orgs.create` makes the row, the first use the database.
#[table(name = "_orgs")]
#[index(by_name = [name])]
#[index(by_server = [server, open])]
#[index(by_server_group = [server, group])]
#[index(by_next_wake = [server, next_wake])]
#[index(by_deleted = [server, deleted])]
#[index(by_moving_to = [moving_to])]
#[index(by_standby = [standby])]
#[index(by_copy = [server, used, in_sync, standby])]
#[index(by_next_standby = [next_standby])]
#[index(by_next_copy = [server, next_standby])]
pub struct Org {
    pub name: String,
    // Its directory, in `<dir>/orgs`: the name and a random part, so that another org of this name later has nothing
    // of this one's (nor do its files in a bucket, its replicas and backups, which are kept for a while).
    pub dir: String,
    // Its database has been made: if it isn't there, it was lost.
    pub used: bool,
    // Its database is open, or was when the server stopped without closing it: its next wake is then unknown.
    pub open: bool,
    // While closed: when its next scheduled job or cron is due (ms since the epoch).
    pub next_wake: Option<f64>,
    // Its files are being deleted; the row goes last.
    pub deleted: bool,
    // The server that has it ([`servers`]).
    pub server: String,
    // Counts how often it was opened or changed hands.
    pub epoch: i64,
    // The group of servers it belongs on.
    pub group: String,
    // An administrator put it on its server.
    pub pinned: bool,
    // The server that is fetching it ([`moving`]), and since when.
    pub moving_to: Option<String>,
    pub move_started: Option<f64>,
    // When it was last moved, and what went wrong last, and when.
    pub moved_at: Option<f64>,
    pub move_error: Option<String>,
    pub move_failed_at: Option<f64>,
    // The server that keeps a copy of it, to have the org if this one is lost ([`failover`]).
    pub standby: Option<String>,
    // That copy has every write that anyone was told of.
    pub in_sync: bool,
    // The server that is to keep it instead: once its copy has everything too, it is the standby ([`standby`]).
    pub next_standby: Option<String>,
    // Counts, within an epoch, what the server that has it said of the copy.
    pub sync_turn: i64,
    // It has just changed hands to its standby, which has yet to put its copy in place.
    pub from_standby: bool,
}

impl Org {
    /// Whether the server `name` keeps a copy of it, or is to.
    fn keeps_copy(&self, name: &str) -> bool {
        self.standby.as_deref() == Some(name) || self.next_standby.as_deref() == Some(name)
    }
}

/// Settings of [`crate::RxFerrix::orgs`].
#[derive(Clone)]
pub struct OrgsConfig {
    access_path: String,
    access_args: Arc<dyn Fn(String) -> crate::Result<Value> + Send + Sync>,
    pub(crate) idle: Duration,
    pub(crate) max_open: usize,
    pub(crate) replicate_every: Option<Duration>,
    pub(crate) migrate: bool,
    balance: Option<Balance>,
    failover: Option<Failover>,
}

impl std::fmt::Debug for OrgsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrgsConfig")
            .field("access", &self.access_path)
            .field("idle", &self.idle)
            .field("max_open", &self.max_open)
            .field("migrate", &self.migrate)
            .finish()
    }
}

impl OrgsConfig {
    /// `F` decides who may use an org: a public query of the main database that takes the org's name and says whether
    /// the caller is let in. An error counts as no. Administrators always are.
    pub fn new<F>() -> OrgsConfig
    where
        F: QueryFunction<Output = bool>,
        F::Args: From<(String,)>,
    {
        OrgsConfig {
            access_path: <F as FunctionRef>::path(),
            access_args: Arc::new(|org| Ok(serde_json::to_value(F::Args::from((org,)))?)),
            idle: Duration::from_secs(5 * 60),
            max_open: 1000,
            replicate_every: None,
            migrate: false,
            balance: None,
            failover: None,
        }
    }

    /// With several servers (`serve --server-name`), keep a second copy of each org on another one, which takes the org
    /// over when its own server is gone. A write is answered once both have it: none that was is lost. The orgs of the
    /// primary itself (`main`) aren't covered: they are moved to other servers of their group, if there are any.
    pub fn failover(mut self, failover: Failover) -> Self {
        self.failover = Some(failover);
        self
    }

    /// With several servers (`serve --server-name`), move orgs from busy ones to less busy ones of the same group.
    /// Without this, orgs move only as [`Orgs::set_group`], the servers' limits and administrators say.
    pub fn balance(mut self, balance: Balance) -> Self {
        self.balance = Some(balance);
        self
    }

    /// Close an org's database after this long without a request, socket or running action. Default: 5 minutes.
    pub fn idle(mut self, idle: impl Into<Duration>) -> Self {
        self.idle = idle.into();
        self
    }

    /// With `serve --replicate-to`, how often an org's new commits are shipped. Default: as the main database's
    /// (`--replicate-every`, 1 second). Each org that is written to makes an upload of its own that often, which a
    /// bucket may charge for: with many busy orgs, a longer interval costs less and can lose more with the server.
    pub fn replicate_every(mut self, every: impl Into<Duration>) -> Self {
        self.replicate_every = Some(every.into());
        self
    }

    /// The most org databases open at once. Past it, the one unused for longest is closed first; if there is
    /// no room within 5 seconds, the request gets a 503. Default: 1000.
    pub fn max_open(mut self, max: usize) -> Self {
        self.max_open = max.clamp(1, Semaphore::MAX_PERMITS);
        self
    }
}

/// Which org an [`App`] is, and the main app ([`crate::AppOptions::org`]).
#[derive(Clone)]
pub struct OrgOf {
    pub(crate) name: Arc<str>,
    pub(crate) dir: Arc<str>,
    pub(crate) main: WeakApp,
    pub(crate) mirror: Arc<mirror::Mirror>,
    /// [`Slot::busy`].
    pub(crate) busy: Arc<AtomicU64>,
}

impl std::fmt::Debug for OrgOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OrgOf").field(&self.name).finish()
    }
}

/// Org names are directory names and URL segments: 1 to 63 lowercase letters, digits and inner dashes.
pub fn valid_name(name: &str) -> bool {
    let ok = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    (1..=63).contains(&name.len()) && name.bytes().all(ok) && !name.starts_with('-') && !name.ends_with('-')
}

async fn row(db: &crate::QueryDb, name: &str) -> crate::Result<Option<Doc<Org>>> {
    db.query::<Org>().with_index(Org::by_name, |q| q.eq(Org::name, name.to_string())).first().await
}

/// `ctx.orgs` in mutations of the main database: create and delete orgs in the mutation's transaction.
pub struct Orgs {
    db: MutationDb,
    enabled: bool,
    now: f64,
    /// [`OrgsConfig::failover`].
    copies: bool,
    /// This server, which has the main database at the moment.
    me: String,
}

impl Orgs {
    pub(crate) fn new(db: MutationDb, app: &App) -> Orgs {
        let copies = app.org_registry().is_some_and(|registry| registry.config.failover.is_some());
        let me = servers::me(app.options());
        Orgs { db, enabled: app.org_registry().is_some(), now: app.db().clock().now_ms(), copies, me }
    }

    fn check(&self) -> crate::Result<()> {
        anyhow::ensure!(self.enabled, "ctx.orgs works in the main database of an app with RxFerrix::orgs");
        Ok(())
    }

    /// Create the org `name`. A `UserError` `invalid_org_name`, or `org_exists` (also while one of that name is still
    /// being deleted).
    pub async fn create(&self, name: &str) -> crate::Result<()> {
        self.create_in(name, servers::DEFAULT_GROUP).await
    }

    /// [`create`](Self::create) on a server of the group `group` ([`set_group`](Self::set_group)).
    pub async fn create_in(&self, name: &str, group: &str) -> crate::Result<()> {
        self.check()?;
        if !valid_name(name) {
            let message = "Use 1 to 63 lowercase letters, digits and dashes (not first or last)";
            return Err(UserError::new("invalid_org_name", message).into());
        }
        if row(&self.db, name).await?.is_some() {
            return Err(UserError::new("org_exists", "This name is taken").into());
        }
        let dir = format!("{name}.{:08x}", rand::random::<u32>());
        let org = Org {
            name: name.to_string(),
            dir,
            used: false,
            open: false,
            next_wake: None,
            deleted: false,
            server: servers::choose(&self.db, name, group, self.now, self.copies, &self.me).await?,
            epoch: 0,
            group: servers::DEFAULT_GROUP.to_string(),
            pinned: false,
            moving_to: None,
            move_started: None,
            moved_at: None,
            move_error: None,
            move_failed_at: None,
            standby: None,
            in_sync: false,
            next_standby: None,
            sync_turn: 0,
            from_standby: false,
        };
        self.db.insert(org).await?;
        servers::group_in(&self.db, name, Some(group)).await
    }

    /// Put the org `name` on a server of the group `group` (`serve --server-group`), such as one with few orgs for
    /// customers who pay for that; `None`: with the others (the group `default`). It is moved there within seconds,
    /// and can be used meanwhile. Without a server of that group (or none with room) it stays where it is until there
    /// is one.
    pub async fn set_group(&self, name: &str, group: Option<&str>) -> crate::Result<()> {
        self.check()?;
        servers::group_in(&self.db, name, group).await
    }

    /// Delete the org `name` **with its database and files**, once the mutation has committed (within a second or so;
    /// its open connections end then). Returns whether there was one.
    pub async fn delete(&self, name: &str) -> crate::Result<bool> {
        self.check()?;
        let Some(org) = row(&self.db, name).await?.filter(|org| !org.deleted) else { return Ok(false) };
        self.db.replace(org.id, Org { deleted: true, ..org.value }).await?;
        Ok(true)
    }
}

/// An org in the dashboard's list.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
pub struct OrgSummary {
    pub name: String,
    #[serde(rename = "_creationTime")]
    #[ts(rename = "_creationTime")]
    pub creation_time: f64,
    /// Its database has been made.
    pub used: bool,
    /// Its database is open.
    pub open: bool,
    /// While it is closed: when its next scheduled job or cron is due (ms since the epoch).
    pub next_wake: Option<f64>,
    /// It is being deleted.
    pub deleted: bool,
    /// The server that has it, and the group of servers it belongs on.
    pub server: String,
    pub group: String,
    /// The server it is being moved to.
    pub moving_to: Option<String>,
    /// Why the last attempt to move it failed.
    pub move_error: Option<String>,
    /// The server that keeps a copy of it, and whether that has every write.
    pub standby: Option<String>,
    pub in_sync: bool,
    /// The server that is to keep it instead, and is getting it.
    pub next_standby: Option<String>,
}

/// The orgs by name, those that start with `search` if given (administrators only). Paginated and live.
#[query]
pub async fn list(
    ctx: &QueryCtx,
    search: Option<String>,
    pagination_opts: PaginationOpts,
) -> Result<PaginationResult<OrgSummary>> {
    ctx.auth.require_admin()?;
    let prefix = search.unwrap_or_default().trim().to_lowercase();
    let end = format!("{prefix}{}", char::MAX);
    let named = ctx.db.query::<Org>().with_index(Org::by_name, |q| q.gte(Org::name, prefix).lt(Org::name, end));
    let page = named.paginate(pagination_opts).await?;
    let summary = |org: Doc<Org>| OrgSummary {
        creation_time: org.creation_time,
        used: org.used,
        open: org.open,
        next_wake: org.next_wake,
        deleted: org.deleted,
        name: org.value.name,
        server: org.value.server,
        group: org.value.group,
        moving_to: org.value.moving_to,
        move_error: org.value.move_error,
        standby: org.value.standby,
        in_sync: org.value.in_sync,
        next_standby: org.value.next_standby,
    };
    Ok(PaginationResult {
        page: page.page.into_iter().map(summary).collect(),
        is_done: page.is_done,
        continue_cursor: page.continue_cursor,
    })
}

/// An org's app, kept open for as long as this is held ([`App::org_app`]): run its functions with
/// `org.mutation::<F>(..)` & co. as server code (no access check).
#[derive(Clone)]
pub struct OrgApp {
    app: App,
    router: Router,
    _lease: Arc<Lease>,
}

impl std::ops::Deref for OrgApp {
    type Target = App;
    fn deref(&self) -> &App {
        &self.app
    }
}

struct Open {
    app: App,
    /// Of the row, as this server claimed it ([`servers`]).
    epoch: i64,
    router: Router,
    lock: crate::ops::DirLock,
    place: OwnedSemaphorePermit,
    /// Keeps its standby up to date ([`OrgsConfig::failover`]).
    shipper: Option<standby::Shipper>,
}

struct Slot {
    name: Arc<str>,
    /// Requests, sockets and [`OrgApp`]s using it or waiting to.
    leases: AtomicUsize,
    /// Those of them that have the open app.
    using: AtomicUsize,
    /// How long its functions have run since the last report ([`servers::Meter`]), in µs.
    busy: Arc<AtomicU64>,
    /// Another server is fetching it ([`moving`]).
    leaving: AtomicBool,
    /// When it was last used, from which its idle time counts.
    last_used: Mutex<Instant>,
    open: Arc<RwLock<Option<Open>>>,
}

/// One use of an org: it isn't closed for being idle meanwhile. In a request's extensions, for its WebSocket.
struct Lease(Arc<Slot>, AtomicBool);

impl Drop for Lease {
    fn drop(&mut self) {
        if self.1.load(Ordering::SeqCst) {
            self.0.using.fetch_sub(1, Ordering::SeqCst);
        }
        *self.0.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
        self.0.leases.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why an org can't be used.
#[derive(Debug)]
enum Refusal {
    NotFound,
    /// Another server has it: which.
    Elsewhere(String),
    TooMany,
    /// This server is.
    Stopping,
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for Refusal {
    fn from(e: anyhow::Error) -> Self {
        Refusal::Failed(e)
    }
}

impl From<Refusal> for anyhow::Error {
    fn from(r: Refusal) -> Self {
        match r {
            Refusal::NotFound => UserError::new("org_not_found", "There is no such organization").into(),
            Refusal::Elsewhere(server) => UserError::new(
                "org_elsewhere",
                format!("The organization is on the server `{server}`: it can be used there, or through its URL"),
            )
            .into(),
            Refusal::TooMany => anyhow::anyhow!("too many orgs are in use at once (OrgsConfig::max_open)"),
            Refusal::Stopping => anyhow::anyhow!("the server is stopping"),
            Refusal::Failed(e) => e,
        }
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        match self {
            Refusal::NotFound => AuthFailure::new(404, "org_not_found", "There is no such organization"),
            Refusal::Elsewhere(server) => {
                tracing::warn!(server, "refusing a request for an org of another server");
                AuthFailure::new(503, "org_unavailable", "This organization is not available right now")
            }
            Refusal::TooMany => {
                tracing::warn!("refusing a request: every org OrgsConfig::max_open allows is in use");
                let mut failure = AuthFailure::new(503, "org_unavailable", "The server is busy; try again");
                failure.retry_after = Some(Duration::from_secs(5));
                failure
            }
            Refusal::Stopping => {
                let mut failure = AuthFailure::new(503, "org_unavailable", "The server is stopping");
                failure.retry_after = Some(Duration::from_secs(1));
                failure
            }
            Refusal::Failed(e) => {
                tracing::error!("an org can't be opened: {e:#}");
                AuthFailure::new(503, "org_unavailable", "This organization is not available right now")
            }
        }
        .into_response()
    }
}

/// Counts of [`App::org_stats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct OrgStats {
    /// Databases open now.
    pub open: usize,
    /// Databases opened and closed since the server started.
    pub opened: usize,
    pub closed: usize,
}

/// The orgs of a main app.
pub(crate) struct Registry {
    config: OrgsConfig,
    /// This server's name ([`servers`]); empty: one that has no orgs of its own.
    me: String,
    main: std::sync::OnceLock<WeakApp>,
    slots: Mutex<HashMap<Arc<str>, Arc<Slot>>>,
    /// As many as may be open at once; an open one holds one.
    places: Arc<Semaphore>,
    opened: AtomicUsize,
    closed: AtomicUsize,
    /// How many are opened at once: more would only take turns on the processor. After a restart, the clients of all
    /// of them come back together.
    openings: Semaphore,
    /// The server is stopping: nothing is opened any more.
    stopping: AtomicBool,
    /// Connections that keep the closed orgs' WALs as they are ([`keep_wals`]), until all are closed.
    wals: Mutex<Vec<rusqlite::Connection>>,
    /// Since when: the orgs' time to finish counts from there for all of them.
    stopping_since: std::sync::OnceLock<Instant>,
    /// A new process takes over: it ships what this one hasn't.
    handed_over: AtomicBool,
    started: AtomicBool,
    /// The main database knows this server by its name, and no other has it ([`servers`]): it may open orgs.
    registered: AtomicBool,
    wake: Notify,
    /// How this server reaches the others that have orgs, once it has to.
    peers: std::sync::OnceLock<Arc<proxy::Peers>>,
    /// [`replicates_to`](Self::replicates_to); none if it can't be used.
    replica: std::sync::OnceLock<Option<crate::ops::backup::BackupTarget>>,
    /// The orgs that are being fetched from another server.
    fetching: Mutex<std::collections::HashSet<String>>,
    fetches: Mutex<tokio::task::JoinSet<()>>,
    /// When [`sweep`](Self::sweep) is due.
    next_sweep: Mutex<Option<Instant>>,
    /// Closings that the main database hasn't been told of, as it couldn't be reached: each org's epoch and next wake.
    unnoted: Mutex<HashMap<String, (i64, Option<f64>)>>,
    /// Full copies to standbys under way ([`standby`]).
    copies: Semaphore,
    /// The copies of other servers' orgs here, by directory.
    kept: Mutex<HashMap<String, Arc<standby::Kept>>>,
    /// When closed orgs were last opened to have them copied, and to which server.
    copied: Mutex<HashMap<String, (Option<String>, Instant)>>,
}

impl Registry {
    pub(crate) fn new(config: OrgsConfig, me: String) -> Registry {
        Registry {
            me,
            places: Arc::new(Semaphore::new(config.max_open)),
            config,
            main: Default::default(),
            slots: Default::default(),
            opened: Default::default(),
            closed: Default::default(),
            openings: Semaphore::new(std::thread::available_parallelism().map_or(4, |n| 2 * n.get())),
            stopping: Default::default(),
            wals: Default::default(),
            stopping_since: Default::default(),
            handed_over: Default::default(),
            started: Default::default(),
            registered: Default::default(),
            wake: Notify::new(),
            peers: Default::default(),
            replica: Default::default(),
            fetching: Default::default(),
            fetches: Default::default(),
            next_sweep: Default::default(),
            unnoted: Default::default(),
            copies: Semaphore::new(standby::COPIES),
            kept: Default::default(),
            copied: Default::default(),
        }
    }

    pub(crate) fn set_main(&self, main: &App) {
        let _ = self.main.set(main.downgrade());
        // The primary is who has the main database, and there is one of it. (An elected one is one of several names.)
        let registered = main.options().role != Role::Follower && !main.options().elects;
        self.registered.store(registered, Ordering::SeqCst);
    }

    /// How to reach the other servers.
    fn peers(&self, main: &App) -> crate::Result<Arc<proxy::Peers>> {
        if let Some(peers) = self.peers.get() {
            return Ok(peers.clone());
        }
        let peers = Arc::new(proxy::Peers::new(main)?);
        Ok(self.peers.get_or_init(|| peers).clone())
    }

    /// Where the orgs of a server that isn't the primary are replicated to.
    fn replicates_to(&self, main: &App) -> Option<(ReplicationOptions, crate::ops::backup::BackupTarget)> {
        let options = main.options().ops.replication.clone()?;
        let made = self.replica.get_or_init(|| {
            let built = options.build_target(main.dir());
            built.inspect_err(|e| tracing::error!("--replicate-to: orgs aren't replicated: {e:#}")).ok()
        });
        made.clone().map(|target| (options, target))
    }

    /// This server follows the one at `primary`.
    pub(crate) fn follows(&self, primary: &str) {
        match self.main().and_then(|main| self.peers(&main)) {
            Ok(peers) => peers.follows(primary),
            Err(e) => tracing::error!("{e:#}"),
        }
    }

    /// Resolves once the server stops.
    async fn stops(&self) {
        while !self.stopping.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The server that has the org `name`, if it isn't this one. While an org moves away, only after that.
    async fn elsewhere(&self, main: &App, name: &str) -> Result<Option<String>, Refusal> {
        let has = async || {
            let lookup = name.to_string();
            let org = main.read(|db| async move { row(&db, &lookup).await }).await?.filter(|org| !org.deleted);
            org.map(|org| org.value.server).ok_or(Refusal::NotFound)
        };
        let mut server = has().await?;
        let slot = self.slots().get(name).filter(|slot| slot.leaving.load(Ordering::SeqCst)).cloned();
        if let Some(slot) = slot.filter(|_| server == self.me) {
            let _ = tokio::time::timeout(MOVE_WAIT, slot.open.read()).await;
            server = has().await?;
        }
        Ok((server != self.me).then_some(server))
    }

    /// Tell the main database that the org is closed, now or once it can be reached.
    async fn note_closed(&self, main: &App, name: &str, epoch: i64, next: Option<f64>) {
        if let Err(e) = servers::book(main).closed(name, epoch, next).await {
            tracing::warn!(org = name, "noting that an org was closed, trying again: {e:#}");
            self.unnoted.lock().unwrap_or_else(|e| e.into_inner()).insert(name.to_string(), (epoch, next));
        }
    }

    /// A new process takes over the data directory: orgs are closed without waiting for the replica.
    pub(crate) fn hand_over(&self) {
        self.handed_over.store(true, Ordering::SeqCst);
    }

    /// What is left of `wait`, for which an org may keep its closing waiting.
    fn left(&self, wait: Duration) -> Duration {
        self.stopping_since.get().map_or(wait, |since| wait.saturating_sub(since.elapsed()))
    }

    pub(crate) fn max_open(&self) -> usize {
        self.config.max_open
    }

    fn main(&self) -> crate::Result<App> {
        self.main.get().and_then(WeakApp::upgrade).context("the server is stopping")
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<Arc<str>, Arc<Slot>>> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn fetching(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<String>> {
        self.fetching.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Count one more user of `name` in.
    fn lease(&self, name: &str) -> Lease {
        let mut slots = self.slots();
        let slot = match slots.get(name) {
            Some(slot) => slot.clone(),
            None => {
                let name: Arc<str> = name.into();
                let slot = Arc::new(Slot {
                    name: name.clone(),
                    leases: AtomicUsize::new(0),
                    using: AtomicUsize::new(0),
                    busy: Default::default(),
                    leaving: Default::default(),
                    last_used: Mutex::new(Instant::now()),
                    open: Arc::new(RwLock::new(None)),
                });
                slots.insert(name, slot.clone());
                slot
            }
        };
        // Under the map's lock: `forget` removes a slot only while nobody is counted.
        slot.leases.fetch_add(1, Ordering::SeqCst);
        Lease(slot, AtomicBool::new(false))
    }

    /// Drop the slots that are closed and unused.
    fn forget(&self) {
        self.slots().retain(|_, slot| {
            slot.leases.load(Ordering::SeqCst) > 0 || slot.open.try_read().map_or(true, |open| open.is_some())
        });
    }

    /// The org `name`, opened if it isn't.
    async fn get(self: &Arc<Self>, name: &str) -> Result<OrgApp, Refusal> {
        if !valid_name(name) {
            return Err(Refusal::NotFound);
        }
        let lease = Arc::new(self.lease(name));
        let slot = lease.0.clone();
        // Under the slot's lock: whoever holds that for writing knows who is left.
        let org = |open: &Open| {
            if !lease.1.swap(true, Ordering::SeqCst) {
                slot.using.fetch_add(1, Ordering::SeqCst);
            }
            OrgApp { app: open.app.clone(), router: open.router.clone(), _lease: lease.clone() }
        };
        if let Some(open) = &*slot.open.read().await {
            return Ok(org(open));
        }
        let guard = slot.open.clone().write_owned().await;
        if let Some(open) = &*guard {
            return Ok(org(open));
        }
        // In a task of its own: canceled halfway, the database would still be opening while the next one opens it.
        let (registry, held) = (self.clone(), lease.clone());
        tokio::spawn(async move {
            let _held = held.clone();
            registry.open_in(guard, &held.0).await
        })
        .await
        .map_err(|e| Refusal::Failed(anyhow::anyhow!("opening an org: {e}")))??;
        match &*slot.open.read().await {
            Some(open) => Ok(org(open)),
            // Closed again already: it was deleted, it moves, or the server stops.
            None => Err(Refusal::Failed(anyhow::anyhow!("closed as soon as it was open"))),
        }
    }

    async fn open_in(
        self: &Arc<Self>,
        mut guard: OwnedRwLockWriteGuard<Option<Open>>,
        slot: &Arc<Slot>,
    ) -> Result<(), Refusal> {
        if self.stopping.load(Ordering::SeqCst) {
            return Err(Refusal::Stopping);
        }
        let main = self.main()?;
        let name = slot.name.clone();
        let lookup = name.clone();
        let org = main.read(|db| async move { row(&db, &lookup).await }).await?.filter(|org| !org.deleted);
        let Some(org) = org else { return Err(Refusal::NotFound) };
        if self.me.is_empty() {
            return Err(Refusal::Elsewhere(org.value.server));
        }
        // (Moments after it started, or after another server became the primary.)
        let since = Instant::now();
        while !self.registered.load(Ordering::SeqCst) {
            if self.stopping.load(Ordering::SeqCst) {
                return Err(Refusal::Stopping);
            }
            if since.elapsed() > REGISTERING {
                return Err(Refusal::Failed(anyhow::anyhow!("this server isn't registered with the primary yet")));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if org.server != self.me && org.moving_to.as_deref() != Some(&self.me) {
            return Err(Refusal::Elsewhere(org.value.server));
        }
        let place = self.place().await?;
        // Asked of the main database, not of this server's copy of it: that may lag, and only one server opens it.
        let org = match servers::book(&main).claim(&name, &self.me).await? {
            None => return Err(Refusal::NotFound),
            Some(org) if org.server != self.me => return Err(Refusal::Elsewhere(org.server)),
            Some(org) => org,
        };
        match self.open_app(&main, &org, slot, place).await {
            Ok(opened) => {
                *guard = Some(opened);
                self.opened.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                // The main database has it as open, with nothing to do: its jobs would wait for the next request.
                let retry = main.db().clock().now_ms() + RETRY_WAKE_MS;
                self.note_closed(&main, &name, org.epoch, Some(retry)).await;
                Err(Refusal::Failed(e.context(format!("org `{}`", slot.name))))
            }
        }
    }

    /// One of the [`OrgsConfig::max_open`] places, first come first served; for it, the orgs unused for longest are
    /// closed.
    async fn place(self: &Arc<Self>) -> Result<OwnedSemaphorePermit, Refusal> {
        let started = Instant::now();
        let mut place = std::pin::pin!(self.places.clone().acquire_owned());
        let mut pause = Duration::ZERO;
        loop {
            let got = tokio::time::timeout(pause, &mut place).await;
            if self.stopping.load(Ordering::SeqCst) {
                return Err(Refusal::Stopping);
            }
            if let Ok(place) = got {
                return place.map_err(|e| Refusal::Failed(e.into()));
            }
            if started.elapsed() > ROOM_WAIT {
                return Err(Refusal::TooMany);
            }
            // None can be closed: they are in use, or closing for those who came first.
            pause = if self.close_least_used().await { Duration::ZERO } else { Duration::from_millis(5) };
        }
    }

    async fn open_app(
        self: &Arc<Self>,
        main: &App,
        org: &Org,
        slot: &Arc<Slot>,
        place: OwnedSemaphorePermit,
    ) -> crate::Result<Open> {
        let name: Arc<str> = org.name.as_str().into();
        let dir = org_dir(main, org)?;
        if org.from_standby {
            standby::take_over(self, main, org).await?;
        } else {
            standby::discard(self, main, org).await?;
        }
        let lock = crate::ops::DirLock::acquire(&dir)?;
        crate::ops::backup::finish_interrupted_restore(&dir)?;
        let mut options = org_options(main, org);
        options.org.as_mut().expect("an org's").busy = slot.busy.clone();
        let storage_dir = crate::ops::backup::local_storage_dir(&dir, &options.storage.backend);
        let staged = dir.clone();
        // One staged from the org's dashboard, which had it closed for this.
        tokio::task::spawn_blocking(move || crate::ops::restore::apply_pending(&staged, storage_dir)).await??;
        if !dir.join("data.db").exists()
            && org.in_sync
            && let Some(to) = servers::book(main).fail_over(&name, org.epoch).await?
        {
            // (A replica may lack the last commits.)
            anyhow::bail!("its database is gone here, but `{to}` has a copy with every write: it goes on there");
        }
        // Also one that has never been used, as far as this main database knows: it may be older than the replica.
        if !dir.join("data.db").exists() && !keep::restore(main, org, &dir).await? {
            anyhow::ensure!(!org.used, "its database is gone ({} is missing)", dir.join("data.db").display());
            create(main, &dir).await?;
        }
        if !org.used {
            servers::book(main).made(&name, org.epoch).await?;
        }
        let opening = self.openings.acquire().await?;
        let app = App::open(&dir, options).await?;
        let shipper = match standby::may_have_one(app.options()) {
            true => Some(standby::Shipper::start(self, slot, &app, org).await?),
            false => None,
        };
        check::note(&app).await?;
        drop(opening);
        app.db().clock().advance(main.db().clock().offset());
        mirror::refresh(&app, &[]).await?;
        let pending = app.complete_empty_migrations().await?;
        app.start_scheduler().await?;
        if !pending.is_empty() {
            if self.config.migrate {
                let app = app.clone();
                app.clone().spawn(async move {
                    if let Err(e) = app.run_pending_migrations(Default::default()).await {
                        tracing::error!(org = app.org(), "running migrations failed: {e:#}");
                    }
                });
            } else {
                tracing::warn!(org = &*name, ?pending, "migrations are waiting; run them with `serve --migrate`");
            }
        }
        let router = crate::server::router(app.clone());
        Ok(Open { app, epoch: org.epoch, router, lock, place, shipper })
    }

    /// Close `slot` if it is open and `idle_for` long unused, and it won't have something to do within that time.
    /// Returns whether it was closed.
    async fn close_idle(self: &Arc<Self>, slot: Arc<Slot>, idle_for: Duration) -> crate::Result<bool> {
        let unused = |slot: &Slot| {
            slot.leases.load(Ordering::SeqCst) == 0
                && slot.last_used.lock().unwrap_or_else(|e| e.into_inner()).elapsed() >= idle_for
        };
        if !unused(&slot) {
            return Ok(false);
        }
        // Someone opens it, closes it, or takes it right now: in use.
        let Ok(guard) = slot.open.clone().try_write_owned() else { return Ok(false) };
        let Some(open) = &*guard else { return Ok(false) };
        if open.app.has_running_actions() || open.shipper.as_ref().is_some_and(|shipper| shipper.is_syncing()) {
            return Ok(false);
        }
        let next = open.app.next_own_wake().await?;
        let soon = open.app.db().clock().now_ms() + idle_for.min(WOKEN_IDLE).as_secs_f64() * 1000.0;
        // Counted in meanwhile, it waits for the lock: a closed org would be opened again right away.
        if next.is_some_and(|at| at <= soon) || !unused(&slot) {
            return Ok(false);
        }
        self.close(guard, slot.name.clone()).await?;
        Ok(true)
    }

    /// Close the org in `guard`. In a task of its own, as for opening.
    async fn close(self: &Arc<Self>, guard: OwnedRwLockWriteGuard<Option<Open>>, name: Arc<str>) -> crate::Result<()> {
        let registry = self.clone();
        tokio::spawn(async move { registry.close_now(guard, name).await }).await?
    }

    async fn close_now(&self, mut guard: OwnedRwLockWriteGuard<Option<Open>>, name: Arc<str>) -> crate::Result<()> {
        let Some(Open { app, epoch, router, lock, place, shipper }) = guard.take() else { return Ok(()) };
        app.begin_drain();
        app.scheduler_state().notify(); // its loop ends (it holds the app)
        app.begin_close();
        let grace = self.left(CLOSE_GRACE);
        tokio::join!(app.stop_tasks(grace), app.finish_running_actions(grace));
        // (An org that is another server's now has its replica written there.)
        let gone = *app.db().gate().failures().borrow();
        let shipped = match self.handed_over.load(Ordering::SeqCst) || gone {
            true => keep::is_shipped(&app).await,
            false => keep::ship(&app, self.left(CLOSE_GRACE + SHIP_WAIT).min(SHIP_WAIT)).await,
        };
        let next = async {
            app.logs().flush().await?;
            app.db().seal().await?;
            standby::finish(shipper, &app).await;
            if gone {
                return Ok(Some(app.db().clock().now_ms() + RETRY_WAKE_MS));
            }
            // After the seal: nothing is scheduled any more that this wouldn't see.
            app.next_own_wake().await
        }
        .await
        .unwrap_or_else(|e| {
            tracing::error!(org = &*name, "closing an org: {e:#}");
            Some(app.db().clock().now_ms() + RETRY_WAKE_MS)
        });
        let next = match shipped {
            true => next,
            false => {
                let retry = app.db().clock().now_ms() + RETRY_WAKE_MS;
                Some(next.map_or(retry, |at| at.min(retry)))
            }
        };
        if self.stopping.load(Ordering::SeqCst) {
            // Many are closed at once, and the next server opens them soon: only what it needs is done.
            let kept = keep_wals(app.dir());
            self.wals.lock().unwrap_or_else(|e| e.into_inner()).extend(kept);
        }
        self.let_go(&name, app, router, lock, place).await;
        let main = self.main()?;
        self.note_closed(&main, &name, epoch, next).await;
        self.wake.notify_one();
        Ok(())
    }

    /// The sealed app of a closed org: until nothing has its database open any more.
    async fn let_go(
        &self,
        name: &str,
        app: App,
        router: Router,
        lock: crate::ops::DirLock,
        place: OwnedSemaphorePermit,
    ) {
        let (data, logs) = (app.db().closed().await, app.logs().closed());
        drop((app, router));
        // (Sealed: whatever still holds it after that can't write to the database.)
        let closed = futures::future::join(data.wait(), logs.wait());
        if tokio::time::timeout(2 * CLOSE_GRACE, closed).await.is_err() {
            tracing::warn!(org = name, "something still uses this closed org");
        }
        drop(lock);
        drop(place);
        self.closed.fetch_add(1, Ordering::Relaxed);
    }

    /// Close the org unused for longest, to make room. False: all are in use.
    async fn close_least_used(self: &Arc<Self>) -> bool {
        let mut unused: Vec<(Instant, Arc<Slot>)> = self
            .slots()
            .values()
            .filter(|slot| slot.leases.load(Ordering::SeqCst) == 0)
            .map(|slot| (*slot.last_used.lock().unwrap_or_else(|e| e.into_inner()), slot.clone()))
            .collect();
        unused.sort_by_key(|(at, _)| *at);
        for (_, slot) in unused {
            match self.close_idle(slot, Duration::ZERO).await {
                Ok(true) => return true,
                Ok(false) => {}
                Err(e) => tracing::error!("closing an org failed: {e:#}"),
            }
        }
        false
    }

    /// Close every org (the server stops, or its test ends).
    async fn close_all(self: &Arc<Self>) {
        self.stopping.store(true, Ordering::SeqCst);
        self.wake.notify_one();
        self.stopping_since.get_or_init(Instant::now);
        let mut fetches = std::mem::take(&mut *self.fetches.lock().unwrap_or_else(|e| e.into_inner()));
        fetches.shutdown().await;
        self.stop_keeping().await;
        let slots: Vec<Arc<Slot>> = self.slots().values().cloned().collect();
        // All at once: they finish while others are closed.
        for slot in &slots {
            if let Ok(open) = slot.open.try_read()
                && let Some(open) = &*open
            {
                open.app.begin_drain();
                open.app.begin_close();
            }
        }
        futures::stream::iter(slots)
            .for_each_concurrent(PARALLEL * 4, |slot| async move {
                if let Err(e) = self.close_in_use(&slot).await {
                    tracing::error!(org = &*slot.name, "closing an org failed: {e:#}");
                }
            })
            .await;
        self.wals.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Close `slot` though it may be in use: its sockets end, and its requests get a moment to finish.
    async fn close_in_use(self: &Arc<Self>, slot: &Arc<Slot>) -> crate::Result<()> {
        if let Some(open) = &*slot.open.read().await {
            open.app.begin_drain();
            open.app.begin_close();
        }
        let started = Instant::now();
        let grace = self.left(CLOSE_GRACE);
        while slot.leases.load(Ordering::SeqCst) > 0 && started.elapsed() < grace {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let guard = slot.open.clone().write_owned().await;
        self.close(guard, slot.name.clone()).await
    }

    /// Whether an administrator asked for the org to be closed, to apply a staged restore when it opens again.
    fn restarts(&self, slot: &Slot) -> bool {
        slot.open.try_read().is_ok_and(|open| open.as_ref().is_some_and(|o| o.app.options().ops.restart.is_requested()))
    }

    /// Delete the files of a deleted org, then its row.
    async fn purge(self: &Arc<Self>, main: &App, org: Doc<Org>) -> crate::Result<()> {
        // Held until the row is gone: nobody opens it meanwhile (`open_in` finds it deleted, then missing).
        let lease = self.lease(&org.name);
        let slot = lease.0.clone();
        drop(lease);
        self.close_in_use(&slot).await?;
        let _closed = slot.open.write().await;
        let dir = org_dir(main, &org)?;
        tokio::task::spawn_blocking(move || match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(anyhow::Error::from(e).context(format!("deleting {}", dir.display())))
            }
            _ => Ok(()),
        })
        .await??;
        servers::book(main).purged(&org.name, keep::remains(main, &org.dir)).await?;
        // (Its files, if they are in a directory of this server's.)
        *self.next_sweep.lock().unwrap_or_else(|e| e.into_inner()) = None;
        tracing::info!(org = &*slot.name, "deleted an org");
        Ok(())
    }

    /// Open `name` for what it has to do by itself.
    async fn wake_up(self: &Arc<Self>, main: &App, name: &str) {
        match self.get(name).await {
            Ok(org) => {
                let slot = org._lease.0.clone();
                drop(org);
                // Not used by anyone: closed soon after its jobs are done rather than kept for the idle time.
                if slot.leases.load(Ordering::SeqCst) == 0
                    && let Some(at) = Instant::now().checked_sub(self.config.idle.saturating_sub(WOKEN_IDLE))
                {
                    *slot.last_used.lock().unwrap_or_else(|e| e.into_inner()) = at;
                }
            }
            Err(Refusal::NotFound | Refusal::Elsewhere(_)) => {}
            Err(e) => {
                tracing::error!(org = name, "can't open an org for its scheduled jobs: {:#}", anyhow::Error::from(e));
                let retry = main.db().clock().now_ms() + RETRY_WAKE_MS;
                if let Err(e) = servers::book(main).wake_later(name, &self.me, retry).await {
                    tracing::error!(org = name, "{e:#}");
                }
            }
        }
    }

    /// The background task that says how busy this server is, if there may be others, and on the primary decides which
    /// orgs move.
    async fn report(self: Arc<Self>) {
        let (Ok(main), mut meter, mut balancer) =
            (self.main(), servers::Meter::default(), balance::Balancer::default())
        else {
            return;
        };
        let Some(server) = servers::mine(main.options()) else { return };
        let primary = main.options().role != Role::Follower;
        let report_every = self.config.failover.map_or(Duration::MAX, |f| f.report_every()).min(server.report_every);
        drop(main);
        loop {
            let Ok(main) = self.main() else { return };
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            let slots: Vec<Arc<Slot>> = self.slots().values().cloned().collect();
            let busy = slots.iter().map(|s| (s.name.clone(), s.busy.swap(0, Ordering::Relaxed))).collect();
            let (cpu, busiest) = meter.read(busy);
            let open = (self.config.max_open - self.places.available_permits()) as u32;
            let registered = self.registered.load(Ordering::SeqCst);
            let wait = match servers::book(&main).report(server.report(cpu, open, busiest)).await {
                Ok(()) => {
                    if !registered {
                        tracing::info!(name = server.name, group = server.group, "this server may have orgs");
                        self.registered.store(true, Ordering::SeqCst);
                        self.wake.notify_one();
                    }
                    report_every
                }
                Err(e) => {
                    // (Not that the primary can't be reached.)
                    let refused = UserError::of(&e).is_some_and(|e| e.code.starts_with("server_"));
                    match refused {
                        true => tracing::error!("this server can't have orgs: {e:#}"),
                        false => tracing::warn!("telling the primary that this server is there: {e:#}"),
                    }
                    if registered || refused { report_every } else { Duration::from_millis(500) }
                }
            };
            if primary && let Err(e) = balancer.round(&self, &main).await {
                tracing::error!("deciding which orgs to move: {e:#}");
            }
            drop(main);
            tokio::time::sleep(wait).await;
        }
    }

    /// The background task: opens closed orgs when their jobs are due, closes idle ones, deletes deleted ones.
    async fn run(self: Arc<Self>) {
        let sweep = (self.config.idle / 4).clamp(Duration::from_millis(20), Duration::from_secs(1));
        let mut first = true;
        while !self.registered.load(Ordering::SeqCst) && !self.me.is_empty() {
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            let _ = tokio::time::timeout(Duration::from_millis(100), self.wake.notified()).await;
        }
        loop {
            let Ok(main) = self.main() else { return };
            if self.stopping.load(Ordering::SeqCst) || main.is_draining() {
                return;
            }
            let next = match self.round(&main, std::mem::take(&mut first)).await {
                Ok(next) => next,
                Err(e) => {
                    tracing::error!("orgs: {e:#}");
                    None
                }
            };
            let wait =
                next.map(|at| Duration::from_secs_f64((at - main.db().clock().now_ms()).clamp(1.0, 1e6) / 1000.0));
            drop(main);
            tokio::select! {
                _ = tokio::time::sleep(wait.map_or(sweep, |w| w.min(sweep))) => {}
                _ = self.wake.notified() => {}
            }
        }
    }

    /// At the start and every hour: delete and put away what moves have left ([`moving`]).
    async fn sweep(&self, main: &App, first: bool) {
        let due = {
            let mut next = self.next_sweep.lock().unwrap_or_else(|e| e.into_inner());
            let due = next.is_none_or(|at| at <= Instant::now());
            if due {
                *next = Some(Instant::now() + SWEEP_EVERY);
            }
            due
        };
        if !due {
            return;
        }
        let dir = main.dir().to_path_buf();
        let cleaned = tokio::task::spawn_blocking(move || moving::clean_up(&dir, first)).await;
        let done = async {
            cleaned??;
            moving::put_strays_away(self, main).await?;
            standby::clean_up(self, main).await?;
            keep::delete_own_files(main).await
        };
        if let Err(e) = done.await {
            tracing::warn!("cleaning up after orgs that have moved, again in a minute: {e:#}");
            *self.next_sweep.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now() + SWEEP_EVERY / 60);
        }
    }

    /// Fetch the orgs that are to move here.
    async fn fetch_incoming(self: &Arc<Self>, main: &App) -> crate::Result<()> {
        let me = Some(self.me.clone());
        let incoming = main
            .read(|db| async move {
                let orgs = db.query::<Org>().with_index(Org::by_moving_to, |q| q.eq(Org::moving_to, me));
                orgs.take(moving::FETCHES * 4).await
            })
            .await?;
        // One that is to go to where its copy is: once there is another copy, unless that takes too long.
        let now = main.db().clock().now_ms();
        let waits = |org: &Org| {
            let copy_here = org.in_sync && org.next_standby.is_some() && org.standby.as_deref() == Some(&self.me);
            copy_here && org.move_started.is_some_and(|at| now - at < ANOTHER_COPY_MS)
        };
        for org in incoming.into_iter().filter(|org| !org.deleted && !waits(org)) {
            if self.fetching().len() >= moving::FETCHES || self.stopping.load(Ordering::SeqCst) {
                break;
            }
            if !self.fetching().insert(org.name.clone()) {
                continue;
            }
            let (registry, main) = (self.clone(), main.clone());
            let mut fetches = self.fetches.lock().unwrap_or_else(|e| e.into_inner());
            while fetches.try_join_next().is_some() {}
            fetches.spawn(async move {
                registry.fetch(&main, &org).await;
                registry.fetching().remove(&org.name);
                registry.wake.notify_one();
            });
        }
        Ok(())
    }

    /// Closed orgs to open so that their standbys get a copy.
    async fn uncopied(&self, main: &App) -> crate::Result<Vec<String>> {
        const AGAIN: Duration = Duration::from_secs(60);
        let free = self.copies.available_permits();
        if self.config.failover.is_none() || free == 0 {
            return Ok(Vec::new());
        }
        let me = self.me.clone();
        let orgs = main
            .read(|db| async move {
                let without = db.query::<Org>().with_index(Org::by_copy, |q| {
                    q.eq(Org::server, me.clone()).eq(Org::used, true).eq(Org::in_sync, false).gt(Org::standby, None)
                });
                let another = db.query::<Org>();
                let another = another
                    .with_index(Org::by_next_copy, |q| q.eq(Org::server, me.clone()).gt(Org::next_standby, None));
                let mut orgs = without.take(256).await?;
                orgs.extend(another.take(256).await?);
                Ok(orgs)
            })
            .await?;
        let mut copied = self.copied.lock().unwrap_or_else(|e| e.into_inner());
        copied.retain(|_, (_, at)| at.elapsed() < AGAIN);
        let to = |org: &Org| org.next_standby.clone().or(org.standby.clone());
        let tried = |org: &Org| copied.get(&org.name).is_some_and(|(server, _)| *server == to(org));
        let closed = orgs.into_iter().filter(|org| !org.open && !org.deleted && !tried(org));
        let some: Vec<_> = closed.take(free).map(|org| (org.name.clone(), to(&org))).collect();
        copied.extend(some.iter().map(|(name, to)| (name.clone(), (to.clone(), Instant::now()))));
        Ok(some.into_iter().map(|(name, _)| name).collect())
    }

    /// Returns when the next closed org has something to do.
    async fn round(self: &Arc<Self>, main: &App, first: bool) -> crate::Result<Option<f64>> {
        if self.me.is_empty() {
            return Ok(None);
        }
        let now = main.db().clock().now_ms();
        let unnoted = std::mem::take(&mut *self.unnoted.lock().unwrap_or_else(|e| e.into_inner()));
        for (name, (epoch, next)) in unnoted {
            self.note_closed(main, &name, epoch, next).await;
        }
        self.sweep(main, first).await;
        self.fetch_incoming(main).await?;
        let me = self.me.clone();
        let (mut due, deleted) = main
            .read(|db| async move {
                let due = db
                    .query::<Org>()
                    .with_index(Org::by_next_wake, |q| {
                        q.eq(Org::server, me.clone()).gt(Org::next_wake, None).lte(Org::next_wake, Some(now))
                    })
                    .take(256)
                    .await?;
                let gone = db.query::<Org>();
                let deleted =
                    gone.with_index(Org::by_deleted, |q| q.eq(Org::server, me.clone()).eq(Org::deleted, true)).take(64);
                let mut due: Vec<String> =
                    due.into_iter().filter(|org| !org.deleted).map(|org| org.value.name).collect();
                if first {
                    // The last server didn't get to note when these have something to do.
                    let left = db.query::<Org>();
                    let left = left.with_index(Org::by_server, |q| q.eq(Org::server, me.clone()).eq(Org::open, true));
                    let left = left.collect().await?;
                    due.extend(left.into_iter().filter(|org| !org.deleted).map(|org| org.value.name));
                }
                Ok((due, deleted.await?))
            })
            .await?;
        due.extend(self.uncopied(main).await?);
        due.dedup();
        futures::stream::iter(due)
            .for_each_concurrent(PARALLEL, |name| async move { self.wake_up(main, &name).await })
            .await;
        for org in deleted {
            let name = org.name.clone();
            if let Err(e) = self.purge(main, org).await {
                tracing::error!(org = name, "deleting an org failed: {e:#}");
            }
        }
        // (The primary's: what is left in the bucket is no server's.)
        let remains = match main.options().role {
            Role::Follower => None,
            _ => keep::delete_remains(main).await?,
        };
        let slots: Vec<Arc<Slot>> = self.slots().values().cloned().collect();
        futures::stream::iter(slots)
            .for_each_concurrent(PARALLEL, |slot| async move {
                if self.restarts(&slot) {
                    if let Err(e) = self.close_in_use(&slot).await {
                        tracing::error!(org = &*slot.name, "closing an org for a restore failed: {e:#}");
                    }
                    return;
                }
                let name = slot.name.clone();
                if let Err(e) = self.close_idle(slot, self.config.idle).await {
                    tracing::error!(org = &*name, "closing an idle org failed: {e:#}");
                }
            })
            .await;
        self.forget();
        let me = self.me.clone();
        main.read(|db| async move {
            let next = db.query::<Org>();
            let next = next.with_index(Org::by_next_wake, |q| q.eq(Org::server, me).gt(Org::next_wake, None));
            let next = next.first().await?;
            Ok(next.and_then(|org| org.next_wake))
        })
        .await
        .map(|next| next.into_iter().chain(remains).reduce(f64::min))
    }
}

/// [`crate::db::storage::keep_wal`] for the databases in an org's directory.
fn keep_wals(dir: &std::path::Path) -> Vec<rusqlite::Connection> {
    let keep = |file: &str| {
        crate::db::storage::keep_wal(&dir.join(file)).map_err(|e| tracing::debug!("closing an org: {e:#}")).ok()
    };
    ["data.db", "aux.db"].into_iter().filter_map(keep).collect()
}

/// The directory of `org`'s database.
fn org_dir(main: &App, org: &Org) -> crate::Result<PathBuf> {
    // Joined to a path, and deleted with it.
    let ok = org.dir.split_once('.').is_some_and(|(name, id)| valid_name(name) && valid_name(id));
    anyhow::ensure!(ok, "`{}` is not an org's directory", org.dir);
    Ok(main.dir().join("orgs").join(&org.dir))
}

/// Make the database of a new org, with the main one's table numbers: they are part of every id, so a user's id is
/// one in either.
async fn create(main: &App, dir: &std::path::Path) -> crate::Result<()> {
    let numbers =
        main.db().catalog().tables().filter(|t| t.def.is_some()).map(|t| (t.number, t.name.clone())).collect();
    let path = dir.join("data.db");
    tokio::task::spawn_blocking(move || {
        crate::ops::backup::create_private_file(&path).with_context(|| format!("creating {}", path.display()))?;
        drop(crate::db::storage::open_writer(&path)?);
        crate::ops::replicate::seed_tables(&path, &numbers)
    })
    .await?
}

/// The options an org's app opens with: the main app's, with places of its own.
fn org_options(main: &App, org: &Org) -> crate::AppOptions {
    let (name, dir) = (org.name.as_str(), org.dir.as_str());
    let mut options = main.options().clone();
    options.orgs = None;
    options.org = Some(OrgOf {
        name: name.into(),
        dir: dir.into(),
        main: main.downgrade(),
        mirror: Default::default(),
        busy: Default::default(),
    });
    options.org_server = None;
    // Written to here, whatever this server is to the main database.
    options.role = Default::default();
    options.ops.replication = keep::replication(main, dir);
    // `BackupTarget::for_app` has its place in the main app's.
    options.ops.backup_target = None;
    options.ops.restart = crate::ops::RestartHandle::new(Some(0));
    // Not for orgs: one analytics database is the main one's.
    options.olap = Default::default();
    options.prechecked_schema = None;
    let base = options.auth.public_url.as_deref().unwrap_or_default().trim_end_matches('/').to_string();
    options.auth.public_url = Some(format!("{base}/api/orgs/{name}"));
    if let Some(url) = &mut options.storage.public_url {
        *url = format!("{}/api/orgs/{name}", url.trim_end_matches('/'));
    }
    let under =
        |prefix: &str| if prefix.is_empty() { keep::under(dir) } else { format!("{prefix}/{}", keep::under(dir)) };
    match &mut options.storage.backend {
        StorageBackend::Local(None) => {}
        StorageBackend::Local(Some(path)) => *path = path.join("orgs").join(dir),
        StorageBackend::S3 { prefix, .. } | StorageBackend::Custom { prefix, .. } => *prefix = under(prefix),
    }
    options
}

impl App {
    /// The org this app is the database of; `None` for the main app.
    pub fn org(&self) -> Option<&str> {
        self.options().org.as_ref().map(|org| &*org.name)
    }

    /// The app with the accounts, sessions and settings: for an org's app the main one, else itself.
    pub fn main_app(&self) -> App {
        // Without the main app (it is stopping) an org's own: it has no sessions, so it accepts no token.
        self.options().org.as_ref().and_then(|org| org.main.upgrade()).unwrap_or_else(|| self.clone())
    }

    /// The app of the org `name`, opened if needed and kept open while the result is held. From the main app or
    /// another org's. A `UserError` `org_not_found` if there is none.
    pub async fn org_app(&self, name: &str) -> crate::Result<OrgApp> {
        let main = self.main_app();
        let registry = main.org_registry().context("this app has no orgs (RxFerrix::orgs)")?;
        Ok(registry.get(name).await?)
    }

    /// How many org databases are open, and were opened and closed.
    pub fn org_stats(&self) -> OrgStats {
        self.org_registry().map_or_else(Default::default, |r| OrgStats {
            open: r.config.max_open - r.places.available_permits(),
            opened: r.opened.load(Ordering::Relaxed),
            closed: r.closed.load(Ordering::Relaxed),
        })
    }

    /// Close every org's database; none is opened any more. `serve` calls it when it stops, before it closes the main one.
    pub async fn close_orgs(&self) {
        if let Some(registry) = self.org_registry() {
            registry.close_all().await;
        }
    }

    /// Start the task that opens orgs for their jobs and closes idle ones.
    pub(crate) fn start_orgs(&self) {
        if let Some(registry) = self.org_registry()
            && !registry.started.swap(true, Ordering::SeqCst)
        {
            tokio::spawn(mirror::follow(registry.clone(), self.downgrade()));
            if registry.config.failover.is_some()
                && let Ok(peers) = registry.peers(self)
            {
                tokio::spawn(peers.end_left(self.downgrade()));
            }
            if !registry.me.is_empty() {
                tokio::spawn(registry.clone().run());
                tokio::spawn(registry.clone().report());
                if self.options().role == Role::Primary {
                    tokio::spawn(failover::watch(registry.clone()));
                }
            }
        }
    }

    /// Whether `identity` may use this app: always, unless it is an org's and the app's access query says no. An error:
    /// not known here ([`Unconfirmed`](crate::error::Unconfirmed)).
    pub(crate) async fn admits(&self, identity: &Identity) -> crate::Result<bool> {
        match self.org() {
            Some(name) => admitted(&self.main_app(), name, identity).await,
            None => Ok(true),
        }
    }
}

/// The app's access query for `org`, to run in `main`.
fn question(main: App, org: &str) -> (App, String, crate::Result<Value>) {
    let (path, args) = match main.org_registry() {
        Some(r) => (r.config.access_path.clone(), (r.config.access_args)(org.to_string())),
        None => (String::new(), Err(anyhow::anyhow!("the server is stopping"))),
    };
    (main, path, args)
}

/// Whether the app's access query lets `identity` use the org `name`. Administrators always may.
async fn admitted(main: &App, name: &str, identity: &Identity) -> crate::Result<bool> {
    if identity.admin_id.is_some() {
        return Ok(true);
    }
    let (main, path, args) = question(main.clone(), name);
    let allowed = ask(&main, &path, args, identity).await;
    if !allowed {
        // (The query fails, too, on a server that has just stopped being the primary. That says nothing of the user.)
        main.db().gate().current().await?;
    }
    Ok(allowed)
}

async fn ask(main: &App, path: &str, args: crate::Result<Value>, identity: &Identity) -> bool {
    let Ok(args) = args else { return false };
    // As the client's own call would run (it can be one: the query is public). Answered from the query cache while a
    // socket of the same user watches it.
    match main.query_or_cached(path, args, identity, Origin::Client).await {
        QueryOutcome::Cached(hit) => *hit.value.value() == Value::Bool(true),
        QueryOutcome::Ran(run) => match run.result {
            Ok(value) => value == Value::Bool(true),
            Err(e) => {
                tracing::debug!(path, "the access query failed: {e:#}");
                false
            }
        },
    }
}

/// The error of a call by someone the app's access query doesn't let in.
pub(crate) fn denied() -> crate::Error {
    UserError::new("org_access_denied", "You have no access to this organization").into()
}

/// [`OrgSocket::enter`]: this server is stopping. New sockets still come from other servers, which pass them on.
pub(crate) const STOPPING: &str = "server_stopping";

/// [`OrgSocket::enter`]: another server has the org by now. The client finds it if it connects again.
pub(crate) const MOVED: &str = "org_moved";

/// A socket's org: open, for those let in, else not even opened (the socket is then served by the main app, which
/// refuses everything it asks for).
pub(crate) struct OrgSocket {
    main: WeakApp,
    name: String,
    identity: Identity,
    access: Access,
    org: Option<OrgApp>,
}

impl OrgSocket {
    /// An error: the org can't be opened (a message for the client).
    pub(crate) async fn enter(main: &App, name: String, identity: Identity) -> Result<OrgSocket, UserError> {
        let Some(access) = Access::enter(main, &name, &identity).await else {
            return Err(UserError::new(STOPPING, "The server is stopping"));
        };
        let unavailable = |message: &str| UserError::new("org_unavailable", message.to_string());
        let org = match (access.allowed, main.org_registry()) {
            (false, _) => None,
            (true, None) => return Err(UserError::new(STOPPING, "The server is stopping")),
            (true, Some(registry)) => match registry.get(&name).await {
                Ok(org) => {
                    if let Err(e) = welcome(&org.app, &identity).await {
                        tracing::error!(org = name, "copying a user's document failed: {e:#}");
                        return Err(unavailable("This organization is not available right now"));
                    }
                    Some(org)
                }
                Err(Refusal::NotFound) => return Err(unavailable("There is no such organization")),
                Err(Refusal::TooMany) => return Err(unavailable("The server is busy; try again")),
                Err(Refusal::Elsewhere(_)) => {
                    return Err(UserError::new(MOVED, "This organization is on another server"));
                }
                Err(Refusal::Stopping) => return Err(UserError::new(STOPPING, "The server is stopping")),
                Err(Refusal::Failed(e)) => {
                    tracing::error!(org = name, "an org can't be opened: {e:#}");
                    return Err(unavailable("This organization is not available right now"));
                }
            },
        };
        Ok(OrgSocket { main: main.downgrade(), name, identity, access, org })
    }

    /// The org's app, for those let in.
    pub(crate) fn app(&self) -> Option<App> {
        self.org.as_ref().map(|org| org.app.clone())
    }

    pub(crate) fn allowed(&self) -> bool {
        self.org.is_some() && self.access.allowed
    }

    /// The socket's identity is now `identity`. False: its access isn't what it was, and the socket has to end.
    pub(crate) async fn identify(&mut self, identity: &Identity) -> bool {
        if *identity == self.identity {
            return true;
        }
        let Some(main) = self.main.upgrade() else { return false };
        let before = self.access.allowed;
        let Some(access) = Access::enter(&main, &self.name, identity).await else { return false };
        self.access = access;
        if let Some(org) = self.org.as_ref().filter(|_| self.access.allowed)
            && let Err(e) = welcome(&org.app, identity).await
        {
            tracing::error!(org = self.name, "copying a user's document failed: {e:#}");
            return false;
        }
        self.identity = identity.clone();
        self.access.allowed == before
    }

    /// Resolves when the access has changed (true), or the org's database is being closed (false).
    pub(crate) async fn changed(socket: &mut Option<OrgSocket>) -> bool {
        let Some(OrgSocket { access, org, .. }) = socket else { return std::future::pending().await };
        let closed = async {
            match org {
                Some(org) => org.app.closed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = access.changed() => true,
            _ = closed => false,
        }
    }
}

/// Whether an identity may use an org: the access query, subscribed to in the main app.
struct Access {
    allowed: bool,
    /// `None`: nothing to watch (an administrator).
    watch: Option<(Connection, Arc<Mailbox>, tokio::sync::mpsc::Receiver<()>)>,
}

impl Access {
    /// Ask for `identity`, and wait for the first answer. `None`: this server can't tell, as it is stopping, or has just
    /// stopped being the primary.
    async fn enter(main: &App, name: &str, identity: &Identity) -> Option<Access> {
        if identity.admin_id.is_some() {
            return Some(Access { allowed: true, watch: None });
        }
        let (main, path, args) = question(main.clone(), name);
        let (Ok(args), Ok(mut watch)) = (args, main.subscriptions().connect().await) else { return None };
        let bytes = 64 + path.len();
        let add = QuerySetModification::Add { query_id: 0, udf_path: path, args, have: None };
        if watch.0.authenticate(1, identity.clone()).await.is_err()
            || watch.0.modify(1, vec![add], bytes).await.is_err()
        {
            return None;
        }
        let allowed = loop {
            if let Some(allowed) = Self::answer(&mut watch).await? {
                break allowed;
            }
        };
        if !allowed {
            main.db().gate().current().await.ok()?;
        }
        Some(Access { allowed, watch: Some(watch) })
    }

    /// Wait for the next update; the answer in it, if any. `None`: no more will come.
    async fn answer(
        (_, mailbox, doorbell): &mut (Connection, Arc<Mailbox>, tokio::sync::mpsc::Receiver<()>),
    ) -> Option<Option<bool>> {
        doorbell.recv().await?;
        let (updates, dropped) = mailbox.take();
        if dropped {
            return None;
        }
        Some(updates.into_iter().flat_map(|u| u.changed.into_values()).fold(None, |last, change| match change {
            StateModification::QueryUpdated { value, .. } => Some(*value.value() == Value::Bool(true)),
            StateModification::QueryFailed { .. } => Some(false),
            _ => last,
        }))
    }

    /// Resolves when the answer has changed.
    async fn changed(&mut self) {
        let Access { allowed, watch: Some(watch) } = self else { return std::future::pending().await };
        loop {
            match Self::answer(watch).await {
                Some(Some(now)) if now != *allowed => return,
                Some(_) => {}
                // Not watched any more: like a lost access.
                None => return,
            }
        }
    }
}

/// A response's body, which keeps the org open until it is sent.
struct Leased {
    body: Body,
    _lease: Arc<Lease>,
}

impl HttpBody for Leased {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, axum::Error>>> {
        std::pin::Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

/// The org a socket is for, in its upgrade request's extensions.
#[derive(Clone)]
pub(crate) struct SocketOrg(pub(crate) String);

/// `/api/orgs/{name}/api/...` (the prefix `/api/orgs` already taken off): the org's own router, but the main app's for
/// sign-in.
pub(crate) async fn forward(State(main): State<App>, mut request: Request) -> Response {
    let not_found = || Refusal::NotFound.into_response();
    let path = request.uri().path().trim_start_matches('/').to_string();
    let Some((name, rest)) = path.split_once('/') else { return not_found() };
    let Some(call) = rest.strip_prefix("api/") else { return not_found() };
    let target = match request.uri().query() {
        Some(query) => format!("/{rest}?{query}"),
        None => format!("/{rest}"),
    };
    let Ok(uri) = Uri::try_from(target) else { return not_found() };
    // (A client that speaks HTTP/2 names the host in the URI.)
    if !request.headers().contains_key(axum::http::header::HOST)
        && let Some(host) = request.uri().authority()
        && let Ok(host) = axum::http::HeaderValue::from_str(host.as_str())
    {
        request.headers_mut().insert(axum::http::header::HOST, host);
    }
    // What the outer router and its middleware left would confuse the inner one (its path parameters add up).
    let peer = request.extensions().get::<ConnectInfo<std::net::SocketAddr>>().cloned();
    let hops = request.extensions().get::<proxy::Hops>().copied();
    let upgrade = request.extensions_mut().remove::<hyper::upgrade::OnUpgrade>();
    request.extensions_mut().clear();
    if let Some(peer) = peer {
        request.extensions_mut().insert(peer);
    }
    if let Some(upgrade) = upgrade {
        request.extensions_mut().insert(upgrade);
    }
    if let Some(hops) = hops {
        request.extensions_mut().insert(hops);
    }
    *request.uri_mut() = uri;
    let there = format!("/api/orgs/{path}{}", request.uri().query().map_or(String::new(), |q| format!("?{q}")));
    let run = |router: Router, request: Request| async move {
        router.oneshot(request).await.unwrap_or_else(|never| match never {})
    };
    if call.starts_with("auth/") {
        return run(crate::server::auth_router(main), request).await;
    }
    if call.starts_with("admin/") {
        // Before the org is opened, as below.
        if main.options().api != crate::Api::Full {
            return not_found();
        }
        if let Err(failure) = crate::dashboard::http::require_admin(&main, request.headers()).await {
            return failure.into_response();
        }
    } else if !(matches!(call, "sync" | "health" | "query" | "mutation" | "action") || call.starts_with("storage/")) {
        return not_found();
    }
    let Some(registry) = main.org_registry().cloned() else { return not_found() };
    if !valid_name(name) {
        return not_found();
    }
    if matches!(call, "sync" | "health") {
        // The main app's: a socket says who it is once it is open, and only then is the org opened, if it is let in.
        match registry.elsewhere(&main, name).await {
            Ok(Some(server)) if call == "sync" => {
                if proxy::may_send_back(&request) {
                    return proxy::send_back(&server);
                }
                match proxy::pass_on(&main, server, &there, request).await {
                    Ok(response) => return response,
                    Err(ours) => request = *ours,
                }
            }
            Ok(_) => {}
            Err(refusal) => return refusal.into_response(),
        }
        request.extensions_mut().insert(SocketOrg(name.to_string()));
        return run(crate::server::org_socket_router(main), request).await;
    }
    let mut caller = None;
    if matches!(call, "query" | "mutation" | "action") {
        // Before the org is opened, so that only those let in can have it opened with a call.
        let identity = match crate::auth::http::identity_from_headers(&main, request.headers()).await {
            Ok(identity) => identity,
            Err(e) => return e.into_response(),
        };
        match admitted(&main, name, &identity).await {
            Ok(true) => {}
            Ok(false) => {
                let denied = denied();
                let user = UserError::of(&denied).expect("a user error");
                return AuthFailure::new(403, &user.code, user.message.clone()).into_response();
            }
            Err(_) => {
                let message = "Another server became the primary just now: the call did not run";
                return AuthFailure::new(503, "primary_unavailable", message).into_response();
            }
        }
        caller = Some(identity);
    }
    let org = match registry.get(name).await {
        Ok(org) => org,
        Err(Refusal::Elsewhere(server)) => {
            return proxy::pass_on(&main, server, &there, request).await.unwrap_or_else(|_| not_found());
        }
        Err(refusal) => return refusal.into_response(),
    };
    if let Some(identity) = caller
        && let Err(e) = welcome(&org.app, &identity).await
    {
        return Refusal::Failed(e).into_response();
    }
    let lease = org._lease.clone();
    let response = run(org.router.clone(), request).await;
    response.map(|body| Body::new(Leased { body, _lease: lease }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_safe_in_paths_and_urls() {
        for ok in ["a", "acme", "acme-2", "0", "a--b", &"x".repeat(63)] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in ["", ".", "..", "-a", "a-", "Acme", "a/b", "a.b", "a b", "ä", "a\0", "%2e", &"x".repeat(64)] {
            assert!(!valid_name(bad), "{bad:?}");
        }
    }
}
