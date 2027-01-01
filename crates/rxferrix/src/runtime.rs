//! The function runtime: the registry of functions, the three contexts, and [`App`], which runs functions against
//! the database.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::FutureExt;
use serde_json::Value;

use crate::db::dedup::IdempotencyKey;
use crate::db::query::{MutationDb, QueryDb, Source};
use crate::db::readset::ReadSet;
use crate::db::{Database, Snapshot};
use crate::error::{FunctionNotFound, MutationTimeout, QueryTimeout};
use crate::exec_log::{ExecTrace, LogRetention, Logs, StepKind, TraceStep};
use crate::guard::{Guard, GuardCtx, GuardedFunction, Origin};
use crate::private::{FUNCTIONS, FunctionDef, FunctionKind, Handler, QueryHandler, TABLES, Visibility, decode_output};
use crate::sync::subscriptions::{SubscriptionManager, SubscriptionStats};
use crate::{ActionFunction, MutationFunction, QueryFunction, TableDef};

// ---------------------------------------------------------------------------------------------------------------------
// Identity and contexts
// ---------------------------------------------------------------------------------------------------------------------

// `Identity` (who is calling) and `Auth` (`ctx.auth`) live in the auth module.
use crate::auth::identity::AuthDeps;
pub use crate::auth::{Auth, Identity};

/// Context of a query: read-only access to one consistent snapshot.
pub struct QueryCtx {
    pub db: QueryDb,
    pub auth: Auth,
    /// File storage: `get_url`, `get_metadata` (`crate::storage`).
    pub storage: crate::storage::QueryStorage,
    /// Environment variables, set from the dashboard; reading one makes the query depend on it (`crate::env`).
    pub env: crate::env::Env,
    org: Option<Arc<str>>,
    dev: bool,
}

impl QueryCtx {
    /// The name of the org whose database this is; `None` in the main one (`crate::orgs`).
    pub fn org(&self) -> Option<&str> {
        self.org.as_deref()
    }

    /// A query context over `db` (e.g. a mutation's transaction: a workflow's query steps), with no identity.
    pub(crate) fn internal(
        db: QueryDb,
        storage: crate::storage::QueryStorage,
        sbox: Arc<crate::auth::secretbox::SecretBox>,
        org: Option<Arc<str>>,
        dev: bool,
    ) -> QueryCtx {
        let env = crate::env::Env::in_db(db.share(), sbox);
        QueryCtx { db, auth: Auth::new(Identity::anonymous()), storage, env, org, dev }
    }

    /// The commit time (ms since the epoch) of the snapshot the query runs at. Deterministic per ts.
    ///
    /// It is not a reactive clock: a subscribed query reruns when what it read changes, not when time passes, so a
    /// result computed from `now()` (e.g. "expired") goes stale. Store the state instead and change it with a
    /// scheduled mutation (`ctx.scheduler.run_at`). A query that reads it is never answered from the query cache:
    /// its result depends on the time, not just the data.
    pub fn now(&self) -> f64 {
        self.db.time()
    }

    /// True when the app runs in dev mode (`rxferrix serve --dev`, and `TestApp`).
    pub fn is_dev(&self) -> bool {
        self.dev
    }
}

/// Context of a mutation: a serializable read-write transaction.
pub struct MutationCtx {
    pub db: MutationDb,
    pub auth: Auth,
    /// File storage: `generate_upload_url`, `get_url`, `get_metadata`, transactional `delete` (`crate::storage`).
    pub storage: crate::storage::MutationStorage,
    /// Schedule functions to run later; jobs are written in this mutation's transaction (`crate::scheduler`).
    pub scheduler: crate::scheduler::Scheduler,
    /// Start, cancel and signal workflows, in this mutation's transaction (`crate::workflow`).
    pub workflows: crate::workflow::Workflows,
    /// Environment variables, read in this mutation's transaction (`crate::env`).
    pub env: crate::env::Env,
    /// Delete users and end sessions, in this mutation's transaction (`crate::auth::users`).
    pub users: crate::auth::Users,
    /// Create and delete orgs, in this mutation's transaction (`crate::orgs`; main database only).
    pub orgs: crate::orgs::Orgs,
    org: Option<Arc<str>>,
    now: f64,
    dev: bool,
}

impl MutationCtx {
    /// The name of the org whose database this is; `None` in the main one (`crate::orgs`).
    pub fn org(&self) -> Option<&str> {
        self.org.as_deref()
    }

    /// The time (ms since the epoch) this mutation commits at.
    pub fn now(&self) -> f64 {
        self.now
    }

    /// True when the app runs in dev mode (`rxferrix serve --dev`, and `TestApp`).
    pub fn is_dev(&self) -> bool {
        self.dev
    }
}

/// Context of an action: no transaction; can call queries, mutations and other actions (including internal ones).
pub struct ActionCtx {
    pub auth: Auth,
    /// File storage: everything `MutationCtx::storage` has, plus `store` and `get` (`crate::storage`).
    pub storage: crate::storage::ActionStorage,
    /// Schedule functions to run later; takes effect immediately (`crate::scheduler`).
    pub scheduler: crate::scheduler::Scheduler,
    /// Start, cancel and signal workflows; takes effect immediately (`crate::workflow`).
    pub workflows: crate::workflow::Workflows,
    /// Read-only SQL over the analytics copy (`--olap`; [`crate::olap::Olap`]).
    pub olap: crate::olap::Olap,
    /// Environment variables, at their latest values (`crate::env`).
    pub env: crate::env::Env,
    pub(crate) app: App,
    identity: Identity,
}

impl ActionCtx {
    /// The name of the org whose database this is; `None` in the main one (`crate::orgs`).
    pub fn org(&self) -> Option<&str> {
        self.app.org()
    }

    /// The app of the org `name`, to run functions in its database: `ctx.org_app("acme").await?.mutation::<F>(args)`.
    /// Server code: nothing asks whether the caller may ([`crate::RxFerrix::orgs`]).
    pub async fn org_app(&self, name: &str) -> crate::Result<crate::orgs::OrgApp> {
        self.app.org_app(name).await
    }

    /// The app of the main database (itself, outside an org): `ctx.main_app().mutation::<record_usage>(args)`.
    pub fn main_app(&self) -> App {
        self.app.main_app()
    }

    /// True when the app runs in dev mode (`rxferrix serve --dev`, and `TestApp`).
    pub fn is_dev(&self) -> bool {
        self.app.options().dev
    }

    /// Run a query (public or internal) in its own snapshot: `ctx.run_query::<list>((x,))`.
    pub async fn run_query<F: QueryFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.typed_query::<F>(args.into(), &self.identity).await
    }

    /// Run a mutation (public or internal) in its own transaction. Its log lines also appear in this action's.
    pub async fn run_mutation<F: MutationFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        Ok(self.app.typed_mutation::<F>(args.into(), &self.identity).await?.0)
    }

    /// Run another action (public or internal).
    pub async fn run_action<F: ActionFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.typed_action::<F>(args.into(), &self.identity).await
    }

    /// The server's mailer, the one auth emails use (`--smtp-url`, `AuthConfig::mailer`, SMTP from the dashboard's
    /// settings; the dev log mailer in `--dev`), or `None` when email isn't configured.
    pub fn mailer(&self) -> Option<Arc<dyn crate::auth::Mailer>> {
        self.app.main_app().auth().mailer()
    }

    /// Send an email through the server's mailer: `ctx.send_email(Email::new(to, subject, text).html(html))`. A
    /// `UserError` `email_not_configured` when there is no mailer. From a mutation, schedule an action that sends
    /// (`ctx.scheduler.run_after::<send>(Duration::ZERO, ..)`), so nothing goes out unless the mutation commits; a
    /// workpool adds retries.
    pub async fn send_email(&self, email: crate::auth::Email) -> crate::Result<()> {
        let mailer = self.mailer().ok_or_else(|| {
            crate::Error::from(crate::UserError::new("email_not_configured", "Email is not configured on this server"))
        })?;
        crate::log::step("send email", mailer.send(email)).await
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------------------------------------------------

/// A registered function as listed for codegen and the `functions` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionInfo {
    pub path: String,
    pub kind: FunctionKind,
    pub visibility: Visibility,
    /// Refused unless the app runs in dev mode; generated into `devApi` rather than `api`.
    pub dev_only: bool,
    /// TS type of the args object.
    pub args_ts: String,
    /// TS type of the return value.
    pub output_ts: String,
    /// The fn's doc comment (empty without one), for the JSDoc of its generated reference.
    pub docs: String,
}

/// All functions registered through `__private::FUNCTIONS`, keyed by path.
pub struct Registry {
    by_path: BTreeMap<String, &'static FunctionDef>,
}

impl Registry {
    fn build(defs: &'static [FunctionDef]) -> Result<Registry, String> {
        let mut by_path = BTreeMap::new();
        for def in defs {
            let path = def.path();
            if by_path.insert(path.clone(), def).is_some() {
                return Err(format!("two functions are registered at path `{path}`"));
            }
        }
        Ok(Registry { by_path })
    }

    pub fn get(&self, path: &str) -> Option<&'static FunctionDef> {
        self.by_path.get(path).copied()
    }

    /// Every function definition with its path, sorted by path.
    pub(crate) fn defs(&self) -> impl Iterator<Item = (&str, &'static FunctionDef)> {
        self.by_path.iter().map(|(path, def)| (path.as_str(), *def))
    }

    /// Every function with its kind, visibility and TS signature, sorted by path.
    pub fn list(&self) -> Vec<FunctionInfo> {
        self.by_path
            .iter()
            .map(|(path, def)| {
                let (args_ts, output_ts) = (def.ts)();
                FunctionInfo {
                    path: path.clone(),
                    kind: def.handler.kind(),
                    visibility: def.visibility,
                    dev_only: def.dev_only,
                    args_ts,
                    output_ts,
                    docs: def.docs.to_string(),
                }
            })
            .collect()
    }
}

/// The global registry built from the linked-in functions.
pub fn registry() -> crate::Result<&'static Registry> {
    static REGISTRY: OnceLock<Result<Registry, String>> = OnceLock::new();
    REGISTRY.get_or_init(|| Registry::build(&FUNCTIONS)).as_ref().map_err(|e| anyhow::anyhow!("{e}"))
}

/// The table definitions linked into the binary.
pub fn registered_tables() -> Vec<TableDef> {
    TABLES.iter().map(|f| f()).collect()
}

// ---------------------------------------------------------------------------------------------------------------------
// App
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct AppOptions {
    /// Show real error messages to clients instead of "Server Error", and send functions' log lines to clients.
    pub dev: bool,
    /// Number of read-only connections: how many queries (and other reads) can run at once. Default: one and a half
    /// per core ([`crate::db::default_readers`], which has the measurements).
    pub readers: usize,
    /// Sign-in methods, token lifetimes, email and OAuth settings (`crate::auth`).
    pub auth: crate::auth::AuthConfig,
    /// A mutation still running after this long is rolled back with a [`MutationTimeout`] error. Default: 5s.
    /// Checked at `.await` points that suspend and at every database call (which never suspend): synchronous code
    /// between them is never preempted.
    pub mutation_timeout: Duration,
    /// A query still running after this long fails with a [`QueryTimeout`] error. Default: 30s. Checked like
    /// `mutation_timeout`.
    pub query_timeout: Duration,
    /// Open even if existing documents may not match changed table types (see `db::schema_check`).
    pub skip_schema_check: bool,
    /// The schema check already ran on this database (`serve --takeover` checked its copy before swapping it in):
    /// skip it and open these tables as migrating. Not for app code.
    #[doc(hidden)]
    pub prechecked_schema: Option<Vec<String>>,
    /// Retention of the execution log in `aux.db`. Default: 7 days or 200k rows.
    pub log_retention: LogRetention,
    /// File storage backend and limits (`crate::storage`). Default: `<dir>/storage`, 100 MiB uploads.
    pub storage: crate::storage::StorageConfig,
    /// Scheduled jobs and crons: concurrency, retention, declared crons (`crate::scheduler`).
    pub scheduler: crate::scheduler::SchedulerOptions,
    /// Operations: `/metrics` and the backup target (`crate::ops`).
    pub ops: crate::ops::OpsOptions,
    /// How long, and within how much memory, query results stay cached after their last subscriber leaves
    /// (`sync::subscriptions`, "Query cache").
    pub query_cache: QueryCacheOptions,
    /// Wait for each commit to reach the disk before answering (SQLite `synchronous = FULL`). Default: on. With group
    /// commit, one fsync covers a whole batch of mutations. Off (`NORMAL` in WAL mode), a process crash still loses
    /// nothing, but a power loss or OS crash may lose the last commits.
    pub fsync_commits: bool,
    /// The most memory, in bytes, the page cache of the connection all writes go through may use. Default: 32 MiB
    /// ([`crate::db::DEFAULT_WRITER_CACHE_SIZE`], which has the measurements); pages are only allocated as they are
    /// used.
    pub writer_cache_size: u64,
    /// Dev aid: now and then (at most once per this interval per query) run a query a second time in the same snapshot,
    /// and warn if the result differs (in the server log, and as a log line of the run, so in the execution log and,
    /// in dev mode, the client's console). Such a query depends on more than its arguments and the data it reads
    /// (`SystemTime::now()`, random numbers, `HashMap` order): its subscribers get updates for nothing and its cached
    /// results are wrong. Runs that read the time (`ctx.now()`, signed URLs) are not checked. Default: off;
    /// `rxferrix serve --dev` and [`TestApp`](crate::testing::TestApp) check every 10 s.
    pub determinism_check: Option<Duration>,
    /// The analytics copy and `ctx.olap` (`--olap`; [`crate::olap`]). Needs the `olap` cargo feature.
    pub olap: crate::olap::OlapOptions,
    /// Runs before every client call of a public function and can refuse it ([`crate::guard`]).
    pub guard: Option<Guard>,
    /// The most WebSockets open at once (`/api/sync`); past it, an upgrade is refused with 503 and the client
    /// retries. Every other limit is per socket: this bounds what all of them hold together. Default:
    /// [`DEFAULT_MAX_SOCKETS`]. `0`: no limit.
    pub max_sockets: usize,
    /// The most WebSockets one client IP may have open at once (the IP as the trusted proxy settings resolve it, and
    /// an IPv6 one by its /64, like the rate limits'), refused like [`AppOptions::max_sockets`]. `Some(0)`: no limit.
    /// Default (`None`): [`DEFAULT_MAX_SOCKETS_PER_IP`] for clients whose IP comes from a trusted proxy header, and no
    /// limit for the others: without one, the address may be a proxy's, which all of its clients share.
    pub max_sockets_per_ip: Option<usize>,
    /// Which of RxFerrix's own endpoints the server has ([`Api`]). Default: all of them.
    pub api: Api,
    /// A database per organization ([`crate::orgs`]). Default: none.
    pub orgs: Option<crate::orgs::OrgsConfig>,
    /// This server among several that share the orgs ([`crate::orgs::servers`]). Default: the only one.
    #[doc(hidden)]
    pub org_server: Option<crate::orgs::servers::ServerOptions>,
    /// Set on the app of an org. Not for app code.
    #[doc(hidden)]
    pub org: Option<crate::orgs::OrgOf>,
    /// Whether this server may have followers, or is one (`crate::ops::follow`; `--followers`, `--follow`).
    #[doc(hidden)]
    pub role: crate::ops::follow::Role,
    /// Its role may change: it is one of several servers that elect their primary (`crate::ops::cluster`; `--servers`).
    #[doc(hidden)]
    pub elects: bool,
}

/// RxFerrix's own endpoints ([`AppOptions::api`]). What a server doesn't have answers 404, as any unknown path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Api {
    /// All of them.
    #[default]
    Full,
    /// Nothing for administrators ([`RxFerrix::without_admin`](crate::RxFerrix::without_admin)): no dashboard, setup
    /// page or link, no `/api/admin/*`, and access tokens of administrators are refused.
    WithoutAdmin,
    /// Only `/api/health`, and `/metrics` when enabled ([`RxFerrix::without_api`](crate::RxFerrix::without_api)): nothing
    /// for administrators, and no WebSocket, function, sign-in or file endpoints.
    Off,
}

/// Default [`AppOptions::max_sockets`].
pub const DEFAULT_MAX_SOCKETS: usize = 10_000;

/// Default [`AppOptions::max_sockets_per_ip`], for clients whose IP comes from a trusted proxy header: a tenth of
/// [`DEFAULT_MAX_SOCKETS`], and room for an office behind one address.
pub const DEFAULT_MAX_SOCKETS_PER_IP: usize = 1_000;

/// [`AppOptions::determinism_check`] in `rxferrix serve --dev` and `TestApp`.
pub const DEV_DETERMINISM_CHECK: Duration = Duration::from_secs(10);

/// The query cache ([`AppOptions::query_cache`]). Live queries are always kept (their subscribers need them); these
/// bound the results kept for queries nobody watches any more, which serve the next subscriber, HTTP query or
/// `ctx.run_query` without running.
#[derive(Debug, Clone)]
pub struct QueryCacheOptions {
    /// An unwatched result is dropped after this long. Default: 30 minutes.
    pub idle_ttl: Duration,
    /// Memory (estimated) the unwatched results may take; the least recently used go first. Default: 64 MiB. `0`
    /// keeps none (results of live queries still serve HTTP queries and `ctx.run_query`).
    pub max_bytes: usize,
}

impl Default for QueryCacheOptions {
    fn default() -> Self {
        QueryCacheOptions { idle_ttl: Duration::from_secs(30 * 60), max_bytes: 64 << 20 }
    }
}

/// Default [`AppOptions::mutation_timeout`].
pub const DEFAULT_MUTATION_TIMEOUT: Duration = Duration::from_secs(5);
/// Default [`AppOptions::query_timeout`].
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(30);

impl Default for AppOptions {
    fn default() -> Self {
        AppOptions {
            dev: false,
            readers: crate::db::default_readers(),
            auth: Default::default(),
            mutation_timeout: DEFAULT_MUTATION_TIMEOUT,
            query_timeout: DEFAULT_QUERY_TIMEOUT,
            skip_schema_check: false,
            prechecked_schema: None,
            log_retention: LogRetention::default(),
            storage: Default::default(),
            scheduler: Default::default(),
            ops: Default::default(),
            query_cache: QueryCacheOptions::default(),
            fsync_commits: true,
            writer_cache_size: crate::db::DEFAULT_WRITER_CACHE_SIZE,
            determinism_check: None,
            olap: Default::default(),
            guard: None,
            max_sockets: DEFAULT_MAX_SOCKETS,
            max_sockets_per_ip: None,
            api: Api::Full,
            orgs: None,
            org: None,
            org_server: None,
            role: Default::default(),
            elects: false,
        }
    }
}

/// [`App::query_or_cached`]'s answer.
pub(crate) enum QueryOutcome {
    Cached(crate::sync::subscriptions::CacheHit),
    Ran(QueryRun),
}

/// The result of running a query: its value or error, what it read, the ts it ran at, and its log lines.
pub struct QueryRun {
    pub result: crate::Result<Value>,
    pub read_set: ReadSet,
    pub ts: u64,
    pub log_lines: Vec<String>,
    /// How much of the caller's identity the run read through `ctx.auth` (decides who may share the result).
    pub(crate) auth_deps: AuthDeps,
}

impl QueryRun {
    fn not_run(e: anyhow::Error, ts: u64) -> QueryRun {
        QueryRun { result: Err(e), read_set: ReadSet::new(), ts, log_lines: Vec::new(), auth_deps: AuthDeps::None }
    }
}

/// The result of running a mutation: `(value, commit ts)` or the error, and its log lines.
pub struct MutationRun {
    pub result: crate::Result<(Value, u64)>,
    pub log_lines: Vec<String>,
}

/// The result of running an action, and its log lines (including those of the functions it called).
pub struct ActionRun {
    pub result: crate::Result<Value>,
    pub log_lines: Vec<String>,
}

/// A running RxFerrix application: database + function registry. Cheap to clone.
#[derive(Clone)]
pub struct App {
    inner: Arc<AppInner>,
}

struct AppInner {
    db: Database,
    registry: &'static Registry,
    options: AppOptions,
    auth: crate::auth::AuthService,
    logs: Logs,
    dir: PathBuf,
    metrics: Arc<Metrics>,
    started_at: f64,
    storage: Arc<crate::storage::StorageService>,
    scheduler: crate::scheduler::SchedulerState,
    /// Started on first use (it needs a tokio runtime).
    subscriptions: OnceLock<SubscriptionManager>,
    /// The replicator, with `AppOptions::ops.replication` (`crate::ops::replicate`).
    replication: OnceLock<Arc<crate::ops::replicate::Replicator>>,
    /// The `backups` setting in effect (`crate::settings::backups`).
    backup_settings: std::sync::RwLock<Option<crate::settings::backups::StoredBackups>>,
    /// Set when the server shuts down ([`App::begin_close`]): long-lived connections end (WebSockets with close code
    /// 1012, "service restart"; the admin log stream).
    closing: tokio::sync::watch::Sender<bool>,
    /// Set first when the server shuts down ([`App::begin_drain`]): responses carry `Connection: close`.
    draining: std::sync::atomic::AtomicBool,
    /// With `AppOptions::determinism_check`.
    determinism: Option<crate::determinism::DeterminismCheck>,
    /// The analytics copy, with `AppOptions::olap.enabled` (`crate::olap`).
    olap: OnceLock<Arc<crate::olap::OlapService>>,
    /// The server that clients' mutations and actions run on, while this one follows it (`crate::ops::follow`).
    primary: OnceLock<crate::ops::follow::calls::Primary>,
    /// As the primary of servers that elect one: to see to which there are.
    leads: OnceLock<crate::ops::cluster::members::Leads>,
    /// Where uploaded files are sent ahead of their commits, on an elected primary (`crate::ops::follow::files`).
    file_spread: OnceLock<crate::ops::follow::files::Spread>,
    /// The slow lane of one-off queries ([`crate::read_lanes`]).
    read_lanes: crate::read_lanes::ReadLanes,
    /// Open WebSockets, against `AppOptions::max_sockets` (`crate::server`).
    socket_count: Arc<crate::server::SocketCount>,
    /// The orgs' apps, with `AppOptions::orgs`.
    orgs: Option<Arc<crate::orgs::Registry>>,
    /// `--dev`'s warnings about integers past 2^53 in results ([`crate::precision`]).
    unsafe_ints: crate::precision::UnsafeIntWarnings,
    /// The app's background tasks ([`App::spawn`]).
    tasks: std::sync::Mutex<tokio::task::JoinSet<()>>,
}

/// A weak handle on an [`App`], for background tasks that must not keep it alive.
#[derive(Clone)]
pub(crate) struct WeakApp(std::sync::Weak<AppInner>);

impl WeakApp {
    pub(crate) fn upgrade(&self) -> Option<App> {
        self.0.upgrade().map(|inner| App { inner })
    }
}

/// Live counters for the dashboard's overview (`App::metrics`). Sockets are counted by the WebSocket server; the
/// subscription counts are published by the subscription manager (`crate::sync::subscriptions`).
#[derive(Debug, Default)]
pub struct Metrics {
    sockets: AtomicU64,
    connections: AtomicU64,
    subscriptions: AtomicU64,
    shared_queries: AtomicU64,
    index_ranges: AtomicU64,
    rounds: AtomicU64,
    reruns: AtomicU64,
    last_round_reruns: AtomicU64,
    stale_runs: AtomicU64,
    holds: AtomicU64,
    idle_queries: AtomicU64,
    idle_bytes: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_evictions: AtomicU64,
    jobs: AtomicU64,
    /// Request and execution counters for `/metrics` (`crate::ops::metrics`).
    pub(crate) ops: crate::ops::metrics::Counters,
}

impl Metrics {
    /// Open WebSocket connections.
    pub fn sockets(&self) -> u64 {
        self.sockets.load(Ordering::Relaxed)
    }

    /// Live query subscriptions across all connections (`(connection, queryId)` pairs).
    pub fn subscriptions(&self) -> u64 {
        self.subscriptions.load(Ordering::Relaxed)
    }

    /// Distinct shared queries: each runs once per invalidation, however many subscriptions it serves.
    pub fn shared_queries(&self) -> u64 {
        self.shared_queries.load(Ordering::Relaxed)
    }

    /// All subscription manager counters.
    pub fn subscription_stats(&self) -> SubscriptionStats {
        SubscriptionStats {
            connections: self.connections.load(Ordering::Relaxed),
            shared_queries: self.shared_queries(),
            subscriptions: self.subscriptions(),
            index_ranges: self.index_ranges.load(Ordering::Relaxed),
            rounds: self.rounds.load(Ordering::Relaxed),
            reruns: self.reruns.load(Ordering::Relaxed),
            last_round_reruns: self.last_round_reruns.load(Ordering::Relaxed),
            stale_runs: self.stale_runs.load(Ordering::Relaxed),
            holds: self.holds.load(Ordering::Relaxed),
            idle_queries: self.idle_queries.load(Ordering::Relaxed),
            idle_bytes: self.idle_bytes.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_evictions: self.cache_evictions.load(Ordering::Relaxed),
            jobs: self.jobs.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn socket_opened(&self) {
        self.sockets.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn socket_closed(&self) {
        self.sockets.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn set_subscription_counts(
        &self,
        connections: u64,
        shared_queries: u64,
        subscriptions: u64,
        ranges: u64,
    ) {
        self.connections.store(connections, Ordering::Relaxed);
        self.shared_queries.store(shared_queries, Ordering::Relaxed);
        self.subscriptions.store(subscriptions, Ordering::Relaxed);
        self.index_ranges.store(ranges, Ordering::Relaxed);
    }

    pub(crate) fn set_idle_cache(&self, queries: u64, bytes: u64) {
        self.idle_queries.store(queries, Ordering::Relaxed);
        self.idle_bytes.store(bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_cache_lookup(&self, hit: bool) {
        let counter = if hit { &self.cache_hits } else { &self.cache_misses };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn set_jobs(&self, jobs: u64) {
        self.jobs.store(jobs, Ordering::Relaxed);
    }

    pub(crate) fn record_cache_evictions(&self, n: u64) {
        self.cache_evictions.fetch_add(n, Ordering::Relaxed);
    }

    /// Count reruns as a batch *starts*: its results can reach clients before the round ends, and the counter must
    /// never lag behind results a client has already seen.
    pub(crate) fn add_reruns(&self, reruns: u64) {
        self.reruns.fetch_add(reruns, Ordering::Relaxed);
    }

    pub(crate) fn record_round(&self, reruns: u64) {
        self.rounds.fetch_add(1, Ordering::Relaxed);
        self.last_round_reruns.store(reruns, Ordering::Relaxed);
    }

    /// A run finished with a result that commits had invalidated meanwhile.
    pub(crate) fn record_stale_run(&self) {
        self.stale_runs.fetch_add(1, Ordering::Relaxed);
    }

    /// New generations are held for a starving connection.
    pub(crate) fn record_hold(&self) {
        self.holds.fetch_add(1, Ordering::Relaxed);
    }
}

impl App {
    /// Open the database in `dir` (`data.db`, plus `aux.db` for the execution log) and reconcile it with the tables
    /// linked into the binary. Fails if existing documents don't match changed table types (see
    /// [`AppOptions::skip_schema_check`]).
    pub async fn open(dir: impl AsRef<Path>, options: AppOptions) -> crate::Result<App> {
        crate::log::ensure_installed();
        // A commit that the others don't get would make its history another one than theirs, and nobody would notice.
        anyhow::ensure!(
            options.elects || options.org.is_some() || !crate::ops::cluster::is_one(dir.as_ref()),
            "this is the data directory of one of several servers (--servers), which all have the same database: do it \
             in the dashboard, or on the running servers. (If too few of them are left: `servers begin`.) To have the \
             database by itself from now on, delete {}",
            dir.as_ref().join(crate::ops::cluster::FILE).display()
        );
        let registry = registry()?;
        let tables = registered_tables();
        let migrations = crate::migrations::declared(&tables)?;
        let dir = dir.as_ref().to_path_buf();
        let data_dir = dir.clone();
        let auth = match &options.org {
            Some(org) => {
                crate::ops::backup::create_private_dir_all(&dir)?;
                let main = org.main.upgrade().context("the app of this org has been dropped")?;
                main.auth().for_org(&org.dir, options.auth.clone(), options.dev)?
            }
            None => crate::auth::AuthService::new(&dir, options.auth.clone(), options.dev)?,
        };
        let scheduler = crate::scheduler::SchedulerState::new(&options)?;
        let open_options = crate::db::OpenOptions {
            readers: options.readers,
            skip_schema_check: options.skip_schema_check,
            // Replication and the analytics copy read every commit from the very first one in the journal
            // (`crate::ops::replicate`, `crate::olap`).
            journal: options.ops.replication.is_some()
                || options.olap.enabled
                || options.role == crate::ops::follow::Role::Primary
                || options.elects
                || crate::orgs::standby::may_have_one(&options),
            fsync_commits: options.fsync_commits,
            writer_cache_size: options.writer_cache_size,
            prechecked: options.prechecked_schema.clone(),
            scratch: false,
        };
        let retention = options.log_retention.clone();
        let (db, logs) = tokio::task::spawn_blocking(move || -> crate::Result<_> {
            let db = Database::open_with_migrations(&dir, &tables, &open_options, &migrations)?;
            let aux = dir.join("aux.db");
            crate::ops::backup::create_private_file(&aux)?;
            let logs = Logs::open(&aux, retention)?;
            Ok((db, logs))
        })
        .await??;
        // Before anything releases journal rows: each active consumer holds back the rows it hasn't read.
        db.journal().set_consumer(crate::db::journal::Consumer::Replication, options.ops.replication.is_some());
        db.journal().set_consumer(crate::db::journal::Consumer::Olap, options.olap.enabled);
        let started_at = crate::db::wall_clock_ms();
        let metrics = Arc::new(Metrics::default());
        let subscriptions = OnceLock::new();
        let determinism = options.determinism_check.map(crate::determinism::DeterminismCheck::new);
        let public_url = options.auth.public_url.clone();
        let mut storage_config = options.storage.clone();
        if storage_config.keep_deleted.is_none()
            && let Some(replication) = &options.ops.replication
        {
            // Point-in-time restores reach `--replicate-keep` back: deleted files' blobs must too.
            storage_config.keep_deleted = Some(replication.keep);
        }
        let storage = crate::storage::StorageService::new(
            &data_dir,
            storage_config,
            public_url.as_deref(),
            auth.keys.storage_keys(),
            db.shared_clock(),
            options.fsync_commits,
        )?;
        let storage = Arc::new(storage);
        let readers = db.readers();
        // The orgs' sockets count with the main app's.
        let socket_count = match options.org.as_ref().and_then(|org| org.main.upgrade()) {
            Some(main) => main.inner.socket_count.clone(),
            None => Default::default(),
        };
        let orgs = options
            .orgs
            .clone()
            .map(|config| Arc::new(crate::orgs::Registry::new(config, crate::orgs::servers::me(&options))));
        let app = App {
            inner: Arc::new(AppInner {
                db,
                registry,
                options,
                auth,
                logs,
                dir: data_dir,
                metrics,
                started_at,
                storage,
                scheduler,
                subscriptions,
                replication: OnceLock::new(),
                backup_settings: std::sync::RwLock::new(None),
                closing: tokio::sync::watch::channel(false).0,
                draining: std::sync::atomic::AtomicBool::new(false),
                determinism,
                olap: OnceLock::new(),
                primary: OnceLock::new(),
                leads: OnceLock::new(),
                file_spread: OnceLock::new(),
                read_lanes: crate::read_lanes::ReadLanes::new(readers),
                socket_count,
                orgs,
                unsafe_ints: Default::default(),
                tasks: Default::default(),
            }),
        };
        if let Some(orgs) = &app.inner.orgs {
            orgs.set_main(&app);
        }
        if app.options().role == crate::ops::follow::Role::Follower {
            if app.options().elects {
                // For the others, when this server is the primary.
                crate::ops::follow::begin_journal(&app).await?;
                app.db().gate().follow();
            }
            // The other server did all of this, and its copy has it.
            app.db().set_following();
            app.auth().reload_settings(&app).await?;
            // Of its own, for when this one is the primary.
            if app.options().elects
                && let Some(o) = crate::olap::start(&app).await?
            {
                let _ = app.inner.olap.set(o);
            }
            return Ok(app);
        }
        // Before anything commits: followers get every commit from here on.
        crate::ops::follow::begin_journal(&app).await?;
        crate::orgs::standby::begin_journal(&app).await?;
        crate::storage::service::ensure_schema(&app).await?;
        crate::migrations::startup(&app).await?;
        crate::auth::start(&app).await?;
        // The `backups` setting: its destination, and the `rxferrix-backup` cron unless the command line declares it.
        let stored = crate::settings::load(&app).await?;
        crate::settings::backups::apply(&app, stored.backups.as_ref()).await?;
        // Last, so the replicator's first snapshot is taken after the startup commits above (system crons, migration and
        // auth bookkeeping). They are journaled either way (journaling is on from `Database::open`); starting earlier
        // only made whether they land in the first snapshot or in its first segment depend on timing.
        if let Some(o) = crate::olap::start(&app).await? {
            let _ = app.inner.olap.set(o);
        }
        if let Some(r) = crate::ops::replicate::start(&app, app.downgrade())? {
            let _ = app.inner.replication.set(r);
        }
        Ok(app)
    }

    pub(crate) fn org_registry(&self) -> Option<&Arc<crate::orgs::Registry>> {
        self.inner.orgs.as_ref()
    }

    pub(crate) fn downgrade(&self) -> WeakApp {
        WeakApp(Arc::downgrade(&self.inner))
    }

    pub(crate) fn set_file_spread(&self, spread: crate::ops::follow::files::Spread) {
        let _ = self.inner.file_spread.set(spread);
    }

    pub(crate) fn file_spread(&self) -> Option<&crate::ops::follow::files::Spread> {
        self.inner.file_spread.get()
    }

    /// A file has been written, and its document will be: what the other servers must have for that, they get now.
    pub(crate) async fn spread_file(&self, id: crate::id::DocId, size: u64) {
        if let Some(spread) = self.file_spread() {
            spread.send(&id.encode(), size).await;
        }
    }

    /// The analytics copy, when the app runs with `AppOptions::olap.enabled` (`--olap`).
    pub fn olap(&self) -> Option<&Arc<crate::olap::OlapService>> {
        self.inner.olap.get()
    }

    /// The replicator, when the app runs with `AppOptions::ops.replication` (`--replicate-to`).
    #[doc(hidden)] // internal (the replicator lives in a hidden module)
    pub fn replication(&self) -> Option<&Arc<crate::ops::replicate::Replicator>> {
        self.inner.replication.get()
    }

    /// File storage (blob store, upload URLs, sweep).
    pub fn storage(&self) -> &Arc<crate::storage::StorageService> {
        &self.inner.storage
    }

    /// The data directory (`data.db`, `aux.db`, `auth_secret.key`).
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Connection and subscription counters.
    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    /// The shared subscription manager behind every sync connection (started on first use).
    pub fn subscriptions(&self) -> &SubscriptionManager {
        self.inner.subscriptions.get_or_init(|| SubscriptionManager::spawn(self, self.inner.metrics.clone()))
    }

    /// The subscription manager's counters: connections, shared queries, subscriptions, rounds and reruns.
    pub fn subscription_stats(&self) -> SubscriptionStats {
        self.inner.metrics.subscription_stats()
    }

    /// When this `App` was opened (ms since the epoch).
    pub fn started_at(&self) -> f64 {
        self.inner.started_at
    }

    pub fn db(&self) -> &Database {
        &self.inner.db
    }

    /// The execution log (`aux.db`): query, live tail and per-function stats.
    pub fn logs(&self) -> &Logs {
        &self.inner.logs
    }

    pub fn options(&self) -> &AppOptions {
        &self.inner.options
    }

    pub fn registry(&self) -> &'static Registry {
        self.inner.registry
    }

    /// The scheduler's in-memory state (the runner itself is in `crate::scheduler`).
    pub(crate) fn scheduler_state(&self) -> &crate::scheduler::SchedulerState {
        &self.inner.scheduler
    }

    /// The `backups` setting in effect (destination and schedule; `crate::settings::backups`).
    pub(crate) fn backup_settings(&self) -> Option<crate::settings::backups::StoredBackups> {
        self.inner.backup_settings.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn set_backup_settings(&self, settings: Option<crate::settings::backups::StoredBackups>) {
        *self.inner.backup_settings.write().unwrap_or_else(|e| e.into_inner()) = settings;
    }

    /// The server is about to stop: responses ask clients to close their connections (`Connection: close`), so
    /// keep-alive connections end cleanly before the listener stops. `serve` drains briefly before stopping.
    pub fn begin_drain(&self) {
        self.inner.draining.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether [`App::begin_drain`] was called.
    pub fn is_draining(&self) -> bool {
        self.inner.draining.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The server is shutting down: WebSockets close with code 1012 ("service restart", so clients reconnect at
    /// once instead of backing off) and the admin log streams end. `serve` calls it when it stops accepting.
    pub fn begin_close(&self) {
        self.inner.closing.send_replace(true);
    }

    /// Whether [`App::begin_close`] was called.
    pub(crate) fn is_closing(&self) -> bool {
        *self.inner.closing.borrow()
    }

    /// Resolves once [`App::begin_close`] was called.
    pub async fn closed(&self) {
        let mut rx = self.inner.closing.subscribe();
        let _ = rx.wait_for(|closing| *closing).await;
    }

    /// Run `task` in the background for as long as the server runs: a service started from
    /// [`crate::RxFerrix::on_start`]. It should end once [`App::closed`] resolves; `serve` waits a while for it (it may
    /// still run functions then) before it seals the database, and drops it if it hasn't ended by then. A task that
    /// panics is logged.
    pub fn spawn<F>(&self, task: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.inner.tasks.lock().unwrap_or_else(|e| e.into_inner());
        // Reap finished tasks, so short ones don't pile up.
        while let Some(done) = tasks.try_join_next() {
            log_task_end(done);
        }
        tasks.spawn(task);
    }

    /// Wait up to `grace` for the tasks of [`App::spawn`] to end (after [`App::begin_close`]), then drop the rest.
    pub(crate) async fn stop_tasks(&self, grace: Duration) {
        let mut tasks = std::mem::take(&mut *self.inner.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        let all_done = tokio::time::timeout(grace, async {
            while let Some(done) = tasks.join_next().await {
                log_task_end(done);
            }
        })
        .await;
        if all_done.is_err() {
            tracing::warn!(
                left = tasks.len(),
                "background tasks still running {grace:?} after shutdown; dropping them"
            );
            tasks.shutdown().await;
        }
    }

    /// Reads at `snapshot`.
    pub(crate) fn db_at(&self, snapshot: Arc<Snapshot>) -> QueryDb {
        QueryDb::new(Source::Snapshot(snapshot), self.db().catalog().clone())
    }

    /// Reads at the latest snapshot.
    pub(crate) async fn latest_db(&self) -> crate::Result<QueryDb> {
        Ok(self.db_at(self.db().snapshot().await?))
    }

    /// Run `f` against the latest snapshot.
    pub(crate) async fn read<R, F, Fut>(&self, f: F) -> crate::Result<R>
    where
        F: FnOnce(QueryDb) -> Fut,
        Fut: Future<Output = crate::Result<R>>,
    {
        let snapshot = self.db().snapshot().await?;
        let ts = snapshot.ts;
        let read = f(self.db_at(snapshot)).await?;
        self.db().settled(ts).await?;
        Ok(read)
    }

    /// Run `f` in one write transaction (not a registered function: no execution log entry); commit when it returns
    /// `Ok`. Outcomes that must still persist writes (a failed code attempt, a revoked session) are returned as `Ok`
    /// values, not errors.
    pub(crate) async fn write<R, F, Fut>(&self, f: F) -> crate::Result<R>
    where
        F: FnOnce(MutationDb) -> Fut,
        Fut: Future<Output = crate::Result<R>>,
    {
        let txn = self.db().begin_write().await?;
        match f(MutationDb::new(txn.clone())).await {
            Ok(v) => {
                txn.commit_with(|_, _| Ok(())).await?;
                Ok(v)
            }
            Err(e) => {
                txn.rollback();
                self.db().all_settled().await.and(Err(e))
            }
        }
    }

    /// The key that seals environment variables (`crate::env`), for a context. An org's are copies of the main app's.
    pub(crate) fn env_box(&self) -> Arc<crate::auth::secretbox::SecretBox> {
        self.main_app().auth().keys.secret_box().clone()
    }

    /// Auth state and operations (token validation, sign-in, admins).
    pub fn auth(&self) -> &crate::auth::AuthService {
        &self.inner.auth
    }

    /// Whether a client may run the query at `path` (public, and not dev-only outside dev mode).
    pub(crate) fn client_may_query(&self, path: &str) -> bool {
        self.lookup(path, FunctionKind::Query, Origin::Client).is_ok()
    }

    /// Set once, when this server starts to follow another one (`crate::ops::follow`).
    pub(crate) fn primary(&self) -> &OnceLock<crate::ops::follow::calls::Primary> {
        &self.inner.primary
    }

    /// Set on the primary of several servers that elect it.
    pub(crate) fn leads(&self) -> &OnceLock<crate::ops::cluster::members::Leads> {
        &self.inner.leads
    }

    /// Look up a function of `kind`. Internal functions are only found when `origin` allows them; dev-only functions
    /// are refused (whoever calls) unless the app runs in dev mode.
    fn lookup(&self, path: &str, kind: FunctionKind, origin: Origin) -> crate::Result<&'static FunctionDef> {
        let def = self
            .inner
            .registry
            .get(path)
            .filter(|d| origin.allows_internal() || d.visibility == Visibility::Public)
            .ok_or_else(|| {
                FunctionNotFound::new("function_not_found", format!("Could not find public function for '{path}'"))
            })?;
        if def.dev_only && !self.options().dev {
            return Err(FunctionNotFound::new(
                "dev_only",
                format!("'{path}' is a dev-only function: it only runs when the server is started with --dev"),
            )
            .into());
        }
        // Without orgs (a test of an org's functions on a plain app) they run in the one database there is.
        let (in_org, has_orgs) = (self.org().is_some(), self.inner.orgs.is_some());
        let elsewhere = match crate::private::is_system_path(path) {
            true => in_org && crate::private::main_only(path),
            false => (in_org || has_orgs) && def.org != in_org,
        };
        if elsewhere {
            let message = match def.org {
                true => format!("'{path}' runs in an org's database: call it on /api/orgs/<name>"),
                false if crate::private::is_system_path(path) => {
                    format!("'{path}' runs in the main database, not in an org's: call it on the main server URL")
                }
                false => format!("'{path}' runs in the main database, not in an org's (it isn't marked `org`)"),
            };
            return Err(FunctionNotFound::new("wrong_database", message).into());
        }
        if def.handler.kind() != kind {
            return Err(FunctionNotFound::new(
                "function_not_found",
                format!(
                    "Trying to execute '{path}' as a {}, but it is defined as a {}",
                    kind.as_str(),
                    def.handler.kind().as_str()
                ),
            )
            .into());
        }
        Ok(def)
    }

    /// Run a public query at the latest snapshot.
    pub async fn run_query(&self, path: &str, args: Value, identity: &Identity) -> QueryRun {
        self.call_query(path, args, identity, Origin::Client).await
    }

    /// Run a public mutation; returns its result and commit ts.
    pub async fn run_mutation(&self, path: &str, args: Value, identity: &Identity) -> crate::Result<(Value, u64)> {
        self.execute_mutation(path, args, identity, None).await.result
    }

    /// Run a public mutation, returning its log lines too. With an `idempotency_key`, a key seen in the last ~10
    /// minutes returns the recorded response without running the mutation again (see `db::dedup`).
    pub async fn execute_mutation(
        &self,
        path: &str,
        args: Value,
        identity: &Identity,
        idempotency_key: Option<&IdempotencyKey>,
    ) -> MutationRun {
        match self.primary().get() {
            Some(primary) => primary.mutation(self, path, args, identity, idempotency_key).await,
            None => self.call_mutation(path, args, identity, Origin::Client, idempotency_key).await,
        }
    }

    /// Run a public action.
    pub async fn run_action(&self, path: &str, args: Value, identity: &Identity) -> crate::Result<Value> {
        self.execute_action(path, args, identity).await.result
    }

    /// Run a public action, returning its log lines too.
    pub async fn execute_action(&self, path: &str, args: Value, identity: &Identity) -> ActionRun {
        match self.primary().get() {
            Some(primary) => primary.action(self, path, args, identity).await,
            None => self.call_action(path, args, identity, Origin::Client).await,
        }
    }

    /// Run a query by its typed reference (internal functions allowed): `app.query::<list>((x,))`.
    pub async fn query<F: QueryFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.typed_query::<F>(args.into(), &Identity::default()).await
    }

    /// Run a mutation by its typed reference (internal functions allowed).
    pub async fn mutation<F: MutationFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        Ok(self.typed_mutation::<F>(args.into(), &Identity::default()).await?.0)
    }

    /// Run an action by its typed reference (internal functions allowed).
    pub async fn action<F: ActionFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.typed_action::<F>(args.into(), &Identity::default()).await
    }

    pub(crate) fn typed_query<F: QueryFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
    ) -> impl Future<Output = crate::Result<F::Output>> + Send {
        self.typed_query_from::<F>(args, identity, Origin::Server)
    }

    pub(crate) async fn typed_query_from<F: QueryFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
        origin: Origin,
    ) -> crate::Result<F::Output> {
        match self.query_or_cached(&F::path(), serde_json::to_value(args)?, identity, origin).await {
            // From the value, not its JSON: a second format to decode would compile a second decoder of every output.
            QueryOutcome::Cached(hit) => Ok(decode_output(hit.value.value())?),
            QueryOutcome::Ran(run) => Ok(decode_output(&run.result?)?),
        }
    }

    /// A query's result from the query cache when it holds one valid at the latest commit (`sync::subscriptions`,
    /// "Query cache"), else a run. For callers that only need the result: HTTP queries and `ctx.run_query`. A cached
    /// answer is not an execution (no execution log entry).
    pub(crate) async fn query_or_cached(
        &self,
        path: &str,
        args: Value,
        identity: &Identity,
        origin: Origin,
    ) -> QueryOutcome {
        // Visibility first: a cached result of an internal query must not reach a public caller.
        let def = self.lookup(path, FunctionKind::Query, origin);
        if def.is_ok() {
            let latest = self.db().write_log().latest();
            let hit = self.subscriptions().cache().get(path, &args, identity, latest);
            self.inner.metrics.record_cache_lookup(hit.is_some());
            if let Some(hit) = hit
                && self.db().gate().current().await.is_ok()
            {
                return QueryOutcome::Cached(hit);
            }
        }
        // A run that skipped the guard (server code) must not answer a client's call later, which would skip it too.
        let unguarded = def.as_ref().is_ok_and(|d| {
            self.options().guard.is_some()
                && Origin::Client.guarded(path, d.visibility)
                && !origin.guarded(path, d.visibility)
        });
        // Only results a client may subscribe to are shared: an internal query's must stay with server code.
        let public = def.as_ref().is_ok_and(|d| d.visibility == Visibility::Public);
        if !public || unguarded {
            return QueryOutcome::Ran(self.call_query(path, args, identity, origin).await);
        }
        let run = self.call_query(path, args.clone(), identity, origin).await;
        self.subscriptions().offer(path, &args, identity, &run);
        QueryOutcome::Ran(run)
    }

    pub(crate) fn typed_mutation<F: MutationFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
    ) -> impl Future<Output = crate::Result<(F::Output, u64)>> + Send {
        self.typed_mutation_from::<F>(args, identity, Origin::Server)
    }

    pub(crate) async fn typed_mutation_from<F: MutationFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
        origin: Origin,
    ) -> crate::Result<(F::Output, u64)> {
        let (path, args) = (F::path(), serde_json::to_value(args)?);
        let (out, ts) = match self.primary().get() {
            Some(primary) => primary.server_call(self, &path, args, identity, true).await?,
            None => self.call_mutation(&path, args, identity, origin, None).await.result?,
        };
        Ok((decode_output(&out)?, ts))
    }

    pub(crate) fn typed_action<F: ActionFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
    ) -> impl Future<Output = crate::Result<F::Output>> + Send {
        self.typed_action_from::<F>(args, identity, Origin::Server)
    }

    pub(crate) async fn typed_action_from<F: ActionFunction>(
        &self,
        args: F::Args,
        identity: &Identity,
        origin: Origin,
    ) -> crate::Result<F::Output> {
        let (path, args) = (F::path(), serde_json::to_value(args)?);
        let out = match self.primary().get() {
            Some(primary) => primary.server_call(self, &path, args, identity, false).await?.0,
            None => self.call_action(&path, args, identity, origin).await.result?,
        };
        Ok(decode_output(&out)?)
    }

    fn org_name(&self) -> Option<Arc<str>> {
        self.options().org.as_ref().map(|org| org.name.clone())
    }

    /// The guard to run for a call of `def` at `path` from `origin`, if any ([`crate::guard`]).
    fn guard_for(&self, def: &FunctionDef, path: &str, origin: Origin) -> Option<(Guard, GuardedFunction)> {
        let guard = self.options().guard.as_ref().filter(|_| origin.guarded(path, def.visibility))?;
        Some((guard.clone(), GuardedFunction::new(path, def.handler.kind())))
    }

    /// The slow lane of reads ([`crate::read_lanes`]).
    pub(crate) fn read_lanes(&self) -> &crate::read_lanes::ReadLanes {
        &self.inner.read_lanes
    }

    pub(crate) fn socket_count(&self) -> &crate::server::SocketCount {
        &self.inner.socket_count
    }

    pub(crate) async fn call_query(&self, path: &str, args: Value, identity: &Identity, origin: Origin) -> QueryRun {
        let lanes = &self.inner.read_lanes;
        let _slow = lanes.enter(path).await;
        let snapshot = match self.db().snapshot().await {
            Ok(s) => s,
            Err(e) => return QueryRun::not_run(e, 0),
        };
        let started = Instant::now();
        let run = self.query_in_snapshot(&snapshot, path, args, identity, origin).await;
        let ts = snapshot.ts;
        drop(snapshot);
        if let Err(e) = self.db().settled(ts).await {
            return QueryRun::not_run(e, ts);
        }
        if self.lookup(path, FunctionKind::Query, origin).is_ok() {
            lanes.record(path, started.elapsed());
        }
        run
    }

    /// Run a query in an existing snapshot. Several of these may run concurrently on the same snapshot.
    pub(crate) async fn query_in_snapshot(
        &self,
        snapshot: &Arc<Snapshot>,
        path: &str,
        args: Value,
        identity: &Identity,
        origin: Origin,
    ) -> QueryRun {
        let ts = snapshot.ts;
        let def = match self.lookup(path, FunctionKind::Query, origin) {
            Ok(d) => d,
            Err(e) => return QueryRun::not_run(e, ts),
        };
        let guard = self.guard_for(def, path, origin);
        let Handler::Query(handler) = def.handler else { unreachable!("kind checked by lookup") };
        let (auth, auth_access) = Auth::tracked(identity.clone());
        let ctx = self.query_ctx(snapshot, auth);
        let read_set = ctx.db.read_set_handle();
        let exec = Execution::start(path, FunctionKind::Query, identity, &args);
        let check = self.inner.determinism.as_ref().filter(|c| c.due(path));
        let rerun_args = check.map(|_| args.clone());
        let guarded = self.guarded_query(guard.clone(), &ctx);
        let (result, crate::log::Captured { lines: mut log_lines, trace }) =
            crate::log::capture(exec.started, exec.system(), self.run_query_handler(handler, ctx, args, path, guarded))
                .await;
        let elapsed = exec.started.elapsed();
        let read_set = std::mem::take(&mut *read_set.lock().unwrap_or_else(|e| e.into_inner()));
        if let (Some(check), Some(args)) = (check, rerun_args)
            && !read_set.reads_clock()
        {
            check.start(path);
            let ctx = self.query_ctx(snapshot, Auth::new(identity.clone()));
            let guarded = self.guarded_query(guard, &ctx);
            let again = crate::log::discard(self.run_query_handler(handler, ctx, args, path, guarded)).await;
            if let Some(warning) = crate::determinism::compare(path, ts, &result, &again) {
                tracing::warn!(path, ts, "{warning}");
                log_lines.push(format!("[WARN] {warning}"));
            }
        }
        self.inner.unsafe_ints.check(self.options().dev, origin, path, result.as_ref().ok(), &mut log_lines);
        exec.finish_timed(self, &result, &log_lines, trace, elapsed);
        QueryRun { result, read_set, ts, log_lines, auth_deps: auth_access.deps() }
    }

    /// The guard of a query run, with its context: the query's snapshot and `Auth` (reads count as the query's).
    fn guarded_query(
        &self,
        guard: Option<(Guard, GuardedFunction)>,
        ctx: &QueryCtx,
    ) -> Option<(Guard, GuardCtx, GuardedFunction)> {
        let (guard, function) = guard?;
        Some((guard, self.guard_ctx(ctx.db.share(), &ctx.auth), function))
    }

    /// The context of a query at `snapshot`.
    fn query_ctx(&self, snapshot: &Arc<Snapshot>, auth: Auth) -> QueryCtx {
        let db = self.db_at(snapshot.clone());
        let storage = crate::storage::QueryStorage::new(db.share(), self.storage().clone());
        let env = crate::env::Env::in_db(db.share(), self.env_box());
        QueryCtx { db, auth, storage, env, org: self.org_name(), dev: self.options().dev }
    }

    /// The context of a guard that reads `db`.
    fn guard_ctx(&self, db: QueryDb, auth: &Auth) -> GuardCtx {
        let env = crate::env::Env::in_db(db.share(), self.env_box());
        GuardCtx { db, auth: auth.clone(), env }
    }

    /// Run a query's handler (after its guard), with the query timeout and panics caught.
    async fn run_query_handler(
        &self,
        handler: QueryHandler,
        ctx: QueryCtx,
        args: Value,
        path: &str,
        guard: Option<(Guard, GuardCtx, GuardedFunction)>,
    ) -> crate::Result<Value> {
        let timeout = self.options().query_timeout;
        // As for mutations: reads don't suspend, so they check the deadline themselves.
        let deadline = crate::db::Deadline::new(path, timeout, query_timeout_error);
        ctx.db.set_deadline(deadline.clone());
        match tokio::time::timeout(timeout, catch_panics(after_guard(guard, handler(ctx, args)))).await {
            Ok(_) if deadline.check().is_err() => Err(deadline.error()),
            Ok(result) => result,
            Err(_elapsed) => Err(deadline.error()),
        }
    }

    pub(crate) async fn call_mutation(
        &self,
        path: &str,
        args: Value,
        identity: &Identity,
        origin: Origin,
        idempotency_key: Option<&IdempotencyKey>,
    ) -> MutationRun {
        self.call_mutation_hooked(path, args, identity, origin, idempotency_key, None).await
    }

    /// [`App::call_mutation`], with `hook` running inside the mutation's transaction (the scheduler records a job's
    /// outcome atomically with the job's writes).
    pub(crate) async fn call_mutation_hooked(
        &self,
        path: &str,
        args: Value,
        identity: &Identity,
        origin: Origin,
        idempotency_key: Option<&IdempotencyKey>,
        hook: Option<&dyn MutationHook>,
    ) -> MutationRun {
        let not_run = |e| MutationRun { result: Err(e), log_lines: Vec::new() };
        // Responses are stored per identity: a caller who learns (or guesses) another client's session id can't
        // replay that client's responses, nor can a socket that changed identity see its earlier identity's.
        let scoped_key = idempotency_key.map(|k| k.scoped_to(identity));
        let idempotency_key = scoped_key.as_ref();
        let def = match self.lookup(path, FunctionKind::Mutation, origin) {
            Ok(d) => d,
            Err(e) => {
                // A client resending, after a takeover, a mutation the previous version ran, of a function this
                // version renamed or removed: its recorded response still answers it (protocol guarantee 7). Only
                // looked up when the function isn't found, so other calls don't take the writer for it twice. Not
                // under the path's label: the writer keeps a duration per label, and this path names no function.
                if let Some(key) = idempotency_key
                    && let Ok(txn) = self.db().begin_write().await
                {
                    match replay_recorded(&txn, key, path).await {
                        Some(run) => return run,
                        None => txn.rollback(),
                    }
                }
                return not_run(e);
            }
        };
        let Handler::Mutation(handler) = def.handler else { unreachable!("kind checked by lookup") };
        // The log's copy of the arguments, made before taking the writer lock (every other mutation waits for it).
        let logged_args = Execution::logged_args(path, &args);
        let queued = Instant::now();
        let txn = match self.db().begin_write_as(path).await {
            Ok(t) => t,
            Err(e) => return not_run(e),
        };
        // It has the writer: the wait ends, and what follows (the idempotency check, a job's bookkeeping in `hook`,
        // the handler, the commit) is its own time.
        let mut exec = Execution::start_with(path, FunctionKind::Mutation, identity, logged_args);
        exec.wait = Some(exec.started.saturating_duration_since(queued));
        // Checked under the writer lock, so a concurrent duplicate waits for the first and then finds its response.
        if let Some(key) = idempotency_key
            && let Some(run) = replay_recorded(&txn, key, path).await
        {
            return run;
        }
        if let Some(hook) = hook
            && let Err(e) = hook.before(&MutationDb::new(txn.clone())).await
        {
            txn.rollback();
            return not_run(self.db().all_settled().await.err().unwrap_or(e));
        }
        let storage = crate::storage::MutationStorage::new(
            MutationDb::new(txn.clone()),
            self.storage().clone(),
            identity.clone(),
        );
        let pools = self.scheduler_state().pools().clone();
        let ctx = MutationCtx {
            db: MutationDb::new(txn.clone()),
            auth: Auth::new(identity.clone()),
            storage,
            scheduler: crate::scheduler::Scheduler::in_mutation(txn.clone(), path, pools.clone()),
            workflows: crate::workflow::Workflows::in_mutation(txn.clone(), path, pools),
            env: crate::env::Env::in_db(MutationDb::new(txn.clone()).share(), self.env_box()),
            users: crate::auth::Users::new(MutationDb::new(txn.clone()), self.org().is_some()),
            orgs: crate::orgs::Orgs::new(MutationDb::new(txn.clone()), self),
            org: self.org_name(),
            now: txn.now(),
            dev: self.options().dev,
        };
        // In the transaction: what the guard reads is part of the mutation's reads.
        let guard = self
            .guard_for(def, path, origin)
            .map(|(guard, function)| (guard, self.guard_ctx(ctx.db.share(), &ctx.auth), function));
        let timeout = self.options().mutation_timeout;
        // Returns the result and, if it committed, when the commit began.
        let run = async {
            let handled = catch_panics(after_guard(guard, handler(ctx, args)));
            // The timer fires only while the handler is suspended; the deadline covers a handler that never is (its
            // database calls don't suspend). Unset before the hook's and the commit's own writes.
            let deadline = crate::db::Deadline::new(path, timeout, mutation_timeout_error);
            txn.set_deadline(Some(deadline.clone()));
            let mut result = match tokio::time::timeout(timeout, handled).await {
                // A handler that ignored its timed-out database call and went on, or whose last call ended after
                // the deadline: rolled back all the same. (Through the transaction: framework work at the end of a
                // handler may unset the deadline, see `crate::migrations`.)
                Ok(_) if txn.check_deadline().is_err() => Err(deadline.error()),
                Ok(r) => r,
                Err(_elapsed) => Err(deadline.error()),
            };
            txn.set_deadline(None);
            if let (Some(hook), Ok(value)) = (hook, &result)
                && let Err(e) = hook.after(&MutationDb::new(txn.clone()), value).await
            {
                result = Err(e);
            }
            let result = match result {
                // A dry run (`crate::migrations`): the handler succeeded, but nothing is kept.
                Ok(value) if hook.is_some_and(|h| !h.commit()) => {
                    txn.rollback();
                    self.db().all_settled().await.map(|()| (value, self.db().write_log().latest()))
                }
                Ok(value) => {
                    let committing = Instant::now();
                    let writes = txn.bumps_ts();
                    let committed = txn.commit_recording(idempotency_key, &value).await;
                    return (committed.context("commit failed").map(|ts| (value, ts)), Some((committing, writes)));
                }
                Err(e) => {
                    match idempotency_key {
                        Some(key) => {
                            if let Err(record_err) = txn.rollback_recording(key, &e) {
                                tracing::warn!(
                                    path,
                                    "could not record a failed mutation for deduplication: {record_err:#}"
                                );
                            }
                        }
                        None => txn.rollback(),
                    }
                    // (It may have failed for what it read.)
                    self.db().all_settled().await.and(Err(e))
                }
            };
            (result, None)
        };
        let ((result, committing), crate::log::Captured { lines: mut log_lines, trace }) =
            crate::log::capture(exec.started, exec.system(), run).await;
        exec.committing = committing.map(|(at, _)| at);
        // The ts its writes committed at: the subscription reruns it caused are recorded under it.
        exec.commit_ts = match (&result, committing) {
            (Ok((_, ts)), Some((_, true))) => Some(*ts),
            _ => None,
        };
        let value = result.as_ref().ok().map(|(value, _)| value);
        self.inner.unsafe_ints.check(self.options().dev, origin, path, value, &mut log_lines);
        exec.finish(self, &result, &log_lines, trace);
        MutationRun { result, log_lines }
    }

    pub(crate) async fn call_action(&self, path: &str, args: Value, identity: &Identity, origin: Origin) -> ActionRun {
        let def = match self.lookup(path, FunctionKind::Action, origin) {
            Ok(d) => d,
            Err(e) => return ActionRun { result: Err(e), log_lines: Vec::new() },
        };
        let Handler::Action(handler) = def.handler else { unreachable!("kind checked by lookup") };
        let storage = crate::storage::ActionStorage::new(self.clone(), identity.clone());
        let ctx = ActionCtx {
            auth: Auth::new(identity.clone()),
            storage,
            scheduler: crate::scheduler::Scheduler::in_action(self.clone(), identity.clone(), path),
            workflows: crate::workflow::Workflows::in_action(self.clone(), identity.clone(), path),
            olap: crate::olap::Olap::new(self.clone()),
            // An org has no variables of its own yet: the main app's.
            env: crate::env::Env::in_action(self.main_app()),
            app: self.clone(),
            identity: identity.clone(),
        };
        let exec = Execution::start(path, FunctionKind::Action, identity, &args);
        let handled = match self.guard_for(def, path, origin) {
            // An action has no snapshot of its own: its guard reads the latest one.
            Some((guard, function)) => {
                let app = self.clone();
                let auth = ctx.auth.clone();
                let handled = handler(ctx, args);
                Box::pin(async move {
                    let ctx = app.guard_ctx(app.latest_db().await?, &auth);
                    guard.check(ctx, function).await?;
                    handled.await
                })
            }
            None => handler(ctx, args),
        };
        // Inside a scheduled job that gets canceled, the handler is dropped after the grace period.
        let run = crate::scheduler::cancellation::abortable(catch_panics(handled));
        let (result, crate::log::Captured { lines: mut log_lines, trace }) =
            crate::log::capture(exec.started, exec.system(), run).await;
        self.inner.unsafe_ints.check(self.options().dev, origin, path, result.as_ref().ok(), &mut log_lines);
        exec.finish(self, &result, &log_lines, trace);
        ActionRun { result, log_lines }
    }
}

fn log_task_end(result: Result<(), tokio::task::JoinError>) {
    if let Err(e) = result
        && e.is_panic()
    {
        tracing::error!("a background task (App::spawn) panicked: {e}");
    }
}

fn mutation_timeout_error(path: &str, timeout: Duration) -> anyhow::Error {
    MutationTimeout { path: path.to_string(), timeout }.into()
}

/// The response recorded for `key` (already scoped to the caller), replayed, or the error that kept it from being
/// checked; `None` if there is none, with `txn` (which holds the writer) still open.
async fn replay_recorded(txn: &crate::db::WriteTxn, key: &IdempotencyKey, path: &str) -> Option<MutationRun> {
    let not_run = |e| Some(MutationRun { result: Err(e), log_lines: Vec::new() });
    match txn.with_state(|s| s.recorded_response(key)) {
        Ok(None) => None,
        Ok(Some(stored)) => {
            // Not before the original's batch has committed (group commit): if that commit failed, the stored
            // response would describe writes that never happened.
            if let Err(e) = txn.commit_with(|_, _| Ok(())).await {
                return not_run(e);
            }
            tracing::debug!(path, session = %key.session_id, request_id = key.request_id, "duplicate mutation; replaying its response");
            Some(MutationRun { result: stored.into_result(), log_lines: Vec::new() })
        }
        Err(e) => not_run(e),
    }
}

fn query_timeout_error(path: &str, timeout: Duration) -> anyhow::Error {
    QueryTimeout { path: path.to_string(), timeout }.into()
}

/// `handler`, after the guard allowed the call (if there is one).
fn after_guard(
    guard: Option<(Guard, GuardCtx, GuardedFunction)>,
    handler: futures::future::BoxFuture<'static, crate::Result<Value>>,
) -> futures::future::BoxFuture<'static, crate::Result<Value>> {
    match guard {
        Some((guard, ctx, function)) => Box::pin(async move {
            guard.check(ctx, function).await?;
            handler.await
        }),
        None => handler,
    }
}

/// Code that runs inside a mutation's write transaction, around the user's handler (see
/// [`App::call_mutation_hooked`]).
pub(crate) trait MutationHook: Send + Sync {
    /// Runs first. An error rolls the transaction back and the function is not run (nor logged).
    fn before<'a>(&'a self, db: &'a MutationDb) -> futures::future::BoxFuture<'a, crate::Result<()>>;
    /// Runs after the handler succeeded, right before the commit. An error fails (and rolls back) the mutation.
    fn after<'a>(&'a self, db: &'a MutationDb, value: &'a Value) -> futures::future::BoxFuture<'a, crate::Result<()>>;
    /// False: roll the transaction back even though the handler succeeded, and return its value (a dry run).
    fn commit(&self) -> bool {
        true
    }
}

/// An execution being timed for the execution log.
struct Execution {
    timestamp: i64,
    started: std::time::Instant,
    path: String,
    kind: FunctionKind,
    identity: Option<String>,
    args: (String, bool),
    /// A mutation: how long it waited for the writer before `started`.
    wait: Option<Duration>,
    /// A mutation whose handler succeeded: when its commit began (it lasts until the end of its duration, failed or
    /// not).
    committing: Option<Instant>,
    /// A mutation that committed writes: the ts they committed at.
    commit_ts: Option<u64>,
}

impl Execution {
    fn start(path: &str, kind: FunctionKind, identity: &Identity, args: &Value) -> Execution {
        Self::start_with(path, kind, identity, Self::logged_args(path, args))
    }

    /// [`Execution::start`] with the arguments made already ([`Execution::logged_args`]).
    fn start_with(path: &str, kind: FunctionKind, identity: &Identity, args: (String, bool)) -> Execution {
        Execution {
            timestamp: crate::db::wall_clock_ms() as i64,
            started: std::time::Instant::now(),
            path: path.to_string(),
            kind,
            identity: identity_summary(identity),
            args,
            wait: None,
            committing: None,
            commit_ts: None,
        }
    }

    /// Whether this is a system function (`_system/...`): what it calls is not linked to it ([`crate::log::capture`]).
    fn system(&self) -> bool {
        crate::private::is_system_path(&self.path)
    }

    /// The arguments as logged. System functions' secret arguments (settings passwords, ...) are masked
    /// (`settings::redact_args`).
    fn logged_args(path: &str, args: &Value) -> (String, bool) {
        crate::exec_log::truncate_args(&crate::settings::redact_args(path, args))
    }

    fn finish<T>(self, app: &App, result: &crate::Result<T>, log_lines: &[String], mut trace: ExecTrace) {
        let now = Instant::now();
        trace.commit_us = self.committing.map(|c| crate::log::micros(now.saturating_duration_since(c)));
        trace.commit_ts = self.commit_ts;
        let elapsed = now.saturating_duration_since(self.started);
        self.finish_timed(app, result, log_lines, trace, elapsed);
    }

    /// [`Execution::finish`] with the duration measured by the caller (a query's, without its determinism check).
    /// Called once the execution's own capture has ended: a nested execution is recorded as a step of its caller
    /// (whose capture is the active one again).
    fn finish_timed<T>(
        self,
        app: &App,
        result: &crate::Result<T>,
        log_lines: &[String],
        mut trace: ExecTrace,
        elapsed: Duration,
    ) {
        let (args, args_truncated) = self.args;
        let outcome = crate::exec_log::LogOutcome::of(result);
        crate::ops::metrics::record_execution(app, &self.path, self.kind, outcome, elapsed);
        let wait = self.wait.unwrap_or_default();
        trace.wait_us = self.wait.map(crate::log::micros);
        if trace.parent_id.is_some() {
            let kind = match self.kind {
                FunctionKind::Query => StepKind::Query,
                FunctionKind::Mutation => StepKind::Mutation,
                FunctionKind::Action => StepKind::Action,
            };
            crate::log::record_call(
                self.started - wait,
                TraceStep {
                    kind,
                    name: self.path.clone(),
                    start_us: 0,
                    duration_us: crate::log::micros(wait + elapsed),
                    span_id: trace.span_id,
                    outcome: Some(outcome),
                    wait_us: trace.wait_us,
                    commit_us: trace.commit_us,
                },
            );
        }
        app.logs().record(crate::exec_log::LogEntry {
            id: 0,
            timestamp: self.timestamp,
            path: self.path,
            kind: self.kind,
            identity: self.identity,
            duration_us: elapsed.as_micros() as u64,
            outcome,
            error: result.as_ref().err().map(|e| format!("{e:#}")),
            log_lines: log_lines.to_vec(),
            args,
            args_truncated,
            trace,
        });
    }
}

/// The execution log's summary of who called (`Identity::log_summary`: `user:<id>` / `admin:<id>`, never a token or
/// session id); the anonymous identity logs as `None`, or as `scheduler` inside a scheduled job.
fn identity_summary(identity: &Identity) -> Option<String> {
    let summary = identity.log_summary().or_else(crate::scheduler::log_caller)?;
    Some(crate::log::truncate(summary, 256))
}

/// Turn a panic inside user code into an error, so a buggy function can't take down a connection (and so that a
/// panicking mutation is rolled back like any other failure).
pub(crate) async fn catch_panics(
    fut: futures::future::BoxFuture<'static, crate::Result<Value>>,
) -> crate::Result<Value> {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(r) => r,
        Err(panic) => {
            let msg = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".into());
            Err(anyhow::anyhow!("function panicked: {msg}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    /// What a failed write says may rest on a commit that is held back (`crate::db::gate`), and be wrong once that is
    /// lost with this server.
    #[tokio::test]
    async fn errors_wait_for_what_they_rest_on() {
        #[crate::table(name = "runtime_test_notes")]
        struct Note {
            text: String,
        }
        let t = crate::testing::TestApp::new().await.unwrap();
        let add = |app: App| async move {
            app.write(|db| async move {
                anyhow::ensure!(db.query::<Note>().first().await?.is_none(), "there is one");
                db.insert(Note { text: "a".into() }).await
            })
            .await
        };
        let gate = t.app().db().shared_gate();
        gate.shut(t.app().db().write_log().latest());
        let first = tokio::spawn(add(t.app().clone()));
        let published = t.app().db().write_log().latest();
        gate.commits().wait_for(|ts| *ts > published).await.unwrap();
        let second = tokio::spawn(add(t.app().clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!first.is_finished() && !second.is_finished());
        gate.has(published + 1);
        first.await.unwrap().unwrap();
        assert_eq!(second.await.unwrap().unwrap_err().to_string(), "there is one");
        // It isn't known whether there will be another one.
        let third = tokio::spawn(async move {
            t.app()
                .write(|db| async move {
                    db.insert(Note { text: "b".into() }).await?;
                    anyhow::Ok(())
                })
                .await
        });
        gate.commits().wait_for(|ts| *ts > published + 1).await.unwrap();
        gate.fail();
        assert!(third.await.unwrap().unwrap_err().is::<crate::error::Unconfirmed>());
    }

    /// `serve`'s shutdown: tasks that end on `closed()` are waited for (and may still run functions); one that doesn't
    /// is dropped after the grace period, releasing what it holds.
    #[tokio::test]
    async fn spawned_tasks_end_with_the_server() {
        let t = crate::testing::TestApp::new().await.unwrap();
        let app = t.app().clone();
        let (finished, dropped) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));

        let (a, f) = (app.clone(), finished.clone());
        app.spawn(async move {
            a.closed().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            f.store(true, Ordering::SeqCst);
        });
        app.spawn(async { panic!("a service bug") });
        struct OnDrop(Arc<AtomicBool>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let guard = OnDrop(dropped.clone());
        app.spawn(async move {
            let _held = guard;
            std::future::pending::<()>().await;
        });

        app.begin_close();
        let started = Instant::now();
        app.stop_tasks(Duration::from_millis(300)).await;
        assert!(finished.load(Ordering::SeqCst), "the well-behaved task ran to its end");
        assert!(dropped.load(Ordering::SeqCst), "the stuck task was dropped");
        assert!(started.elapsed() >= Duration::from_millis(300));
        // Nothing is left to wait for the next time.
        let again = Instant::now();
        app.stop_tasks(Duration::from_secs(5)).await;
        assert!(again.elapsed() < Duration::from_secs(1));
    }
}
