//! RxFerrix: a single-binary reactive backend. See docs/DESIGN.md, docs/CONTRACT.md and docs/PROTOCOL.md.
//!
//! Module map. The modules listed first, the root re-exports and the [`prelude`] are the supported API, covered by
//! the version policy (docs/operations/upgrading.md, "Version policy"); the rest are `#[doc(hidden)]` internals.
//! - [`id`], [`schema`], [`error`], [`bytes`], [`precision`], [`time`], [`shape`]: user-facing types (`Id`, `Doc`,
//!   `Table`, `Field`, `Index`, `UserError`, ...).
//! - [`guard`]: the app's check before every client call. [`log`]: `log::info!` & co. for functions, and capture of
//!   their log lines.
//! - [`scheduler`]: `ctx.scheduler` (`run_after`, `run_at`, `cancel`, workpools), the job runner, crons and
//!   `_scheduled_jobs`. [`workflow`](mod@workflow): durable `#[workflow]`s (`ctx.workflows`, `_workflows`, `_workflow_steps`).
//! - [`migrations`]: `#[migration]` data migrations in batches, `_migrations`, and the schema check's lenient mode.
//! - [`auth`]: users, sessions, access tokens, email codes, OAuth, external JWTs, admins, and `ctx.auth`; live
//!   revocation. [`settings`]: runtime settings (`_settings`). [`env`](mod@env): runtime environment variables (`_env`).
//! - [`storage`]: file storage (`_storage`, `ctx.storage`, upload and serving endpoints). [`olap`]: analytics.
//! - [`ops`]: backups and restore, export and import, `/metrics`, the app's static frontend, TLS.
//! - [`testing`]: `TestApp`, `#[rxferrix::test]`.
//!
//! Internal, outside the semver contract (`#[doc(hidden)]`, public only for the macros, the integration tests and
//! the CLI): `keys` (memcomparable index key encoding), `db` (SQLite storage, catalog, snapshots, the write
//! transaction, the query engine and read sets), `writelog` (recent commits, used to invalidate subscriptions),
//! `runtime` (function registry and contexts; [`App`] & co. are re-exported here), `exec_log` (the execution log in
//! `aux.db`, [`App::logs`]; its types are re-exported here), `sync` (WebSocket protocol messages, the per-connection
//! sync worker, the shared subscription manager), `server` ([`router`], [`serve`]), `codegen` (TypeScript bindings),
//! `audit` (the admin audit log), and `__private` (macro output only). `cli` ([`RxFerrix`]) and `dashboard` (the
//! admin dashboard's system functions, `/api/admin/*` endpoints and embedded SPA) are private to the crate.

/// The global allocator of a binary that links rxferrix with the `mimalloc` feature (off by default: apps declare
/// their allocator in `main.rs`, as `rxferrix new` generates). The release binaries are built for musl, whose malloc
/// serializes allocations from all threads behind one lock; a call allocates a lot (JSON values, identities, log
/// entries, futures). Measured with `bench_network` (2026-10-30), HTTP calls ran 2.5-4.7x slower on musl's malloc than
/// on glibc's.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

// The macros emit `::rxferrix::...` paths; this lets rxferrix define its own system tables and functions with them.
extern crate self as rxferrix;

// The supported modules: everything in them that is `pub` and not `#[doc(hidden)]` is covered by the version policy.
pub mod auth;
pub mod bytes;
pub mod env;
pub mod error;
pub mod guard;
pub mod id;
pub mod log;
pub mod migrations;
pub mod olap;
pub mod ops;
pub mod orgs;
pub mod precision;
pub mod scheduler;
pub mod schema;
pub mod settings;
pub mod shape;
pub mod storage;
pub mod testing;
pub mod time;
pub mod workflow;

// Internals, outside the semver contract: `pub` only because the macros' output, the integration tests
// (crates/rxferrix/tests), the CLI or the examples use them, and `#[doc(hidden)]`, so they may change in any release.
// Their types that are part of the API are re-exported below.
#[doc(hidden)]
pub mod audit;
#[doc(hidden)]
pub mod codegen;
#[doc(hidden)]
#[allow(rustdoc::private_intra_doc_links)] // internal docs: they link the private items they describe
pub mod db;
#[doc(hidden)]
#[allow(rustdoc::private_intra_doc_links)] // internal docs: they link the private items they describe
pub mod exec_log;
#[doc(hidden)]
pub mod keys;
#[doc(hidden)]
pub mod runtime;
#[doc(hidden)]
pub mod server;
#[doc(hidden)]
#[allow(rustdoc::private_intra_doc_links)] // internal docs: they link the private items they describe
pub mod sync;
#[doc(hidden)]
pub mod writelog;

mod cli;
mod dashboard;
mod determinism;
mod memory;
mod private;
mod read_lanes;

/// Items used by `rxferrix-macros` output only (docs/CONTRACT.md §2).
#[doc(hidden)]
pub mod __private {
    pub use crate::private::*;
}

pub use bytes::Bytes;
pub use cli::RxFerrix;
pub use db::aggregate::{AggregateGroup, AggregateQuery, AggregateValue, Sum as AggregateSum};
pub use db::dedup::IdempotencyKey;
pub use db::index_keys::IndexKey;
pub use db::pagination::{PaginationOpts, PaginationResult};
pub use db::patch::{IntoPatch, Patch, PatchValue};
pub use db::query::{IndexRange, MutationDb, Query, QueryDb, RawIndexRange, RawQuery};
pub use db::search::{RawSearchQuery, SearchFilter, SearchQuery, VectorFilter, VectorSearchOpts};
pub use error::{Error, MutationTimeout, OrUserError, Permanent, QueryTimeout, Result, UserError, permanent};
pub use exec_log::{
    ExecTrace, FunctionStats, LogEntry, LogFilter, LogOutcome, LogRetention, Logs, StepKind, TimePoint, TimeseriesSpec,
    TraceStep,
};
pub use guard::{Guard, GuardCtx, GuardedFunction};
pub use id::Id;
pub use orgs::{OrgApp, OrgsConfig};
pub use precision::{I64String, U64String};
pub use private::FunctionKind;
pub use runtime::{
    ActionCtx, Api, App, AppOptions, Auth, FunctionInfo, Identity, Metrics, MutationCtx, QueryCacheOptions, QueryCtx,
    Registry, registry,
};
/// For `RxFerrix::embed_static`: `#[derive(rxferrix::rust_embed::Embed)] #[crate_path = "rxferrix::rust_embed"]`.
pub use rust_embed;
pub use rxferrix_macros::{
    action, app, internal_action, internal_mutation, internal_query, migration, mutation, object, query, table, test,
    workflow,
};
pub use scheduler::{CronSpec, Schedule, ScheduledJob, Scheduler, SchedulerOptions};
pub use schema::{
    Aggregate, AggregateDef, Doc, Field, HnswParams, Index, IndexDef, IndexPrefix, Order, SearchIndex, SearchIndexDef,
    Table, TableDef, Tokenizer, TokenizerKind, VectorIndex, VectorIndexDef, VectorIndexKind,
};
pub use serde_json::json;
pub use server::{router, serve, serve_with_shutdown};
pub use sync::subscriptions::SubscriptionStats;

use serde::Serialize;
use serde::de::DeserializeOwned;

/// A typed reference to a registered function. Implemented by the macros on a type-namespace-only struct named like
/// the function (never instantiated); call through the runtime with turbofish, e.g. `ctx.run_query::<list>(args)`.
pub trait FunctionRef: Send + Sync + 'static {
    type Args: Serialize + DeserializeOwned + Send + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    /// Function path as in docs/PROTOCOL.md, e.g. `"todos:list"`.
    fn path() -> String;
}
pub trait QueryFunction: FunctionRef {}
pub trait MutationFunction: FunctionRef {}
pub trait ActionFunction: FunctionRef {}
/// A function that `ctx.scheduler` and crons can run: every mutation and action (internal ones included). The
/// macros implement it next to `MutationFunction` / `ActionFunction`; queries don't have it, so scheduling one is a
/// compile error:
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[query]
/// pub async fn list(_ctx: &QueryCtx) -> Result<u32> { Ok(0) }
/// #[mutation]
/// pub async fn later(ctx: &MutationCtx) -> Result<()> {
///     ctx.scheduler.run_after::<list>(std::time::Duration::ZERO, ()).await?;   // error: `list: SchedulableFunction`
///     Ok(())
/// }
/// # fn main() {}
/// ```
pub trait SchedulableFunction: FunctionRef {}

/// `use rxferrix::prelude::*;`
///
/// Logging is not glob-exported (a glob-imported `log` module or `info!` macro would be ambiguous with the `log`
/// crate): add `use rxferrix::log;` and write `log::info!(...)`. See [`log`](mod@crate::log).
pub mod prelude {
    pub use crate::auth::SignedIn;
    pub use crate::migrations::DocChange;
    pub use crate::olap::{OlapExportFormat, OlapValue};
    pub use crate::precision::{I64String, U64String};
    pub use crate::time::{TimeSpan, TimeUnits};
    pub use crate::workflow::WorkflowCtx;
    pub use crate::{
        ActionCtx, Bytes, Doc, Error, Field, Id, Index, MutationCtx, MutationDb, OrUserError, Order, Patch, QueryCtx,
        QueryDb, Result, RxFerrix, UserError, action, bail_user, ensure_user, internal_action, internal_mutation,
        internal_query, json, migration, mutation, object, patch, query, table, workflow,
    };
    pub use crate::{Aggregate, SearchIndex, VectorFilter, VectorIndex, VectorSearchOpts};
    pub use crate::{PaginationOpts, PaginationResult};
}
