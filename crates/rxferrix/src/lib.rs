//! RxFerrix: a single-binary reactive backend. See docs/DESIGN.md, docs/CONTRACT.md and docs/PROTOCOL.md.
//!
//! Module map:
//! - [`id`], [`schema`], [`error`]: user-facing types (`Id`, `Doc`, `Table`, `Field`, `Index`, `UserError`, ...).
//! - [`keys`]: memcomparable index key encoding.
//! - [`db`]: SQLite storage, catalog, snapshots, the write transaction, the query engine and read sets.
//! - [`writelog`]: recent commits, used to invalidate subscriptions.
//! - [`runtime`]: function registry, contexts and [`App`]. [`guard`]: the app's check before every client call.
//! - [`log`]: `log::info!` & co. for functions, and capture of their log lines. [`exec_log`]: the execution log in
//!   `aux.db` ([`App::logs`]).
//! - [`sync`]: WebSocket protocol messages, the per-connection sync worker, and the shared subscription manager.
//! - [`scheduler`]: `ctx.scheduler` (`run_after`, `run_at`, `cancel`, workpools), the job runner, crons and
//!   `_scheduled_jobs`. [`workflow`]: durable `#[workflow]`s (`ctx.workflows`, `_workflows`, `_workflow_steps`).
//! - [`migrations`]: `#[migration]` data migrations in batches, `_migrations`, and the schema check's lenient mode.
//! - [`auth`]: users, sessions, access tokens, email codes, OAuth, external JWTs, admins, and `ctx.auth`; live
//!   revocation. [`settings`]: runtime settings (`_settings`). [`audit`]: the admin audit log (`_audit_log`).
//! - [`storage`]: file storage (`_storage`, `ctx.storage`, upload and serving endpoints).
//! - [`dashboard`]: the admin dashboard's system functions, `/api/admin/*` endpoints and embedded SPA (`/_/`).
//! - [`server`], [`cli`]: axum server and command line. [`testing`]: `TestApp`.
//! - [`ops`]: backups and restore, export and import, `/metrics`, the app's static frontend, TLS.
//! - [`codegen`]: TypeScript bindings (`api.ts`, `dataModel.ts`) for the client packages.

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

pub mod audit;
pub mod auth;
pub mod bytes;
pub mod cli;
pub mod codegen;
pub mod dashboard;
pub mod db;
mod determinism;
pub mod env;
pub mod error;
pub mod exec_log;
pub mod guard;
pub mod id;
pub mod keys;
pub mod log;
pub mod migrations;
pub mod olap;
pub mod ops;
pub mod precision;
mod read_lanes;
pub mod runtime;
pub mod scheduler;
pub mod schema;
pub mod server;
pub mod settings;
pub mod shape;
pub mod storage;
pub mod sync;
pub mod testing;
pub mod time;
pub mod workflow;
pub mod writelog;

mod private;

/// Items used by `rxferrix-macros` output only (docs/CONTRACT.md §2).
#[doc(hidden)]
pub mod __private {
    pub use crate::private::*;
}

pub use bytes::Bytes;
pub use cli::RxFerrix;
pub use db::aggregate::{AggregateGroup, AggregateQuery, AggregateValue, Sum as AggregateSum};
pub use db::dedup::IdempotencyKey;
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
pub use precision::{I64String, U64String};
pub use private::FunctionKind;
pub use runtime::{
    ActionCtx, App, AppOptions, Auth, FunctionInfo, Identity, Metrics, MutationCtx, QueryCacheOptions, QueryCtx,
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
/// crate): add `use rxferrix::log;` and write `log::info!(...)`. See [`log`](crate::log).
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
