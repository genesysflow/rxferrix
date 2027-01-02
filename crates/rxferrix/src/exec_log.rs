//! The execution log: one row per function execution, in `<dir>/aux.db` (table `_logs`).
//!
//! A separate SQLite file keeps logging off the writer lock of `data.db`. Executions are recorded with
//! [`Logs::record`], which never blocks: entries go through a queue to a background thread that inserts
//! them in batches (one transaction per batch). When the queue is full ([`MAX_QUEUED`] entries, or
//! [`MAX_QUEUED_BYTES`]), entries are dropped and counted ([`Logs::dropped`]). After each batch is written, its entries (now with ids) are broadcast to live-tail
//! subscribers ([`Logs::subscribe`]).
//!
//! Retention ([`LogRetention`], from [`AppOptions`](crate::AppOptions)): rows older than `max_age`, and the oldest
//! rows beyond `max_rows`, are deleted at startup, then every `trim_interval`, and whenever an eighth of `max_rows`
//! has been written since ([`TRIM_SHARE`]), so a busy server trims a little at a time.
//!
//! `aux.db` also holds the scheduler's job history (`crate::scheduler::history`), written through the same writer
//! thread ([`Logs::write_with`]).
//!
//! Each row also carries its execution's trace ([`ExecTrace`]): the nested calls and timed steps it made, how long a
//! mutation waited for the writer and took to commit, and the span ids linking a nested call (`ctx.run_*` from an
//! action) to its caller. [`Logs::trace`] reads every execution of one trace.
//!
//! The dashboard reads it through [`App::logs`](crate::App::logs): [`Logs::query`] (filtered, newest first,
//! paginated by id), [`Logs::subscribe`] (live tail), [`Logs::stats`] (per-function calls, errors, p50/p95) and
//! [`Logs::timeseries`] (the same aggregates per time bucket, for the dashboard's charts). Each can leave out background
//! work: the executions of scheduled jobs (crons and workflow steps included), whose caller is [`SCHEDULER`].

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, oneshot};

use crate::error::{ClientError, ErrorKind};
use crate::private::FunctionKind;

/// Bytes of JSON args kept per entry.
pub const MAX_ARGS_BYTES: usize = 2048;
/// The most entries waiting for the writer thread. Counted ([`Shared::queued`]) rather than the size of its channel: a
/// bounded one has room for that many from the start, 256 KiB for every open database.
const MAX_QUEUED: usize = 8192;
/// The most bytes the entries waiting for the writer (queued, or in the batch it is writing) may hold, about. Past
/// it, entries are dropped and counted like those past [`MAX_QUEUED`]: an entry may hold 1 MiB of log lines
/// (`crate::log::MAX_LINES` of `MAX_LINE_BYTES`) and an error of any length, so with the writer stalled (aux.db's
/// disk slow or full) the count alone let the queue hold gigabytes.
const MAX_QUEUED_BYTES: usize = 64 << 20;
/// Entries inserted per transaction at most.
const BATCH: usize = 512;
/// How long the writer lets entries gather before it writes a batch that isn't full. It sleeps meanwhile, so the
/// calls sending entries don't wake it one by one, and a commit writes many entries rather than one or two: inserts
/// at 1 writer +4.4%, at 64 writers +3.2% (`bench_writes`, 2026-12-04). The live tail sees an entry this much later.
const GATHER: Duration = Duration::from_millis(5);
/// The log is also trimmed once this share of `max_rows` has been written since the last trim (and at least
/// [`BATCH`] rows). Trimming on the timer alone, a server running 50,000 mutations a second deleted up to 3 million
/// rows once a minute, and the disk was busy with that for 4 to 5 seconds: mutations, which wait for the same disk,
/// fell from 50k/s to 2k/s meanwhile (`bench_transfer` run for 5 minutes, 2026-11-24).
const TRIM_SHARE: u64 = 8;
/// How [`Logs::clear`] deletes one function's entries without holding up the app: they lie among the others', so nearly
/// every page of the log is rewritten, and the app's commits wait for the same disk. It deletes for about `CLEAR_STEP`,
/// [`CLEAR_ROWS`] at a time, and has SQLite write the pages to the database at once rather than many steps' together.
/// Then it pauses for `CLEAR_PAUSE` times what that took (a slow or busy disk gets longer pauses), and at least so
/// long that it writes `CLEAR_BYTES_PER_SEC` or less. In one statement, deleting 500,000 entries kept the disk busy for
/// 42 s, and the app's mutations waited for up to 32 s (`bench_clear_logs`, 2026-12-28).
const CLEAR_STEP: Duration = Duration::from_millis(5);
const CLEAR_PAUSE: u32 = 4;
const CLEAR_MAX_PAUSE: Duration = Duration::from_secs(5);
const CLEAR_BYTES_PER_SEC: u64 = 10 << 20;
const CLEAR_ROWS: usize = 50;
/// Capacity of the live-tail broadcast; slow subscribers see `RecvError::Lagged`.
const BROADCAST_CAPACITY: usize = 1024;
/// Default and maximum `LogFilter::limit`.
pub const DEFAULT_QUERY_LIMIT: usize = 100;
pub const MAX_QUERY_LIMIT: usize = 1000;

const DDL: &str = "
CREATE TABLE IF NOT EXISTS _logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp INTEGER NOT NULL,      -- ms since the unix epoch, when the execution started
    path TEXT NOT NULL,
    kind TEXT NOT NULL,              -- query | mutation | action
    identity TEXT,                   -- summary of the caller's identity; NULL when anonymous
    duration_us INTEGER NOT NULL,
    outcome TEXT NOT NULL,           -- success | userError | serverError
    error TEXT,                      -- the full error message (never redacted here)
    log_lines TEXT NOT NULL,         -- JSON array of strings
    args TEXT NOT NULL,              -- JSON, truncated to MAX_ARGS_BYTES
    args_truncated INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS _logs_by_timestamp ON _logs (timestamp);
CREATE INDEX IF NOT EXISTS _logs_by_path ON _logs (path, id);
";

/// Columns added since the first version of `_logs` (all nullable, so an older binary still writes and reads the
/// table): an execution's trace ([`ExecTrace`]). `trace_id` is only set on executions that are part of a trace with
/// more than one execution, so its partial index stays small.
const TRACE_COLUMNS: &[(&str, &str)] = &[
    ("span_id", "INTEGER"),
    ("parent_id", "INTEGER"),
    ("trace_id", "INTEGER"),
    ("wait_us", "INTEGER"),
    ("commit_us", "INTEGER"),
    ("steps", "TEXT"), // JSON: {"steps": [TraceStep], "dropped": n}; NULL when there are none
    ("db_us", "INTEGER"),
    ("job_id", "TEXT"),
    ("commit_ts", "INTEGER"),
];
const TRACE_DDL: &str = "CREATE INDEX IF NOT EXISTS _logs_by_trace ON _logs (trace_id) WHERE trace_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS _logs_by_job ON _logs (job_id) WHERE job_id IS NOT NULL;";

/// Add the [`TRACE_COLUMNS`] a `_logs` table made by an older version lacks, and their index. When any is added, the
/// next row's id is kept as `phases_from` in `_logs_meta`: the rows before it were written without phases
/// ([`Logs::phases`] leaves them out; ids are never reused, the table being `AUTOINCREMENT`).
fn add_trace_columns(conn: &Connection) -> anyhow::Result<()> {
    let existing: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_info('_logs')")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let mut added = false;
    for (name, ty) in TRACE_COLUMNS {
        if !existing.iter().any(|c| c == name) {
            conn.execute_batch(&format!("ALTER TABLE _logs ADD COLUMN {name} {ty}"))?;
            added = true;
        }
    }
    conn.execute_batch(TRACE_DDL)?;
    conn.execute_batch("CREATE TABLE IF NOT EXISTS _logs_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")?;
    if added {
        conn.execute(
            "INSERT OR REPLACE INTO _logs_meta (key, value)
             VALUES ('phases_from', coalesce((SELECT seq FROM sqlite_sequence WHERE name = '_logs'), 0) + 1)",
            [],
        )?;
    }
    Ok(())
}

/// How long execution log rows are kept. Part of [`AppOptions`](crate::AppOptions).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRetention {
    /// Rows older than this are deleted. Default: 7 days.
    pub max_age: Duration,
    /// At most this many rows are kept (the oldest are deleted first). Default: 200 000. Between two trims the log
    /// holds what was written since as well: an eighth of this, and at least 512 rows.
    pub max_rows: u64,
    /// How often trimming runs at least (it also runs at startup, and whenever an eighth of `max_rows` has been written
    /// since the last time). Default: 1 minute.
    pub trim_interval: Duration,
}

impl Default for LogRetention {
    fn default() -> Self {
        LogRetention {
            max_age: Duration::from_secs(7 * 24 * 3600),
            max_rows: 200_000,
            trim_interval: Duration::from_secs(60),
        }
    }
}

/// How an execution ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum LogOutcome {
    Success,
    /// A [`UserError`](crate::UserError), invalid args, or an unknown function: the caller's fault.
    UserError,
    /// Anything else (a bug, a panic, a timeout, a failed commit).
    ServerError,
}

impl LogOutcome {
    /// The serialized name: `"success"`, `"userError"` or `"serverError"`.
    pub fn as_str(self) -> &'static str {
        match self {
            LogOutcome::Success => "success",
            LogOutcome::UserError => "userError",
            LogOutcome::ServerError => "serverError",
        }
    }

    fn parse(s: &str) -> LogOutcome {
        match s {
            "success" => LogOutcome::Success,
            "userError" => LogOutcome::UserError,
            _ => LogOutcome::ServerError,
        }
    }

    /// Classify an execution result.
    pub fn of<T>(result: &crate::Result<T>) -> LogOutcome {
        match result {
            Ok(_) => LogOutcome::Success,
            Err(e) => match ClientError::from_anyhow(e, true).kind {
                ErrorKind::Server => LogOutcome::ServerError,
                ErrorKind::User | ErrorKind::InvalidArgs | ErrorKind::NotFound => LogOutcome::UserError,
            },
        }
    }
}

fn parse_kind(s: &str) -> FunctionKind {
    match s {
        "mutation" => FunctionKind::Mutation,
        "action" => FunctionKind::Action,
        _ => FunctionKind::Query,
    }
}

/// What a [`TraceStep`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum StepKind {
    /// A nested `ctx.run_query`.
    Query,
    /// A nested `ctx.run_mutation`.
    Mutation,
    /// A nested `ctx.run_action`.
    Action,
    /// A step the function timed with [`log::step`](crate::log::step).
    #[default]
    Step,
}

/// One step of an execution's trace: a nested call or a timed [`log::step`](crate::log::step).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceStep {
    pub kind: StepKind,
    /// The function's path (nested calls) or the step's name.
    pub name: String,
    /// When it began, µs after the execution began (a nested mutation: before it waited for the writer).
    pub start_us: u64,
    /// How long it took, µs (a nested mutation: its wait for the writer included).
    pub duration_us: u64,
    /// A nested call: its own execution's span id (its row in the log has it as [`ExecTrace::span_id`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<u64>,
    /// A nested call: how it ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<LogOutcome>,
    /// A nested mutation: µs it waited for the writer (the start of `duration_us`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_us: Option<u64>,
    /// A nested mutation: µs its commit took (the end of `duration_us`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_us: Option<u64>,
}

/// An execution's trace: how it relates to other executions, and where its time went. Every field is empty for an
/// execution that made no nested call and timed no step (most of them), except a mutation's `wait_us`/`commit_us`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ExecTrace {
    /// This execution's span id. Set on nested executions, and on a top-level one that made nested calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub span_id: Option<u64>,
    /// A nested execution: the span id of the execution that called it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<u64>,
    /// The span id of the trace's top-level execution, on every execution of a trace with nested calls
    /// ([`Logs::trace`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<u64>,
    /// A mutation: µs it waited for the writer before it began (not part of the entry's `duration_us`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_us: Option<u64>,
    /// A mutation whose handler succeeded: µs its commit took, or the attempt if it failed (the end of
    /// `duration_us`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit_us: Option<u64>,
    /// Nested calls and timed steps, in the order they ended, at most [`crate::log::MAX_STEPS`].
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<TraceStep>,
    /// Steps left out past [`crate::log::MAX_STEPS`].
    #[serde(skip_serializing_if = "is_zero")]
    pub steps_dropped: u32,
    /// A query or mutation: µs spent in the database (reading and writing documents, the commit excepted), part of
    /// `duration_us`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub db_us: Option<u64>,
    /// A scheduled job's run (an attempt): the job's id (`_scheduled_jobs`, or the job history once it is moved
    /// there).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    /// A mutation that committed writes: its commit ts (the subscriptions it invalidated reran after it).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit_ts: Option<u64>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// How [`ExecTrace::steps`] are stored (the `steps` column).
#[derive(Deserialize)]
struct StoredSteps {
    steps: Vec<TraceStep>,
    #[serde(default)]
    dropped: u32,
}

/// [`StoredSteps`], borrowed for writing.
#[derive(Serialize)]
struct StoredStepsRef<'a> {
    steps: &'a [TraceStep],
    dropped: u32,
}

/// One function execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogEntry {
    /// Increasing row id (0 until the entry is written).
    pub id: i64,
    /// When the execution started, ms since the unix epoch.
    pub timestamp: i64,
    pub path: String,
    #[serde(with = "kind_serde")]
    pub kind: FunctionKind,
    /// A summary of the caller's identity (`None` when anonymous). Opaque: for display and filtering only.
    pub identity: Option<String>,
    pub duration_us: u64,
    pub outcome: LogOutcome,
    /// The full error message (with context) when the execution failed. Never redacted: this is server-side data.
    pub error: Option<String>,
    /// Captured log lines (see [`crate::log`]), including those of nested `ctx.run_*` calls.
    pub log_lines: Vec<String>,
    /// The args as JSON, cut to at most [`MAX_ARGS_BYTES`] bytes (then `args_truncated` is set, and the string may
    /// not be valid JSON).
    pub args: String,
    pub args_truncated: bool,
    /// Its trace: nested calls, timed steps, writer wait and commit, and the ids linking it to its caller.
    #[serde(flatten, default)]
    pub trace: ExecTrace,
}

impl LogEntry {
    /// About how many bytes it holds ([`MAX_QUEUED_BYTES`]): its strings, plus a little per string and for the rest.
    fn approx_bytes(&self) -> usize {
        const PER_STRING: usize = 24;
        let lines: usize = self.log_lines.iter().map(|l| l.len() + PER_STRING).sum();
        let steps: usize = self.trace.steps.iter().map(|s| s.name.len() + std::mem::size_of::<TraceStep>()).sum();
        std::mem::size_of::<LogEntry>()
            + self.path.len()
            + self.identity.as_ref().map_or(0, String::len)
            + self.error.as_ref().map_or(0, String::len)
            + self.args.len()
            + self.trace.job_id.as_ref().map_or(0, String::len)
            + lines
            + steps
    }
}

mod kind_serde {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::private::FunctionKind;

    pub fn serialize<S: Serializer>(k: &FunctionKind, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(k.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<FunctionKind, D::Error> {
        Ok(super::parse_kind(&String::deserialize(d)?))
    }
}

/// Serialize `args` and cut the result to [`MAX_ARGS_BYTES`] at a char boundary. Returns (json, truncated).
/// Serialization stops at the limit: large arguments cost no more than [`MAX_ARGS_BYTES`] of JSON.
pub fn truncate_args(args: &Value) -> (String, bool) {
    /// Keeps the first [`MAX_ARGS_BYTES`] bytes written, then fails, which ends the serialization.
    struct Bounded(Vec<u8>, bool);
    impl std::io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let room = MAX_ARGS_BYTES - self.0.len();
            if bytes.len() > room {
                self.0.extend_from_slice(&bytes[..room]);
                self.1 = true;
                return Err(std::io::Error::other("the logged arguments are full"));
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut out = Bounded(Vec::new(), false);
    let _ = serde_json::to_writer(&mut out, args);
    let Bounded(mut bytes, truncated) = out;
    // At the last char boundary (serde_json writes valid UTF-8 up to where the cut was).
    let valid = std::str::from_utf8(&bytes).map_or_else(|e| e.valid_up_to(), str::len);
    bytes.truncate(valid);
    (String::from_utf8(bytes).expect("valid up to here"), truncated)
}

/// Filter for [`Logs::query`]. Every field is optional; `Default` returns the newest [`DEFAULT_QUERY_LIMIT`] rows.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct LogFilter {
    /// Only paths starting with this (e.g. `"todos:"` or `"todos:list"`).
    pub path_prefix: Option<String>,
    /// Only this function (`"todos:add"`, not `"todos:add_later"`).
    pub path: Option<String>,
    #[serde(with = "opt_kind_serde")]
    pub kind: Option<FunctionKind>,
    pub outcome: Option<LogOutcome>,
    /// Only executions that started at or after this time (ms since the epoch).
    pub since: Option<i64>,
    /// Only executions that took at least this long (µs): the slow calls.
    pub min_duration_us: Option<u64>,
    /// At most this many rows (default [`DEFAULT_QUERY_LIMIT`], capped at [`MAX_QUERY_LIMIT`]).
    pub limit: Option<usize>,
    /// Only rows with `id < before_id`: pass the last id of the previous page to page backwards.
    pub before_id: Option<i64>,
    /// Only executions by this caller: an [`LogEntry::identity`] value (`"user:<id>"`, `"admin:<id>"`), or
    /// `"anonymous"` for anonymous callers.
    pub identity: Option<String>,
    /// Leave out rxferrix's own functions (paths under `_system/`, e.g. the dashboard's queries).
    pub exclude_system: bool,
    /// Leave out background work: scheduled jobs (crons and workflow steps included) and the functions they call, whose
    /// caller is [`SCHEDULER`]. What is left is what clients ran.
    pub exclude_background: bool,
    /// Leave out nested executions (`ctx.run_*` calls of another function, which its trace shows): only top-level
    /// ones.
    pub top_level: bool,
    /// Only the runs of this scheduled job ([`ExecTrace::job_id`]): one per attempt.
    pub job_id: Option<String>,
}

impl LogFilter {
    /// Whether `entry` passes every condition except `limit` and `before_id` (used to filter the live tail the same
    /// way [`Logs::query`] filters history).
    pub fn matches(&self, entry: &LogEntry) -> bool {
        self.path_prefix.as_deref().is_none_or(|p| entry.path.starts_with(p))
            && self.path.as_deref().is_none_or(|p| entry.path == p)
            && self.kind.is_none_or(|k| entry.kind == k)
            && self.outcome.is_none_or(|o| entry.outcome == o)
            && self.since.is_none_or(|t| entry.timestamp >= t)
            && self.min_duration_us.is_none_or(|d| entry.duration_us >= d)
            && self.identity.as_deref().is_none_or(|i| entry.identity.as_deref().unwrap_or(ANONYMOUS) == i)
            && !(self.exclude_system && crate::private::is_system_path(&entry.path))
            && !(self.exclude_background && entry.identity.as_deref() == Some(SCHEDULER))
            && !(self.top_level && entry.trace.parent_id.is_some())
            && self.job_id.as_deref().is_none_or(|j| entry.trace.job_id.as_deref() == Some(j))
    }
}

/// The [`LogFilter::identity`] value matching anonymous callers.
pub const ANONYMOUS: &str = "anonymous";

/// The [`LogEntry::identity`] of executions inside a scheduled job (they run anonymously, whoever scheduled them).
pub const SCHEDULER: &str = "scheduler";

/// SQL condition leaving out background work ([`LogFilter::exclude_background`]); `IS NOT` keeps anonymous rows.
const NOT_BACKGROUND: &str = " AND identity IS NOT 'scheduler'";

/// SQL condition leaving out system functions (`is_system_path`: the first path segment is exactly `_system`).
const NOT_SYSTEM: &str = " AND NOT (path = '_system' OR substr(path, 1, 8) IN ('_system/', '_system:'))";

mod opt_kind_serde {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::private::FunctionKind;

    pub fn serialize<S: Serializer>(k: &Option<FunctionKind>, s: S) -> Result<S::Ok, S::Error> {
        match k {
            Some(k) => s.serialize_some(k.as_str()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<FunctionKind>, D::Error> {
        Ok(Option::<String>::deserialize(d)?.map(|s| super::parse_kind(&s)))
    }
}

/// Per-function aggregates over a time window ([`Logs::stats`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct FunctionStats {
    pub path: String,
    #[serde(with = "kind_serde")]
    pub kind: FunctionKind,
    pub calls: u64,
    /// `user_errors + server_errors`.
    pub errors: u64,
    pub user_errors: u64,
    pub server_errors: u64,
    /// Median duration (nearest rank).
    pub p50_us: u64,
    /// 95th percentile duration (nearest rank).
    pub p95_us: u64,
    /// The slowest execution.
    pub max_us: u64,
}

/// Most buckets one [`Logs::timeseries`] call may produce.
pub const MAX_TIMESERIES_BUCKETS: i64 = 1500;

/// What [`Logs::timeseries`] aggregates: executions of `path` (or of every non-system function when `None`) that
/// started in `[since, until)`, in buckets of `bucket_ms`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeseriesSpec {
    pub path: Option<String>,
    /// ms since the epoch, inclusive. Rounded down to a multiple of `bucket_ms`, so buckets are aligned.
    pub since: i64,
    /// ms since the epoch, exclusive.
    pub until: i64,
    pub bucket_ms: i64,
    /// Leave out background work, as [`LogFilter::exclude_background`].
    pub exclude_background: bool,
}

/// One time bucket of [`Logs::timeseries`]: the executions that started in `[t, t + bucket)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimePoint {
    /// The bucket's start, ms since the epoch.
    pub t: i64,
    pub calls: u64,
    /// `user_errors + server_errors`.
    pub errors: u64,
    pub user_errors: u64,
    pub server_errors: u64,
    /// Median duration (nearest rank).
    pub p50_us: u64,
    /// 95th percentile duration (nearest rank).
    pub p95_us: u64,
    pub max_us: u64,
}

/// Where executions' time went, µs per execution on average ([`Logs::phases`]). The parts add up to the average
/// time from the call to the end: the writer wait comes before the execution's `duration_us`, the rest is in it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Phases {
    /// A mutation waiting for the writer ([`ExecTrace::wait_us`]).
    pub wait_us: u64,
    /// A mutation's commit ([`ExecTrace::commit_us`]).
    pub commit_us: u64,
    /// Reading and writing documents ([`ExecTrace::db_us`]).
    pub db_us: u64,
    /// Nested `ctx.run_*` calls, their own writer wait included.
    pub calls_us: u64,
    /// Steps timed with [`crate::log::step`] (and `ctx.send_email`).
    pub steps_us: u64,
    /// The rest: the function's own code, and rxferrix's work around it (decoding the args, checking the documents
    /// it writes, encoding the result).
    pub own_us: u64,
}

impl Phases {
    pub fn total_us(&self) -> u64 {
        self.wait_us + self.commit_us + self.db_us + self.calls_us + self.steps_us + self.own_us
    }
}

/// One time bucket of [`Logs::phases`]: the executions that started in `[t, t + bucket)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhasePoint {
    /// The bucket's start, ms since the epoch.
    pub t: i64,
    pub calls: u64,
    /// The average execution.
    pub avg: Phases,
    /// The average of the slowest 5% (from the call to the end, at least one execution).
    pub slow: Phases,
}

/// [`Logs::phases`]: one function's time by phase, per time bucket (oldest first, only buckets with executions) and
/// over the whole window. Only executions recorded with their phases count (those an older version wrote have none).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhaseSeries {
    pub calls: u64,
    /// Median and 95th percentile time from the call to the end (writer wait included), nearest rank.
    pub p50_us: u64,
    pub p95_us: u64,
    /// The average of the executions around the median (40th to 60th percentile).
    pub typical: Phases,
    /// The average of the slowest 5%.
    pub slow: Phases,
    pub points: Vec<PhasePoint>,
}

/// One function's mutations in a window, by the time they held the writer ([`Logs::writer_holders`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriterHolder {
    pub path: String,
    pub calls: u64,
    /// How long they held the writer in the window, in all: the sum of their durations without their commits (a
    /// mutation lets go of the writer when its writes join the commit batch, which other mutations' writes then join
    /// while it commits), counting only the part inside the window of one that began before it or ends after it.
    pub total_us: u64,
    pub p95_us: u64,
    pub max_us: u64,
    /// Of `calls`, those run by scheduled jobs (crons included) or functions they called.
    pub background_calls: u64,
}

/// Work run on the writer thread's connection ([`Logs::write_with`]).
type WriteFn = Box<dyn FnOnce(&mut Connection) + Send>;

enum Msg {
    /// An entry, and about how many bytes it holds ([`MAX_QUEUED_BYTES`]).
    Entry(Box<LogEntry>, usize),
    /// Run on the writer's connection (it replies itself).
    Write(WriteFn),
    /// Reply once everything sent before this message is written.
    Flush(oneshot::Sender<()>),
    /// Trim now, then reply.
    Trim(oneshot::Sender<()>),
}

struct Shared {
    path: PathBuf,
    /// The live tail, once someone has subscribed: its [`BROADCAST_CAPACITY`] slots take 344 KiB, empty ones too.
    live: OnceLock<broadcast::Sender<LogEntry>>,
    dropped: AtomicU64,
    /// Entries the writer hasn't taken yet ([`MAX_QUEUED`]).
    queued: AtomicUsize,
    /// About how many bytes the entries the writer hasn't written yet hold ([`MAX_QUEUED_BYTES`]).
    queued_bytes: AtomicUsize,
    /// Lazily opened read-only connection for queries.
    reader: Mutex<Option<Connection>>,
    /// Held while one function's entries are deleted ([`Logs::clear`]): two at once would write twice as much.
    clearing: ClearLock,
}

/// The lock of [`Shared::clearing`]. It guards no data, so a panic leaves nothing half changed: [`Logs`] stays
/// `UnwindSafe`, which tokio's `Mutex` alone would take from it (a breaking change of the public API).
#[derive(Default)]
struct ClearLock(tokio::sync::Mutex<()>);

impl std::panic::UnwindSafe for ClearLock {}
impl std::panic::RefUnwindSafe for ClearLock {}

/// Handle to the execution log. Cheap to clone. The writer thread stops when every handle is dropped.
#[derive(Clone)]
pub struct Logs {
    tx: Sender<Msg>,
    shared: Arc<Shared>,
    closed: tokio::sync::watch::Receiver<()>,
}

impl std::fmt::Debug for Logs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Logs").field("path", &self.shared.path).finish()
    }
}

impl Logs {
    /// Open (creating if needed) the log database at `path` and start the writer thread.
    pub fn open(path: &Path, retention: LogRetention) -> anyhow::Result<Logs> {
        let conn = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        let mode: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
        anyhow::ensure!(mode.eq_ignore_ascii_case("wal"), "could not enable WAL mode on aux.db (got {mode})");
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        crate::db::storage::stable_plans(&conn)?;
        // A trim deletes many rows at once, growing the WAL well past the automatic checkpoint's 4 MB; without a limit
        // the file stays that size after the WAL restarts (112 MB after an hour of heavy traffic).
        conn.pragma_update(None, "journal_size_limit", 16i64 << 20)?;
        conn.execute_batch(DDL)?;
        add_trace_columns(&conn)?;
        crate::scheduler::history::ensure_schema(&conn)?;
        trim(&conn, &retention)?;

        let shared = Arc::new(Shared {
            path: path.to_path_buf(),
            live: OnceLock::new(),
            dropped: AtomicU64::new(0),
            queued: AtomicUsize::new(0),
            queued_bytes: AtomicUsize::new(0),
            reader: Mutex::new(None),
            clearing: ClearLock::default(),
        });
        let (open, closed) = tokio::sync::watch::channel(());
        let (tx, rx) = std::sync::mpsc::channel();
        let thread_shared = shared.clone();
        std::thread::Builder::new()
            .name("rxferrix-exec-log".into())
            .spawn(move || {
                writer_loop(conn, rx, thread_shared, retention);
                drop(open);
            })
            .context("spawning the execution log writer")?;
        Ok(Logs { tx, shared, closed })
    }

    /// Told when the log's writer has closed its file, a moment after the last handle is gone.
    pub(crate) fn closed(&self) -> crate::db::Closed {
        crate::db::Closed(self.closed.clone())
    }

    /// Record an execution. Never blocks: if the writer is behind (its queue is full, or holds
    /// [`MAX_QUEUED_BYTES`]), the entry is dropped and counted.
    pub fn record(&self, entry: LogEntry) {
        let bytes = entry.approx_bytes();
        let (queued, queued_bytes) = (&self.shared.queued, &self.shared.queued_bytes);
        // (Both counted, whichever is too much.)
        let many = queued.fetch_add(1, Ordering::Relaxed) >= MAX_QUEUED;
        let large = queued_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes > MAX_QUEUED_BYTES;
        if many || large || self.tx.send(Msg::Entry(Box::new(entry), bytes)).is_err() {
            queued.fetch_sub(1, Ordering::Relaxed);
            queued_bytes.fetch_sub(bytes, Ordering::Relaxed);
            self.shared.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Entries dropped because the writer could not keep up, since startup.
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Live tail: every entry, after it has been written (so it carries its id).
    pub fn subscribe(&self) -> broadcast::Receiver<LogEntry> {
        self.shared.live.get_or_init(|| broadcast::channel(BROADCAST_CAPACITY).0).subscribe()
    }

    /// Wait until every entry recorded before this call is written.
    pub async fn flush(&self) -> anyhow::Result<()> {
        self.round_trip(Msg::Flush).await
    }

    /// Apply the retention limits now (normally periodic), after writing what is queued.
    pub async fn trim_now(&self) -> anyhow::Result<()> {
        self.round_trip(Msg::Trim).await
    }

    /// Delete the executions of the function `path` recorded before this call, or all there are (rxferrix's own
    /// functions included, and those recorded in the moment until it runs). Returns how many. Ids go on from where they were, the job history (also in `aux.db`)
    /// stays, and the file keeps its size: new entries fill the space.
    ///
    /// The app goes on meanwhile. Deleting everything is quick; one function's entries are deleted a few at a time, with
    /// pauses in which the log's writer records new ones and the disk serves the app's commits, which takes up to
    /// minutes in a large log. One such call runs at a time; others wait for it. Dropping the future stops it halfway.
    pub async fn clear(&self, path: Option<String>) -> anyhow::Result<u64> {
        // One function's entries written from here on stay, so a busy log doesn't keep this going.
        let last = self.last_id().await?;
        match path {
            Some(path) => self.clear_function(path, last).await,
            // SQLite drops the table's pages without writing them: 0.2 s and 0.4 MB written for 500,000 entries.
            None => self.write_with(|conn| Ok(conn.execute("DELETE FROM _logs", [])? as u64)).await,
        }
    }

    /// The id of the newest entry, once every entry recorded before this call is written; 0 without any.
    pub(crate) async fn last_id(&self) -> anyhow::Result<i64> {
        // The writer may run work before the entries it has already taken from the queue are written: write them first.
        self.flush().await?;
        self.write_with(|conn| Ok(conn.query_row("SELECT coalesce(max(id), 0) FROM _logs", [], |r| r.get(0))?)).await
    }

    /// Whether one function's entries are being deleted ([`Logs::clear`]), or a call waits for its turn to.
    pub(crate) fn is_clearing(&self) -> bool {
        self.shared.clearing.0.try_lock().is_err()
    }

    /// [`Logs::clear`] of one function: its entries up to the id `last`.
    pub(crate) async fn clear_function(&self, path: String, last: i64) -> anyhow::Result<u64> {
        let _one_at_a_time = self.shared.clearing.0.lock().await;
        let path: Arc<str> = path.into();
        let mut deleted = 0;
        loop {
            let path = path.clone();
            let (n, pause) = self
                .write_with(move |conn| {
                    let started = Instant::now();
                    let n = clear_step(conn, &path, last, CLEAR_STEP)?;
                    // The pages in the WAL, all written to the database now unless a reader still needs some.
                    let pages: i64 = conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))?;
                    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |r| r.get(0))?;
                    Ok((n, clear_pause(started.elapsed(), (pages.max(0) * page_size) as u64)))
                })
                .await?;
            if n == 0 {
                return Ok(deleted);
            }
            deleted += n;
            tokio::time::sleep(pause).await;
        }
    }

    async fn round_trip(&self, msg: fn(oneshot::Sender<()>) -> Msg) -> anyhow::Result<()> {
        let (done_tx, done_rx) = oneshot::channel();
        self.tx.send(msg(done_tx)).map_err(|_| anyhow::anyhow!("execution log writer stopped"))?;
        done_rx.await.map_err(|_| anyhow::anyhow!("execution log writer stopped"))
    }

    /// Run `f` on the writer thread's connection (between batches of entries) and return its result. Unlike
    /// [`Logs::record`], however full the queue is: the work is never dropped.
    pub(crate) async fn write_with<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> anyhow::Result<R> + Send + 'static,
    ) -> anyhow::Result<R> {
        let (done_tx, done_rx) = oneshot::channel();
        let work: WriteFn = Box::new(move |conn| {
            let _ = done_tx.send(f(conn));
        });
        self.tx.send(Msg::Write(work)).map_err(|_| anyhow::anyhow!("execution log writer stopped"))?;
        done_rx.await.map_err(|_| anyhow::anyhow!("execution log writer stopped"))?
    }

    /// Run `f` on the shared read-only connection.
    pub(crate) async fn with_reader<R: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> anyhow::Result<R> + Send + 'static,
    ) -> anyhow::Result<R> {
        let shared = self.shared.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = shared.reader.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                let conn = Connection::open_with_flags(
                    &shared.path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )?;
                conn.pragma_update(None, "busy_timeout", 5000)?;
                crate::db::storage::stable_plans(&conn)?;
                *guard = Some(conn);
            }
            f(guard.as_ref().expect("opened above"))
        })
        .await?
    }

    /// Entries matching `filter`, newest first.
    pub async fn query(&self, filter: LogFilter) -> anyhow::Result<Vec<LogEntry>> {
        self.with_reader(move |conn| query(conn, &filter)).await
    }

    /// Every execution of the trace `trace_id` (the span id of its top-level execution), oldest first: the
    /// top-level execution and its nested calls, at most [`MAX_QUERY_LIMIT`]. Past that many, the top-level
    /// execution and the execution `span` are always among them, then as many of the calls `span` made as fit.
    pub async fn trace(&self, trace_id: u64, span: Option<u64>) -> anyhow::Result<Vec<LogEntry>> {
        self.with_reader(move |conn| trace(conn, trace_id, span)).await
    }

    /// Per-function calls, errors and p50/p95/max duration for executions that started at or after `since`
    /// (ms since the epoch), sorted by path; without background work with `exclude_background`
    /// ([`LogFilter::exclude_background`]).
    pub async fn stats(&self, since: i64, exclude_background: bool) -> anyhow::Result<Vec<FunctionStats>> {
        self.with_reader(move |conn| stats(conn, since, exclude_background)).await
    }

    /// Calls, errors and p50/p95/max duration per time bucket (oldest first; only buckets with executions), for the
    /// executions [`TimeseriesSpec`] selects. Fails if the spec is empty or inverted, or asks for more than
    /// [`MAX_TIMESERIES_BUCKETS`] buckets.
    pub async fn timeseries(&self, spec: TimeseriesSpec) -> anyhow::Result<Vec<TimePoint>> {
        anyhow::ensure!(spec.bucket_ms > 0, "the bucket must be positive");
        anyhow::ensure!(spec.until > spec.since, "`until` must be after `since`");
        let buckets = bucket_count(spec.since, spec.until, spec.bucket_ms);
        anyhow::ensure!(
            buckets <= MAX_TIMESERIES_BUCKETS as i128,
            "{buckets} buckets requested; at most {MAX_TIMESERIES_BUCKETS} (use a larger bucket or a shorter range)"
        );
        let since = spec.since.max(0).div_euclid(spec.bucket_ms) * spec.bucket_ms;
        self.with_reader(move |conn| timeseries(conn, &TimeseriesSpec { since, ..spec })).await
    }

    /// One function's time by phase (`spec.path` is required): per bucket as [`Logs::timeseries`], and over the
    /// whole window. At most [`MAX_TIMESERIES_BUCKETS`] buckets.
    pub async fn phases(&self, spec: TimeseriesSpec) -> anyhow::Result<PhaseSeries> {
        anyhow::ensure!(spec.path.is_some(), "`path` is required");
        anyhow::ensure!(spec.bucket_ms > 0, "the bucket must be positive");
        anyhow::ensure!(spec.until > spec.since, "`until` must be after `since`");
        let buckets = bucket_count(spec.since, spec.until, spec.bucket_ms);
        anyhow::ensure!(buckets <= MAX_TIMESERIES_BUCKETS as i128, "{buckets} buckets requested");
        let since = spec.since.max(0).div_euclid(spec.bucket_ms) * spec.bucket_ms;
        self.with_reader(move |conn| phases(conn, &TimeseriesSpec { since, ..spec })).await
    }

    /// The functions whose mutations held the writer longest in `[since, until)` (ms since the epoch), longest first:
    /// what other mutations waited for. At most `limit`.
    pub async fn writer_holders(&self, since: i64, until: i64, limit: usize) -> anyhow::Result<Vec<WriterHolder>> {
        self.with_reader(move |conn| writer_holders(conn, since, until, limit)).await
    }
}

fn writer_loop(mut conn: Connection, rx: Receiver<Msg>, shared: Arc<Shared>, retention: LogRetention) {
    let mut next_trim = Instant::now() + retention.trim_interval;
    // Rows written since the last trim, and how many of them call for the next ([`TRIM_SHARE`]).
    let (mut written, trim_after) = (0u64, (retention.max_rows / TRIM_SHARE).max(BATCH as u64));
    let mut batch: Vec<LogEntry> = Vec::new();
    // What the batch's entries hold, given back to the queue's budget once they are written (or dropped).
    let mut batch_bytes = 0;
    let mut replies: Vec<(oneshot::Sender<()>, bool)> = Vec::new();
    loop {
        let timeout = next_trim.saturating_duration_since(Instant::now());
        let first = match rx.recv_timeout(timeout) {
            Ok(m) => Some(m),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        let mut want_trim = first.is_none();
        let mut handle = |msg: Msg, batch: &mut Vec<LogEntry>, replies: &mut Vec<_>| match msg {
            Msg::Entry(e, bytes) => {
                batch.push(*e);
                batch_bytes += bytes;
                shared.queued.fetch_sub(1, Ordering::Relaxed);
            }
            Msg::Write(work) => work(&mut conn),
            Msg::Flush(reply) => replies.push((reply, false)),
            Msg::Trim(reply) => replies.push((reply, true)),
        };
        let mut next = first;
        while let Some(msg) = next {
            handle(msg, &mut batch, &mut replies);
            if batch.len() >= BATCH {
                break;
            }
            next = rx.try_recv().ok();
        }
        // A batch that isn't full gathers more entries first, unless someone waits for it to be written. Gathering ends
        // at a flush or trim request, or at work for the connection (job history, retention), which then runs after
        // the batch is written, not before.
        let mut after_batch = None;
        if !batch.is_empty() && batch.len() < BATCH && replies.is_empty() {
            std::thread::sleep(GATHER);
            while let Ok(msg) = rx.try_recv() {
                if let Msg::Write(work) = msg {
                    after_batch = Some(work);
                    break;
                }
                handle(msg, &mut batch, &mut replies);
                if batch.len() >= BATCH || !replies.is_empty() {
                    break;
                }
            }
        }
        if !batch.is_empty() {
            match insert_batch(&mut conn, &mut batch) {
                Ok(()) => {
                    written += batch.len() as u64;
                    match shared.live.get() {
                        Some(live) => batch.drain(..).for_each(|e| drop(live.send(e))),
                        None => batch.clear(),
                    }
                }
                Err(e) => {
                    tracing::warn!("execution log: dropping {} entries: {e:#}", batch.len());
                    shared.dropped.fetch_add(batch.len() as u64, Ordering::Relaxed);
                    batch.clear();
                }
            }
        }
        shared.queued_bytes.fetch_sub(std::mem::take(&mut batch_bytes), Ordering::Relaxed);
        if let Some(work) = after_batch {
            work(&mut conn);
        }
        want_trim |= replies.iter().any(|(_, trim)| *trim) || Instant::now() >= next_trim || written >= trim_after;
        if want_trim {
            if let Err(e) = trim(&conn, &retention) {
                tracing::warn!("execution log: trimming failed: {e:#}");
            }
            next_trim = Instant::now() + retention.trim_interval;
            written = 0;
        }
        for (reply, _) in replies.drain(..) {
            let _ = reply.send(());
        }
    }
}

fn insert_batch(conn: &mut Connection, batch: &mut [LogEntry]) -> anyhow::Result<()> {
    let tx = conn.transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO _logs (timestamp, path, kind, identity, duration_us, outcome, error, log_lines, args, args_truncated,
                                span_id, parent_id, trace_id, wait_us, commit_us, steps, db_us, job_id, commit_ts)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)",
        )?;
        for e in batch.iter_mut() {
            let t = &e.trace;
            let steps = if t.steps.is_empty() && t.steps_dropped == 0 {
                None
            } else {
                Some(serde_json::to_string(&StoredStepsRef { steps: &t.steps, dropped: t.steps_dropped })?)
            };
            stmt.execute(params![
                e.timestamp,
                e.path,
                e.kind.as_str(),
                e.identity,
                e.duration_us as i64,
                e.outcome.as_str(),
                e.error,
                serde_json::to_string(&e.log_lines)?,
                e.args,
                e.args_truncated,
                t.span_id.map(|v| v as i64),
                t.parent_id.map(|v| v as i64),
                t.trace_id.map(|v| v as i64),
                t.wait_us.map(|v| v as i64),
                t.commit_us.map(|v| v as i64),
                steps,
                t.db_us.map(|v| v as i64),
                t.job_id,
                t.commit_ts.map(|v| v as i64),
            ])?;
            e.id = tx.last_insert_rowid();
        }
    }
    tx.commit()?;
    Ok(())
}

/// The pause after a step of [`Logs::clear`] that took `took` and left `bytes` in the WAL: written twice, to the WAL
/// and to the database.
fn clear_pause(took: Duration, bytes: u64) -> Duration {
    let rate = Duration::from_secs_f64(2.0 * bytes as f64 / CLEAR_BYTES_PER_SEC as f64);
    (took * CLEAR_PAUSE).max(rate).min(CLEAR_MAX_PAUSE)
}

/// One step of [`Logs::clear`]: delete entries of the function `path` up to the id `last` for about
/// `budget`, oldest first, in one transaction. Returns how many; 0 only when none are left: however late it is, it
/// deletes some.
fn clear_step(conn: &mut Connection, path: &str, last: i64, budget: Duration) -> anyhow::Result<u64> {
    let started = Instant::now();
    let tx = conn.transaction()?;
    let mut deleted = 0;
    {
        let mut stmt = tx.prepare_cached(
            "DELETE FROM _logs WHERE id IN (SELECT id FROM _logs WHERE path = ?1 AND id <= ?2 ORDER BY id LIMIT ?3)",
        )?;
        loop {
            let n = stmt.execute(params![path, last, CLEAR_ROWS as i64])?;
            deleted += n as u64;
            if n < CLEAR_ROWS || started.elapsed() >= budget {
                break;
            }
        }
    }
    tx.commit()?;
    Ok(deleted)
}

fn trim(conn: &Connection, retention: &LogRetention) -> anyhow::Result<()> {
    let cutoff = crate::db::wall_clock_ms() as i64 - retention.max_age.as_millis() as i64;
    let by_age = conn.execute("DELETE FROM _logs WHERE timestamp < ?1", [cutoff])?;
    // Ids increase with insertion, so "the newest max_rows" is "id > the max_rows-th largest id".
    let by_count = conn.execute(
        "DELETE FROM _logs WHERE id <= (SELECT id FROM _logs ORDER BY id DESC LIMIT 1 OFFSET ?1)",
        [retention.max_rows as i64],
    )?;
    if by_age + by_count > 0 {
        tracing::debug!(by_age, by_count, "execution log trimmed");
    }
    Ok(())
}

fn row_to_entry(r: &rusqlite::Row<'_>) -> rusqlite::Result<LogEntry> {
    let kind: String = r.get(3)?;
    let outcome: String = r.get(6)?;
    let lines: String = r.get(8)?;
    Ok(LogEntry {
        id: r.get(0)?,
        timestamp: r.get(1)?,
        path: r.get(2)?,
        kind: parse_kind(&kind),
        identity: r.get(4)?,
        duration_us: r.get::<_, i64>(5)? as u64,
        outcome: LogOutcome::parse(&outcome),
        error: r.get(7)?,
        log_lines: serde_json::from_str(&lines).unwrap_or_default(),
        args: r.get(9)?,
        args_truncated: r.get(10)?,
        trace: {
            let id = |i: usize| r.get::<_, Option<i64>>(i).map(|v| v.map(|v| v as u64));
            let stored: Option<String> = r.get(16)?;
            let stored = stored.and_then(|s| serde_json::from_str::<StoredSteps>(&s).ok());
            let (steps, steps_dropped) = stored.map_or_else(Default::default, |s| (s.steps, s.dropped));
            ExecTrace {
                span_id: id(11)?,
                parent_id: id(12)?,
                trace_id: id(13)?,
                wait_us: id(14)?,
                commit_us: id(15)?,
                steps,
                steps_dropped,
                db_us: id(17)?,
                job_id: r.get(18)?,
                commit_ts: id(19)?,
            }
        },
    })
}

/// The columns [`row_to_entry`] reads, in order.
const ENTRY_COLUMNS: &str = "id, timestamp, path, kind, identity, duration_us, outcome, error, log_lines, args, \
                             args_truncated, span_id, parent_id, trace_id, wait_us, commit_us, steps, db_us, job_id, \
                             commit_ts";

fn trace(conn: &Connection, trace_id: u64, span: Option<u64>) -> anyhow::Result<Vec<LogEntry>> {
    // A trace's root is written last (an execution is recorded when it ends): past the limit, the root and `span`
    // come first, then `span`'s direct calls, then the oldest of the rest.
    let sql = format!(
        "SELECT {ENTRY_COLUMNS} FROM _logs WHERE trace_id = ?1
         ORDER BY CASE WHEN span_id = ?1 OR span_id = ?2 THEN 0 WHEN parent_id = ?2 THEN 1 ELSE 2 END, id
         LIMIT {MAX_QUERY_LIMIT}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let span = span.unwrap_or(trace_id);
    let rows = stmt.query_map([trace_id as i64, span as i64], row_to_entry)?;
    let mut entries: Vec<LogEntry> = rows.collect::<Result<_, _>>()?;
    entries.sort_unstable_by_key(|e| e.id);
    Ok(entries)
}

fn query(conn: &Connection, f: &LogFilter) -> anyhow::Result<Vec<LogEntry>> {
    let mut sql = format!("SELECT {ENTRY_COLUMNS} FROM _logs WHERE 1 = 1");
    let mut args: Vec<rusqlite::types::Value> = Vec::new();
    // Appends `clause` with every `?` replaced by the number of the parameter `v`.
    let mut arg = |sql: &mut String, clause: &str, v: rusqlite::types::Value| {
        args.push(v);
        sql.push_str(&clause.replace('?', &format!("?{}", args.len())));
    };
    if let Some(prefix) = &f.path_prefix {
        arg(&mut sql, " AND substr(path, 1, length(?)) = ?", prefix.clone().into());
    }
    if let Some(path) = &f.path {
        arg(&mut sql, " AND path = ?", path.clone().into());
    }
    if let Some(kind) = f.kind {
        arg(&mut sql, " AND kind = ?", kind.as_str().to_string().into());
    }
    if let Some(outcome) = f.outcome {
        arg(&mut sql, " AND outcome = ?", outcome.as_str().to_string().into());
    }
    if let Some(since) = f.since {
        arg(&mut sql, " AND timestamp >= ?", since.into());
    }
    if let Some(min) = f.min_duration_us {
        arg(&mut sql, " AND duration_us >= ?", (min.min(i64::MAX as u64) as i64).into());
    }
    if let Some(before) = f.before_id {
        arg(&mut sql, " AND id < ?", before.into());
    }
    match f.identity.as_deref() {
        None => {}
        Some(ANONYMOUS) => sql.push_str(" AND identity IS NULL"),
        Some(identity) => arg(&mut sql, " AND identity = ?", identity.to_string().into()),
    }
    if f.exclude_system {
        sql.push_str(NOT_SYSTEM);
    }
    if f.exclude_background {
        sql.push_str(NOT_BACKGROUND);
    }
    if f.top_level {
        sql.push_str(" AND parent_id IS NULL");
    }
    if let Some(job) = &f.job_id {
        arg(&mut sql, " AND job_id = ?", job.clone().into());
    }
    let limit = f.limit.unwrap_or(DEFAULT_QUERY_LIMIT).min(MAX_QUERY_LIMIT);
    arg(&mut sql, " ORDER BY id DESC LIMIT ?", (limit as i64).into());
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_entry)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The rows [`stats`] aggregates: those of the window, through `_logs_by_timestamp`. Grouped by path in memory, not
/// by SQLite: sorting them (or walking `_logs_by_path`, which reads every row of the log) cost more than the rest.
fn stats_sql(exclude_background: bool) -> String {
    let filter = if exclude_background { NOT_BACKGROUND } else { "" };
    format!("SELECT path, kind, outcome, duration_us FROM _logs WHERE timestamp >= ?1{filter}")
}

fn stats(conn: &Connection, since: i64, exclude_background: bool) -> anyhow::Result<Vec<FunctionStats>> {
    let mut stmt = conn.prepare(&stats_sql(exclude_background))?;
    let mut rows = stmt.query([since])?;
    let mut by_path: std::collections::HashMap<String, (FunctionStats, Vec<u64>)> = Default::default();
    while let Some(r) = rows.next()? {
        // Read in place: only a path seen for the first time is copied.
        let path = r.get_ref(0)?.as_str()?;
        let outcome = LogOutcome::parse(r.get_ref(2)?.as_str()?);
        let duration = r.get::<_, i64>(3)? as u64;
        let add = |(s, durations): &mut (FunctionStats, Vec<u64>)| {
            s.calls += 1;
            match outcome {
                LogOutcome::Success => {}
                LogOutcome::UserError => s.user_errors += 1,
                LogOutcome::ServerError => s.server_errors += 1,
            }
            durations.push(duration);
        };
        if let Some(entry) = by_path.get_mut(path) {
            add(entry);
            continue;
        }
        let s = FunctionStats {
            path: path.to_string(),
            kind: parse_kind(r.get_ref(1)?.as_str()?),
            calls: 0,
            errors: 0,
            user_errors: 0,
            server_errors: 0,
            p50_us: 0,
            p95_us: 0,
            max_us: 0,
        };
        let mut entry = (s, Vec::new());
        add(&mut entry);
        by_path.insert(path.to_string(), entry);
    }
    let mut out: Vec<_> = by_path.into_values().collect();
    out.sort_unstable_by(|(a, _), (b, _)| a.path.cmp(&b.path));
    Ok(out
        .into_iter()
        .map(|(mut s, mut d)| {
            d.sort_unstable();
            s.errors = s.user_errors + s.server_errors;
            s.p50_us = percentile(&d, 0.50);
            s.p95_us = percentile(&d, 0.95);
            s.max_us = d.last().copied().unwrap_or(0);
            s
        })
        .collect())
}

/// How many buckets of `bucket_ms` (> 0) cover `[since, until)` once `since` is rounded down to a bucket boundary
/// (in `i128`: no overflow for any inputs).
pub fn bucket_count(since: i64, until: i64, bucket_ms: i64) -> i128 {
    let (since, until, bucket) = (since as i128, until as i128, bucket_ms.max(1) as i128);
    let start = since.div_euclid(bucket) * bucket;
    (until - start + bucket - 1).div_euclid(bucket)
}

fn timeseries(conn: &Connection, spec: &TimeseriesSpec) -> anyhow::Result<Vec<TimePoint>> {
    let mut sql =
        String::from("SELECT timestamp, outcome, duration_us FROM _logs WHERE timestamp >= ?1 AND timestamp < ?2");
    let mut args: Vec<rusqlite::types::Value> = vec![spec.since.into(), spec.until.into()];
    match &spec.path {
        Some(path) => {
            sql.push_str(" AND path = ?3");
            args.push(path.clone().into());
        }
        None => sql.push_str(NOT_SYSTEM),
    }
    if spec.exclude_background {
        sql.push_str(NOT_BACKGROUND);
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(args))?;
    let mut buckets: std::collections::BTreeMap<i64, (TimePoint, Vec<u64>)> = std::collections::BTreeMap::new();
    while let Some(r) = rows.next()? {
        let timestamp: i64 = r.get(0)?;
        let outcome = LogOutcome::parse(&r.get::<_, String>(1)?);
        let duration = r.get::<_, i64>(2)?.max(0) as u64;
        let t = spec.since + (timestamp - spec.since) / spec.bucket_ms * spec.bucket_ms;
        let (point, durations) = buckets.entry(t).or_insert_with(|| {
            (
                TimePoint { t, calls: 0, errors: 0, user_errors: 0, server_errors: 0, p50_us: 0, p95_us: 0, max_us: 0 },
                Vec::new(),
            )
        });
        point.calls += 1;
        match outcome {
            LogOutcome::Success => {}
            LogOutcome::UserError => point.user_errors += 1,
            LogOutcome::ServerError => point.server_errors += 1,
        }
        durations.push(duration);
    }
    Ok(buckets
        .into_values()
        .map(|(mut p, mut d)| {
            d.sort_unstable();
            p.errors = p.user_errors + p.server_errors;
            p.p50_us = percentile(&d, 0.50);
            p.p95_us = percentile(&d, 0.95);
            p.max_us = d.last().copied().unwrap_or(0);
            p
        })
        .collect())
}

/// An execution's phases, from its row's columns (`steps` as stored).
fn row_phases(duration: u64, wait: u64, commit: u64, db: u64, steps: Option<&str>) -> Phases {
    // Time covered by nested calls, then the time covered by timed steps and no call: concurrent ones count once.
    let (mut calls, mut timed) = (0u64, 0u64);
    if let Some(stored) = steps.and_then(|s| serde_json::from_str::<StoredSteps>(s).ok()) {
        let span = |s: &TraceStep| (s.start_us, s.start_us.saturating_add(s.duration_us));
        let mut spans: Vec<(u64, u64)> = stored.steps.iter().filter(|s| s.kind != StepKind::Step).map(span).collect();
        calls = covered_us(&mut spans);
        spans.extend(stored.steps.iter().filter(|s| s.kind == StepKind::Step).map(span));
        timed = covered_us(&mut spans) - calls;
    }
    // Steps can still cover more than the time left beside the commit and database: scale them down to it.
    let commit = commit.min(duration);
    let db = db.min(duration - commit);
    let room = duration - commit - db;
    if calls + timed > room {
        let sum = calls + timed;
        calls = (u128::from(calls) * u128::from(room) / u128::from(sum)) as u64;
        timed = room - calls;
    }
    Phases {
        wait_us: wait,
        commit_us: commit,
        db_us: db,
        calls_us: calls,
        steps_us: timed,
        own_us: room - calls - timed,
    }
}

/// How much time the `(start, end)` intervals cover, overlaps counted once (sorts them).
fn covered_us(spans: &mut [(u64, u64)]) -> u64 {
    spans.sort_unstable();
    let (mut total, mut reach) = (0u64, 0u64);
    for &(start, end) in spans.iter() {
        let start = start.max(reach);
        if end > start {
            total += end - start;
            reach = end;
        }
    }
    total
}

/// The average of `rows` (none: all zero).
fn average(rows: &[Phases]) -> Phases {
    let n = rows.len().max(1) as u64;
    let sum = |f: fn(&Phases) -> u64| rows.iter().map(f).sum::<u64>() / n;
    Phases {
        wait_us: sum(|p| p.wait_us),
        commit_us: sum(|p| p.commit_us),
        db_us: sum(|p| p.db_us),
        calls_us: sum(|p| p.calls_us),
        steps_us: sum(|p| p.steps_us),
        own_us: sum(|p| p.own_us),
    }
}

/// `rows` sorted by total, with the averages of the slowest 5% (at least one) and of the 40th to 60th percentile.
fn slow_and_typical(rows: &mut [Phases]) -> (Phases, Phases) {
    rows.sort_unstable_by_key(Phases::total_us);
    let n = rows.len();
    let slow = &rows[n - (n / 20).max(1).min(n)..];
    let typical = &rows[n * 2 / 5..(n * 3 / 5).max(n * 2 / 5 + 1).min(n)];
    (average(slow), average(typical))
}

fn phases(conn: &Connection, spec: &TimeseriesSpec) -> anyhow::Result<PhaseSeries> {
    let mut sql = String::from(
        "SELECT timestamp, duration_us, wait_us, commit_us, db_us, steps FROM _logs
         WHERE timestamp >= ?1 AND timestamp < ?2 AND path = ?3 AND id >= ?4",
    );
    if spec.exclude_background {
        sql.push_str(NOT_BACKGROUND);
    }
    let mut stmt = conn.prepare(&sql)?;
    let path = spec.path.clone().unwrap_or_default();
    // Rows an older version wrote have no phases: everything in them would look like the function's own time.
    let phases_from: i64 = conn
        .query_row("SELECT value FROM _logs_meta WHERE key = 'phases_from'", [], |r| r.get(0))
        .optional()?
        .unwrap_or(0);
    let mut rows = stmt.query(params![spec.since, spec.until, path, phases_from])?;
    let mut buckets: std::collections::BTreeMap<i64, Vec<Phases>> = std::collections::BTreeMap::new();
    let us = |r: &rusqlite::Row<'_>, i: usize| r.get::<_, Option<i64>>(i).map(|v| v.unwrap_or(0).max(0) as u64);
    while let Some(r) = rows.next()? {
        let timestamp: i64 = r.get(0)?;
        let steps = r.get_ref(5)?.as_str_or_null()?;
        let row = row_phases(us(r, 1)?, us(r, 2)?, us(r, 3)?, us(r, 4)?, steps);
        let t = spec.since + (timestamp - spec.since) / spec.bucket_ms * spec.bucket_ms;
        buckets.entry(t).or_default().push(row);
    }
    let mut points = Vec::with_capacity(buckets.len());
    let mut all = Vec::new();
    for (t, mut rows) in buckets {
        let avg = average(&rows);
        let (slow, _) = slow_and_typical(&mut rows);
        points.push(PhasePoint { t, calls: rows.len() as u64, avg, slow });
        all.append(&mut rows);
    }
    if all.is_empty() {
        return Ok(PhaseSeries::default());
    }
    let (slow, typical) = slow_and_typical(&mut all);
    let totals: Vec<u64> = all.iter().map(Phases::total_us).collect();
    Ok(PhaseSeries {
        calls: all.len() as u64,
        p50_us: percentile(&totals, 0.50),
        p95_us: percentile(&totals, 0.95),
        typical,
        slow,
        points,
    })
}

/// How long before a window [`writer_holders`] looks for mutations still holding the writer in it: twelve times the
/// default mutation timeout.
const WRITER_HOLD_LOOKBACK_MS: i64 = 60_000;

fn writer_holders(conn: &Connection, since: i64, until: i64, limit: usize) -> anyhow::Result<Vec<WriterHolder>> {
    let mut stmt = conn.prepare(
        // A mutation holds the writer from its start (its timestamp: when it got the writer) until its writes join
        // the commit batch, before the batch commits: about its duration without its commit (the commit phase begins
        // just before the writer is handed back, with writing its journal entry and idempotency record).
        "SELECT path, timestamp, max(duration_us - coalesce(commit_us, 0), 0), identity IS 'scheduler' FROM _logs
         WHERE timestamp >= ?1 AND timestamp < ?2 AND kind = 'mutation'",
    )?;
    let mut rows = stmt.query(params![since.saturating_sub(WRITER_HOLD_LOOKBACK_MS), until])?;
    let (from_us, to_us) = (since.saturating_mul(1000), until.saturating_mul(1000));
    let mut by_path: std::collections::HashMap<String, (Vec<u64>, u64)> = Default::default();
    while let Some(r) = rows.next()? {
        let path = r.get_ref(0)?.as_str()?;
        let start = r.get::<_, i64>(1)?.saturating_mul(1000);
        let hold = r.get::<_, i64>(2)?.max(0);
        // Only the part of its hold inside the window: one that began before it still held up the calls in it.
        let duration = (start.saturating_add(hold).min(to_us) - start.max(from_us)).max(0) as u64;
        if duration == 0 && !(from_us..to_us).contains(&start) {
            continue;
        }
        let background: bool = r.get(3)?;
        let entry = match by_path.get_mut(path) {
            Some(e) => e,
            None => by_path.entry(path.to_string()).or_default(),
        };
        entry.0.push(duration);
        entry.1 += u64::from(background);
    }
    let mut out: Vec<WriterHolder> = by_path
        .into_iter()
        .map(|(path, (mut d, background_calls))| {
            d.sort_unstable();
            WriterHolder {
                path,
                calls: d.len() as u64,
                total_us: d.iter().sum(),
                p95_us: percentile(&d, 0.95),
                max_us: d.last().copied().unwrap_or(0),
                background_calls,
            }
        })
        .collect();
    out.sort_unstable_by(|a, b| b.total_us.cmp(&a.total_us).then_with(|| a.path.cmp(&b.path)));
    out.truncate(limit);
    Ok(out)
}

/// Nearest-rank percentile of sorted values (0 for none).
fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str, kind: FunctionKind, outcome: LogOutcome, duration_us: u64, timestamp: i64) -> LogEntry {
        LogEntry {
            id: 0,
            timestamp,
            path: path.into(),
            kind,
            identity: None,
            duration_us,
            outcome,
            error: (outcome != LogOutcome::Success).then(|| "boom".into()),
            log_lines: vec!["[INFO] hi".into()],
            args: "{}".into(),
            args_truncated: false,
            trace: ExecTrace::default(),
        }
    }

    #[test]
    fn phases_of_a_row() {
        let steps = |list: &[(StepKind, u64, u64)]| {
            let steps: Vec<TraceStep> = list
                .iter()
                .map(|&(kind, start_us, duration_us)| TraceStep { kind, start_us, duration_us, ..Default::default() })
                .collect();
            serde_json::to_string(&StoredStepsRef { steps: &steps, dropped: 0 }).unwrap()
        };
        // A mutation: the wait comes before the duration, the commit and database time are in it.
        let p = row_phases(100, 40, 10, 30, None);
        assert_eq!(p, Phases { wait_us: 40, commit_us: 10, db_us: 30, own_us: 60, ..Default::default() });
        assert_eq!(p.total_us(), 140);
        // An action: nested calls and timed steps, one after the other.
        let p = row_phases(100, 0, 0, 0, Some(&steps(&[(StepKind::Query, 0, 20), (StepKind::Step, 20, 50)])));
        assert_eq!((p.calls_us, p.steps_us, p.own_us), (20, 50, 30));
        // Concurrent calls count the time they cover once; a step's time inside a call is the call's.
        let p = row_phases(100, 0, 0, 0, Some(&steps(&[(StepKind::Query, 10, 30), (StepKind::Query, 10, 30)])));
        assert_eq!((p.calls_us, p.steps_us, p.own_us), (30, 0, 70));
        let p = row_phases(
            100,
            0,
            0,
            0,
            Some(&steps(&[(StepKind::Mutation, 0, 40), (StepKind::Step, 20, 40), (StepKind::Query, 50, 10)])),
        );
        assert_eq!((p.calls_us, p.steps_us, p.own_us), (50, 10, 40));
        // Steps that cover more than the time beside the database are scaled down to it.
        let p = row_phases(100, 0, 0, 60, Some(&steps(&[(StepKind::Mutation, 0, 60), (StepKind::Step, 60, 20)])));
        assert_eq!((p.calls_us, p.steps_us, p.own_us, p.total_us()), (30, 10, 0, 100));
        // Out-of-range parts are clamped, never underflow.
        assert_eq!(row_phases(10, 0, 20, 30, None).total_us(), 10);
    }

    #[tokio::test]
    async fn phases_and_writer_holders() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let t0 = crate::db::wall_clock_ms() as i64 / 60_000 * 60_000 - 120_000;
        let mutation = |duration, wait, timestamp| LogEntry {
            trace: ExecTrace { wait_us: Some(wait), commit_us: Some(5), db_us: Some(10), ..Default::default() },
            ..entry("m:pay", FunctionKind::Mutation, LogOutcome::Success, duration, timestamp)
        };
        // An older version's row: written before the columns existed (as if added now), it has no phases.
        logs.record(entry("m:pay", FunctionKind::Mutation, LogOutcome::Success, 5000, t0 + 1));
        logs.flush().await.unwrap();
        let conn = Connection::open(dir.path().join("aux.db")).unwrap();
        conn.execute("UPDATE _logs_meta SET value = (SELECT max(id) + 1 FROM _logs) WHERE key = 'phases_from'", [])
            .unwrap();
        // 19 fast calls and a slow one in the first minute; 10 calls that waited for the writer in the second.
        for i in 0..19 {
            logs.record(mutation(20, 2, t0 + i));
        }
        logs.record(mutation(20, 1000, t0 + 30));
        for i in 0..10 {
            logs.record(mutation(20, 500, t0 + 60_000 + i));
        }
        // Another function's row doesn't count; a query that read nothing does, all of it its own time.
        logs.record(entry("q:compute", FunctionKind::Query, LogOutcome::Success, 70, t0 + 3));
        let mut other = mutation(300, 0, t0 + 2);
        other.path = "m:import".into();
        other.identity = Some(SCHEDULER.into());
        logs.record(other);
        logs.record(entry("m:long", FunctionKind::Mutation, LogOutcome::Success, 5000, t0 - 2));
        logs.record(entry("m:before", FunctionKind::Mutation, LogOutcome::Success, 1000, t0 - 2));
        logs.flush().await.unwrap();

        let spec = TimeseriesSpec {
            path: Some("m:pay".into()),
            since: t0,
            until: t0 + 120_000,
            bucket_ms: 60_000,
            exclude_background: false,
        };
        let p = logs.phases(spec.clone()).await.unwrap();
        assert_eq!(p.calls, 30);
        assert_eq!(p.points.iter().map(|b| (b.t, b.calls)).collect::<Vec<_>>(), vec![(t0, 20), (t0 + 60_000, 10)]);
        let first = &p.points[0];
        assert_eq!((first.avg.db_us, first.avg.commit_us, first.avg.own_us), (10, 5, 5));
        assert_eq!(first.avg.wait_us, (19 * 2 + 1000) / 20);
        assert_eq!(first.slow.wait_us, 1000, "the slowest 5% of 20 calls is the slow one");
        assert_eq!(p.points[1].avg.wait_us, 500);
        assert_eq!((p.typical.wait_us, p.slow.wait_us), (2, 1000));
        assert_eq!((p.p50_us, p.p95_us), (22, 520));
        assert!(logs.phases(TimeseriesSpec { path: None, ..spec.clone() }).await.is_err());
        let compute = logs.phases(TimeseriesSpec { path: Some("q:compute".into()), ..spec.clone() }).await.unwrap();
        assert_eq!((compute.calls, compute.typical.own_us), (1, 70));
        let empty = logs.phases(TimeseriesSpec { path: Some("nope".into()), ..spec }).await.unwrap();
        assert_eq!(empty, PhaseSeries::default());

        let holders = logs.writer_holders(t0, t0 + 120_000, 5).await.unwrap();
        let summary: Vec<_> =
            holders.iter().map(|h| (h.path.as_str(), h.calls, h.total_us, h.background_calls)).collect();
        // Without their commits (5 µs each): the writer is free again while a batch commits. A mutation that began 2 ms
        // before the window, holding the writer for 5 ms, counts for the 3 ms inside it; one over before it doesn't.
        assert_eq!(
            summary,
            vec![("m:pay", 31, 30 * (20 - 5) + 5000, 0), ("m:long", 1, 3000, 0), ("m:import", 1, 300 - 5, 1)]
        );
        assert_eq!(logs.writer_holders(t0, t0 + 120_000, 1).await.unwrap().len(), 1);
    }

    #[test]
    fn args_truncation() {
        let (s, t) = truncate_args(&serde_json::json!({ "a": 1 }));
        assert_eq!((s.as_str(), t), (r#"{"a":1}"#, false));
        let (s, t) = truncate_args(&serde_json::json!({ "a": "é".repeat(MAX_ARGS_BYTES) }));
        assert!(t && s.len() <= MAX_ARGS_BYTES && s.starts_with(r#"{"a":"é"#));
    }

    #[test]
    fn bounded_args_match_cutting_the_whole_json() {
        let whole = |args: &Value| {
            let mut s = serde_json::to_string(args).unwrap();
            if s.len() <= MAX_ARGS_BYTES {
                return (s, false);
            }
            s.truncate(s.floor_char_boundary(MAX_ARGS_BYTES));
            (s, true)
        };
        // Around the limit, with one- to four-byte chars straddling it.
        for len in MAX_ARGS_BYTES - 12..MAX_ARGS_BYTES + 12 {
            for c in ["x", "é", "€", "𝄞"] {
                let args = serde_json::json!({ "s": c.repeat(len / c.len()) + &"y".repeat(len % c.len()) });
                assert_eq!(truncate_args(&args), whole(&args), "{len} {c}");
            }
        }
    }

    #[test]
    fn percentiles() {
        let v: Vec<u64> = (1..=100).collect();
        assert_eq!((percentile(&v, 0.5), percentile(&v, 0.95)), (50, 95));
        assert_eq!((percentile(&[7], 0.5), percentile(&[7], 0.95)), (7, 7));
        assert_eq!(percentile(&[], 0.5), 0);
    }

    /// Whatever the log holds, the stats read only the window: through `_logs_by_timestamp`, never a walk of
    /// `_logs_by_path`.
    #[test]
    fn stats_search_the_timestamp_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(DDL).unwrap();
        for exclude_background in [false, true] {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {}", stats_sql(exclude_background))).unwrap();
            let plan: Vec<String> = stmt.query_map([0], |r| r.get(3)).unwrap().map(Result::unwrap).collect();
            assert!(plan[0].starts_with("SEARCH _logs USING INDEX _logs_by_timestamp"), "{plan:?}");
        }
    }

    /// While the writer is stalled (aux.db's disk is slow or full), entries wait in the queue, which is bounded by
    /// their bytes as well as their count: 8192 entries of 256 log lines of 4 KB each held 8 GiB.
    #[tokio::test]
    async fn queued_entries_are_bounded_by_their_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        // The writer waits on `release` until the test lets it go.
        let (release, stalled) = std::sync::mpsc::channel::<()>();
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let writer = logs.clone();
        let stall = tokio::spawn(async move {
            writer
                .write_with(move |_| {
                    let _ = started_tx.send(());
                    let _ = stalled.recv();
                    Ok(())
                })
                .await
        });
        started.await.unwrap();
        let big = || {
            let mut e = entry("todos:add", FunctionKind::Mutation, LogOutcome::Success, 1, now);
            e.log_lines = vec!["x".repeat(crate::log::MAX_LINE_BYTES); crate::log::MAX_LINES];
            e
        };
        let entries = 2 * MAX_QUEUED_BYTES / (crate::log::MAX_LINE_BYTES * crate::log::MAX_LINES);
        for _ in 0..entries {
            logs.record(big());
        }
        let dropped = logs.dropped() as usize;
        assert!(dropped >= entries / 2 - 1 && dropped < entries, "{dropped} of {entries} dropped");
        // Once the writer catches up, the queue has room again.
        release.send(()).unwrap();
        stall.await.unwrap().unwrap();
        logs.flush().await.unwrap();
        logs.record(big());
        logs.flush().await.unwrap();
        assert_eq!(logs.dropped() as usize, dropped);
        let written = logs.query(LogFilter { limit: Some(1000), ..Default::default() }).await.unwrap().len();
        assert_eq!(written, entries - dropped + 1);
    }

    /// Nor does it take more entries than it may, and what isn't an entry always has room.
    #[tokio::test]
    async fn queued_entries_are_bounded_by_their_count() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        let (release, stalled) = std::sync::mpsc::channel::<()>();
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let stall = logs.write_with(move |_| {
            let _ = started_tx.send(());
            let _ = stalled.recv();
            Ok(())
        });
        let written = async {
            started.await.unwrap();
            for i in 0..MAX_QUEUED as u64 + 10 {
                logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, i, now));
            }
            assert_eq!(logs.dropped(), 10);
            let (count, ()) = tokio::join!(
                logs.write_with(|conn| Ok(conn.query_row("SELECT count(*) FROM _logs", [], |r| r.get::<_, i64>(0))?)),
                async { release.send(()).unwrap() }
            );
            count.unwrap()
        };
        let (stall, written) = tokio::join!(stall, written);
        stall.unwrap();
        assert!(written <= MAX_QUEUED as i64);
        logs.flush().await.unwrap();
        // All written: there is room for as many again.
        assert_eq!(logs.shared.queued.load(Ordering::Relaxed), 0);
        let tail = logs.subscribe();
        logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, 1, now));
        logs.flush().await.unwrap();
        assert_eq!((logs.dropped(), tail.len()), (10, 1));
    }

    /// A busy server doesn't wait for the timer to trim: the log stays near `max_rows` while it is written.
    #[tokio::test]
    async fn the_log_is_trimmed_as_it_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let retention = LogRetention { max_rows: 100, trim_interval: Duration::from_secs(3600), ..Default::default() };
        let logs = Logs::open(&dir.path().join("aux.db"), retention).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        for round in 0..8 {
            for i in 0..500 {
                logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, i, now));
            }
            logs.flush().await.unwrap();
            assert_eq!(logs.dropped(), 0, "round {round}");
        }
        // 4000 written; without a trim on the way, all of them would still be there. At most `max_rows` and what was
        // written since the last trim (under two batches) are: nothing of the first half.
        let first_half = LogFilter { before_id: Some(2001), limit: Some(1), ..Default::default() };
        assert!(logs.query(first_half).await.unwrap().is_empty());
        let newest = logs.query(LogFilter { limit: Some(1), ..Default::default() }).await.unwrap();
        assert_eq!(newest[0].id, 4000);
    }

    #[test]
    fn logs_stay_unwind_safe() {
        fn check<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe + Send + Sync>() {}
        check::<Logs>();
    }

    #[test]
    fn clearing_pauses_by_time_and_bytes() {
        let ms = Duration::from_millis;
        // Little written: a multiple of the time it took, so a slow disk gets longer pauses, up to a limit.
        assert_eq!(clear_pause(ms(10), 0), ms(10) * CLEAR_PAUSE);
        assert_eq!(clear_pause(ms(60_000), 0), CLEAR_MAX_PAUSE);
        // Quick, but much written (twice): as long as the rate allows for it.
        assert_eq!(clear_pause(ms(5), CLEAR_BYTES_PER_SEC / 4), ms(500));
    }

    /// A clear that waits for another one deletes what was recorded before it was asked for, not before its turn.
    #[tokio::test]
    async fn a_waiting_clear_keeps_what_is_recorded_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        let record = || logs.record(entry("a:list", FunctionKind::Query, LogOutcome::Success, 10, now));
        record();
        let other = logs.shared.clearing.0.lock().await;
        let clear = tokio::spawn({
            let logs = logs.clone();
            async move { logs.clear(Some("a:list".into())).await.unwrap() }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!clear.is_finished() && logs.is_clearing());
        record();
        logs.flush().await.unwrap();
        drop(other);
        assert_eq!(clear.await.unwrap(), 1);
        assert!(!logs.is_clearing());
        assert_eq!(logs.query(LogFilter::default()).await.unwrap().len(), 1);
    }

    /// A step that has no time left still deletes, so 0 always means that nothing is left; later entries stay.
    #[tokio::test]
    async fn a_clear_step_without_time_deletes_some() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        for _ in 0..CLEAR_ROWS + 20 {
            logs.record(entry("a:list", FunctionKind::Query, LogOutcome::Success, 10, now));
        }
        logs.flush().await.unwrap();
        let mut conn = Connection::open(dir.path().join("aux.db")).unwrap();
        let last = CLEAR_ROWS as i64 + 10;
        let mut step = || clear_step(&mut conn, "a:list", last, Duration::ZERO).unwrap();
        assert_eq!([step(), step(), step()], [CLEAR_ROWS as u64, 10, 0]);
        assert_eq!(logs.query(LogFilter::default()).await.unwrap().len(), 10);
    }

    #[tokio::test]
    async fn clear_deletes_one_function_or_everything() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        let record = |path: &str, n: usize| {
            for _ in 0..n {
                logs.record(entry(path, FunctionKind::Query, LogOutcome::Success, 10, now));
            }
        };
        // Not flushed: what is still queued when the log is cleared goes too.
        record("a:list", 700);
        record("a:list_all", 3);
        assert_eq!(logs.clear(Some("a:list".into())).await.unwrap(), 700);
        let left = logs.query(LogFilter::default()).await.unwrap();
        assert_eq!(left.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(), ["a:list_all"; 3]);
        let last = left[0].id;

        record("b:get", 2);
        assert_eq!(logs.clear(None).await.unwrap(), 5);
        assert_eq!(logs.query(LogFilter::default()).await.unwrap(), []);
        assert_eq!(logs.stats(0, false).await.unwrap(), []);
        assert_eq!(logs.clear(None).await.unwrap(), 0);

        // Ids are never used again.
        record("b:get", 1);
        logs.flush().await.unwrap();
        assert_eq!(logs.query(LogFilter::default()).await.unwrap()[0].id, last + 3);
    }

    #[tokio::test]
    async fn write_query_tail_stats_and_trim() {
        let dir = tempfile::tempdir().unwrap();
        let retention = LogRetention { max_rows: 5, ..Default::default() };
        let logs = Logs::open(&dir.path().join("aux.db"), retention).unwrap();
        let mut tail = logs.subscribe();
        let now = crate::db::wall_clock_ms() as i64;
        let old = now - 8 * 24 * 3600 * 1000;
        logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, 10, now));
        logs.record(entry("todos:add", FunctionKind::Mutation, LogOutcome::UserError, 30, now));
        logs.record(entry("todos:add", FunctionKind::Mutation, LogOutcome::Success, 20, now));
        logs.record(entry("other:x", FunctionKind::Action, LogOutcome::ServerError, 5, old));
        logs.flush().await.unwrap();

        let first = tail.recv().await.unwrap();
        assert_eq!((first.id, first.path.as_str()), (1, "todos:list"));

        let all = logs.query(LogFilter::default()).await.unwrap();
        assert_eq!(all.iter().map(|e| e.id).collect::<Vec<_>>(), vec![4, 3, 2, 1], "newest first");
        assert_eq!(all[3].log_lines, vec!["[INFO] hi"]);
        let adds = logs.query(LogFilter { path_prefix: Some("todos:a".into()), ..Default::default() }).await.unwrap();
        assert_eq!(adds.len(), 2);
        let exact = LogFilter { path: Some("todos:add".into()), ..Default::default() };
        assert_eq!(logs.query(exact.clone()).await.unwrap().len(), 2);
        assert!(exact.matches(&entry("todos:add", FunctionKind::Mutation, LogOutcome::Success, 1, now)));
        assert!(!exact.matches(&entry("todos:add_later", FunctionKind::Mutation, LogOutcome::Success, 1, now)));
        let none = LogFilter { path: Some("todos:a".into()), ..Default::default() };
        assert!(logs.query(none).await.unwrap().is_empty());
        let errs = logs
            .query(LogFilter {
                kind: Some(FunctionKind::Mutation),
                outcome: Some(LogOutcome::UserError),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(errs.iter().map(|e| e.id).collect::<Vec<_>>(), vec![2]);
        let page = logs.query(LogFilter { before_id: Some(3), limit: Some(1), ..Default::default() }).await.unwrap();
        assert_eq!(page.iter().map(|e| e.id).collect::<Vec<_>>(), vec![2]);
        let recent = logs.query(LogFilter { since: Some(now - 1000), ..Default::default() }).await.unwrap();
        assert_eq!(recent.len(), 3);
        let slow = LogFilter { min_duration_us: Some(20), ..Default::default() };
        assert_eq!(logs.query(slow.clone()).await.unwrap().iter().map(|e| e.id).collect::<Vec<_>>(), vec![3, 2]);
        assert!(slow.matches(&entry("todos:list", FunctionKind::Query, LogOutcome::Success, 20, now)));
        assert!(!slow.matches(&entry("todos:list", FunctionKind::Query, LogOutcome::Success, 19, now)));

        let stats = logs.stats(now - 1000, false).await.unwrap();
        assert_eq!(stats.len(), 2);
        let add = &stats[0];
        assert_eq!(
            (add.path.as_str(), add.kind, add.calls, add.errors, add.user_errors, add.p50_us, add.p95_us, add.max_us),
            ("todos:add", FunctionKind::Mutation, 2, 1, 1, 20, 30, 30)
        );

        // Retention: the 8-day-old row goes by age, then the oldest rows beyond max_rows = 5.
        logs.trim_now().await.unwrap();
        assert_eq!(logs.query(LogFilter::default()).await.unwrap().len(), 3);
        for i in 0..10 {
            logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, i, now));
        }
        logs.trim_now().await.unwrap();
        let left = logs.query(LogFilter::default()).await.unwrap();
        assert_eq!(left.iter().map(|e| e.id).collect::<Vec<_>>(), vec![14, 13, 12, 11, 10]);
        assert_eq!(logs.dropped(), 0);

        // The serialized form the dashboard sees.
        let json = serde_json::to_value(&left[0]).unwrap();
        assert_eq!(json["kind"], "query");
        assert_eq!(json["outcome"], "success");
        assert!(json.get("durationUs").is_some() && json.get("logLines").is_some());
        let filter: LogFilter =
            serde_json::from_value(serde_json::json!({ "kind": "mutation", "limit": 5, "minDurationUs": 1000 }))
                .unwrap();
        assert_eq!(
            (filter.kind, filter.limit, filter.min_duration_us),
            (Some(FunctionKind::Mutation), Some(5), Some(1000))
        );
        assert!(serde_json::to_value(&stats[0]).unwrap().get("maxUs").is_some());
    }

    #[tokio::test]
    async fn background_work_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        let by = |path: &str, identity: Option<&str>| LogEntry {
            identity: identity.map(Into::into),
            ..entry(path, FunctionKind::Mutation, LogOutcome::Success, 10, now)
        };
        logs.record(by("todos:add", Some("user:u1")));
        logs.record(by("todos:add", None));
        logs.record(by("todos:add", Some(SCHEDULER)));
        logs.record(by("todos:cleanup", Some(SCHEDULER)));
        logs.flush().await.unwrap();

        let foreground = LogFilter { exclude_background: true, ..Default::default() };
        let left = logs.query(foreground.clone()).await.unwrap();
        assert_eq!(left.iter().map(|e| e.id).collect::<Vec<_>>(), vec![2, 1], "anonymous callers are kept");
        assert!(foreground.matches(&by("todos:add", None)) && foreground.matches(&by("todos:add", Some("user:u1"))));
        assert!(!foreground.matches(&by("todos:add", Some(SCHEDULER))));
        assert_eq!(logs.query(LogFilter::default()).await.unwrap().len(), 4);

        let calls = |stats: Vec<FunctionStats>| stats.iter().map(|s| (s.path.clone(), s.calls)).collect::<Vec<_>>();
        assert_eq!(calls(logs.stats(0, true).await.unwrap()), vec![("todos:add".to_string(), 2)]);
        assert_eq!(
            calls(logs.stats(0, false).await.unwrap()),
            vec![("todos:add".to_string(), 3), ("todos:cleanup".to_string(), 1)]
        );

        let spec = TimeseriesSpec {
            path: None,
            since: now - 60_000,
            until: now + 1,
            bucket_ms: 120_000,
            exclude_background: true,
        };
        assert_eq!(logs.timeseries(spec.clone()).await.unwrap()[0].calls, 2);
        let one = TimeseriesSpec { path: Some("todos:cleanup".into()), ..spec.clone() };
        assert!(logs.timeseries(one).await.unwrap().is_empty());
        assert_eq!(logs.timeseries(TimeseriesSpec { exclude_background: false, ..spec }).await.unwrap()[0].calls, 4);

        let filter: LogFilter = serde_json::from_value(serde_json::json!({ "excludeBackground": true })).unwrap();
        assert!(filter.exclude_background);
    }

    #[tokio::test]
    async fn timeseries_buckets() {
        let dir = tempfile::tempdir().unwrap();
        let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
        // Recent, aligned to 5 minutes so the buckets are predictable.
        let base = (crate::db::wall_clock_ms() as i64 / 300_000 - 3) * 300_000;
        let add =
            |d: u64, at: i64, outcome: LogOutcome| entry("todos:add", FunctionKind::Mutation, outcome, d, base + at);
        // Bucket 0: 1..=20 µs (one user error); bucket 2: 100 and 300 µs (a server error); nothing in bucket 1.
        for d in 1..=20 {
            logs.record(add(d, 1000 + d as i64, if d == 7 { LogOutcome::UserError } else { LogOutcome::Success }));
        }
        logs.record(add(100, 2 * 60_000, LogOutcome::Success));
        logs.record(add(300, 3 * 60_000 - 1, LogOutcome::ServerError));
        // Other functions and out-of-range rows don't count.
        logs.record(entry("todos:list", FunctionKind::Query, LogOutcome::Success, 5, base + 10));
        logs.record(entry("_system/dashboard:tables", FunctionKind::Query, LogOutcome::Success, 5, base + 10));
        logs.record(add(9, -1, LogOutcome::Success));
        logs.record(add(9, 5 * 60_000, LogOutcome::Success));
        logs.flush().await.unwrap();

        let spec = TimeseriesSpec {
            path: Some("todos:add".into()),
            since: base,
            until: base + 5 * 60_000,
            bucket_ms: 60_000,
            exclude_background: false,
        };
        let points = logs.timeseries(spec.clone()).await.unwrap();
        assert_eq!(points.len(), 2, "{points:?}");
        assert_eq!(
            points[0],
            TimePoint {
                t: base,
                calls: 20,
                errors: 1,
                user_errors: 1,
                server_errors: 0,
                p50_us: 10,
                p95_us: 19,
                max_us: 20
            }
        );
        assert_eq!(
            points[1],
            TimePoint {
                t: base + 2 * 60_000,
                calls: 2,
                errors: 1,
                user_errors: 0,
                server_errors: 1,
                p50_us: 100,
                p95_us: 300,
                max_us: 300
            }
        );
        // `since` is rounded down to the bucket: the same buckets from mid-minute.
        let shifted = logs.timeseries(TimeseriesSpec { since: base + 30_000, ..spec.clone() }).await.unwrap();
        assert_eq!(shifted, points);
        // Every app function (system ones excluded) when no path is given.
        let all = logs.timeseries(TimeseriesSpec { path: None, ..spec.clone() }).await.unwrap();
        assert_eq!(all[0].calls, 21);
        // One wide bucket.
        let one = logs.timeseries(TimeseriesSpec { bucket_ms: 5 * 60_000, ..spec.clone() }).await.unwrap();
        assert_eq!((one.len(), one[0].calls, one[0].errors), (1, 22, 2));
        // Bad specs.
        assert!(logs.timeseries(TimeseriesSpec { bucket_ms: 0, ..spec.clone() }).await.is_err());
        assert!(logs.timeseries(TimeseriesSpec { until: base, ..spec.clone() }).await.is_err());
        assert!(logs.timeseries(TimeseriesSpec { bucket_ms: 1, ..spec.clone() }).await.is_err(), "too many buckets");
    }

    /// A trace past the limit keeps its root and the asked span, though they were written after their calls.
    #[tokio::test]
    async fn a_capped_trace_keeps_its_root_and_span() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aux.db");
        let logs = Logs::open(&path, LogRetention::default()).unwrap();
        let mut conn = Connection::open(&path).unwrap();
        let tx = conn.transaction().unwrap();
        let insert = |tx: &rusqlite::Transaction, path: &str, span: i64, parent: i64| {
            tx.execute(
                "INSERT INTO _logs (timestamp, path, kind, duration_us, outcome, log_lines, args, args_truncated,
                                    span_id, parent_id, trace_id)
                 VALUES (strftime('%s', 'now') * 1000, ?1, 'query', 5, 'success', '[]', '{}', 0, ?2, ?3, 1)",
                params![path, span, parent],
            )
            .unwrap();
        };
        // Span 5 (called by the root, span 1) made more calls than a trace returns; each is written before its caller.
        for i in 0..(MAX_QUERY_LIMIT as i64 + 100) {
            insert(&tx, "child", 100 + i, 5);
        }
        insert(&tx, "span", 5, 1);
        insert(&tx, "root", 1, 0);
        tx.commit().unwrap();
        for span in [None, Some(5)] {
            let rows = logs.trace(1, span).await.unwrap();
            assert_eq!(rows.len(), MAX_QUERY_LIMIT);
            let paths: Vec<&str> = rows.iter().rev().take(2).map(|e| e.path.as_str()).collect();
            assert_eq!(paths, vec!["root", "span"], "oldest first, the root last");
        }
    }

    /// An `aux.db` written by a version without traces: its rows still read (with an empty trace), the columns are
    /// added, and new rows keep their trace.
    #[tokio::test]
    async fn opens_a_log_without_trace_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("aux.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE _logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp INTEGER NOT NULL, path TEXT NOT NULL,
                    kind TEXT NOT NULL, identity TEXT, duration_us INTEGER NOT NULL, outcome TEXT NOT NULL, error TEXT,
                    log_lines TEXT NOT NULL, args TEXT NOT NULL, args_truncated INTEGER NOT NULL);
                 INSERT INTO _logs (timestamp, path, kind, duration_us, outcome, log_lines, args, args_truncated)
                 VALUES (strftime('%s', 'now') * 1000, 'old:fn', 'query', 5, 'success', '[]', '{}', 0);",
            )
            .unwrap();
        }
        let logs = Logs::open(&path, LogRetention::default()).unwrap();
        let now = crate::db::wall_clock_ms() as i64;
        let trace = ExecTrace {
            span_id: Some((1 << 53) - 1),
            parent_id: Some(7),
            trace_id: Some(7),
            wait_us: Some(120),
            commit_us: Some(4),
            steps: vec![TraceStep {
                kind: StepKind::Mutation,
                name: "orders:pay".into(),
                start_us: 3,
                duration_us: 150,
                span_id: Some(9),
                outcome: Some(LogOutcome::UserError),
                wait_us: Some(100),
                commit_us: None,
            }],
            steps_dropped: 2,
            db_us: Some(33),
            job_id: Some("job1".into()),
            commit_ts: Some(41),
        };
        logs.record(LogEntry {
            trace: trace.clone(),
            ..entry("new:fn", FunctionKind::Action, LogOutcome::Success, 9, now)
        });
        logs.flush().await.unwrap();
        let rows = logs.query(LogFilter::default()).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].path.as_str(), &rows[0].trace), ("new:fn", &trace));
        assert_eq!((rows[1].path.as_str(), &rows[1].trace), ("old:fn", &ExecTrace::default()));
        assert_eq!(logs.trace(7, None).await.unwrap().len(), 1);
        assert!(logs.trace(8, None).await.unwrap().is_empty());
        let top = logs.query(LogFilter { top_level: true, ..Default::default() }).await.unwrap();
        assert_eq!(top.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(), vec!["old:fn"]);
        let job = LogFilter { job_id: Some("job1".into()), ..Default::default() };
        assert_eq!(logs.query(job.clone()).await.unwrap().len(), 1);
        assert!(job.matches(&rows[0]) && !job.matches(&rows[1]));
        // The JSON the dashboard reads: ids as plain numbers (below 2^53), empty parts left out.
        let json = serde_json::to_value(&rows[0]).unwrap();
        assert_eq!(json["spanId"], serde_json::json!(9007199254740991u64));
        assert_eq!(json["steps"][0]["kind"], "mutation");
        assert_eq!(json["stepsDropped"], 2);
        let plain = serde_json::to_value(&rows[1]).unwrap();
        assert!(plain.get("spanId").is_none() && plain.get("steps").is_none(), "{plain}");
        assert_eq!(serde_json::from_value::<LogEntry>(json).unwrap(), rows[0]);
        // Phases only count rows written after the columns were added: the old row is left out of its function's.
        let spec = |path: &str| TimeseriesSpec {
            path: Some(path.into()),
            since: now - 3_600_000,
            until: now + 1,
            bucket_ms: 60_000,
            exclude_background: false,
        };
        assert_eq!(logs.phases(spec("old:fn")).await.unwrap().calls, 0);
        assert_eq!(logs.phases(spec("new:fn")).await.unwrap().calls, 1);
        drop(logs);
        // Opening again adds nothing twice, and keeps where phases begin.
        let logs = Logs::open(&path, LogRetention::default()).unwrap();
        assert_eq!(logs.phases(spec("old:fn")).await.unwrap().calls, 0);
    }
}
