//! Function log lines: `tracing` events emitted while a function runs are captured per execution.
//!
//! Inside a function, log with the `tracing` macros re-exported here:
//!
//! ```ignore
//! use rxferrix::log;
//!
//! #[mutation]
//! pub async fn add(ctx: &MutationCtx, text: String) -> Result<Id<Todo>> {
//!     log::info!(len = text.len(), "adding a todo");      // captured as "[INFO] adding a todo len=5"
//!     ctx.db.insert(Todo { text, done: false }).await
//! }
//! ```
//!
//! They are the plain `tracing` macros, so `tracing::info!` works just as well, and the events still reach whatever
//! subscriber prints logs (the CLI installs one that writes to stdout). The prelude deliberately does not glob-export
//! `log` or the macros: a glob-imported `log` (or `info!`, `warn!`, ...) is ambiguous (E0659) with the `log` crate and
//! with `#[macro_use] extern crate log`, so `use rxferrix::log;` is the one explicit import to add.
//!
//! How capture works: the runtime runs every function inside a task-local capture buffer (`capture`); the
//! [`layer`] (installed globally) appends each event it sees while a buffer is active, formatted as
//! `"[LEVEL] message key=value ..."`. Nested `ctx.run_*` calls get their own buffer, whose lines are also appended to
//! the caller's. Lines are always stored in the execution log; they are sent to clients (`logLines`) only in `--dev`.
//!
//! Events are captured at `DEBUG` and above. Events from a few chatty infrastructure crates (hyper, h2, reqwest,
//! rustls, tokio, tower, ...) are captured only at `WARN` and above, so an action making HTTP calls doesn't fill its
//! log with connection-pool chatter. Events from tasks the function spawns itself (`tokio::spawn`) are not captured.
//!
//! If the application installs its own global subscriber, it should add [`layer()`] to it (before opening the
//! [`App`](crate::App)). If no global subscriber is set when an `App` opens, rxferrix installs one containing only the
//! capture layer.
//!
//! The same buffer records the execution's trace (shown in the dashboard's Logs): the nested `ctx.run_*` calls it
//! made, and the [`step`]s it timed (`log::step("charge card", fut)`), each as a [`TraceStep`] with its start and
//! duration. Recording is plain data in the buffer: no `tracing` span, no allocation for an execution that makes no
//! nested call and times no step. A nested call is linked to its caller by span ids ([`ExecTrace`]); a top-level
//! execution gets an id only once something nested refers to it.

use std::fmt::Write as _;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, Filter, SubscriberExt as _};

use crate::exec_log::{ExecTrace, StepKind, TraceStep};

pub use tracing::{debug, error, info, trace, warn};

/// Lines kept per execution; further lines are counted and summarized in one final line.
pub const MAX_LINES: usize = 256;
/// Bytes kept per line (longer lines are cut at a char boundary and end with `…`).
pub const MAX_LINE_BYTES: usize = 4096;
/// Trace steps kept per execution (nested calls and [`step`]s); further steps are counted
/// ([`ExecTrace::steps_dropped`]).
pub const MAX_STEPS: usize = 64;
/// Bytes kept of a step's name.
pub const MAX_STEP_NAME_BYTES: usize = 200;

/// Targets whose events are only captured at WARN and above.
const NOISY_TARGETS: &[&str] =
    &["hyper", "hyper_util", "h2", "reqwest", "rustls", "tokio", "tower", "mio", "want", "tungstenite", "axum"];

tokio::task_local! {
    static CAPTURE: Arc<Buffer>;
    /// Set by the scheduler's runner around a job's run ([`job_run`]).
    static JOB_RUN: Arc<JobRun>;
}

/// A scheduled job's run (one attempt): the job's id and the span id its execution gets.
struct JobRun {
    job_id: String,
    span_id: u64,
    /// Whether an execution took it: only the first one (the job's function) is the run.
    taken: std::sync::atomic::AtomicBool,
}

struct Buffer {
    inner: Mutex<BufferInner>,
    /// When the execution began: steps are timed from here.
    started: Instant,
    /// This execution's span id; 0 until something refers to it (a nested call), see [`Buffer::span_id`].
    span: AtomicU64,
    /// A nested execution's (caller's span id, trace id).
    caller: Option<(u64, u64)>,
    /// A system function's (`_system/...`): what it calls isn't linked to it, see [`capture`].
    system: bool,
    /// A scheduled job's run: the job's id.
    job_id: Option<String>,
    /// [`ticks`] when the execution began, and spent in database calls since ([`timed_db`]).
    started_ticks: u64,
    db_ticks: AtomicU64,
}

#[derive(Default)]
struct BufferInner {
    lines: Vec<String>,
    dropped: usize,
    steps: Vec<TraceStep>,
    steps_dropped: u32,
}

impl Buffer {
    fn new(started: Instant, caller: Option<(u64, u64)>, span: u64, system: bool) -> Buffer {
        Buffer {
            inner: Mutex::default(),
            started,
            span: AtomicU64::new(span),
            caller,
            system,
            job_id: None,
            started_ticks: ticks(),
            db_ticks: AtomicU64::new(0),
        }
    }

    fn push(&self, line: String) {
        let mut b = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if b.lines.len() < MAX_LINES {
            b.lines.push(line);
        } else {
            b.dropped += 1;
        }
    }

    fn extend(&self, lines: &[String]) {
        for l in lines {
            self.push(l.clone());
        }
    }

    fn push_step(&self, step: TraceStep) {
        let mut b = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if b.steps.len() < MAX_STEPS {
            b.steps.push(step);
        } else {
            b.steps_dropped = b.steps_dropped.saturating_add(1);
        }
    }

    /// µs from the execution's start to `at` (0 if before it).
    fn offset_us(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.started).as_micros() as u64
    }

    /// This execution's span id, made on first use: a top-level execution that nothing refers to never gets one.
    fn span_id(&self) -> u64 {
        let current = self.span.load(Ordering::Relaxed);
        if current != 0 {
            return current;
        }
        let id = new_span_id();
        match self.span.compare_exchange(0, id, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => id,
            Err(other) => other,
        }
    }

    /// The database time ([`timed_db`]) in µs, `None` if it made no database call: its ticks converted at the rate the
    /// ticks went at over the whole execution (so no calibration is needed), at most the execution's duration.
    fn db_us(&self) -> Option<u64> {
        let db = self.db_ticks.load(Ordering::Relaxed);
        if db == 0 {
            return None;
        }
        let (elapsed, ticks) = (self.started.elapsed().as_nanos(), ticks().wrapping_sub(self.started_ticks));
        let ns = if ticks == 0 { 0 } else { (u128::from(db) * elapsed / u128::from(ticks)).min(elapsed) };
        Some((ns as u64).div_ceil(1000))
    }

    /// The trace this execution belongs to: its top-level execution's span id.
    fn trace_id(&self) -> u64 {
        match self.caller {
            Some((_, trace)) => trace,
            None => self.span_id(),
        }
    }

    fn take(&self) -> (Vec<String>, ExecTrace) {
        let mut b = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut lines = std::mem::take(&mut b.lines);
        if b.dropped > 0 {
            lines.push(format!("[WARN] {} more log line(s) dropped (limit {MAX_LINES} per execution)", b.dropped));
            b.dropped = 0;
        }
        let span = self.span.load(Ordering::Relaxed);
        let span_id = (span != 0).then_some(span);
        let trace = ExecTrace {
            span_id,
            parent_id: self.caller.map(|(parent, _)| parent),
            trace_id: self.caller.map(|(_, trace)| trace).or(span_id),
            steps: std::mem::take(&mut b.steps),
            steps_dropped: std::mem::take(&mut b.steps_dropped),
            db_us: self.db_us(),
            job_id: self.job_id.clone(),
            ..ExecTrace::default()
        };
        (lines, trace)
    }
}

/// A random span id below 2^53, so JavaScript reads it exactly; never 0.
fn new_span_id() -> u64 {
    (rand::random::<u64>() >> 11).max(1)
}

/// What [`capture`] collected while an execution ran.
pub(crate) struct Captured {
    pub lines: Vec<String>,
    /// Its span ids and steps (`wait_us` and `commit_us` are left to the caller).
    pub trace: ExecTrace,
}

/// Run `fut` with a fresh capture buffer and return its output with the lines logged and the steps timed while it
/// ran (steps are timed from `started`, when the execution began). If a capture is already active (a nested
/// `ctx.run_*` inside an action), the lines are also appended to the enclosing buffer, and the execution is linked to
/// it (its caller's span id and trace id), unless the caller is a system function (`system`: the execution's own
/// path is one): the dashboard's function runner runs a function for an admin, whose call is top-level like any
/// client's, not hidden under the runner (system functions are left out of the Logs page by default).
pub(crate) async fn capture<F: Future>(started: Instant, system: bool, fut: F) -> (F::Output, Captured) {
    let parent = CAPTURE.try_with(Arc::clone).ok();
    let buffer = match &parent {
        Some(parent) if !parent.system => {
            Arc::new(Buffer::new(started, Some((parent.span_id(), parent.trace_id())), new_span_id(), system))
        }
        // The function a scheduled job runs: its span id was made by the runner, and it carries the job's id.
        _ => match JOB_RUN.try_with(|run| (!run.taken.swap(true, Ordering::Relaxed)).then(|| run.clone())) {
            Ok(Some(run)) => {
                let mut buffer = Buffer::new(started, None, run.span_id, system);
                buffer.job_id = Some(run.job_id.clone());
                Arc::new(buffer)
            }
            _ => Arc::new(Buffer::new(started, None, 0, system)),
        },
    };
    let out = CAPTURE.scope(buffer.clone(), fut).await;
    let (lines, trace) = buffer.take();
    if let Some(parent) = parent {
        parent.extend(&lines);
    }
    (out, Captured { lines, trace })
}

/// The running execution's (trace id, span id), for a job it schedules ([`crate::scheduler::OriginSpan`]): `None`
/// outside a function and in a system function (the dashboard's runner, the scheduler's own mutations).
pub(crate) fn current_span() -> Option<(u64, u64)> {
    CAPTURE.try_with(|b| (!b.system).then(|| (b.trace_id(), b.span_id()))).ok().flatten()
}

/// Run `fut`, a scheduled job's run (its function, and the bookkeeping around it): the first execution it starts is
/// the run, with span id `span_id` (see [`job_run_span`]) and the job's id in its log entry. `ran`: the run is over
/// (bookkeeping after it), so no execution takes it.
pub(crate) async fn job_run<F: Future>(job_id: String, span_id: u64, ran: bool, fut: F) -> F::Output {
    let run = Arc::new(JobRun { job_id, span_id, taken: std::sync::atomic::AtomicBool::new(ran) });
    JOB_RUN.scope(run, fut).await
}

/// Inside [`job_run`]: the span id of the job's run (whether it ran yet or not), for the job's `onComplete`.
pub(crate) fn job_run_span() -> Option<u64> {
    JOB_RUN.try_with(|run| run.span_id).ok()
}

/// A new span id for a job's run ([`job_run`]).
pub(crate) fn new_job_span() -> u64 {
    new_span_id()
}

/// Run the database call `f` (synchronous: SQLite on this thread) and count its time as the current execution's
/// database time ([`ExecTrace::db_us`]): two [`ticks`] reads and an add per call. A call within `f` is part of it, not
/// counted again.
#[inline]
pub(crate) fn timed_db<R>(f: impl FnOnce() -> R) -> R {
    struct Timing;
    impl Drop for Timing {
        fn drop(&mut self) {
            TIMING.set(false);
        }
    }
    if TIMING.replace(true) {
        return f();
    }
    let timing = Timing;
    let began = ticks();
    let out = f();
    count_db_time(began);
    drop(timing);
    out
}

thread_local! {
    /// This thread is inside [`timed_db`].
    static TIMING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The end of a database call that began at `began` ([`ticks`]). Apart from [`timed_db`] so that its callers, some of
/// them compiled per table in the app's crate, don't each get a copy.
fn count_db_time(began: u64) {
    let spent = ticks().wrapping_sub(began);
    let _ = CAPTURE.try_with(|buffer| buffer.db_ticks.fetch_add(spent, Ordering::Relaxed));
}

/// A cheap timestamp, in ticks of unknown length (converted per execution, see [`Buffer::db_us`]): the CPU's
/// time-stamp counter on x86_64, a few ns to read where a clock read takes about 20; ns elsewhere.
#[inline]
fn ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    #[allow(unused_unsafe)]
    // SAFETY: `rdtsc` is available on every x86_64 CPU and has no preconditions.
    let t = unsafe { std::arch::x86_64::_rdtsc() };
    #[cfg(not(target_arch = "x86_64"))]
    let t = {
        static ORIGIN: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
        ORIGIN.elapsed().as_nanos() as u64
    };
    t
}

/// Record a nested execution as a step of its caller (the execution whose capture is active): called once the nested
/// execution's own capture has ended. `began` is when the call began (before waiting for the writer, for a
/// mutation). Nothing happens outside a capture.
pub(crate) fn record_call(began: Instant, step: TraceStep) {
    let _ = CAPTURE.try_with(|buffer| {
        let start_us = buffer.offset_us(began);
        buffer.push_step(TraceStep { start_us, ..step });
    });
}

/// Time `fut` as a step of the running function's trace, shown in the dashboard's Logs next to its nested calls:
///
/// ```ignore
/// use rxferrix::log;
///
/// #[action]
/// pub async fn checkout(ctx: &ActionCtx, order: Id<Order>) -> Result<()> {
///     let intent = log::step("POST api.stripe.com", charge(&order)).await?;
///     // ...
/// }
/// ```
///
/// Use it for the slow parts a function waits on outside rxferrix (HTTP requests, other services), so its trace
/// shows where the time went. The name is cut to [`MAX_STEP_NAME_BYTES`]; an execution keeps at most [`MAX_STEPS`]
/// steps. Outside a function (or in a task it spawned) `fut` simply runs. A step the function stops waiting for (it
/// timed out) is recorded up to then.
pub async fn step<F: Future>(name: impl Into<String>, fut: F) -> F::Output {
    if !capturing() {
        return fut.await;
    }
    let _timed = TimedStep { name: name.into(), began: Instant::now() };
    fut.await
}

/// Records a [`step`] when dropped: once its future is done, or dropped unfinished.
struct TimedStep {
    name: String,
    began: Instant,
}

impl Drop for TimedStep {
    fn drop(&mut self) {
        let duration = self.began.elapsed();
        let _ = CAPTURE.try_with(|buffer| {
            buffer.push_step(TraceStep {
                kind: StepKind::Step,
                name: truncate(std::mem::take(&mut self.name), MAX_STEP_NAME_BYTES),
                start_us: buffer.offset_us(self.began),
                duration_us: duration.as_micros() as u64,
                ..TraceStep::default()
            })
        });
    }
}

/// `s` cut to at most `max` bytes, on a char boundary, with `…` appended when cut.
pub(crate) fn truncate(mut s: String, max: usize) -> String {
    if s.len() > max {
        s.truncate(s.floor_char_boundary(max));
        s.push('…');
    }
    s
}

/// [`Duration`] in whole µs.
pub(crate) fn micros(d: Duration) -> u64 {
    d.as_micros() as u64
}

/// Run `fut` with a fresh capture buffer and drop the lines it logs: they reach neither an enclosing buffer nor the
/// execution log (other subscribers, such as stdout, still see them). For reruns of a query (`crate::determinism`).
pub(crate) async fn discard<F: Future>(fut: F) -> F::Output {
    CAPTURE.scope(Arc::new(Buffer::new(Instant::now(), None, 0, false)), fut).await
}

/// The `logLines` to send to a client: all of them in `--dev`, none otherwise (they may contain data the client
/// must not see). The execution log always keeps them.
pub(crate) fn for_client(dev: bool, lines: Vec<String>) -> Vec<String> {
    if dev { lines } else { Vec::new() }
}

fn capturing() -> bool {
    CAPTURE.try_with(|_| ()).is_ok()
}

/// The capture layer, with its own per-layer filter (it never affects what other layers see). Add it to your
/// subscriber if you install one yourself:
///
/// ```ignore
/// use tracing_subscriber::prelude::*;
/// tracing_subscriber::registry()
///     .with(tracing_subscriber::fmt::layer().with_filter(tracing_subscriber::EnvFilter::new("info")))
///     .with(rxferrix::log::layer())
///     .init();
/// ```
pub fn layer<S>() -> impl Layer<S> + Send + Sync + 'static
where
    S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    CaptureLayer.with_filter(CaptureFilter)
}

/// How the server's own log lines are written (`--log-format`, `RXFERRIX_LOG_FORMAT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
#[non_exhaustive]
pub enum LogFormat {
    /// One JSON object per line: `timestamp` (RFC 3339, UTC), `level`, `target`, `fields` (`message` and the
    /// event's key-values), `span` (the innermost span, with its fields) and `spans` (every enclosing span, outermost
    /// first). For log shippers (Loki, Vector, CloudWatch, journald).
    Json,
    /// Human-readable, one line per event (`tracing`'s full format; colors on a terminal).
    Pretty,
    /// Like `pretty`, shorter: span names without their fields.
    Compact,
}

impl LogFormat {
    /// The default when none is given: `pretty` when stdout is a terminal, `json` otherwise (systemd, Docker,
    /// files, pipes).
    pub fn default_for_stdout() -> LogFormat {
        use std::io::IsTerminal;
        if std::io::stdout().is_terminal() { LogFormat::Pretty } else { LogFormat::Json }
    }
}

/// The subscriber `rxferrix serve` installs: `fmt` output to `writer` in `format`, filtered by `filter` (`RUST_LOG`),
/// plus the capture layer, each with its own filter so neither limits the other (function log lines are captured
/// the same way whatever the output format).
pub(crate) fn cli_subscriber<W>(
    filter: tracing_subscriber::EnvFilter,
    writer: W,
    format: LogFormat,
) -> impl Subscriber + Send + Sync + 'static
where
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + Send + Sync + 'static,
{
    use tracing_subscriber::registry::Registry;
    let output: Box<dyn Layer<Registry> + Send + Sync> = match format {
        LogFormat::Json => tracing_subscriber::fmt::layer()
            .json()
            .with_ansi(false)
            .with_current_span(true)
            .with_span_list(true)
            .with_writer(writer)
            .boxed(),
        LogFormat::Pretty => tracing_subscriber::fmt::layer().with_writer(writer).boxed(),
        LogFormat::Compact => tracing_subscriber::fmt::layer().compact().with_writer(writer).boxed(),
    };
    tracing_subscriber::registry().with(output.with_filter(filter)).with(layer())
}

/// Install a global subscriber containing only the capture layer, unless a global subscriber is already set.
/// Called when an [`App`](crate::App) opens, so capture works in tests and embedders that set up no tracing at all.
///
/// Not `tracing::dispatcher::has_been_set()`: that also turns true once any *scoped* dispatcher has existed (e.g.
/// `tracing::subscriber::with_default`, even after it ended), which would leave capture silently uninstalled.
/// Setting the global default fails exactly when a global subscriber is already set, which is the right test.
pub(crate) fn ensure_installed() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer())).is_ok() {
            tracing::debug!("rxferrix: installed the function log capture layer as the global subscriber");
        }
    });
}

struct CaptureFilter;

impl CaptureFilter {
    fn level_ok(meta: &Metadata<'_>) -> bool {
        let level = *meta.level();
        if level > Level::DEBUG {
            return false; // TRACE
        }
        let target = meta.target();
        let noisy = NOISY_TARGETS
            .iter()
            .any(|t| target.strip_prefix(t).is_some_and(|rest| rest.is_empty() || rest.starts_with("::")));
        !noisy || level <= Level::WARN
    }
}

impl<S> Filter<S> for CaptureFilter {
    fn enabled(&self, meta: &Metadata<'_>, _cx: &Context<'_, S>) -> bool {
        meta.is_event() && Self::level_ok(meta) && capturing()
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if meta.is_event() && Self::level_ok(meta) { Interest::sometimes() } else { Interest::never() }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::DEBUG)
    }
}

struct CaptureLayer;

impl<S: Subscriber> Layer<S> for CaptureLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        // Format only if someone is listening (the filter already checked, but the buffer may be gone by now).
        let _ = CAPTURE.try_with(|buffer| buffer.push(format_event(event)));
    }
}

/// `"[INFO] message key=value key2=value2"`.
fn format_event(event: &Event<'_>) -> String {
    let mut v = LineVisitor { message: String::new(), fields: String::new() };
    event.record(&mut v);
    let mut line = format!("[{}]", event.metadata().level());
    if !v.message.is_empty() {
        line.push(' ');
        line.push_str(&v.message);
    }
    line.push_str(&v.fields);
    truncate(line, MAX_LINE_BYTES)
}

struct LineVisitor {
    message: String,
    fields: String,
}

impl Visit for LineVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            let _ = write!(self.fields, " {}={}", field.name(), value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, " {}={:?}", field.name(), value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_step_cut_short_is_recorded() {
        let ((), Captured { trace, .. }) = capture(Instant::now(), false, async {
            step("done", async {}).await;
            let slow = step("slow", tokio::time::sleep(Duration::from_secs(10)));
            assert!(tokio::time::timeout(Duration::from_millis(20), slow).await.is_err());
        })
        .await;
        let steps: Vec<(&str, bool)> = trace.steps.iter().map(|s| (s.name.as_str(), s.duration_us >= 20_000)).collect();
        assert_eq!(steps, vec![("done", false), ("slow", true)]);
    }

    #[tokio::test]
    async fn captures_nested_and_formats() {
        ensure_installed();
        let ((), Captured { lines: outer, .. }) = capture(Instant::now(), false, async {
            info!(n = 3, name = "x", "hello {}", "world");
            let ((), Captured { lines: inner, .. }) = capture(Instant::now(), false, async {
                warn!("inner");
            })
            .await;
            assert_eq!(inner, vec!["[WARN] inner".to_string()]);
            tracing::trace!("not captured");
            tracing::debug!(target: "hyper::client", "noise");
            tracing::warn!(target: "hyper::client", "kept");
            tracing::debug!(target: "hyperion", "not noisy");
        })
        .await;
        assert_eq!(
            outer,
            vec![
                "[INFO] hello world n=3 name=x".to_string(),
                "[WARN] inner".to_string(),
                "[WARN] kept".to_string(),
                "[DEBUG] not noisy".to_string(),
            ]
        );
        // Outside a capture nothing is recorded (and nothing panics).
        info!("outside");
    }

    /// The CLI's subscriber: stdout keeps its own filter (INFO here) while capture still sees DEBUG.
    #[test]
    fn cli_subscriber_prints_and_captures() {
        #[derive(Clone, Default)]
        struct Buf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let out = Buf::default();
        let writer = out.clone();
        let subscriber =
            cli_subscriber(tracing_subscriber::EnvFilter::new("info"), move || writer.clone(), LogFormat::Pretty);
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let ((), Captured { lines, .. }) = tracing::subscriber::with_default(subscriber, || {
            rt.block_on(capture(Instant::now(), false, async {
                info!(target: "cli_test", "to both");
                debug!(target: "cli_test", "capture only");
            }))
        });
        assert_eq!(lines, vec!["[INFO] to both", "[DEBUG] capture only"]);
        let printed = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert!(printed.contains("to both") && !printed.contains("capture only"), "{printed}");
    }

    /// `--log-format json`: every line is a JSON object with the timestamp, level, target, fields and span context,
    /// and function log lines are still captured.
    #[test]
    fn json_lines() {
        #[derive(Clone, Default)]
        struct Buf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let out = Buf::default();
        let writer = out.clone();
        let subscriber =
            cli_subscriber(tracing_subscriber::EnvFilter::new("info"), move || writer.clone(), LogFormat::Json);
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let ((), Captured { lines, .. }) = tracing::subscriber::with_default(subscriber, || {
            info!(target: "json_test", "outside");
            rt.block_on(capture(Instant::now(), false, async {
                let span = tracing::info_span!("request", path = "/api/x", n = 3);
                let _g = span.enter();
                warn!(target: "json_test", user = "ann", count = 2, "quote \" and\nnewline");
                debug!(target: "json_test", "capture only");
            }))
        });
        assert_eq!(lines, vec!["[WARN] quote \" and\nnewline user=ann count=2", "[DEBUG] capture only"]);
        let printed = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        let events: Vec<serde_json::Value> = printed
            .lines()
            .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON ({e}): {l}")))
            .collect();
        assert_eq!(events.len(), 2, "one line per event, newlines escaped: {printed}");
        let first = &events[0];
        assert_eq!((first["level"].as_str(), first["target"].as_str()), (Some("INFO"), Some("json_test")));
        assert_eq!(first["fields"]["message"], "outside");
        assert!(chrono::DateTime::parse_from_rfc3339(first["timestamp"].as_str().unwrap()).is_ok(), "{first}");
        let second = &events[1];
        assert_eq!(second["level"], "WARN");
        assert_eq!(second["fields"]["message"], "quote \" and\nnewline");
        assert_eq!((second["fields"]["user"].as_str(), second["fields"]["count"].as_i64()), (Some("ann"), Some(2)));
        assert_eq!(
            (second["span"]["name"].as_str(), second["span"]["path"].as_str()),
            (Some("request"), Some("/api/x"))
        );
        assert_eq!(second["spans"][0]["n"], 3);
    }

    #[tokio::test]
    async fn limits() {
        ensure_installed();
        let ((), Captured { lines, .. }) = capture(Instant::now(), false, async {
            for i in 0..MAX_LINES + 5 {
                info!("line {i}");
            }
            info!("{}", "é".repeat(MAX_LINE_BYTES));
        })
        .await;
        assert_eq!(lines.len(), MAX_LINES + 1);
        assert!(lines.last().unwrap().contains("6 more log line(s) dropped"), "{:?}", lines.last());
        let long = truncate(format!("[INFO] {}", "é".repeat(MAX_LINE_BYTES)), MAX_LINE_BYTES);
        assert!(long.len() <= MAX_LINE_BYTES + '…'.len_utf8() && long.ends_with('…'));
    }
}
