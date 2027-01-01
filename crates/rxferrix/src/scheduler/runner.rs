//! The job runner: finds due jobs and runs them with bounded concurrency.
//!
//! One dispatcher at a time (the background loop, or `App::run_due_jobs` in tests) reads the due jobs in
//! `(runAt, scheduling order)` order through the `(state, runAt)` index and starts them in that order:
//!
//! - **Mutation jobs run one after another, inside the dispatcher.** They would serialize on the single writer
//!   anyway, and this keeps their order deterministic. The dispatcher doesn't wait for one's commit before it has the
//!   next one queue for the writer, so short ones share commits ([`run_due_mutations`]). The job's row is checked
//!   (still `pending`) and updated to
//!   `success` *inside the mutation's own transaction* ([`JobTxn`]), so the job's writes and its completion commit
//!   together: **exactly once**. If the mutation fails, its transaction is rolled back and a separate transaction
//!   marks the job `failed`. (If only the commit it shared with others failed, it runs again first ([`TRIES`]), maybe
//!   after jobs that were queued behind it.) A crash before the commit leaves the job `pending` with none of its
//!   writes, so it simply runs (once) after the restart.
//! - **Action jobs** are marked `inProgress` in a committed transaction first, then run in a spawned task; the
//!   outcome is recorded afterwards. Actions can do anything (network I/O), so a crash mid-run can't be undone: at
//!   startup, jobs still `inProgress` become `failed` ("server restarted while running"). **At most once.**
//!   Actions scheduled `with_retries(n)` go back to `pending` (with backoff) after an error.
//!
//! Every running action holds a slot of its pool: the default pool's `SchedulerOptions::concurrency`, or its
//! workpool's `max_parallelism` (`super::Workpool`). Each pool's due actions start in order while it has free slots;
//! a full pool doesn't hold up the others. Mutation jobs need no slot (they run one at a time anyway) and run first
//! in each round, through the `(kind, state, runAt)` index; actions through `(kind, pool, state, runAt)`.
//!
//! The transaction that records a job's final state (success, failed for good, canceled) also schedules its
//! `on_complete` mutation, if any (`store::finished`).
//!
//! The background loop sleeps until the next job or cron is due, and wakes early when a commit writes to
//! `_scheduled_jobs` (it watches the write log, so jobs scheduled by any mutation, action, or the dashboard are
//! picked up without any explicit hook), or when poked through [`SchedulerState::notify`].
//!
//! The cleanup of old finished jobs runs beside the background loop, in a task of the app ([`start_cleanup`]): neither
//! the start nor due jobs wait for it. Once the server drains, it ends with the batch it is at.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::Value;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};

use super::cancellation::{self as cancel, ActionAborted, Registration};
use super::cron::{self, ParsedCron};
use std::collections::BTreeMap;

use super::store::{self, WorkResult};
use super::tables::{Cron, JobKind, JobState, ScheduledJob};
use super::{IN_JOB, SchedulerOptions, Workpool};
use crate::Table;
use crate::db::Clock;
use crate::db::query::MutationDb;
use crate::guard::Origin;
use crate::id::Id;
use crate::private::FunctionKind;
use crate::runtime::{App, Identity, MutationHook};
use crate::schema::Doc;

/// Due jobs read per round.
const BATCH: usize = 128;
/// How much work due mutation jobs may queue for the writer at once: other mutations wait for that much. About as long as
/// a batch of the group commit stays open ([`BATCH_AGE`](crate::db::BATCH_AGE)).
const QUEUED_TIME: Duration = Duration::from_millis(4);
/// The first jobs of a round that queue at once are at most this many, however quick they are said to be: one run is all
/// that may be known of them. Then twice as many each time.
const FIRST_QUEUED: usize = 8;
/// How often a mutation job runs whose commit fails (a full disk, an I/O error), before that counts as its failure: with
/// others the first time, which may be what it failed for, and then by itself.
const TRIES: usize = 3;
/// Finished jobs deleted (or moved to the job history) per transaction by the cleanup.
const CLEANUP_BATCH: usize = 256;
/// The background loop re-checks at least this often (a safety net; it normally wakes exactly when needed).
const MAX_SLEEP: Duration = Duration::from_secs(60);
/// Retry backoff never grows beyond this.
const MAX_BACKOFF: Duration = Duration::from_secs(3600);
/// The error recorded for actions interrupted by a restart.
pub const INTERRUPTED: &str = "server restarted while running";

/// A pool's slots: one per action it may run at once.
struct Slots {
    semaphore: Arc<Semaphore>,
    size: u32,
}

impl Slots {
    fn new(size: usize) -> Arc<Slots> {
        let size = size.clamp(1, Semaphore::MAX_PERMITS) as u32;
        Arc::new(Slots { semaphore: Arc::new(Semaphore::new(size as usize)), size })
    }
}

/// The scheduler's in-memory state, one per `App`.
pub struct SchedulerState {
    options: SchedulerOptions,
    /// The declared crons, then those set at runtime (`App::set_runtime_cron`).
    crons: std::sync::RwLock<Arc<Vec<ParsedCron>>>,
    /// Names of the crons declared at startup (`SchedulerOptions::crons` and the system crons): not changeable.
    declared: std::collections::BTreeSet<String>,
    /// The declared workpools, by name.
    pools: Arc<BTreeMap<String, Workpool>>,
    /// Slots of the default pool (`None`), the declared pools, and pools that pending jobs name but the app no longer
    /// declares (found at startup; default size).
    slots: std::sync::Mutex<BTreeMap<Option<String>, Arc<Slots>>>,
    notify: Notify,
    init: tokio::sync::OnceCell<()>,
    started: AtomicBool,
    dispatch: tokio::sync::Mutex<()>,
    /// The app has closed without waiting any longer for the actions that run: they stop
    /// ([`CancelSignal::stop`](cancel::CancelSignal::stop)).
    stop_actions: watch::Sender<bool>,
    /// When the last periodic cleanup was started.
    last_cleanup: std::sync::Mutex<Option<f64>>,
    /// Held by the cleanup that runs, periodic or not: one at a time, so each counts only what it moved itself.
    cleaning: Arc<tokio::sync::Mutex<()>>,
}

/// How a dispatcher runs a cleanup that is due.
#[derive(Clone, Copy, PartialEq)]
enum Cleanup {
    /// In a task of its own (the background loop).
    Beside,
    /// Before the jobs, waiting for it (`App::run_due_jobs`, for tests).
    First,
}

impl SchedulerState {
    /// Validates the declared crons (fails `App::open` on a bad expression or duplicate name) and adds rxferrix's
    /// system crons (`cron::system_crons`).
    pub(crate) fn new(app_options: &crate::runtime::AppOptions) -> crate::Result<SchedulerState> {
        let options = &app_options.scheduler;
        let mut specs = options.crons.clone();
        // Each runs where its function does; those of rxferrix that the options declare (backups) in the main app.
        if app_options.orgs.is_some() || app_options.org.is_some() {
            let registry = crate::runtime::registry()?;
            let of_org = |spec: &super::CronSpec| registry.get(spec.path()).is_some_and(|def| def.org);
            specs.retain(|spec| of_org(spec) == app_options.org.is_some());
        }
        specs.extend(cron::system_crons(app_options));
        let crons = cron::parse_all(&specs)?;
        let declared = crons.iter().map(|c| c.name.clone()).collect();
        anyhow::ensure!(valid_jitter(options.retry_jitter), "the retry jitter must be between 0 and 1");
        let mut pools = BTreeMap::new();
        let mut slots = BTreeMap::from([(None, Slots::new(options.concurrency))]);
        for pool in &options.pools {
            let name = &pool.name;
            let length_ok = !name.is_empty() && name.len() <= 64;
            anyhow::ensure!(length_ok, "workpool names are 1 to 64 characters long: `{name}`");
            anyhow::ensure!(pool.max_parallelism >= 1, "workpool `{name}` must allow at least 1 action at a time");
            if let Some(b) = pool.backoff {
                anyhow::ensure!(b.initial_ms >= 0.0 && b.base >= 1.0, "workpool `{name}`: the backoff must not shrink");
            }
            if let Some(jitter) = pool.jitter {
                anyhow::ensure!(valid_jitter(jitter), "workpool `{name}`: the jitter must be between 0 and 1");
            }
            anyhow::ensure!(pools.insert(name.clone(), pool.clone()).is_none(), "two workpools are named `{name}`");
            slots.insert(Some(name.clone()), Slots::new(pool.max_parallelism));
        }
        Ok(SchedulerState {
            options: options.clone(),
            crons: std::sync::RwLock::new(Arc::new(crons)),
            declared,
            pools: Arc::new(pools),
            slots: std::sync::Mutex::new(slots),
            notify: Notify::new(),
            init: tokio::sync::OnceCell::new(),
            started: AtomicBool::new(false),
            dispatch: tokio::sync::Mutex::new(()),
            stop_actions: watch::Sender::new(false),
            last_cleanup: std::sync::Mutex::new(None),
            cleaning: Default::default(),
        })
    }

    /// The crons in effect now.
    pub(crate) fn crons(&self) -> Arc<Vec<ParsedCron>> {
        self.crons.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Whether `name` is declared at startup (by the app, its options or rxferrix), so not settable at runtime.
    pub(crate) fn is_declared(&self, name: &str) -> bool {
        self.declared.contains(name)
    }

    /// Wake the background loop (it re-reads what is due).
    pub(crate) fn notify(&self) {
        self.notify.notify_one();
    }

    /// The declared workpools.
    pub(crate) fn pools(&self) -> &Arc<BTreeMap<String, Workpool>> {
        &self.pools
    }

    fn all_slots(&self) -> Vec<(Option<String>, Arc<Slots>)> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    fn slots_of(&self, pool: &Option<String>) -> Arc<Slots> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.entry(pool.clone()).or_insert_with(|| Slots::new(self.options.concurrency)).clone()
    }
}

impl App {
    /// Start the scheduler: recover jobs interrupted by a restart, reconcile `_crons`, then run due jobs and crons
    /// in a background task for as long as the process lives. `rxferrix serve` calls this; calling it again does
    /// nothing. (Tests usually drive the scheduler by hand instead: `TestApp::run_due_jobs`, `advance_time`.)
    pub async fn start_scheduler(&self) -> crate::Result<()> {
        // (Not `init_scheduler`: the loop starts the cleanup, and nothing here waits for it.)
        self.recover_scheduler().await?;
        if !self.scheduler_state().started.swap(true, Ordering::SeqCst) {
            tokio::spawn(run_loop(self.clone()));
        }
        self.start_orgs();
        Ok(())
    }

    /// Wait up to `grace` for the scheduled actions still running to finish (the server is stopping: nothing new
    /// starts once it drains). One still running then is told to stop, and aborted soon after
    /// ([`STOP_GRACE`](cancel::STOP_GRACE)): this process may go on without the app, and another may have the database.
    /// Its job is left `inProgress`; the next start retries it if it has attempts left (`recover_interrupted`).
    pub(crate) async fn finish_running_actions(&self, grace: Duration) {
        let st = self.scheduler_state();
        let pools = st.all_slots();
        let all = async {
            // Holding every slot of every pool means every running action has finished.
            let mut held = Vec::new();
            for (_, slots) in &pools {
                held.extend(slots.semaphore.acquire_many(slots.size).await.ok());
            }
        };
        if tokio::time::timeout(grace, all).await.is_err() {
            tracing::warn!(
                "scheduled actions still running {grace:?} after shutdown are stopped; at the next start they count as a \
                 failed attempt: retried if they have retries left, else marked failed"
            );
            st.stop_actions.send_replace(true);
        }
    }

    /// Whether a scheduled action is running.
    pub(crate) fn has_running_actions(&self) -> bool {
        self.scheduler_state().all_slots().iter().any(|(_, s)| s.semaphore.available_permits() < s.size as usize)
    }

    /// When the app has something of its own to do next: a pending job or an app's cron. (Its housekeeping, the
    /// system crons and the cleanup of old jobs, can wait until it is open anyway: `crate::orgs`.)
    pub(crate) async fn next_own_wake(&self) -> crate::Result<Option<f64>> {
        self.read(|db| async move {
            let job = db
                .query::<ScheduledJob>()
                .with_index(ScheduledJob::by_state_run_at, |q| q.eq(ScheduledJob::state, JobState::Pending))
                .first()
                .await?
                .map(|job| job.run_at);
            let crons = db.query::<Cron>().collect().await?;
            let crons = crons.iter().filter(|c| !c.name.starts_with('_') && c.next_run < f64::MAX).map(|c| c.next_run);
            Ok(crons.chain(job).reduce(f64::min))
        })
        .await
    }

    /// Run every job (and cron) that is due now, wait for them to finish, and repeat until nothing is due (jobs may
    /// schedule more jobs). Returns how many jobs ran. Initializes the scheduler first if needed.
    pub async fn run_due_jobs(&self) -> crate::Result<usize> {
        self.recover_scheduler().await?;
        let st = self.scheduler_state();
        let mut total = 0;
        loop {
            let ran = dispatch(self, Cleanup::First).await?;
            // Holding every slot means every running action has finished.
            for (_, slots) in st.all_slots() {
                drop(slots.semaphore.acquire_many(slots.size).await?);
            }
            if ran == 0 {
                return Ok(total);
            }
            total += ran;
        }
    }

    /// The startup work without the background loop, for a `TestApp`: [`App::recover_scheduler`], then old finished jobs
    /// are cleaned up.
    pub(crate) async fn init_scheduler(&self) -> crate::Result<()> {
        self.recover_scheduler().await?;
        maybe_cleanup(self, self.db().clock().now_ms()).await
    }

    /// Startup work, once per `App`: jobs left `inProgress` by a previous process are retried or become `failed`, and
    /// `_crons` is reconciled with the declared crons.
    async fn recover_scheduler(&self) -> crate::Result<()> {
        self.scheduler_state()
            .init
            .get_or_try_init(|| async {
                let now = self.db().clock().now_ms();
                let (retried, failed) = recover_interrupted(self, now).await?;
                if retried + failed > 0 {
                    tracing::warn!(
                        "{} scheduled action(s) were interrupted by a restart: {retried} will be retried, {failed} \
                         marked failed (no retries left)",
                        retried + failed
                    );
                }
                discover_pools(self).await?;
                cron::reconcile(self, &self.scheduler_state().crons(), now).await?;
                Ok::<_, crate::Error>(())
            })
            .await?;
        Ok(())
    }

    /// Declare (`Some`) or withdraw (`None`) the cron `name` while the app runs (settings-driven crons such as the
    /// backup schedule). Crons declared at startup can't be replaced. `_crons` is updated now if the scheduler has
    /// started (else at its startup reconcile), and the loop wakes up to pick up the new `nextRun`.
    pub(crate) async fn set_runtime_cron(
        &self,
        name: &str,
        spec: Option<crate::scheduler::CronSpec>,
    ) -> crate::Result<()> {
        let st = self.scheduler_state();
        anyhow::ensure!(
            !st.is_declared(name),
            "the cron `{name}` is declared at startup and can't be changed at runtime"
        );
        let parsed = match spec {
            Some(spec) => {
                anyhow::ensure!(spec.name() == name, "cron name mismatch: `{}` set as `{name}`", spec.name());
                cron::parse_all(std::slice::from_ref(&spec))?.pop()
            }
            None => None,
        };
        {
            let mut crons = st.crons.write().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<ParsedCron> = crons.iter().filter(|c| c.name != name).cloned().collect();
            list.extend(parsed.clone());
            *crons = Arc::new(list);
        }
        if st.init.initialized() {
            cron::reconcile_one(self, name, parsed.as_ref(), self.db().clock().now_ms()).await?;
            st.notify();
        }
        Ok(())
    }

    /// Run the scheduler's cleanup now (it also runs periodically): move finished jobs older than
    /// `SchedulerOptions::history_after` to the job history, and delete finished jobs and workflows older than the
    /// retention period. Returns how many jobs were moved or deleted from `_scheduled_jobs`. (One that is running already
    /// finishes first.)
    pub async fn cleanup_scheduled_jobs(&self) -> crate::Result<usize> {
        let _one = self.scheduler_state().cleaning.lock().await;
        let now = self.db().clock().now_ms();
        cleanup(self, now, false).await
    }
}

/// Jobs left `inProgress` (actions that were running when the process stopped) are retried if they have attempts
/// left (scheduled `with_retries`, so they are meant to run again after a failure), and become `failed` otherwise.
/// Returns how many will be retried and how many failed.
async fn recover_interrupted(app: &App, now: f64) -> crate::Result<(usize, usize)> {
    let st = app.scheduler_state();
    app.write(|db| async move {
        let running = db
            .query::<ScheduledJob>()
            .with_index(ScheduledJob::by_state_run_at, |q| q.eq(ScheduledJob::state, JobState::InProgress))
            .collect()
            .await?;
        let mut retried = 0;
        for job in &running {
            let mut value = job.value.clone();
            value.error = Some(INTERRUPTED.to_string());
            if value.attempts < value.max_attempts {
                retried += 1;
                value.state = JobState::Pending;
                value.run_at = now + retry_delay(&value, &st.options).as_secs_f64() * 1000.0;
            } else {
                value.state = JobState::Failed;
                value.completed_at = Some(now);
                store::finished(&db, job.id, &value, WorkResult::Failed { error: INTERRUPTED.to_string() }, now)
                    .await?;
            }
            db.replace(job.id, value).await?;
        }
        Ok((retried, running.len() - retried))
    })
    .await
}

/// Give pools that jobs name but the app no longer declares slots of their own (default size), so their pending
/// actions still run. Walks the distinct pool names of action jobs through the `(kind, pool, …)` index.
async fn discover_pools(app: &App) -> crate::Result<()> {
    let st = app.scheduler_state();
    let mut after: Option<String> = None;
    loop {
        let last = after.clone();
        let next = app
            .read(|db| async move {
                db.query::<ScheduledJob>()
                    .with_index(ScheduledJob::by_kind_pool_state_run_at, |q| {
                        q.eq(ScheduledJob::kind, JobKind::Action).gt(ScheduledJob::pool, last)
                    })
                    .first()
                    .await
            })
            .await?;
        let Some(name) = next.and_then(|job| job.value.pool) else { return Ok(()) };
        if !st.pools.contains_key(&name) {
            let size = st.options.concurrency;
            tracing::warn!(pool = %name, "scheduled actions name a workpool that is no longer declared ({size} at a time)");
            st.slots_of(&Some(name.clone()));
        }
        after = Some(name);
    }
}

/// Whether a periodic cleanup is due: none was started within `cleanup_interval`. If so, this counts as its start
/// (one that fails is tried again after the next interval).
fn cleanup_due(st: &SchedulerState, now: f64) -> bool {
    let interval_ms = st.options.cleanup_interval.as_secs_f64() * 1000.0;
    let mut last = st.last_cleanup.lock().unwrap_or_else(|e| e.into_inner());
    if last.is_some_and(|t| now - t < interval_ms) {
        return false;
    }
    *last = Some(now);
    true
}

/// Run the periodic cleanup if it is due, or else wait for one that the background loop started.
async fn maybe_cleanup(app: &App, now: f64) -> crate::Result<()> {
    let st = app.scheduler_state();
    let due = cleanup_due(st, now);
    let _one = st.cleaning.lock().await;
    if due {
        cleanup(app, now, true).await?;
    }
    Ok(())
}

/// Start the periodic cleanup if it is due, in a task beside the dispatcher. Nothing if one is still running: the next
/// is due an interval later. The task is one of the app's (`App::spawn`), so whoever closes the app waits for it
/// (`App::stop_tasks`), and it ends soon after `App::begin_drain`. One started just as that is called does nothing.
fn start_cleanup(app: &App, now: f64) {
    let st = app.scheduler_state();
    if !cleanup_due(st, now) {
        return;
    }
    let Ok(one) = st.cleaning.clone().try_lock_owned() else { return };
    let cleaned = app.clone();
    app.spawn(async move {
        let _one = one;
        if let Err(e) = cleanup(&cleaned, now, true).await {
            tracing::error!("scheduled job cleanup failed: {e:#}");
        }
    });
}

/// Delete success, failed and canceled jobs that finished more than `retention` ago (and finished workflows, with
/// their steps), move those that finished more than `history_after` ago to the job history, and delete history rows
/// past the retention. Returns how many jobs left `_scheduled_jobs`. A `periodic` one stops between two batches once the
/// server drains: the next server's goes on with the rest.
async fn cleanup(app: &App, now: f64, periodic: bool) -> crate::Result<usize> {
    let options = &app.scheduler_state().options;
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let retention_cutoff = options.retention.map(|r| now - ms(r));
    let stopped = || periodic && app.is_draining();
    let mut total = 0;
    if let Some(cutoff) = retention_cutoff {
        if stopped() {
            return Ok(total);
        }
        let workflows = crate::workflow::cleanup(app, cutoff).await?;
        if workflows > 0 {
            tracing::info!("deleted {workflows} finished workflow(s) past their retention");
        }
        let deleted = delete_finished(app, cutoff, &stopped).await?;
        if deleted > 0 {
            tracing::info!("deleted {deleted} finished scheduled job(s) past their retention");
        }
        total += deleted;
    }
    if let Some(after) = options.history_after {
        let moved = move_to_history(app, now - ms(after), &stopped).await?;
        if moved > 0 {
            tracing::info!("moved {moved} finished scheduled job(s) to the job history");
        }
        total += moved;
    }
    if let Some(cutoff) = retention_cutoff
        && !stopped()
    {
        let trimmed = app.logs().write_with(move |conn| super::history::trim(conn, cutoff)).await?;
        if trimmed > 0 {
            tracing::info!("deleted {trimmed} job(s) past their retention from the job history");
        }
    }
    Ok(total)
}

/// Move the jobs that finished before `cutoff` from `_scheduled_jobs` to the job history, a batch at a time: each
/// batch is committed to the history first, then deleted from `_scheduled_jobs` (see [`super::history`]). The last
/// job of every cron stays, so the cron's state is still known. Ends early, between two batches, once `stopped`.
/// Returns how many.
async fn move_to_history(app: &App, cutoff: f64, stopped: &(impl Fn() -> bool + Sync)) -> crate::Result<usize> {
    let mut total = 0;
    loop {
        if stopped() {
            return Ok(total);
        }
        let (batch, more) = app
            .read(|db| async move {
                let keep: std::collections::BTreeSet<_> =
                    db.query::<Cron>().collect().await?.into_iter().filter_map(|c| c.value.last_job).collect();
                // Fetching past the kept jobs guarantees a full batch whenever there is more to move.
                let limit = CLEANUP_BATCH + keep.len();
                let old = db
                    .query::<ScheduledJob>()
                    .with_index(ScheduledJob::by_completed_at, |q| {
                        q.gt(ScheduledJob::completed_at, None).lt(ScheduledJob::completed_at, Some(cutoff))
                    })
                    .take(limit)
                    .await?;
                let more = old.len() == limit;
                Ok((old.into_iter().filter(|job| !keep.contains(&job.id)).collect::<Vec<_>>(), more))
            })
            .await?;
        if !batch.is_empty() {
            let ids: Vec<Id<ScheduledJob>> = batch.iter().map(|job| job.id).collect();
            total += batch.len();
            app.logs().write_with(move |conn| super::history::insert(conn, &batch)).await?;
            app.write(|db| async move {
                for id in ids {
                    if db.get(id).await?.is_some() {
                        db.delete(id).await?;
                    }
                }
                Ok(())
            })
            .await?;
        }
        if !more {
            return Ok(total);
        }
        // Jobs and mutations get their turn.
        tokio::task::yield_now().await;
    }
}

/// Delete the jobs that finished before `cutoff` from `_scheduled_jobs`. Ends early, between two batches, once
/// `stopped`. Returns how many.
async fn delete_finished(app: &App, cutoff: f64, stopped: &(impl Fn() -> bool + Sync)) -> crate::Result<usize> {
    let mut total = 0;
    loop {
        if stopped() {
            return Ok(total);
        }
        let deleted = app
            .write(|db| async move {
                let old = db
                    .query::<ScheduledJob>()
                    .with_index(ScheduledJob::by_completed_at, |q| {
                        q.gt(ScheduledJob::completed_at, None).lt(ScheduledJob::completed_at, Some(cutoff))
                    })
                    .take(CLEANUP_BATCH)
                    .await?;
                for job in &old {
                    db.delete(job.id).await?;
                }
                Ok(old.len())
            })
            .await?;
        total += deleted;
        if deleted < CLEANUP_BATCH {
            return Ok(total);
        }
        tokio::task::yield_now().await;
    }
}

/// One dispatch: rounds of firing due crons, then running the due mutation jobs and starting the due actions of
/// every pool with free slots, until nothing more is due (or every pool with due actions is full). Crons fire (and
/// a cleanup that is due starts) every round, so a long queue of due jobs doesn't hold them back. Returns how many jobs
/// were started. Starts nothing once the server is draining (shutting down or handing over).
async fn dispatch(app: &App, cleanup: Cleanup) -> crate::Result<usize> {
    let st = app.scheduler_state();
    let _one_dispatcher = st.dispatch.lock().await;
    let clock = app.db().clock();
    let mut started = 0;
    loop {
        if app.is_draining() {
            return Ok(started);
        }
        if cleanup == Cleanup::Beside {
            start_cleanup(app, clock.now_ms());
        } else if let Err(e) = maybe_cleanup(app, clock.now_ms()).await {
            tracing::error!("scheduled job cleanup failed: {e:#}");
        }
        // A failure here (reading `_crons`, or a cron that stays due because its run could neither be enqueued nor
        // skipped) mustn't hold back the jobs: they run first. It is returned at the end, so that the loop backs off
        // rather than waking at once for a cron that is still due.
        let crons = cron::fire_due(app, &st.crons(), clock.now_ms()).await;
        let mut round = run_due_mutations(app).await?;
        for (pool, slots) in st.all_slots() {
            round += start_due_actions(app, pool, &slots).await?;
        }
        if round == 0 {
            return crons.map(|_| started);
        }
        if let Err(e) = crons {
            tracing::error!("firing due crons failed: {e:#}");
        }
        started += round;
    }
}

/// Run due mutation jobs, in order, one at a time (up to a batch). Returns how many ran.
///
/// They queue for the writer several at once (about [`QUEUED_TIME`] of work), in order, and get it in order, so that they
/// share commits as mutations of different callers do. Waiting for each commit before the next job, a disk that syncs in
/// 1.5 ms ran 400 to 600 of them a second.
///
/// Each still sees what the ones before it wrote, a cancellation included. Only recording that a job *failed* takes a
/// transaction of its own, which comes after the jobs that were queued behind it.
async fn run_due_mutations(app: &App) -> crate::Result<usize> {
    let now = app.db().clock().now_ms();
    let due = app
        .read(|db| async move {
            db.query::<ScheduledJob>()
                .with_index(ScheduledJob::by_kind_state_run_at, |q| {
                    q.eq(ScheduledJob::kind, JobKind::Mutation)
                        .eq(ScheduledJob::state, JobState::Pending)
                        .lte(ScheduledJob::run_at, now)
                })
                .take(BATCH)
                .await
        })
        .await?;
    let (mut ran, mut most) = (0, FIRST_QUEUED);
    let mut due = &due[..];
    while !due.is_empty() {
        let (mut time, mut count) = (Duration::ZERO, 0);
        while count < due.len().min(most) && time < QUEUED_TIME {
            // (One that hasn't run yet may take long.)
            time += app.db().expected_write(&due[count].path).unwrap_or(QUEUED_TIME);
            count += 1;
        }
        let (queued, later) = due.split_at(count);
        (due, most) = (later, most * 2);
        // Polled in order, each queues for the writer the first time it is. Tokio has a task that did much give way to
        // others first, and whoever it told so would queue behind the jobs after it: not here.
        let running = queued.iter().map(|job| tokio::task::unconstrained(run_job(app, job, None, 1)));
        // All of them run to their end, also when one couldn't be recorded.
        let all = futures::future::join_all(running).await;
        let mut failed = None;
        for (job, outcome) in queued.iter().zip(all) {
            let mut outcome = outcome;
            for run in 2..=TRIES {
                if matches!(outcome, Ok(Ran::NotCommitted)) {
                    outcome = run_job(app, job, None, run).await;
                }
            }
            match outcome {
                Ok(done) => ran += usize::from(done == Ran::Yes),
                Err(e) => failed = failed.or(Some(e)),
            }
        }
        if let Some(e) = failed {
            return Err(e);
        }
        // With commits that wait for nothing, all of this may not have given way once.
        tokio::task::yield_now().await;
    }
    Ok(ran)
}

/// What became of a job that was to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    Yes,
    /// It is no longer pending: someone else ran or canceled it. Or it was filed as an action.
    No,
    /// Its commit failed, and it is still pending: it is to run again.
    NotCommitted,
}

impl Ran {
    fn did(ran: bool) -> Ran {
        if ran { Ran::Yes } else { Ran::No }
    }
}

/// Start due actions of `pool`, in order, while it has free slots. Returns how many started.
async fn start_due_actions(app: &App, pool: Option<String>, slots: &Slots) -> crate::Result<usize> {
    let free = slots.semaphore.available_permits();
    if free == 0 {
        return Ok(0);
    }
    let now = app.db().clock().now_ms();
    let due = app
        .read(|db| async move {
            db.query::<ScheduledJob>()
                .with_index(ScheduledJob::by_kind_pool_state_run_at, |q| {
                    q.eq(ScheduledJob::kind, JobKind::Action)
                        .eq(ScheduledJob::pool, pool)
                        .eq(ScheduledJob::state, JobState::Pending)
                        .lte(ScheduledJob::run_at, now)
                })
                .take(free.min(BATCH))
                .await
        })
        .await?;
    // The actions are claimed in one write transaction, then spawned. Jobs whose function is no longer an action go
    // through `run_job` (which runs or fails them).
    let mut claiming = Vec::new();
    let mut started = 0;
    for job in due {
        let Ok(permit) = slots.semaphore.clone().try_acquire_owned() else { break };
        if app.registry().get(&job.path).map(|def| def.handler.kind()) == Some(FunctionKind::Action) {
            // Registered before the claim commits, so a cancel committed right after it finds the running job.
            let registration = cancel::register(job.id, app.scheduler_state().options.cancel_grace);
            claiming.push((job, permit, registration));
        } else if run_job(app, &job, Some(permit), TRIES).await? == Ran::Yes {
            started += 1;
        }
    }
    let claimed = claim_actions(app, claiming.iter().map(|(job, ..)| job.id).collect()).await?;
    for ((job, permit, registration), claimed) in claiming.into_iter().zip(claimed) {
        if claimed {
            spawn_action(app, job, permit, registration);
            started += 1;
        }
    }
    Ok(started)
}

/// Start one job found by `run_due_mutations`, or one `start_due_actions` found that is no action any more (with the
/// slot `permit` it took): a mutation runs now; an action (stored as a mutation job) is filed as an action job for
/// `start_due_actions` to start. `run`: of how many ([`TRIES`]).
async fn run_job(
    app: &App,
    job: &Doc<ScheduledJob>,
    permit: Option<OwnedSemaphorePermit>,
    run: usize,
) -> crate::Result<Ran> {
    let kind = app.registry().get(&job.path).map(|def| def.handler.kind());
    match kind {
        Some(FunctionKind::Mutation) => {
            let ran = run_mutation_job(app, job, run).await;
            drop(permit);
            ran
        }
        // Stored as a mutation job, but an action now (e.g. after a redeploy): only `run_due_mutations` finds it
        // (`start_due_actions` looks for action jobs). Waiting here for a slot of its pool would hold the dispatch
        // lock for as long as the pool's actions run, so it is filed as the action job it is, and the
        // `start_due_actions` of this same round (or a later one) starts it when its pool has a free slot.
        Some(FunctionKind::Action) => {
            drop(permit);
            // Make sure its pool has slots that `start_due_actions` goes through (a pool is created on first use).
            app.scheduler_state().slots_of(&job.pool);
            let id = job.id;
            app.write(|db| async move {
                if let Some(job) = db.get(id).await?
                    && job.state == JobState::Pending
                    && job.kind == JobKind::Mutation
                {
                    let mut value = job.value;
                    value.kind = JobKind::Action;
                    db.replace(id, value).await?;
                }
                Ok(())
            })
            .await?;
            Ok(Ran::No)
        }
        other => {
            let msg = match other {
                Some(FunctionKind::Query) => {
                    format!("`{}` is a query; only mutations and actions can be scheduled", job.path)
                }
                _ => format!("No mutation or action is registered at `{}` any more", job.path),
            };
            fail_pending(app, job.id, &msg).await.map(Ran::did)
        }
    }
}

/// The job's bookkeeping inside its mutation's transaction.
struct JobTxn<'a> {
    id: Id<ScheduledJob>,
    clock: &'a Clock,
}

/// `JobTxn::before` found the job no longer pending: nothing ran.
#[derive(Debug)]
struct NotPending;

impl std::fmt::Display for NotPending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the scheduled job is no longer pending")
    }
}

impl std::error::Error for NotPending {}

impl MutationHook for JobTxn<'_> {
    fn before<'a>(&'a self, db: &'a MutationDb) -> BoxFuture<'a, crate::Result<()>> {
        Box::pin(async move {
            let job = db.get(self.id).await?;
            match job {
                Some(job) if job.state == JobState::Pending => Ok(()),
                _ => Err(NotPending.into()),
            }
        })
    }

    fn after<'a>(&'a self, db: &'a MutationDb, value: &'a Value) -> BoxFuture<'a, crate::Result<()>> {
        Box::pin(async move {
            let Some(job) = db.get(self.id).await? else { return Err(NotPending.into()) };
            let now = self.clock.now_ms();
            let mut job = job.value;
            job.state = JobState::Success;
            job.attempts += 1;
            job.started_at = Some(job.started_at.unwrap_or(now));
            job.completed_at = Some(now);
            job.result = Some(store::truncate(serde_json::to_string(value)?));
            job.error = None;
            if job.on_complete.is_some() {
                store::finished(db, self.id, &job, WorkResult::Success { return_value: value.clone() }, now).await?;
            }
            db.replace(self.id, job).await
        })
    }
}

/// Run a mutation job: its writes and its `success` commit together; a failure is recorded separately.
async fn run_mutation_job(app: &App, job: &Doc<ScheduledJob>, run: usize) -> crate::Result<Ran> {
    let hook = JobTxn { id: job.id, clock: app.db().clock() };
    let identity = Identity::anonymous();
    let started = app.db().clock().now_ms();
    let span = crate::log::new_job_span();
    let call = app.call_mutation_hooked(&job.path, job.args.clone(), &identity, Origin::Server, None, Some(&hook));
    let ended = crate::log::job_run(job.id.to_string(), span, false, IN_JOB.scope((), call)).await;
    match ended.result {
        Ok(_) => Ok(Ran::Yes),
        Err(e) if e.is::<NotPending>() => Ok(Ran::No),
        Err(e) if run < TRIES && e.is::<crate::db::NotCommitted>() => {
            tracing::warn!(job = %job.id, "a scheduled job runs again by itself, as the commit it was in failed: {e:#}");
            Ok(Ran::NotCommitted)
        }
        Err(e) => {
            crate::log::job_run(job.id.to_string(), span, true, async {
                let error = store::truncate(format!("{e:#}"));
                let failed = error.clone();
                let recorded = app
                    .write(|db| async move {
                        let Some(current) = db.get(job.id).await? else { return Ok(false) };
                        if current.state != JobState::Pending {
                            return Ok(false);
                        }
                        let mut value = current.value;
                        let now = app.db().clock().now_ms();
                        value.state = JobState::Failed;
                        value.attempts += 1;
                        value.started_at = Some(started);
                        value.completed_at = Some(now);
                        value.error = Some(error.clone());
                        store::finished(&db, job.id, &value, WorkResult::Failed { error }, now).await?;
                        db.replace(job.id, value).await?;
                        Ok(true)
                    })
                    .await?;
                // In a transaction of its own: if ending the workflow fails too, the job stays failed (logged).
                if recorded && let Err(e) = crate::workflow::engine_job_failed(app, &job.path, &job.args, &failed).await
                {
                    tracing::error!(job = %job.id, "could not end the workflow of a failed engine job: {e:#}");
                }
                Ok(Ran::did(recorded))
            })
            .await
        }
    }
}

/// Mark a pending job `failed` without running it.
async fn fail_pending(app: &App, id: Id<ScheduledJob>, msg: &str) -> crate::Result<bool> {
    tracing::error!(job = %id, "{msg}");
    app.write(|db| async move {
        let Some(job) = db.get(id).await? else { return Ok(false) };
        if job.state != JobState::Pending {
            return Ok(false);
        }
        let mut value = job.value;
        let now = app.db().clock().now_ms();
        value.state = JobState::Failed;
        value.completed_at = Some(now);
        value.error = Some(store::truncate(msg.to_string()));
        store::finished(&db, id, &value, WorkResult::Failed { error: msg.to_string() }, now).await?;
        db.replace(id, value).await?;
        Ok(true)
    })
    .await
}

/// Commit `pending` → `inProgress` before an action runs. False if the job is no longer pending.
async fn claim_actions(app: &App, ids: Vec<Id<ScheduledJob>>) -> crate::Result<Vec<bool>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    app.write(|db| async move {
        let now = app.db().clock().now_ms();
        let mut claimed = Vec::with_capacity(ids.len());
        for id in ids {
            let job = db.get(id).await?;
            let Some(job) = job.filter(|j| j.state == JobState::Pending) else {
                claimed.push(false);
                continue;
            };
            let mut value = job.value;
            value.state = JobState::InProgress;
            value.attempts += 1;
            value.started_at = Some(now);
            db.replace(id, value).await?;
            claimed.push(true);
        }
        Ok(claimed)
    })
    .await
}

/// Run a claimed action in a task of its own, holding its pool slot (`permit`) and cancel `registration`. It stops if
/// this server loses the database (another one may run the job again), or closes it and has waited long enough.
fn spawn_action(app: &App, job: Doc<ScheduledJob>, permit: OwnedSemaphorePermit, registration: Registration) {
    let app = app.clone();
    let signal = registration.signal.clone();
    let (id, span) = (job.id.to_string(), crate::log::new_job_span());
    tokio::spawn(IN_JOB.scope(
        (),
        cancel::scope(signal, async move {
            // The outcome's bookkeeping too: an `onComplete` it schedules is linked to this run.
            tokio::select! {
                biased;
                // (First, so that the action doesn't even begin if it is lost already.)
                never = stop_when_lost(&app, &registration) => match never {},
                () = crate::log::job_run(id, span, false, run_action_job(&app, job, &registration)) => {}
            }
            drop(registration);
            drop(permit);
            // A slot is free: its pool's next due action can start.
            app.scheduler_state().notify();
        }),
    ));
}

/// Has the action of `registration` stop once its job may be another server's. Never returns.
async fn stop_when_lost(app: &App, registration: &Registration) -> std::convert::Infallible {
    let mut lost = app.db().gate().failures();
    let mut closed = app.scheduler_state().stop_actions.subscribe();
    tokio::select! {
        _ = lost.wait_for(|lost| *lost) => {}
        _ = closed.wait_for(|closed| *closed) => {}
    }
    registration.signal.stop();
    std::future::pending().await
}

/// Run a claimed action and record its outcome (or schedule a retry). A job canceled while it ran keeps its
/// `canceled` state; how the action ended is appended to its `error` (and a value it still returned is kept). Nothing is
/// recorded for one that had to stop because its job may be another server's: the job stays `inProgress`, which whoever
/// has the database next counts as interrupted (`recover_interrupted`).
async fn run_action_job(app: &App, job: Doc<ScheduledJob>, registration: &Registration) {
    let signal = &registration.signal;
    if signal.is_canceled() {
        // Canceled (or stopped) between the claim and the start: never started.
        return;
    }
    let run = app.call_action(&job.path, job.args.clone(), &Identity::anonymous(), Origin::Server).await;
    if signal.is_stopped() {
        // (Even if it returned a value: it may have been told to stop halfway.)
        let how = match &run.result {
            Ok(_) => "it returned".to_string(),
            Err(e) => format!("{e:#}"),
        };
        tracing::warn!(job = %job.id, path = job.path, "a scheduled action had to stop, as this server gave up its database: {how}");
        return;
    }
    let st = app.scheduler_state();
    let canceled = signal.is_canceled();
    let recorded = app
        .write(|db| async move {
            let Some(current) = db.get(job.id).await? else { return Ok(()) };
            if current.state == JobState::Canceled && canceled {
                let mut value = current.value;
                let ending = match &run.result {
                    Err(e) if e.is::<ActionAborted>() => format!("aborted after the {:?} grace period", signal.grace()),
                    Err(e) => format!("it stopped with an error: {e:#}"),
                    Ok(result) => {
                        value.result = Some(store::truncate(serde_json::to_string(result)?));
                        "it returned before being aborted".to_string()
                    }
                };
                let error = value.error.take().unwrap_or_else(|| "Canceled".to_string());
                value.error = Some(store::truncate(format!("{error}; {ending}")));
                return db.replace(job.id, value).await;
            }
            if current.state != JobState::InProgress {
                return Ok(());
            }
            let now = app.db().clock().now_ms();
            let mut value = current.value;
            match run.result {
                Ok(result) => {
                    value.state = JobState::Success;
                    value.result = Some(store::truncate(serde_json::to_string(&result)?));
                    value.error = None;
                    value.completed_at = Some(now);
                    store::finished(&db, job.id, &value, WorkResult::Success { return_value: result }, now).await?;
                }
                Err(e) => {
                    let error = format!("{e:#}");
                    value.error = Some(store::truncate(error.clone()));
                    // (`rxferrix::permanent`: trying again can't help.)
                    if value.attempts < value.max_attempts && e.downcast_ref::<crate::Permanent>().is_none() {
                        value.state = JobState::Pending;
                        value.run_at = now + retry_delay(&value, &st.options).as_secs_f64() * 1000.0;
                    } else {
                        value.state = JobState::Failed;
                        value.completed_at = Some(now);
                        store::finished(&db, job.id, &value, WorkResult::Failed { error }, now).await?;
                    }
                }
            }
            db.replace(job.id, value).await
        })
        .await;
    if let Err(e) = recorded {
        tracing::error!(job = %job.id, "could not record the outcome of a scheduled action: {e:#}");
    }
}

/// How long to wait before the next attempt of an action that just failed attempt number `job.attempts`: its
/// backoff (at most `MAX_BACKOFF`), cut by a random share of up to its jitter.
fn retry_delay(job: &ScheduledJob, options: &SchedulerOptions) -> Duration {
    let retry = job.attempts.saturating_sub(1).min(64) as i32;
    let (initial_ms, base) = match job.backoff {
        Some(b) => (b.initial_ms, b.base),
        None => (options.retry_backoff.as_secs_f64() * 1000.0, 2.0),
    };
    let delay = backoff(initial_ms, base, retry);
    let jitter = job.jitter.unwrap_or(options.retry_jitter);
    // A row edited by hand (the dashboard) can hold anything: what isn't a valid jitter counts as none.
    if !valid_jitter(jitter) {
        return delay;
    }
    delay.mul_f64(1.0 - jitter * rand::random::<f64>())
}

/// `initial_ms * base^retry`, at most `MAX_BACKOFF`. A row edited by hand (the dashboard) can hold anything, and a
/// steep backoff outgrows what a `Duration` holds after a few dozen attempts: what isn't a time counts as the longest.
fn backoff(initial_ms: f64, base: f64, retry: i32) -> Duration {
    let ms = initial_ms * base.powi(retry);
    if ms.is_nan() || ms < 0.0 {
        return MAX_BACKOFF;
    }
    super::duration_from_ms(ms).min(MAX_BACKOFF)
}

/// A jitter is a share of the delay: 0 to 1.
pub(crate) fn valid_jitter(jitter: f64) -> bool {
    (0.0..=1.0).contains(&jitter)
}

/// When the next job or cron is due, or the next cleanup should run. Actions of a full pool don't count: a slot
/// freeing up wakes the loop.
async fn next_wake(app: &App) -> crate::Result<Option<f64>> {
    let st = app.scheduler_state();
    let mut pools = vec![];
    for (pool, slots) in st.all_slots() {
        if slots.semaphore.available_permits() > 0 {
            pools.push(pool);
        }
    }
    let job = app
        .read(|db| async move {
            let mut first = db
                .query::<ScheduledJob>()
                .with_index(ScheduledJob::by_kind_state_run_at, |q| {
                    q.eq(ScheduledJob::kind, JobKind::Mutation).eq(ScheduledJob::state, JobState::Pending)
                })
                .first()
                .await?
                .map(|j| j.run_at);
            for pool in pools {
                let action = db
                    .query::<ScheduledJob>()
                    .with_index(ScheduledJob::by_kind_pool_state_run_at, |q| {
                        q.eq(ScheduledJob::kind, JobKind::Action)
                            .eq(ScheduledJob::pool, pool)
                            .eq(ScheduledJob::state, JobState::Pending)
                    })
                    .first()
                    .await?;
                first = [first, action.map(|j| j.run_at)].into_iter().flatten().reduce(f64::min);
            }
            Ok(first)
        })
        .await?;
    let cron = cron::next_due(app, &st.crons()).await?;
    let cleanup = match (st.options.retention, *st.last_cleanup.lock().unwrap_or_else(|e| e.into_inner())) {
        (Some(_), Some(last)) => Some(last + st.options.cleanup_interval.as_secs_f64() * 1000.0),
        _ => None,
    };
    Ok([job, cron, cleanup].into_iter().flatten().reduce(f64::min))
}

/// Did any commit in `(after, up_to]` write `_scheduled_jobs`? (True when the write log can't tell.)
fn jobs_written(app: &App, after: u64, up_to: u64) -> bool {
    let Ok(table) = app.db().catalog().table(ScheduledJob::NAME) else { return true };
    let by_id = table.by_id().id;
    match app.db().write_log().entries_between(after, up_to) {
        Some(entries) => entries.iter().any(|e| e.writes.iter().any(|(index, _)| *index == by_id)),
        None => true,
    }
}

/// The background loop started by `App::start_scheduler`.
async fn run_loop(app: App) {
    let st = app.scheduler_state();
    let mut commits = app.db().write_log().subscribe();
    let mut seen = *commits.borrow_and_update();
    loop {
        // A draining server starts nothing more (`dispatch`): this loop is done, rather than waking for jobs that
        // stay due until the next server takes them.
        if app.is_draining() {
            return;
        }
        let wait = match dispatch(&app, Cleanup::Beside).await {
            Ok(_) => match next_wake(&app).await {
                Ok(Some(at)) => {
                    // A job can be due as far ahead as its caller said (`run_at`): further than a `Duration` holds.
                    // At least a millisecond, also for one that is overdue.
                    let ms = (at - app.db().clock().now_ms()).max(0.0) + 1.0;
                    super::duration_from_ms(ms).min(MAX_SLEEP)
                }
                Ok(None) => MAX_SLEEP,
                Err(e) => {
                    tracing::error!("scheduler: {e:#}");
                    Duration::from_secs(1)
                }
            },
            Err(e) => {
                tracing::error!("scheduler: {e:#}");
                Duration::from_secs(1)
            }
        };
        let sleep = tokio::time::sleep(wait);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => break,
                _ = st.notify.notified() => break,
                changed = commits.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let latest = *commits.borrow_and_update();
                    let written = jobs_written(&app, seen, latest);
                    seen = latest;
                    if written {
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::MutationCtx;
    use crate::testing::TestApp;

    static RAN: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    /// Whose that is at the moment.
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[crate::internal_mutation]
    async fn job(ctx: &MutationCtx, label: String, cancel: Option<Id<ScheduledJob>>) -> crate::Result<()> {
        RAN.lock().unwrap().push(label.clone());
        if let Some(other) = cancel {
            ctx.scheduler.cancel(other).await?;
        }
        if label.starts_with("slow") {
            // (Those behind it queue meanwhile.)
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if label.starts_with("lose") {
            // (As SQLite does by itself when the disk is full.)
            ctx.db
                .txn()
                .with_state(|s| Ok(s.conn().execute("INSERT OR ROLLBACK INTO _meta (k) VALUES ('ts')", [])?))?;
        }
        anyhow::ensure!(!label.starts_with("fail"), "as planned");
        Ok(())
    }

    #[crate::internal_mutation]
    async fn schedule_jobs(ctx: &MutationCtx, labels: Vec<String>) -> crate::Result<Vec<Id<ScheduledJob>>> {
        let mut ids: Vec<Id<ScheduledJob>> = Vec::new();
        // (Last first, so that a job can cancel one after it.)
        for (i, label) in labels.into_iter().enumerate().rev() {
            let cancel = label.starts_with("cancel the next").then(|| *ids.last().unwrap());
            ids.push(ctx.scheduler.run_after::<job>(Duration::from_secs(i as u64), (label, cancel)).await?);
        }
        ids.reverse();
        Ok(ids)
    }

    /// A job whose commit fails has done nothing, and needn't be why it failed: it runs again.
    #[tokio::test]
    async fn jobs_run_again_when_the_commit_they_shared_fails() {
        let _one = ONE.lock().await;
        let t = TestApp::new().await.unwrap();
        let db = t.app().db();
        let labels: Vec<String> = ["a", "b", "c", "lose", "d"].map(String::from).to_vec();
        // (As above: in some round, those before it share its commit.)
        for round in 1.. {
            RAN.lock().unwrap().clear();
            let ids = t.mutation::<schedule_jobs>((labels.clone(),)).await.unwrap();
            db.pretend_commits_take(Duration::from_millis(1)).await;
            assert_eq!(t.advance_time(Duration::from_secs(60)).await.unwrap(), 5);
            db.pretend_commits_take(Duration::ZERO).await;
            for (id, label) in ids.into_iter().zip(&labels) {
                let job = t.app().read(|db| async move { db.get(id).await }).await.unwrap().unwrap();
                let expected = if label == "lose" { JobState::Failed } else { JobState::Success };
                assert_eq!(job.state, expected, "{label}: {:?}", job.error);
            }
            if RAN.lock().unwrap().iter().filter(|label| *label == "c").count() > 1 {
                break;
            }
            assert!(round < 20, "none shared its commit");
        }
    }

    /// One quick run says little: many that turn out slow don't queue all before everyone else.
    #[tokio::test(flavor = "multi_thread")]
    async fn slow_jobs_dont_keep_others_waiting_for_all_of_them() {
        let _one = ONE.lock().await;
        let t = TestApp::new().await.unwrap();
        // (Says that all of them are quick.)
        t.app().db().pretend_commits_take(Duration::ZERO).await;
        t.mutation::<job>(("quick".to_string(), None)).await.unwrap();
        RAN.lock().unwrap().clear();
        let labels = (0..40).map(|i| format!("slow {i}")).collect();
        t.mutation::<schedule_jobs>((labels,)).await.unwrap();
        let app = t.app().clone();
        let other = tokio::spawn(async move {
            while RAN.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            app.mutation::<job>(("someone else".to_string(), None)).await.unwrap();
        });
        t.advance_time(Duration::from_secs(60)).await.unwrap();
        other.await.unwrap();
        let waited = RAN.lock().unwrap().iter().position(|label| label == "someone else").unwrap();
        // (About [`FIRST_QUEUED`]. With time for a busy computer.)
        assert!(waited < 30, "it waited for {waited} of 40");
    }

    /// Where commits are slow, due jobs share them, and still run one by one in order: each sees what those before it
    /// did, and one that fails or is canceled doesn't keep the others from running.
    #[tokio::test]
    async fn due_jobs_share_slow_commits_and_keep_their_order() {
        let _one = ONE.lock().await;
        let t = TestApp::new().await.unwrap();
        let db = t.app().db();
        let mut labels: Vec<String> = (0..40).map(|i| format!("{i}")).collect();
        (labels[10], labels[20]) = ("fail".into(), "cancel the next".into());
        let mut expected = labels.clone();
        expected.remove(21);
        // (The first job of the first round runs alone: nobody knows yet how long it takes. And on a busy machine, a batch
        // is soon too old for another job: in some round it isn't.)
        for round in 1.. {
            RAN.lock().unwrap().clear();
            let ids = t.mutation::<schedule_jobs>((labels.clone(),)).await.unwrap();
            let before = db.pretend_commits_take(Duration::from_millis(1)).await;
            assert_eq!(t.advance_time(Duration::from_secs(60)).await.unwrap(), 39);
            let commits = db.pretend_commits_take(Duration::ZERO).await - before;
            assert_eq!(*RAN.lock().unwrap(), expected);
            let states = t.app().read(|db| async move {
                let mut states = Vec::new();
                for id in ids {
                    states.push(db.get(id).await?.unwrap().state);
                }
                Ok(states)
            });
            for (i, state) in states.await.unwrap().into_iter().enumerate() {
                let expected = match i {
                    10 => JobState::Failed,
                    21 => JobState::Canceled,
                    _ => JobState::Success,
                };
                assert_eq!(state, expected, "job {i}");
            }
            // (Without sharing, there are more commits than jobs.)
            if round > 2 && commits < 20 {
                break;
            }
            assert!(round < 100, "{commits} commits for 39 jobs");
        }
    }

    #[test]
    fn a_backoff_past_what_a_duration_holds_is_the_longest_one() {
        assert_eq!(backoff(1000.0, 2.0, 0), Duration::from_secs(1));
        assert_eq!(backoff(1000.0, 2.0, 3), Duration::from_secs(8));
        // 2^64 seconds and beyond: `Duration::from_secs_f64` panics there.
        assert_eq!(backoff(1000.0, 2.0, 64), MAX_BACKOFF);
        assert_eq!(backoff(1000.0, 10.0, 20), MAX_BACKOFF);
        assert_eq!(backoff(60_000.0, 60.0, 64), MAX_BACKOFF);
        assert_eq!(backoff(f64::MAX, 2.0, 64), MAX_BACKOFF, "infinite");
        assert_eq!(backoff(f64::NAN, 2.0, 1), MAX_BACKOFF);
        assert_eq!(backoff(-1.0, 2.0, 1), MAX_BACKOFF);
    }

    /// A job stored as a mutation whose function is an action now (after a redeploy) while its pool is full: the
    /// dispatcher must not wait for a slot (it holds the dispatch lock, so nothing else would run meanwhile). The job
    /// is filed as an action job and started once a slot frees up.
    #[tokio::test]
    async fn a_mutation_job_that_is_an_action_now_doesnt_block_dispatch_on_a_full_pool() {
        let t = crate::testing::TestApp::new().await.unwrap();
        let app = t.app();
        let now = app.db().clock().now_ms();
        let path = <crate::storage::sweep_orphans as crate::FunctionRef>::path();
        let job = store::NewJob::new(path, JobKind::Mutation, serde_json::json!({}), now, 1, None);
        let id = app.write(|db| async move { store::insert(&db, job, now).await }).await.unwrap();
        let slots = app.scheduler_state().slots_of(&None);
        let all = slots.semaphore.available_permits() as u32;
        let held = slots.semaphore.clone().acquire_many_owned(all).await.unwrap();

        app.init_scheduler().await.unwrap();
        // `dispatch` (what the loop runs), not `run_due_jobs`, which waits for every slot to free up on purpose.
        let ran = tokio::time::timeout(Duration::from_secs(10), dispatch(app, Cleanup::First))
            .await
            .expect("dispatch doesn't wait for a slot")
            .unwrap();
        assert_eq!(ran, 0);
        let get = || app.read(|db| async move { db.get(id).await });
        let stored = get().await.unwrap().unwrap();
        assert_eq!((stored.kind, stored.state), (JobKind::Action, JobState::Pending));

        drop(held);
        assert_eq!(app.run_due_jobs().await.unwrap(), 1, "started once a slot is free");
        app.finish_running_actions(Duration::from_secs(10)).await;
        assert_eq!(get().await.unwrap().unwrap().state, JobState::Success);
    }

    /// How often [`goes_on`] has done something, and whether it was told to stop.
    static TICKS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static TOLD: AtomicBool = AtomicBool::new(false);

    /// Goes on though it is told to stop.
    #[crate::internal_action]
    async fn goes_on(ctx: &crate::runtime::ActionCtx) -> crate::Result<()> {
        loop {
            TICKS.fetch_add(1, Ordering::SeqCst);
            TOLD.store(ctx.is_canceled(), Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// An action doesn't outlive its app's database: neither when that is closed, nor when another server may have it.
    /// Its job is left for the next one to have it, which starts it again.
    #[tokio::test]
    async fn actions_stop_when_the_database_is_closed_or_lost() {
        for lost in [false, true] {
            let t = TestApp::new().await.unwrap();
            let app = t.app();
            let now = app.db().clock().now_ms();
            let path = <goes_on as crate::FunctionRef>::path();
            let job = store::NewJob::new(path, JobKind::Action, serde_json::json!({}), now, 2, None);
            let id = app.write(|db| async move { store::insert(&db, job, now).await }).await.unwrap();
            app.init_scheduler().await.unwrap();
            TICKS.store(0, Ordering::SeqCst);
            TOLD.store(false, Ordering::SeqCst);
            assert_eq!(dispatch(app, Cleanup::First).await.unwrap(), 1);
            let until = async |what: &str, is: &dyn Fn() -> bool| {
                let all = async {
                    while !is() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::time::timeout(Duration::from_secs(10), all).await.expect(what);
            };
            until("it runs", &|| TICKS.load(Ordering::SeqCst) > 2).await;
            assert!(!TOLD.load(Ordering::SeqCst));
            match lost {
                true => app.db().gate().fail(),
                false => app.finish_running_actions(Duration::from_millis(50)).await,
            }
            until("it is told to stop", &|| TOLD.load(Ordering::SeqCst)).await;
            until("it is stopped", &|| !app.has_running_actions()).await;
            let ticks = TICKS.load(Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(TICKS.load(Ordering::SeqCst), ticks);
            let job = app.read(|db| async move { db.get(id).await }).await;
            let job = job.unwrap().unwrap();
            assert_eq!((job.state, job.attempts, &job.error), (JobState::InProgress, 1, &None));
        }
    }

    /// An app that isn't started, with `n` jobs that finished two hours ago: a cleanup moves them to the history.
    async fn app_with_old_jobs(dir: &std::path::Path, retention: Option<Duration>, n: usize) -> App {
        let scheduler = SchedulerOptions { retention, ..Default::default() };
        let options = crate::AppOptions { dev: true, fsync_commits: false, scheduler, ..Default::default() };
        let app = App::open(dir, options).await.unwrap();
        let now = app.db().clock().now_ms();
        app.write(|db| async move {
            for _ in 0..n {
                let job = store::NewJob::new(OLD.into(), JobKind::Mutation, serde_json::json!({}), now, 1, None);
                let id = store::insert(&db, job, now).await?;
                let mut job = db.get(id).await?.unwrap().value;
                job.state = JobState::Success;
                job.completed_at = Some(now - 2.0 * 3_600_000.0);
                db.replace(id, job).await?;
            }
            Ok(())
        })
        .await
        .unwrap();
        app
    }

    const OLD: &str = "old:job";

    /// How many of the old jobs are still in `_scheduled_jobs`, and how many are in the history.
    async fn left_and_moved(app: &App) -> (usize, usize) {
        let jobs = app.read(|db| async move { db.query::<ScheduledJob>().collect().await }).await.unwrap();
        let count = "SELECT COUNT(*) FROM _job_history WHERE path = ?1";
        let moved = app.logs().with_reader(move |c| Ok(c.query_row(count, [OLD], |r| r.get::<_, i64>(0))?)).await;
        (jobs.iter().filter(|job| job.path == OLD).count(), moved.unwrap() as usize)
    }

    /// Keep the writer of `aux.db` busy until the sender is dropped: a cleanup gets as far as its first batch for the
    /// history.
    async fn hold_history(app: &App) -> std::sync::mpsc::Sender<()> {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (holds, held) = tokio::sync::oneshot::channel();
        let app = app.clone();
        tokio::spawn(async move {
            let hold = move |_: &mut rusqlite::Connection| {
                let _ = holds.send(());
                let _ = released.recv();
                Ok(())
            };
            app.logs().write_with(hold).await
        });
        held.await.unwrap();
        release
    }

    #[tokio::test]
    async fn neither_the_start_nor_due_jobs_wait_for_the_cleanup() {
        const N: usize = 2 * CLEANUP_BATCH + 10;
        let dir = tempfile::tempdir().unwrap();
        let app = app_with_old_jobs(dir.path(), Some(Duration::from_secs(7 * 86_400)), N).await;
        let hold = hold_history(&app).await;
        let started = tokio::time::timeout(Duration::from_secs(30), app.start_scheduler()).await;
        started.expect("the start doesn't wait for the cleanup").unwrap();

        let now = app.db().clock().now_ms();
        let path = <crate::env::put as crate::FunctionRef>::path();
        let args = serde_json::json!({ "name": "RAN", "value": "1" });
        let job = store::NewJob::new(path, JobKind::Mutation, args, now, 1, None);
        let mut commits = app.db().write_log().subscribe();
        let id = app.write(|db| async move { store::insert(&db, job, now).await }).await.unwrap();
        let ran = async {
            while app.read(|db| async move { db.get(id).await }).await.unwrap().unwrap().state != JobState::Success {
                commits.changed().await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(30), ran).await.expect("a due job doesn't wait for the cleanup");
        assert!(app.scheduler_state().cleaning.try_lock().is_err(), "it is still under way");
        assert_eq!(left_and_moved(&app).await, (N, 0));

        drop(hold);
        // Waits for the one under way, as nothing is due.
        app.run_due_jobs().await.unwrap();
        assert_eq!(left_and_moved(&app).await, (0, N));
        app.begin_drain();
        app.scheduler_state().notify();
    }

    #[tokio::test]
    async fn a_cleanup_ends_after_its_batch_when_the_server_drains() {
        const N: usize = 3 * CLEANUP_BATCH;
        let dir = tempfile::tempdir().unwrap();
        // (Without a retention period, the first thing it writes is a batch for the history.)
        let app = app_with_old_jobs(dir.path(), None, N).await;
        // It gets as far as deleting its first batch.
        let writing = app.db().begin_write().await.unwrap();
        start_cleanup(&app, app.db().clock().now_ms());
        let first = async {
            while left_and_moved(&app).await.1 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), first).await.expect("the first batch is in the history");
        app.begin_drain();
        drop(writing);
        app.stop_tasks(Duration::from_secs(30)).await;
        let after_one = (N - CLEANUP_BATCH, CLEANUP_BATCH);
        assert_eq!(left_and_moved(&app).await, after_one, "that batch is done, and no other is begun");

        // One that is started after all does nothing.
        *app.scheduler_state().last_cleanup.lock().unwrap() = None;
        start_cleanup(&app, app.db().clock().now_ms());
        app.stop_tasks(Duration::from_secs(30)).await;
        assert_eq!(left_and_moved(&app).await, after_one);

        // The next server goes on with the rest.
        app.db().seal().await.unwrap();
        let options = app.options().clone();
        drop(app);
        let app = App::open(dir.path(), options).await.unwrap();
        app.run_due_jobs().await.unwrap();
        assert_eq!(left_and_moved(&app).await, (0, N));
    }

    #[tokio::test]
    async fn a_cleanup_asked_for_is_done_when_it_returns_also_with_another_under_way() {
        const N: usize = CLEANUP_BATCH + 10;
        let dir = tempfile::tempdir().unwrap();
        let app = app_with_old_jobs(dir.path(), Some(Duration::from_secs(7 * 86_400)), N).await;
        let hold = hold_history(&app).await;
        start_cleanup(&app, app.db().clock().now_ms());
        let asked = tokio::spawn({
            let app = app.clone();
            async move { app.cleanup_scheduled_jobs().await }
        });
        drop(hold);
        assert_eq!(asked.await.unwrap().unwrap(), 0, "the other one moved them all");
        assert_eq!(left_and_moved(&app).await, (0, N));

        let other = tempfile::tempdir().unwrap();
        let app = app_with_old_jobs(other.path(), Some(Duration::from_secs(7 * 86_400)), N).await;
        assert_eq!(app.cleanup_scheduled_jobs().await.unwrap(), N);
        assert_eq!(app.cleanup_scheduled_jobs().await.unwrap(), 0);
        assert_eq!(left_and_moved(&app).await, (0, N));
    }
}
