//! Execution traces in the execution log: nested `ctx.run_*` calls linked to their caller by span ids and recorded as
//! steps of its trace, `log::step` timings, a mutation's writer wait and commit, and what plain executions store (no
//! ids, no steps).

use std::time::Duration;

use rxferrix::exec_log::{ExecTrace, LogEntry, LogFilter, LogOutcome, StepKind};
use rxferrix::testing::TestApp;
use rxferrix::{FunctionKind, FunctionRef};

mod fns {
    use std::time::Duration;

    use rxferrix::log;
    use rxferrix::prelude::*;
    use rxferrix::scheduler::{ScheduledJob, WorkResult};

    use crate::common::items::Item;

    #[query]
    pub async fn trace_count(ctx: &QueryCtx) -> Result<u64> {
        ctx.db.query::<Item>().count().await
    }

    #[mutation]
    pub async fn trace_insert(ctx: &MutationCtx, name: String) -> Result<Id<Item>> {
        ctx.db.insert(Item { group: 7, score: 1, name }).await
    }

    #[mutation]
    pub async fn trace_fail(_ctx: &MutationCtx) -> Result<()> {
        Err(UserError::new("nope", "refused").into())
    }

    /// A query, a timed step, a mutation, a failing mutation and a nested action (which runs a query of its own).
    #[action]
    pub async fn trace_checkout(ctx: &ActionCtx) -> Result<u64> {
        let before = ctx.run_query::<trace_count>(()).await?;
        log::step("charge card", tokio::time::sleep(Duration::from_millis(20))).await;
        ctx.run_mutation::<trace_insert>(("paid".to_string(),)).await?;
        let _ = ctx.run_mutation::<trace_fail>(()).await;
        ctx.run_action::<trace_inner>(()).await?;
        Ok(before)
    }

    #[action]
    pub async fn trace_inner(ctx: &ActionCtx) -> Result<u64> {
        ctx.run_query::<trace_count>(()).await
    }

    pub static FLAKY: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

    /// Fails its first run.
    #[internal_action]
    pub async fn trace_flaky(_ctx: &ActionCtx) -> Result<u32> {
        let run = FLAKY.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if run == 1 {
            return Err(anyhow::anyhow!("first run fails"));
        }
        Ok(run)
    }

    #[internal_mutation]
    pub async fn trace_done(
        ctx: &MutationCtx,
        work_id: Id<ScheduledJob>,
        context: String,
        result: WorkResult,
    ) -> Result<()> {
        let _ = (work_id, context, result);
        ctx.db.insert(Item { group: 8, score: 1, name: "done".into() }).await.map(drop)
    }

    /// Schedules the flaky action with a retry and an `onComplete`.
    #[mutation]
    pub async fn trace_schedule(ctx: &MutationCtx) -> Result<Id<ScheduledJob>> {
        ctx.scheduler.with_retries(1).on_complete::<trace_done>("ctx").enqueue::<trace_flaky>(()).await
    }

    #[action]
    pub async fn trace_schedule_from_action(ctx: &ActionCtx) -> Result<Id<ScheduledJob>> {
        ctx.scheduler.run_after::<trace_insert>(Duration::ZERO, ("from an action".to_string(),)).await
    }

    #[query]
    pub async fn trace_jobs(ctx: &QueryCtx) -> Result<Vec<Doc<ScheduledJob>>> {
        ctx.db.query::<ScheduledJob>().collect().await
    }

    #[action]
    pub async fn trace_many_steps(_ctx: &ActionCtx, n: u32) -> Result<()> {
        for i in 0..n {
            log::step(format!("step {i} {}", "x".repeat(300)), async {}).await;
        }
        Ok(())
    }
}

async fn entries(t: &TestApp, filter: LogFilter) -> Vec<LogEntry> {
    t.app().logs().flush().await.unwrap();
    t.app().logs().query(filter).await.unwrap()
}

fn only(entries: &[LogEntry], path: impl AsRef<str>) -> Vec<LogEntry> {
    let path = path.as_ref();
    entries.iter().filter(|e| e.path == path).cloned().collect()
}

#[tokio::test]
async fn nested_calls_are_linked_to_their_caller() {
    let t = TestApp::new().await.unwrap();
    t.action::<fns::trace_checkout>(()).await.unwrap();
    let all = entries(&t, LogFilter::default()).await;

    let root = only(&all, fns::trace_checkout::path()).pop().expect("the action is logged");
    let span = root.trace.span_id.expect("a top-level execution with nested calls gets a span id");
    assert_eq!(root.trace.trace_id, Some(span), "a trace is named after its top-level execution");
    assert_eq!(root.trace.parent_id, None);

    // Every nested execution points at its caller and carries the trace id.
    let query = only(&all, fns::trace_count::path());
    assert_eq!(query.len(), 2, "the action's query and the nested action's: {query:?}");
    let insert = only(&all, fns::trace_insert::path()).pop().unwrap();
    let fail = only(&all, fns::trace_fail::path()).pop().unwrap();
    let inner = only(&all, fns::trace_inner::path()).pop().unwrap();
    for e in [&insert, &fail, &inner] {
        assert_eq!((e.trace.parent_id, e.trace.trace_id), (Some(span), Some(span)), "{e:?}");
        assert!(e.trace.span_id.is_some_and(|s| s != span));
    }
    let inner_span = inner.trace.span_id.unwrap();
    let parents: Vec<_> = query.iter().map(|q| q.trace.parent_id.unwrap()).collect();
    assert!(parents.contains(&span) && parents.contains(&inner_span), "{parents:?} {span} {inner_span}");
    assert!(query.iter().all(|q| q.trace.trace_id == Some(span)), "a grandchild keeps the trace id");

    // The caller's steps: its nested calls and its timed step, in the order they ended, each within the call.
    let kinds: Vec<_> = root.trace.steps.iter().map(|s| (s.kind, s.name.clone())).collect();
    assert_eq!(
        kinds,
        vec![
            (StepKind::Query, fns::trace_count::path()),
            (StepKind::Step, "charge card".to_string()),
            (StepKind::Mutation, fns::trace_insert::path()),
            (StepKind::Mutation, fns::trace_fail::path()),
            (StepKind::Action, fns::trace_inner::path()),
        ]
    );
    let charge = &root.trace.steps[1];
    assert!(charge.duration_us >= 20_000 && charge.span_id.is_none(), "{charge:?}");
    let step_of_insert = &root.trace.steps[2];
    assert_eq!(step_of_insert.span_id, insert.trace.span_id);
    assert_eq!(step_of_insert.outcome, Some(LogOutcome::Success));
    assert_eq!(root.trace.steps[3].outcome, Some(LogOutcome::UserError));
    assert!(step_of_insert.wait_us.is_some() && step_of_insert.commit_us.is_some(), "{step_of_insert:?}");
    let mut end = 0;
    for s in &root.trace.steps {
        assert!(s.start_us >= end || s.kind == StepKind::Step, "steps are sequential here: {:?}", root.trace.steps);
        end = s.start_us + s.duration_us;
        assert!(end <= root.duration_us, "{s:?} ends after the action ({}µs)", root.duration_us);
    }
    // The nested action's own query is a step of the nested action, not of the top-level one.
    assert_eq!(inner.trace.steps.len(), 1);
    // An action's database time is its nested calls': it has none of its own.
    assert_eq!((root.trace.db_us, inner.trace.db_us), (None, None));
    assert!(insert.trace.db_us.is_some() && query.iter().all(|q| q.trace.db_us.is_some()));

    // `Logs::trace` reads the whole trace; `topLevel` leaves the nested executions out.
    t.app().logs().flush().await.unwrap();
    let whole = t.app().logs().trace(span, None).await.unwrap();
    assert_eq!(whole.len(), 6, "{whole:?}");
    assert!(whole.windows(2).all(|w| w[0].id < w[1].id), "oldest first");
    let top = entries(&t, LogFilter { top_level: true, ..Default::default() }).await;
    assert!(top.iter().all(|e| e.trace.parent_id.is_none()));
    assert!(top.iter().any(|e| e.id == root.id));
    assert!(LogFilter { top_level: true, ..Default::default() }.matches(&root));
    assert!(!LogFilter { top_level: true, ..Default::default() }.matches(&insert));
}

#[tokio::test]
async fn plain_executions_store_no_trace() {
    let t = TestApp::new().await.unwrap();
    t.query::<fns::trace_count>(()).await.unwrap();
    t.mutation::<fns::trace_insert>(("a".to_string(),)).await.unwrap();
    let all = entries(&t, LogFilter::default()).await;
    let query = only(&all, fns::trace_count::path()).pop().unwrap();
    // No ids, no steps for a plain query: only its database time, part of its duration.
    let db = query.trace.db_us.expect("a query that read reports its database time");
    assert!(db <= query.duration_us, "{:?} {}", query.trace, query.duration_us);
    assert_eq!(ExecTrace { db_us: None, ..query.trace.clone() }, ExecTrace::default());
    let insert = only(&all, fns::trace_insert::path()).pop().unwrap();
    let trace = &insert.trace;
    assert_eq!((trace.span_id, trace.parent_id, trace.trace_id), (None, None, None));
    assert!(trace.steps.is_empty());
    // A mutation always reports its writer wait and its commit; the commit is part of its duration.
    assert!(trace.wait_us.is_some());
    assert!(trace.commit_us.is_some_and(|c| c <= insert.duration_us), "{trace:?} {}", insert.duration_us);
    assert!(trace.db_us.is_some_and(|d| d + trace.commit_us.unwrap() <= insert.duration_us), "{trace:?}");
    assert_eq!(insert.kind, FunctionKind::Mutation);
}

/// A mutation that waits for the writer reports the wait, which is not part of its duration.
#[tokio::test]
async fn writer_wait_is_reported() {
    let t = TestApp::new().await.unwrap();
    let txn = t.app().db().begin_write().await.unwrap();
    let app = t.app().clone();
    let waiting = tokio::spawn(async move {
        app.mutation::<fns::trace_insert>(("late".to_string(),)).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(txn);
    waiting.await.unwrap();
    let insert = only(&entries(&t, LogFilter::default()).await, fns::trace_insert::path()).pop().unwrap();
    let wait = insert.trace.wait_us.unwrap();
    assert!(wait >= 250_000, "{:?}", insert.trace);
    assert!(insert.duration_us < wait, "the wait is not in the duration: {}", insert.duration_us);
}

#[tokio::test]
async fn steps_are_capped() {
    let t = TestApp::new().await.unwrap();
    t.action::<fns::trace_many_steps>((100u32,)).await.unwrap();
    let e = only(&entries(&t, LogFilter::default()).await, fns::trace_many_steps::path()).pop().unwrap();
    assert_eq!(e.trace.steps.len(), rxferrix::log::MAX_STEPS);
    assert_eq!(e.trace.steps_dropped, 100 - rxferrix::log::MAX_STEPS as u32);
    let name = &e.trace.steps[0].name;
    assert!(name.len() <= rxferrix::log::MAX_STEP_NAME_BYTES + '…'.len_utf8() && name.ends_with('…'), "{name}");
    // No nested call: no span id, although it has steps.
    assert_eq!(e.trace.span_id, None);
}

/// A job is linked to the execution that scheduled it, and each of its runs (attempts) to the job: top-level
/// executions with their own traces, the job's id in their entries. Its `onComplete` is linked to its last run.
#[tokio::test]
async fn jobs_are_linked_to_what_scheduled_them() {
    let t = TestApp::new().await.unwrap();
    let id = t.mutation::<fns::trace_schedule>(()).await.unwrap();
    t.run_due_jobs().await.unwrap();
    t.advance_time(Duration::from_secs(3600)).await.unwrap();
    let jobs = t.query::<fns::trace_jobs>(()).await.unwrap();
    let job = jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(job.attempts, 2, "{job:?}");
    let all = entries(&t, LogFilter::default()).await;

    let scheduling = only(&all, fns::trace_schedule::path()).pop().unwrap();
    let origin = job.origin_span.expect("scheduled by a function");
    assert_eq!((Some(origin.span_id), Some(origin.trace_id)), (scheduling.trace.span_id, scheduling.trace.trace_id));

    let runs = entries(&t, LogFilter { job_id: Some(id.to_string()), ..Default::default() }).await;
    assert_eq!(runs.len(), 2, "one entry per attempt: {runs:?}");
    assert!(runs.iter().all(|r| r.path == fns::trace_flaky::path() && r.identity.as_deref() == Some("scheduler")));
    assert_eq!(
        runs.iter().map(|r| r.outcome).collect::<Vec<_>>(),
        vec![LogOutcome::Success, LogOutcome::ServerError],
        "newest first"
    );
    for r in &runs {
        let span = r.trace.span_id.expect("a job's run has a span id");
        assert_eq!((r.trace.parent_id, r.trace.trace_id), (None, Some(span)), "a top-level execution: {:?}", r.trace);
        assert_ne!(Some(span), scheduling.trace.span_id);
    }
    assert_ne!(runs[0].trace.span_id, runs[1].trace.span_id);

    let on_complete = jobs.iter().find(|j| j.origin.as_deref() == Some(&format!("onComplete:{id}"))).unwrap();
    let last_run = runs[0].trace.span_id.unwrap();
    assert_eq!(on_complete.origin_span.map(|o| o.span_id), Some(last_run), "linked to the run that ended the job");
    let done = entries(&t, LogFilter { job_id: Some(on_complete.id.to_string()), ..Default::default() }).await;
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].path, fns::trace_done::path());
    // Only the job's own function takes the run: the bookkeeping around it logs nothing with the job's id.
    assert!(all.iter().filter(|e| e.trace.job_id.is_some()).all(|e| e.path != "_system/scheduler:schedule"));
}

/// From an action, the job is linked to the action, not to the system mutation that inserts it.
#[tokio::test]
async fn a_job_scheduled_by_an_action_is_linked_to_it() {
    let t = TestApp::new().await.unwrap();
    let id = t.action::<fns::trace_schedule_from_action>(()).await.unwrap();
    let jobs = t.query::<fns::trace_jobs>(()).await.unwrap();
    let job = jobs.iter().find(|j| j.id == id).unwrap();
    let action = only(&entries(&t, LogFilter::default()).await, fns::trace_schedule_from_action::path()).pop().unwrap();
    assert_eq!(job.origin_span.map(|o| o.span_id), action.trace.span_id);
    assert!(action.trace.span_id.is_some());
}
