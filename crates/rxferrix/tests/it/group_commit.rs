//! Group commit (`rxferrix::db`, module docs): concurrent mutations share SQLite transactions, each in its own savepoint.
//! What must still hold per mutation: its own ts (consecutive across successes), all-or-nothing writes when it fails
//! or its caller goes away, its result only once committed, idempotency under concurrent duplicates, and a mutation
//! known to be slow not holding back the ones batched before it.

use std::time::{Duration, Instant};

use rxferrix::testing::TestApp;
use rxferrix::{FunctionRef, IdempotencyKey, Identity};
use serde_json::json;

pub mod fns {
    use rxferrix::prelude::*;

    use crate::common::items::Item;

    /// Two documents named `marker`, then fails if `fail`: either both stay or neither does.
    #[mutation]
    pub async fn gc_pair(ctx: &MutationCtx, marker: String, fail: bool) -> Result<()> {
        ctx.db.insert(Item { group: 7, score: 1, name: marker.clone() }).await?;
        tokio::task::yield_now().await;
        ctx.db.insert(Item { group: 7, score: 2, name: marker }).await?;
        if fail {
            return Err(UserError::new("planned", "failed on purpose").into());
        }
        Ok(())
    }

    #[query]
    pub async fn gc_count(ctx: &QueryCtx, marker: String) -> Result<usize> {
        Ok(ctx.db.query::<Item>().with_index(Item::by_name, |q| q.eq(Item::name, marker)).collect().await?.len())
    }

    /// The markers of the `gc_quick` runs that have started (they hold the writer from then on).
    pub static QUICK_STARTED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    /// Blocks for `us` microseconds inside the transaction (precise, unlike a timer), then inserts.
    #[mutation]
    pub async fn gc_quick(ctx: &MutationCtx, marker: String, us: u64) -> Result<()> {
        QUICK_STARTED.lock().unwrap().push(marker.clone());
        std::thread::sleep(std::time::Duration::from_micros(us));
        ctx.db.insert(Item { group: 8, score: 0, name: marker }).await.map(drop)
    }

    /// Same as `gc_quick`, under another path (so its duration is tracked separately).
    #[mutation]
    pub async fn gc_slow(ctx: &MutationCtx, marker: String, ms: u64) -> Result<()> {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        ctx.db.insert(Item { group: 8, score: 0, name: marker }).await.map(drop)
    }
}

async fn count(t: &TestApp, marker: &str) -> u64 {
    let run = t.app().run_query(&fns::gc_count::path(), json!({ "marker": marker }), &Identity::default()).await;
    run.result.unwrap().as_u64().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_mutations_get_consecutive_ts_and_failures_leave_nothing() {
    let t = TestApp::new().await.unwrap();
    let base = t.app().db().snapshot().await.unwrap().ts;
    let tasks: Vec<_> = (0..300)
        .map(|i| {
            let app = t.app().clone();
            tokio::spawn(async move {
                let args = json!({ "marker": format!("m{i}"), "fail": i % 3 == 0 });
                let run = app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), None).await;
                (i, run.result.map(|(_, ts)| ts))
            })
        })
        .collect();
    let mut ts = Vec::new();
    for task in tasks {
        let (i, result) = task.await.unwrap();
        match result {
            Ok(commit_ts) => {
                assert_ne!(i % 3, 0, "m{i} should have failed");
                ts.push(commit_ts);
            }
            Err(e) => {
                assert_eq!(i % 3, 0, "m{i} failed: {e:#}");
                assert!(format!("{e:#}").contains("failed on purpose"), "{e:#}");
            }
        }
    }
    ts.sort();
    let expected: Vec<u64> = (base + 1..=base + 200).collect();
    assert_eq!(ts, expected, "one ts per successful mutation, none for failed ones");
    assert_eq!(t.app().db().snapshot().await.unwrap().ts, base + 200);
    for i in 0..300 {
        assert_eq!(count(&t, &format!("m{i}")).await, if i % 3 == 0 { 0 } else { 2 }, "m{i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_mutations_are_all_or_nothing_and_never_wedge_the_writer() {
    let t = TestApp::new().await.unwrap();
    let mut tasks = Vec::new();
    for i in 0..400u64 {
        let app = t.app().clone();
        let task = tokio::spawn(async move {
            let args = json!({ "marker": format!("c{i}"), "fail": false });
            app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), None).await.result.map(drop)
        });
        // Every other one is cancelled after a few microseconds: waiting for the lock, mid-transaction, or waiting for
        // its batch to commit.
        if i % 2 == 0 {
            let abort = task.abort_handle();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_micros(i * 7 % 300)).await;
                abort.abort();
            });
        }
        tasks.push((i, task));
    }
    for (i, task) in tasks {
        match task.await {
            Ok(result) => {
                result.unwrap();
                assert_eq!(count(&t, &format!("c{i}")).await, 2, "c{i} completed");
            }
            Err(e) => {
                assert!(e.is_cancelled());
                let n = count(&t, &format!("c{i}")).await;
                assert!(n == 0 || n == 2, "c{i} was cancelled and left {n} documents");
            }
        }
    }
    // The writer is free: a new mutation commits promptly.
    let args = json!({ "marker": "after", "fail": false });
    let run = tokio::time::timeout(
        Duration::from_secs(10),
        t.app().execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), None),
    )
    .await
    .expect("the writer is not wedged");
    run.result.unwrap();
    assert_eq!(count(&t, "after").await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicates_run_once() {
    let t = TestApp::new().await.unwrap();
    let mut tasks = Vec::new();
    for i in 0..50u64 {
        for _ in 0..2 {
            let app = t.app().clone();
            tasks.push(tokio::spawn(async move {
                let key = IdempotencyKey { session_id: "dup".into(), request_id: i };
                let args = json!({ "marker": format!("d{i}"), "fail": false });
                app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), Some(&key))
                    .await
                    .result
                    .map(|(v, _)| v)
            }));
        }
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    for i in 0..50 {
        assert_eq!(count(&t, &format!("d{i}")).await, 2, "d{i} ran exactly once");
    }
}

/// A failed mutation's error is recorded too: its duplicate gets it without running, whether it shares the batch
/// with the original or comes later, and the successes batched with the failures keep their own responses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicates_of_failures_get_the_same_error() {
    let t = TestApp::new().await.unwrap();
    let fails = |i: u64| i.is_multiple_of(2);
    let run = |i: u64| {
        let app = t.app().clone();
        async move {
            let key = IdempotencyKey { session_id: "dup-fail".into(), request_id: i };
            let args = json!({ "marker": format!("f{i}"), "fail": fails(i) });
            app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), Some(&key)).await.result
        }
    };
    let tasks: Vec<_> = (0..40u64).flat_map(|i| [i, i]).map(|i| (i, tokio::spawn(run(i)))).collect();
    let mut ts = std::collections::HashMap::new();
    for (i, task) in tasks {
        match task.await.unwrap() {
            Ok((_, at)) => {
                assert!(!fails(i), "f{i} should have failed");
                assert_eq!(*ts.entry(i).or_insert(at), at, "both copies of f{i} report the same commit");
            }
            Err(e) => assert!(fails(i) && format!("{e:#}").contains("failed on purpose"), "f{i}: {e:#}"),
        }
    }
    for i in 0..40 {
        assert_eq!(count(&t, &format!("f{i}")).await, if fails(i) { 0 } else { 2 }, "f{i}");
    }
    // Later copies: answered from the record (a second run of a success would leave four documents).
    for i in [0, 1] {
        assert_eq!(run(i).await.is_ok(), i == 1);
        assert_eq!(count(&t, &format!("f{i}")).await, i * 2);
    }
}

/// The recorded responses are loaded when the database opens: a mutation resent after a restart is answered from its
/// record, with the same commit ts, and a new request of the same session runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicates_are_recognized_after_a_restart() {
    let mut t = TestApp::new().await.unwrap();
    let call = |t: &TestApp, request_id: u64, marker: &str, fail: bool| {
        let (app, args) = (t.app().clone(), json!({ "marker": marker, "fail": fail }));
        async move {
            let key = IdempotencyKey { session_id: "restarted".into(), request_id };
            app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), Some(&key)).await.result
        }
    };
    let (_, first) = call(&t, 1, "r1", false).await.unwrap();
    call(&t, 2, "r2", true).await.unwrap_err();
    for round in 0..2 {
        t = t.restart().await.unwrap();
        let (_, again) = call(&t, 1, "r1", false).await.unwrap();
        assert_eq!(again, first, "round {round}");
        let failed = call(&t, 2, "r2", false).await.unwrap_err();
        assert!(
            format!("{failed:#}").contains("failed on purpose"),
            "the recorded error, not a second run: {failed:#}"
        );
        assert_eq!((count(&t, "r1").await, count(&t, "r2").await), (2, 0));
    }
    call(&t, 3, "r3", false).await.unwrap();
    assert_eq!(count(&t, "r3").await, 2);
}

/// After a takeover to a version that renamed (or removed) a mutation, a client resends one the old version ran, under
/// its old path: it gets the recorded response (guarantee 7), not `function_not_found`. A new request under that path,
/// or the same one from another identity, still finds no function.
#[tokio::test]
async fn a_resent_mutation_whose_function_is_gone_gets_its_recorded_response() {
    let t = TestApp::new().await.unwrap();
    let call = |path: String, request_id: u64, identity: Identity| {
        let app = t.app().clone();
        async move {
            let key = IdempotencyKey { session_id: "renamed".into(), request_id };
            let args = json!({ "marker": "renamed", "fail": false });
            app.execute_mutation(&path, args, &identity, Some(&key)).await.result
        }
    };
    let (_, first) = call(fns::gc_pair::path(), 1, Identity::default()).await.unwrap();
    let gone = "group_commit/old_fns:gc_pair".to_string();
    let (_, again) = call(gone.clone(), 1, Identity::default()).await.unwrap();
    assert_eq!(again, first, "the recorded commit ts");
    assert_eq!(count(&t, "renamed").await, 2, "not run again");
    for (request_id, identity) in
        [(2, Identity::default()), (1, Identity { user_id: Some("someone-else".into()), ..Default::default() })]
    {
        let err = call(gone.clone(), request_id, identity).await.unwrap_err();
        assert!(format!("{err:#}").contains("Could not find public function"), "{err:#}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_mutation_commits_the_batch_before_it_runs() {
    let t = TestApp::new().await.unwrap();
    let call = |path: String, args: serde_json::Value| {
        let app = t.app().clone();
        async move { app.execute_mutation(&path, args, &Identity::default(), None).await.result.map(drop) }
    };
    // Teach the writer that gc_slow is slow.
    call(fns::gc_slow::path(), json!({ "marker": "train", "ms": 60 })).await.unwrap();

    // A quick mutation (0.8 ms, well inside a young batch) takes the lock; the slow one queues behind it. Without the
    // slow-write rule, the slow one would continue the quick one's batch, and the quick one's caller would wait for it.
    let quick = tokio::spawn({
        let run = call(fns::gc_quick::path(), json!({ "marker": "quick", "us": 800 }));
        async move {
            let started = Instant::now();
            run.await.unwrap();
            started.elapsed()
        }
    });
    // Only once the quick one runs (holds the writer): on a loaded runner a fixed pause wasn't always enough, and a
    // slow mutation that took the lock first made the quick one wait for it rightly.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fns::QUICK_STARTED.lock().unwrap().iter().any(|m| m == "quick") {
        assert!(!quick.is_finished(), "the quick mutation ended without running");
        assert!(Instant::now() < deadline, "the quick mutation didn't start within 5 s");
        tokio::time::sleep(Duration::from_micros(50)).await;
    }
    let slow = tokio::spawn(call(fns::gc_slow::path(), json!({ "marker": "slow", "ms": 150 })));
    let quick_took = quick.await.unwrap();
    slow.await.unwrap().unwrap();
    assert!(quick_took < Duration::from_millis(100), "the quick mutation waited {quick_took:?} for the slow one");
    assert_eq!(count(&t, "quick").await, 1);
    assert_eq!(count(&t, "slow").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiter_that_gives_up_is_not_handed_the_batch() {
    let t = TestApp::new().await.unwrap();
    let call = |marker: &str, us: u64| {
        let app = t.app().clone();
        let args = json!({ "marker": marker, "us": us });
        async move { app.execute_mutation(&fns::gc_quick::path(), args, &Identity::default(), None).await.result.map(drop) }
    };
    // `holder` holds the writer for 1.4 ms (its batch is still young when it finishes); `quitter` queues for it and is
    // cancelled meanwhile. When `holder` finishes, nobody is waiting: it must commit its batch itself rather than
    // leave it for a waiter that is gone. (The test task blocks its thread to time this finer than timers can.)
    let holder = tokio::spawn(call("holder", 1_400));
    std::thread::sleep(Duration::from_micros(200));
    let quitter = tokio::spawn(call("quitter", 0));
    std::thread::sleep(Duration::from_micros(300));
    quitter.abort();
    // On a loaded machine the quitter can get the writer before the abort: it may finish, or be cancelled while it waits
    // for the batch its writes already joined (which commits them anyway). Then this round didn't set the scenario up,
    // but the holder must still finish.
    if let Err(e) = quitter.await {
        assert!(e.is_cancelled());
    }
    tokio::time::timeout(Duration::from_secs(10), holder)
        .await
        .expect("the holder's batch was left for a cancelled waiter")
        .unwrap()
        .unwrap();
    assert_eq!(count(&t, "holder").await, 1);
    assert!(count(&t, "quitter").await <= 1, "the quitter ran at most once");
}

/// Checkpoints run off the commit path (`rxferrix::db::checkpoint`), but the WAL must still start over regularly: under
/// constant writes from many tasks it stays bounded (unbounded, it grew by hundreds of MB per second).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_wal_stays_bounded_under_constant_writes() {
    let t = TestApp::new().await.unwrap();
    let stop = Instant::now() + Duration::from_secs(3);
    let tasks: Vec<_> = (0..16)
        .map(|w| {
            let app = t.app().clone();
            tokio::spawn(async move {
                let mut n = 0u64;
                while Instant::now() < stop {
                    let args = json!({ "marker": format!("w{w}"), "fail": false });
                    app.execute_mutation(&fns::gc_pair::path(), args, &Identity::default(), None).await.result.unwrap();
                    n += 1;
                }
                n
            })
        })
        .collect();
    let mut largest = 0;
    while Instant::now() < stop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        largest = largest.max(std::fs::metadata(t.dir().join("data.db-wal")).map_or(0, |m| m.len()));
    }
    let mut commits = 0;
    for task in tasks {
        commits += task.await.unwrap();
    }
    // The writer finishes a checkpoint past 16000 pages (64 MiB), and the WAL restarts; writes landing meanwhile add a
    // little. Unbounded, it passed 250 MiB within these 3 seconds.
    assert!(largest <= 160 << 20, "the WAL reached {} MiB over {commits} commits", largest >> 20);
    assert!(commits > 1000, "only {commits} commits: the test didn't load the writer");
}
