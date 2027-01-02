//! Several apps in one process, each with its own database (as one per customer would be): what that does for writes,
//! and what an app costs that nobody uses.
//!
//! ```sh
//! scripts/bench.sh bench_apps
//! ```

use std::time::{Duration, Instant};

use rxferrix::testing::TestApp;
use rxferrix::{AppOptions, FunctionRef, Identity};
use serde_json::json;

use crate::bench::{env, fns, percentile};

fn cpu() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap().split_whitespace().collect();
    (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
}

/// Resident memory in KiB, threads and open files of this process.
fn footprint() -> (f64, f64, f64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let field = |name: &str| -> f64 {
        let line = status.lines().find(|l| l.starts_with(name)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    };
    (field("RssAnon:"), field("Threads:"), std::fs::read_dir("/proc/self/fd").unwrap().count() as f64)
}

fn list(name: &str, default: &str) -> Vec<u64> {
    std::env::var(name).unwrap_or_else(|_| default.into()).split(',').map(|n| n.parse().unwrap()).collect()
}

/// `BENCH_WRITERS` (1024) tasks insert without a pause for `BENCH_SECS` (3), spread over `BENCH_APPS` (1,2,4,8,16) apps.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_apps_writes() {
    let (writers, secs) = (env("BENCH_WRITERS", 1024), env("BENCH_SECS", 3));
    for apps in list("BENCH_APPS", "1,2,4,8,16") {
        let mut open = Vec::new();
        for _ in 0..apps {
            open.push(TestApp::with_options(AppOptions::default()).await.unwrap());
        }
        let (started, cpu_before) = (Instant::now(), cpu());
        let stop = started + Duration::from_secs(secs);
        let tasks: Vec<_> = (0..writers)
            .map(|w| {
                let app = open[(w % apps) as usize].app().clone();
                tokio::spawn(async move {
                    let mut took = Vec::new();
                    while Instant::now() < stop {
                        let at = Instant::now();
                        let args = json!({ "group": w % 10 });
                        app.run_mutation(&fns::bench_insert::path(), args, &Identity::default()).await.unwrap();
                        took.push(at.elapsed());
                    }
                    took
                })
            })
            .collect();
        let mut took: Vec<Duration> =
            futures::future::join_all(tasks).await.into_iter().flat_map(|t| t.unwrap()).collect();
        let secs = started.elapsed().as_secs_f64();
        took.sort();
        println!(
            "-- {apps:>3} apps, {writers} writers: {:.0} commits/s, {:.1} cores, p50 {:.1?} p99 {:.1?}",
            took.len() as f64 / secs,
            (cpu() - cpu_before) / secs,
            percentile(&took, 0.5),
            percentile(&took, 0.99),
        );
    }
}

/// `BENCH_APPS` (100) apps as `serve` runs them: how long they take to open, and what each holds, unused and after a
/// mutation and a query.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_apps_idle() {
    let n = env("BENCH_APPS", 100);
    // What the first one sets up for all.
    let warm = TestApp::with_options(AppOptions::default()).await.unwrap();
    use_once(&warm).await;
    let before = footprint();
    let each = |what: &str| {
        let now = footprint();
        let per = |now: f64, before: f64| (now - before) / n as f64;
        println!(
            "   {what}: each {:.0} KiB, {:.1} threads, {:.1} open files",
            per(now.0, before.0),
            per(now.1, before.1),
            per(now.2, before.2)
        );
    };
    let started = Instant::now();
    let mut apps = Vec::new();
    for _ in 0..n {
        apps.push(TestApp::with_options(AppOptions::default()).await.unwrap());
    }
    println!("-- {n} apps, new: opened in {:.1?} each", started.elapsed() / n as u32);
    each("unused");
    for t in &apps {
        t.start_scheduler().await.unwrap();
    }
    for t in &apps {
        use_once(t).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    each("used once, with the scheduler");
    let (started, cpu_before) = (Instant::now(), cpu());
    tokio::time::sleep(Duration::from_secs(5)).await;
    println!("   doing nothing: {:.4} cores each", (cpu() - cpu_before) / started.elapsed().as_secs_f64() / n as f64);
}

async fn use_once(t: &TestApp) {
    t.app().run_mutation(&fns::bench_insert::path(), json!({ "group": 1 }), &Identity::default()).await.unwrap();
    let args = json!({ "group": 1, "salt": 0 });
    t.app().run_query(&fns::bench_group::path(), args, &Identity::default()).await.result.unwrap();
}

/// An app opened again: what the first request to a customer whose app was closed waits for.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_apps_reopen() {
    let mut t = TestApp::with_options(AppOptions::default()).await.unwrap();
    use_once(&t).await;
    let mut took = Vec::new();
    for _ in 0..50 {
        let started = Instant::now();
        t = t.restart().await.unwrap();
        took.push(started.elapsed());
    }
    took.sort();
    println!("-- closed and opened again: p50 {:.1?} p99 {:.1?}", percentile(&took, 0.5), percentile(&took, 0.99));
}
