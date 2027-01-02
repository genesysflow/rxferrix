//! What a database per org costs (`rxferrix::orgs`): a request through an org against one to the main app, the first
//! request to a closed org, and many orgs that are hardly used.
//!
//! ```sh
//! TMPDIR=~/some/real/disk scripts/bench.sh bench_orgs
//! ```

use std::time::{Duration, Instant};

use futures::StreamExt;
use rxferrix::auth::AuthConfig;
use rxferrix::runtime::AppOptions;
use rxferrix::testing::TestApp;
use rxferrix::{FunctionRef, OrgsConfig};
use serde_json::json;

use crate::authkit::{Http, token};
use crate::bench::{env, percentile};
use crate::orgs::app;

fn cpu() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap().split_whitespace().collect();
    (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
}

/// Resident memory in MiB, threads and open files.
fn footprint() -> String {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let field = |name: &str| -> u64 {
        let line = status.lines().find(|l| l.starts_with(name)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    };
    let files = std::fs::read_dir("/proc/self/fd").unwrap().count();
    format!("{} MiB, {} threads, {files} open files", field("RssAnon:") / 1024, field("Threads:"))
}

fn dir_size(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir).unwrap().flatten().fold(0, |sum, entry| match entry.metadata() {
        Ok(m) if m.is_dir() => sum + dir_size(&entry.path()),
        Ok(m) => sum + m.len(),
        Err(_) => sum,
    })
}

async fn start(orgs: OrgsConfig) -> (TestApp, Http, String) {
    let auth = AuthConfig::password().rate_limits(None);
    let t = TestApp::with_options(AppOptions { auth, orgs: Some(orgs), ..Default::default() }).await.unwrap();
    t.start_scheduler().await.unwrap();
    let http = Http::new(t.serve().await.unwrap());
    let ann = token(&http.sign_up("ann@example.com", "a long enough password").await, "accessToken");
    (t, http, ann)
}

async fn all_closed(t: &TestApp) {
    while t.app().org_stats().open > 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn print(what: &str, mut took: Vec<Duration>) {
    took.sort();
    println!("   {what:<44} p50 {:>8.1?}  p99 {:>8.1?}", percentile(&took, 0.5), percentile(&took, 0.99));
}

/// One request after the other over one connection.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_orgs_requests() {
    let (t, http, ann) = start(OrgsConfig::new::<app::can_open>().idle(Duration::from_millis(100))).await;
    let n = env("BENCH_ORGS", 200);
    let path = |name: &str, kind: &str| format!("/api/orgs/{name}/api/{kind}");
    let names: Vec<String> = (0..n).map(|n| format!("org{n}")).collect();
    for name in &names {
        http.ok("mutation", &app::create::path(), json!({ "org": name }), &ann).await;
    }
    let first = async |what: &str| {
        let mut took = Vec::new();
        for name in &names {
            let started = Instant::now();
            let call = json!({ "path": app::notes::path(), "args": {} });
            assert_eq!(http.post(&path(name, "query"), Some(&ann), call).await.0, 200);
            took.push(started.elapsed());
        }
        print(what, took);
    };
    first("first request to a new org").await;
    all_closed(&t).await;
    first("first request to a closed org").await;
    all_closed(&t).await;

    let requests = env("BENCH_REQUESTS", 5000);
    let calls = [
        ("a query of the main app", "/api/query".to_string(), app::can_open::path(), json!({ "org": "org0" })),
        ("a query of an open org", path("org0", "query"), app::notes::path(), json!({})),
        ("a mutation of an open org", path("org0", "mutation"), app::add::path(), json!({ "text": "x" })),
    ];
    for (what, url, function, args) in calls {
        let mut took = Vec::new();
        let requests = if url.ends_with("mutation") { requests / 10 } else { requests };
        for _ in 0..requests {
            let started = Instant::now();
            let call = json!({ "path": function, "args": args });
            assert_eq!(http.post(&url, Some(&ann), call).await.0, 200);
            took.push(started.elapsed());
        }
        print(what, took);
    }
    t.app().close_orgs().await;
}

/// `BENCH_ORGS` (2000) orgs, each used once and at most `BENCH_OPEN` (200) open at a time; what they cost closed; and
/// all of them having a job due at the same moment.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_orgs_many() {
    let (n, open) = (env("BENCH_ORGS", 2000), env("BENCH_OPEN", 200));
    let config = OrgsConfig::new::<app::can_open>().max_open(open as usize).idle(Duration::from_secs(1));
    let (t, _http, _) = start(config).await;
    println!("-- {n} orgs, at most {open} open; before: {}", footprint());
    for n in 0..n {
        t.mutation::<app::create_empty>((format!("org{n}"),)).await.unwrap();
    }
    let (started, cpu_before) = (Instant::now(), cpu());
    futures::stream::iter(0..n)
        .for_each_concurrent(32, |n| {
            let app = t.app();
            async move {
                let org = app.org_app(&format!("org{n}")).await.unwrap();
                org.mutation::<app::add_later>(("job".to_string(), 3_600_000)).await.unwrap();
            }
        })
        .await;
    let secs = started.elapsed().as_secs_f64();
    println!("   each opened and written to once: {:.0}/s, {:.1} cores", n as f64 / secs, (cpu() - cpu_before) / secs);
    println!("   {:?}: {}", t.app().org_stats(), footprint());
    all_closed(&t).await;
    println!("   all closed: {}; on disk {} KiB each", footprint(), dir_size(&t.dir().join("orgs")) / 1024 / n);
    let (started, cpu_before) = (Instant::now(), cpu());
    tokio::time::sleep(Duration::from_secs(5)).await;
    println!("   doing nothing: {:.4} cores", (cpu() - cpu_before) / started.elapsed().as_secs_f64());

    let opened = t.app().org_stats().opened;
    t.app().db().clock().advance(Duration::from_secs(3601));
    let started = Instant::now();
    while t.app().org_stats().opened < opened + n as usize {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("   a job due in all of them: all opened after {:.1?}; {}", started.elapsed(), footprint());
    all_closed(&t).await;
    let sample = t.app().org_app("org7").await.unwrap();
    assert_eq!(sample.query::<app::notes>(()).await.unwrap(), ["job"]);
    drop(sample);
    t.app().close_orgs().await;
}
