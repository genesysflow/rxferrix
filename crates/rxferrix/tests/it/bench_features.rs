//! What live aggregates and the analytics copy cost (ignored; run them in release mode):
//!
//! ```sh
//! cargo test --release -p rxferrix --test it bench_aggregates -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_aggregate_ranges -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_search_patches -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_filtered_search -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_trigram_search -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_log_stats -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_filtered_first -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_index_keys -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_scheduler -- --ignored --nocapture
//! cargo test --release -p rxferrix --test it bench_db_calls -- --ignored --nocapture
//! cargo test --release -p rxferrix --features olap --test it bench_olap_writes -- --ignored --nocapture
//! cargo test --release -p rxferrix --features olap --test it bench_backup -- --ignored --nocapture
//! cargo test --release -p rxferrix --features olap --test it bench_olap_freshness -- --ignored --nocapture
//! cargo test --release -p rxferrix --features olap --test it bench_olap_table_size -- --ignored --nocapture
//! ```
//!
//! `bench_aggregates`: the same one-document inserts into a table without aggregates and into one with three (16
//! writers, `BENCH_SECS` each), then reading one group's count and sum: an aggregate `get` against counting the
//! group's documents through an index (`Query::count`) and summing them (`collect`), at 10k documents per group.
//! `bench_aggregate_ranges`: reads of an aggregate with `BENCH_GROUPS` (20k) groups that each touch a few of them: a
//! group's `get` (one that exists, and one that doesn't), a `sum_over` 10 groups and the last 10 `groups` of a range.
//! `bench_search_patches`: 16 writers patch a counter of documents (`BENCH_DOCS`, 2000) that also carry a 2 KB text
//! and a 1536-dimension embedding, in a table without search indexes and in one with a search index on the text and a
//! vector index on the embedding, for `BENCH_SECS` each. Neither index's fields change.
//! `bench_filtered_search`: `BENCH_TENANTS` (100) tenants with 500 posts each, all containing a common word; a search
//! for it (and for a rarer one) scoped to one tenant, taking 10.
//! `bench_trigram_search`: `BENCH_DOCS` (20k) adverts of about 1,200 characters with a trigram index, half of them of
//! one big tenant and 1 in 200 of a small one; a search for text in all of them and in 1 of 100, scoped to either.
//! `bench_log_stats`: the dashboard's per-function stats (`Logs::stats`) over a day of an execution log holding
//! `BENCH_ROWS` (200k, the default retention) rows of 40 functions.
//! `bench_filtered_first`: `first()`, `take(10)` and a page of 10 of a filtered scan over 1 KiB documents, whose
//! first match is the 1st (or 8th) document of the range.
//! `bench_index_keys`: every entry of an index of 10k 1 KiB documents: by reading the documents (`collect`), only the
//! index (`scan_keys`) and only their number (`count`).
//! `bench_scheduler`: `BENCH_JOBS` (5000) mutations, then as many actions, scheduled to run at once by one mutation
//! each: how long the scheduler takes to run them all.
//! `bench_db_calls`: queries of 1 and 200 point reads and mutations of 1 and 50 patches, back to back for
//! `BENCH_SECS` (2) each: the cost of each database call.
//! `bench_olap_writes`: inserts with and without `--olap` (the copy following in the background).
//! `bench_backup`: a backup of `BENCH_DOCS` (200k) documents while the change journal holds a few commits (as with
//! `--olap` or replication running): how long it takes and how big the archive is.
//! `bench_olap_freshness`: one insert every 300 ms (the copy idle in between), then an action querying the copy
//! `at_least` its commit: how long until the copy has it.
//! `bench_olap_table_size`: for tables of `BENCH_SIZES` (100k and 1M) documents, the copy driven by hand: a rebuild
//! of the table from a snapshot, then 50 rounds of one commit (100 inserts, or 100 patches of existing documents)
//! applied on its own: what one applied batch costs as the table grows.

use std::time::{Duration, Instant};

use rxferrix::testing::TestApp;
use rxferrix::{App, AppOptions};

pub mod fns {
    use rxferrix::prelude::*;

    #[table(name = "bench_plain")]
    #[index(by_group = [group])]
    pub struct Plain {
        pub group: String,
        pub amount: f64,
        pub quantity: i64,
    }

    /// Mostly-null fields: every row of the analytics copy has NULLs to check (`bench_olap_table_size`, BENCH_SPARSE).
    #[table(name = "bench_sparse")]
    pub struct Sparse {
        pub group: String,
        pub amount: Option<f64>,
        pub quantity: Option<i64>,
        pub note: Option<String>,
        pub done: Option<bool>,
    }

    #[table(name = "bench_aggregated")]
    #[index(by_group = [group])]
    #[aggregate(per_group, group = [group], sum = [amount, quantity])]
    #[aggregate(per_quantity, group = [quantity])]
    #[aggregate(total, sum = [amount])]
    pub struct Aggregated {
        pub group: String,
        pub amount: f64,
        pub quantity: i64,
    }

    #[internal_mutation]
    pub async fn insert_plain(ctx: &MutationCtx, group: String, amount: f64, quantity: i64) -> Result<Id<Plain>> {
        ctx.db.insert(Plain { group, amount, quantity }).await
    }

    #[internal_mutation]
    pub async fn insert_aggregated(
        ctx: &MutationCtx,
        group: String,
        amount: f64,
        quantity: i64,
    ) -> Result<Id<Aggregated>> {
        ctx.db.insert(Aggregated { group, amount, quantity }).await
    }

    #[table(name = "bench_unindexed_posts")]
    pub struct UnindexedPost {
        pub channel: String,
        pub body: String,
        pub embedding: Vec<f32>,
        pub views: i64,
    }

    #[table(name = "bench_indexed_posts")]
    #[search_index(search_body, search = body, filter = [channel])]
    #[vector_index(by_embedding, field = embedding, dims = 1536, filter = [channel])]
    pub struct IndexedPost {
        pub channel: String,
        pub body: String,
        pub embedding: Vec<f32>,
        pub views: i64,
    }

    #[table(name = "bench_tenant_posts")]
    #[search_index(search_body, search = body, filter = [tenant])]
    pub struct TenantPost {
        pub tenant: String,
        pub body: String,
    }

    /// `n` posts of `tenant`, each with the word "common" and one of 50 rarer ones.
    #[internal_mutation]
    pub async fn insert_tenant_posts(ctx: &MutationCtx, tenant: String, n: i64) -> Result<()> {
        for i in 0..n {
            let body = format!("common words about topic{} number {i}", i % 50);
            ctx.db.insert(TenantPost { tenant: tenant.clone(), body }).await?;
        }
        Ok(())
    }

    #[table(name = "bench_notes")]
    #[index(by_n = [n])]
    pub struct Note {
        pub n: i64,
        pub body: String,
    }

    #[internal_mutation]
    pub async fn insert_notes(ctx: &MutationCtx, from: i64, count: i64) -> Result<()> {
        for n in from..from + count {
            ctx.db.insert(Note { n, body: "x".repeat(1024) }).await?;
        }
        Ok(())
    }

    #[internal_query]
    pub async fn search_tenant(ctx: &QueryCtx, tenant: String, text: String) -> Result<usize> {
        let hits = ctx
            .db
            .query::<TenantPost>()
            .with_search_index(TenantPost::search_body, |q| {
                q.search(TenantPost::body, text).eq(TenantPost::tenant, tenant)
            })
            .take(10)
            .await?;
        Ok(hits.len())
    }

    #[table(name = "bench_adverts")]
    #[search_index(inside_body, search = body, filter = [tenant, sold], tokenizer = "trigram")]
    pub struct Advert {
        pub tenant: String,
        pub sold: bool,
        pub body: String,
    }

    #[internal_mutation]
    pub async fn insert_adverts(ctx: &MutationCtx, from: i64, count: i64) -> Result<()> {
        const WORDS: [&str; 12] = [
            "owner",
            "service",
            "history",
            "leather",
            "heated",
            "winter",
            "wheels",
            "camera",
            "sensor",
            "garage",
            "warranty",
            "inspection",
        ];
        for i in from..from + count {
            let tenant = match i {
                _ if i % 200 == 1 => "small".to_string(),
                _ if i % 2 == 0 => "big".to_string(),
                _ => format!("tenant-{}", i % 97),
            };
            let mut body = String::from("common ");
            let mut n = i as usize;
            while body.len() < 1_200 {
                n = n.wrapping_mul(1_103_515_245).wrapping_add(12_345) % (1 << 31);
                body.push_str(WORDS[(n >> 16) % WORDS.len()]);
                body.push(' ');
            }
            // Independent of the tenants: 1 in 100 of each.
            if (i / 200) % 100 == 7 {
                body.push_str("panorama");
            }
            ctx.db.insert(Advert { tenant, sold: false, body }).await?;
        }
        Ok(())
    }

    #[internal_query]
    pub async fn search_adverts(ctx: &QueryCtx, tenant: Option<String>, text: String) -> Result<usize> {
        let q = ctx.db.query::<Advert>().with_search_index(Advert::inside_body, |q| {
            let q = q.search(Advert::body, text);
            match tenant {
                Some(tenant) => q.eq(Advert::tenant, tenant).eq(Advert::sold, false),
                None => q,
            }
        });
        Ok(q.take(10).await?.len())
    }

    /// The first `take` notes from `from` whose `n` is a multiple of `every`.
    #[internal_query]
    pub async fn filtered_notes(ctx: &QueryCtx, from: i64, every: i64, take: u32) -> Result<usize> {
        let q = ctx.db.query::<Note>().with_index(Note::by_n, |r| r.gte(Note::n, from));
        Ok(q.filter(move |d| d.value.n % every == 0).take(take as usize).await?.len())
    }

    /// The sum of `n` over all notes, from the documents or from the index.
    #[internal_query]
    pub async fn sum_notes(ctx: &QueryCtx, keys: bool) -> Result<i64> {
        let q = ctx.db.query::<Note>().with_index(Note::by_n, |r| r);
        if !keys {
            return Ok(q.collect().await?.iter().map(|d| d.value.n).sum());
        }
        let mut sum = 0;
        q.scan_keys(|key| {
            sum += key.get(Note::n)?;
            Ok(std::ops::ControlFlow::Continue(()))
        })
        .await?;
        Ok(sum)
    }

    #[internal_query]
    pub async fn count_notes(ctx: &QueryCtx) -> Result<u64> {
        ctx.db.query::<Note>().with_index(Note::by_n, |r| r).count().await
    }

    /// A page of `take` notes from `from` whose `n` is a multiple of `every`.
    #[internal_query]
    pub async fn filtered_notes_page(ctx: &QueryCtx, from: i64, every: i64, take: u32) -> Result<usize> {
        let q = ctx.db.query::<Note>().with_index(Note::by_n, |r| r.gte(Note::n, from));
        let page = q.filter(move |d| d.value.n % every == 0).paginate(PaginationOpts::first(take as usize)).await?;
        Ok(page.page.len())
    }

    #[internal_mutation]
    pub async fn insert_post(ctx: &MutationCtx, indexed: bool, n: i64) -> Result<String> {
        let body = (0..300).map(|w| format!("word{} ", (n * 7 + w) % 997)).collect::<String>();
        let embedding = (0..1536).map(|i| ((n * 31 + i) % 101) as f32 / 101.0).collect();
        let channel = format!("c{}", n % 10);
        Ok(if indexed {
            ctx.db.insert(IndexedPost { channel, body, embedding, views: 0 }).await?.to_string()
        } else {
            ctx.db.insert(UnindexedPost { channel, body, embedding, views: 0 }).await?.to_string()
        })
    }

    #[internal_mutation]
    pub async fn view_post(ctx: &MutationCtx, indexed: bool, id: String, views: i64) -> Result<()> {
        let patch = json!({ "views": views });
        if indexed {
            ctx.db.patch(id.parse::<Id<IndexedPost>>().map_err(|e| anyhow::anyhow!("{e}"))?, patch).await
        } else {
            ctx.db.patch(id.parse::<Id<UnindexedPost>>().map_err(|e| anyhow::anyhow!("{e}"))?, patch).await
        }
    }

    /// Count and sum a group by reading its documents (what an app does without aggregates).
    #[internal_query]
    pub async fn scan_group(ctx: &QueryCtx, group: String) -> Result<(u64, f64)> {
        let n =
            ctx.db.query::<Plain>().with_index(Plain::by_group, |r| r.eq(Plain::group, group.clone())).count().await?;
        let docs = ctx.db.query::<Plain>().with_index(Plain::by_group, |r| r.eq(Plain::group, group)).collect().await?;
        Ok((n, docs.iter().map(|d| d.value.amount).sum()))
    }

    #[internal_mutation]
    pub async fn job_mutation(ctx: &MutationCtx, n: i64) -> Result<()> {
        ctx.db.insert(Plain { group: "jobs".into(), amount: n as f64, quantity: 1 }).await.map(drop)
    }

    #[internal_action]
    pub async fn job_action(ctx: &ActionCtx, n: i64) -> Result<()> {
        ctx.run_mutation::<job_mutation>((n,)).await
    }

    /// Schedule `n` jobs (of `job_action` if `actions`, else `job_mutation`) to run now.
    #[internal_mutation]
    pub async fn schedule_jobs(ctx: &MutationCtx, n: i64, actions: bool) -> Result<()> {
        for i in 0..n {
            if actions {
                ctx.scheduler.run_after::<job_action>(std::time::Duration::ZERO, (i,)).await?;
            } else {
                ctx.scheduler.run_after::<job_mutation>(std::time::Duration::ZERO, (i,)).await?;
            }
        }
        Ok(())
    }

    /// `n` plain rows in one transaction.
    #[internal_mutation]
    pub async fn insert_plains(ctx: &MutationCtx, from: i64, n: i64) -> Result<()> {
        for i in from..from + n {
            ctx.db.insert(Plain { group: format!("g{}", i % 100), amount: i as f64, quantity: i }).await?;
        }
        Ok(())
    }

    /// `n` sparse rows in one transaction.
    #[internal_mutation]
    pub async fn insert_sparses(ctx: &MutationCtx, from: i64, n: i64) -> Result<()> {
        for i in from..from + n {
            let s = Sparse { group: format!("g{}", i % 100), amount: None, quantity: None, note: None, done: None };
            ctx.db.insert(s).await?;
        }
        Ok(())
    }

    #[internal_query]
    pub async fn sparse_ids(ctx: &QueryCtx, n: u32) -> Result<Vec<Id<Sparse>>> {
        Ok(ctx.db.query::<Sparse>().take(n as usize).await?.into_iter().map(|d| d.id).collect())
    }

    #[internal_mutation]
    pub async fn patch_sparses(ctx: &MutationCtx, ids: Vec<Id<Sparse>>, n: u32, group: String) -> Result<()> {
        for i in 0..n as usize {
            ctx.db.patch(ids[i % ids.len()], json!({ "group": group })).await?;
        }
        Ok(())
    }

    /// The ids of the first `n` plain rows.
    #[internal_query]
    pub async fn plain_ids(ctx: &QueryCtx, n: u32) -> Result<Vec<Id<Plain>>> {
        Ok(ctx.db.query::<Plain>().take(n as usize).await?.into_iter().map(|d| d.id).collect())
    }

    /// `n` plain rows, every `every`th with a `group` of `bytes` bytes (an image stored in a field); returns the ids of
    /// the others.
    #[internal_mutation]
    pub async fn insert_plains_next_to_large(
        ctx: &MutationCtx,
        n: i64,
        every: i64,
        bytes: u32,
    ) -> Result<Vec<Id<Plain>>> {
        let mut small = Vec::new();
        for i in 0..n {
            let group = if i % every == 0 { "z".repeat(bytes as usize) } else { format!("g{}", i % 100) };
            let id = ctx.db.insert(Plain { group, amount: i as f64, quantity: i }).await?;
            if i % every != 0 {
                small.push(id);
            }
        }
        Ok(small)
    }

    /// `n` point reads, round robin over `ids`.
    #[internal_query]
    pub async fn get_plains(ctx: &QueryCtx, ids: Vec<Id<Plain>>, n: u32) -> Result<i64> {
        let mut sum = 0;
        for i in 0..n as usize {
            sum += ctx.db.get(ids[i % ids.len()]).await?.map_or(0, |d| d.value.quantity);
        }
        Ok(sum)
    }

    /// `n` patches, round robin over `ids`.
    #[internal_mutation]
    pub async fn patch_plains(ctx: &MutationCtx, ids: Vec<Id<Plain>>, n: u32, amount: f64) -> Result<()> {
        for i in 0..n as usize {
            ctx.db.patch(ids[i % ids.len()], json!({ "amount": amount })).await?;
        }
        Ok(())
    }

    #[internal_query]
    pub async fn count_jobs_done(ctx: &QueryCtx) -> Result<u64> {
        let q = ctx.db.query::<Plain>().with_index(Plain::by_group, |r| r.eq(Plain::group, "jobs".to_string()));
        q.count().await
    }

    /// How many plain rows the analytics copy has once it has applied commit `ts`.
    #[internal_action]
    pub async fn olap_count_at(ctx: &ActionCtx, ts: u64) -> Result<serde_json::Value> {
        let result = ctx.olap.at_least(ts).query("SELECT count(*) AS n FROM bench_plain", ()).await?;
        Ok(serde_json::to_value(result)?)
    }

    #[internal_query]
    pub async fn aggregate_group(ctx: &QueryCtx, group: String) -> Result<(u64, f64)> {
        let a = ctx.db.aggregate(Aggregated::per_group).get(|g| g.eq(Aggregated::group, group)).await?;
        Ok((a.count, a.sum(Aggregated::amount)))
    }

    /// The groups from `from` (inclusive) to `to` (exclusive), combined.
    #[internal_query]
    pub async fn aggregate_sum_over(ctx: &QueryCtx, from: String, to: String) -> Result<u64> {
        let a = ctx
            .db
            .aggregate(Aggregated::per_group)
            .sum_over(|g| g.gte(Aggregated::group, from).lt(Aggregated::group, to))
            .await?;
        Ok(a.count)
    }

    /// The last `limit` groups before `to`, newest first.
    #[internal_query]
    pub async fn aggregate_last_groups(ctx: &QueryCtx, to: String, limit: u32) -> Result<usize> {
        let groups = ctx
            .db
            .aggregate(Aggregated::per_group)
            .groups(|g| g.lt(Aggregated::group, to), Order::Desc, limit as usize)
            .await?;
        Ok(groups.len())
    }
}

fn secs() -> f64 {
    std::env::var("BENCH_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(2.0)
}

/// `writers` tasks inserting back to back for `secs`: (inserts per second, p50, p99).
async fn hammer(app: &App, writers: usize, aggregated: bool) -> (f64, Duration, Duration) {
    let stop = Instant::now() + Duration::from_secs_f64(secs());
    let started = Instant::now();
    let tasks: Vec<_> = (0..writers)
        .map(|w| {
            let app = app.clone();
            tokio::spawn(async move {
                let mut lat = Vec::new();
                let mut n = 0i64;
                while Instant::now() < stop {
                    let args = (format!("g{}", (w as i64 + n) % 50), n as f64 * 0.25, n % 7);
                    let t0 = Instant::now();
                    if aggregated {
                        app.mutation::<fns::insert_aggregated>(args).await.unwrap();
                    } else {
                        app.mutation::<fns::insert_plain>(args).await.unwrap();
                    }
                    lat.push(t0.elapsed());
                    n += 1;
                }
                lat
            })
        })
        .collect();
    let mut lat = Vec::new();
    for t in tasks {
        lat.extend(t.await.unwrap());
    }
    lat.sort();
    let p = |q: f64| lat[((lat.len() as f64 - 1.0) * q) as usize];
    (lat.len() as f64 / started.elapsed().as_secs_f64(), p(0.5), p(0.99))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_aggregates() {
    for (label, aggregated) in [("no aggregates", false), ("three aggregates", true)] {
        let t = TestApp::with_options(AppOptions::default()).await.unwrap();
        let (rate, p50, p99) = hammer(t.app(), 16, aggregated).await;
        println!("inserts, {label:<17}: {rate:>8.0}/s, p50 {p50:>9.1?}, p99 {p99:>9.1?}");
    }
    // Reading one group of 10k documents: scanning it against the aggregate.
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    for n in 0..10_000i64 {
        t.mutation::<fns::insert_plain>(("big".to_string(), n as f64, 1)).await.unwrap();
        t.mutation::<fns::insert_aggregated>(("big".to_string(), n as f64, 1)).await.unwrap();
    }
    for (label, aggregate) in [("count + sum by scanning", false), ("aggregate get", true)] {
        let started = Instant::now();
        let runs = 200;
        for _ in 0..runs {
            // `query_run` runs the query every time (`query` would answer from the query cache).
            let run = if aggregate {
                t.query_run::<fns::aggregate_group>(("big".to_string(),)).await.unwrap()
            } else {
                t.query_run::<fns::scan_group>(("big".to_string(),)).await.unwrap()
            };
            let (count, sum): (u64, f64) = serde_json::from_value(run.result.unwrap()).unwrap();
            assert_eq!((count, sum), (10_000, (0..10_000).sum::<i64>() as f64));
        }
        println!("one group of 10k documents, {label:<23}: {:>9.1?} per query", started.elapsed() / runs);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_aggregate_ranges() {
    let groups: usize = std::env::var("BENCH_GROUPS").ok().and_then(|s| s.parse().ok()).unwrap_or(20_000);
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    let group = |n: usize| format!("g{n:06}");
    for n in 0..groups {
        t.mutation::<fns::insert_aggregated>((group(n), n as f64, 1)).await.unwrap();
    }
    let runs = 500u32;
    let time =
        |label: &str, elapsed: Duration| println!("{groups} groups, {label:<36}: {:>9.1?} per query", elapsed / runs);
    let started = Instant::now();
    for _ in 0..runs {
        let run = t.query_run::<fns::aggregate_group>((group(10),)).await.unwrap();
        assert_eq!(serde_json::from_value::<(u64, f64)>(run.result.unwrap()).unwrap().0, 1);
    }
    time("get, an existing group", started.elapsed());
    let started = Instant::now();
    for _ in 0..runs {
        // Sorts before every group: nothing matches.
        let run = t.query_run::<fns::aggregate_group>(("a".to_string(),)).await.unwrap();
        assert_eq!(serde_json::from_value::<(u64, f64)>(run.result.unwrap()).unwrap().0, 0);
    }
    time("get, a missing group", started.elapsed());
    let started = Instant::now();
    for _ in 0..runs {
        let run = t.query_run::<fns::aggregate_sum_over>((group(10), group(20))).await.unwrap();
        assert_eq!(serde_json::from_value::<u64>(run.result.unwrap()).unwrap(), 10);
    }
    time("sum_over 10 groups", started.elapsed());
    let started = Instant::now();
    for _ in 0..runs {
        let run = t.query_run::<fns::aggregate_last_groups>((group(20), 10u32)).await.unwrap();
        assert_eq!(serde_json::from_value::<usize>(run.result.unwrap()).unwrap(), 10);
    }
    time("groups, the last 10 of a range (desc)", started.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_search_patches() {
    let docs: i64 = std::env::var("BENCH_DOCS").ok().and_then(|s| s.parse().ok()).unwrap_or(2000);
    for (label, indexed) in [("no search indexes", false), ("search + vector index", true)] {
        let t = TestApp::with_options(AppOptions::default()).await.unwrap();
        let mut ids = Vec::new();
        for n in 0..docs {
            ids.push(t.mutation::<fns::insert_post>((indexed, n)).await.unwrap());
        }
        let ids = std::sync::Arc::new(ids);
        let stop = Instant::now() + Duration::from_secs_f64(secs());
        let started = Instant::now();
        let tasks: Vec<_> = (0..16)
            .map(|w| {
                let (app, ids) = (t.app().clone(), ids.clone());
                tokio::spawn(async move {
                    let mut lat = Vec::new();
                    while Instant::now() < stop {
                        let id = ids[(w * 997 + lat.len() * 31) % ids.len()].clone();
                        let t0 = Instant::now();
                        app.mutation::<fns::view_post>((indexed, id, lat.len() as i64)).await.unwrap();
                        lat.push(t0.elapsed());
                    }
                    lat
                })
            })
            .collect();
        let mut lat = Vec::new();
        for task in tasks {
            lat.extend(task.await.unwrap());
        }
        lat.sort();
        let p = |q: f64| lat[((lat.len() as f64 - 1.0) * q) as usize];
        let rate = lat.len() as f64 / started.elapsed().as_secs_f64();
        println!("patches, {label:<21}: {rate:>8.0}/s, p50 {:>9.1?}, p99 {:>9.1?}", p(0.5), p(0.99));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_filtered_search() {
    let tenants: i64 = std::env::var("BENCH_TENANTS").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    let started = Instant::now();
    for tenant in 0..tenants {
        t.mutation::<fns::insert_tenant_posts>((format!("tenant-{tenant}"), 500)).await.unwrap();
    }
    println!("{tenants} tenants: {} posts written in {:.2?}", tenants * 500, started.elapsed());
    for (label, text) in [("a word in every post", "common"), ("a word in 1 post of 50", "topic7")] {
        let runs = 100u32;
        let started = Instant::now();
        for _ in 0..runs {
            let run = t.query_run::<fns::search_tenant>(("tenant-42".to_string(), text.to_string())).await.unwrap();
            assert_eq!(run.result.unwrap(), serde_json::json!(10));
        }
        println!("{tenants} tenants, search one for {label:<22}: {:>9.1?} per query", started.elapsed() / runs);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_trigram_search() {
    let docs: i64 = std::env::var("BENCH_DOCS").ok().and_then(|s| s.parse().ok()).unwrap_or(20_000);
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    let started = Instant::now();
    for from in (0..docs).step_by(200) {
        t.mutation::<fns::insert_adverts>((from, 200)).await.unwrap();
    }
    println!("trigram index: {docs} adverts written in {:.2?}", started.elapsed());
    for tenant in [None, Some("big"), Some("small")] {
        for (label, text) in [("in every advert", "common"), ("in 1 of 100", "panorama"), ("in none", "submarine")] {
            let runs = 20u32;
            let mut found = 0;
            let started = Instant::now();
            for _ in 0..runs {
                let args = (tenant.map(String::from), text.to_string());
                found = t.query::<fns::search_adverts>(args).await.unwrap();
            }
            let tenant = tenant.unwrap_or("all");
            println!(
                "trigram index, tenant {tenant:<5}, text {label:<15}: {:>9.1?} per query ({found} found)",
                started.elapsed() / runs
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_log_stats() {
    use rxferrix::exec_log::{LogEntry, LogOutcome, LogRetention, Logs};
    let rows: i64 = std::env::var("BENCH_ROWS").ok().and_then(|s| s.parse().ok()).unwrap_or(200_000);
    let dir = tempfile::tempdir().unwrap();
    let logs = Logs::open(&dir.path().join("aux.db"), LogRetention::default()).unwrap();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    for i in 0..rows {
        logs.record(LogEntry {
            id: 0,
            timestamp: now - 3_600_000 + i,
            path: format!("app/functions:f{}", i % 40),
            kind: rxferrix::FunctionKind::Query,
            identity: None,
            duration_us: (i % 997) as u64,
            outcome: LogOutcome::Success,
            error: None,
            log_lines: vec!["[INFO] hello".into()],
            args: format!("{{\"text\":\"{}\"}}", "x".repeat(300)),
            args_truncated: false,
            trace: Default::default(),
        });
        // The log's queue is bounded (it drops entries when full): let the writer keep up.
        if i % 1000 == 999 {
            logs.flush().await.unwrap();
        }
    }
    logs.flush().await.unwrap();
    assert_eq!(logs.dropped(), 0, "the log dropped entries: the dataset is smaller than BENCH_ROWS");
    let runs = 20u32;
    let started = Instant::now();
    for _ in 0..runs {
        let stats = logs.stats(now - 24 * 3_600_000, false).await.unwrap();
        assert_eq!(stats.len(), 40);
    }
    println!("log stats over {rows} rows of 40 functions: {:>9.1?} per call", started.elapsed() / runs);
}

/// Many database calls per function, back to back on one task: what each call costs, the function's own overhead
/// divided over many calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_db_calls() {
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    t.mutation::<fns::insert_plains>((0, 1000)).await.unwrap();
    let ids = t.query_run::<fns::plain_ids>((1000u32,)).await.unwrap().result.unwrap();
    let ids: Vec<rxferrix::Id<fns::Plain>> = serde_json::from_value(ids).unwrap();
    let secs = std::env::var("BENCH_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(2.0);
    for n in [1u32, 200] {
        let (started, mut runs) = (Instant::now(), 0u32);
        while started.elapsed().as_secs_f64() < secs {
            t.query_run::<fns::get_plains>((ids.clone(), n)).await.unwrap().result.unwrap();
            runs += 1;
        }
        let per = started.elapsed() / runs;
        println!("db calls: get x{n:<3} {per:>9.2?} per query, {:>7.0}ns per get", per.as_nanos() as f64 / n as f64);
    }
    for n in [1u32, 50] {
        let (started, mut runs) = (Instant::now(), 0u32);
        while started.elapsed().as_secs_f64() < secs {
            t.mutation::<fns::patch_plains>((ids.clone(), n, runs as f64)).await.unwrap();
            runs += 1;
        }
        let per = started.elapsed() / runs;
        println!(
            "db calls: patch x{n:<3} {per:>9.2?} per mutation, {:>7.0}ns per patch",
            per.as_nanos() as f64 / n as f64
        );
    }

    // Small documents next to large ones (one of 500 KB in every 20 documents of the same table).
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..10 {
        ids.extend(t.mutation::<fns::insert_plains_next_to_large>((100, 20, 500_000)).await.unwrap());
    }
    let n = 200u32;
    let (started, mut runs) = (Instant::now(), 0u32);
    while started.elapsed().as_secs_f64() < secs {
        t.query_run::<fns::get_plains>((ids.clone(), n)).await.unwrap().result.unwrap();
        runs += 1;
    }
    let per = started.elapsed() / runs;
    println!(
        "db calls: get x{n:<3} next to large documents {per:>9.2?} per query, {:>7.0}ns per get",
        per.as_nanos() as f64 / n as f64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_filtered_first() {
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    for from in (0..10_000).step_by(1000) {
        t.mutation::<fns::insert_notes>((from, 1000)).await.unwrap();
    }
    for (label, every, take) in
        [("first(), 1st matches", 1, 1), ("first(), 8th matches", 8, 1), ("take(10), every 8th", 8, 10)]
    {
        let runs = 2000u32;
        let started = Instant::now();
        for i in 0..runs {
            let run = t.query_run::<fns::filtered_notes>((i64::from(i) * 4 % 9000, every, take)).await.unwrap();
            assert_eq!(run.result.unwrap(), serde_json::json!(take));
        }
        println!("filtered scan, {label:<22}: {:>9.1?} per query", started.elapsed() / runs);
    }
    let runs = 2000u32;
    let started = Instant::now();
    for i in 0..runs {
        let run = t.query_run::<fns::filtered_notes_page>((i64::from(i) * 4 % 9000, 8, 10)).await.unwrap();
        assert_eq!(run.result.unwrap(), serde_json::json!(10));
    }
    println!("filtered scan, {:<22}: {:>9.1?} per query", "page of 10, every 8th", started.elapsed() / runs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_index_keys() {
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    for from in (0..10_000).step_by(1000) {
        t.mutation::<fns::insert_notes>((from, 1000)).await.unwrap();
    }
    let runs = 50u32;
    for (label, keys) in [("collect", false), ("scan_keys", true)] {
        let started = Instant::now();
        for _ in 0..runs {
            assert_eq!(t.query::<fns::sum_notes>((keys,)).await.unwrap(), 49_995_000);
        }
        println!("10k index entries, {label:<9}: {:>9.1?} per query", started.elapsed() / runs);
    }
    let started = Instant::now();
    for _ in 0..runs {
        assert_eq!(t.query::<fns::count_notes>(()).await.unwrap(), 10_000);
    }
    println!("10k index entries, count    : {:>9.1?} per query", started.elapsed() / runs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_scheduler() {
    let jobs: u64 = std::env::var("BENCH_JOBS").ok().and_then(|s| s.parse().ok()).unwrap_or(5000);
    let t = TestApp::with_options(AppOptions::default()).await.unwrap();
    t.start_scheduler().await.unwrap();
    let mut done = 0;
    for (label, actions) in [("mutations", false), ("actions", true)] {
        let started = Instant::now();
        t.mutation::<fns::schedule_jobs>((jobs as i64, actions)).await.unwrap();
        done += jobs;
        while t.query_run::<fns::count_jobs_done>(()).await.unwrap().result.unwrap() != serde_json::json!(done) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let elapsed = started.elapsed();
        println!("scheduler: {jobs} {label:<9} run in {elapsed:>8.2?} ({:.0}/s)", jobs as f64 / elapsed.as_secs_f64());
    }
}

#[cfg(feature = "olap")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_olap_writes() {
    let scenarios = [
        ("without --olap", false, true, None),
        ("--olap, copy paused (journal only)", true, false, None),
        ("--olap", true, true, None),
        ("--olap, 2 DuckDB threads", true, true, Some(2)),
    ];
    for (label, olap, background, threads) in scenarios {
        let options = AppOptions {
            olap: rxferrix::olap::OlapOptions { enabled: olap, background, threads, ..Default::default() },
            ..Default::default()
        };
        let t = TestApp::with_options(options).await.unwrap();
        if olap {
            t.olap_sync().await.unwrap();
        }
        let (rate, p50, p99) = hammer(t.app(), 16, false).await;
        let lag = if olap {
            let started = Instant::now();
            t.olap_sync().await.unwrap();
            format!(", copy caught up {:.1?} after the writes stopped", started.elapsed())
        } else {
            String::new()
        };
        println!("inserts, {label:<34}: {rate:>8.0}/s, p50 {p50:>9.1?}, p99 {p99:>9.1?}{lag}");
    }
}

#[cfg(feature = "olap")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_backup() {
    use rxferrix::ops::backup::{self, BackupSpec, BackupTarget};
    let docs: i64 = std::env::var("BENCH_DOCS").ok().and_then(|s| s.parse().ok()).unwrap_or(200_000);
    // The copy is driven by hand: the journal holds what it hasn't applied.
    let olap = rxferrix::olap::OlapOptions { enabled: true, background: false, ..Default::default() };
    let t = TestApp::with_options(AppOptions { olap, ..Default::default() }).await.unwrap();
    for from in (0..docs).step_by(1000) {
        t.mutation::<fns::insert_plains>((from, (docs - from).min(1000))).await.unwrap();
    }
    t.olap_sync().await.unwrap();
    for n in 0..10 {
        t.mutation::<fns::insert_plain>(("g".to_string(), n as f64, 1)).await.unwrap();
    }
    let size = std::fs::metadata(t.dir().join("data.db")).unwrap().len();
    for _ in 0..2 {
        let target_dir = tempfile::tempdir().unwrap();
        let target = BackupTarget::parse(target_dir.path().to_str().unwrap(), t.dir()).unwrap();
        let started = Instant::now();
        let info = backup::create(t.app(), &BackupSpec::default(), &target, false).await.unwrap();
        let elapsed = started.elapsed();
        let archive = std::fs::metadata(target_dir.path().join(&info.name)).unwrap().len();
        println!(
            "backup of {docs} documents ({} MiB, 10 commits journaled): {elapsed:.2?}, archive {:.1} MiB",
            size >> 20,
            archive as f64 / (1 << 20) as f64
        );
    }
}

#[cfg(feature = "olap")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_olap_freshness() {
    let olap = rxferrix::olap::OlapOptions { enabled: true, ..Default::default() };
    let t = TestApp::with_options(AppOptions { olap, ..Default::default() }).await.unwrap();
    t.olap_sync().await.unwrap();
    let mut lat = Vec::new();
    for n in 0..40 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (_, ts) = t.mutation_ts::<fns::insert_plain>(("g".to_string(), n as f64, 1)).await.unwrap();
        let started = Instant::now();
        t.action::<fns::olap_count_at>((ts,)).await.unwrap();
        lat.push(started.elapsed());
    }
    lat.sort();
    let mean = lat.iter().sum::<Duration>() / lat.len() as u32;
    println!(
        "olap: commit visible after p50 {:.1?}, max {:.1?}, mean {mean:.1?}",
        lat[lat.len() / 2],
        lat[lat.len() - 1]
    );
}

#[cfg(feature = "olap")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn bench_olap_table_size() {
    let sizes: Vec<i64> = std::env::var("BENCH_SIZES")
        .ok()
        .map(|s| s.split(',').filter_map(|n| n.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![100_000, 1_000_000]);
    // Mostly-null rows instead (BENCH_SPARSE=1).
    let sparse = std::env::var("BENCH_SPARSE").is_ok_and(|v| v == "1");
    let insert = |t: &TestApp, from: i64, n: i64| {
        let app = t.app().clone();
        async move {
            if sparse {
                app.mutation::<fns::insert_sparses>((from, n)).await
            } else {
                app.mutation::<fns::insert_plains>((from, n)).await
            }
        }
    };
    for docs in sizes {
        let olap = rxferrix::olap::OlapOptions { enabled: true, background: false, ..Default::default() };
        let t = TestApp::with_options(AppOptions { olap, ..Default::default() }).await.unwrap();
        for from in (0..docs).step_by(1000) {
            insert(&t, from, (docs - from).min(1000)).await.unwrap();
        }
        t.olap_sync().await.unwrap();
        let service = t.app().olap().unwrap().clone();
        let started = Instant::now();
        service.rebuild(t.app()).await.unwrap();
        let rebuild = started.elapsed();
        let rounds = 50;
        let mut inserts = Duration::ZERO;
        for r in 0..rounds {
            insert(&t, docs + r * 100, 100).await.unwrap();
            let started = Instant::now();
            t.olap_sync().await.unwrap();
            inserts += started.elapsed();
        }
        let ids = t.query::<fns::plain_ids>((2000u32,)).await.unwrap();
        let sparse_ids = t.query::<fns::sparse_ids>((2000u32,)).await.unwrap();
        let mut patches = Duration::ZERO;
        for r in 0..rounds {
            if sparse {
                let batch: Vec<_> = sparse_ids[(r as usize * 100) % sparse_ids.len()..][..100].to_vec();
                t.mutation::<fns::patch_sparses>((batch, 100u32, format!("p{r}"))).await.unwrap();
            } else {
                let batch: Vec<_> = ids[(r as usize * 100) % ids.len()..][..100].to_vec();
                t.mutation::<fns::patch_plains>((batch, 100u32, r as f64)).await.unwrap();
            }
            let started = Instant::now();
            t.olap_sync().await.unwrap();
            patches += started.elapsed();
        }
        println!(
            "olap{}, {docs:>8} documents: rebuild {rebuild:>8.2?} ({:.0}/s); one batch of 100 inserts {:>8.2?}, of 100 patches {:>8.2?}",
            if sparse { " (sparse)" } else { "" },
            docs as f64 / rebuild.as_secs_f64(),
            inserts / rounds as u32,
            patches / rounds as u32,
        );
    }
}
