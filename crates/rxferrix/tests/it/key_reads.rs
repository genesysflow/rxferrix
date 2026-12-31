//! Reads of an index's keys alone (`count`, `scan_keys`): a write that leaves a document at the same key can't change
//! their result and doesn't rerun them, while every write that adds, removes or moves an entry of their range does.

use rxferrix::db::journal::JournalEntry;
use rxferrix::db::readset::ReadSet;
use rxferrix::testing::TestApp;
use rxferrix::{Doc, FunctionRef, Id, Identity};
use serde_json::{Value, json};

use crate::shared::Client;

pub mod tasks {
    use std::ops::ControlFlow;

    use rxferrix::prelude::*;

    #[table(name = "key_read_tasks")]
    #[index(by_group = [group, rank])]
    pub struct Task {
        pub group: i64,
        pub rank: i64,
        pub body: String,
    }

    #[query]
    pub async fn count(ctx: &QueryCtx, group: i64) -> Result<u64> {
        ctx.db.query::<Task>().by(Task::by_group, group).count().await
    }

    /// Those ranked `from` or higher.
    #[query]
    pub async fn count_from(ctx: &QueryCtx, group: i64, from: i64) -> Result<u64> {
        let q = ctx.db.query::<Task>();
        q.with_index(Task::by_group, |q| q.eq(Task::group, group).gte(Task::rank, from)).count().await
    }

    #[query]
    pub async fn ranks(ctx: &QueryCtx, group: i64) -> Result<Vec<i64>> {
        let mut ranks = Vec::new();
        let q = ctx.db.query::<Task>().by(Task::by_group, group);
        q.scan_keys(|key| {
            ranks.push(key.get(Task::rank)?);
            Ok(ControlFlow::Continue(()))
        })
        .await?;
        Ok(ranks)
    }

    #[query]
    pub async fn count_filled(ctx: &QueryCtx, group: i64) -> Result<u64> {
        ctx.db.query::<Task>().by(Task::by_group, group).filter(|t| !t.body.is_empty()).count().await
    }

    /// The count, and the documents of the same range.
    #[query]
    pub async fn counted_list(ctx: &QueryCtx, group: i64) -> Result<(u64, Vec<String>)> {
        let q = || ctx.db.query::<Task>().by(Task::by_group, group);
        Ok((q().count().await?, q().collect().await?.into_iter().map(|t| t.value.body).collect()))
    }

    /// The whole table, by creation time.
    #[query]
    pub async fn total(ctx: &QueryCtx) -> Result<(u64, u64)> {
        Ok((ctx.db.query::<Task>().count().await?, ctx.db.count("key_read_tasks").await?))
    }

    #[query]
    pub async fn one(ctx: &QueryCtx, id: Id<Task>) -> Result<Option<Doc<Task>>> {
        ctx.db.get(id).await
    }

    #[mutation]
    pub async fn add(ctx: &MutationCtx, group: i64, rank: i64, body: String) -> Result<Id<Task>> {
        ctx.db.insert(Task { group, rank, body }).await
    }

    #[mutation]
    pub async fn edit(ctx: &MutationCtx, id: Id<Task>, body: String) -> Result<()> {
        ctx.db.patch(id, json!({ "body": body })).await
    }

    #[mutation]
    pub async fn place(ctx: &MutationCtx, id: Id<Task>, group: i64, rank: i64) -> Result<()> {
        ctx.db.patch(id, json!({ "group": group, "rank": rank })).await
    }

    #[mutation]
    pub async fn remove(ctx: &MutationCtx, id: Id<Task>) -> Result<()> {
        ctx.db.delete(id).await
    }
}

use tasks::Task;

/// The queries that [`Reads::after`] checks, in the order of its `stale`.
fn queries() -> [(String, Value); 6] {
    [
        (tasks::count::path(), json!({ "group": 1 })),
        (tasks::count_from::path(), json!({ "group": 1, "from": 6 })),
        (tasks::ranks::path(), json!({ "group": 1 })),
        (tasks::count_filled::path(), json!({ "group": 1 })),
        (tasks::counted_list::path(), json!({ "group": 1 })),
        (tasks::total::path(), json!({})),
    ]
}

/// The last result and read set of each of [`queries`].
struct Reads(Vec<(Value, ReadSet)>);

impl Reads {
    async fn new(t: &TestApp) -> Reads {
        let mut reads = Vec::new();
        for (path, args) in queries() {
            let run = t.app().run_query(&path, args, &Identity::default()).await;
            reads.push((run.result.unwrap(), run.read_set));
        }
        Reads(reads)
    }

    /// The commit at `ts`, the only one since the last call, invalidates exactly the queries with a 1 in `stale`; the
    /// others still have the result a new run gives.
    async fn after(&mut self, t: &TestApp, what: &str, ts: u64, stale: [u8; 6]) {
        let commit = t.app().db().write_log().entries_between(ts - 1, ts).unwrap()[0].clone();
        let now = Reads::new(t).await;
        for (i, (path, _)) in queries().iter().enumerate() {
            let invalidated = self.0[i].1.overlaps(&commit);
            assert_eq!(invalidated, stale[i] == 1, "{what}: {path}");
            assert!(invalidated || self.0[i].0 == now.0[i].0, "{what}: {path} is stale");
        }
        *self = now;
    }
}

#[tokio::test]
async fn only_an_entry_that_enters_or_leaves_changes_a_count() {
    let t = TestApp::new().await.unwrap();
    let a = t.mutation::<tasks::add>((1, 5, "a".to_string())).await.unwrap();
    t.mutation::<tasks::add>((1, 6, "b".to_string())).await.unwrap();
    let c = t.mutation::<tasks::add>((2, 5, "c".to_string())).await.unwrap();
    let mut reads = Reads::new(&t).await;

    // In the order of `queries`: count, count_from, ranks, count_filled, counted_list, total.
    let (_, ts) = t.mutation_ts::<tasks::edit>((a, String::new())).await.unwrap();
    reads.after(&t, "an edit", ts, [0, 0, 0, 1, 1, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::place>((a, 1, 5)).await.unwrap();
    reads.after(&t, "the same key written again", ts, [0, 0, 0, 1, 1, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::place>((a, 1, 7)).await.unwrap();
    reads.after(&t, "another key in the range, which enters the narrower one", ts, [1, 1, 1, 1, 1, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::place>((a, 1, 3)).await.unwrap();
    reads.after(&t, "and leaves it", ts, [1, 1, 1, 1, 1, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::edit>((c, "x".to_string())).await.unwrap();
    reads.after(&t, "an edit outside the range", ts, [0, 0, 0, 0, 0, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::place>((c, 1, 1)).await.unwrap();
    reads.after(&t, "moved into the range", ts, [1, 0, 1, 1, 1, 0]).await;
    let (_, ts) = t.mutation_ts::<tasks::place>((c, 2, 1)).await.unwrap();
    reads.after(&t, "moved out of the range", ts, [1, 0, 1, 1, 1, 0]).await;
    let (d, ts) = t.mutation_ts::<tasks::add>((1, 9, "d".to_string())).await.unwrap();
    reads.after(&t, "an insert", ts, [1, 1, 1, 1, 1, 1]).await;
    let (_, ts) = t.mutation_ts::<tasks::remove>((d,)).await.unwrap();
    reads.after(&t, "a delete", ts, [1, 1, 1, 1, 1, 1]).await;
    let (_, ts) = t.mutation_ts::<tasks::add>((2, 9, "e".to_string())).await.unwrap();
    reads.after(&t, "an insert outside the range", ts, [0, 0, 0, 0, 0, 1]).await;
}

/// Replay the commit that leaves `doc` at `id`, as a follower or a restore does with the primary's journal.
async fn replay(t: &TestApp, id: Id<Task>, doc: Option<&Value>) -> u64 {
    let db = t.app().db();
    let (ts, time) = {
        let snapshot = db.snapshot().await.unwrap();
        (snapshot.ts, snapshot.time)
    };
    let changes = json!([["key_read_tasks", id, doc]]).to_string();
    db.replay(&JournalEntry { ts: ts + 1, time, changes }).await.unwrap()
}

/// The stored document, with `fields` changed.
async fn changed(t: &TestApp, id: Id<Task>, fields: Value) -> Value {
    let doc: Doc<Task> = t.query::<tasks::one>((id,)).await.unwrap().unwrap();
    let mut doc = serde_json::to_value(doc).unwrap();
    doc.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
    doc
}

#[tokio::test]
async fn replayed_commits_tell_edits_from_moves_too() {
    let t = TestApp::new().await.unwrap();
    let a = t.mutation::<tasks::add>((1, 5, "a".to_string())).await.unwrap();
    t.mutation::<tasks::add>((1, 6, "b".to_string())).await.unwrap();
    let mut reads = Reads::new(&t).await;

    let doc = changed(&t, a, json!({ "body": "edited" })).await;
    let ts = replay(&t, a, Some(&doc)).await;
    reads.after(&t, "an edit", ts, [0, 0, 0, 1, 1, 0]).await;
    let doc = changed(&t, a, json!({ "rank": 7 })).await;
    let ts = replay(&t, a, Some(&doc)).await;
    reads.after(&t, "another key", ts, [1, 1, 1, 1, 1, 0]).await;
    let doc = changed(&t, a, json!({ "group": 2 })).await;
    let ts = replay(&t, a, Some(&doc)).await;
    reads.after(&t, "moved out of the range", ts, [1, 1, 1, 1, 1, 0]).await;
    // A creation time that changes is a key that changes, in every index (they all end with it).
    let created = doc["_creationTime"].as_f64().unwrap();
    let doc = changed(&t, a, json!({ "group": 1, "_creationTime": created - 1.0 })).await;
    let ts = replay(&t, a, Some(&doc)).await;
    reads.after(&t, "back, created earlier", ts, [1, 1, 1, 1, 1, 1]).await;
    let ts = replay(&t, a, None).await;
    reads.after(&t, "a delete", ts, [1, 1, 1, 1, 1, 1]).await;
    let ts = replay(&t, a, Some(&doc)).await;
    reads.after(&t, "an insert", ts, [1, 1, 1, 1, 1, 1]).await;
}

/// Over a live connection: the list tells when a commit has been handled, and each commit's reruns are counted.
#[tokio::test]
async fn a_live_count_does_not_rerun_on_edits() {
    let t = TestApp::new().await.unwrap();
    let a = t.mutation::<tasks::add>((1, 5, "a".to_string())).await.unwrap();
    let b = t.mutation::<tasks::add>((1, 6, "b".to_string())).await.unwrap();
    let mut client = Client::new(t.app()).await;
    let count = client.subscribe(1, &tasks::count::path(), json!({ "group": 1 })).await.unwrap();
    let list = client.subscribe(2, &tasks::counted_list::path(), json!({ "group": 1 })).await.unwrap();
    assert_eq!((count, list), (json!(2), json!([2, ["a", "b"]])));
    let reruns = || t.app().subscription_stats().reruns;
    let mut before = reruns();
    // What both show now, and how many of the two ran again for it.
    let mut expect = async |count: Value, list: Value, ran: u64| {
        client.until(|c| c.value(1) == count && c.value(2) == list).await;
        let now = reruns();
        assert_eq!(now - before, ran, "{list}");
        before = now;
    };

    t.mutation::<tasks::edit>((a, "x".to_string())).await.unwrap();
    expect(json!(2), json!([2, ["x", "b"]]), 1).await;
    let c = t.mutation::<tasks::add>((1, 7, "c".to_string())).await.unwrap();
    expect(json!(3), json!([3, ["x", "b", "c"]]), 2).await;
    t.mutation::<tasks::place>((b, 2, 6)).await.unwrap();
    expect(json!(2), json!([2, ["x", "c"]]), 2).await;
    t.mutation::<tasks::place>((b, 1, 4)).await.unwrap();
    expect(json!(3), json!([3, ["b", "x", "c"]]), 2).await;
    t.mutation::<tasks::place>((b, 1, 6)).await.unwrap();
    expect(json!(3), json!([3, ["x", "b", "c"]]), 2).await;
    t.mutation::<tasks::remove>((c,)).await.unwrap();
    expect(json!(2), json!([2, ["x", "b"]]), 2).await;

    // The same with commits from a journal.
    let doc = changed(&t, a, json!({ "body": "y" })).await;
    replay(&t, a, Some(&doc)).await;
    expect(json!(2), json!([2, ["y", "b"]]), 1).await;
    replay(&t, b, None).await;
    expect(json!(1), json!([1, ["y"]]), 2).await;
}
