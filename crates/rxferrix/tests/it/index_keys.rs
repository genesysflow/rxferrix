//! `Query::scan_keys` and `SearchQuery::ids`: the same rows as reading the documents, from the same range.

use rxferrix::db::readset::{ReadSet, SAME_KEY};
use rxferrix::testing::TestApp;
use rxferrix::{FunctionRef, Identity};
use serde_json::json;

// An index's type names the types of all its fields.
#[allow(clippy::type_complexity)]
pub mod notes {
    use std::ops::ControlFlow;

    use rxferrix::prelude::*;

    #[object]
    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum Kind {
        Open,
        Closed,
    }

    #[object]
    #[derive(Clone, Debug, PartialEq)]
    pub struct Spot {
        pub x: i64,
        pub names: Vec<String>,
    }

    #[table(name = "key_notes")]
    #[index(by_kind = [kind, text, score, spot, next])]
    #[index(by_score = [score])]
    #[search_index(search_text, search = text, filter = [kind])]
    #[search_index(inside_text, search = text, filter = [kind], tokenizer = "trigram", diacritics = "keep")]
    pub struct Note {
        pub kind: Kind,
        pub text: String,
        pub score: Option<f64>,
        pub spot: Spot,
        pub next: Option<Id<Note>>,
        pub body: String,
    }

    #[internal_mutation]
    pub async fn add(ctx: &MutationCtx, note: Note) -> Result<Id<Note>> {
        ctx.db.insert(note).await
    }

    /// The three public queries have plain arguments and results: their types would end up in what `codegen.rs` checks.
    fn kind_of(open: Option<bool>) -> Option<Kind> {
        open.map(|open| if open { Kind::Open } else { Kind::Closed })
    }

    fn range(ctx: &QueryCtx, kind: Option<Kind>, desc: bool) -> rxferrix::Query<'_, Note> {
        let order = if desc { Order::Desc } else { Order::Asc };
        let q = ctx.db.query::<Note>();
        let q = q.with_index(Note::by_kind, |q| match kind {
            Some(k) => q.eq(Note::kind, k).gte(Note::text, "b".to_string()),
            None => q,
        });
        q.order(order)
    }

    #[query]
    pub async fn documents(ctx: &QueryCtx, open: Option<bool>, desc: bool, n: usize) -> Result<Vec<String>> {
        let docs = range(ctx, kind_of(open), desc).take(n).await?;
        let row = |d: Doc<Note>| {
            let (id, at) = (d.id, d.creation_time);
            let d = d.value;
            format!("{:?}", (id, at, d.kind, d.text, d.score, d.spot, d.next))
        };
        Ok(docs.into_iter().map(row).collect())
    }

    #[query]
    pub async fn keys(ctx: &QueryCtx, open: Option<bool>, desc: bool, n: usize) -> Result<Vec<String>> {
        let mut out = Vec::new();
        range(ctx, kind_of(open), desc)
            .scan_keys(|k| {
                let row = (
                    k.id()?,
                    k.get(Note::_creation_time)?,
                    k.get(Note::kind)?,
                    k.get(Note::text)?,
                    k.get(Note::score)?,
                    k.get(Note::spot)?,
                    k.get(Note::next)?,
                );
                out.push(format!("{row:?}"));
                Ok(if out.len() == n { ControlFlow::Break(()) } else { ControlFlow::Continue(()) })
            })
            .await?;
        Ok(out)
    }

    /// Stored as thousandths.
    mod thousandths {
        pub fn serialize<S: serde::Serializer>(value: &i64, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_i64(value * 1000)
        }
        pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
            <i64 as serde::Deserialize>::deserialize(d).map(|n| n / 1000)
        }
    }

    #[table(name = "key_coded")]
    #[index(by_coded = [coded, large])]
    pub struct Coded {
        #[serde(with = "thousandths")]
        #[ts(type = "number")]
        pub coded: i64,
        pub large: u64,
    }

    /// `large` of every entry, then `coded`.
    #[internal_mutation]
    pub async fn read_coded(ctx: &MutationCtx, large: u64, coded: bool) -> Result<Vec<u64>> {
        ctx.db.insert(Coded { coded: 1, large }).await?;
        let mut out = Vec::new();
        let q = ctx.db.query::<Coded>().with_index(Coded::by_coded, |q| q.eq(Coded::coded, 1));
        q.scan_keys(|k| {
            out.push(k.get(Coded::large)?);
            if coded {
                k.get(Coded::coded)?;
            }
            Ok(ControlFlow::Continue(()))
        })
        .await?;
        Ok(out)
    }

    #[internal_query]
    pub async fn body_from_key(ctx: &QueryCtx) -> Result<()> {
        let q = ctx.db.query::<Note>().with_index(Note::by_score, |q| q);
        q.scan_keys(|k| k.get(Note::body).map(|_| ControlFlow::Continue(()))).await
    }

    #[internal_query]
    pub async fn filtered(ctx: &QueryCtx) -> Result<()> {
        ctx.db.query::<Note>().filter(|_| true).scan_keys(|_| Ok(ControlFlow::Continue(()))).await
    }

    #[internal_query]
    pub async fn found(ctx: &QueryCtx, text: String, kind: Option<Kind>) -> Result<(Vec<Id<Note>>, Vec<Id<Note>>)> {
        let search = || {
            ctx.db.query::<Note>().with_search_index(Note::search_text, |q| {
                let q = q.search(Note::text, &text);
                match kind {
                    Some(k) => q.eq(Note::kind, k),
                    None => q,
                }
            })
        };
        let (mut paged, mut opts) = (Vec::new(), PaginationOpts::first(1_000));
        loop {
            let p = search().paginate(opts).await?;
            paged.extend(p.page.iter().map(|d| d.id));
            if p.is_done {
                let ids = search().ids().await?;
                // The same without an order, and the first of them.
                let unranked = search().unranked_ids(usize::MAX).await?;
                let mut sorted = [ids.clone(), unranked.clone()];
                sorted.iter_mut().for_each(|ids| ids.sort());
                assert!(sorted[0] == sorted[1], "other ids without an order");
                for n in [0, 1, 700] {
                    let some = search().unranked_ids(n).await?;
                    assert!(some[..] == unranked[..n.min(unranked.len())], "other ids with a limit");
                }
                return Ok((ids, paged));
            }
            opts = PaginationOpts::after(p.continue_cursor, 1_000);
        }
    }

    #[query]
    pub async fn found_ids(ctx: &QueryCtx, text: String, open: bool) -> Result<Vec<String>> {
        let kind = if open { Kind::Open } else { Kind::Closed };
        let q = ctx.db.query::<Note>();
        let q = q.with_search_index(Note::search_text, |q| q.search(Note::text, text).eq(Note::kind, kind));
        Ok(q.ids().await?.iter().map(|id| id.to_string()).collect())
    }

    /// The texts with `part` in them according to the index, and according to the documents.
    #[internal_query]
    pub async fn inside(ctx: &QueryCtx, part: String, kind: Kind) -> Result<(Vec<String>, Vec<String>)> {
        let q = ctx.db.query::<Note>();
        let q = q.with_search_index(Note::inside_text, |q| q.contains(Note::text, &part).eq(Note::kind, kind));
        let mut found = Vec::new();
        for id in q.ids().await? {
            found.extend(ctx.db.get(id).await?.map(|d| d.value.text));
        }
        let all = ctx.db.query::<Note>().collect().await?;
        let has = |d: &Doc<Note>| d.kind == kind && d.text.to_lowercase().contains(&part.to_lowercase());
        let mut expected: Vec<_> = all.into_iter().filter(has).map(|d| d.value.text).collect();
        found.sort();
        expected.sort();
        Ok((found, expected))
    }

    #[internal_query]
    pub async fn inside_words(ctx: &QueryCtx) -> Result<Vec<Id<Note>>> {
        let q = ctx.db.query::<Note>();
        q.with_search_index(Note::search_text, |q| q.contains(Note::text, "word")).ids().await
    }

    /// Many at once, all with the word `common`.
    #[internal_mutation]
    pub async fn fill(ctx: &MutationCtx, n: usize) -> Result<()> {
        for i in 0..n {
            let kind = if i % 3 == 0 { Kind::Open } else { Kind::Closed };
            let text = format!("common {}", "word ".repeat(i % 7));
            let spot = Spot { x: 0, names: vec![] };
            ctx.db.insert(Note { kind, text, score: Some(i as f64), spot, next: None, body: String::new() }).await?;
        }
        Ok(())
    }
}

use notes::{Kind, Note, Spot};

async fn filled() -> TestApp {
    let t = TestApp::new().await.unwrap();
    let texts = ["", "a", "b", "b\0", "b\0c", "\0", "bü", "日本", "b\u{ff}", "z z"];
    let scores = [None, Some(-1.5), Some(0.0), Some(3.0), Some(1e300)];
    let mut next = None;
    for i in 0..300usize {
        let note = Note {
            kind: if i * 7 % 3 == 0 { Kind::Open } else { Kind::Closed },
            text: texts[i * 13 % texts.len()].into(),
            score: scores[i * 11 % scores.len()],
            spot: Spot { x: i as i64 % 4 - 2, names: vec![texts[i % 10].into(); i % 3] },
            next,
            body: "body".into(),
        };
        let id = t.mutation::<notes::add>((note,)).await.unwrap();
        next = (i % 5 > 0).then_some(id);
    }
    t
}

#[tokio::test]
async fn keys_hold_what_the_documents_do() {
    let t = filled().await;
    for open in [None, Some(true), Some(false)] {
        for desc in [false, true] {
            // Around the sizes of the first batches, and all.
            for n in [1, 63, 64, 65, 10_000] {
                let args = (open, desc, n);
                let documents = t.query::<notes::documents>(args).await.unwrap();
                assert_eq!(t.query::<notes::keys>(args).await.unwrap(), documents, "{args:?}");
                let args = json!({ "open": open, "desc": desc, "n": n });
                let run = async |path: &str| {
                    let run = t.app().run_query(path, args.clone(), &Identity::default()).await;
                    run.result.unwrap();
                    run.read_set
                };
                let read = run(&notes::keys::path()).await;
                assert!(!read.is_empty());
                assert!(read.ranges().all(|(id, _)| id & SAME_KEY == 0), "it read a document: {args}");
                // A scan of the documents reads the same range, and the documents in it.
                let keys = |read: &ReadSet| -> Vec<_> {
                    read.ranges().filter(|(id, _)| id & SAME_KEY == 0).map(|(id, range)| (id, range.clone())).collect()
                };
                let documents = run(&notes::documents::path()).await;
                assert_eq!(keys(&read), keys(&documents), "the same range: {args}");
                assert_eq!(documents.ranges().count(), 2 * read.ranges().count(), "{args}");
            }
        }
    }
}

#[tokio::test]
async fn what_needs_documents_fails() {
    let t = filled().await;
    let error = t.query::<notes::body_from_key>(()).await.unwrap_err();
    assert!(format!("{error:#}").contains("`body` is not a field of index `by_score`"), "{error:#}");
    let error = t.query::<notes::filtered>(()).await.unwrap_err();
    assert!(format!("{error:#}").contains("can't be combined with filter"), "{error:#}");
}

#[tokio::test]
async fn values_a_key_holds_in_another_form_fail() {
    let t = TestApp::new().await.unwrap();
    let max = i64::MAX as u64;
    assert_eq!(t.mutation::<notes::read_coded>((max, false)).await.unwrap(), [max]);
    let error = t.mutation::<notes::read_coded>((max, true)).await.unwrap_err();
    assert!(format!("{error:#}").contains("`coded` has its own serialization"), "{error:#}");
    let error = t.mutation::<notes::read_coded>((max + 1, false)).await.unwrap_err();
    assert!(format!("{error:#}").contains("reading `large`"), "{error:#}");
}

#[tokio::test]
async fn search_ids_are_all_matches_in_order() {
    let t = TestApp::new().await.unwrap();
    t.mutation::<notes::fill>((2_500,)).await.unwrap();
    for (text, kind, n) in [
        ("common", None, 2_500),
        ("common", Some(Kind::Open), 834),
        ("word comm", None, 2_142),
        ("nothing", None, 0),
        ("!", None, 0),
    ] {
        let (ids, paged) = t.query::<notes::found>((text.to_string(), kind)).await.unwrap();
        assert_eq!((ids.len(), &ids), (n, &paged), "{text} {kind:?}");
    }
}

#[tokio::test]
async fn a_search_for_ids_depends_on_its_part_of_the_index() {
    let t = TestApp::new().await.unwrap();
    t.mutation::<notes::fill>((10,)).await.unwrap();
    let args = json!({ "text": "common", "open": true });
    let run = t.app().run_query(&notes::found_ids::path(), args, &Identity::default()).await;
    assert_eq!(run.result.unwrap().as_array().unwrap().len(), 4);
    let note = |kind| Note {
        kind,
        text: "common".into(),
        score: None,
        spot: Spot { x: 0, names: vec![] },
        next: None,
        body: String::new(),
    };
    for (kind, stale) in [(Kind::Closed, false), (Kind::Open, true)] {
        let (_, ts) = t.mutation_ts::<notes::add>((note(kind),)).await.unwrap();
        let commit = t.app().db().write_log().entries_between(ts - 1, ts).unwrap()[0].clone();
        assert_eq!(run.read_set.overlaps(&commit), stale, "{kind:?}");
    }
}

#[tokio::test]
async fn contains_finds_the_text_as_it_is() {
    let t = TestApp::new().await.unwrap();
    let pieces =
        ["One owner", ", ", "owner", " ", "one", "\"quoted\"", " AND ", "(50%)", "Grün", "日本語", "\n", "*", "-"];
    let mut n = 1usize;
    for i in 0..400 {
        let mut text = String::new();
        for _ in 0..8 {
            n = n.wrapping_mul(1_103_515_245).wrapping_add(12_345) % (1 << 31);
            text += pieces[(n >> 16) % pieces.len()];
        }
        let kind = if i % 2 == 0 { Kind::Open } else { Kind::Closed };
        let spot = Spot { x: 0, names: vec![] };
        let note = Note { kind, text, score: None, spot, next: None, body: String::new() };
        t.mutation::<notes::add>((note,)).await.unwrap();
    }
    let mut hits = 0;
    for part in [
        "one owner",
        "owner, o",
        "er o",
        "\"quoted\" and ",
        "\"*\"",
        "(50%)",
        "%) ",
        "grün",
        "grun",
        "日本語",
        "\n\n\n",
        "ü日本",
        "AND NOT",
        "* - *",
        "ONE OWNER, ONE OWNER",
    ] {
        for kind in [Kind::Open, Kind::Closed] {
            let (found, expected) = t.query::<notes::inside>((part.to_string(), kind)).await.unwrap();
            assert_eq!(found, expected, "{part:?}");
            hits += found.len();
        }
    }
    assert!(hits > 500, "{hits}");

    let error = t.query::<notes::inside>(("on".to_string(), Kind::Open)).await.unwrap_err();
    assert!(format!("{error:#}").contains("at least 3 characters"), "{error:#}");
    let error = t.query::<notes::inside_words>(()).await.unwrap_err();
    assert!(format!("{error:#}").contains("tokenizer = \"trigram\""), "{error:#}");
}
