//! Index keys of chrono `DateTime` fields (`Shape::Timestamp`) order by the instant, not by the RFC 3339 text:
//! fractions of a second (`22:00:00Z` before `22:00:00.500Z`), offsets (`23:00:00+02:00` is `21:00:00Z`), optional
//! ones (missing, then null, then the instants), in compound indexes, ranges, pagination, read sets and aggregates,
//! and a database written with text keys is re-keyed when it is opened.

use chrono::{DateTime, FixedOffset, Utc};
use rxferrix::db::readset::ReadSet;
use rxferrix::testing::TestApp;
use rxferrix::{FunctionRef, Identity, PaginationOpts};
use serde_json::{Value, json};

pub mod orders {
    use chrono::{DateTime, FixedOffset, Utc};
    use rxferrix::prelude::*;

    #[table(name = "dt_orders")]
    #[index(by_placed = [placed_at])]
    #[index(by_shop_placed = [shop, placed_at])]
    #[index(by_local = [local_at])]
    #[index(by_shipped = [shipped_at])]
    #[index(by_delivered = [delivered_at])]
    #[aggregate(amount_by_placed, group = [placed_at], sum = [amount])]
    pub struct Purchase {
        pub label: String,
        pub shop: String,
        pub amount: i64,
        pub placed_at: DateTime<Utc>,
        pub local_at: DateTime<FixedOffset>,
        pub shipped_at: Option<DateTime<Utc>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub delivered_at: Option<DateTime<Utc>>,
    }

    #[object]
    pub struct NewOrder {
        pub label: String,
        pub shop: String,
        pub amount: i64,
        pub placed_at: DateTime<Utc>,
        pub local_at: DateTime<FixedOffset>,
        pub shipped_at: Option<DateTime<Utc>>,
        pub delivered_at: Option<DateTime<Utc>>,
    }

    /// Inserts the orders in order, in one transaction. Internal: its argument type stays out of the generated client
    /// (`codegen::generates_from_the_real_registry`).
    #[internal_mutation]
    pub async fn add(ctx: &MutationCtx, orders: Vec<NewOrder>) -> Result<()> {
        for o in orders {
            ctx.db
                .insert(Purchase {
                    label: o.label,
                    shop: o.shop,
                    amount: o.amount,
                    placed_at: o.placed_at,
                    local_at: o.local_at,
                    shipped_at: o.shipped_at,
                    delivered_at: o.delivered_at,
                })
                .await?;
        }
        Ok(())
    }

    fn labels(docs: Vec<Doc<Purchase>>) -> Vec<String> {
        docs.into_iter().map(|d| d.value.label).collect()
    }

    fn order(desc: bool) -> Order {
        if desc { Order::Desc } else { Order::Asc }
    }

    /// The orders placed in `[from, to)` (either bound optional).
    #[query]
    pub async fn placed(
        ctx: &QueryCtx,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        desc: bool,
    ) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_placed, |r| match (from, to) {
            (Some(f), Some(t)) => r.gte(Purchase::placed_at, f).lt(Purchase::placed_at, t),
            (Some(f), None) => r.gte(Purchase::placed_at, f),
            (None, Some(t)) => r.lt(Purchase::placed_at, t),
            (None, None) => r,
        });
        Ok(labels(q.order(order(desc)).collect().await?))
    }

    /// The orders placed exactly at `at`.
    #[query]
    pub async fn placed_at(ctx: &QueryCtx, at: DateTime<Utc>) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_placed, |r| r.eq(Purchase::placed_at, at));
        Ok(labels(q.collect().await?))
    }

    /// A shop's orders placed in `[from, to)`.
    #[query]
    pub async fn shop_placed(
        ctx: &QueryCtx,
        shop: String,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        desc: bool,
    ) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_shop_placed, |r| {
            r.eq(Purchase::shop, shop).gte(Purchase::placed_at, from).lt(Purchase::placed_at, to)
        });
        Ok(labels(q.order(order(desc)).collect().await?))
    }

    /// One page of the orders placed in `[from, to)`.
    #[query]
    pub async fn placed_page(
        ctx: &QueryCtx,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        desc: bool,
        pagination_opts: PaginationOpts,
    ) -> Result<PaginationResult<Doc<Purchase>>> {
        ctx.db
            .query::<Purchase>()
            .with_index(Purchase::by_placed, |r| r.gte(Purchase::placed_at, from).lt(Purchase::placed_at, to))
            .order(order(desc))
            .paginate(pagination_opts)
            .await
    }

    /// Every order by `local_at`.
    #[query]
    pub async fn by_local(ctx: &QueryCtx, desc: bool) -> Result<Vec<String>> {
        Ok(labels(ctx.db.query::<Purchase>().with_index(Purchase::by_local, |r| r).order(order(desc)).collect().await?))
    }

    /// The orders whose `local_at` is the instant `at` (in whatever offset), or after it with `after`.
    #[query]
    pub async fn local(ctx: &QueryCtx, at: DateTime<FixedOffset>, after: bool) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_local, |r| {
            if after { r.gt(Purchase::local_at, at) } else { r.eq(Purchase::local_at, at) }
        });
        Ok(labels(q.collect().await?))
    }

    /// Every order by `shipped_at` (null first).
    #[query]
    pub async fn by_shipped(ctx: &QueryCtx) -> Result<Vec<String>> {
        Ok(labels(ctx.db.query::<Purchase>().with_index(Purchase::by_shipped, |r| r).collect().await?))
    }

    /// The orders shipped after `at`.
    #[query]
    pub async fn shipped_after(ctx: &QueryCtx, at: DateTime<Utc>) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_shipped, |r| r.gt(Purchase::shipped_at, Some(at)));
        Ok(labels(q.collect().await?))
    }

    /// Every order by `delivered_at` (missing first).
    #[query]
    pub async fn by_delivered(ctx: &QueryCtx) -> Result<Vec<String>> {
        Ok(labels(ctx.db.query::<Purchase>().with_index(Purchase::by_delivered, |r| r).collect().await?))
    }

    /// The orders delivered in `[from, to]`.
    #[query]
    pub async fn delivered_between(ctx: &QueryCtx, from: DateTime<Utc>, to: DateTime<Utc>) -> Result<Vec<String>> {
        let q = ctx.db.query::<Purchase>().with_index(Purchase::by_delivered, |r| {
            r.gte(Purchase::delivered_at, Some(from)).lte(Purchase::delivered_at, Some(to))
        });
        Ok(labels(q.collect().await?))
    }

    /// The total amount of the orders placed in `[from, to)`, from the aggregate.
    #[query]
    pub async fn amount_between(ctx: &QueryCtx, from: DateTime<Utc>, to: DateTime<Utc>) -> Result<i64> {
        let v = ctx
            .db
            .aggregate(Purchase::amount_by_placed)
            .sum_over(|g| g.gte(Purchase::placed_at, from).lt(Purchase::placed_at, to))
            .await?;
        Ok(v.sum_i64(Purchase::amount).unwrap_or(0))
    }

    /// The aggregate's groups from `from` on, in order: each group's value read back as a `DateTime`.
    #[query]
    pub async fn groups_from(ctx: &QueryCtx, from: DateTime<Utc>) -> Result<Vec<DateTime<Utc>>> {
        let groups = ctx
            .db
            .aggregate(Purchase::amount_by_placed)
            .groups(|g| g.gte(Purchase::placed_at, from), Order::Asc, 100)
            .await?;
        Ok(groups.into_iter().map(|g| serde_json::from_value(g.group[0].clone()).unwrap()).collect())
    }
}

use orders::*;

fn utc(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

fn fixed(s: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(s).unwrap()
}

/// An order of shop `s`, amount 1, placed at `placed` (also its `local_at`), never shipped nor delivered.
fn new_order(label: &str, placed: &str) -> NewOrder {
    NewOrder {
        label: label.into(),
        shop: "s".into(),
        amount: 1,
        placed_at: utc(placed),
        local_at: fixed(placed),
        shipped_at: None,
        delivered_at: None,
    }
}

const FROM: &str = "2026-11-29T22:00:00Z";
const TO: &str = "2026-11-30T22:00:00Z";

/// Orders around the window `[FROM, TO)`, inserted out of order; returns the labels inside it, in time order.
async fn seed(t: &TestApp) -> Vec<String> {
    let orders = vec![
        new_order("end_half", "2026-11-30T22:00:00.500Z"),
        new_order("mid", "2026-11-30T12:00:00Z"),
        new_order("before", "2026-11-29T21:59:59.999Z"),
        new_order("last", "2026-11-30T21:59:59.999999999Z"),
        new_order("end", TO),
        new_order("start_half", "2026-11-29T22:00:00.5Z"),
        new_order("start", FROM),
        new_order("other_shop", "2026-11-30T21:00:00.25Z"),
    ];
    let mut orders = orders;
    let other = orders.iter_mut().find(|o| o.label == "other_shop").unwrap();
    other.shop = "t".into();
    t.mutation::<add>((orders,)).await.unwrap();
    ["start", "start_half", "mid", "other_shop", "last"].map(String::from).to_vec()
}

fn rev(v: &[String]) -> Vec<String> {
    v.iter().rev().cloned().collect()
}

async fn placed_in(t: &TestApp, from: Option<&str>, to: Option<&str>, desc: bool) -> Vec<String> {
    t.query::<placed>((from.map(utc), to.map(utc), desc)).await.unwrap()
}

#[tokio::test]
async fn fractional_seconds_order_by_instant_around_range_bounds() {
    let t = TestApp::new().await.unwrap();
    let inside = seed(&t).await;
    assert_eq!(placed_in(&t, Some(FROM), Some(TO), false).await, inside);
    assert_eq!(placed_in(&t, Some(FROM), Some(TO), true).await, rev(&inside));
    assert_eq!(placed_in(&t, Some(TO), None, false).await, ["end", "end_half"]);
    let all = ["before", "start", "start_half", "mid", "other_shop", "last", "end", "end_half"];
    assert_eq!(placed_in(&t, None, None, false).await, all);
    assert_eq!(placed_in(&t, None, Some(FROM), false).await, ["before"]);

    // Equality finds the document whatever its fraction.
    for (label, at) in [("end", TO), ("end_half", "2026-11-30T22:00:00.5Z"), ("start", FROM)] {
        assert_eq!(t.query::<placed_at>((utc(at),)).await.unwrap(), [label], "{at}");
    }

    // The aggregate grouped by the time: its ranges and its groups in time order, read back as `DateTime`s.
    assert_eq!(t.query::<amount_between>((utc(FROM), utc(TO))).await.unwrap(), 5);
    assert_eq!(t.query::<amount_between>((utc(TO), utc("2026-12-01T00:00:00Z"))).await.unwrap(), 2);
    let groups = t.query::<groups_from>((utc("2026-11-30T21:59:59Z"),)).await.unwrap();
    assert_eq!(
        groups,
        ["2026-11-30T21:59:59.999999999Z", TO, "2026-11-30T22:00:00.500Z"].map(utc),
        "the instants, in order"
    );
    assert!(t.app().db().verify_indexes().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_timestamp_after_an_equality_in_a_compound_index() {
    let t = TestApp::new().await.unwrap();
    let inside = seed(&t).await;
    let in_s: Vec<String> = inside.iter().filter(|l| *l != "other_shop").cloned().collect();
    assert_eq!(t.query::<shop_placed>(("s".to_string(), utc(FROM), utc(TO), false)).await.unwrap(), in_s);
    assert_eq!(t.query::<shop_placed>(("s".to_string(), utc(FROM), utc(TO), true)).await.unwrap(), rev(&in_s));
    assert_eq!(t.query::<shop_placed>(("t".to_string(), utc(FROM), utc(TO), false)).await.unwrap(), ["other_shop"]);
    let after_to = utc("2026-12-01T00:00:00Z");
    assert_eq!(t.query::<shop_placed>(("s".to_string(), utc(TO), after_to, false)).await.unwrap(), ["end", "end_half"]);
}

#[tokio::test]
async fn offsets_naming_the_same_instant_sort_together() {
    let t = TestApp::new().await.unwrap();
    let mut orders = Vec::new();
    for (label, local) in [
        ("utc_21", "2026-11-30T21:00:00Z"),
        ("plus2_2030", "2026-11-30T22:30:00+02:00"),
        ("minus1_2145", "2026-11-30T20:45:00-01:00"),
        ("plus2_21", "2026-11-30T23:00:00+02:00"),
        ("minus5_2100_half", "2026-11-30T16:00:00.5-05:00"),
    ] {
        let mut o = new_order(label, "2026-11-30T00:00:00Z");
        o.local_at = fixed(local);
        orders.push(o);
    }
    t.mutation::<add>((orders,)).await.unwrap();
    // By instant: 20:30Z, then the two at 21:00Z in creation order, then 21:00:00.5Z and 21:45Z.
    let expected = ["plus2_2030", "utc_21", "plus2_21", "minus5_2100_half", "minus1_2145"];
    assert_eq!(t.query::<by_local>((false,)).await.unwrap(), expected);
    assert_eq!(t.query::<by_local>((true,)).await.unwrap(), expected.iter().rev().copied().collect::<Vec<_>>());
    // Equality is on the instant, in any offset.
    for at in ["2026-11-30T21:00:00Z", "2026-11-30T23:00:00+02:00", "2026-11-30T12:00:00-09:00"] {
        assert_eq!(t.query::<local>((fixed(at), false)).await.unwrap(), ["utc_21", "plus2_21"], "{at}");
    }
    assert_eq!(t.query::<local>((fixed("2026-11-30T22:00:00+01:00"), true)).await.unwrap(), expected[3..]);
}

#[tokio::test]
async fn optional_timestamps_sort_missing_then_null_then_by_instant() {
    let t = TestApp::new().await.unwrap();
    let mut orders = Vec::new();
    for (label, shipped, delivered) in [
        ("a", Some("2026-11-30T22:00:01Z"), Some("2026-12-01T08:00:00Z")),
        ("b", None, None),
        ("c", Some("2026-11-30T22:00:00.25Z"), Some("2026-12-01T08:00:00.75Z")),
        ("d", Some("2026-11-30T22:00:00Z"), None),
        ("e", None, Some("2026-12-01T07:59:59.5Z")),
    ] {
        let mut o = new_order(label, "2026-11-30T00:00:00Z");
        o.shipped_at = shipped.map(utc);
        o.delivered_at = delivered.map(utc);
        orders.push(o);
    }
    t.mutation::<add>((orders,)).await.unwrap();
    // `shipped_at` is null when unset: nulls first, then the instants.
    assert_eq!(t.query::<by_shipped>(()).await.unwrap(), ["b", "e", "d", "c", "a"]);
    assert_eq!(t.query::<shipped_after>((utc("2026-11-30T22:00:00Z"),)).await.unwrap(), ["c", "a"]);
    // `delivered_at` is left out when unset: missing first, then the instants.
    assert_eq!(t.query::<by_delivered>(()).await.unwrap(), ["b", "d", "e", "a", "c"]);
    let (from, to) = (utc("2026-12-01T08:00:00Z"), utc("2026-12-01T08:00:00.75Z"));
    assert_eq!(t.query::<delivered_between>((from, to)).await.unwrap(), ["a", "c"]);
    assert!(t.app().db().verify_indexes().await.unwrap().is_empty());
}

#[tokio::test]
async fn pagination_crosses_the_boundary_in_instant_order() {
    let t = TestApp::new().await.unwrap();
    let inside = seed(&t).await;
    for desc in [false, true] {
        let expected = if desc { rev(&inside) } else { inside.clone() };
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let opts = PaginationOpts { num_items: 2, cursor: cursor.clone(), end_cursor: None };
            let p = t.query::<placed_page>((utc(FROM), utc(TO), desc, opts)).await.unwrap();
            seen.extend(p.page.iter().map(|d| d.label.clone()));
            if p.is_done {
                break;
            }
            cursor = Some(p.continue_cursor);
        }
        assert_eq!(seen, expected, "desc = {desc}");
    }
}

/// Inserts an order placed at `at`: whether its commit touches a key `read_set` read.
async fn writes_into(t: &TestApp, read_set: &ReadSet, label: &str, at: &str) -> bool {
    let (_, ts) = t.mutation_ts::<add>((vec![new_order(label, at)],)).await.unwrap();
    let entries = t.app().db().write_log().entries_between(ts - 1, ts).unwrap();
    assert_eq!(entries.len(), 1);
    read_set.overlaps(&entries[0])
}

#[tokio::test]
async fn a_write_inside_a_timestamp_range_reruns_the_query() {
    let t = TestApp::new().await.unwrap();
    seed(&t).await;
    let args = json!({ "from": TO, "to": "2026-11-30T23:00:00Z", "desc": false });
    let run = t.app().run_query(&placed::path(), args.clone(), &Identity::default()).await;
    let first = run.result.unwrap();
    let read_set = run.read_set;

    // Inside the range, a quarter of a second after its start: the query must rerun.
    assert!(writes_into(&t, &read_set, "new_inside", "2026-11-30T22:00:00.250Z").await, "a write inside the range");
    // Before or after it: it need not.
    assert!(!writes_into(&t, &read_set, "new_before", "2026-11-30T21:59:59.750Z").await, "a write before the range");
    assert!(!writes_into(&t, &read_set, "new_after", "2026-11-30T23:00:00.001Z").await, "a write after the range");

    assert_eq!(first, json!(["end", "end_half"]));
    let run = t.app().run_query(&placed::path(), args, &Identity::default()).await;
    assert_eq!(run.result.unwrap(), json!(["end", "new_inside", "end_half"]));
}

/// Rewrites the index entries and aggregate groups of `dt_orders` as the text encoding (key encoding v3 and older)
/// wrote them, and makes the database look like one written with `version` (2: also rebuilds every index first).
fn rewrite_as_text_keys(conn: &rusqlite::Connection, version: i64) {
    let table: u32 =
        conn.query_row("SELECT table_number FROM _tables WHERE name = 'dt_orders'", [], |r| r.get(0)).unwrap();
    let docs: Vec<(Vec<u8>, Value)> = conn
        .prepare("SELECT id, json FROM documents WHERE table_number = ?1")
        .unwrap()
        .query_map([table], |r| Ok((r.get(0)?, serde_json::from_str(&r.get::<_, String>(1)?).unwrap())))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let indexes: Vec<(u32, Vec<String>)> = conn
        .prepare("SELECT index_id, fields FROM _indexes WHERE table_number = ?1 AND name != 'by_id'")
        .unwrap()
        .query_map([table], |r| Ok((r.get(0)?, serde_json::from_str(&r.get::<_, String>(1)?).unwrap())))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for (index_id, fields) in &indexes {
        conn.execute("DELETE FROM index_entries WHERE index_id = ?1", [index_id]).unwrap();
        for (id, doc) in &docs {
            let mut key = Vec::new();
            for f in rxferrix::keys::index_key_fields(fields) {
                rxferrix::keys::encode_opt(doc.get(&f), &mut key);
            }
            key.extend_from_slice(id);
            conn.execute(
                "INSERT INTO index_entries (index_id, key, rid) VALUES (?1, ?2, (SELECT rid FROM documents WHERE id = ?3))",
                rusqlite::params![index_id, key, id],
            )
            .unwrap();
        }
    }
    // The aggregate: one group per order (their times differ), keyed by the text, under v3's definition.
    let (agg, definition): (u32, String) = conn
        .query_row(
            "SELECT agg_id, definition FROM _aggregates WHERE table_number = ?1 AND name = 'amount_by_placed'",
            [table],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    conn.execute("DELETE FROM aggregate_values WHERE agg_id = ?1", [agg]).unwrap();
    for (_, doc) in &docs {
        let key = rxferrix::keys::encode(&doc["placedAt"]);
        conn.execute(
            "INSERT INTO aggregate_values (agg_id, key, count, sums) VALUES (?1, ?2, 1, ?3)",
            rusqlite::params![agg, key, json!([doc["amount"]]).to_string()],
        )
        .unwrap();
    }
    // v3's definition: the group and sum fields only.
    let mut definition: serde_json::Map<String, Value> = serde_json::from_str(&definition).unwrap();
    definition.retain(|k, _| k == "groupFields" || k == "sumFields");
    assert_eq!(Value::Object(definition.clone()), json!({ "groupFields": ["placedAt"], "sumFields": ["amount"] }));
    conn.execute(
        "UPDATE _aggregates SET definition = ?1 WHERE agg_id = ?2",
        rusqlite::params![Value::Object(definition).to_string(), agg],
    )
    .unwrap();
    // v3 had no record of how each index keyed its fields.
    let columns: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_info('_indexes')")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for column in columns.iter().filter(|c| !["index_id", "table_number", "name", "fields"].contains(&c.as_str())) {
        conn.execute(&format!("ALTER TABLE _indexes DROP COLUMN {column}"), []).unwrap();
    }
    conn.execute("UPDATE _meta SET v = ?1 WHERE k = 'key_encoding'", [version]).unwrap();
}

#[tokio::test]
async fn text_keys_written_before_the_fix_are_rekeyed_on_open() {
    for version in [3, 2] {
        rekeyed_on_open(version).await;
    }
}

async fn rekeyed_on_open(version: i64) {
    let t = TestApp::new().await.unwrap();
    let inside = seed(&t).await;
    let conn = rusqlite::Connection::open(t.dir().join("data.db")).unwrap();
    rewrite_as_text_keys(&conn, version);
    drop(conn);

    let t = t.restart().await.unwrap();
    assert!(
        t.app().db().verify_indexes().await.unwrap().is_empty(),
        "v{version}: the indexes and aggregates were re-keyed"
    );
    let conn = rusqlite::Connection::open(t.dir().join("data.db")).unwrap();
    let stored: i64 = conn.query_row("SELECT v FROM _meta WHERE k = 'key_encoding'", [], |r| r.get(0)).unwrap();
    assert_eq!(stored as u64, rxferrix::keys::KEY_ENCODING_VERSION);
    drop(conn);

    assert_eq!(placed_in(&t, Some(FROM), Some(TO), false).await, inside);
    assert_eq!(placed_in(&t, Some(TO), None, false).await, ["end", "end_half"]);
    assert_eq!(t.query::<placed_at>((utc("2026-11-30T22:00:00.5Z"),)).await.unwrap(), ["end_half"]);
    let in_s: Vec<String> = inside.iter().filter(|l| *l != "other_shop").cloned().collect();
    assert_eq!(t.query::<shop_placed>(("s".to_string(), utc(FROM), utc(TO), false)).await.unwrap(), in_s);
    assert_eq!(t.query::<amount_between>((utc(FROM), utc(TO))).await.unwrap(), 5);

    // Written after the restart: keyed like the rest.
    t.mutation::<add>((vec![new_order("late", "2026-11-30T22:00:00.001Z")],)).await.unwrap();
    assert_eq!(placed_in(&t, Some(TO), None, false).await, ["end", "late", "end_half"]);
    assert!(t.app().db().verify_indexes().await.unwrap().is_empty());
}
