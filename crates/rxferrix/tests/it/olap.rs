//! The analytics copy (`rxferrix::olap`, feature `olap`): typed columns, batches of inserts, patches and deletes, the
//! copy matching the live data, restarts, rebuilds (restore, journal gap, shape change, falling behind) and queries
//! while they run, journal trimming, lag, query slots, and the sandbox around `ctx.olap`.
#![cfg(feature = "olap")]

use std::collections::BTreeMap;
use std::time::Duration;

use rxferrix::olap::OlapOptions;
use rxferrix::testing::TestApp;
use rxferrix::{AppOptions, Error, UserError};
use serde_json::{Value, json};

pub mod fns {
    use rxferrix::prelude::*;
    use serde_json::{Value, json};

    #[object]
    #[derive(Clone, Debug, PartialEq)]
    /// Not in alphabetical order: the struct column keeps declaration order.
    pub struct Address {
        pub zip: Option<String>,
        pub city: String,
    }

    #[object]
    #[derive(Clone, Debug, PartialEq)]
    pub enum Tier {
        Free,
        Pro,
    }

    #[table(name = "olap_orders")]
    #[derive(PartialEq)]
    pub struct Order {
        pub customer: String,
        pub amount: f64,
        pub quantity: i64,
        pub paid: bool,
        pub note: Option<String>,
        pub tags: Vec<String>,
        pub address: Address,
        pub tier: Tier,
        pub receipt: Option<Bytes>,
        pub extra: Value,
    }

    pub fn order(customer: &str, amount: f64, quantity: i64) -> Order {
        Order {
            customer: customer.into(),
            amount,
            quantity,
            paid: quantity % 2 == 0,
            note: (quantity % 3 == 0).then(|| format!("note {quantity}")),
            tags: vec!["a".into(), format!("q{quantity}")],
            address: Address { zip: None, city: format!("city-{customer}") },
            tier: if amount > 50.0 { Tier::Pro } else { Tier::Free },
            receipt: Some(Bytes::new(vec![1, 2, 3])),
            extra: json!({ "k": quantity }),
        }
    }

    #[internal_mutation]
    pub async fn add(ctx: &MutationCtx, customer: String, amount: f64, quantity: i64) -> Result<Id<Order>> {
        ctx.db.insert(order(&customer, amount, quantity)).await
    }

    #[internal_mutation]
    pub async fn set_amount(ctx: &MutationCtx, id: Id<Order>, amount: f64) -> Result<()> {
        ctx.db.patch(id, json!({ "amount": amount })).await
    }

    #[internal_mutation]
    pub async fn remove(ctx: &MutationCtx, id: Id<Order>) -> Result<()> {
        ctx.db.delete(id).await
    }

    #[internal_action]
    pub async fn sql(ctx: &ActionCtx, sql: String, params: Vec<Value>) -> Result<Value> {
        let params = params
            .into_iter()
            .map(|p| match p {
                Value::Number(n) if n.is_i64() => n.as_i64().unwrap().into(),
                Value::Number(n) if n.is_u64() => n.as_u64().unwrap().into(),
                Value::Number(n) => n.as_f64().unwrap().into(),
                Value::String(s) => s.into(),
                Value::Bool(b) => b.into(),
                _ => rxferrix::olap::OlapValue::Null,
            })
            .collect::<Vec<rxferrix::olap::OlapValue>>();
        Ok(serde_json::to_value(ctx.olap.query(&sql, params).await?)?)
    }

    /// The whole result as a CSV file in file storage: (rows, stored file's size, its first line).
    #[internal_action]
    pub async fn export_orders(ctx: &ActionCtx, customer: String) -> Result<(u64, u64, String)> {
        let file = ctx
            .olap
            .latest()
            .export(
                "SELECT customer, quantity FROM olap_orders WHERE customer = ? ORDER BY quantity",
                (customer,),
                rxferrix::olap::OlapExportFormat::Csv,
            )
            .await?;
        let first = String::from_utf8_lossy(&file.bytes).lines().next().unwrap_or_default().to_string();
        let id = ctx.storage.store(file.bytes, Some(file.format.content_type())).await?;
        let meta = ctx.storage.get_metadata(id).await?.expect("stored");
        Ok((file.rows, meta.value.size, first))
    }

    /// Customers among `names` (a list parameter), counted, with the commit the copy was at.
    #[internal_action]
    pub async fn count_customers(ctx: &ActionCtx, names: Vec<String>) -> Result<(i64, u64)> {
        #[object]
        struct N {
            n: i64,
        }
        let olap = ctx.olap.clone();
        let r = olap
            .query_as_result::<N>(
                "SELECT count(*) AS n FROM olap_orders WHERE list_contains(?, customer)",
                (rxferrix::olap::OlapValue::list(names),),
            )
            .await?;
        Ok((r.rows[0].n, r.as_of_ts))
    }

    /// `query_as` into a type whose field a value didn't fit.
    #[internal_action]
    pub async fn typed_null(ctx: &ActionCtx) -> Result<i64> {
        #[object]
        struct Row {
            quantity: i64,
        }
        let rows = ctx.olap.query_as::<Row>("SELECT NULL::BIGINT AS quantity", ()).await?;
        Ok(rows[0].quantity)
    }

    /// Read-your-writes: insert, then query at the mutation's commit.
    #[internal_action]
    pub async fn add_then_count(ctx: &ActionCtx, customer: String) -> Result<i64> {
        let id: Id<Order> = ctx.run_mutation::<add>((customer.clone(), 1.0, 1)).await?;
        let _ = id;
        #[object]
        struct N {
            n: i64,
        }
        let rows = ctx
            .olap
            .latest()
            .query_as::<N>("SELECT count(*) AS n FROM olap_orders WHERE customer = ?", (customer,))
            .await?;
        Ok(rows[0].n)
    }
}

use fns::*;

/// A table whose documents may hold any value in `n` while its shape says an integer: what a type changed under
/// stored documents looks like to the copy. Hand-written, since `#[table]` derives the shape from the type.
pub mod loose {
    #[derive(
        ::rxferrix::__private::serde::Serialize,
        ::rxferrix::__private::serde::Deserialize,
        ::rxferrix::__private::ts_rs::TS,
        Clone,
        Debug,
    )]
    #[serde(crate = "::rxferrix::__private::serde")]
    #[ts(crate = "::rxferrix::__private::ts_rs")]
    pub struct Loose {
        #[ts(type = "unknown")]
        pub n: serde_json::Value,
    }

    fn shape() -> ::rxferrix::shape::Shape {
        use ::rxferrix::shape::{Shape, StructShape};
        let mut s = StructShape::default();
        s.field("n", Shape::Int.optional());
        Shape::Struct(s)
    }

    impl ::rxferrix::Table for Loose {
        const NAME: &'static str = "olap_loose";
        fn table_def() -> ::rxferrix::TableDef {
            ::rxferrix::TableDef {
                name: "olap_loose",
                indexes: vec![],
                search_indexes: vec![],
                vector_indexes: vec![],
                ts: || ::rxferrix::__private::ts_inline::<Loose>(),
                validate: ::rxferrix::__private::validate_doc::<Loose>,
                shape,
                aggregates: vec![],
            }
        }
    }

    #[::rxferrix::__private::linkme::distributed_slice(::rxferrix::__private::TABLES)]
    #[linkme(crate = ::rxferrix::__private::linkme)]
    #[allow(non_upper_case_globals)]
    static __RXFERRIX_TABLE_Loose: fn() -> ::rxferrix::TableDef = <Loose as ::rxferrix::Table>::table_def;

    pub mod fns {
        use rxferrix::prelude::*;
        use serde_json::Value;

        use super::Loose;

        #[internal_mutation]
        pub async fn insert_loose(ctx: &MutationCtx, n: Value) -> Result<Id<Loose>> {
            ctx.db.insert(Loose { n }).await
        }

        #[internal_mutation]
        pub async fn set_loose(ctx: &MutationCtx, id: Id<Loose>, n: Value) -> Result<()> {
            ctx.db.replace(id, Loose { n }).await
        }

        #[internal_mutation]
        pub async fn remove_loose(ctx: &MutationCtx, id: Id<Loose>) -> Result<()> {
            ctx.db.delete(id).await
        }
    }
}

fn olap(background: bool) -> AppOptions {
    AppOptions {
        dev: true,
        olap: OlapOptions { enabled: true, background, ..Default::default() },
        ..Default::default()
    }
}

async fn sql(t: &TestApp, sql: &str) -> Result<Value, Error> {
    t.action::<fns::sql>((sql.to_string(), Vec::<Value>::new())).await
}

async fn rows(t: &TestApp, q: &str) -> Vec<Value> {
    sql(t, q).await.unwrap()["rows"].as_array().unwrap().clone()
}

fn code(e: &Error) -> String {
    e.downcast_ref::<UserError>().map(|u| u.code.clone()).unwrap_or_else(|| format!("not a user error: {e:#}"))
}

#[tokio::test]
async fn typed_columns_and_values() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 75.5, 3)).await.unwrap();
    t.olap_sync().await.unwrap();
    let out = sql(&t, "SELECT * FROM olap_orders").await.unwrap();
    let columns: Vec<(String, String)> = out["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["name"].as_str().unwrap().into(), c["typeName"].as_str().unwrap().into()))
        .collect();
    let names: Vec<&str> = columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "_id",
            "_creationTime",
            "_created",
            "_ts",
            "customer",
            "amount",
            "quantity",
            "paid",
            "note",
            "tags",
            "address",
            "tier",
            "receipt",
            "extra",
            "_mismatches"
        ]
    );
    let types: BTreeMap<&str, &str> = columns.iter().map(|(n, t)| (n.as_str(), t.as_str())).collect();
    assert_eq!(types["amount"], "DOUBLE");
    assert_eq!(types["quantity"], "BIGINT");
    assert_eq!(types["paid"], "BOOLEAN");
    assert_eq!(types["tags"], "LIST");
    assert_eq!(types["address"], "STRUCT");
    assert_eq!(types["receipt"], "BLOB");
    assert_eq!(types["extra"], "JSON");
    assert_eq!(types["_created"], "TIMESTAMP");
    assert_eq!(types["_mismatches"], "JSON");
    let row = &out["rows"][0];
    assert_eq!(row["_mismatches"], Value::Null, "every value fits");
    assert_eq!(row["customer"], "ann");
    assert_eq!(row["amount"], 75.5);
    assert_eq!(row["quantity"], 3);
    assert_eq!(row["paid"], false);
    assert_eq!(row["note"], "note 3");
    assert_eq!(row["tags"], json!(["a", "q3"]));
    assert_eq!(row["address"], json!({ "zip": null, "city": "city-ann" }));
    let address_type = columns.iter().find(|(n, _)| n == "address").unwrap();
    assert_eq!(address_type.1, "STRUCT");
    assert_eq!(row["tier"], "pro");
    assert_eq!(row["receipt"], json!({ "$bytes": "AQID" }));
    assert_eq!(row["extra"], json!({ "k": 3 }), "JSON columns come back parsed");
    assert!(row["_id"].as_str().unwrap().len() > 10);
    assert_eq!(out["asOfTs"], row["_ts"]);
    // Struct fields and list functions work in SQL.
    let r = rows(&t, "SELECT address.city AS city, len(tags) AS n, tags[2] AS second FROM olap_orders").await;
    assert_eq!(r[0], json!({ "city": "city-ann", "n": 2, "second": "q3" }));
    // `_created` is `_creationTime` as a UTC timestamp, for date functions.
    let r = rows(
        &t,
        "SELECT epoch_us(_created) AS us, _creationTime AS ms, strftime(_created, '%Y') AS y,
                date_trunc('day', _created)::DATE = _created::DATE AS day FROM olap_orders",
    )
    .await;
    let (us, ms) = (r[0]["us"].as_f64().unwrap(), r[0]["ms"].as_f64().unwrap());
    assert!((us - ms * 1000.0).abs() <= 1.0 && r[0]["day"] == json!(true), "{r:?}");
    assert!(row["_created"].as_str().unwrap().ends_with('Z'), "{}", row["_created"]);
    // Integers beyond i64 as parameters.
    let r = t.action::<fns::sql>(("SELECT ? AS big".to_string(), vec![json!(u64::MAX)])).await.unwrap();
    assert_eq!(r["rows"][0]["big"], json!(u64::MAX));
}

/// After random inserts, patches and deletes (applied in many batches), every aggregate matches the live data.
#[tokio::test]
async fn the_copy_matches_the_data() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    let mut live: BTreeMap<String, (String, f64, i64)> = BTreeMap::new();
    let mut seed = 7u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for round in 0..30 {
        for _ in 0..20 {
            let r = next();
            let ids: Vec<String> = live.keys().cloned().collect();
            match r % 10 {
                0..=5 => {
                    let customer = format!("c{}", r % 7);
                    let (amount, qty) = ((r % 1000) as f64 / 10.0, (r % 13) as i64);
                    let id = t.mutation::<add>((customer.clone(), amount, qty)).await.unwrap();
                    live.insert(id.to_string(), (customer, amount, qty));
                }
                6..=7 if !ids.is_empty() => {
                    let id = &ids[(r as usize / 10) % ids.len()];
                    let amount = (r % 500) as f64;
                    t.mutation::<set_amount>((id.parse::<rxferrix::Id<Order>>().unwrap(), amount)).await.unwrap();
                    live.get_mut(id).unwrap().1 = amount;
                }
                _ if !ids.is_empty() => {
                    let id = &ids[(r as usize / 10) % ids.len()];
                    t.mutation::<remove>((id.parse::<rxferrix::Id<Order>>().unwrap(),)).await.unwrap();
                    live.remove(id);
                }
                _ => {}
            }
        }
        if round % 3 == 0 {
            t.olap_sync().await.unwrap();
        }
    }
    t.olap_sync().await.unwrap();
    let mut expected: BTreeMap<String, (i64, f64, i64)> = BTreeMap::new();
    for (customer, amount, qty) in live.values() {
        let e = expected.entry(customer.clone()).or_default();
        e.0 += 1;
        e.1 += amount;
        e.2 += qty;
    }
    let got = rows(&t, "SELECT customer, count(*) AS n, sum(amount) AS total, sum(quantity) AS qty FROM olap_orders GROUP BY customer ORDER BY customer").await;
    let got: BTreeMap<String, (i64, f64, i64)> = got
        .iter()
        .map(|r| {
            (
                r["customer"].as_str().unwrap().into(),
                (r["n"].as_i64().unwrap(), r["total"].as_f64().unwrap(), r["qty"].as_i64().unwrap()),
            )
        })
        .collect();
    assert_eq!(got.len(), expected.len());
    for (c, (n, total, qty)) in &expected {
        let g = got[c];
        assert_eq!((g.0, g.2), (*n, *qty), "{c}");
        assert!((g.1 - total).abs() < 1e-6, "{c}: {} vs {total}", g.1);
    }
    let ids = rows(&t, "SELECT _id FROM olap_orders ORDER BY _id").await;
    let ids: Vec<&str> = ids.iter().map(|r| r["_id"].as_str().unwrap()).collect();
    assert_eq!(ids, live.keys().map(String::as_str).collect::<Vec<_>>(), "exactly the live documents");
    assert_no_duplicates(&t).await;
    // The journal was released: nothing waits in it.
    let status = t.app().olap().unwrap().status(t.app()).await;
    assert_eq!(
        (status.state.as_str(), status.applied_ts, status.latest_ts),
        ("ready", t.app().db().write_log().latest(), t.app().db().write_log().latest())
    );
    assert_eq!(t.app().db().journal().pending_bytes(), 0, "applied rows are trimmed when replication is off");
}

#[tokio::test]
async fn restarts_resume_and_restores_rebuild() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    for i in 0..5 {
        t.mutation::<add>((format!("c{i}"), 10.0, i)).await.unwrap();
    }
    t.olap_sync().await.unwrap();
    assert_eq!(t.app().olap().unwrap().status(t.app()).await.rebuilds, 1, "the first build");

    // A restart continues from where the copy was.
    let t = t.restart().await.unwrap();
    t.mutation::<add>(("late".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(t.app().olap().unwrap().status(t.app()).await.rebuilds, 0, "no rebuild after a restart");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 6);

    // Writes made while the copy is off leave a gap in the journal: the next start rebuilds.
    let t = t.restart_with(AppOptions { dev: true, ..Default::default() }).await.unwrap();
    t.mutation::<add>(("offline".to_string(), 1.0, 1)).await.unwrap();
    let t = t.restart_with(olap(false)).await.unwrap();
    t.olap_sync().await.unwrap();
    let status = t.app().olap().unwrap().status(t.app()).await;
    assert_eq!(status.rebuilds, 1, "rebuilt: {status:?}");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 7);

    // A restored database (its journal and copy id scrubbed) rebuilds too.
    let dir = t.dir().to_path_buf();
    let t = t.restart_with(AppOptions { dev: true, ..Default::default() }).await.unwrap();
    rxferrix::db::journal::scrub(&rusqlite::Connection::open(dir.join("data.db")).unwrap()).unwrap();
    let t = t.restart_with(olap(false)).await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(t.app().olap().unwrap().status(t.app()).await.rebuilds, 1);
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 7);
}

/// Every live document exactly once in the copy.
async fn assert_no_duplicates(t: &TestApp) {
    let r = rows(t, "SELECT count(*) AS n, count(DISTINCT _id) AS ids FROM olap_orders").await;
    assert_eq!(r[0]["n"], r[0]["ids"], "duplicate rows: {r:?}");
}

/// The copy of `olap_orders` holds exactly these documents, with these amounts.
async fn assert_matches(t: &TestApp, live: &BTreeMap<String, f64>) {
    let got = rows(t, "SELECT _id, amount FROM olap_orders ORDER BY _id").await;
    let got: BTreeMap<String, f64> =
        got.iter().map(|r| (r["_id"].as_str().unwrap().to_string(), r["amount"].as_f64().unwrap())).collect();
    assert_eq!(&got, live);
    assert_no_duplicates(t).await;
}

/// Stop, mark `olap_orders` in the copy as made for another type (keeping its plan, so it can still be followed, or
/// not), and start again.
async fn change_shape(t: TestApp, keep_plan: bool, options: AppOptions) -> TestApp {
    let dir = t.dir().to_path_buf();
    let t = t.restart_with(AppOptions { dev: true, ..Default::default() }).await.unwrap();
    {
        let duck = duckdb::Connection::open(dir.join("olap.duckdb")).unwrap();
        duck.execute("UPDATE _rxferrix_tables SET fingerprint = 'old' WHERE name = 'olap_orders'", []).unwrap();
        if keep_plan {
            duck.execute("UPDATE _rxferrix_plans SET fingerprint = 'old' WHERE name = 'olap_orders'", []).unwrap();
        } else {
            duck.execute("DELETE FROM _rxferrix_plans WHERE name = 'olap_orders'", []).unwrap();
        }
    }
    t.restart_with(options).await.unwrap()
}

#[tokio::test]
async fn a_changed_shape_rebuilds_only_that_table_while_it_is_queried() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    let t = change_shape(t, true, olap(false)).await;
    let olap = t.app().olap().unwrap().clone();
    let status = olap.status(t.app()).await;
    let rebuilding = status.rebuilding.clone().expect("rebuilding");
    assert_eq!((status.state.as_str(), rebuilding.full, rebuilding.frozen), ("ready", false, false), "{status:?}");
    assert_eq!(rebuilding.tables, ["olap_orders"]);
    // The old table is still queried, and follows the data while the new one is built.
    t.mutation::<add>(("bob".to_string(), 2.0, 2)).await.unwrap();
    olap.step(t.app()).await.unwrap();
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 2);
    // The table being built holds newer data than the commit queries report: it can't be read.
    for q in [
        "SELECT * FROM _rxferrix_rebuild_olap_orders",
        "SELECT 1 FROM (SELECT * FROM main.\"_RXFERRIX_REBUILD_olap_orders\")",
    ] {
        let e = sql(&t, q).await.unwrap_err();
        assert_eq!(code(&e), "olap_query_failed", "{q}: {e:?}");
    }
    t.olap_sync().await.unwrap();
    let status = olap.status(t.app()).await;
    assert_eq!(status.rebuilds, 1, "only olap_orders: {status:?}");
    assert!(status.rebuilding.is_none());
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 2);
    assert_eq!(status.state, "ready");
    // Its plan is kept for next time.
    drop(olap);
    let t = t.restart().await.unwrap();
    assert!(t.app().olap().unwrap().status(t.app()).await.rebuilding.is_none());
}

/// A column the table being rebuilt will have but the one queries read lacks (a field added to the type): the query
/// is told the column is coming, as `olap_unavailable`, not that the SQL is wrong.
#[tokio::test]
async fn a_column_that_is_being_added_is_unavailable() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    let dir = t.dir().to_path_buf();
    let t = t.restart_with(AppOptions { dev: true, ..Default::default() }).await.unwrap();
    {
        let duck = duckdb::Connection::open(dir.join("olap.duckdb")).unwrap();
        duck.execute_batch(
            "ALTER TABLE olap_orders DROP COLUMN quantity;
             UPDATE _rxferrix_tables SET fingerprint = 'old' WHERE name = 'olap_orders';
             UPDATE _rxferrix_plans SET fingerprint = 'old' WHERE name = 'olap_orders';",
        )
        .unwrap();
    }
    let t = t.restart_with(olap(false)).await.unwrap();
    let e = sql(&t, "SELECT sum(quantity) FROM olap_orders").await.unwrap_err();
    assert_eq!(code(&e), "olap_unavailable", "{e:#}");
    assert!(e.to_string().contains("quantity"), "{e:#}");
    let e = sql(&t, "SELECT nope FROM olap_orders").await.unwrap_err();
    assert_eq!(code(&e), "olap_query_failed", "a column no table will have: {e:#}");
    t.olap_sync().await.unwrap();
    assert_eq!(rows(&t, "SELECT sum(quantity) AS q FROM olap_orders").await[0]["q"], 1);
}

/// A value that doesn't fit its column is NULL there, kept as stored in `_mismatches`, and counted while a row holds
/// one: fixing or deleting the documents brings the count back down; restarts and rebuilds keep it exact.
#[tokio::test]
async fn values_that_dont_fit_are_kept_and_counted_while_they_are_there() {
    use loose::fns::*;
    let t = TestApp::with_options(olap(false)).await.unwrap();
    let _a = t.mutation::<insert_loose>((json!(1),)).await.unwrap();
    let b = t.mutation::<insert_loose>((json!("many"),)).await.unwrap();
    let c = t.mutation::<insert_loose>((json!({ "a": [1] }),)).await.unwrap();
    t.mutation::<insert_loose>((Value::Null,)).await.unwrap();
    t.olap_sync().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    let counts = |status: rxferrix::olap::OlapStatus| {
        status.tables.into_iter().find(|t| t.name == "olap_loose").map(|t| t.mismatches).expect("olap_loose")
    };
    let n = |k: u64| BTreeMap::from([("n".to_string(), k)]);
    assert_eq!(counts(olap.status(t.app()).await), n(2), "an explicit null is no value");
    let found = rows(
        &t,
        "SELECT _id, n, _mismatches FROM olap_loose WHERE _mismatches IS NOT NULL ORDER BY _mismatches::VARCHAR",
    )
    .await;
    assert_eq!(
        found,
        [
            json!({ "_id": b.to_string(), "n": null, "_mismatches": { "n": "many" } }),
            json!({ "_id": c.to_string(), "n": null, "_mismatches": { "n": { "a": [1] } } }),
        ]
    );

    t.mutation::<set_loose>((b, json!(2))).await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(counts(olap.status(t.app()).await), n(1), "fixed");
    t.mutation::<remove_loose>((c,)).await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(counts(olap.status(t.app()).await), BTreeMap::new(), "deleted");

    t.mutation::<insert_loose>((json!("x"),)).await.unwrap();
    t.olap_sync().await.unwrap();
    drop(olap);
    let t = t.restart().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    assert_eq!(counts(olap.status(t.app()).await), n(1), "kept across a restart");
    olap.request_full_rebuild("a test");
    t.olap_sync().await.unwrap();
    assert_eq!(counts(olap.status(t.app()).await), n(1), "counted from the rebuilt table");
    olap.request_rebuild("a test");
    t.olap_sync().await.unwrap();
    assert_eq!(counts(olap.status(t.app()).await), n(1));
}

/// Before there is any copy, queries and exports answer `olap_unavailable` at once (and leave the engine usable).
#[tokio::test]
async fn queries_before_the_first_copy_are_unavailable() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    assert_eq!(olap.status(t.app()).await.state, "building");
    let e = tokio::time::timeout(Duration::from_secs(10), sql(&t, "SELECT 1")).await.expect("no hang").unwrap_err();
    assert_eq!(code(&e), "olap_unavailable", "{e:?}");
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("x.csv");
    let export = olap.export("SELECT 1", Vec::new(), rxferrix::olap::OlapExportFormat::Csv, &out);
    let e = tokio::time::timeout(Duration::from_secs(10), export).await.expect("no hang").unwrap_err();
    assert_eq!(code(&e), "olap_unavailable", "{e:?}");
    tokio::time::timeout(Duration::from_secs(60), t.olap_sync()).await.expect("no hang").unwrap();
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 1);
}

/// A table copied by a version that kept no plan can't be followed: everything is rebuilt, and the old copy is served
/// as of its commit meanwhile; waiting for a later one fails at once.
#[tokio::test]
async fn a_copy_without_plans_is_served_frozen_while_it_is_rebuilt() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    let t = change_shape(t, false, olap(false)).await;
    t.mutation::<add>(("bob".to_string(), 2.0, 2)).await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    olap.step(t.app()).await.unwrap();
    let status = olap.status(t.app()).await;
    let rebuilding = status.rebuilding.clone().expect("rebuilding");
    assert_eq!((status.state.as_str(), rebuilding.full, rebuilding.frozen), ("ready", true, true), "{status:?}");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 1, "as of the old commit");
    let started = std::time::Instant::now();
    let e = t.action::<add_then_count>(("cy".to_string(),)).await.unwrap_err();
    assert_eq!(code(&e), "olap_unavailable", "{e:#}");
    assert!(started.elapsed() < Duration::from_secs(5), "fails at once");
    t.olap_sync().await.unwrap();
    let status = olap.status(t.app()).await;
    assert_eq!((status.rebuilds, status.rebuilding.is_none()), (1, true), "{status:?}");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 3);
}

/// Writes on both sides of what a rebuild has copied so far (in chunks of 3), between its steps: once swapped in, the
/// copy matches the data, each document once. Then the same for a single table's rebuild, and a restart in the middle
/// of one.
#[tokio::test]
async fn rebuilds_in_chunks_match_writes_made_meanwhile() {
    let mut options = olap(false);
    options.olap.rebuild_chunk = 3;
    let t = TestApp::with_options(options.clone()).await.unwrap();
    let mut live: BTreeMap<String, f64> = BTreeMap::new();
    for i in 0..30 {
        let id = t.mutation::<add>((format!("c{}", i % 4), i as f64, i)).await.unwrap();
        live.insert(id.to_string(), i as f64);
    }
    t.olap_sync().await.unwrap();
    let mut seed = 11u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    async fn churn(t: &TestApp, live: &mut BTreeMap<String, f64>, r: u64) {
        let ids: Vec<String> = live.keys().cloned().collect();
        let id = &ids[(r as usize / 7) % ids.len()];
        match r % 3 {
            0 => {
                let id = t.mutation::<add>(("new".to_string(), r as f64 % 100.0, 1)).await.unwrap();
                live.insert(id.to_string(), r as f64 % 100.0);
            }
            1 => {
                let amount = (r % 1000) as f64;
                t.mutation::<set_amount>((id.parse::<rxferrix::Id<Order>>().unwrap(), amount)).await.unwrap();
                live.insert(id.clone(), amount);
            }
            _ => {
                t.mutation::<remove>((id.parse::<rxferrix::Id<Order>>().unwrap(),)).await.unwrap();
                live.remove(id);
            }
        }
    }
    let olap = t.app().olap().unwrap().clone();
    olap.request_full_rebuild("a test");
    let mut steps = 0;
    while olap.status(t.app()).await.rebuilding.is_some() {
        olap.step(t.app()).await.unwrap();
        for _ in 0..2 {
            churn(&t, &mut live, next()).await;
        }
        steps += 1;
        assert!(steps < 500, "the rebuild finishes");
    }
    assert!(steps > 5, "it took several chunks: {steps}");
    t.olap_sync().await.unwrap();
    assert_matches(&t, &live).await;

    // One table rebuilt while the others follow.
    drop(olap);
    let t = change_shape(t, true, options.clone()).await;
    let olap = t.app().olap().unwrap().clone();
    let mut steps = 0;
    while olap.status(t.app()).await.rebuilding.is_some() {
        churn(&t, &mut live, next()).await;
        olap.step(t.app()).await.unwrap();
        assert_eq!(
            rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"],
            json!(live.len()),
            "the old table follows the data"
        );
        steps += 1;
        assert!(steps < 500);
    }
    t.olap_sync().await.unwrap();
    assert_matches(&t, &live).await;

    // A restart halfway through a rebuild of every table: the old copy is served as it was (never the old tables
    // under the new copy's name), then the copy catches up, leaving nothing behind.
    let frozen_at = olap.status(t.app()).await.applied_ts;
    let frozen = live.clone();
    olap.request_full_rebuild("a test");
    for _ in 0..4 {
        olap.step(t.app()).await.unwrap();
        churn(&t, &mut live, next()).await;
    }
    assert!(olap.status(t.app()).await.rebuilding.is_some_and(|r| r.full && r.frozen));
    drop(olap);
    let t = t.restart().await.unwrap();
    let out = sql(&t, "SELECT _id, amount FROM olap_orders ORDER BY _id").await.unwrap();
    assert_eq!(out["asOfTs"], json!(frozen_at), "the copy as of its commit");
    let got: BTreeMap<String, f64> = out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r["_id"].as_str().unwrap().to_string(), r["amount"].as_f64().unwrap()))
        .collect();
    assert_eq!(got, frozen);
    t.olap_sync().await.unwrap();
    assert_matches(&t, &live).await;
    let tables =
        rows(&t, "SELECT table_name FROM duckdb_tables() WHERE starts_with(table_name, '_rxferrix_rebuild')").await;
    assert!(tables.is_empty(), "{tables:?}");
}

/// The lag is how long the oldest commit the copy doesn't have has been waiting (the journal row of the copy's own
/// commit is gone by then).
#[tokio::test]
async fn lag_is_the_age_of_the_oldest_missing_commit() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    assert_eq!(olap.status(t.app()).await.lag_ms, 0.0);
    t.mutation::<add>(("bob".to_string(), 1.0, 1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let lag = olap.status(t.app()).await.lag_ms;
    assert!((250.0..10_000.0).contains(&lag), "{lag}");
    t.olap_sync().await.unwrap();
    assert_eq!(olap.status(t.app()).await.lag_ms, 0.0);
}

/// While a full rebuild has let the journal go, the lag is still the age of the first commit the served copy lacks:
/// not of the oldest commit the journal has left, and not 0 after a restart (the copy keeps its commit's time).
#[tokio::test]
async fn lag_while_a_full_rebuild_released_the_journal() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    t.mutation::<add>(("bob".to_string(), 1.0, 1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    // The write log of a new process doesn't have bob's commit: only the journal knows when it was made.
    let t = t.restart().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    olap.request_full_rebuild("test");
    olap.step(t.app()).await.unwrap();
    assert!(olap.status(t.app()).await.rebuilding.is_some_and(|r| r.frozen));
    t.mutation::<add>(("cy".to_string(), 1.0, 1)).await.unwrap();
    let lag = olap.status(t.app()).await.lag_ms;
    assert!((350.0..10_000.0).contains(&lag), "bob's age, not cy's: {lag}");

    // Restarted in the middle of it, the copy is still as of ann's commit (the journal after it is gone).
    let t = t.restart().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    olap.step(t.app()).await.unwrap();
    let status = olap.status(t.app()).await;
    assert!(status.rebuilding.as_ref().is_some_and(|r| r.frozen), "{status:?}");
    // From ann's commit (the last the copy has): at least bob's age, at most the test's.
    assert!((350.0..300_000.0).contains(&status.lag_ms), "at least bob's age: {status:?}");
    t.olap_sync().await.unwrap();
    assert_eq!(olap.status(t.app()).await.lag_ms, 0.0);
}

/// A query already waiting for a commit when a full rebuild starts can't get it before the rebuild is done: it fails
/// then, not at its timeout.
#[tokio::test]
async fn a_waiting_query_fails_when_a_full_rebuild_starts() {
    let mut options = olap(false);
    options.olap.query_timeout = Duration::from_secs(30);
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    let waiting = {
        let app = t.app().clone();
        tokio::spawn(async move { app.action::<add_then_count>(("ann".to_string(),)).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "nothing applies the commit (no background loop)");
    t.app().olap().unwrap().request_full_rebuild("test");
    let e = tokio::time::timeout(Duration::from_secs(5), waiting).await.expect("fails at once").unwrap().unwrap_err();
    assert_eq!(code(&e), "olap_unavailable", "{e:#}");
}

/// A rebuild of every table asked for by an administrator builds each next to the one queries read, which keeps
/// following the data: `latest()` keeps working, and the copy matches the data once every table is in.
#[tokio::test]
async fn a_requested_rebuild_keeps_following_the_data() {
    let mut options = olap(false);
    options.olap.rebuild_chunk = 2;
    let t = TestApp::with_options(options).await.unwrap();
    for i in 0..10 {
        t.mutation::<add>(("ann".to_string(), 1.0, i)).await.unwrap();
    }
    t.olap_sync().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    olap.request_rebuild("a test");
    olap.step(t.app()).await.unwrap();
    olap.step(t.app()).await.unwrap();
    let status = olap.status(t.app()).await;
    let rebuilding = status.rebuilding.clone().expect("rebuilding");
    assert_eq!((rebuilding.full, rebuilding.frozen), (true, false), "{status:?}");
    // A query that must see a new commit waits for it, applied while the tables are rebuilt.
    let counted = {
        let app = t.app().clone();
        tokio::spawn(async move { app.action::<add_then_count>(("ann".to_string(),)).await })
    };
    while !counted.is_finished() {
        olap.step(t.app()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(counted.await.unwrap().unwrap(), 11);
    assert!(olap.status(t.app()).await.rebuilding.is_some(), "still rebuilding");
    t.olap_sync().await.unwrap();
    let status = olap.status(t.app()).await;
    assert_eq!((status.rebuilds, status.rebuilding.is_none()), (2, true), "the first build, then this one: {status:?}");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 11);
    assert_no_duplicates(&t).await;

    // Interrupted by a restart, it starts over, still following; once done, it isn't resumed again.
    olap.request_rebuild("a test");
    olap.step(t.app()).await.unwrap();
    olap.step(t.app()).await.unwrap();
    drop(olap);
    let t = t.restart().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    let rebuilding = olap.status(t.app()).await.rebuilding.expect("resumed");
    assert_eq!((rebuilding.full, rebuilding.frozen, rebuilding.reason.as_str()), (true, false, "a test"));
    t.olap_sync().await.unwrap();
    assert_eq!(olap.status(t.app()).await.rebuilds, 1);
    drop(olap);
    let t = t.restart().await.unwrap();
    assert!(t.app().olap().unwrap().status(t.app()).await.rebuilding.is_none());
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 11);
}

/// The time a query waits for a free slot counts against its timeout: it ends by then, not that long after it got
/// the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_for_a_query_slot_counts_against_the_timeout() {
    let mut options = olap(false);
    options.olap.max_concurrent_queries = 1;
    options.olap.query_timeout = Duration::from_millis(1000);
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    let endless = "SELECT count(*) FROM range(10000000) a, range(10000000) b";
    let busy = {
        let app = t.app().clone();
        tokio::spawn(async move { app.action::<fns::sql>((endless.to_string(), Vec::<Value>::new())).await })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    // It gets the slot when the first is interrupted, with 400 ms of its own second left.
    let started = std::time::Instant::now();
    let e = sql(&t, endless).await.unwrap_err();
    assert_eq!(code(&e), "olap_timeout", "{e:#}");
    assert!(started.elapsed() < Duration::from_millis(1350), "{:?}", started.elapsed());
    assert_eq!(code(&busy.await.unwrap().unwrap_err()), "olap_timeout");
    let stats = t.app().olap().unwrap().status(t.app()).await.queries;
    assert_eq!((stats.queries, stats.timeouts), (2, 2), "{stats:?}");
}

#[tokio::test]
async fn falling_behind_rebuilds_instead_of_holding_the_journal() {
    let mut options = olap(false);
    options.olap.max_lag_bytes = 2_000;
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    for i in 0..40 {
        t.mutation::<add>((format!("c{i}"), 1.0, i)).await.unwrap();
    }
    assert!(t.app().db().journal().pending_bytes() > 2_000);
    t.olap_sync().await.unwrap();
    let status = t.app().olap().unwrap().status(t.app()).await;
    assert_eq!(status.rebuilds, 2, "the first build, then one for falling behind: {status:?}");
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 40);
}

#[tokio::test]
async fn system_tables_without_secrets() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.create_user("ann@example.com", Some("password123")).await.unwrap();
    t.olap_sync().await.unwrap();
    let users = rows(&t, "SELECT email FROM _users").await;
    assert_eq!(users[0]["email"], "ann@example.com");
    for secret in ["_credentials", "_sessions", "_settings", "_admins", "_verification_codes", "_audit_log"] {
        let e = sql(&t, &format!("SELECT * FROM {secret}")).await.unwrap_err();
        assert_eq!(code(&e), "olap_query_failed", "{secret} must not be in the copy");
    }
    let tables = rows(&t, "SELECT table_name FROM information_schema.tables ORDER BY 1").await;
    let names: Vec<&str> = tables.iter().map(|r| r["table_name"].as_str().unwrap()).collect();
    assert!(!names.iter().any(|n| n.contains("credential") || n.contains("session")), "{names:?}");
}

#[tokio::test]
async fn the_sandbox() {
    let mut options = olap(false);
    // Short, for the endless query at the end, yet well above what failing ones take on a slow runner: DuckDB looks for
    // similar names before reporting an unknown function (`getenv`), ~140ms in a debug build.
    options.olap.query_timeout = Duration::from_secs(2);
    options.olap.max_result_rows = 1000;
    let t = TestApp::with_options(options).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    let secret = t.dir().join("secret.csv");
    std::fs::write(&secret, "token\nhunter2\n").unwrap();
    let path = secret.display().to_string();
    let rejected = [
        "DELETE FROM olap_orders".to_string(),
        "INSERT INTO olap_orders (_id) VALUES ('x')".into(),
        "UPDATE olap_orders SET amount = 0".into(),
        "DROP TABLE olap_orders".into(),
        "CREATE TABLE x (a INT)".into(),
        "SELECT 1; DELETE FROM olap_orders".into(),
        "SET enable_external_access = true".into(),
        "PRAGMA database_list".into(),
        format!("ATTACH '{path}.db' AS other"),
        format!("COPY olap_orders TO '{path}.out'"),
        "INSTALL httpfs".into(),
        "CHECKPOINT".into(),
        "SELECT * FROM query('DELETE FROM olap_orders')".into(),
        format!("SELECT * FROM read_csv('{path}')"),
        format!("SELECT * FROM read_text('{path}')"),
        format!("SELECT * FROM glob('{}/*')", t.dir().display()),
        "SELECT * FROM read_csv('https://example.com/x.csv')".into(),
        "SELECT getenv('HOME')".into(),
    ];
    for q in &rejected {
        let e = sql(&t, q).await.expect_err(q);
        assert_eq!(code(&e), "olap_query_failed", "{q}: {e:#}");
    }
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 1, "nothing was written");
    assert!(!t.dir().join("secret.csv.out").exists() && !t.dir().join("secret.csv.db").exists());

    // Allowed: CTEs, parameters.
    let r = t
        .action::<fns::sql>(("WITH x AS (SELECT ? AS a) SELECT a + 1 AS b FROM x".to_string(), vec![json!(41)]))
        .await
        .unwrap();
    assert_eq!(r["rows"][0]["b"], 42);
    // Limits.
    let e = sql(&t, "SELECT * FROM range(5000)").await.unwrap_err();
    assert_eq!(code(&e), "olap_query_failed");
    assert!(e.to_string().contains("LIMIT"), "{e}");
    let started = std::time::Instant::now();
    let e = sql(&t, "SELECT count(*) FROM range(10000000) a, range(10000000) b").await.unwrap_err();
    assert_eq!(code(&e), "olap_timeout", "{e:#}");
    assert!(started.elapsed() < Duration::from_secs(5));
    // Still usable after the interrupt.
    assert_eq!(rows(&t, "SELECT 1 AS one").await[0]["one"], 1);
}

#[tokio::test]
async fn read_your_writes_in_the_background() {
    let t = TestApp::with_options(olap(true)).await.unwrap();
    for i in 0..3 {
        assert_eq!(t.action::<add_then_count>(("zed".to_string(),)).await.unwrap(), i + 1);
    }
}

#[tokio::test]
async fn unavailable_without_olap() {
    let t = TestApp::new().await.unwrap();
    let e = sql(&t, "SELECT 1").await.unwrap_err();
    assert_eq!(code(&e), "olap_unavailable");
    assert!(!t.dir().join("olap.duckdb").exists());
}

/// Replication and the copy read one journal: a row goes once both have released it.
#[tokio::test]
async fn replication_and_the_copy_share_the_journal() {
    use rxferrix::ops::OpsOptions;
    use rxferrix::ops::backup::BackupTarget;
    use rxferrix::ops::replicate::ReplicationOptions;

    let target_dir = tempfile::tempdir().unwrap();
    let target = BackupTarget::parse(target_dir.path().to_str().unwrap(), target_dir.path()).unwrap();
    let mut replication = ReplicationOptions::with_target(target);
    replication.background = false;
    let mut options = olap(false);
    options.ops = OpsOptions { replication: Some(replication), ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let journal = |t: &TestApp| {
        let conn = rusqlite::Connection::open(t.dir().join("data.db")).unwrap();
        conn.query_row("SELECT COUNT(*) FROM _journal", [], |r| r.get::<_, i64>(0)).unwrap()
    };
    let rep = t.app().replication().unwrap().clone();
    for i in 0..5 {
        t.mutation::<add>((format!("c{i}"), 1.0, i)).await.unwrap();
    }
    t.olap_sync().await.unwrap();
    assert!(journal(&t) >= 5, "applied, but not shipped yet: kept");
    rep.sync_now(t.app()).await.unwrap();
    assert_eq!(journal(&t), 0, "applied and shipped: gone");

    for i in 0..3 {
        t.mutation::<add>((format!("d{i}"), 1.0, i)).await.unwrap();
    }
    rep.sync_now(t.app()).await.unwrap();
    assert_eq!(journal(&t), 3, "shipped, but not applied yet: kept");
    t.olap_sync().await.unwrap();
    assert_eq!(journal(&t), 0);
    assert_eq!(rows(&t, "SELECT count(*) AS n FROM olap_orders").await[0]["n"], 8);
}

/// `GET /api/admin/olap`, `POST /api/admin/olap/rebuild` and the `rxferrix_olap_*` metrics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_rebuild_and_metrics_over_http() {
    use reqwest::Method;
    use rxferrix::auth::AuthConfig;

    let mut options = olap(false);
    options.auth = AuthConfig::password().rate_limits(None);
    options.ops.metrics.enabled = true;
    let t = TestApp::with_options(options).await.unwrap();
    let base = format!("http://{}", t.serve().await.unwrap());
    let app = t.app().clone();
    app.auth().create_admin(&app, "admin@example.com", "admin password".into()).await.unwrap();
    let client = reqwest::Client::new();
    let signin: Value = client
        .post(format!("{base}/api/auth/admin/signin"))
        .json(&json!({ "email": "admin@example.com", "password": "admin password" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = signin["accessToken"].as_str().unwrap().to_string();
    let req = |m: Method, p: &str| client.request(m, format!("{base}{p}")).bearer_auth(&token);

    t.mutation::<add>(("ann".to_string(), 3.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(client.get(format!("{base}/api/admin/olap")).send().await.unwrap().status(), 401, "admins only");
    let st: Value = req(Method::GET, "/api/admin/olap").send().await.unwrap().json().await.unwrap();
    assert_eq!((st["enabled"].clone(), st["state"].clone()), (json!(true), json!("ready")));
    assert_eq!(st["appliedTs"], st["latestTs"]);
    let orders = st["tables"].as_array().unwrap().iter().find(|t| t["name"] == "olap_orders").unwrap();
    assert_eq!(orders["rows"], 1);

    let metrics = req(Method::GET, "/metrics").send().await.unwrap().text().await.unwrap();
    assert!(metrics.contains("rxferrix_olap_ready 1"), "{metrics}");
    assert!(metrics.contains("rxferrix_olap_lag_commits 0"), "{metrics}");
    assert!(metrics.contains("rxferrix_olap_rebuilding 0"), "{metrics}");
    assert!(metrics.contains("rxferrix_olap_query_duration_seconds_count 0"), "{metrics}");

    let r = req(Method::POST, "/api/admin/olap/rebuild").send().await.unwrap();
    assert_eq!(r.status(), 202);
    let st: Value = req(Method::GET, "/api/admin/olap").send().await.unwrap().json().await.unwrap();
    assert_eq!(st["state"], "ready", "still answering: {st}");
    assert_eq!(st["rebuilding"]["full"], true, "{st}");
    assert_eq!(st["rebuilding"]["frozen"], false, "the copy keeps following the data: {st}");
    let metrics = req(Method::GET, "/metrics").send().await.unwrap().text().await.unwrap();
    assert!(metrics.contains("rxferrix_olap_rebuilding 1"), "{metrics}");
    t.olap_sync().await.unwrap();
    let st: Value = req(Method::GET, "/api/admin/olap").send().await.unwrap().json().await.unwrap();
    assert_eq!((st["state"].clone(), st["rebuilds"].clone()), (json!("ready"), json!(2)));
    assert_eq!(st["rebuilding"], Value::Null);
}

/// Writes keep coming while the copy is built, then rebuilt, in the background: once caught up, it matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilding_while_writes_continue() {
    let mut options = olap(true);
    options.olap.apply_every = Duration::from_millis(5);
    let t = TestApp::with_options(options).await.unwrap();
    let write = |from: i64, to: i64| {
        let app = t.app().clone();
        tokio::spawn(async move {
            for i in from..to {
                app.mutation::<add>((format!("c{}", i % 5), 1.0, i)).await.unwrap();
            }
        })
    };
    // The first build runs while these land.
    write(0, 150).await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    for _ in 0..500 {
        if olap.status(t.app()).await.state == "ready" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // A rebuild while more land.
    let writes = write(150, 300);
    olap.request_rebuild("a rebuild in the middle of the writes");
    writes.await.unwrap();
    t.olap_sync().await.unwrap();
    assert_eq!(
        rows(&t, "SELECT count(*) AS n, sum(quantity) AS q FROM olap_orders").await[0],
        json!({ "n": 300, "q": 44850 })
    );
    let st = olap.status(t.app()).await;
    assert_eq!((st.rebuilds, st.state.as_str()), (2, "ready"));
}

/// `POST /api/admin/olap/query`: JSON results, CSV and Parquet downloads, the sandbox, admins only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_queries_and_exports_over_http() {
    use reqwest::Method;
    use rxferrix::auth::AuthConfig;

    let mut options = olap(false);
    options.auth = AuthConfig::password().rate_limits(None);
    let t = TestApp::with_options(options).await.unwrap();
    let base = format!("http://{}", t.serve().await.unwrap());
    let app = t.app().clone();
    app.auth().create_admin(&app, "admin@example.com", "admin password".into()).await.unwrap();
    let client = reqwest::Client::new();
    let signin: Value = client
        .post(format!("{base}/api/auth/admin/signin"))
        .json(&json!({ "email": "admin@example.com", "password": "admin password" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = signin["accessToken"].as_str().unwrap().to_string();
    let query = |body: Value| {
        client.request(Method::POST, format!("{base}/api/admin/olap/query")).bearer_auth(&token).json(&body)
    };
    for i in 0..25 {
        t.mutation::<add>((format!("c{}", i % 3), i as f64, i)).await.unwrap();
    }
    t.olap_sync().await.unwrap();

    let anonymous =
        client.post(format!("{base}/api/admin/olap/query")).json(&json!({ "sql": "SELECT 1" })).send().await.unwrap();
    assert_eq!(anonymous.status(), 401);

    let r: Value = query(json!({ "sql": "SELECT customer, count(*) AS n FROM olap_orders WHERE quantity >= ? GROUP BY customer ORDER BY customer", "params": [10] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        r["rows"],
        json!([{ "customer": "c0", "n": 5 }, { "customer": "c1", "n": 5 }, { "customer": "c2", "n": 5 }])
    );
    assert_eq!(r["columns"][1], json!({ "name": "n", "typeName": "BIGINT" }));

    let rejected = query(json!({ "sql": "DELETE FROM olap_orders" })).send().await.unwrap();
    assert_eq!(rejected.status(), 400);
    assert_eq!(rejected.json::<Value>().await.unwrap()["errorData"]["code"], "olap_query_failed");

    let csv = query(
        json!({ "sql": "SELECT customer, quantity, tags FROM olap_orders ORDER BY quantity LIMIT 3", "format": "csv" }),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(csv.status(), 200);
    assert_eq!(csv.headers()["content-type"], "text/csv; charset=utf-8");
    assert_eq!(csv.headers()["x-rxferrix-rows"], "3");
    assert!(csv.headers()["content-disposition"].to_str().unwrap().contains("query.csv"));
    let text = csv.text().await.unwrap();
    assert_eq!(
        text,
        "customer,quantity,tags\r\nc0,0,\"[\"\"a\"\",\"\"q0\"\"]\"\r\nc1,1,\"[\"\"a\"\",\"\"q1\"\"]\"\r\nc2,2,\"[\"\"a\"\",\"\"q2\"\"]\"\r\n"
    );

    let parquet = query(json!({ "sql": "SELECT * FROM olap_orders", "format": "parquet" })).send().await.unwrap();
    assert_eq!(parquet.status(), 200);
    assert_eq!(parquet.headers()["x-rxferrix-rows"], "25");
    let bytes = parquet.bytes().await.unwrap();
    assert_eq!(&bytes[..4], b"PAR1");
    use parquet::file::reader::FileReader;
    let reader = parquet::file::reader::SerializedFileReader::new(bytes).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 25);
    let fields: Vec<String> = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    assert!(fields.contains(&"address".to_string()) && fields.contains(&"tags".to_string()), "{fields:?}");

    let too_big = query(json!({ "sql": "SELECT * FROM range(10) LIMIT 5", "format": "xml" })).send().await.unwrap();
    assert_eq!(too_big.status(), 400);
    // The temporary export files are gone.
    let leftovers: Vec<_> = std::fs::read_dir(t.dir())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(".olap-export-"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[tokio::test]
async fn exports_have_their_own_row_cap() {
    let mut options = olap(false);
    options.olap.max_result_rows = 10;
    options.olap.max_export_rows = 100;
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    let path = t.dir().join("out.csv");
    let ok =
        olap.export("SELECT * FROM range(50)", vec![], rxferrix::olap::OlapExportFormat::Csv, &path).await.unwrap();
    assert_eq!(ok.rows, 50, "beyond the query cap of 10");
    let e = olap
        .export("SELECT * FROM range(500)", vec![], rxferrix::olap::OlapExportFormat::Parquet, &path)
        .await
        .unwrap_err();
    assert_eq!(code(&e), "olap_query_failed");
}

#[tokio::test]
async fn an_export_interrupted_mid_stream_times_out() {
    let mut options = olap(false);
    options.olap.max_export_rows = u64::MAX;
    options.olap.export_timeout = Duration::from_millis(300);
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    let olap = t.app().olap().unwrap().clone();
    let path = t.dir().join("out.parquet");
    let started = std::time::Instant::now();
    // Rows stream from the start: the interrupt lands while the Parquet writer is taking batches.
    let e = olap
        .export(
            "SELECT a.range AS a, b.range AS b FROM range(100000000) a, range(1000) b",
            vec![],
            rxferrix::olap::OlapExportFormat::Parquet,
            &path,
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "olap_timeout", "{e:#}");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(rows(&t, "SELECT 1 AS one").await[0]["one"], 1);
}

#[tokio::test]
async fn null_typed_columns_are_null() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.olap_sync().await.unwrap();
    let r = rows(&t, "SELECT NULL AS x, [NULL] AS xs").await;
    assert_eq!((&r[0]["x"], &r[0]["xs"]), (&Value::Null, &json!([null])));
    let path = t.dir().join("nulls.csv");
    let olap = t.app().olap().unwrap().clone();
    let export = olap.export("SELECT NULL AS x", vec![], rxferrix::olap::OlapExportFormat::Csv, &path).await.unwrap();
    assert_eq!(export.rows, 1);
}

/// Running out of memory, or of the disk a query may spill to, names the server's settings (DuckDB's own advice is
/// a `SET` queries can't run).
#[tokio::test]
async fn out_of_memory_names_the_server_settings() {
    let mut options = olap(false);
    options.olap.memory_limit = Some(64 << 20);
    options.olap.threads = Some(1);
    options.olap.max_temp_bytes = 1 << 20;
    let t = TestApp::with_options(options).await.unwrap();
    t.olap_sync().await.unwrap();
    let e = sql(&t, "SELECT list(range) AS l FROM range(30000000)").await.unwrap_err();
    assert_eq!(code(&e), "olap_query_failed", "{e:#}");
    assert!(e.to_string().contains("--olap-memory"), "{e:#}");
    let e = sql(&t, "SELECT range % 1000003 AS k, count(*) FROM range(30000000) GROUP BY k ORDER BY k LIMIT 1")
        .await
        .unwrap_err();
    assert_eq!(code(&e), "olap_query_failed", "{e:#}");
    assert!(e.to_string().contains("--olap-temp-limit") || e.to_string().contains("--olap-memory"), "{e:#}");
}

/// `ctx.olap.export`: a whole result as a file for app code (here stored in file storage); list parameters; the
/// commit a typed result is as of; a `query_as` error naming its column.
#[tokio::test]
async fn app_exports_list_parameters_and_typed_results() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    for (i, c) in ["ann", "bob", "ann", "cy"].iter().enumerate() {
        t.mutation::<add>((c.to_string(), 1.0, i as i64)).await.unwrap();
    }
    t.olap_sync().await.unwrap();
    let (rows, size, first) = t.action::<export_orders>(("ann".to_string(),)).await.unwrap();
    assert_eq!((rows, first.as_str()), (2, "customer,quantity"));
    assert_eq!(size, "customer,quantity\r\nann,0\r\nann,2\r\n".len() as u64);
    let leftovers: Vec<_> = std::fs::read_dir(t.dir())
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.starts_with(".olap-export-"))
        .collect();
    assert!(leftovers.is_empty(), "the temporary file is gone: {leftovers:?}");

    // Storing the file was a commit of its own.
    t.olap_sync().await.unwrap();
    let latest = t.app().db().write_log().latest();
    let names = |n: &[&str]| (n.iter().map(|s| s.to_string()).collect::<Vec<_>>(),);
    assert_eq!(t.action::<count_customers>(names(&["ann", "cy"])).await.unwrap(), (3, latest));
    assert_eq!(t.action::<count_customers>(names(&[])).await.unwrap(), (0, latest), "an empty list");

    let e = t.action::<typed_null>(()).await.unwrap_err();
    assert_eq!(code(&e), "olap_query_failed");
    assert!(e.to_string().contains("(column `quantity`): invalid type: null"), "{e:#}");
}

/// Time zones work (ICU is compiled in), and the session's zone is UTC whatever the machine's, unchangeable.
#[tokio::test]
async fn time_zones_in_utc_sessions() {
    let t = TestApp::with_options(olap(false)).await.unwrap();
    t.mutation::<add>(("ann".to_string(), 1.0, 1)).await.unwrap();
    t.olap_sync().await.unwrap();
    // The copy's date-time columns are UTC `TIMESTAMP`s: `timezone(zone, col::TIMESTAMPTZ)` is their local time.
    let r = rows(
        &t,
        "SELECT current_setting('TimeZone') AS tz,
                timezone('Europe/Berlin', TIMESTAMP '2026-11-30 23:30:00'::TIMESTAMPTZ)::VARCHAR AS berlin,
                date_trunc('day', timezone('America/New_York', TIMESTAMP '2026-12-01 03:00:00'::TIMESTAMPTZ))::VARCHAR
                    AS ny_day,
                (TIMESTAMPTZ '2026-12-01 10:00:00+00')::VARCHAR AS shown,
                now() - INTERVAL 4 HOUR < now() AS earlier",
    )
    .await;
    assert_eq!(
        r[0],
        json!({
            "tz": "UTC",
            "berlin": "2026-12-01 00:30:00",
            "ny_day": "2026-11-30 00:00:00",
            "shown": "2026-12-01 10:00:00+00",
            "earlier": true
        })
    );
    // On a real column: the document's creation, an hour on in Berlin (winter).
    let r = rows(
        &t,
        "SELECT (timezone('Europe/Berlin', _created::TIMESTAMPTZ) - _created)::VARCHAR AS ahead FROM olap_orders",
    )
    .await;
    assert_eq!(r[0]["ahead"], "01:00:00", "{r:?}");
}

#[cfg(feature = "chrono")]
mod dates {
    use super::*;
    use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
    use rxferrix::prelude::*;

    #[table(name = "olap_events")]
    pub struct Event {
        pub at: DateTime<FixedOffset>,
        pub day: NaiveDate,
    }

    #[object]
    #[derive(Debug, PartialEq)]
    pub struct EventRow {
        pub at: DateTime<Utc>,
        pub day: NaiveDate,
        pub hour: i64,
    }

    #[internal_mutation]
    pub async fn add_event(ctx: &MutationCtx, at: String, day: String) -> Result<Id<Event>> {
        let at = DateTime::parse_from_rfc3339(&at).map_err(|e| UserError::new("bad", e.to_string()))?;
        let day = day.parse().map_err(|e: chrono::ParseError| UserError::new("bad", e.to_string()))?;
        ctx.db.insert(Event { at, day }).await
    }

    #[internal_action]
    pub async fn events_since(ctx: &ActionCtx, since: String) -> Result<Vec<EventRow>> {
        let since: DateTime<Utc> =
            since.parse().map_err(|e: chrono::ParseError| UserError::new("bad", e.to_string()))?;
        ctx.olap
            .query_as::<EventRow>(
                "SELECT \"at\", day, hour(\"at\") AS hour FROM olap_events WHERE \"at\" >= ? ORDER BY \"at\"",
                (since,),
            )
            .await
    }

    #[internal_action]
    pub async fn events_on_or_after(ctx: &ActionCtx, day: String) -> Result<i64> {
        let day: NaiveDate = day.parse().map_err(|e: chrono::ParseError| UserError::new("bad", e.to_string()))?;
        #[object]
        struct N {
            n: i64,
        }
        let rows = ctx
            .olap
            .query_as::<N>(
                "SELECT count(*) AS n FROM olap_events WHERE day >= ? AND day > ? - INTERVAL 1 YEAR",
                (day, day),
            )
            .await?;
        Ok(rows[0].n)
    }

    /// Date-time fields are UTC `TIMESTAMP` columns (their offset applied), dates `DATE`: date functions work on them,
    /// a `DateTime` is a parameter, and both come back as what they were.
    #[tokio::test]
    async fn dates_and_times_are_typed() {
        let t = TestApp::with_options(olap(false)).await.unwrap();
        t.mutation::<add_event>(("2025-10-09T08:53:20.123+02:00".to_string(), "2025-10-09".to_string())).await.unwrap();
        t.mutation::<add_event>(("2025-10-10T23:30:00Z".to_string(), "2025-10-10".to_string())).await.unwrap();
        t.olap_sync().await.unwrap();
        let out = sql(&t, "SELECT * FROM olap_events").await.unwrap();
        let types: BTreeMap<String, String> = out["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (c["name"].as_str().unwrap().into(), c["typeName"].as_str().unwrap().into()))
            .collect();
        assert_eq!((types["at"].as_str(), types["day"].as_str()), ("TIMESTAMP", "DATE"));
        let r =
            rows(&t, "SELECT strftime(date_trunc('day', \"at\"), '%Y-%m-%d') AS d FROM olap_events ORDER BY 1").await;
        assert_eq!(r, [json!({ "d": "2025-10-09" }), json!({ "d": "2025-10-10" })]);
        let got = t.action::<events_since>(("2025-10-09T07:00:00Z".to_string(),)).await.unwrap();
        assert_eq!(
            got,
            [EventRow {
                at: "2025-10-10T23:30:00Z".parse().unwrap(),
                day: NaiveDate::from_ymd_opt(2025, 10, 10).unwrap(),
                hour: 23
            }]
        );
        let got = t.action::<events_since>(("2025-10-09T06:00:00Z".to_string(),)).await.unwrap();
        assert_eq!(got[0].at, "2025-10-09T06:53:20.123Z".parse::<DateTime<Utc>>().unwrap(), "the offset applied");
        assert_eq!(got[0].hour, 6);
        let got = t.action::<events_on_or_after>(("2025-10-10".to_string(),)).await.unwrap();
        assert_eq!(got, 1, "a date parameter compares as a date");
        let got = t.action::<events_on_or_after>(("2025-10-09".to_string(),)).await.unwrap();
        assert_eq!(got, 2);
    }
}
