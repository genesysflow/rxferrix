# SQL analytics

Use analytics for reports with joins, groupings, or time series over many documents. RxFerrix keeps a separate DuckDB copy of selected app data and lets actions query it with read-only SQL.

The copy follows committed changes asynchronously. It is usually a little behind the live database, and results are not reactive subscriptions. Use [aggregates](/guide/aggregates) for counts and sums that must update transactionally with every write.

## Enable both build and runtime support

Enable the `olap` feature on your app's `rxferrix` dependency, then start with `serve --olap`. The Cargo feature compiles DuckDB; the flag starts the copy. The first feature-enabled build can take several minutes, and so can a debug build after `cargo clean`: building DuckDB optimized and without debug info runs analytics at release speed in debug builds and halves the debug binary (1.5 GB to 0.75 GB for the todo example). `rxferrix new` apps have this, commented out, in `Cargo.toml`:

```toml
[profile.dev.package.libduckdb-sys]
opt-level = 3
debug = false
```

rxferrix pins the `duckdb` crate to one minor version, since that crate changes its API between minor versions; an app that depends on `duckdb` itself must use the same one (`cargo tree -i duckdb` shows it).

The repository examples forward this feature, so you can run:

```sh
cargo run -p todo-server --features olap -- serve --dev --olap \
  --codegen-out examples/todo/web/src/lib/rxferrix
```

Without build support or an enabled runtime, analytics calls return `olap_unavailable`.

## Query from an action

This example reports on the todo example's table:

```rust
use rxferrix::prelude::*;

#[object]
pub struct DayStats {
    pub day: String,
    pub added: i64,
    pub completed: i64,
}

#[action]
pub async fn stats_by_day(ctx: &ActionCtx) -> Result<Vec<DayStats>> {
    ctx.olap.query_as::<DayStats>(
        "SELECT strftime(_created, '%Y-%m-%d') AS day,
                count(*) AS added,
                count(*) FILTER (WHERE done) AS completed
         FROM todos GROUP BY day ORDER BY day",
        (),
    ).await
}
```

`query_as` deserializes rows into your result type. SQL column names must match its serialized field names, and `#[object]` fields serialize in camelCase: a field `total_amount` needs `AS "totalAmount"` (DuckDB keeps a quoted alias's case). A column named like a field but for case and underscores is logged as a warning, since an `Option` field would silently stay `None`. A row that doesn't deserialize fails with `olap_query_failed`, naming the column. `query_as_result` also returns the columns and `as_of_ts`.

Use `?` parameters for input values rather than constructing SQL from user text. Parameters can be any integer, float, string, bool, `Id`, bytes, (with the `chrono` feature) a `DateTime` or `NaiveDate`, or a list made with `OlapValue::list`, for `WHERE list_contains(?, status)` (an empty list matches nothing).

`ctx.olap` can be cloned, so one value can stand for either freshness: `let olap = if fresh { ctx.olap.latest() } else { ctx.olap.clone() };`.

The SQL sandbox does not provide row-level app authorization. A public analytics action must check who may run the report and scope its SQL to the data they can read. The chat example's `insights.rs` demonstrates channel-scoped reports.

## Understand the copied schema

Tables keep their app table names. Columns include `_id`, `_creationTime` in milliseconds, `_created` (the same instant as a UTC TIMESTAMP, for date functions), `_ts` for commit time, and fields derived from the Rust type. `Bytes` becomes a BLOB, chrono's `DateTime` a UTC TIMESTAMP and `NaiveDate` a DATE, vectors/lists become lists, and supported nested objects become STRUCTs; other values use JSON.

A stored value that doesn't fit its column's type (a document written before the field's type changed, say) reads as NULL, and the row's `_mismatches` column keeps it as stored, as JSON: `SELECT _id, _mismatches FROM orders WHERE _mismatches IS NOT NULL` lists the documents to fix. The Analytics page and `/api/admin/olap` count these rows per column as `mismatches`, a count that goes down as the documents are fixed or deleted.

Date-time columns hold UTC. Time zones work in SQL (the server's own zone never applies: every session is UTC). For local days, convert a column with `timezone(zone, column::TIMESTAMPTZ)`:

```sql
SELECT date_trunc('day', timezone('Europe/Berlin', _created::TIMESTAMPTZ)) AS day, count(*) AS orders
FROM orders GROUP BY day ORDER BY day
```

`column AT TIME ZONE 'Europe/Berlin'` reads the UTC value as Berlin wall-clock time instead, the opposite conversion.

Selected system tables such as `_users`, `_storage`, and `_scheduled_jobs` are included. Tables containing credentials, sessions, settings, environment secrets, and the audit log are excluded.

## Control freshness and limits

The general query result includes `as_of_ts`, the commit timestamp represented by the copy. After an action runs a mutation, use `ctx.olap.latest()` for a query that waits to include that work. Do not assume the ordinary copy already includes the immediately preceding write.

Each call accepts one read-only SELECT. File access, network access, extensions, and changing settings are disabled. App queries return at most 100,000 rows and default to a 30-second timeout, which covers waiting for `latest()` and for a free query slot as well as running. Errors include `olap_query_failed`, `olap_timeout`, and `olap_unavailable`. They are user errors, so an action that returns one with `?` passes it to its caller, DuckDB's message (which can name your tables, columns and SQL) included, even outside `--dev`: map it to your own error first if callers shouldn't see it. A query that runs out of memory or spill space fails with `olap_query_failed`; the server's `--olap-memory` and `--olap-temp-limit` set those, not SQL.

## Export results for your users

For a larger result, `ctx.olap.export(sql, params, OlapExportFormat::Csv)` (or `Parquet`) returns the whole result as a file, up to 10 million rows and 256 MiB, run under the export timeout and slot. Store it and hand back a link:

```rust
#[action]
pub async fn export_orders(ctx: &ActionCtx, from: String) -> Result<String> {
    // Check who may export first: the sandbox has no row-level authorization.
    let file = ctx.olap.export(
        "SELECT * FROM orders WHERE _created >= ?::TIMESTAMP ORDER BY _created",
        (from,),
        OlapExportFormat::Csv,
    ).await?;
    let id = ctx.storage.store(file.bytes, Some(file.format.content_type())).await?;
    Ok(ctx.storage.get_download_url(id, std::time::Duration::from_secs(600)).await?.expect("just stored"))
}
```

A browser can open the download URL directly, without an `Authorization` header. Delete such files when they are no longer needed (a cron, say). For files beyond 256 MiB, write to a file with `App::olap()`'s `OlapService::export` from an app route.

DuckDB runs inside the server process, so its defaults leave the server room: a quarter of the memory, half the cores, and at most 4 GB spilled to disk by a large query. Tune `--olap-memory`, `--olap-threads`, `--olap-temp-limit`, `--olap-timeout`, and `--olap-max-lag` for the server.

A table whose Rust type changed is rebuilt alone, next to the old one; queries keep reading the old table until the new one replaces it. A rebuild requested from the dashboard rebuilds every table the same way, each next to the one queries read. A copy that falls too far behind, or that can't follow the journal (a gap in it), rebuilds every table too, but meanwhile queries read the copy as it was, and `latest()` fails with `olap_unavailable` rather than waiting (also when it was already waiting as the rebuild started). A query that names a column a table being rebuilt will have, but the table queries read doesn't, also gets `olap_unavailable` until the new table is in. Only a server with no copy yet (or after a restore) answers `olap_unavailable` until the first one is built.

## Inspect and test analytics

The dashboard's **Analytics** page shows copy state, lag, a rebuild in progress, query counts, tables with values that didn't fit, and a SQL editor with CSV/Parquet downloads. `/api/admin/olap` and Prometheus metrics (query counts and durations, slow queries, rebuilds) expose state for operations. Queries taking a second or more are logged with their SQL.

`#[rxferrix::test(olap)]` runs a test against the app's configuration with the copy enabled; it follows the data in the background, so `latest()` works as in production, and `t.olap_sync().await?` brings it up to date. `TestApp::configured_with(app::configure(), |o| o.olap.enabled = true)` does the same from a `#[tokio::test]`. For explicit progress, also set `o.olap.background = false` and call `t.olap_sync().await?` before querying.

The copy lives in `<data dir>/olap.duckdb`. It is derived data, so backups skip it. See the [analytics reference](/CONTRACT#_1-11-analytics-olap) for parameters, freshness barriers, and admin export limits.
