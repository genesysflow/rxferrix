//! Analytics: a columnar copy of the data in an embedded DuckDB, queried with read-only SQL from actions
//! (`ctx.olap`). Contract: docs/CONTRACT.md §1.11.
//!
//! The copy lives in `<data dir>/olap.duckdb` and follows the live database through the change journal
//! (`crate::db::journal`, consumer `Olap`): batches of commits are applied in DuckDB transactions, a few hundred
//! milliseconds behind. Each table has typed columns from its shape (`crate::shape`, [`columns`]) and is rebuilt when
//! there is no copy yet, after a restore, when its shape changes, when the journal can't continue it, or when it falls
//! more than [`OlapOptions::max_lag_bytes`] behind. A rebuild copies the data in chunks next to the tables queries
//! read, which stay available meanwhile (see `engine`). Queries see whole commits and report the ts the copy is
//! current to (`as_of_ts`).
//!
//! The DuckDB engine is behind the cargo feature `olap` (it adds ~32 MB to a static binary). Without it the API
//! exists, so app code compiles either way, and `--olap` fails at startup; queries fail with `olap_unavailable`.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::runtime::App;
use crate::{Result, UserError};

pub mod columns;
#[cfg(feature = "olap")]
mod engine;
#[cfg(feature = "olap")]
mod values;

use std::collections::BTreeMap;

/// The analytics copy's settings (`AppOptions::olap`).
#[derive(Debug, Clone)]
pub struct OlapOptions {
    /// Keep the copy (`--olap`). Needs the `olap` cargo feature.
    pub enabled: bool,
    /// DuckDB's memory limit in bytes (`--olap-memory`). Default: a quarter of the machine's memory (on Linux, of the
    /// cgroup's limit when that is less), so analytics leave the rest of the process room.
    pub memory_limit: Option<u64>,
    /// DuckDB's worker threads (`--olap-threads`). Default: half the cores.
    pub threads: Option<usize>,
    /// The most a query may spill to disk, in `<data dir>/olap.duckdb.tmp`, when it doesn't fit in memory
    /// (`--olap-temp-limit`); past it the query fails. Default: 4 GiB.
    pub max_temp_bytes: u64,
    /// The longest a query takes (`--olap-timeout`), waiting for `at_least` and for a free slot included; still
    /// running then, it is interrupted. Default: 30s.
    pub query_timeout: Duration,
    /// Queries running at once; more wait. Default: 4.
    pub max_concurrent_queries: usize,
    /// Exports (CSV, Parquet) running at once, apart from queries; more wait. Default: 1.
    pub max_concurrent_exports: usize,
    /// Queries and exports taking at least this long are logged (a warning with their SQL). Default: 1s.
    pub slow_query: Duration,
    /// Rows a query may return; more is an error (add a `LIMIT`). Default: 100k.
    pub max_result_rows: usize,
    /// Past this many bytes of journal waiting to be applied, the copy gives up following and is rebuilt instead, so
    /// the journal never grows without bound (`--olap-max-lag`). Default: 512 MiB.
    pub max_lag_bytes: u64,
    /// The least time between two catch-up runs that found commits to apply (a run reads and applies batches until it
    /// has caught up; a commit arriving once this has passed starts the next one at once), and how often the copy looks
    /// with nothing new. Default: 250ms.
    pub apply_every: Duration,
    /// Follow the database in the background. Off in tests that drive the copy with [`OlapService::sync`].
    pub background: bool,
    /// Rows an export (CSV, Parquet) may write. Default: 10M.
    pub max_export_rows: u64,
    /// An export still running after this long is interrupted. Default: 5 minutes.
    pub export_timeout: Duration,
    /// Documents a rebuild copies per snapshot: each chunk reads from a fresh one, so no read transaction stays open
    /// for a whole table, and batches are applied between chunks. Default: 20k.
    pub rebuild_chunk: usize,
}

impl Default for OlapOptions {
    fn default() -> Self {
        OlapOptions {
            enabled: false,
            memory_limit: None,
            threads: None,
            max_temp_bytes: 4 << 30,
            query_timeout: Duration::from_secs(30),
            max_concurrent_queries: 4,
            max_concurrent_exports: 1,
            slow_query: Duration::from_secs(1),
            max_result_rows: 100_000,
            max_lag_bytes: 512 << 20,
            apply_every: Duration::from_millis(250),
            background: true,
            max_export_rows: 10_000_000,
            export_timeout: Duration::from_secs(300),
            rebuild_chunk: 20_000,
        }
    }
}

/// The name of the copy's file in the data directory.
pub const FILE: &str = "olap.duckdb";

// ---------------------------------------------------------------------------------------------------------------------
// Results and parameters
// ---------------------------------------------------------------------------------------------------------------------

/// A query's rows as values in column order (what [`Olap::query`] and [`Olap::query_as`] are made from).
#[derive(Debug, Clone)]
pub(crate) struct Rows {
    pub columns: Vec<OlapColumn>,
    pub rows: Vec<Vec<Value>>,
    pub as_of_ts: u64,
}

impl Rows {
    fn into_result(self) -> OlapResult {
        let names: Vec<String> = self.columns.iter().map(|c| c.name.clone()).collect();
        let rows = self.rows.into_iter().map(|values| names.iter().cloned().zip(values).collect()).collect();
        OlapResult { columns: self.columns, rows, as_of_ts: self.as_of_ts }
    }

    /// Each row as `T`, its columns as the fields (no map of each row is built).
    fn deserialize<T: DeserializeOwned>(self) -> Result<Vec<T>> {
        let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
        // A name repeated (a join's `SELECT *`): the last column wins, as in `query`'s objects.
        let keep: Vec<bool> = (0..names.len()).map(|i| !names[i + 1..].contains(&names[i])).collect();
        let all = keep.iter().all(|k| *k);
        self.rows
            .into_iter()
            .map(|values| {
                let fields = names.iter().copied().zip(values).zip(&keep).filter(|(_, k)| all || **k).map(|(f, _)| f);
                serde_path_to_error::deserialize::<_, T>(RowDeserializer(fields)).map_err(|e| {
                    // The column (and the path inside it) that didn't fit: `null` in a non-`Option` field is often a
                    // value that didn't fit its column, or a column alias that isn't the field's (camelCase) name.
                    let path = e.path().to_string();
                    let at = if path == "." { String::new() } else { format!(" (column `{path}`)") };
                    UserError::new(
                        "olap_query_failed",
                        format!("A row doesn't deserialize as the requested type{at}: {}", e.into_inner()),
                    )
                    .into()
                })
            })
            .collect()
    }
}

/// The fields `T` reads when it deserializes from a struct (not a map, or a struct with flattened fields).
fn struct_fields<T: DeserializeOwned>() -> Option<&'static [&'static str]> {
    use serde::de::Error;
    struct Probe<'a>(&'a std::cell::Cell<Option<&'static [&'static str]>>);
    impl<'de> serde::Deserializer<'de> for Probe<'_> {
        type Error = serde_json::Error;

        fn deserialize_any<V: serde::de::Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Self::Error> {
            Err(Self::Error::custom("not a struct"))
        }

        fn deserialize_struct<V: serde::de::Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            self.0.set(Some(fields));
            Err(Self::Error::custom("probed"))
        }

        fn deserialize_option<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
            visitor.visit_some(self)
        }

        fn deserialize_newtype_struct<V: serde::de::Visitor<'de>>(
            self,
            _name: &'static str,
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            visitor.visit_newtype_struct(self)
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit unit_struct seq
            tuple tuple_struct map enum identifier ignored_any
        }
    }
    let fields = std::cell::Cell::new(None);
    let _ = T::deserialize(Probe(&fields));
    fields.get()
}

/// Columns named like a field that has no column of its own, but for case and underscores (`total_amount` for
/// `totalAmount`): `(column, field)`.
fn near_misses(columns: &[OlapColumn], fields: &[&str]) -> Vec<(String, String)> {
    let norm = |s: &str| s.replace('_', "").to_lowercase();
    let has_column = |f: &str| columns.iter().any(|c| c.name == f);
    columns
        .iter()
        .filter(|c| !fields.contains(&c.name.as_str()))
        .filter_map(|c| {
            let field = fields.iter().find(|f| !has_column(f) && norm(f) == norm(&c.name))?;
            Some((c.name.clone(), field.to_string()))
        })
        .collect()
}

/// A row as a JSON object would deserialize (what `query_as` did through `serde_json::Value`): a map, also inside an
/// `Option` (`Some`) or a newtype struct, without building the object.
struct RowDeserializer<I>(I);

impl<'de, 'a, I: Iterator<Item = (&'a str, Value)>> serde::Deserializer<'de> for RowDeserializer<I> {
    type Error = serde_json::Error;

    fn deserialize_any<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let mut map = serde::de::value::MapDeserializer::new(self.0);
        let value = visitor.visit_map(&mut map)?;
        map.end()?;
        Ok(value)
    }

    fn deserialize_option<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: serde::de::Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit unit_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

/// A query's result.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OlapResult {
    pub columns: Vec<OlapColumn>,
    /// One object per row, keyed by column name. Values: numbers, strings, booleans, `null`; lists and structs as
    /// arrays and objects; `JSON` columns parsed; timestamps and dates as ISO 8601 strings; blobs as
    /// `{"$bytes": "<base64>"}`; integers beyond 2^53 and decimals as numbers when they fit an `f64`.
    pub rows: Vec<Map<String, Value>>,
    /// The copy is current to this commit: it reflects every commit up to it and none after.
    pub as_of_ts: u64,
}

/// [`Olap::query_as_result`]'s result: rows deserialized as `T`.
#[derive(Debug, Clone)]
pub struct OlapResultOf<T> {
    pub rows: Vec<T>,
    pub columns: Vec<OlapColumn>,
    /// The copy is current to this commit: it reflects every commit up to it and none after.
    pub as_of_ts: u64,
}

/// A result column.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OlapColumn {
    pub name: String,
    /// DuckDB's type name (`BIGINT`, `VARCHAR`, `STRUCT(...)`, ...).
    pub type_name: String,
}

/// The file format of an export ([`OlapService::export`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OlapExportFormat {
    /// RFC 4180 CSV with a header row: strings as is, `null` empty, anything else as JSON.
    Csv,
    /// Apache Parquet (zstd), with DuckDB's types (lists and structs nested).
    Parquet,
}

impl OlapExportFormat {
    pub fn extension(self) -> &'static str {
        match self {
            OlapExportFormat::Csv => "csv",
            OlapExportFormat::Parquet => "parquet",
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            OlapExportFormat::Csv => "text/csv; charset=utf-8",
            OlapExportFormat::Parquet => "application/vnd.apache.parquet",
        }
    }
}

/// What an export wrote.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OlapExport {
    pub rows: u64,
    pub columns: Vec<OlapColumn>,
    pub as_of_ts: u64,
}

/// The largest file [`Olap::export`] returns (it is held in memory).
pub const MAX_APP_EXPORT_BYTES: u64 = 256 << 20;

/// A query's whole result as a file ([`Olap::export`]).
#[derive(Debug, Clone)]
pub struct OlapFile {
    /// The file: CSV (RFC 4180, a header row, nested values as JSON) or Parquet (zstd).
    pub bytes: Vec<u8>,
    pub format: OlapExportFormat,
    pub rows: u64,
    pub columns: Vec<OlapColumn>,
    pub as_of_ts: u64,
}

impl OlapValue {
    /// A JSON value as a parameter: numbers, strings, booleans and `null` as such, arrays and objects as JSON text.
    pub fn from_json(v: Value) -> OlapValue {
        match v {
            Value::Null => OlapValue::Null,
            Value::Bool(b) => OlapValue::Bool(b),
            Value::Number(n) => match (n.as_i64(), n.as_u64()) {
                (Some(i), _) => OlapValue::Int(i),
                (None, Some(u)) => OlapValue::UInt(u),
                (None, None) => OlapValue::Float(n.as_f64().unwrap_or(f64::NAN)),
            },
            Value::String(s) => OlapValue::Text(s),
            other => OlapValue::Text(other.to_string()),
        }
    }
}

/// A query parameter (`?` in the SQL, in order).
#[derive(Debug, Clone, PartialEq)]
pub enum OlapValue {
    Null,
    Bool(bool),
    Int(i64),
    /// An integer beyond `i64` (a `u64` or `usize`); DuckDB's `UBIGINT`.
    UInt(u64),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
    /// A UTC date and time, in microseconds since the Unix epoch: DuckDB's `TIMESTAMP`, the type of `_created` and of
    /// date-time fields (a `chrono::DateTime` converts to it).
    Timestamp(i64),
    /// A date, in days since 1970-01-01: DuckDB's `DATE`, the type of date fields (a `chrono::NaiveDate` converts to
    /// it).
    Date(i32),
    /// A list of values, for `x IN (SELECT unnest(?))` or `list_contains(?, x)`: made with [`OlapValue::list`] (a
    /// `Vec<u8>` is [`OlapValue::Bytes`]).
    List(Vec<OlapValue>),
}

impl OlapValue {
    /// A list parameter: `ctx.olap.query("SELECT … WHERE list_contains(?, status)", (OlapValue::list(["open", "new"]),))`.
    pub fn list<T: Into<OlapValue>>(values: impl IntoIterator<Item = T>) -> OlapValue {
        OlapValue::List(values.into_iter().map(Into::into).collect())
    }
}

macro_rules! olap_values {
    ($variant:ident => $($t:ty),*) => {
        $(impl From<$t> for OlapValue {
            fn from(v: $t) -> Self {
                OlapValue::$variant(v.into())
            }
        })*
    };
}
olap_values!(Bool => bool);
olap_values!(Int => i8, i16, i32, i64, u8, u16, u32);
olap_values!(UInt => u64);
olap_values!(Float => f32, f64);
olap_values!(Text => String, &str, &String);
olap_values!(Bytes => Vec<u8>);

impl From<usize> for OlapValue {
    fn from(v: usize) -> Self {
        OlapValue::UInt(v as u64)
    }
}

impl From<isize> for OlapValue {
    fn from(v: isize) -> Self {
        OlapValue::Int(v as i64)
    }
}

#[cfg(feature = "chrono")]
impl<Tz: chrono::TimeZone> From<chrono::DateTime<Tz>> for OlapValue {
    fn from(t: chrono::DateTime<Tz>) -> Self {
        OlapValue::Timestamp(t.timestamp_micros())
    }
}

#[cfg(feature = "chrono")]
impl From<chrono::NaiveDate> for OlapValue {
    fn from(d: chrono::NaiveDate) -> Self {
        const EPOCH: chrono::NaiveDate = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        OlapValue::Date(d.signed_duration_since(EPOCH).num_days() as i32)
    }
}

impl From<crate::Bytes> for OlapValue {
    fn from(b: crate::Bytes) -> Self {
        OlapValue::Bytes(b.0)
    }
}

impl<T> From<crate::Id<T>> for OlapValue {
    fn from(id: crate::Id<T>) -> Self {
        OlapValue::Text(id.to_string())
    }
}

impl<T: Into<OlapValue>> From<Option<T>> for OlapValue {
    fn from(v: Option<T>) -> Self {
        v.map_or(OlapValue::Null, Into::into)
    }
}

/// The parameters of a query: `()`, a tuple of up to 8 values, or a `Vec<OlapValue>`.
pub trait OlapParams {
    fn into_params(self) -> Vec<OlapValue>;
}

impl OlapParams for () {
    fn into_params(self) -> Vec<OlapValue> {
        Vec::new()
    }
}

impl OlapParams for Vec<OlapValue> {
    fn into_params(self) -> Vec<OlapValue> {
        self
    }
}

macro_rules! olap_tuples {
    ($(($($t:ident),+)),*) => {
        $(impl<$($t: Into<OlapValue>),+> OlapParams for ($($t,)+) {
            #[allow(non_snake_case)]
            fn into_params(self) -> Vec<OlapValue> {
                let ($($t,)+) = self;
                vec![$($t.into()),+]
            }
        })*
    };
}
olap_tuples!(
    (A),
    (A, B),
    (A, B, C),
    (A, B, C, D),
    (A, B, C, D, E),
    (A, B, C, D, E, F),
    (A, B, C, D, E, F, G),
    (A, B, C, D, E, F, G, H)
);

// ---------------------------------------------------------------------------------------------------------------------
// ctx.olap
// ---------------------------------------------------------------------------------------------------------------------

/// `ctx.olap` in actions: read-only SQL over the analytics copy. Not in queries or mutations: the copy lags the data
/// by a few hundred milliseconds and is not reactive.
///
/// One `SELECT` per call (`WITH … SELECT` included); no files, network, extensions or settings; at most
/// [`OlapOptions::max_result_rows`] rows; interrupted after [`OlapOptions::query_timeout`]. Tables are named like
/// rxferrix's, with `_id`, `_creationTime` (ms) and `_ts` (commit ts) before their fields. Errors are user errors:
/// `olap_unavailable` (off, not built yet), `olap_query_failed` (DuckDB's message), `olap_timeout`.
///
/// Cheap to clone: `let olap = if fresh { ctx.olap.latest() } else { ctx.olap.clone() };`.
#[derive(Clone)]
pub struct Olap {
    app: App,
    at_least: u64,
}

impl Olap {
    pub(crate) fn new(app: App) -> Olap {
        Olap { app, at_least: 0 }
    }

    /// Wait (up to the query timeout) until the copy has applied commit `ts` before querying: after
    /// `ctx.run_mutation`, pass its commit ts to read its writes (`App::execute_mutation` returns it).
    pub fn at_least(&self, ts: u64) -> Olap {
        Olap { app: self.app.clone(), at_least: ts.max(self.at_least) }
    }

    /// Wait until the copy has applied every commit made so far, then query.
    pub fn latest(&self) -> Olap {
        self.at_least(self.app.db().write_log().latest())
    }

    /// Run one `SELECT` with positional `?` parameters.
    pub async fn query(&self, sql: &str, params: impl OlapParams) -> Result<OlapResult> {
        Ok(self.rows(sql, params).await?.into_result())
    }

    /// [`Olap::query`], each row deserialized as `T` (columns are the fields: alias them to match, `AS "totalAmount"`
    /// for an `#[object]` field `total_amount`). Columns `T` has no field for are logged as a warning, once per SQL.
    pub async fn query_as<T: DeserializeOwned>(&self, sql: &str, params: impl OlapParams) -> Result<Vec<T>> {
        let rows = self.rows(sql, params).await?;
        warn_unused::<T>(sql, &rows);
        rows.deserialize()
    }

    /// [`Olap::query_as`], with the result's columns and the commit the copy was current to.
    pub async fn query_as_result<T: DeserializeOwned>(
        &self,
        sql: &str,
        params: impl OlapParams,
    ) -> Result<OlapResultOf<T>> {
        let rows = self.rows(sql, params).await?;
        warn_unused::<T>(sql, &rows);
        let (columns, as_of_ts) = (rows.columns.clone(), rows.as_of_ts);
        Ok(OlapResultOf { rows: rows.deserialize()?, columns, as_of_ts })
    }

    /// Run one `SELECT` and return its whole result as a CSV or Parquet file: for results larger than
    /// [`OlapOptions::max_result_rows`], up to [`OlapOptions::max_export_rows`] rows, interrupted after
    /// [`OlapOptions::export_timeout`], one export at a time per [`OlapOptions::max_concurrent_exports`]. The file is
    /// held in memory, at most [`MAX_APP_EXPORT_BYTES`]. For a download link, store it with
    /// `ctx.storage.store(file.bytes, Some(file.format.content_type()))` and use `ctx.storage.get_download_url`.
    pub async fn export(&self, sql: &str, params: impl OlapParams, format: OlapExportFormat) -> Result<OlapFile> {
        let service = self.app.olap().ok_or_else(unavailable)?;
        // Written by DuckDB to a temporary file next to the data (deleted when dropped), then read back.
        let file = tempfile::Builder::new()
            .prefix(".olap-export-")
            .suffix(&format!(".{}", format.extension()))
            .tempfile_in(self.app.dir())?;
        let export = service.export_at(sql, params.into_params(), format, file.path(), self.at_least).await?;
        let size = tokio::fs::metadata(file.path()).await?.len();
        if size > MAX_APP_EXPORT_BYTES {
            return Err(UserError::new(
                "olap_query_failed",
                format!(
                    "The export is {} MiB, more than ctx.olap.export holds in memory ({} MiB): narrow it, or write it \
                     to a file from an app route (OlapService::export)",
                    size >> 20,
                    MAX_APP_EXPORT_BYTES >> 20
                ),
            )
            .into());
        }
        let bytes = tokio::fs::read(file.path()).await?;
        Ok(OlapFile { bytes, format, rows: export.rows, columns: export.columns, as_of_ts: export.as_of_ts })
    }

    async fn rows(&self, sql: &str, params: impl OlapParams) -> Result<Rows> {
        let service = self.app.olap().ok_or_else(unavailable)?;
        service.query(sql, params.into_params(), self.at_least).await
    }
}

/// Warn about columns a `query_as` type ignores that look meant for one of its fields (once per SQL text checked,
/// for at most a thousand of them).
fn warn_unused<T: DeserializeOwned>(sql: &str, rows: &Rows) {
    static CHECKED: std::sync::Mutex<Option<std::collections::HashSet<String>>> = std::sync::Mutex::new(None);
    {
        let mut checked = CHECKED.lock().unwrap_or_else(|e| e.into_inner());
        let checked = checked.get_or_insert_default();
        if checked.len() >= 1000 || !checked.insert(sql.to_string()) {
            return;
        }
    }
    let Some(fields) = struct_fields::<T>() else { return };
    let misses = near_misses(&rows.columns, fields);
    if misses.is_empty() {
        return;
    }
    tracing::warn!(
        columns = ?misses,
        sql = sql.chars().take(200).collect::<String>(),
        "olap: query_as fields get no value from columns named like them ((column, field) pairs): alias the column \
         as the field is named, e.g. AS \"totalAmount\" (#[object] fields are camelCase)"
    );
}

fn unavailable() -> crate::Error {
    let why = if cfg!(feature = "olap") {
        "Analytics are off: start the server with --olap (AppOptions::olap.enabled)"
    } else {
        "Analytics are not available: this binary was built without the `olap` cargo feature"
    };
    UserError::new("olap_unavailable", why).into()
}

// ---------------------------------------------------------------------------------------------------------------------
// The service
// ---------------------------------------------------------------------------------------------------------------------

/// The copy's state for the dashboard, `/metrics` and `GET /api/admin/olap`.
#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OlapStatus {
    /// `ready` (queries are answered, also while tables are rebuilt: see `rebuilding`), `building` (no copy of this
    /// database yet), or `failed` (the last attempt to follow the data failed; retried).
    pub state: String,
    /// Why the copy is being built, or the last error.
    pub detail: Option<String>,
    /// Tables being rebuilt next to the ones queries read.
    pub rebuilding: Option<OlapRebuildStatus>,
    /// The copy reflects every commit up to this one.
    pub applied_ts: u64,
    /// The newest commit.
    pub latest_ts: u64,
    /// Commit time (ms) of `applied_ts`.
    pub applied_time: f64,
    /// How long the oldest commit the copy doesn't reflect yet has been waiting (0 when it is current).
    pub lag_ms: f64,
    /// The tables queries read.
    pub tables: Vec<OlapTableStatus>,
    /// Size of `olap.duckdb` (and its WAL).
    pub size_bytes: u64,
    /// Documents written into the copy since the server started (rebuilds included).
    pub rows_applied: u64,
    /// Rebuilds (of every table, or of a table whose shape changed) since the server started.
    pub rebuilds: u64,
    /// Queries and exports since the server started.
    pub queries: OlapQueryStats,
}

/// A rebuild in progress.
#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OlapRebuildStatus {
    pub reason: String,
    /// Every table is rebuilt (else only `tables`, while the others keep following the data). Whether the tables
    /// queries read follow the data meanwhile is `frozen`.
    pub full: bool,
    pub tables: Vec<String>,
    /// Documents copied so far.
    pub documents_copied: u64,
    /// The tables queries read don't follow the data until it is done: they stay as of `applied_ts`, and a query
    /// waiting for a later commit (`latest()`, `at_least`) fails at once with `olap_unavailable`.
    pub frozen: bool,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OlapTableStatus {
    pub name: String,
    pub rows: u64,
    pub columns: Vec<OlapColumn>,
    /// Rows whose value didn't fit the column's type, so it holds `NULL` instead (the value as stored is in the row's
    /// `_mismatches`), per column: the rows that hold one now.
    pub mismatches: BTreeMap<String, u64>,
}

/// Counts of queries (app and admin) and exports, and how long queries took.
#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OlapQueryStats {
    pub queries: u64,
    /// Queries DuckDB refused or failed with `olap_query_failed` (bad SQL, too many rows, ...). A `query_as` whose rows
    /// don't deserialize ran fine: it counts as a query.
    pub failed: u64,
    /// Queries that failed with `olap_timeout`.
    pub timeouts: u64,
    /// Queries that failed with `olap_unavailable`.
    pub unavailable: u64,
    pub exports: u64,
    pub exports_failed: u64,
    /// Queries and exports that took at least `OlapOptions::slow_query`.
    pub slow: u64,
    #[serde(skip)]
    pub(crate) durations: crate::ops::metrics::Histogram,
}

impl OlapQueryStats {
    #[cfg_attr(not(feature = "olap"), allow(dead_code))]
    pub(crate) fn record(&mut self, export: bool, ok: bool, code: Option<&str>, took: Duration, slow: bool) {
        self.slow += slow as u64;
        if export {
            self.exports += 1;
            self.exports_failed += !ok as u64;
            return;
        }
        self.queries += 1;
        match code {
            _ if ok => {}
            Some("olap_timeout") => self.timeouts += 1,
            Some("olap_unavailable") => self.unavailable += 1,
            _ => self.failed += 1,
        }
        self.durations.observe(took.as_secs_f64());
    }
}

/// The running copy (`App::olap`).
pub struct OlapService {
    #[cfg(feature = "olap")]
    engine: Arc<engine::Engine>,
}

impl std::fmt::Debug for OlapService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OlapService").finish_non_exhaustive()
    }
}

/// Open the copy if the app's options ask for it. Called once by `App::open`, before replication starts.
pub(crate) async fn start(app: &App) -> Result<Option<Arc<OlapService>>> {
    if !app.options().olap.enabled {
        return Ok(None);
    }
    #[cfg(feature = "olap")]
    {
        let engine = engine::Engine::open(app).await?;
        if app.options().olap.background {
            tokio::spawn(engine::run(engine.clone(), app.downgrade()));
        }
        Ok(Some(Arc::new(OlapService { engine })))
    }
    #[cfg(not(feature = "olap"))]
    {
        anyhow::bail!("--olap needs the `olap` cargo feature: build with `--features rxferrix/olap`")
    }
}

impl OlapService {
    async fn query(&self, sql: &str, params: Vec<OlapValue>, at_least: u64) -> Result<Rows> {
        #[cfg(feature = "olap")]
        {
            self.engine.query(sql, params, at_least).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = (sql, params, at_least);
            Err(unavailable())
        }
    }

    /// Run one SELECT (the same sandbox as [`Olap::query`]) and write its whole result to `path` as CSV or Parquet,
    /// up to [`OlapOptions::max_export_rows`] rows, interrupted after [`OlapOptions::export_timeout`].
    pub async fn export(
        &self,
        sql: &str,
        params: Vec<OlapValue>,
        format: OlapExportFormat,
        path: &std::path::Path,
    ) -> Result<OlapExport> {
        #[cfg(feature = "olap")]
        {
            self.engine.export(sql, params, format, path.to_path_buf(), 0).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = (sql, params, format, path);
            Err(unavailable())
        }
    }

    async fn export_at(
        &self,
        sql: &str,
        params: Vec<OlapValue>,
        format: OlapExportFormat,
        path: &std::path::Path,
        at_least: u64,
    ) -> Result<OlapExport> {
        #[cfg(feature = "olap")]
        {
            self.engine.export(sql, params, format, path.to_path_buf(), at_least).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = (sql, params, format, path, at_least);
            Err(unavailable())
        }
    }

    /// Run one SELECT for an admin (the dashboard's console): the same sandbox as [`Olap::query`].
    pub async fn admin_query(&self, sql: &str, params: Vec<OlapValue>) -> Result<OlapResult> {
        Ok(self.query(sql, params, 0).await?.into_result())
    }

    /// One unit of the follow loop's work (apply a few batches, copy one chunk of a rebuild, swap in what is done).
    /// Returns whether it did anything. For tests that interleave writes with a rebuild.
    #[doc(hidden)]
    pub async fn step(&self, app: &App) -> Result<bool> {
        #[cfg(feature = "olap")]
        {
            self.engine.step_once(app).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = app;
            Ok(false)
        }
    }

    /// Bring the copy up to the newest commit now (building it first if needed). For tests and shutdown.
    pub async fn sync(&self, app: &App) -> Result<()> {
        #[cfg(feature = "olap")]
        {
            self.engine.sync(app).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = app;
            Ok(())
        }
    }

    pub async fn status(&self, app: &App) -> OlapStatus {
        #[cfg(feature = "olap")]
        {
            self.engine.status(app).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = app;
            OlapStatus::default()
        }
    }

    /// Ask for every table to be rebuilt; the background loop (or the next [`OlapService::sync`]) does it. Each new
    /// table is built next to the one queries read, which keeps following the data until the new one replaces it
    /// (`latest()` keeps working). A copy that can't be followed meanwhile is rebuilt whole, served as of its commit.
    pub fn request_rebuild(&self, why: &str) {
        #[cfg(feature = "olap")]
        self.engine.request_rebuild_following(why);
        #[cfg(not(feature = "olap"))]
        let _ = why;
    }

    /// Rebuild every table the way a restore, a journal gap or falling behind does: the copy queries read stops
    /// following the data (`latest()` fails with `olap_unavailable`) until the new one replaces it. For tests.
    #[doc(hidden)]
    pub fn request_full_rebuild(&self, why: &str) {
        #[cfg(feature = "olap")]
        self.engine.request_rebuild(why);
        #[cfg(not(feature = "olap"))]
        let _ = why;
    }

    /// Rebuild every table now (see [`OlapService::request_rebuild`]), and wait for it.
    pub async fn rebuild(&self, app: &App) -> Result<()> {
        #[cfg(feature = "olap")]
        {
            self.engine.request_rebuild_following("requested");
            self.engine.sync(app).await
        }
        #[cfg(not(feature = "olap"))]
        {
            let _ = app;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rows_deserialize_by_column_name_the_last_one_winning() {
        #[derive(serde::Deserialize, Debug, PartialEq)]
        struct Row {
            a: i64,
            b: String,
        }
        let column = |name: &str| OlapColumn { name: name.into(), type_name: "BIGINT".into() };
        let rows = || Rows {
            columns: vec![column("a"), column("b"), column("a")],
            rows: vec![vec![json!(1), json!("x"), json!(3)], vec![json!(4), json!("y"), json!(6)]],
            as_of_ts: 9,
        };
        let got: Vec<Row> = rows().deserialize().unwrap();
        assert_eq!(got, [Row { a: 3, b: "x".into() }, Row { a: 6, b: "y".into() }]);
        // Wrapped as a JSON object would be.
        #[derive(serde::Deserialize, Debug, PartialEq)]
        struct Wrapped(Row);
        let got: Vec<Option<Wrapped>> = rows().deserialize().unwrap();
        assert_eq!(got[1], Some(Wrapped(Row { a: 6, b: "y".into() })));
        let got: Vec<serde_json::Map<String, Value>> = rows().deserialize().unwrap();
        assert_eq!(got[0], json!({ "a": 3, "b": "x" }).as_object().unwrap().clone());
        // `query`'s objects agree.
        assert_eq!(rows().into_result().rows[0], json!({ "a": 3, "b": "x" }).as_object().unwrap().clone());
    }

    #[test]
    fn a_row_that_doesnt_deserialize_names_its_column() {
        #[derive(serde::Deserialize, Debug)]
        #[allow(dead_code)]
        struct Row {
            a: i64,
            b: i64,
        }
        let column = |name: &str| OlapColumn { name: name.into(), type_name: "BIGINT".into() };
        let rows =
            Rows { columns: vec![column("a"), column("b")], rows: vec![vec![json!(1), json!(null)]], as_of_ts: 1 };
        let e = rows.clone().deserialize::<Row>().unwrap_err();
        assert!(e.to_string().contains("(column `b`): invalid type: null"), "{e}");
    }

    #[test]
    fn near_misses_are_columns_named_like_a_field_without_one() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        #[allow(dead_code)]
        struct Row {
            total_amount: Option<f64>,
            n: i64,
        }
        let column = |name: &str| OlapColumn { name: name.into(), type_name: "BIGINT".into() };
        let columns = [column("_id"), column("total_amount"), column("n")];
        let fields = struct_fields::<Row>().expect("a struct");
        assert_eq!(fields, ["totalAmount", "n"]);
        assert_eq!(near_misses(&columns, fields), [("total_amount".to_string(), "totalAmount".to_string())]);
        assert!(near_misses(&[column("totalAmount"), column("total_amount")], fields).is_empty(), "it has its column");
        assert!(struct_fields::<serde_json::Map<String, Value>>().is_none());
        assert_eq!(struct_fields::<Option<Row>>(), Some(fields));
    }
}
