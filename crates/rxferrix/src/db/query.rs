//! The document query API used by functions: `QueryDb` (reads), `MutationDb` (reads + writes), `Query` and
//! `IndexRange`.
//!
//! Every read is an index range scan (or a `by_id` point lookup) and is recorded in the context's [`ReadSet`].
//!
//! There are two front ends over one scan core:
//! - the typed API (`db.query::<T>()`, `db.insert(value)`, ...) used by app functions, and
//! - an untyped API working on table names and JSON (`db.query_table("todos")`, `db.get_raw(id)`,
//!   `db.insert_raw("todos", json)`, ...) used by the dashboard. Untyped writes are validated with the table's
//!   `TableDef::validate`, so they can't store a document the typed API couldn't read back.
//!
//! Both resolve to a [`ScanPlan`] (table, index, key range, order), which [`scan`] and
//! [`crate::db::pagination`] execute; only the decoding of rows (`Doc<T>` vs JSON) differs.

use std::borrow::Cow;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use rusqlite::Connection;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::db::catalog::{Catalog, IndexId, IndexInfo, TableInfo};
use crate::db::pagination::{PaginationOpts, PaginationResult};
use crate::db::patch::IntoPatch;
use crate::db::readset::{KeyRange, ReadSet};
use crate::db::search::{SearchFilter, SearchQuery};
use crate::db::{Deadline, Snapshot, WriteTxn, check_table, storage};
use crate::id::{DocId, Id};
use crate::keys;
use crate::private::check_fields;
use crate::schema::{BY_CREATION_TIME, Doc, Field, Index, IndexPrefix, Order, SearchIndex, Table};

/// Rows fetched per SQL round trip when scanning.
pub(super) const SCAN_BATCH: usize = 256;

#[derive(Clone)]
pub(crate) enum Source {
    Snapshot(Arc<Snapshot>),
    Write(Arc<WriteTxn>),
}

/// Read access to the database, at a snapshot (queries) or inside the write transaction (mutations).
pub struct QueryDb {
    source: Source,
    catalog: Arc<Catalog>,
    read_set: Arc<Mutex<ReadSet>>,
    /// The query timeout, for a query's reads at a snapshot (a mutation's are bounded by its transaction's). Shared
    /// by every [`QueryDb::share`], like the read set.
    deadline: Arc<std::sync::OnceLock<Arc<Deadline>>>,
}

impl QueryDb {
    pub(crate) fn new(source: Source, catalog: Arc<Catalog>) -> Self {
        QueryDb { source, catalog, read_set: Arc::new(Mutex::new(ReadSet::new())), deadline: Default::default() }
    }

    /// Reads at a snapshot fail with `deadline`'s error once it has passed (the query timeout), here and in every
    /// [`QueryDb::share`]. Set once: a later deadline is ignored.
    pub(crate) fn set_deadline(&self, deadline: Arc<Deadline>) {
        let _ = self.deadline.set(deadline);
    }

    /// Another handle on the same source that records into the same read set (e.g. for `ctx.storage`, whose reads
    /// must invalidate the query like `ctx.db`'s).
    pub(crate) fn share(&self) -> QueryDb {
        QueryDb {
            source: self.source.clone(),
            catalog: self.catalog.clone(),
            read_set: self.read_set.clone(),
            deadline: self.deadline.clone(),
        }
    }

    /// A handle to this context's read set. The runtime keeps one so it can still read it after the handler (which
    /// owns the context) has finished, including when the handler failed.
    pub(crate) fn read_set_handle(&self) -> Arc<Mutex<ReadSet>> {
        self.read_set.clone()
    }

    /// Run `f` on the connection, its time counted as the execution's database time.
    pub(super) fn with_conn<R>(&self, f: impl FnOnce(&Connection) -> anyhow::Result<R>) -> anyhow::Result<R> {
        match &self.source {
            Source::Snapshot(s) => {
                if let Some(deadline) = self.deadline.get() {
                    deadline.check()?;
                }
                crate::log::timed_db(|| s.with_conn(f))
            }
            Source::Write(t) => {
                t.check_deadline()?;
                crate::log::timed_db(|| t.with_state(|s| f(s.reads())))
            }
        }
    }

    /// The stored JSON of the document `id`; in a mutation, kept for a write to the same document that follows.
    fn stored_json(&self, id: DocId) -> anyhow::Result<Option<Arc<str>>> {
        match &self.source {
            Source::Snapshot(_) => self.with_conn(|c| Ok(storage::get_row(c, &id.0)?.map(|(_, json)| json))),
            Source::Write(t) => {
                t.check_deadline()?;
                crate::log::timed_db(|| t.with_state(|s| s.stored_json(id)))
            }
        }
    }

    /// Record keys as read, and nothing else of their documents ([`ReadSet::record`]).
    pub(super) fn record(&self, index_id: IndexId, range: KeyRange) {
        self.record_with(|read_set| read_set.record(index_id, range));
    }

    /// Record the documents in a range of an ordinary index as read ([`ReadSet::record_documents`]).
    pub(super) fn record_documents(&self, index_id: IndexId, range: KeyRange) {
        self.record_with(|read_set| read_set.record_documents(index_id, range));
    }

    fn record_with(&self, f: impl FnOnce(&mut ReadSet)) {
        // Only a query run at a snapshot has its read set read (to know when its result goes stale); inside the
        // write transaction (a mutation, or a query it runs) recording would only cost a lock and an allocation on
        // the single writer's critical path.
        if matches!(self.source, Source::Write(_)) {
            return;
        }
        f(&mut self.read_set.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// The time (ms since the epoch) this context reads at: the snapshot's commit time (queries), or the time the
    /// write transaction commits at (mutations). Deterministic for a given ts.
    pub(crate) fn time(&self) -> f64 {
        self.read_set.lock().unwrap_or_else(|e| e.into_inner()).record_clock();
        match &self.source {
            Source::Snapshot(s) => s.time,
            Source::Write(t) => t.now(),
        }
    }

    /// The catalog (tables and indexes) this context reads.
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Fetch a document by id. Errors if the id belongs to another table.
    pub async fn get<T: Table>(&self, id: Id<T>) -> crate::Result<Option<Doc<T>>> {
        match self.get_json(T::NAME, id.doc_id())? {
            Some(json) => parse_doc::<T>(&json).map(Some),
            None => Ok(None),
        }
    }

    /// The stored JSON of the document `id` of the table named `table`.
    fn get_json(&self, table: &str, id: DocId) -> anyhow::Result<Option<Arc<str>>> {
        let table = self.catalog.table(table)?;
        self.check_id(table, id)?;
        self.record(table.by_id().id, KeyRange::point(&id.0));
        self.stored_json(id)
    }

    /// Start a query over table `T` (default: `by_creation_time`, full range, ascending).
    pub fn query<T: Table>(&self) -> Query<'_, T> {
        Query { db: self, index: BY_CREATION_TIME, range: IndexRange::new(), order: Order::Asc, filter: None }
    }

    /// Untyped [`QueryDb::get`]: the document with this id (any table) as JSON, with the name of its table.
    /// `Ok(None)` when no such document exists; an error for a malformed id or an unknown table number.
    pub async fn get_raw(&self, id: &str) -> crate::Result<Option<(Arc<TableInfo>, Value)>> {
        let (table, id) = self.resolve_raw_id(id)?;
        self.record(table.by_id().id, KeyRange::point(&id.0));
        let json = self.stored_json(id)?;
        Ok(json.map(|j| parse_value(&table, &j)).transpose()?.map(|v| (table, v)))
    }

    /// Untyped [`QueryDb::query`]: a query over the table named `table`, yielding JSON documents. Unknown tables
    /// and indexes fail when the query runs.
    pub fn query_table(&self, table: &str) -> RawQuery<'_> {
        RawQuery {
            db: self,
            table: table.to_string(),
            index: BY_CREATION_TIME.to_string(),
            range: RangeOps::default(),
            order: Order::Asc,
            filter: None,
        }
    }

    /// The number of documents in `table`. Recorded as a read of all keys of its `by_creation_time` index, so a query
    /// using it reruns after every insert into the table and every delete, and not when a document changes.
    pub async fn count(&self, table: &str) -> crate::Result<u64> {
        let table = self.catalog.table(table)?.clone();
        let index = table.index(BY_CREATION_TIME).context("table has no by_creation_time index")?;
        self.record(index.id, KeyRange { start: Vec::new(), end: None });
        self.with_conn(|c| storage::count_documents(c, table.number))
    }

    /// Parse a string id and find its table (from the table number inside the id).
    fn resolve_raw_id(&self, id: &str) -> anyhow::Result<(Arc<TableInfo>, DocId)> {
        let doc_id = DocId::decode(id).map_err(|e| super::invalid_id(id, None, format!("{e:#}")))?;
        let table = self
            .catalog
            .table_by_number(doc_id.table_number())
            .ok_or_else(|| super::invalid_id(id, None, format!("id {id} belongs to no table")))?;
        Ok((table.clone(), doc_id))
    }

    fn check_id(&self, table: &TableInfo, id: DocId) -> anyhow::Result<()> {
        if id.table_number() != table.number {
            // Not naming the id's table: any table number can be put in an id, so that would list the database's
            // tables to anyone.
            return Err(super::invalid_id(
                &id.to_string(),
                Some(&table.name),
                format!("id {id} belongs to another table, not `{}`", table.name),
            ));
        }
        check_table(table, id)
    }
}

/// Decode a stored document into `T`. Counted as database time ([`crate::log::timed_db`]): reading a document is
/// fetching its JSON and decoding it, and for a list of documents the decoding is most of it.
pub(super) fn parse_doc<T: Table>(json: &str) -> anyhow::Result<Doc<T>> {
    crate::log::timed_db(|| match serde_json::from_str(json) {
        Ok(doc) => Ok(doc),
        Err(e) => {
            let mut decoded = None;
            decode_leniently(T::NAME, json, e, &mut |value| {
                decoded = Some(crate::private::doc_from_value(value)?);
                Ok(())
            })?;
            decoded.context("the document was not decoded")
        }
    })
}

/// A stored document of `table` whose text doesn't decode (`error`): `decode` gets the JSON value(s) to try instead,
/// and this returns once it took one. Not generic, as little of the typed API as possible is: each generic function is
/// compiled once per table in the app's crate, which is what a large app's build spends its memory on.
fn decode_leniently(
    table: &str,
    json: &str,
    error: serde_json::Error,
    decode: &mut dyn FnMut(&Value) -> serde_json::Result<()>,
) -> anyhow::Result<()> {
    // Writes are checked from a JSON value, which takes a little more than the text does: 1e39 in an `f32` field is
    // infinity there and an error here. What could be written must stay readable.
    if serde_json::from_str::<Value>(json).and_then(|value| decode(&value)).is_ok() {
        return Ok(());
    }
    // Not migrated yet: an `#[migration(on_read)]` of the table brings it to the new shape in memory.
    if let Some(transformed) = crate::migrations::transform_on_read(table, json) {
        let value = transformed.with_context(|| format!("document does not match table `{table}`"))?;
        return decode(&value)
            .with_context(|| format!("document does not match table `{table}`, even after its on-read migrations"));
    }
    let declared = crate::migrations::declared_for(table);
    if declared.is_empty() {
        return Err(error).with_context(|| format!("document does not match table `{table}`"));
    }
    // Most likely written before a migration of the table that hasn't run yet: say how to run it.
    let names: Vec<String> = declared.iter().map(|n| format!("`{n}`")).collect();
    Err(error).with_context(|| {
        format!(
            "document does not match table `{table}`: if a migration of the table ({}) hasn't run yet, run it \
             (`serve --migrate`, the dashboard's Migrations page, or the app's `migrate` command with the server \
             stopped)",
            names.join(", ")
        )
    })
}

/// Row decoder of the untyped API: the stored JSON as is. Database time, as [`parse_doc`].
pub(super) fn parse_value(table: &TableInfo, json: &str) -> anyhow::Result<Value> {
    crate::log::timed_db(|| serde_json::from_str(json))
        .with_context(|| format!("corrupt document in table `{}`", table.name))
}

/// Read-write access for mutations. Derefs to [`QueryDb`]; reads see the mutation's own writes.
pub struct MutationDb {
    reads: QueryDb,
    txn: Arc<WriteTxn>,
}

impl Deref for MutationDb {
    type Target = QueryDb;
    fn deref(&self) -> &QueryDb {
        &self.reads
    }
}

/// Every key of a patch must be a field of the table (by JSON name), unless its shape is open (a `#[serde(flatten)]`
/// map, or a field whose JSON name the macro couldn't tell). Keys starting with `_` are left to the system-field
/// check.
fn check_patch_keys(table: &super::catalog::TableInfo, patch: &Map<String, Value>) -> anyhow::Result<()> {
    let Some(def) = &table.def else { return Ok(()) };
    let crate::shape::Shape::Struct(shape) = (def.shape)() else { return Ok(()) };
    if shape.open {
        return Ok(());
    }
    let known = |key: &str| key.starts_with('_') || shape.fields.iter().any(|(name, _)| name == key);
    if let Some(key) = patch.keys().find(|k| !known(k)) {
        let fields: Vec<&str> = shape.fields.iter().map(|(name, _)| name.as_str()).collect();
        bail!(
            "`{key}` is not a field of table `{}` (its fields: {}); nothing was written",
            table.name,
            fields.join(", ")
        );
    }
    Ok(())
}

/// Whether a complete document deserializes as `Doc<T>`, for some table `T` ([`crate::private::check_fields`]).
type DocCheck = fn(&Map<String, Value>) -> serde_json::Result<()>;

/// The document about to be written must deserialize as its table's `Doc<T>`.
fn check_doc(table: &TableInfo, check: DocCheck, doc: &Map<String, Value>, what: &str) -> anyhow::Result<()> {
    check(doc).with_context(|| {
        let id = doc.get(crate::schema::ID_FIELD).and_then(Value::as_str).unwrap_or("?");
        format!("{what} document {id} does not match table `{}`; nothing was written", table.name)
    })
}

/// The fields of a `T` of the table named `table`, from what it serialized to.
fn to_fields(table: &str, value: serde_json::Result<Value>) -> anyhow::Result<Map<String, Value>> {
    match value? {
        Value::Object(m) => Ok(m),
        other => bail!("table `{table}` must serialize to a JSON object, got {other}"),
    }
}

impl MutationDb {
    pub(crate) fn new(txn: Arc<WriteTxn>) -> Self {
        MutationDb { reads: QueryDb::new(Source::Write(txn.clone()), txn.catalog.clone()), txn }
    }

    /// The write transaction this context writes into.
    pub(crate) fn txn(&self) -> &Arc<WriteTxn> {
        &self.txn
    }

    /// Write through the transaction, unless the mutation's deadline has passed; the time counted as the execution's
    /// database time.
    fn write<R>(&self, f: impl FnOnce(&mut crate::db::WriteState) -> anyhow::Result<R>) -> anyhow::Result<R> {
        self.txn.check_deadline()?;
        crate::log::timed_db(|| self.txn.with_state(f))
    }

    /// Insert a document. The stored JSON must round-trip: it is checked to deserialize back as `Doc<T>` (a
    /// `Serialize` impl that doesn't match its `Deserialize`, e.g. `#[serde(skip_serializing)]` on a required
    /// field, is rejected here rather than breaking every later read).
    pub async fn insert<T: Table>(&self, value: T) -> crate::Result<Id<T>> {
        self.insert_value(T::NAME, serde_json::to_value(&value), None, check_fields::<T>).map(Id::from_doc_id)
    }

    /// Insert what a `T` serialized to, with the field `stamp` (if any) set to the document's `_creationTime`.
    fn insert_value(
        &self,
        table: &str,
        value: serde_json::Result<Value>,
        stamp: Option<&str>,
        check: DocCheck,
    ) -> anyhow::Result<DocId> {
        let table = self.catalog().table(table)?.clone();
        let fields = to_fields(&table.name, value)?;
        self.write(|s| {
            s.insert_filled(
                &table,
                fields,
                |doc, created| {
                    if let Some(field) = stamp {
                        doc.insert(field.into(), created.into());
                    }
                },
                |doc| check_doc(&table, check, doc, "inserted"),
            )
        })
    }

    /// [`MutationDb::insert`] with the field `field` (its JSON name) set to the document's `_creationTime`.
    pub(crate) async fn insert_stamped<T: Table>(&self, value: T, field: &str) -> crate::Result<Id<T>> {
        self.insert_value(T::NAME, serde_json::to_value(&value), Some(field), check_fields::<T>).map(Id::from_doc_id)
    }

    /// Replace a document's user fields (system fields are kept). Round-trip checked like [`MutationDb::insert`].
    pub async fn replace<T: Table>(&self, id: Id<T>, value: T) -> crate::Result<()> {
        self.replace_value(T::NAME, id.doc_id(), serde_json::to_value(&value), check_fields::<T>)
    }

    /// [`MutationDb::replace`] that writes the document also if it stays as it is, for who needs the commit.
    pub(crate) async fn rewrite<T: Table>(&self, id: Id<T>, value: T) -> crate::Result<()> {
        self.write(|s| {
            s.rewrites = true;
            Ok(())
        })?;
        let replaced = self.replace(id, value).await;
        self.write(|s| {
            s.rewrites = false;
            Ok(())
        })?;
        replaced
    }

    fn replace_value(
        &self,
        table: &str,
        id: DocId,
        value: serde_json::Result<Value>,
        check: DocCheck,
    ) -> anyhow::Result<()> {
        let table = self.catalog().table(table)?.clone();
        self.check_id(&table, id)?;
        let fields = to_fields(&table.name, value)?;
        self.write(|s| s.replace(&table, id, fields, |doc| check_doc(&table, check, doc, "replaced")))
    }

    /// Shallow-merge `patch` into the document: a typed [`patch!`](crate::patch!) (`patch!(Todo { done: true })`),
    /// or a JSON object keyed by the fields' JSON names (`json!({ "completedAt": null })`). A `null` value sets the
    /// field to null. JSON keys must be fields of `T`: a key that isn't is an error, since the merged document would
    /// still deserialize (serde ignores unknown keys) while the field meant stays unchanged. The merged document must
    /// deserialize as `Doc<T>`; otherwise the patch is rejected and nothing is written. Nor is anything if the document
    /// stays as it is: queries that read it don't run again.
    pub async fn patch<T: Table>(&self, id: Id<T>, patch: impl IntoPatch<T>) -> crate::Result<()> {
        self.patch_fields(T::NAME, id.doc_id(), patch.into_patch(), check_fields::<T>)
    }

    fn patch_fields(
        &self,
        table: &str,
        id: DocId,
        patch: anyhow::Result<Map<String, Value>>,
        check: DocCheck,
    ) -> anyhow::Result<()> {
        let table = self.catalog().table(table)?.clone();
        self.check_id(&table, id)?;
        let patch = patch?;
        check_patch_keys(&table, &patch)?;
        self.write(|s| s.patch(&table, id, patch, |merged| check_doc(&table, check, merged, "patched")))
    }

    pub async fn delete<T: Table>(&self, id: Id<T>) -> crate::Result<()> {
        self.delete_id(T::NAME, id.doc_id())
    }

    fn delete_id(&self, table: &str, id: DocId) -> anyhow::Result<()> {
        let table = self.catalog().table(table)?.clone();
        self.check_id(&table, id)?;
        self.write(|s| s.delete(&table, id))
    }

    /// Untyped [`MutationDb::insert`]: insert the JSON object `fields` (no system fields) into the table named
    /// `table`. Validated with the table's `TableDef::validate` (the complete document must deserialize as the
    /// table's type). Returns the new id.
    pub async fn insert_raw(&self, table: &str, fields: Value) -> crate::Result<String> {
        let table = self.catalog().table(table)?.clone();
        let validate = raw_validator(&table)?;
        let Value::Object(fields) = fields else { bail!("a document must be a JSON object") };
        let id = self.write(|s| s.insert(&table, fields, |doc| check_raw(&table, validate, doc, "inserted")))?;
        Ok(id.encode())
    }

    /// Untyped [`MutationDb::replace`]: replace the user fields of the document `id` (any table).
    pub async fn replace_raw(&self, id: &str, fields: Value) -> crate::Result<()> {
        let (table, id) = self.resolve_raw_id(id)?;
        let validate = raw_validator(&table)?;
        let Value::Object(fields) = fields else { bail!("a document must be a JSON object") };
        self.write(|s| s.replace(&table, id, fields, |doc| check_raw(&table, validate, doc, "replaced")))
    }

    /// Untyped [`MutationDb::patch`]: shallow-merge the JSON object `patch` into the document `id` (any table). Keys
    /// must be fields of the table, as for `patch`.
    pub async fn patch_raw(&self, id: &str, patch: Value) -> crate::Result<()> {
        self.patch_raw_with(id, patch, true).await
    }

    /// [`MutationDb::patch_raw`], optionally without the key check: a migration may set fields the table's current
    /// type doesn't have (yet, or any more).
    pub(crate) async fn patch_raw_with(&self, id: &str, patch: Value, check_keys: bool) -> crate::Result<()> {
        let (table, id) = self.resolve_raw_id(id)?;
        let validate = raw_validator(&table)?;
        let Value::Object(patch) = patch else { bail!("patch must be a JSON object") };
        if check_keys {
            check_patch_keys(&table, &patch)?;
        }
        self.write(|s| s.patch(&table, id, patch, |doc| check_raw(&table, validate, doc, "patched")))
    }

    /// Untyped [`MutationDb::delete`]: delete the document `id` (any table). Errors if it doesn't exist.
    pub async fn delete_raw(&self, id: &str) -> crate::Result<()> {
        let (table, id) = self.resolve_raw_id(id)?;
        self.write(|s| s.delete(&table, id))
    }
}

type Validator = fn(&Value) -> Result<(), String>;

/// The validator of a table defined in code. Tables only present in the database can't be written untyped.
fn raw_validator(table: &TableInfo) -> anyhow::Result<Validator> {
    match &table.def {
        Some(def) => Ok(def.validate),
        None => bail!("table `{}` is not defined in code; its documents can't be written", table.name),
    }
}

/// Same check and message as the typed API's: the complete document must pass `TableDef::validate`.
fn check_raw(table: &TableInfo, validate: Validator, doc: &Map<String, Value>, what: &str) -> anyhow::Result<()> {
    validate(&Value::Object(doc.clone())).map_err(|e| {
        let id = doc.get(crate::schema::ID_FIELD).and_then(Value::as_str).unwrap_or("?");
        anyhow::anyhow!("{what} document {id} does not match table `{}`; nothing was written: {e}", table.name)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpKind {
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl OpKind {
    fn name(self) -> &'static str {
        match self {
            OpKind::Eq => "eq",
            OpKind::Gt => "gt",
            OpKind::Gte => "gte",
            OpKind::Lt => "lt",
            OpKind::Lte => "lte",
        }
    }
}

struct RangeOp {
    field: Cow<'static, str>,
    kind: OpKind,
    value: Result<Value, String>,
}

/// Index range constraints, untyped: shared by [`IndexRange`] and [`RawIndexRange`].
#[derive(Default)]
pub(super) struct RangeOps(Vec<RangeOp>);

impl RangeOps {
    /// An `eq` on each of the first of `fields`, the fields of the index handle `index` ([`Query::by`]).
    fn equal(index: &str, fields: &'static [&'static str], mut values: Vec<Result<Value, String>>) -> RangeOps {
        let mut ops = RangeOps::default();
        // Only a hand-built `Index::with_fields` can list fewer fields than its key type has: fail the query (the
        // first value becomes the error) rather than drop the values with no field, a broader range than asked for.
        if values.len() > fields.len() {
            let error = format!("index handle `{index}` lists {} field(s) for {} value(s)", fields.len(), values.len());
            match fields.first() {
                Some(_) => values[0] = Err(error),
                None => ops.push(Cow::Owned(error), OpKind::Eq, Err(String::new())),
            }
        }
        for (field, value) in fields.iter().zip(values) {
            ops.push(Cow::Borrowed(field), OpKind::Eq, value);
        }
        ops
    }

    fn push(&mut self, field: Cow<'static, str>, kind: OpKind, value: Result<Value, String>) {
        self.0.push(RangeOp { field, kind, value });
    }

    /// Turn the constraints into a byte range over the index keys.
    fn to_key_range(&self, table: &TableInfo, index: &IndexInfo) -> anyhow::Result<KeyRange> {
        self.to_range(table, (&index.key_fields, &index.timestamps), format_args!("index `{}`", index.name))
    }

    /// Whether these are exactly an `eq` on each of the first `n` fields (one key of `n` fields).
    pub(super) fn is_exact(&self, n: usize) -> bool {
        self.0.len() == n && self.0.iter().all(|op| op.kind == OpKind::Eq)
    }

    /// Turn the constraints into a byte range over keys made of `fields`, those in `timestamps` keyed by instant
    /// ([`keys::encode_field`]) (`what`: for errors, e.g. "index `x`").
    pub(super) fn to_range(
        &self,
        table: &TableInfo,
        (fields, timestamps): (&[String], &[String]),
        what: std::fmt::Arguments<'_>,
    ) -> anyhow::Result<KeyRange> {
        let ctx = || format!("invalid range for {what} of table `{}` (fields {fields:?})", table.name);
        let mut prefix = Vec::new();
        let mut pos = 0;
        let mut ops = self.0.iter().peekable();
        // Equality prefix.
        while let Some(op) = ops.next_if(|op| op.kind == OpKind::Eq) {
            let Some(expected) = fields.get(pos) else {
                bail!("{}: too many fields; `eq({})` has no index field left", ctx(), op.field);
            };
            if op.field != expected.as_str() {
                bail!("{}: expected `{expected}` at position {pos}, got `eq({})`", ctx(), op.field);
            }
            let v = op.value.as_ref().map_err(|e| anyhow::anyhow!("{}: cannot serialize value: {e}", ctx()))?;
            // An untyped bound (the dashboard's filters) may be an integer where the field holds floats.
            keys::encode_field(Some(&table.bound(&op.field, v)), timestamps.contains(expected), &mut prefix);
            pos += 1;
        }
        // At most one lower and one upper bound, both on the next field.
        let mut lower: Option<(OpKind, Vec<u8>)> = None;
        let mut upper: Option<(OpKind, Vec<u8>)> = None;
        for op in ops {
            let Some(expected) = fields.get(pos) else {
                bail!("{}: `{}({})` has no index field left", ctx(), op.kind.name(), op.field);
            };
            if op.kind == OpKind::Eq {
                bail!("{}: `eq({})` must come before range bounds", ctx(), op.field);
            }
            if op.field != expected.as_str() {
                bail!(
                    "{}: range bound must be on `{expected}` (the field after the eq prefix), got `{}({})`",
                    ctx(),
                    op.kind.name(),
                    op.field
                );
            }
            let v = op.value.as_ref().map_err(|e| anyhow::anyhow!("{}: cannot serialize value: {e}", ctx()))?;
            let mut bound = prefix.clone();
            keys::encode_field(Some(&table.bound(&op.field, v)), timestamps.contains(expected), &mut bound);
            let slot = if matches!(op.kind, OpKind::Gt | OpKind::Gte) { &mut lower } else { &mut upper };
            if slot.is_some() {
                bail!(
                    "{}: more than one {} bound",
                    ctx(),
                    if matches!(op.kind, OpKind::Gt | OpKind::Gte) { "lower" } else { "upper" }
                );
            }
            *slot = Some((op.kind, bound));
        }
        // Each encoded value is self-delimiting, so "all keys whose field equals v" is the range of keys starting
        // with `bound`, i.e. [bound, prefix_successor(bound)).
        let start = match lower {
            None => prefix.clone(),
            Some((OpKind::Gte, b)) => b,
            Some((_, b)) => keys::prefix_successor(&b).expect("encoded values never end in 0xFF only"),
        };
        let end = match upper {
            None => keys::prefix_successor(&prefix),
            Some((OpKind::Lt, b)) => Some(b),
            Some((_, b)) => keys::prefix_successor(&b),
        };
        Ok(KeyRange { start, end })
    }
}

/// Constraints on an index: equality on a prefix of its key fields, then at most one lower and one upper bound on
/// the next one. Checked when the query runs.
///
/// The key fields are the declared fields followed by `_creationTime` (every index ends in `_creationTime, _id`), so
/// after an equality on every declared field the creation time can be bounded too:
/// `q.eq(Message::channel, c).gt(Message::_creation_time, since)`.
pub struct IndexRange<T> {
    ops: RangeOps,
    _p: PhantomData<fn() -> T>,
}

impl<T> IndexRange<T> {
    pub(super) fn new() -> Self {
        IndexRange { ops: RangeOps::default(), _p: PhantomData }
    }

    pub(super) fn into_ops(self) -> RangeOps {
        self.ops
    }

    fn push<V: Serialize>(mut self, f: Field<T, V>, kind: OpKind, v: V) -> Self {
        let value = f.stored_value(&v);
        self.ops.push(Cow::Borrowed(f.name()), kind, value);
        self
    }

    pub fn eq<V: Serialize>(self, f: Field<T, V>, v: V) -> Self {
        self.push(f, OpKind::Eq, v)
    }
    pub fn gt<V: Serialize>(self, f: Field<T, V>, v: V) -> Self {
        self.push(f, OpKind::Gt, v)
    }
    pub fn gte<V: Serialize>(self, f: Field<T, V>, v: V) -> Self {
        self.push(f, OpKind::Gte, v)
    }
    pub fn lt<V: Serialize>(self, f: Field<T, V>, v: V) -> Self {
        self.push(f, OpKind::Lt, v)
    }
    pub fn lte<V: Serialize>(self, f: Field<T, V>, v: V) -> Self {
        self.push(f, OpKind::Lte, v)
    }
}

/// Untyped [`IndexRange`]: fields by JSON name, values as JSON. Same rules (eq prefix, then at most one lower and
/// one upper bound on the next field).
#[derive(Default)]
pub struct RawIndexRange {
    ops: RangeOps,
}

impl RawIndexRange {
    fn push(mut self, field: &str, kind: OpKind, v: Value) -> Self {
        self.ops.push(Cow::Owned(field.to_string()), kind, Ok(v));
        self
    }

    pub fn eq(self, field: &str, v: Value) -> Self {
        self.push(field, OpKind::Eq, v)
    }
    pub fn gt(self, field: &str, v: Value) -> Self {
        self.push(field, OpKind::Gt, v)
    }
    pub fn gte(self, field: &str, v: Value) -> Self {
        self.push(field, OpKind::Gte, v)
    }
    pub fn lt(self, field: &str, v: Value) -> Self {
        self.push(field, OpKind::Lt, v)
    }
    pub fn lte(self, field: &str, v: Value) -> Self {
        self.push(field, OpKind::Lte, v)
    }
}

/// What a query scans: one index of one table, a key range of it, and a direction.
pub(super) struct ScanPlan<'a> {
    pub db: &'a QueryDb,
    pub table: &'a TableInfo,
    pub index: &'a IndexInfo,
    pub range: KeyRange,
    pub order: Order,
}

impl<'a> ScanPlan<'a> {
    fn new(db: &'a QueryDb, table: &str, index: &str, ops: &RangeOps, order: Order) -> anyhow::Result<Self> {
        let table = &**db.catalog.table(table)?;
        let index =
            table.index(index).with_context(|| format!("index `{index}` not found on table `{}`", table.name))?;
        if index.is_by_id() {
            bail!("index `by_id` cannot be scanned; use db.get(id)");
        }
        let range = ops.to_key_range(table, index)?;
        Ok(ScanPlan { db, table, index, range, order })
    }
}

/// Records `range` of `index_id` as read if dropped while armed: when user code running mid-scan (a `.filter()`
/// closure) panics, the unwind skips the scan's own `db.record` after its loop, and the query would fail with a read
/// set missing the rows it looked at. `catch_panics` turns the panic into an ordinary error, the subscription keeps
/// that (incomplete) read set, and fixing the offending document would never rerun the query (PROTOCOL.md,
/// guarantee 5). Recording the whole range is always safe (a superset); a scan that returns normally disarms the
/// guard and records its own, possibly narrower, range. Also runs if the scan's future is dropped mid-await.
pub(super) struct RecordOnUnwind<'a> {
    db: &'a QueryDb,
    index_id: IndexId,
    range: Option<&'a KeyRange>,
    record: fn(&QueryDb, IndexId, KeyRange),
}

impl<'a> RecordOnUnwind<'a> {
    /// `record`: [`QueryDb::record`] or [`QueryDb::record_documents`], as the scan itself records.
    pub(super) fn new(
        db: &'a QueryDb,
        index_id: IndexId,
        range: &'a KeyRange,
        record: fn(&QueryDb, IndexId, KeyRange),
    ) -> Self {
        RecordOnUnwind { db, index_id, range: Some(range), record }
    }

    /// The scan returned: it records what it read itself.
    pub(super) fn disarm(mut self) {
        self.range = None;
    }
}

impl Drop for RecordOnUnwind<'_> {
    fn drop(&mut self) {
        if let Some(range) = self.range.take() {
            (self.record)(self.db, self.index_id, range.clone());
        }
    }
}

/// Decodes a stored row (`Doc<T>` for the typed API, JSON for the untyped one).
pub(super) type Decode<D> = fn(&TableInfo, &str) -> anyhow::Result<D>;

/// Takes each row a scan reads (its stored JSON), and says whether it is one of the results. The scans themselves
/// ([`scan_rows`], [`pagination::paginate_rows`](crate::db::pagination)) don't know the documents' type, so they are
/// compiled once, not for every table of the app.
pub(super) type RowSink<'a> = &'a mut (dyn FnMut(&TableInfo, &str) -> anyhow::Result<bool> + Send);

/// A [`RowSink`] that decodes the rows into `out`, except those `filter` rejects.
pub(super) fn collect_into<'a, D: Send>(
    out: &'a mut Vec<D>,
    decode: Decode<D>,
    filter: Option<&'a (dyn Fn(&D) -> bool + Send + Sync + 'a)>,
) -> impl FnMut(&TableInfo, &str) -> anyhow::Result<bool> + Send + 'a {
    move |table, json| {
        let doc = decode(table, json)?;
        let kept = filter.is_none_or(|f| f(&doc));
        if kept {
            out.push(doc);
        }
        Ok(kept)
    }
}

/// Run `plan`, returning up to `limit` decoded documents that pass `filter`, and record what was read.
async fn scan<D: Send>(
    plan: ScanPlan<'_>,
    limit: Option<usize>,
    decode: Decode<D>,
    filter: Option<&(dyn Fn(&D) -> bool + Send + Sync + '_)>,
) -> crate::Result<Vec<D>> {
    let mut out = Vec::new();
    scan_rows(plan, limit, filter.is_some(), &mut collect_into(&mut out, decode, filter)).await?;
    Ok(out)
}

/// Run `plan`, passing its rows to `sink` until it has kept `limit` of them, and record what was read. `filtered`:
/// whether `sink` may reject rows.
async fn scan_rows(plan: ScanPlan<'_>, limit: Option<usize>, filtered: bool, sink: RowSink<'_>) -> crate::Result<()> {
    let ScanPlan { db, table, index, range, order } = plan;
    if limit == Some(0) {
        return Ok(());
    }
    let mut kept = 0;

    let mut cursor: Option<Vec<u8>> = None;
    let mut limit_hit = false;
    // With a filter and a limit, how many rows it takes is unknown: start with a few (each row fetched is copied out
    // of SQLite), and double up to `SCAN_BATCH`.
    let mut filtered_batch = limit.map_or(SCAN_BATCH, |n| n.saturating_mul(2).clamp(8, SCAN_BATCH));
    let guard = RecordOnUnwind::new(db, index.id, &range, QueryDb::record_documents);
    let result: anyhow::Result<()> = async {
        loop {
            if !filtered {
                // Every row is a result: decoded where SQLite has it, which made queries of 100 documents 8% faster than
                // copying each out first (`bench_parallel_reads`, 2026-12-30). (Not with a filter, which is the app's
                // code and may use the connection, as `ctx.now()` in a mutation does.)
                let batch_size = limit.map_or(SCAN_BATCH, |n| (n - kept).min(SCAN_BATCH));
                let (count, last) = db.with_conn(|c| {
                    storage::scan_index_documents(
                        c,
                        index.id,
                        &range,
                        order,
                        cursor.as_deref(),
                        batch_size,
                        &mut |json| sink(table, json).map(drop),
                    )
                })?;
                kept += count;
                if last.is_none() {
                    return Ok(());
                }
                cursor = last;
                if limit == Some(kept) {
                    limit_hit = true;
                    return Ok(());
                }
                tokio::task::yield_now().await;
                continue;
            }
            let batch_size = filtered_batch;
            filtered_batch = filtered_batch.saturating_mul(2).min(SCAN_BATCH);
            let rows =
                db.with_conn(|c| storage::scan_index_batch(c, index.id, &range, order, cursor.as_deref(), batch_size))?;
            let exhausted = rows.len() < batch_size;
            for (key, json) in rows {
                let keep = sink(table, &json)?;
                cursor = Some(key);
                if keep {
                    kept += 1;
                    if limit == Some(kept) {
                        limit_hit = true;
                        return Ok(());
                    }
                }
            }
            if exhausted {
                return Ok(());
            }
            // Let other queries sharing this snapshot make progress between batches.
            tokio::task::yield_now().await;
        }
    }
    .await;
    guard.disarm();

    // Read-set narrowing: when the scan stopped because the limit was reached, only the part up to the last
    // scanned key was read. Writes beyond it cannot change the result (they would sort after the n-th row), so
    // e.g. "latest 50" isn't invalidated by inserts of older rows. Rows rejected by the filter don't narrow
    // anything: they were read. On error, record the whole range (a superset is always safe).
    let recorded = match (limit_hit && result.is_ok(), &cursor, order) {
        (true, Some(last), Order::Asc) => KeyRange { start: range.start, end: Some(keys::immediate_successor(last)) },
        (true, Some(last), Order::Desc) => KeyRange { start: last.clone(), end: range.end },
        _ => range,
    };
    db.record_documents(index.id, recorded);
    result
}

/// Count the documents of `plan`'s range that pass `filter`, keeping none of them.
async fn count_matching<D: Send>(
    plan: ScanPlan<'_>,
    decode: Decode<D>,
    filter: &(dyn Fn(&D) -> bool + Send + Sync + '_),
) -> crate::Result<u64> {
    let mut n = 0;
    scan_rows(plan, None, true, &mut |table, json| {
        let kept = filter(&decode(table, json)?);
        n += u64::from(kept);
        Ok(kept)
    })
    .await?;
    Ok(n)
}

/// Count the index entries of `plan`'s range, recording the keys of the whole range as read: a write that leaves a
/// document in the range at the same key can't change how many there are.
async fn count_range(plan: ScanPlan<'_>) -> crate::Result<u64> {
    let ScanPlan { db, index, range, .. } = plan;
    let result = db.with_conn(|c| storage::count_index_range(c, index.id, &range));
    db.record(index.id, range);
    result
}

/// A query's document predicate (`D` = `Doc<T>` or JSON).
type Filter<'a, D> = Box<dyn Fn(&D) -> bool + Send + Sync + 'a>;

/// A query over one index of table `T`.
pub struct Query<'a, T> {
    db: &'a QueryDb,
    index: &'static str,
    range: IndexRange<T>,
    order: Order,
    filter: Option<Filter<'a, Doc<T>>>,
}

impl<'a, T: Table> Query<'a, T> {
    pub fn with_index<K>(mut self, index: Index<T, K>, range: impl FnOnce(IndexRange<T>) -> IndexRange<T>) -> Self {
        self.index = index.name();
        self.range = range(IndexRange::new());
        self
    }

    /// The documents whose first index fields equal `values`: shorthand for a `with_index` of equalities.
    ///
    /// ```ignore
    /// // = .with_index(Member::by_channel_user, |q| q.eq(Member::channel, channel).eq(Member::user, user))
    /// ctx.db.query::<Member>().by(Member::by_channel_user, (channel, user)).first().await?
    /// ctx.db.query::<Member>().by(Member::by_channel_user, channel).collect().await?   // a prefix
    /// ```
    ///
    /// `values` is the first field's value, or a tuple of the first fields' values, each of its field's type
    /// (checked at compile time against the index `#[table]` declared). For a range on the next field, use
    /// `with_index`.
    ///
    /// ```
    /// use rxferrix::prelude::*;
    /// #[table(name = "members")]
    /// #[index(by_channel_user = [channel, user])]
    /// pub struct Member { pub channel: String, pub user: String, pub admin: bool }
    /// #[query]
    /// pub async fn find(ctx: &QueryCtx, channel: String, user: String) -> Result<Option<Doc<Member>>> {
    ///     ctx.db.query::<Member>().by(Member::by_channel_user, (channel, user)).first().await
    /// }
    /// # fn main() {}
    /// ```
    ///
    /// Values go to the fields by position. A value of another type than its field's, or more values than fields,
    /// doesn't compile (two fields of the same type can still be swapped unnoticed):
    ///
    /// ```compile_fail
    /// use rxferrix::prelude::*;
    /// #[table(name = "members")]
    /// #[index(by_channel_user = [channel, user])]
    /// pub struct Member { pub channel: String, pub user: String, pub admin: bool }
    /// #[query]
    /// pub async fn find(ctx: &QueryCtx, channel: String, user: String) -> Result<Option<Doc<Member>>> {
    ///     ctx.db.query::<Member>().by(Member::by_channel_user, (channel, true)).first().await
    /// }
    /// # fn main() {}
    /// ```
    ///
    /// ```compile_fail
    /// use rxferrix::prelude::*;
    /// #[table(name = "members")]
    /// #[index(by_channel_user = [channel, user])]
    /// pub struct Member { pub channel: String, pub user: String, pub admin: bool }
    /// #[query]
    /// pub async fn find(ctx: &QueryCtx, channel: String, user: String) -> Result<Option<Doc<Member>>> {
    ///     ctx.db.query::<Member>().by(Member::by_channel_user, (channel, user, 1)).first().await
    /// }
    /// # fn main() {}
    /// ```
    ///
    /// ```compile_fail
    /// use rxferrix::prelude::*;
    /// #[table(name = "members")]
    /// #[index(by_channel_user = [channel, user])]
    /// pub struct Member { pub channel: String, pub user: String, pub admin: bool }
    /// #[query]
    /// pub async fn find(ctx: &QueryCtx, channel: String, user: String) -> Result<Option<Doc<Member>>> {
    ///     ctx.db.query::<Member>().by(Member::by_channel_user, (user, 7)).first().await
    /// }
    /// # fn main() {}
    /// ```
    pub fn by<K>(mut self, index: Index<T, K>, values: impl IndexPrefix<K>) -> Self {
        self.index = index.name();
        self.range =
            IndexRange { ops: RangeOps::equal(index.name(), index.fields(), values.into_values()), _p: PhantomData };
        self
    }

    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Full-text search over a search index, most relevant first (see [`SearchQuery`]):
    /// `.with_search_index(T::search_body, |q| q.search(T::body, "hello wor").eq(T::channel, c)).take(10)`.
    /// Must not follow `with_index`, `by` or `order` (the query then fails); a preceding `filter` is kept.
    pub fn with_search_index(
        self,
        index: SearchIndex<T>,
        search: impl FnOnce(SearchFilter<T>) -> SearchFilter<T>,
    ) -> SearchQuery<'a, T> {
        let conflict = self.index != BY_CREATION_TIME || !self.range.ops.0.is_empty() || self.order != Order::Asc;
        SearchQuery::new(self.db, index, search(SearchFilter::new()), self.filter, conflict)
    }

    /// Keep only documents matching `pred`. Filtered-out documents still count as read.
    pub fn filter(mut self, pred: impl Fn(&Doc<T>) -> bool + Send + Sync + 'a) -> Self {
        self.filter = Some(Box::new(pred));
        self
    }

    pub async fn collect(self) -> crate::Result<Vec<Doc<T>>> {
        self.run(None).await
    }

    pub async fn take(self, n: usize) -> crate::Result<Vec<Doc<T>>> {
        self.run(Some(n)).await
    }

    pub async fn first(self) -> crate::Result<Option<Doc<T>>> {
        Ok(self.run(Some(1)).await?.into_iter().next())
    }

    /// The number of matching documents. Without a `filter`, it counts index entries in the range (documents are
    /// not read, so it stays cheap on large ranges); with one, it scans and counts the matches. Either way the
    /// whole range is recorded in the read set: any insert, delete or change of an indexed value inside it reruns
    /// the query. A change to other fields of a document in the range does so only with a `filter`.
    ///
    /// ```ignore
    /// let unread = ctx.db.query::<Message>()
    ///     .with_index(Message::by_channel, |q| q.eq(Message::channel, c).gt(Message::_creation_time, last_read))
    ///     .count()
    ///     .await?;
    /// ```
    pub async fn count(self) -> crate::Result<u64> {
        let plan = self.plan()?;
        match self.filter {
            Some(filter) => count_matching(plan, |_, json| parse_doc::<T>(json), &*filter).await,
            None => count_range(plan).await,
        }
    }

    /// The only matching document, if any. Errors if more than one matches.
    pub async fn unique(self) -> crate::Result<Option<Doc<T>>> {
        let mut docs = self.run(Some(2)).await?;
        if docs.len() > 1 {
            bail!("unique() found more than one document in table `{}`", T::NAME);
        }
        Ok(docs.pop())
    }

    /// One page of results, with a cursor to continue from. See [`PaginationOpts`] for the semantics.
    ///
    /// ```ignore
    /// #[query]
    /// pub async fn list(ctx: &QueryCtx, channel: String, pagination_opts: PaginationOpts)
    ///     -> Result<PaginationResult<Doc<Message>>> {
    ///     ctx.db.query::<Message>()
    ///         .with_index(Message::by_channel, |q| q.eq(Message::channel, channel))
    ///         .order(Order::Desc)
    ///         .paginate(pagination_opts)
    ///         .await
    /// }
    /// ```
    pub async fn paginate(self, opts: PaginationOpts) -> crate::Result<PaginationResult<Doc<T>>> {
        let plan = self.plan()?;
        crate::db::pagination::paginate(plan, opts, |_, json| parse_doc::<T>(json), self.filter.as_deref()).await
    }

    pub(super) fn is_filtered(&self) -> bool {
        self.filter.is_some()
    }

    /// The scan this query performs.
    pub(super) fn plan(&self) -> anyhow::Result<ScanPlan<'a>> {
        ScanPlan::new(self.db, T::NAME, self.index, &self.range.ops, self.order)
    }

    async fn run(self, limit: Option<usize>) -> crate::Result<Vec<Doc<T>>> {
        scan(self.plan()?, limit, |_, json| parse_doc::<T>(json), self.filter.as_deref()).await
    }
}

/// An untyped query over one table, yielding documents as JSON. Created by [`QueryDb::query_table`]. Same
/// semantics (and read sets) as [`Query`].
pub struct RawQuery<'a> {
    db: &'a QueryDb,
    table: String,
    index: String,
    range: RangeOps,
    order: Order,
    filter: Option<Filter<'a, Value>>,
}

impl<'a> RawQuery<'a> {
    /// Scan the index named `index`, constrained by `range` (default: `by_creation_time`, full range).
    pub fn with_index(mut self, index: &str, range: impl FnOnce(RawIndexRange) -> RawIndexRange) -> Self {
        self.index = index.to_string();
        self.range = range(RawIndexRange::default()).ops;
        self
    }

    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Keep only documents matching `pred`. Filtered-out documents still count as read.
    pub fn filter(mut self, pred: impl Fn(&Value) -> bool + Send + Sync + 'a) -> Self {
        self.filter = Some(Box::new(pred));
        self
    }

    pub async fn collect(self) -> crate::Result<Vec<Value>> {
        self.run(None).await
    }

    pub async fn take(self, n: usize) -> crate::Result<Vec<Value>> {
        self.run(Some(n)).await
    }

    pub async fn first(self) -> crate::Result<Option<Value>> {
        Ok(self.run(Some(1)).await?.into_iter().next())
    }

    /// The number of matching documents; see [`Query::count`].
    pub async fn count(self) -> crate::Result<u64> {
        let plan = self.plan()?;
        match self.filter.as_deref() {
            Some(filter) => count_matching(plan, parse_value, filter).await,
            None => count_range(plan).await,
        }
    }

    /// One page of results; see [`Query::paginate`].
    pub async fn paginate(self, opts: PaginationOpts) -> crate::Result<PaginationResult<Value>> {
        let plan = self.plan()?;
        crate::db::pagination::paginate(plan, opts, parse_value, self.filter.as_deref()).await
    }

    fn plan(&self) -> crate::Result<ScanPlan<'_>> {
        ScanPlan::new(self.db, &self.table, &self.index, &self.range, self.order)
    }

    async fn run(self, limit: Option<usize>) -> crate::Result<Vec<Value>> {
        let plan = self.plan()?;
        scan(plan, limit, parse_value, self.filter.as_deref()).await
    }
}
