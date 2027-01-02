//! The catalog: table numbers and index ids, reconciled at startup with the tables registered in code.
//!
//! Reconciliation runs in one write transaction before the server accepts traffic:
//! - new tables get the next table number (tables are never deleted automatically);
//! - every table has the built-in `by_id` (no `index_entries` rows; it still has an id so that read sets and write
//!   logs can name it) and `by_creation_time` (`["_creationTime"]`) indexes;
//! - new indexes, and indexes whose fields changed, are rebuilt by a synchronous backfill; so are indexes whose fields
//!   keyed by instant changed (`_indexes.timestamp_fields`: the fields of shape `Shape::Timestamp` among the index's,
//!   [`keys::encode_field`]), which re-keys an index written before timestamps were keyed by instant;
//! - indexes removed from code lose their entries;
//! - a database written with an older key encoding (`keys::KEY_ENCODING_VERSION`, in `_meta`) has its indexes
//!   rebuilt first (v1 → every index, search and vector ones included; v2 → the ordinary indexes, whose keys gained
//!   the trailing `_creationTime`; v3 → nothing here: its indexes keyed no field by instant, as their
//!   `timestamp_fields` say, and the step above re-keys those that should).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, bail};
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::db::search::{self, SearchIndexInfo};
use crate::db::storage;
use crate::keys;
use crate::schema::{BY_CREATION_TIME, BY_ID, CREATION_TIME_FIELD, TableDef};
use crate::shape::Shape;

pub type IndexId = u32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexInfo {
    pub id: IndexId,
    pub name: String,
    /// The declared JSON field names. Empty for `by_id`, whose key is just the 16 id bytes.
    pub fields: Vec<String>,
    /// The fields the keys are made of (before the trailing id): `fields`, then `_creationTime`
    /// ([`keys::index_key_fields`]). Range constraints apply to these, in order.
    pub key_fields: Vec<String>,
    /// The fields among `fields` whose keys hold the instant their value names ([`keys::encode_field`]): those of
    /// shape `Shape::Timestamp` when the entries were written (`_indexes.timestamp_fields`).
    pub timestamps: Vec<String>,
}

impl IndexInfo {
    /// The key of `doc` (id `id`) in this index.
    pub fn key(&self, doc: &serde_json::Map<String, Value>, id: &[u8; 16]) -> Vec<u8> {
        keys::index_key(doc, &self.key_fields, &self.timestamps, id)
    }

    pub fn is_by_id(&self) -> bool {
        self.name == BY_ID
    }
}

#[derive(Debug, Clone)]
pub struct TableInfo {
    pub name: String,
    pub number: u32,
    /// All indexes, `by_id` included.
    pub indexes: Vec<IndexInfo>,
    /// The table's definition in code (its TS type and validator). `None` for a table that exists in the database
    /// but is no longer defined in code: its documents can still be read, but untyped writes are refused.
    pub def: Option<TableDef>,
    /// Full-text search and vector indexes (`db::search`).
    pub search_indexes: Vec<SearchIndexInfo>,
    /// Live aggregates (`db::aggregate`).
    pub aggregates: Vec<super::aggregate::AggregateInfo>,
    /// Where the table's documents hold floats ([`super::floats`]); `None` if nowhere, or without a definition.
    pub floats: Option<Arc<super::floats::Floats>>,
}

impl TableInfo {
    pub fn index(&self, name: &str) -> Option<&IndexInfo> {
        self.indexes.iter().find(|i| i.name == name)
    }

    /// Store the whole numbers of `doc`'s float fields as floats (see [`super::floats`]).
    pub(crate) fn floats_as_floats(&self, doc: &mut serde_json::Map<String, Value>) {
        if let Some(floats) = &self.floats {
            floats.apply_to_doc(doc);
        }
    }

    /// `bound` as a value to compare the field `field` with: an integer bound on a float field is that float.
    pub(crate) fn bound<'a>(&self, field: &str, bound: &'a Value) -> std::borrow::Cow<'a, Value> {
        super::floats::Floats::bound(self.floats.as_deref(), field, bound)
    }

    pub fn by_id(&self) -> &IndexInfo {
        self.index(BY_ID).expect("every table has by_id")
    }

    /// Indexes backed by `index_entries` rows (everything but `by_id`).
    pub fn stored_indexes(&self) -> impl Iterator<Item = &IndexInfo> {
        self.indexes.iter().filter(|i| !i.is_by_id())
    }
}

#[derive(Debug, Default)]
pub struct Catalog {
    by_name: HashMap<String, Arc<TableInfo>>,
    by_number: HashMap<u32, Arc<TableInfo>>,
    /// Tables opened despite documents that don't match their type, because migrations for them are pending. Writes
    /// to them are validated leniently (see [`Catalog::is_migrating`]) until their last migration has run and the
    /// table passed the schema check again.
    migrating: std::sync::RwLock<std::collections::BTreeSet<String>>,
    /// When a key longer than [`super::WARN_KEY_BYTES`] was last reported, per index ([`Catalog::check_key_len`]).
    long_keys: std::sync::Mutex<HashMap<IndexId, std::time::Instant>>,
    /// When a document larger than [`super::WARN_DOC_BYTES`] was last reported, per table number
    /// ([`Catalog::check_doc_len`]).
    large_docs: std::sync::Mutex<HashMap<u32, std::time::Instant>>,
}

impl Catalog {
    /// True while `table` is *migrating*: a patch or replace may then leave a document that doesn't match the
    /// table's type, but only if it didn't match before the write either (a document the migrations haven't
    /// rewritten yet). Inserts, and writes to documents that match, are always validated strictly.
    pub fn is_migrating(&self, table: &str) -> bool {
        self.migrating.read().unwrap_or_else(|e| e.into_inner()).contains(table)
    }

    /// The migrating tables, by name.
    pub fn migrating_tables(&self) -> Vec<String> {
        self.migrating.read().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect()
    }

    pub(crate) fn set_migrating(&self, table: &str, migrating: bool) {
        let mut set = self.migrating.write().unwrap_or_else(|e| e.into_inner());
        if migrating {
            set.insert(table.to_string());
        } else {
            set.remove(table);
        }
    }

    /// Log a warning if `key`, just written to `index` of `table`, is longer than [`super::WARN_KEY_BYTES`] (at most
    /// once an hour per index).
    pub(crate) fn check_key_len(&self, table: &str, index: &IndexInfo, key: &[u8]) {
        if key.len() <= super::WARN_KEY_BYTES {
            return;
        }
        let mut warned = self.long_keys.lock().unwrap_or_else(|e| e.into_inner());
        if warned.get(&index.id).is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(3600)) {
            return;
        }
        warned.insert(index.id, std::time::Instant::now());
        tracing::warn!(
            table,
            index = %index.name,
            key_bytes = key.len(),
            "a {}-byte key (over {}) was written to the index `{table}.{}`. {LONG_KEY_ADVICE}",
            key.len(),
            super::WARN_KEY_BYTES,
            index.name
        );
    }

    /// Log a warning if a document of `table` just written is larger than [`super::WARN_DOC_BYTES`] as JSON (at most
    /// once an hour per table).
    pub(crate) fn check_doc_len(&self, table: &TableInfo, json_bytes: usize) {
        if json_bytes <= super::WARN_DOC_BYTES {
            return;
        }
        let mut warned = self.large_docs.lock().unwrap_or_else(|e| e.into_inner());
        if warned.get(&table.number).is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(3600)) {
            return;
        }
        warned.insert(table.number, std::time::Instant::now());
        tracing::warn!(
            table = %table.name,
            doc_bytes = json_bytes,
            "a {json_bytes}-byte document (over {} KiB) was written to the table `{}`. {}",
            super::WARN_DOC_BYTES >> 10,
            table.name,
            large_doc_advice(&table.name)
        );
    }

    pub fn table(&self, name: &str) -> anyhow::Result<&Arc<TableInfo>> {
        self.by_name.get(name).with_context(|| format!("table `{name}` is not registered"))
    }

    pub fn table_by_number(&self, number: u32) -> Option<&Arc<TableInfo>> {
        self.by_number.get(&number)
    }

    pub fn tables(&self) -> impl Iterator<Item = &Arc<TableInfo>> {
        self.by_number.values()
    }

    fn load(conn: &Connection, defs: &[TableDef]) -> anyhow::Result<Catalog> {
        let mut tables: BTreeMap<u32, TableInfo> = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT table_number, name FROM _tables")?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                let number: u32 = r.get(0)?;
                tables.insert(
                    number,
                    TableInfo {
                        name: r.get(1)?,
                        number,
                        indexes: Vec::new(),
                        def: None,
                        search_indexes: Vec::new(),
                        aggregates: Vec::new(),
                        floats: None,
                    },
                );
            }
        }
        let mut stmt = conn
            .prepare("SELECT index_id, table_number, name, fields, timestamp_fields FROM _indexes ORDER BY index_id")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let table_number: u32 = r.get(1)?;
            let fields: String = r.get(3)?;
            let fields: Vec<String> = serde_json::from_str(&fields)?;
            let timestamps: Vec<String> = serde_json::from_str(&r.get::<_, String>(4)?)?;
            let key_fields = keys::index_key_fields(&fields);
            let info = IndexInfo { id: r.get(0)?, name: r.get(2)?, fields, key_fields, timestamps };
            if let Some(t) = tables.get_mut(&table_number) {
                t.indexes.push(info);
            }
        }
        let mut search_indexes = search::load(conn)?;
        let mut aggregates = super::aggregate::load(conn)?;
        let mut catalog = Catalog::default();
        for (number, mut t) in tables {
            t.search_indexes = search_indexes.remove(&number).unwrap_or_default();
            t.aggregates = aggregates.remove(&number).unwrap_or_default();
            t.def = defs.iter().find(|d| d.name == t.name).cloned();
            t.floats = t.def.as_ref().and_then(|d| super::floats::Floats::of(&(d.shape)())).map(Arc::new);
            let t = Arc::new(t);
            catalog.by_name.insert(t.name.clone(), t.clone());
            catalog.by_number.insert(number, t);
        }
        Ok(catalog)
    }
}

/// Validate code-defined tables: unique names (identical duplicates are tolerated), sane index definitions.
fn validate_defs(defs: &[TableDef]) -> anyhow::Result<Vec<TableDef>> {
    let mut seen: BTreeMap<&str, &TableDef> = BTreeMap::new();
    for def in defs {
        if def.name.is_empty() {
            bail!("table name must not be empty");
        }
        if let Some(prev) = seen.get(def.name) {
            if *prev != def {
                bail!("table `{}` is registered twice with different definitions", def.name);
            }
            continue;
        }
        let mut names = std::collections::HashSet::new();
        for idx in &def.indexes {
            if idx.name == BY_ID || idx.name == BY_CREATION_TIME {
                bail!("table `{}`: index name `{}` is reserved", def.name, idx.name);
            }
            if !names.insert(idx.name) {
                bail!("table `{}`: duplicate index `{}`", def.name, idx.name);
            }
            if idx.fields.is_empty() {
                bail!("table `{}`: index `{}` has no fields", def.name, idx.name);
            }
            if let Some(f) = idx.fields.iter().find(|f| f.starts_with('_')) {
                bail!(
                    "table `{}`: index `{}` lists the system field `{f}`; every index already ends with \
                     `_creationTime, _id`",
                    def.name,
                    idx.name
                );
            }
        }
        search::validate_def(def)?;
        super::aggregate::validate_def(def)?;
        seen.insert(def.name, def);
    }
    Ok(seen.into_values().cloned().collect())
}

/// Bring the stored catalog in line with `defs` and return it. Runs in its own write transaction.
///
/// What it runs for each table and index comes from the statement cache: compiling a statement takes far longer than
/// running it here, and an app with hundreds of tables creates them all in every test's new database.
pub fn reconcile(conn: &mut Connection, defs: &[TableDef]) -> anyhow::Result<Catalog> {
    let defs = validate_defs(defs)?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    search::ensure_schema(&tx)?;
    super::aggregate::ensure_schema(&tx)?;
    ensure_timestamp_fields_column(&tx)?;
    upgrade_key_encoding(&tx)?;
    let names: HashMap<u32, String> = tx
        .prepare("SELECT table_number, name FROM _tables")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    search::add_filter_tokens(&tx, &names)?;
    let existing = Catalog::load(&tx, &defs)?;
    let mut next_table: u32 =
        tx.query_row("SELECT COALESCE(MAX(table_number), 0) + 1 FROM _tables", [], |r| r.get(0))?;
    let mut next_index: u32 = tx.query_row("SELECT COALESCE(MAX(index_id), 0) + 1 FROM _indexes", [], |r| r.get(0))?;

    for def in &defs {
        let (number, current_indexes) = match existing.by_name.get(def.name) {
            Some(t) => (t.number, t.indexes.clone()),
            None => {
                let n = next_table;
                anyhow::ensure!(
                    n <= storage::MAX_TABLE_NUMBER,
                    "too many tables: table `{}` would get number {n}, past the largest, {}",
                    def.name,
                    storage::MAX_TABLE_NUMBER
                );
                next_table += 1;
                tx.prepare_cached("INSERT INTO _tables (table_number, name) VALUES (?1, ?2)")?
                    .execute(params![n, def.name])?;
                tracing::info!(table = def.name, number = n, "created table");
                (n, Vec::new())
            }
        };

        let mut desired: Vec<(String, Vec<String>)> =
            vec![(BY_ID.to_string(), vec![]), (BY_CREATION_TIME.to_string(), vec![CREATION_TIME_FIELD.to_string()])];
        desired
            .extend(def.indexes.iter().map(|i| (i.name.to_string(), i.fields.iter().map(|f| f.to_string()).collect())));
        let table_timestamps = timestamp_fields(def);

        for (name, fields) in &desired {
            let fields_json = serde_json::to_string(fields)?;
            let timestamps: Vec<String> = fields.iter().filter(|f| table_timestamps.contains(f)).cloned().collect();
            let timestamps_json = serde_json::to_string(&timestamps)?;
            let rebuild_id = match current_indexes.iter().find(|i| &i.name == name) {
                Some(cur) if &cur.fields == fields && cur.timestamps == timestamps => None,
                Some(cur) => {
                    if &cur.fields == fields {
                        tracing::info!(
                            table = def.name,
                            index = %name,
                            "the index's fields keyed by instant (date and time fields) changed; rebuilding"
                        );
                    } else {
                        tracing::info!(table = def.name, index = %name, "index fields changed; rebuilding");
                    }
                    tx.prepare_cached("UPDATE _indexes SET fields = ?1, timestamp_fields = ?2 WHERE index_id = ?3")?
                        .execute(params![fields_json, timestamps_json, cur.id])?;
                    tx.prepare_cached("DELETE FROM index_entries WHERE index_id = ?1")?.execute([cur.id])?;
                    Some(cur.id)
                }
                None => {
                    let id = next_index;
                    next_index += 1;
                    tx.prepare_cached(
                        "INSERT INTO _indexes (index_id, table_number, name, fields, timestamp_fields)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                    )?
                    .execute(params![id, number, name, fields_json, timestamps_json])?;
                    Some(id)
                }
            };
            if let Some(id) = rebuild_id
                && name != BY_ID
            {
                backfill(&tx, (def.name, number), (name, id), (&keys::index_key_fields(fields), &timestamps))?;
            }
        }

        for cur in &current_indexes {
            if !desired.iter().any(|(n, _)| n == &cur.name) {
                tracing::info!(table = def.name, index = %cur.name, "index removed; deleting its entries");
                tx.prepare_cached("DELETE FROM index_entries WHERE index_id = ?1")?.execute([cur.id])?;
                tx.prepare_cached("DELETE FROM _indexes WHERE index_id = ?1")?.execute([cur.id])?;
            }
        }
        search::reconcile_table(&tx, def, number)?;
        super::aggregate::reconcile_table(&tx, def, number, &table_timestamps)?;
    }
    tx.commit()?;
    Catalog::load(conn, &defs)
}

/// The fields of `def`'s table whose index and aggregate keys hold the instant their value names
/// ([`keys::encode_field`]): its fields of shape `Shape::Timestamp` (chrono's `DateTime`), optional or not.
pub(crate) fn timestamp_fields(def: &TableDef) -> Vec<String> {
    let Shape::Struct(shape) = (def.shape)() else { return Vec::new() };
    shape
        .fields
        .into_iter()
        .filter(|(_, shape)| match shape {
            Shape::Optional(inner) => **inner == Shape::Timestamp,
            shape => *shape == Shape::Timestamp,
        })
        .map(|(name, _)| name)
        .collect()
}

/// Add `_indexes.timestamp_fields` to a database from before it (key encoding v3 and older): no index of theirs keys
/// a field by instant.
fn ensure_timestamp_fields_column(conn: &Connection) -> anyhow::Result<()> {
    let present: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('_indexes') WHERE name = 'timestamp_fields')",
        [],
        |r| r.get(0),
    )?;
    if !present {
        conn.execute("ALTER TABLE _indexes ADD COLUMN timestamp_fields TEXT NOT NULL DEFAULT '[]'", [])?;
    }
    Ok(())
}

/// `_meta` key holding the key encoding version the index entries were written with (absent = 1).
pub const META_KEY_ENCODING: &str = "key_encoding";

/// Rebuild the indexes (also of tables no longer defined in code) if the database was written with an older key
/// encoding, then record the current version: from v1 every index (the Bytes tag also changed the search and vector
/// indexes' filter encoding), from v2 the ordinary ones (their keys gained the trailing `_creationTime`). From v3
/// nothing: what changed is the keys of timestamp fields, and `reconcile` re-keys the indexes and aggregates that have
/// such fields (their stored definitions don't list any).
fn upgrade_key_encoding(conn: &Connection) -> anyhow::Result<()> {
    let stored = match storage::read_meta_u64(conn, META_KEY_ENCODING)? {
        0 => 1,
        v => v,
    };
    if stored == keys::KEY_ENCODING_VERSION {
        return Ok(());
    }
    if stored > keys::KEY_ENCODING_VERSION {
        bail!(
            "this database was written with index key encoding v{stored}, newer than this binary's v{}; \
             use a newer rxferrix",
            keys::KEY_ENCODING_VERSION
        );
    }
    let has_documents: bool = conn.query_row("SELECT EXISTS (SELECT 1 FROM documents)", [], |r| r.get(0))?;
    if has_documents && stored < 3 {
        tracing::info!(
            from = stored,
            to = keys::KEY_ENCODING_VERSION,
            "index key encoding changed; rebuilding every index"
        );
        conn.execute("DELETE FROM index_entries", [])?;
        let indexes: Vec<(IndexId, u32, String, String, String, String)> = conn
            .prepare(
                "SELECT i.index_id, i.table_number, t.name, i.name, i.fields, i.timestamp_fields FROM _indexes i
                 JOIN _tables t ON t.table_number = i.table_number ORDER BY i.index_id",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)))?
            .collect::<Result<_, _>>()?;
        for (id, table_number, table, name, fields, timestamps) in indexes {
            if name != BY_ID {
                backfill(
                    conn,
                    (&table, table_number),
                    (&name, id),
                    (
                        &keys::index_key_fields(&serde_json::from_str::<Vec<String>>(&fields)?),
                        &serde_json::from_str::<Vec<String>>(&timestamps)?,
                    ),
                )?;
            }
        }
        // Aggregate keys use the same encoding.
        super::aggregate::rebuild_all(conn)?;
        if stored >= 2 {
            return storage::write_meta(conn, META_KEY_ENCODING, (keys::KEY_ENCODING_VERSION as i64).into());
        }
        let names: HashMap<u32, String> = conn
            .prepare("SELECT table_number, name FROM _tables")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (table_number, infos) in search::load(conn)? {
            let name = names.get(&table_number).map(String::as_str).unwrap_or("?");
            for info in infos {
                search::rebuild(conn, name, table_number, &info)?;
            }
        }
    }
    storage::write_meta(conn, META_KEY_ENCODING, (keys::KEY_ENCODING_VERSION as i64).into())
}

/// Why the large-document warning matters, and what it recommends for the app's own tables.
const LARGE_DOC_COST: &str = "Every read of a document reads all of it, SQLite reads the part that doesn't fit in a \
                              page from disk each time rather than from its cache, and every subscribed query that \
                              returns the document sends it again after each change.";
const LARGE_DOC_ADVICE: &str = "Keep images, files and other large data in file storage (`ctx.storage`) and store the \
                                file's `Id<StoredFile>` in the document.";

/// What the large-document warning for `table` recommends: the system tables that hold the arguments and results
/// of scheduled functions and workflows are filled from the app's calls, so the advice is about those.
fn large_doc_advice(table: &str) -> String {
    match table {
        "_scheduled_jobs" | "_crons" | "_workflows" | "_workflow_steps" => format!(
            "The table holds the arguments and results of scheduled functions and workflows. Pass the id of a \
             document or of a stored file (`ctx.storage`) instead of the data itself, and return an id rather than \
             the data. {LARGE_DOC_COST}"
        ),
        _ => format!("{LARGE_DOC_COST} {LARGE_DOC_ADVICE}"),
    }
}

/// What the long-key warnings recommend (measured by `bench_index_key_length` in the integration tests).
const LONG_KEY_ADVICE: &str = "Entries with keys that long don't fit in a page of the index's B-tree: each one \
                               spills into an overflow page, which makes reading a range of the index about 10x slower \
                               and lookups about 2x. Index a shorter value instead (a prefix of the long one, or a hash \
                               of it when only equality matters).";

/// Write the entries of the index `index` (id `index_id`) of `table`; `key_fields` and `timestamps` as in
/// [`IndexInfo`].
fn backfill(
    conn: &Connection,
    (table, table_number): (&str, u32),
    (index, index_id): (&str, IndexId),
    (key_fields, timestamps): (&[String], &[String]),
) -> anyhow::Result<()> {
    let docs = storage::count_documents(conn, table_number)?;
    if docs > 0 {
        tracing::info!(table, index, docs, "backfilling index");
    }
    let (mut long, mut longest) = (0, 0);
    storage::for_each_row(conn, table_number, |rid, id, json| {
        let doc: Value = serde_json::from_str(json)?;
        let obj = doc.as_object().context("stored document is not an object")?;
        let key = keys::index_key(obj, key_fields, timestamps, &id);
        if key.len() > super::WARN_KEY_BYTES {
            long += 1;
            longest = longest.max(key.len());
        }
        storage::insert_index_entry(conn, index_id, &key, rid)
    })?;
    if long > 0 {
        tracing::warn!(
            table,
            index,
            long_keys = long,
            longest_key_bytes = longest,
            "the index `{table}.{index}` has {long} keys longer than {} bytes (the longest: {longest}). \
             {LONG_KEY_ADVICE}",
            super::WARN_KEY_BYTES
        );
    }
    Ok(())
}
