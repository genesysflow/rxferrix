//! Write transactions: [`WriteTxn`], what `Database::begin_write` hands out and a mutation's `MutationCtx` holds, and
//! [`WriteState`], the open transaction inside it that every write goes through.
//!
//! [`WriteState`] is where documents are written: each write maintains the table's indexes, search, vector and
//! aggregate entries, records the keys it touched for the write log, and journals the change when journaling. It
//! holds the writer lock ([`WriterGuard`]) and its savepoint; [`WriteTxn`] commits it into the open batch (group
//! commit, in `writer`) and waits for that batch to commit, or rolls it back.

use std::sync::{Arc, Mutex};

use anyhow::{Context, bail};
use rusqlite::Connection;
use serde_json::{Map, Value};

use super::catalog::{Catalog, IndexId, TableInfo};
use super::writer::{Member, WriterGuard};
use super::{
    Deadline, aggregate, check_imported_creation_time, check_table, dedup, journal, reject_system_fields, search,
    storage,
};
use crate::id::DocId;
use crate::schema::{CREATION_TIME_FIELD, ID_FIELD};
use crate::writelog::CommitEntry;

/// An open write transaction. Shared (via `Arc`) between the runtime and the `MutationCtx` handed to user code.
pub struct WriteTxn {
    pub(super) state: Mutex<Option<WriteState>>,
    pub(crate) catalog: Arc<Catalog>,
    /// Run after a successful `COMMIT`, before its write-log entries are published; dropped on rollback (see
    /// [`WriteTxn::on_commit`]).
    pub(super) on_commit: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    pub(super) on_published: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    /// The mutation timeout, while the mutation's handler runs ([`WriteTxn::set_deadline`]).
    pub(super) deadline: Mutex<Option<Arc<Deadline>>>,
}

pub(crate) struct WriteState {
    /// The writer lock and this transaction's savepoint; dropping the state rolls back to it.
    pub(super) conn: WriterGuard,
    pub(super) prev_ts: u64,
    pub(super) now: f64,
    pub(super) last_creation_time: f64,
    pub(super) writes: Vec<(IndexId, Vec<u8>)>,
    /// For [`Catalog::is_migrating`].
    pub(super) catalog: Arc<Catalog>,
    /// The document changes to journal at commit, when journaling ([`journal`]).
    pub(super) journal: Option<journal::Changes>,
    /// Commit a new ts even without writes (a replayed journal entry whose writes cancel out here).
    pub(super) force_ts_bump: bool,
    /// A write failed part way ([`WriteState::check_whole`]).
    pub(super) half_written: bool,
}

/// One commit of several in a transaction ([`WriteState::end_commit`]).
pub(super) struct ReplayedCommit {
    entry: CommitEntry,
    /// Bytes of its journal row.
    journaled: u64,
}

impl WriteTxn {
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut WriteState) -> anyhow::Result<R>) -> anyhow::Result<R> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_mut().context("the mutation's transaction has already finished")?;
        f(state)
    }

    /// Whether committing now would make a new ts (it wrote something): its writes go to the write log under it.
    pub(crate) fn bumps_ts(&self) -> bool {
        self.with_state(|s| Ok(!s.writes.is_empty() || s.force_ts_bump)).unwrap_or(false)
    }

    /// Make the database calls of this transaction fail with `deadline`'s error once it has passed (`None`: stop).
    /// Set around the mutation's handler only, so what the runtime writes after it (hooks, the commit) still works.
    pub(crate) fn set_deadline(&self, deadline: Option<Arc<Deadline>>) {
        *self.deadline.lock().unwrap_or_else(|e| e.into_inner()) = deadline;
    }

    /// The timeout error, if this transaction's deadline has passed. Checked by every database call of a mutation.
    pub(crate) fn check_deadline(&self) -> anyhow::Result<()> {
        match &*self.deadline.lock().unwrap_or_else(|e| e.into_inner()) {
            Some(deadline) => deadline.check(),
            None => Ok(()),
        }
    }

    /// The commit time of this transaction (wall clock at begin, never earlier than the previous commit).
    pub fn now(&self) -> f64 {
        self.with_state(|s| Ok(s.now)).unwrap_or(0.0)
    }

    /// Run `f` once this transaction has committed (never if it rolls back). `f` runs synchronously right after
    /// `COMMIT`, under the writer lock and before the batch's write-log entries are published, so it should only
    /// update in-memory state or hand work off (e.g. `tokio::spawn`), never wait for the writer.
    pub(crate) fn on_commit(&self, f: impl FnOnce() + Send + 'static) {
        self.on_commit.lock().unwrap_or_else(|e| e.into_inner()).push(Box::new(f));
    }

    /// The same once the commit can't be lost with this server any more either ([`super::gate`]): for what can't be
    /// undone, such as deleting a stored file's blob.
    pub(crate) fn on_published(&self, f: impl FnOnce() + Send + 'static) {
        self.on_published.lock().unwrap_or_else(|e| e.into_inner()).push(Box::new(f));
    }

    /// Commit. Returns the new ts, or the current ts if no document was written (then ts is not bumped), once the
    /// batch holding this transaction has committed (group commit: see the [`db`](super) module docs). If that
    /// commit fails, so does this, and nothing of this transaction is kept. `before_commit(conn, commit_ts)` runs
    /// inside the transaction first.
    pub(crate) async fn commit_with(
        &self,
        before_commit: impl FnOnce(&Connection, u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<u64> {
        self.commit_inner(|conn, ts| before_commit(conn, ts).map(|()| None)).await
    }

    /// [`WriteTxn::commit_with`] for a mutation that returned `value`: with `key`, its response is recorded for
    /// idempotency ([`dedup`]) in the same SQLite transaction as its writes.
    pub(crate) async fn commit_recording(
        &self,
        key: Option<&dedup::IdempotencyKey>,
        value: &Value,
    ) -> anyhow::Result<u64> {
        self.commit_inner(|_, ts| key.map(|key| dedup::Record::success(key, value, ts)).transpose()).await
    }

    async fn commit_inner(
        &self,
        before_commit: impl FnOnce(&Connection, u64) -> anyhow::Result<Option<dedup::Record>>,
    ) -> anyhow::Result<u64> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        let mut state = state.context("the mutation's transaction has already finished")?;
        state.check_whole()?;
        let (done, committed) = tokio::sync::oneshot::channel();
        let on_commit = std::mem::take(&mut *self.on_commit.lock().unwrap_or_else(|e| e.into_inner()));
        let on_published = std::mem::take(&mut *self.on_published.lock().unwrap_or_else(|e| e.into_inner()));
        let writes = !state.writes.is_empty() || state.force_ts_bump;
        let ts = state.prev_ts + u64::from(writes);
        let response = before_commit(&state.conn, ts)?;
        // In the same SQLite transaction as the writes and the ts bump: journaled exactly once, or not at all.
        let journaled = match state.journal.take() {
            Some(changes) if writes => {
                let encoded = changes.encode();
                journal::insert(&state.conn, ts, state.now, &encoded)?;
                encoded.len() as u64
            }
            _ => 0,
        };
        let entry = writes.then(|| CommitEntry { ts, writes: std::mem::take(&mut state.writes) });
        let member = Member { entry, journaled, on_commit, on_published, done, result: Ok(()) };
        let meta = (ts, state.now, state.last_creation_time);
        let conn = state.take_conn();
        let gate = conn.gate().clone();
        conn.finish([member], meta, response)?;
        match committed.await {
            Ok(Ok(())) if writes => Ok(ts),
            // (It read something, which another server may have changed.)
            Ok(Ok(())) => gate.current().await.map(|()| ts),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => bail!("the write batch was dropped before it committed"),
        }
    }

    /// Commit a transaction that holds several commits, each ended with [`WriteState::end_commit`] (nothing may have
    /// been written after the last one), at least one. Returns the ts of the last, once the batch has committed.
    /// `responses` are recorded with them.
    pub(super) async fn commit_replayed(
        &self,
        commits: Vec<ReplayedCommit>,
        responses: Vec<dedup::Record>,
    ) -> anyhow::Result<u64> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        let state = state.context("the mutation's transaction has already finished")?;
        state.check_whole()?;
        debug_assert!(state.writes.is_empty() && !state.force_ts_bump, "written after the last end_commit");
        let ts = state.prev_ts;
        // One member per commit, as if each had been a mutation of this batch. They commit or fail together, so
        // waiting for the last one is enough (the others' results go nowhere).
        let mut committed = None;
        let members: Vec<Member> = commits
            .into_iter()
            .map(|ReplayedCommit { entry, journaled }| {
                let (done, wait) = tokio::sync::oneshot::channel();
                committed = Some(wait);
                Member {
                    entry: Some(entry),
                    journaled,
                    on_commit: Vec::new(),
                    on_published: Vec::new(),
                    done,
                    result: Ok(()),
                }
            })
            .collect();
        let meta = (ts, state.now, state.last_creation_time);
        state.take_conn().finish(members, meta, responses)?;
        match committed.expect("at least one commit").await {
            Ok(Ok(())) => Ok(ts),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => bail!("the write batch was dropped before it committed"),
        }
    }

    /// Roll back (also happens implicitly on drop).
    pub(crate) fn rollback(&self) {
        drop(self.state.lock().unwrap_or_else(|e| e.into_inner()).take());
    }

    /// Roll back, then record `error` as the response for `key` ([`dedup`]) while still holding the writer lock, so
    /// a retry gets the same error. It commits with the batch, without waiting for it here, or at once if no batch
    /// is open (this transaction began it).
    pub(crate) fn rollback_recording(&self, key: &dedup::IdempotencyKey, error: &crate::Error) -> anyhow::Result<()> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        let mut state = state.context("the mutation's transaction has already finished")?;
        state.conn.rollback_savepoint();
        let record = dedup::Record::error(key, error)?;
        let writer = state.conn.writer_mut();
        writer.responses.add(record);
        if writer.batch.is_none() {
            writer.responses.commit_alone(&writer.conn)?;
        }
        Ok(())
    }
}

/// A document as stored, and its rid.
struct Stored {
    rid: i64,
    doc: Map<String, Value>,
}

impl WriteState {
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    /// The response on record for `key` ([`dedup`]), from a batch that committed or from the open one.
    pub(crate) fn recorded_response(
        &self,
        key: &dedup::IdempotencyKey,
    ) -> anyhow::Result<Option<dedup::StoredResponse>> {
        self.conn.writer().responses.lookup(&self.conn, key)
    }

    /// The writer guard, for [`WriterGuard::finish`]; this state is spent.
    fn take_conn(self) -> WriterGuard {
        self.conn
    }

    fn next_creation_time(&mut self) -> f64 {
        // Strictly increasing, so `by_creation_time` preserves insertion order even within one mutation.
        let t = self.now.max(self.last_creation_time.next_up());
        self.last_creation_time = t;
        t
    }

    fn load(&self, table: &TableInfo, id: DocId) -> anyhow::Result<Stored> {
        self.load_opt(table, id)?.with_context(|| format!("document {id} not found"))
    }

    /// The stored document, if there is one.
    fn load_opt(&self, table: &TableInfo, id: DocId) -> anyhow::Result<Option<Stored>> {
        check_table(table, id)?;
        let Some((rid, json)) = storage::get_row(&self.conn, &id.0)? else { return Ok(None) };
        match serde_json::from_str(&json)? {
            Value::Object(doc) => Ok(Some(Stored { rid, doc })),
            _ => bail!("stored document {id} is not an object"),
        }
    }

    /// Write a new version of a document (`new = None` deletes it), maintaining every index and recording the old
    /// and new keys for the write log. All or nothing: after a failure part way (a SQLite error after some index
    /// entries changed), nothing of the transaction can commit ([`WriteState::check_whole`]), so a mutation that catches
    /// the error and goes on can't commit a half-written document.
    ///
    /// No savepoint of its own to undo only this write: SQLite copies each page changed for the first time since the
    /// last savepoint, so mutations of 10 inserts copied the same pages 10 times, and ran at 12.0k/s instead of 17.7k/s
    /// (`bench_writes`, 2026-12-30, with the statements' `RETURNING` gone as well: see `storage::INSERT_DOCUMENT`).
    fn write(
        &mut self,
        table: &TableInfo,
        id: DocId,
        old: Option<&Stored>,
        new: Option<&Map<String, Value>>,
    ) -> anyhow::Result<()> {
        self.check_whole()?;
        let ts = self.prev_ts + 1;
        // Validated before anything is written (e.g. a vector of the wrong dimension).
        let rid = old.map(|o| o.rid);
        let old = old.map(|o| &o.doc);
        let special = search::SpecialWrites::prepare(table, old, new)?;
        let aggregates = aggregate::Writes::prepare(table, old, new);
        // The document first: its new index entries hold its rid, which an insert assigns.
        let json = new.map(serde_json::to_string).transpose()?;
        let rid = match (&json, rid) {
            (Some(json), rid) => {
                self.catalog.check_doc_len(table, json.len());
                Some(match rid {
                    Some(rid) => storage::update_document(&self.conn, rid, json, ts).map(|()| rid)?,
                    None => storage::insert_document(&self.conn, &id.0, table.number, json, ts)?,
                })
            }
            (None, _) => {
                storage::delete_document(&self.conn, &id.0)?;
                None
            }
        };
        // (A statement that fails has changed nothing: up to here, the transaction can go on, e.g. with another id.)
        self.half_written = true;
        for index in table.stored_indexes() {
            let old_key = old.map(|d| index.key(d, &id.0));
            let new_key = new.map(|d| index.key(d, &id.0));
            if old_key != new_key {
                if let Some(k) = &old_key {
                    storage::delete_index_entry(&self.conn, index.id, k)?;
                }
                if let (Some(k), Some(rid)) = (&new_key, rid) {
                    self.catalog.check_key_len(&table.name, index, k);
                    storage::insert_index_entry(&self.conn, index.id, k, rid)?;
                }
            }
            // Record the key even when it didn't change: the document's content did, and a query that read this key
            // through this index must be invalidated.
            match (old_key, new_key) {
                (Some(o), Some(n)) if o == n => self.writes.push((index.id, o)),
                (o, n) => self.writes.extend(o.into_iter().chain(n).map(|k| (index.id, k))),
            }
        }
        self.writes.push((table.by_id().id, id.0.to_vec()));
        special.apply(&self.conn, id, &mut self.writes)?;
        aggregates.apply(&self.conn, &mut self.writes)?;
        if table.name == <crate::storage::StoredFile as crate::schema::Table>::NAME {
            // Deletion times of files, for keeping their blobs (`StorageConfig::keep_deleted`).
            if new.is_some() {
                self.conn.prepare_cached("DELETE FROM _storage_deleted WHERE id = ?1")?.execute([&id.0[..]])?;
            } else if old.is_some() {
                self.conn
                    .prepare_cached("INSERT OR REPLACE INTO _storage_deleted (id, deleted_at) VALUES (?1, ?2)")?
                    .execute(rusqlite::params![&id.0[..], self.now])?;
            }
        }
        if let Some(changes) = &mut self.journal {
            changes.record(&table.name, &id.0, old.is_some(), json);
        }
        self.half_written = false;
        Ok(())
    }

    /// Fails if a document was left half written: the transaction must not commit.
    fn check_whole(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.half_written,
            "an earlier write of this mutation failed part way: nothing of the mutation can be kept"
        );
        Ok(())
    }

    /// End the commit being replayed and go on to the next one in the same transaction
    /// ([`Database::replay_batch`](super::Database::replay_batch)): what was written since the last call becomes a
    /// commit of its own, with the next ts.
    pub(super) fn end_commit(&mut self) -> anyhow::Result<ReplayedCommit> {
        let ts = self.prev_ts + 1;
        let journaled = match &mut self.journal {
            Some(changes) => {
                let encoded = std::mem::take(changes).encode();
                journal::insert(&self.conn, ts, self.now, &encoded)?;
                encoded.len() as u64
            }
            None => 0,
        };
        self.prev_ts = ts;
        self.force_ts_bump = false;
        Ok(ReplayedCommit { entry: CommitEntry { ts, writes: std::mem::take(&mut self.writes) }, journaled })
    }

    /// Write a journaled document state as is (`None`: delete it if it exists), keeping every index up to date.
    /// Used to replay the journal ([`Database::replay`](super::Database::replay)); no validation (the document was
    /// valid when written).
    pub(super) fn apply_change(
        &mut self,
        table: &TableInfo,
        id: DocId,
        doc: Option<&Map<String, Value>>,
    ) -> anyhow::Result<()> {
        let old = self.load_opt(table, id)?;
        if let Some(t) = doc.and_then(|d| d.get(CREATION_TIME_FIELD)).and_then(Value::as_f64) {
            self.last_creation_time = self.last_creation_time.max(t);
        }
        match (old, doc) {
            (None, None) => Ok(()),
            (old, new) => self.write(table, id, old.as_ref(), new),
        }
    }

    /// Insert a document from user fields; adds `_id` and `_creationTime`. `validate` sees the complete document
    /// (system fields included) before anything is written.
    pub(crate) fn insert(
        &mut self,
        table: &TableInfo,
        fields: Map<String, Value>,
        validate: impl FnOnce(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<DocId> {
        self.insert_filled(table, fields, |_, _| {}, validate)
    }

    /// [`WriteState::insert`] where `fill` sets user fields from the document's `_creationTime` (the second
    /// argument) before it is validated and written.
    pub(crate) fn insert_filled(
        &mut self,
        table: &TableInfo,
        fields: Map<String, Value>,
        fill: impl FnOnce(&mut Map<String, Value>, f64),
        validate: impl FnOnce(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<DocId> {
        self.insert_doc(table, DocId::new_ordered(table.number, self.now), fields, fill, validate)
    }

    /// [`WriteState::insert`] with an id chosen by the caller (e.g. a stored file whose id names its blob, which is
    /// written before the document). The id must belong to `table` and not exist yet.
    pub(crate) fn insert_with_id(
        &mut self,
        table: &TableInfo,
        id: DocId,
        fields: Map<String, Value>,
        validate: impl FnOnce(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<DocId> {
        self.insert_doc(table, id, fields, |_, _| {}, validate)
    }

    fn insert_doc(
        &mut self,
        table: &TableInfo,
        id: DocId,
        mut fields: Map<String, Value>,
        fill: impl FnOnce(&mut Map<String, Value>, f64),
        validate: impl FnOnce(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<DocId> {
        reject_system_fields(&fields)?;
        check_table(table, id)?;
        // (An existing id fails the document insert in `write`: no lookup needed here.)
        fields.insert(ID_FIELD.into(), Value::String(id.encode()));
        let last_creation_time = self.last_creation_time;
        let ct = self.next_creation_time();
        fields.insert(CREATION_TIME_FIELD.into(), serde_json::Number::from_f64(ct).context("bad time")?.into());
        fill(&mut fields, ct);
        table.floats_as_floats(&mut fields);
        if let Err(e) = validate(&fields) {
            self.last_creation_time = last_creation_time;
            return Err(e);
        }
        self.write(table, id, None, Some(&fields))?;
        Ok(id)
    }

    /// Replace all user fields of a document, keeping its system fields. `validate` sees the complete new document.
    pub(crate) fn replace(
        &mut self,
        table: &TableInfo,
        id: DocId,
        mut fields: Map<String, Value>,
        validate: impl Fn(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        reject_system_fields(&fields)?;
        let old = self.load(table, id)?;
        for sys in [ID_FIELD, CREATION_TIME_FIELD] {
            if let Some(v) = old.doc.get(sys) {
                fields.insert(sys.into(), v.clone());
            }
        }
        table.floats_as_floats(&mut fields);
        self.validate_update(table, &old.doc, &fields, validate)?;
        self.write(table, id, Some(&old), Some(&fields))
    }

    /// Shallow-merge `patch` into a document. Returns the merged document so the caller can validate it.
    pub(crate) fn patch(
        &mut self,
        table: &TableInfo,
        id: DocId,
        patch: Map<String, Value>,
        validate: impl Fn(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        reject_system_fields(&patch)?;
        let old = self.load(table, id)?;
        let mut new = old.doc.clone();
        new.extend(patch);
        table.floats_as_floats(&mut new);
        self.validate_update(table, &old.doc, &new, validate)?;
        self.write(table, id, Some(&old), Some(&new))
    }

    /// Validate the new version of an existing document. In a migrating table ([`Catalog::is_migrating`]), a document
    /// that didn't match the table's type before the write may still not match after it (the migrations will rewrite
    /// it); a document that matched must still match.
    fn validate_update(
        &self,
        table: &TableInfo,
        old: &Map<String, Value>,
        new: &Map<String, Value>,
        validate: impl Fn(&Map<String, Value>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        match validate(new) {
            Err(_) if self.catalog.is_migrating(&table.name) && validate(old).is_err() => {
                tracing::debug!(table = %table.name, "lenient write to a document of a migrating table");
                Ok(())
            }
            r => r,
        }
    }

    pub(crate) fn delete(&mut self, table: &TableInfo, id: DocId) -> anyhow::Result<()> {
        let old = self.load(table, id)?;
        self.write(table, id, Some(&old), None)
    }

    /// Write a document with a given id and, optionally, creation time (`ops::export` imports): inserted, or, with
    /// `overwrite`, replacing an existing document with that id (keeping its creation time when none is given).
    /// `validate` sees the complete document. Returns whether a document was replaced.
    pub(crate) fn put_imported(
        &mut self,
        table: &TableInfo,
        id: DocId,
        mut fields: Map<String, Value>,
        creation_time: Option<f64>,
        overwrite: bool,
        validate: impl FnOnce(&Value) -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        reject_system_fields(&fields)?;
        let old = self.load_opt(table, id)?;
        if old.is_some() && !overwrite {
            bail!("document {id} already exists in `{}`", table.name);
        }
        let ct = match (creation_time, &old) {
            (Some(t), _) => {
                check_imported_creation_time(t)?;
                // Later inserts must still get strictly greater creation times.
                self.last_creation_time = self.last_creation_time.max(t);
                t
            }
            (None, Some(o)) => o.doc.get(CREATION_TIME_FIELD).and_then(Value::as_f64).unwrap_or(self.now),
            (None, None) => self.next_creation_time(),
        };
        fields.insert(ID_FIELD.into(), Value::String(id.encode()));
        fields.insert(CREATION_TIME_FIELD.into(), serde_json::Number::from_f64(ct).context("bad time")?.into());
        table.floats_as_floats(&mut fields);
        let doc = Value::Object(fields);
        validate(&doc)?;
        self.write(table, id, old.as_ref(), doc.as_object())?;
        Ok(old.is_some())
    }
}
