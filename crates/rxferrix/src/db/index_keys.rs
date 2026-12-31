//! Reading an index without its documents: [`Query::scan_keys`] and [`IndexKey`].
//!
//! An index key holds the values of all its fields, the creation time and the id (see [`crate::keys`]), so a query that
//! needs nothing else can skip the documents: looking up each one and parsing its JSON is nearly all of a scan's cost.

use std::borrow::Cow;
use std::marker::PhantomData;
use std::ops::ControlFlow;

use anyhow::{Context, bail};
use serde::de::{DeserializeOwned, IntoDeserializer, Visitor};
use serde_json::Value;

use crate::db::catalog::IndexInfo;
use crate::db::query::{QueryDb, RecordOnUnwind, ScanPlan};
use crate::db::readset::KeyRange;
use crate::db::storage;
use crate::id::DocId;
use crate::keys;
use crate::schema::{Field, Order};
use crate::{Id, Query, Table};

/// Keys are small: more per batch than of documents.
const KEY_BATCH: usize = 1024;

/// One entry of an index, as [`Query::scan_keys`] passes it: the indexed fields of a document and its id.
pub struct IndexKey<'k, T> {
    bytes: &'k [u8],
    index: &'k IndexInfo,
    _p: PhantomData<fn() -> T>,
}

impl<T: Table> IndexKey<'_, T> {
    /// The id of the document.
    pub fn id(&self) -> crate::Result<Id<T>> {
        let id = self.bytes.last_chunk::<16>().context("an index key without an id")?;
        Ok(Id::from_doc_id(DocId(*id)))
    }

    /// The value of a field of the index, or `_creationTime`. An error for any other field: it isn't in the key.
    ///
    /// A date and time comes back as the same instant in UTC, whatever offset it was stored with. A field missing from
    /// the document reads as `null`, whatever its `#[serde(default)]`. An error for a field stored through
    /// `#[serde(with = "..")]` or `serialize_with`, which the key holds in that form, and for a whole number that
    /// doesn't fit an `i64`, which it holds rounded.
    pub fn get<V: DeserializeOwned>(&self, field: Field<T, V>) -> crate::Result<V> {
        let (name, index) = (field.name(), self.index);
        let Some(at) = index.key_fields.iter().position(|f| f == name) else {
            bail!("`{name}` is not a field of index `{}` (fields {:?})", index.name, index.key_fields);
        };
        if !field.is_plain() {
            bail!("`{name}` has its own serialization, which can't be read from an index key: read the document");
        }
        let what = || format!("reading `{name}` from a key of index `{}`", index.name);
        let mut rest = self.bytes;
        for _ in 0..at {
            rest = keys::skip_value(rest).map_err(anyhow::Error::msg).with_context(what)?;
        }
        V::deserialize(KeyValue(rest)).with_context(what)
    }
}

impl<T: Table> Query<'_, T> {
    /// Passes every entry of the index range to `f`, in the query's order, until it breaks. The documents aren't read,
    /// which makes this many times faster than [`Query::collect`] when the index has all that is needed: to
    /// intersect filters, to skip to a far page, to test values. Fetch the few documents that are left with `db.get`.
    ///
    /// ```ignore
    /// let mut open = HashSet::new();
    /// ctx.db.query::<Order>()
    ///     .with_index(Order::by_status, |q| q.eq(Order::status, Status::Open))
    ///     .scan_keys(|key| {
    ///         open.insert(key.get(Order::customer)?);
    ///         Ok(ControlFlow::Continue(()))
    ///     })
    ///     .await?;
    /// ```
    ///
    /// A query depends on the entries it read this way, the range up to where `f` broke, and not on their documents: it
    /// reruns when an entry enters or leaves that range, and not when a document changes in fields the index doesn't
    /// have. Fails after [`Query::filter`], which needs the documents.
    pub async fn scan_keys(
        self,
        mut f: impl FnMut(IndexKey<'_, T>) -> crate::Result<ControlFlow<()>> + Send,
    ) -> crate::Result<()> {
        if self.is_filtered() {
            bail!("scan_keys doesn't read documents, so it can't be combined with filter");
        }
        scan(self.plan()?, &mut |bytes, index| f(IndexKey { bytes, index, _p: PhantomData })).await
    }
}

type KeySink<'a> = &'a mut (dyn FnMut(&[u8], &IndexInfo) -> anyhow::Result<ControlFlow<()>> + Send);

async fn scan(plan: ScanPlan<'_>, sink: KeySink<'_>) -> crate::Result<()> {
    let ScanPlan { db, index, range, order, .. } = plan;
    let mut cursor: Option<Vec<u8>> = None;
    let mut stopped = false;
    let guard = RecordOnUnwind::new(db, index.id, &range, QueryDb::record);
    let result: anyhow::Result<()> = async {
        // The first batch is small, for a scan that stops early.
        let mut size = 64;
        loop {
            let batch =
                db.with_conn(|c| storage::scan_index_keys(c, index.id, &range, order, cursor.as_deref(), size))?;
            let exhausted = batch.len() < size;
            for key in batch {
                stopped = sink(&key, index)?.is_break();
                cursor = Some(key);
                if stopped {
                    return Ok(());
                }
            }
            if exhausted {
                return Ok(());
            }
            size = KEY_BATCH;
            tokio::task::yield_now().await;
        }
    }
    .await;
    guard.disarm();
    // As for documents: only what was scanned can change the result.
    let recorded = match (stopped && result.is_ok(), &cursor, order) {
        (true, Some(last), Order::Asc) => KeyRange { start: range.start, end: Some(keys::immediate_successor(last)) },
        (true, Some(last), Order::Desc) => KeyRange { start: last.clone(), end: range.end },
        _ => range,
    };
    db.record(index.id, recorded);
    result
}

/// Deserializes the value at the front of a key, numbers and text without going through JSON.
struct KeyValue<'k>(&'k [u8]);

type DeError = serde_json::Error;

fn de_error(e: String) -> DeError {
    serde::de::Error::custom(e)
}

impl KeyValue<'_> {
    fn json(&self) -> Result<Value, DeError> {
        let (value, _) = keys::decode_value(self.0).map_err(de_error)?;
        Ok(value.unwrap_or(Value::Null))
    }
}

impl<'de> serde::Deserializer<'de> for KeyValue<'_> {
    type Error = DeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match keys::decode_scalar(self.0).map_err(de_error)? {
            Some(keys::Scalar::Null) => visitor.visit_unit(),
            Some(keys::Scalar::Int(n)) if n >= 0 => visitor.visit_u64(n as u64),
            Some(keys::Scalar::Int(n)) => visitor.visit_i64(n),
            Some(keys::Scalar::Float(f)) => visitor.visit_f64(f),
            Some(keys::Scalar::Bool(b)) => visitor.visit_bool(b),
            Some(keys::Scalar::Str(Cow::Borrowed(s))) => visitor.visit_str(s),
            Some(keys::Scalar::Str(Cow::Owned(s))) => visitor.visit_string(s),
            None => self.json()?.deserialize_any(visitor),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match keys::decode_scalar(self.0).map_err(de_error)? {
            Some(keys::Scalar::Null) => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.json()?.into_deserializer().deserialize_enum(name, variants, visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _: &'static str, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_newtype_struct(self)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit unit_struct seq tuple
        tuple_struct map struct identifier ignored_any
    }
}
