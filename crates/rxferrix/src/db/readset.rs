//! Read sets: the key ranges a query read, used to decide whether a commit can change its result.
//!
//! Every read the query engine performs is a byte range over one index (see `keys.rs`). A commit writes a set of
//! `(index_id, key)` pairs (the old AND new key of every written document, for every index of its table). If none
//! of those keys falls inside a recorded range, the query reads exactly the same rows at the new timestamp, so its
//! result is unchanged and it need not rerun.
//!
//! A write that leaves a document's key in an index as it was is told apart ([`SAME_KEY`]): it changes what a scan of
//! the documents reads ([`ReadSet::record_documents`]), but not a count or a scan of the keys ([`ReadSet::record`]).

use std::collections::BTreeMap;

use crate::db::catalog::IndexId;
use crate::writelog::CommitEntry;

/// Added to the id of an index (`_indexes`, `by_id` excepted) in a commit's writes: the document at this key was
/// written, and the key stayed. Written under an id of its own, so that every map from index id to ranges tells the
/// two kinds of write apart by itself. No index id reaches this bit (they count up from 1), and the ids of search
/// indexes and aggregates, which start above it, are never marked: their entries are written only when they change.
pub const SAME_KEY: IndexId = 1 << 30;

/// The index that `id`, from a commit's writes or a read set, stands for: `id` without [`SAME_KEY`].
pub fn index_of(id: IndexId) -> IndexId {
    if id < crate::db::search::SPECIAL_INDEX_BASE { id & !SAME_KEY } else { id }
}

/// A half-open byte range `[start, end)`; `end = None` means unbounded above.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_deref().is_none_or(|end| key < end)
    }

    /// The point range containing exactly `key`.
    pub fn point(key: &[u8]) -> Self {
        KeyRange { start: key.to_vec(), end: Some(crate::keys::immediate_successor(key)) }
    }

    pub fn is_empty(&self) -> bool {
        self.end.as_deref().is_some_and(|end| end <= self.start.as_slice())
    }
}

/// The ranges read by one query execution, grouped by index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadSet {
    ranges: BTreeMap<IndexId, Vec<KeyRange>>,
    /// The execution read the time (`ctx.now()`, or a storage URL that expires): its result depends on more than the
    /// database, so it is never kept in the query cache (`sync::subscriptions`, Query cache).
    clock: bool,
}

impl ReadSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// The keys in `range` were read, and nothing else of their documents: only an entry that enters or leaves the
    /// range changes the result. (A `by_id` point is read this way too: any write of the document writes it.)
    pub fn record(&mut self, index_id: IndexId, range: KeyRange) {
        if range.is_empty() {
            return;
        }
        self.ranges.entry(index_id).or_default().push(range);
    }

    /// The documents in `range` of an ordinary index were read: any write to one of them changes the result too.
    pub fn record_documents(&mut self, index_id: IndexId, range: KeyRange) {
        debug_assert!(index_id < SAME_KEY, "only ordinary indexes have writes that keep the key");
        self.record(index_id | SAME_KEY, range.clone());
        self.record(index_id, range);
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn record_clock(&mut self) {
        self.clock = true;
    }

    /// Did the execution read the time?
    pub fn reads_clock(&self) -> bool {
        self.clock
    }

    /// Every recorded range; those of documents twice, also under the index's id with [`SAME_KEY`].
    pub fn ranges(&self) -> impl Iterator<Item = (IndexId, &KeyRange)> {
        self.ranges.iter().flat_map(|(id, rs)| rs.iter().map(move |r| (*id, r)))
    }

    /// Does writing `key` in index `index_id` intersect this read set?
    pub fn contains(&self, index_id: IndexId, key: &[u8]) -> bool {
        self.ranges.get(&index_id).is_some_and(|rs| rs.iter().any(|r| r.contains(key)))
    }

    /// Does `commit` invalidate this read set?
    pub fn overlaps(&self, commit: &CommitEntry) -> bool {
        // Linear scan over this one read set. The subscription manager finds the affected queries among all of them
        // with an interval index instead (`sync::interval`), which is tested against this.
        commit.writes.iter().any(|(index_id, key)| self.contains(*index_id, key))
    }

    pub fn merge(&mut self, other: ReadSet) {
        self.clock |= other.clock;
        for (id, rs) in other.ranges {
            self.ranges.entry(id).or_default().extend(rs);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn overlaps(read: &ReadSet, index_id: IndexId, key: &[u8]) -> bool {
        read.overlaps(&CommitEntry { ts: 1, writes: vec![(index_id, key.to_vec())] })
    }

    #[test]
    fn a_write_that_keeps_the_key_invalidates_only_reads_of_the_document() {
        let range = || KeyRange { start: b"b".to_vec(), end: Some(b"d".to_vec()) };
        let (mut keys, mut documents) = (ReadSet::new(), ReadSet::new());
        keys.record(7, range());
        documents.record_documents(7, range());
        // Added or removed (or moved: both).
        assert!(overlaps(&keys, 7, b"c") && overlaps(&documents, 7, b"c"));
        assert!(!overlaps(&keys, 7 | SAME_KEY, b"c") && overlaps(&documents, 7 | SAME_KEY, b"c"));
        for (index_id, key) in [(7, b"a"), (7 | SAME_KEY, b"d"), (8, b"c"), (8 | SAME_KEY, b"c")] {
            assert!(!overlaps(&keys, index_id, key) && !overlaps(&documents, index_id, key));
        }
        // Read both ways.
        keys.merge(documents);
        assert!(overlaps(&keys, 7 | SAME_KEY, b"c"));
    }

    #[test]
    fn marked_ids_name_their_index() {
        use crate::db::aggregate::AGGREGATE_ID_BASE;
        use crate::db::search::SPECIAL_INDEX_BASE;
        assert_eq!((index_of(7), index_of(7 | SAME_KEY)), (7, 7));
        for id in [SPECIAL_INDEX_BASE + 1, AGGREGATE_ID_BASE + 1] {
            assert_eq!(index_of(id), id);
        }
    }
}
