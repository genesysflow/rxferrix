//! A hash map keyed by the ids the manager hands out.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// A `HashMap` keyed by a [`super::ConnId`] or [`super::SharedId`]. Both are counters of this process, which no client
/// chooses, so they need none of the default hasher's protection against crafted keys. The manager's one task looks
/// them up for every subscription of every query that runs.
pub(super) type IdMap<V> = HashMap<u64, V, BuildHasherDefault<IdHasher>>;

/// One multiplication (by 2^64 / the golden ratio, rounded to odd), then a rotation: the map takes a key's bucket from
/// the low bits of its hash, and the product's high bits are the well mixed ones.
#[derive(Default)]
pub(super) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn write_u64(&mut self, id: u64) {
        self.0 = (self.0 ^ id).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }

    /// Not used by `u64` keys; correct for any other all the same.
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b));
        }
    }

    fn finish(&self) -> u64 {
        self.0.rotate_left(26)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::hash::{BuildHasher, BuildHasherDefault};

    use super::*;

    /// Ids spread over the buckets of a table, and over the 7 top bits it compares first: consecutive ones (what
    /// counters give) better than random hashes would (about 650 of 1024 buckets), and those left at regular gaps,
    /// when the ids between them are gone, without piling up.
    #[test]
    fn ids_spread_over_buckets() {
        let hash = |id: u64| BuildHasherDefault::<IdHasher>::default().hash_one(id);
        for step in [1, 2, 64, 1024, 1 << 20, 1 << 32] {
            let hashes: Vec<u64> = (0..1024).map(|i| hash(i * step)).collect();
            let buckets: HashSet<u64> = hashes.iter().map(|h| h % 1024).collect();
            let enough = if step == 1 { 650 } else { 400 };
            assert!(buckets.len() > enough, "step {step}: 1024 ids in {} of 1024 buckets", buckets.len());
            let tags: HashSet<u64> = hashes.iter().map(|h| h >> 57).collect();
            assert!(tags.len() > 32, "step {step}: {} of 128 tags", tags.len());
        }
    }
}
