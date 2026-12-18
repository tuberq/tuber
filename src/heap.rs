use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// Hashes the ids in [`IndexHeap`]'s `positions`. They're job ids, which
/// tuber hands out itself, so no client can pick ones that collide, and the
/// SipHash of `HashMap`'s default, made to stand up to that, buys nothing.
/// It cost the most of anything in taking a job from a long queue, which
/// writes the position of each entry it moves.
#[derive(Default, Clone, Copy)]
struct IdHasher(u64);

impl Hasher for IdHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b));
        }
    }

    /// SplitMix64's finalizer, so every bit of the id reaches both the low
    /// bits, which pick the bucket, and the high ones, which `HashMap` keeps
    /// as each entry's tag. Ids in order spread as random ones would, and so
    /// do every 4th or every 1,024th, as a tube's are when jobs go round
    /// several. A multiply alone puts those in a few buckets.
    fn write_u64(&mut self, n: u64) {
        let mut z = n ^ self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = z ^ (z >> 31);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// A min-heap that supports O(log n) insert, pop-min, and remove-by-id.
///
/// Each entry is a `(key, id)` pair. The heap orders by key (smallest first),
/// and the `positions` map allows O(1) lookup of an entry's index by its id,
/// enabling O(log n) removal of arbitrary elements.
///
/// This replaces the C beanstalkd `Heap` struct which uses `setpos` callbacks
/// to track element positions.
#[derive(Debug)]
pub struct IndexHeap<K: Ord + Copy> {
    data: Vec<(K, u64)>,
    positions: HashMap<u64, usize, BuildHasherDefault<IdHasher>>,
}

impl<K: Ord + Copy> IndexHeap<K> {
    pub fn new() -> Self {
        IndexHeap {
            data: Vec::new(),
            positions: HashMap::default(),
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Give back the room a burst left behind ([`crate::shrink`]).
    pub fn shrink_if_sparse(&mut self) {
        crate::shrink::shrink_if_sparse(&mut self.data);
        crate::shrink::shrink_if_sparse(&mut self.positions);
    }

    /// Entries the heap has room for without growing.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.data.capacity().max(self.positions.capacity())
    }

    /// Returns the (key, id) of the minimum element without removing it.
    pub fn peek(&self) -> Option<&(K, u64)> {
        self.data.first()
    }

    /// Returns true if the heap contains an entry with the given id.
    pub fn contains(&self, id: u64) -> bool {
        self.positions.contains_key(&id)
    }

    /// Inserts a (key, id) pair. Returns false if the id already exists.
    pub fn insert(&mut self, key: K, id: u64) -> bool {
        if self.positions.contains_key(&id) {
            return false;
        }
        self.data.push((key, id));
        self.sift_down(self.data.len() - 1);
        true
    }

    /// Removes and returns the minimum element.
    pub fn pop(&mut self) -> Option<(K, u64)> {
        if self.data.is_empty() {
            return None;
        }
        Some(self.remove_at(0))
    }

    /// Removes the entry with the given id. Returns the (key, id) if found.
    pub fn remove_by_id(&mut self, id: u64) -> Option<(K, u64)> {
        let idx = *self.positions.get(&id)?;
        Some(self.remove_at(idx))
    }

    /// Returns all IDs currently in the heap.
    pub fn ids(&self) -> Vec<u64> {
        self.data.iter().map(|&(_, id)| id).collect()
    }

    /// Returns a reference to the underlying data for scanning.
    /// Note: data is heap-ordered, not fully sorted.
    pub fn entries(&self) -> &[(K, u64)] {
        &self.data
    }

    /// Removes all entries from the heap.
    pub fn clear(&mut self) {
        self.data.clear();
        self.positions.clear();
    }

    fn remove_at(&mut self, idx: usize) -> (K, u64) {
        let removed = self.data.swap_remove(idx);
        self.positions.remove(&removed.1);
        // The last entry has taken its place, and goes one way or the other.
        if idx < self.data.len() {
            if idx > 0 && self.data[idx] < self.data[(idx - 1) / 2] {
                self.sift_down(idx);
            } else {
                self.sift_up(idx);
            }
        }
        removed
    }

    /// Sift element at `k` towards the root. It's held aside while each
    /// parent larger than it moves down into the hole, so an entry that
    /// moves has its position written once, not at both ends of a swap.
    fn sift_down(&mut self, mut k: usize) {
        let entry = self.data[k];
        while k > 0 {
            let parent = (k - 1) / 2;
            if self.data[parent] <= entry {
                break;
            }
            self.place(k, self.data[parent]);
            k = parent;
        }
        self.place(k, entry);
    }

    /// Sift element at `k` towards the leaves, the smaller child moving up
    /// into the hole each time, as in `sift_down`.
    fn sift_up(&mut self, mut k: usize) {
        let entry = self.data[k];
        let len = self.data.len();
        loop {
            let left = k * 2 + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let child = if right < len && self.data[right] < self.data[left] {
                right
            } else {
                left
            };
            if self.data[child] >= entry {
                break;
            }
            self.place(k, self.data[child]);
            k = child;
        }
        self.place(k, entry);
    }

    /// Puts `entry` at `k` and records that it's there.
    fn place(&mut self, k: usize, entry: (K, u64)) {
        self.data[k] = entry;
        self.positions.insert(entry.1, k);
    }
}

impl<K: Ord + Copy> Default for IndexHeap<K> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ids must spread over the buckets as random ones would: in order, from
    // anywhere, and every 4th or 1,024th, as a tube's are when jobs go round
    // several tubes. χ² over the buckets, divided by their number, is about
    // 1 for random keys; a hash that clusters them scores far more, and one
    // that only counts them off, as a plain multiply does ids in order, ~0.
    #[test]
    fn test_id_hasher_spreads_ids_like_random_ones() {
        use std::hash::BuildHasher;
        let build = BuildHasherDefault::<IdHasher>::default();
        let chi = |counts: &[u32]| {
            let mean = 65_536.0 / counts.len() as f64;
            let sum: f64 = counts.iter().map(|&n| (f64::from(n) - mean).powi(2) / mean).sum();
            sum / counts.len() as f64
        };
        for (start, stride) in [(1, 1), (1_000_000, 1), (3, 4), (7, 1024), (7, 4096)] {
            let mut buckets = [0u32; 1024];
            let mut tags = [0u32; 128];
            for i in 0..65_536u64 {
                let h = build.hash_one(start + i * stride);
                buckets[(h & 1023) as usize] += 1;
                tags[(h >> 57) as usize] += 1;
            }
            let (b, t) = (chi(&buckets), chi(&tags));
            assert!((0.85..1.15).contains(&b), "ids from {start} by {stride}: buckets {b}");
            assert!(t < 1.5, "ids from {start} by {stride}: tags {t}");
        }
    }

    // A position a sift leaves stale makes remove_by_id take out the wrong
    // entry, so check every one after each of a run of random operations.
    #[test]
    fn test_heap_positions_follow_every_move() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();
        let mut live = std::collections::BTreeSet::new();
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for id in 0..3000u64 {
            match next() % 4 {
                0 | 1 => {
                    let key = ((next() % 50) as u32, id);
                    assert!(h.insert(key, id));
                    live.insert((key, id));
                }
                2 => assert_eq!(h.pop(), live.pop_first()),
                _ if !live.is_empty() => {
                    let n = next() as usize % live.len();
                    let (key, victim) = *live.iter().nth(n).unwrap();
                    assert_eq!(h.remove_by_id(victim), Some((key, victim)));
                    live.remove(&(key, victim));
                }
                _ => assert_eq!(h.remove_by_id(u64::MAX), None),
            }
            assert_eq!(h.positions.len(), h.data.len());
            for (i, &(_, id)) in h.data.iter().enumerate() {
                assert_eq!(h.positions[&id], i);
            }
        }
        assert_eq!(h.len(), live.len());
    }

    // Mirrors cttest_heap_insert_one
    #[test]
    fn test_heap_insert_one() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();
        h.insert((1, 1), 1);
        assert_eq!(h.len(), 1);
        assert!(h.contains(1));

        let removed = h.pop();
        assert_eq!(removed, Some(((1, 1), 1)));
        assert!(h.is_empty());
    }

    // Mirrors cttest_heap_insert_and_remove_one
    #[test]
    fn test_heap_insert_and_remove_one() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();
        assert!(h.insert((1, 1), 1));

        let got = h.pop();
        assert_eq!(got, Some(((1, 1), 1)));
        assert!(h.is_empty());
    }

    // Mirrors cttest_heap_priority
    #[test]
    fn test_heap_priority() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();

        // Insert priorities 2, 3, 1 (with ids 1, 2, 3)
        h.insert((2, 1), 1);
        h.insert((3, 2), 2);
        h.insert((1, 3), 3);

        // Should come out in priority order: 1, 2, 3
        let j = h.pop().unwrap();
        assert_eq!(j.0.0, 1); // priority 1

        let j = h.pop().unwrap();
        assert_eq!(j.0.0, 2); // priority 2

        let j = h.pop().unwrap();
        assert_eq!(j.0.0, 3); // priority 3

        assert!(h.is_empty());
    }

    // Mirrors cttest_heap_fifo_property
    // Same priority -> ordered by id (second element of the key tuple)
    #[test]
    fn test_heap_fifo_property() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();

        h.insert((3, 1), 1); // id 1
        h.insert((3, 2), 2); // id 2
        h.insert((3, 3), 3); // id 3

        let j = h.pop().unwrap();
        assert_eq!(j.1, 1, "id 1 should come out first");

        let j = h.pop().unwrap();
        assert_eq!(j.1, 2, "id 2 should come out second");

        let j = h.pop().unwrap();
        assert_eq!(j.1, 3, "id 3 should come out third");
    }

    // Mirrors cttest_heap_many_jobs
    #[test]
    fn test_heap_many_jobs() {
        let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();
        let n = 20;

        for i in 0..n {
            let pri = 1 + ((i * 7 + 13) % 8192); // deterministic "random"
            h.insert((pri as u32, i), i);
        }

        assert_eq!(h.len(), n as usize);

        let mut last_pri = 0u32;
        for _ in 0..n {
            let (key, _id) = h.pop().unwrap();
            assert!(
                key.0 >= last_pri,
                "should come out in order: got {} after {}",
                key.0,
                last_pri
            );
            last_pri = key.0;
        }
        assert!(h.is_empty());
    }

    // Mirrors cttest_heap_remove_k
    #[test]
    fn test_heap_remove_by_id() {
        for round in 0..50u64 {
            let mut h: IndexHeap<(u32, u64)> = IndexHeap::new();
            let n = 50u64;

            for i in 0..n {
                let pri = 1 + ((i.wrapping_mul(7).wrapping_add(13 + round)) % 8192);
                h.insert((pri as u32, i), i);
            }

            // Remove one from the middle (id = 25)
            let removed = h.remove_by_id(25);
            assert!(removed.is_some(), "mid element should exist");

            // Remaining elements should still come out in order
            let mut last_pri = 0u32;
            for _ in 1..n {
                let (key, _id) = h.pop().unwrap();
                assert!(
                    key.0 >= last_pri,
                    "should come out in order after mid removal"
                );
                last_pri = key.0;
            }
            assert!(h.is_empty());
        }
    }
}
