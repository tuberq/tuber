//! Maps keyed by ids tuber hands out itself: a job's, a connection's, a
//! TOAST body's. `HashMap`'s default hasher is SipHash, made to stand up to
//! keys a client picks to collide. No client picks these, so [`IdMap`]
//! hashes them with a few multiplies and shifts. Anything a client names,
//! a tube, an `idp:` key or a session, stays on the default.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// A map keyed by an id tuber assigns. Make one with `IdMap::default()`.
pub type IdMap<K, V> = HashMap<K, V, BuildHasherDefault<IdHasher>>;

/// The hasher of [`IdMap`].
#[derive(Default, Clone, Copy)]
pub struct IdHasher(u64);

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::BuildHasher;

    // Ids must spread over the buckets as random ones would: in order, from
    // anywhere, and every 4th or 1,024th, as a tube's are when jobs go round
    // several tubes. χ² over the buckets, divided by their number, is about
    // 1 for random keys; a hash that clusters them scores far more, and one
    // that only counts them off, as a plain multiply does ids in order, ~0.
    #[test]
    fn ids_spread_like_random_ones() {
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

    // A newtype id like `BodyId` hashes as the id inside it.
    #[test]
    fn a_body_id_hashes_as_its_number() {
        let build = BuildHasherDefault::<IdHasher>::default();
        assert_eq!(build.hash_one(crate::job::BodyId(42)), build.hash_one(42u64));
    }
}
