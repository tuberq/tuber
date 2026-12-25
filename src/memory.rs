//! What jobs and their tags take in memory, charged against
//! `--max-jobs-size` ([#111](https://github.com/tuberq/tuber/issues/111)).
//!
//! Each cost is worked out from the types it's for, so it follows them as they
//! change, at the worst a collection gets while it grows: a table that has just
//! doubled is under half full. So a server takes no more than it's charged, and
//! up to a quarter less. `tests/memory.rs` holds that to what jemalloc says.
//!
//! What a job costs whatever else is queued is a function of the job alone
//! ([`job_cost`]), kept as a running sum. What a `con:` key, a `rate:` key or a
//! group costs is shared by its jobs, so it's counted once, from the number
//! held: [`crate::con::ConKeys::memory`], [`crate::rate::RateKeys::memory`] and
//! `ServerState::keys_memory`.
//!
//! Not charged: connections, replies being written, a tube's own size (some
//! 2.6 KB), and room a drained queue hasn't given back yet
//! ([`crate::shrink`]). In a container with a memory limit,
//! `server/backstop.rs` covers those.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;
use std::time::SystemTime;

use crate::job::{BodyRef, Job, JobExt, TINY_INLINE_BYTES, should_externalize};
use crate::tube::{Cooldown, ReadyKey};

/// What jemalloc gives an allocation of `size` bytes: the next of its size
/// classes, 16 bytes apart up to 128 and then four to each doubling.
pub const fn alloc(size: usize) -> u64 {
    let class = if size == 0 {
        0
    } else if size <= 8 {
        8
    } else if size <= 128 {
        size.next_multiple_of(16)
    } else {
        size.next_multiple_of(size.next_power_of_two() / 8)
    };
    class as u64
}

/// An entry of `size` bytes in a hash table that has just grown. A table is
/// one allocation of a power of two of buckets, each an entry and a control
/// byte, and doubles when seven-eighths full. The allocator's rounding is a
/// share of the whole, the same for any large table: 65-byte buckets take 80.
pub const fn in_table(size: usize) -> u64 {
    let bucket = alloc((size + 1) * 1024).div_ceil(1024);
    (bucket * 16).div_ceil(7)
}

/// An entry of `size` bytes in a vector that has just grown.
pub const fn in_vec(size: usize) -> u64 {
    2 * size as u64
}

/// An entry of `size` bytes in a B-tree filled in order, as job ids and times
/// are. Its nodes have room for 11 and are left with 6 or, in the ones
/// above, 5: one node above for every six below, with 12 pointers more.
pub const fn in_btree(size: usize) -> u64 {
    let leaf = alloc(11 * size + 16);
    let above = alloc(11 * size + 16 + 12 * size_of::<usize>());
    (leaf + above.div_ceil(5)).div_ceil(6)
}

/// A job with no tags, less its body: itself, its place in the job table, and
/// in its tube's queue, a heap with a table of where each job is in it. No
/// state takes more: a reserved or buried job isn't in a queue.
pub const JOB: u64 = alloc(size_of::<Job>()) + in_table(16) + QUEUED;

const QUEUED: u64 = in_vec(size_of::<(ReadyKey, u64)>()) + in_table(16);

/// What a job with a `con:` or `rate:` key takes in its tube's queue, over
/// one without.
const QUEUED_BY_KEY: u64 = crate::tube::KEYED - QUEUED;

/// An `idp:` key's cooldown, less the key: its places in the tube's table and
/// in the server's, by when it ends.
const COOLDOWN: u64 = in_table(size_of::<(Arc<str>, Cooldown)>())
    + in_btree(size_of::<(SystemTime, Arc<str>, Arc<str>)>());

/// A string of `len` bytes behind an `Arc`, with its two counts.
pub const fn shared_str(len: usize) -> u64 {
    alloc(2 * size_of::<usize>() + len)
}

/// What a body the job keeps in memory takes: nothing if it's small enough to
/// be in the job itself. It's read with the `\r\n` after it.
fn body_in_ram(len: usize) -> u64 {
    if len <= TINY_INLINE_BYTES {
        0
    } else {
        alloc(len + 2)
    }
}

/// What a body put now will take, TOAST having it (`toast`) if it's large.
pub fn body_to_store(len: usize, toast: bool) -> u64 {
    if should_externalize(len, toast) {
        crate::body_store::IN_INDEX
    } else {
        body_in_ram(len)
    }
}

/// What a job's body takes.
pub fn body(body: &BodyRef) -> u64 {
    match body {
        BodyRef::External(..) => crate::body_store::IN_INDEX,
        inline => body_in_ram(inline.len()),
    }
}

/// What a job takes whatever else is queued, its body taking `body`.
pub fn job_cost(body: u64, ext: Option<&JobExt>) -> u64 {
    JOB + body + ext.map_or(0, tags)
}

/// What a job's tags take, but for the entries of its `con:` and `rate:` keys
/// and groups, which other jobs may share.
fn tags(ext: &JobExt) -> u64 {
    let mut cost = alloc(size_of::<JobExt>());
    if let Some((key, _)) = &ext.idempotency_key {
        // The job's copy and the tube's (`Tube::idempotency_keys`).
        cost += 2 * alloc(key.len()) + in_table(size_of::<(String, u64)>());
    }
    if let Some(group) = &ext.group {
        cost += group_name(group);
    }
    cost += joined(ext.joined_groups());
    if let Some(after) = &ext.after_group {
        // And the job's id in `GroupState::waiting_jobs`, and in the
        // `GroupWaits` of a job with a group of its own.
        cost += group_name(after) + 2 * in_vec(size_of::<u64>());
    }
    if ext.concurrency_key.is_some() || ext.rate_key.is_some() {
        cost += QUEUED_BY_KEY;
    }
    if let Some((key, _)) = &ext.concurrency_key {
        cost += alloc(key.len());
    }
    if let Some(key) = &ext.rate_key {
        cost += alloc(key.len());
    }
    cost
}

/// A group's name: the job's copy, and the group table's. The table has one
/// for all the group's jobs, but keeping count of names would cost more than
/// charging each job for one.
fn group_name(name: &str) -> u64 {
    2 * alloc(name.len())
}

/// The groups a job was added to after its first ([`crate::job::JoinedGroups`]):
/// their names, and the box and vector that hold them.
fn joined<'a>(groups: impl Iterator<Item = &'a str>) -> u64 {
    let (count, names) = groups.fold((0, 0), |(n, sum), g| (n + 1, sum + group_name(g)));
    match count {
        0 => 0,
        n => names + JOINED + in_vec(size_of::<Box<str>>()) * n,
    }
}

/// The box of [`crate::job::JoinedGroups`], and a vector's first allocation
/// for four names, over what [`in_vec`] has for one.
const JOINED: u64 = alloc(size_of::<Vec<Box<str>>>()) + 2 * size_of::<Box<str>>() as u64;

/// The most that adding a job to `group` can take, before the group's entry.
pub fn joining(group: &str) -> u64 {
    JOINED + in_vec(size_of::<Box<str>>()) + group_name(group)
}

/// What an `idp:` key's cooldown takes.
pub fn cooldown(key: &str) -> u64 {
    COOLDOWN + shared_str(key.len())
}

/// One of a group's `aft:` waits on another, kept both ways round for the
/// cycle check (`ServerState::add_group_wait`): each side's entry can be the
/// only one in a table of its own, the smallest of which has four buckets.
pub const fn group_wait(waits: usize) -> u64 {
    alloc(4 * (size_of::<String>() + waits + 1) + 16)
        + alloc(4 * size_of::<u64>())
        + in_table(size_of::<(String, HashMap<String, ()>)>())
        + alloc(4 * (size_of::<String>() + 1) + 16)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::HeldUntil;
    use std::alloc::{GlobalAlloc, Layout};

    #[test]
    fn alloc_is_what_jemalloc_gives() {
        let sizes = (1..5000).chain([65_536, 65_538, 1 << 20, (1 << 20) + 2, 3_000_000]);
        for size in sizes {
            let layout = Layout::from_size_align(size, 8).unwrap();
            let given = unsafe {
                let p = tikv_jemallocator::Jemalloc.alloc(layout);
                assert!(!p.is_null());
                let given = tikv_jemallocator::usable_size(p);
                tikv_jemallocator::Jemalloc.dealloc(p, layout);
                given
            };
            assert_eq!(alloc(size), given as u64, "{size} bytes");
        }
    }

    #[test]
    fn a_table_that_has_just_grown_is_what_in_table_says() {
        let mut table: HashMap<u64, u64> = HashMap::new();
        while table.len() < 1 << 16 {
            let was = table.capacity();
            table.insert(table.len() as u64, 0);
            if table.capacity() > was && table.len() > 1000 {
                let buckets = (table.capacity() * 8 / 7).next_power_of_two();
                let each = alloc(buckets * 17 + 16) as f64 / table.len() as f64;
                assert!(each <= in_table(16) as f64, "{each} at {}", table.len());
            }
        }
    }

    /// The figures in the README's "Sizing `--max-jobs-size`", which rounds
    /// them. A change to a type can move them: update it too.
    #[test]
    fn the_costs_the_readme_gives() {
        let ext = |idp: bool, con: bool, rate: bool| JobExt {
            idempotency_key: idp.then(|| ("book-10000000".into(), HeldUntil::Deleted(0))),
            concurrency_key: con.then(|| ("work-10000000".into(), 1)),
            rate_key: rate.then(|| "goodreads".into()),
            ..JobExt::default()
        };
        let own_key = crate::con::key_memory("work-10000000");
        assert_eq!(JOB, 396);
        assert_eq!(job_cost(0, Some(&ext(true, false, false))), 648);
        assert_eq!(job_cost(0, Some(&ext(true, true, true))), 861);
        assert_eq!(job_cost(0, Some(&ext(true, true, false))) + own_key, 1391);
        assert_eq!(cooldown("book-10000000"), 343);
    }
}
