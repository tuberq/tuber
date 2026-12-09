//! `con:` keys: what each key has running and the limits its jobs declare,
//! held in one entry per key so a reserve asks one table whether a key is
//! blocked.

use std::collections::{BTreeMap, HashMap};

use crate::job::Job;

/// One `con:` key's state.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ConKey {
    /// Reservations held by the key's jobs.
    pub running: u32,
    /// The limits declared by the key's ready and reserved jobs, as limit →
    /// jobs declaring it. The key's limit is the smallest, so a job asking for
    /// one at a time never runs beside another, whichever was reserved first.
    pub declared: BTreeMap<u32, u32>,
}

impl ConKey {
    /// Whether the entry holds nothing, so it can go.
    fn is_idle(&self) -> bool {
        self.running == 0 && self.declared.is_empty()
    }

    /// The limit in force for a job declaring `own`: the strictest declared
    /// by the key's ready and reserved jobs and `own`. A ready job's own limit
    /// is already among them; a buried or delayed one (`reserve-job`) isn't
    /// counted yet, so it's taken too.
    fn limit_for(&self, own: u32) -> u32 {
        self.declared
            .keys()
            .next()
            .map_or(own, |&strictest| strictest.min(own))
    }
}

/// Every `con:` key with something running or declared, by key.
#[derive(Debug, Default)]
pub struct ConKeys {
    keys: HashMap<String, ConKey>,
    /// Keys with `running > 0`: `current-concurrency-keys` in `stats`.
    running_keys: usize,
}

impl ConKeys {
    pub fn get(&self, key: &str) -> Option<&ConKey> {
        self.keys.get(key)
    }

    /// Entries in the table.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Room in the table, for the shrink tests.
    pub fn capacity(&self) -> usize {
        self.keys.capacity()
    }

    /// Keys with a reservation held.
    pub fn running_keys(&self) -> usize {
        self.running_keys
    }

    /// Every entry, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &ConKey)> {
        self.keys.iter()
    }

    /// Give back the room a burst left behind ([`crate::shrink`]).
    pub fn shrink_if_sparse(&mut self) {
        crate::shrink::shrink_if_sparse(&mut self.keys);
    }

    /// Whether a job with `key`, declaring `own`, has to wait: the key has as
    /// many reservations as its limit allows. The answer depends only on the
    /// key for a ready job, never on the job: `ReadyQueue` relies on that to
    /// pass over all of a blocked key's jobs at once.
    pub fn blocked(&self, key: &str, own: u32) -> bool {
        // With no entry nothing is running, and every limit is at least 1.
        self.keys
            .get(key)
            .is_some_and(|k| k.running >= k.limit_for(own))
    }

    /// Count `job`'s declared limit toward its key (`add`), or stop counting
    /// it.
    pub fn count_declared(&mut self, job: &Job, add: bool) {
        let Some((key, limit)) = job.concurrency_key() else {
            return;
        };
        if add {
            // Look the key up before cloning it: it's usually there already.
            if let Some(k) = self.keys.get_mut(key.as_str()) {
                *k.declared.entry(*limit).or_insert(0) += 1;
            } else {
                let declared = BTreeMap::from([(*limit, 1)]);
                self.keys.insert(
                    key.clone(),
                    ConKey {
                        declared,
                        ..ConKey::default()
                    },
                );
            }
        } else if let Some(k) = self.keys.get_mut(key.as_str()) {
            if let Some(n) = k.declared.get_mut(limit) {
                *n -= 1;
                if *n == 0 {
                    k.declared.remove(limit);
                }
            }
            self.remove_if_idle(key);
        }
    }

    /// A job with `key` was reserved.
    pub fn acquire(&mut self, key: &str) {
        if let Some(k) = self.keys.get_mut(key) {
            k.running += 1;
            if k.running == 1 {
                self.running_keys += 1;
            }
        } else {
            self.keys.insert(
                key.to_owned(),
                ConKey {
                    running: 1,
                    ..ConKey::default()
                },
            );
            self.running_keys += 1;
        }
    }

    /// A reservation of a job with `key` ended.
    pub fn release(&mut self, key: &str) {
        let Some(k) = self.keys.get_mut(key) else {
            return;
        };
        if k.running == 0 {
            return;
        }
        k.running -= 1;
        if k.running == 0 {
            self.running_keys -= 1;
            self.remove_if_idle(key);
        }
    }

    fn remove_if_idle(&mut self, key: &str) {
        if self.keys.get(key).is_some_and(ConKey::is_idle) {
            self.keys.remove(key);
        }
    }
}
