//! How far a start has got, for `GET /status` (`crate::server::Status`).

use std::sync::{Arc, Mutex};

/// What a start is doing; nothing until it says. Clones share it: the start
/// writes it and the HTTP server reads it.
#[derive(Clone, Default)]
pub struct Progress(Arc<Mutex<Option<Step>>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    /// E.g. `reading WAL`. Goes into JSON as it is.
    pub name: &'static str,
    /// How much of it is done, if that's known.
    pub percent: Option<u64>,
}

impl Progress {
    pub fn set(&self, name: &'static str) {
        self.store(name, None);
    }

    pub fn set_fraction(&self, name: &'static str, done: u64, total: u64) {
        self.store(name, Some(percent(done, total)));
    }

    fn store(&self, name: &'static str, percent: Option<u64>) {
        *self.0.lock().unwrap() = Some(Step { name, percent });
    }

    /// Nothing again, for another start in the same process.
    pub fn clear(&self) {
        *self.0.lock().unwrap() = None;
    }

    pub fn get(&self) -> Option<Step> {
        *self.0.lock().unwrap()
    }
}

/// `done` of `total` as a whole percentage, at most 100: a segment can be
/// appended to after the total was taken.
pub fn percent(done: u64, total: u64) -> u64 {
    if total == 0 {
        return 100;
    }
    (done as f64 / total as f64 * 100.0).min(100.0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clones_share_what_was_set() {
        let progress = Progress::default();
        let reader = progress.clone();
        assert_eq!(reader.get(), None);
        progress.set_fraction("reading WAL", 1, 3);
        let step = Step {
            name: "reading WAL",
            percent: Some(33),
        };
        assert_eq!(reader.get(), Some(step));
    }

    #[test]
    fn percent_of_nothing_is_all_of_it() {
        assert_eq!(percent(0, 0), 100);
        assert_eq!(percent(5, 4), 100);
        assert_eq!(percent(0, 4), 0);
    }
}
