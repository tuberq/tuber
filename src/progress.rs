//! How far a start has got, for `GET /status` (`crate::server::Status`).

use std::sync::{Arc, Mutex};

/// What a start is doing, e.g. `reading WAL 42%`; empty until it says. Clones
/// share it: the start writes it and the HTTP server reads it.
#[derive(Clone, Default)]
pub struct Progress(Arc<Mutex<String>>);

impl Progress {
    pub fn set(&self, doing: impl Into<String>) {
        *self.0.lock().unwrap() = doing.into();
    }

    /// `doing`, with how much of it is done.
    pub fn set_fraction(&self, doing: &str, done: u64, total: u64) {
        self.set(format!("{doing} {}%", percent(done, total)));
    }

    pub fn get(&self) -> String {
        self.0.lock().unwrap().clone()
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
        assert_eq!(reader.get(), "");
        progress.set_fraction("reading WAL", 1, 3);
        assert_eq!(reader.get(), "reading WAL 33%");
    }

    #[test]
    fn percent_of_nothing_is_all_of_it() {
        assert_eq!(percent(0, 0), 100);
        assert_eq!(percent(5, 4), 100);
        assert_eq!(percent(0, 4), 0);
    }
}
