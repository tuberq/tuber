//! Sessions (#53): a worker that sent `session <id>` keeps its reservations
//! when its connection drops, or tuber restarts, until their TTR runs out. The
//! next connection to send the same ID gets them.
//!
//! A reservation always belongs to a connection (`Job::reserver_id`,
//! `ConnState::reserved_jobs`). When one in a session closes with jobs in hand,
//! what's left of it ([`ConnState::detached`]) stays in `conns` under the same
//! id and holds them, so everything that takes a job off its holder, or expires
//! it, works as it does for a connection.

use super::*;
use crate::session::SessionId;

/// The least time a job kept over a restart waits for its worker, which has to
/// notice that tuber is back, and couldn't touch the job while it was down.
const MIN_RECLAIM: Duration = Duration::from_secs(30);

/// The first id for what holds a replayed session's jobs. It stands for a
/// connection to the last server, so it mustn't be one this server gives out.
const FIRST_RESTORED_HOLDER: u64 = 1 << 63;

impl ServerState {
    /// `session <id>`: start a session, or take over its jobs if tuber knows
    /// it, from another connection if one still has it: that one may be dead
    /// without tuber having noticed.
    pub(super) fn cmd_session(&mut self, conn_id: u64, id: SessionId) -> Response {
        match self.conns.get(&conn_id) {
            Some(conn) if !conn.is_worker() && conn.session.is_none() => {}
            _ => return Response::BadFormat,
        }
        let Some(holder) = self.sessions.get(&id).copied() else {
            let session = Arc::new(id);
            self.sessions.insert(Arc::clone(&session), conn_id);
            if let Some(conn) = self.conns.get_mut(&conn_id) {
                conn.session = Some(session);
            }
            return Response::Session { resumed: false };
        };

        let (mut session, mut jobs, mut min_deadline) = (None, Vec::new(), None);
        if let Some(old) = self.conns.get_mut(&holder) {
            session = old.session.take();
            jobs = std::mem::take(&mut old.reserved_jobs);
            min_deadline = old.min_deadline.take();
            if old.detached {
                self.conns.remove(&holder);
            } else {
                old.session_taken = true;
                tracing::warn!(
                    old_conn = holder,
                    new_conn = conn_id,
                    jobs = jobs.len(),
                    "a connection took over another's session; \
                     the old one closes when it next sends a command"
                );
                self.answer_waiter(holder, || Response::SessionTaken);
            }
        }
        for job_id in &jobs {
            if let Some(job) = self.jobs.get_mut(job_id) {
                job.reserver_id = Some(conn_id);
            }
        }
        let session = session.unwrap_or_else(|| Arc::new(id));
        self.sessions.insert(Arc::clone(&session), conn_id);
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.session = Some(session);
            conn.reserved_jobs = jobs;
            conn.min_deadline = min_deadline;
        }
        Response::Session { resumed: true }
    }

    /// End `conn_id`'s session, if it's in one. Its jobs are then the
    /// connection's alone, and go back when it closes.
    pub(super) fn end_session(&mut self, conn_id: u64) {
        if let Some(conn) = self.conns.get_mut(&conn_id)
            && let Some(session) = conn.session.take()
        {
            self.sessions.remove(&*session);
        }
    }

    /// Keep what a closed connection in a session holds, for the next one to
    /// resume it. With nothing held there's nothing to resume, and the session
    /// is forgotten. Returns the connection if its jobs aren't kept.
    pub(super) fn detach_session(&mut self, conn: ConnState) -> Option<ConnState> {
        let Some(session) = &conn.session else {
            return Some(conn);
        };
        if conn.reserved_jobs.is_empty() {
            self.sessions.remove(&**session);
            return Some(conn);
        }
        let held = ConnState::detached(
            conn.id,
            Arc::clone(session),
            conn.reserved_jobs,
            conn.min_deadline,
        );
        self.conns.insert(conn.id, held);
        None
    }

    /// Forget a session that has neither a connection nor a job left.
    pub(super) fn forget_if_spent(&mut self, holder: u64) {
        if let Some(conn) = self.conns.get(&holder)
            && conn.detached
            && conn.reserved_jobs.is_empty()
        {
            self.end_session(holder);
            self.conns.remove(&holder);
        }
    }

    /// Give a job replayed as reserved back to its session, with no connection
    /// yet. Its clock is for [`ServerState::restart_session_clocks`].
    pub(super) fn restore_reservation(&mut self, job_id: u64) {
        let Some(session) = self.jobs.get(&job_id).and_then(|j| j.session.clone()) else {
            return;
        };
        let holder = match self.sessions.get(&session) {
            Some(holder) => *holder,
            None => {
                let holder = FIRST_RESTORED_HOLDER + self.sessions.len() as u64;
                let conn = ConnState::detached(holder, Arc::clone(&session), Vec::new(), None);
                self.conns.insert(holder, conn);
                self.sessions.insert(session, holder);
                holder
            }
        };
        let (Some(conn), Some(job)) = (self.conns.get_mut(&holder), self.jobs.get_mut(&job_id))
        else {
            return;
        };
        conn.reserved_jobs.push(job_id);
        job.reserver_id = Some(holder);
        // One copy of the ID for all of the session's jobs.
        job.session.clone_from(&conn.session);
        if let Some((key, _)) = job.concurrency_key() {
            self.cons.acquire(key, Instant::now());
        }
    }

    /// Start the time of every job kept over a restart, now that a worker can
    /// connect to claim it: its TTR, or [`MIN_RECLAIM`] if that's longer.
    pub(super) fn restart_session_clocks(&mut self) {
        let now = Instant::now();
        for conn in self.conns.values_mut().filter(|c| c.detached) {
            for id in &conn.reserved_jobs {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.deadline_at = Some(now + job.ttr.max(MIN_RECLAIM));
                }
            }
            conn.min_deadline = None;
        }
    }

    /// The jobs held for sessions with no connection.
    pub(super) fn detached_jobs(&self) -> usize {
        self.conns
            .values()
            .filter(|c| c.detached)
            .map(|c| c.reserved_jobs.len())
            .sum()
    }
}

/// Everything that says who holds which job agrees: the jobs, their holders,
/// the sessions, the counts and the `con:` keys.
#[cfg(test)]
pub(super) fn assert_reservations_agree(s: &ServerState) {
    let mut by_tube: HashMap<&str, u64> = HashMap::new();
    let mut by_key: HashMap<&str, u32> = HashMap::new();
    let mut reserved = 0;
    for job in s.jobs.values() {
        if job.state != JobState::Reserved {
            assert!(
                job.session.is_none() && job.reserver_id.is_none(),
                "{job:?}"
            );
            continue;
        }
        reserved += 1;
        *by_tube.entry(&job.tube_name).or_default() += 1;
        if let Some((key, _)) = job.concurrency_key() {
            *by_key.entry(key).or_default() += 1;
        }
        let holder = &s.conns[&job.reserver_id.unwrap()];
        assert!(holder.reserved_jobs.contains(&job.id), "{job:?}");
        assert_eq!(holder.session, job.session, "{job:?}");
        assert!(job.deadline_at.is_some(), "{job:?}");
    }
    assert_eq!(s.stats.reserved_ct, reserved as u64);
    let held: usize = s.conns.values().map(|c| c.reserved_jobs.len()).sum();
    assert_eq!(held, reserved);
    for (name, tube) in &s.tubes {
        let here = by_tube.get(name.as_str()).copied().unwrap_or(0);
        assert_eq!(tube.stat.reserved_ct, here, "{name}");
    }
    for (key, con) in s.cons.iter() {
        let running = by_key.get(key.as_str()).copied().unwrap_or(0);
        assert_eq!(con.running, running, "{key}");
    }
    for (id, conn) in &s.conns {
        assert_eq!(*id, conn.id);
        if let Some(session) = &conn.session {
            assert_eq!(s.sessions.get(session), Some(id));
        }
        // One with no jobs left is forgotten.
        assert!(!conn.detached || (conn.session.is_some() && !conn.reserved_jobs.is_empty()));
    }
    let with_session = s.conns.values().filter(|c| c.session.is_some()).count();
    assert_eq!(s.sessions.len(), with_session);
}
