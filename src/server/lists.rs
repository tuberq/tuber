//! `list-jobs` and `list-reserved`: jobs, a line each, with the fields
//! `reserve-meta` puts on a `RESERVED` line.

use super::*;
use crate::protocol::ListJobs;

impl ServerState {
    /// A page of a tube's buried jobs, oldest bury first. The place a page
    /// starts is a time rather than a job, as the job it was read from may
    /// since have been kicked. An absent tube is one with none.
    pub(super) fn cmd_list_jobs(&self, list: &ListJobs) -> Response {
        let mut yaml = "---\n".to_string();
        if let Some(tube) = self.tubes.get(&*list.tube) {
            let bury = |id: &u64| self.jobs.get(id).and_then(|job| job.bury.as_ref());
            let start = tube
                .buried
                .partition_point(|id| bury(id).is_none_or(|b| b.at <= list.after));
            let jobs = tube
                .buried
                .range(start..)
                .filter_map(|id| self.jobs.get(id));
            let reason = list.reason.as_deref();
            let wanted = jobs.filter(|job| reason.is_none() || job.bury_reason() == reason);
            let now = Instant::now();
            for job in wanted.take(list.limit) {
                let Some(at) = job.buried_time() else {
                    continue;
                };
                match job.bury_reason() {
                    Some(why) => {
                        self.list_job(
                            &mut yaml,
                            job,
                            now,
                            format_args!("buried-at={at} bury-reason={why}"),
                        );
                    }
                    None => self.list_job(&mut yaml, job, now, format_args!("buried-at={at}")),
                }
            }
        }
        Response::Ok(yaml.into_bytes())
    }

    /// Every job this connection has reserved, by id. It has no limit: a
    /// client takes a job that isn't listed as gone.
    pub(super) fn cmd_list_reserved(&self, conn_id: u64) -> Response {
        let mut ids = self
            .conns
            .get(&conn_id)
            .map_or_else(Vec::new, |conn| conn.reserved_jobs.clone());
        ids.sort_unstable();
        let mut yaml = "---\n".to_string();
        let now = Instant::now();
        for job in ids.iter().filter_map(|id| self.jobs.get(id)) {
            let held = now.saturating_duration_since(job.state_since).as_secs();
            let left = job.time_left(now).as_secs();
            let times = format_args!("time-reserved={held} time-left={left}");
            self.list_job(&mut yaml, job, now, times);
        }
        Response::Ok(yaml.into_bytes())
    }

    /// One job's line. Bare, as `list-tubes`'s are: its id, then fields with
    /// no space in any.
    fn list_job(&self, yaml: &mut String, job: &Job, now: Instant, times: std::fmt::Arguments<'_>) {
        let fields = job.fields(now, times, self.con_in_force(job), self.rate_in_force(job));
        yaml.push_str(&format!("- {} {fields}\n", job.id));
    }
}
