use super::*;

impl ServerState {
    /// Tick: promote delayed jobs, expire TTR, unpause tubes.
    pub(super) fn tick(&mut self) {
        let now = Instant::now();

        // Promote delayed jobs to ready
        let tube_names: Vec<String> = self.tubes.keys().cloned().collect();
        for tube_name in &tube_names {
            loop {
                let should_promote = self
                    .tubes
                    .get(tube_name)
                    .and_then(|t| t.delay.peek().map(|&((deadline, _), _)| deadline <= now))
                    .unwrap_or(false);

                if !should_promote {
                    break;
                }

                let job_id = self
                    .tubes
                    .get_mut(tube_name)
                    .and_then(|t| t.delay.pop().map(|(_, id)| id));

                if let Some(job_id) = job_id {
                    if self.hold_due_job(job_id, tube_name) {
                        continue;
                    }
                    if let Some(job) = self.jobs.get_mut(&job_id) {
                        let released_by_group = job.after_group().is_some() && job.never_ready();
                        Self::set_job_state(&mut self.cons, &mut self.rates, &mut self.state_times, job, JobState::Ready);
                        job.deadline_at = None;
                        let key = job.ready_key();
                        if let Some(tube) = self.tubes.get_mut(tube_name) {
                            tube.ready.insert(job);
                        }
                        self.ready_ct += 1;
                        if key.0 < URGENT_THRESHOLD {
                            self.stats.urgent_ct += 1;
                            if let Some(tube) = self.tubes.get_mut(tube_name) {
                                tube.stat.urgent_ct += 1;
                            }
                        }
                        if released_by_group {
                            self.wal_write_group_release(job_id);
                        }
                    }
                }
            }
        }

        // Unpause tubes
        for tube in self.tubes.values_mut() {
            if let Some(unpause_at) = tube.unpause_at
                && now >= unpause_at
            {
                tube.pause = Duration::ZERO;
                tube.unpause_at = None;
                if let Some(wal) = self.wal.as_mut() {
                    wal.end_pause(&tube.name);
                }
            }
        }

        // Expire reserved jobs past TTR. Connections whose cached lower-bound
        // deadline is still in the future are skipped on one comparison — this
        // loop is otherwise O(total reserved jobs) of scattered hash lookups
        // every tick, which `reserve-batch` made the dominant cost.
        let conn_ids: Vec<u64> = self.conns.keys().cloned().collect();
        for conn_id in conn_ids {
            let (expired_jobs, scanned_min, detached): (Vec<u64>, Option<Instant>, bool) = {
                let conn = match self.conns.get(&conn_id) {
                    Some(c) => c,
                    None => continue,
                };
                if let Some(m) = conn.min_deadline
                    && now < m
                {
                    continue;
                }
                let mut expired = Vec::new();
                let mut min: Option<Instant> = None;
                for &jid in &conn.reserved_jobs {
                    let Some(deadline) = self.jobs.get(&jid).and_then(|j| j.deadline_at) else {
                        continue;
                    };
                    if now >= deadline {
                        expired.push(jid);
                    } else {
                        min = Some(min.map_or(deadline, |m: Instant| m.min(deadline)));
                    }
                }
                (expired, min, conn.detached)
            };
            // With no connection to a job's session, its worker is gone.
            let reason = if detached {
                StateChangeReason::Disconnect
            } else {
                StateChangeReason::Timeout
            };

            // We walked the set, so re-establish the exact bound over whatever
            // survives. Expired jobs are excluded — they leave the set below.
            if let Some(conn) = self.conns.get_mut(&conn_id) {
                conn.min_deadline = scanned_min;
            }

            for job_id in expired_jobs {
                self.unreserve(conn_id, job_id);
                self.lose_job(job_id, reason);
            }
        }

        // Proactive DEADLINE_SOON: wake waiting clients whose reserved jobs
        // are within the 1-second safety margin.
        let mut deadline_soon_indices = Vec::new();
        for (i, waiter) in self.waiters.iter().enumerate() {
            if self.conn_deadline_soon(waiter.conn_id, now) {
                deadline_soon_indices.push(i);
            }
        }
        for &i in deadline_soon_indices.iter().rev() {
            let waiter = self.remove_waiter_at(i);
            // deliver_waiter_failure sends DEADLINE_SOON here (the connection is
            // within the TTR safety margin) for batch and single waiters alike.
            self.deliver_waiter_failure(waiter, now);
        }

        // Check waiting connection timeouts
        // Collect indices of timed-out waiters
        let timed_out: Vec<usize> = self
            .waiters
            .iter()
            .enumerate()
            .filter(|(_, w)| w.deadline.map(|d| now >= d).unwrap_or(false))
            .map(|(i, _)| i)
            .collect();

        let mut expired = Vec::new();
        for &i in timed_out.iter().rev() {
            expired.push(self.remove_waiter_at(i));
        }

        for waiter in expired {
            self.deliver_waiter_failure(waiter, now);
        }

        // Recurring schedules run on the wall clock, which is what cron is
        // defined on, not on `Instant`.
        self.fire_due_schedules(jiff::Timestamp::now());

        // Drop the interval wakes that came due with no reserve parked to
        // take them; this pass serves any that are.
        self.cons.take_due(now);
        self.rates.take_due(now);

        // Try to fulfill remaining waiters with newly ready jobs
        self.process_queue();

        // After that, a job that could start is one no worker was free for.
        self.count_short_of_workers(now);
        self.busy.sample(now);

        // End expired idempotency cooldowns (with memory accounting), soonest
        // first, stopping at the first still running.
        let sys_now = SystemTime::now();
        while let Some((expires_at, ..)) = self.cooldown_expiry.first() {
            #[cfg(test)]
            COOLDOWNS_LOOKED_AT.with(|n| n.set(n.get() + 1));
            if *expires_at > sys_now {
                break;
            }
            // Off the index first, so the loop ends whatever the tube holds.
            if let Some((_, tube_name, key)) = self.cooldown_expiry.pop_first() {
                self.remove_tombstone(&tube_name, &key);
            }
        }

        // Memory-accounting drift detector.
        //
        // When the live set (jobs + tombstones) is empty, `total_job_bytes`
        // must also be zero. Non-zero means a missed decrement somewhere,
        // which would eventually produce bogus OUT_OF_MEMORY responses on
        // an empty queue. Log loudly (so operators see it), bump a counter
        // (so they can alert on `rate(tuber_accounting_drift_events_total
        // [5m]) > 0`), and self-heal by resetting — a permanent leak is
        // worse than a one-off warning.
        if self.total_job_bytes != 0 && self.jobs.is_empty() && self.cooldown_expiry.is_empty() {
            tracing::warn!(
                "memory accounting drift: total_job_bytes={} with no live \
                 jobs or tombstones — resetting to 0. This is a tuber bug; \
                 please report it.",
                self.total_job_bytes,
            );
            self.stats.accounting_drift_events += 1;
            self.total_job_bytes = 0;
        }

        // WAL maintenance (GC, sync, compaction)
        if let Some(wal) = self.wal.as_mut() {
            wal.maintain();
        }
        if let Some(target) = self.wal.as_ref().and_then(|w| w.compaction_target()) {
            let (target_seq, count) = target;
            let migrate_ids: Vec<u64> = self
                .jobs
                .iter()
                .filter(|(_, job)| job.wal_seq() == Some(target_seq))
                .map(|(id, _)| *id)
                .take(count)
                .collect();

            for job_id in migrate_ids {
                if let (Some(wal), Some(job)) = (self.wal.as_mut(), self.jobs.get_mut(&job_id)) {
                    if let Err(e) = wal.write_put(job) {
                        self.fail_wal("compaction write", e);
                        break;
                    }
                    // A compaction FullJob only carries created_at_epoch, so a
                    // release/kick-to-delayed job would replay its delay from
                    // creation and fire early (the mirror of the v7 fix). Re-
                    // assert Delayed with the *remaining* delay stamped at now,
                    // so the v7 StateChange arm reconstructs the real deadline.
                    // Skips held after-group jobs (Delayed, no deadline), which
                    // the group logic re-holds on restore regardless.
                    if job.state == JobState::Delayed
                        && let Some(deadline) = job.deadline_at
                    {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        let pri = job.priority;
                        if let Err(e) = wal.write_state_change(
                            job,
                            Some(JobState::Delayed),
                            pri,
                            remaining,
                            0,
                            StateChangeReason::None,
                        ) {
                            self.fail_wal("compaction delay re-assert", e);
                            break;
                        }
                    }
                    wal.record_migration();
                }
            }

            // Live cooldowns in the target segment hold references on it
            // too. Record each again, in the current segment, which releases
            // the old record, so the segment can be collected.
            let migrate_cooldowns: Vec<(String, Arc<str>, Cooldown)> = self
                .tubes
                .iter()
                .flat_map(|(tube_name, tube)| {
                    tube.idempotency_cooldowns
                        .iter()
                        .filter(|(_, c)| c.record.is_some_and(|r| r.seq == target_seq))
                        .map(|(key, c)| (tube_name.clone(), key.clone(), *c))
                })
                .take(count)
                .collect();
            for (tube_name, key, cooldown) in migrate_cooldowns {
                let op = "compaction tombstone write";
            self.record_tombstone(op, &tube_name, key, cooldown.job_id, cooldown.expires_at);
                let Some(wal) = self.wal.as_mut() else { break };
                wal.record_migration();
            }

            // So do schedule records. Rewriting an owner's set moves it out,
            // and its last fires with it: the set carries them.
            let owners = self.schedule_refs.owners_in(target_seq);
            for owner in owners.into_iter().take(count) {
                if !self.journal_schedule_set(&owner) {
                    break;
                }
                if let Some(wal) = self.wal.as_mut() {
                    wal.record_migration();
                }
            }

            // And settings: con: limits, rate: intervals and tube pauses.
            if let Some(wal) = self.wal.as_mut()
                && let Err(e) = wal.migrate_settings(target_seq, count)
            {
                self.fail_wal("compaction setting write", e);
            }
        }

        // New connections default to "use default" + "watch default", so
        // always keep it
        self.tubes
            .retain(|name, tube| name == "default" || !tube.is_idle());

        if now >= self.shrink_check_at {
            self.shrink_check_at = now + SHRINK_CHECK_INTERVAL;
            self.shrink_sparse_collections();
        }

        // Last, so it sees what this tick freed.
        self.look_at_memory();
    }

    /// Once a second, add the time since the last look to the count of each
    /// tube that's short of workers. Looking now and then, not keeping track,
    /// costs the commands nothing, and is exact enough over minutes.
    fn count_short_of_workers(&mut self, now: Instant) {
        let Some(last) = self.short_of_workers_at else {
            self.short_of_workers_at = Some(now);
            return;
        };
        let since = now.saturating_duration_since(last);
        if since < SHORT_OF_WORKERS_INTERVAL {
            return;
        }
        self.short_of_workers_at = Some(now);
        if self.ready_ct == 0 {
            return;
        }
        let short: Vec<Arc<str>> = self
            .tubes
            .values()
            .filter(|tube| self.is_short_of_workers(tube))
            .map(|tube| Arc::clone(&tube.name))
            .collect();
        for name in short {
            if let Some(tube) = self.tubes.get_mut(&*name) {
                tube.stat.time_short_of_workers += since;
            }
        }
    }

    /// Hold delayed job `id`, which is due and in no delay queue, if its
    /// group isn't complete: whether it was held. It stays delayed, with no
    /// deadline.
    fn hold_due_job(&mut self, id: u64, tube_name: &str) -> bool {
        let Some(job) = self.jobs.get(&id) else {
            return false;
        };
        if !self.held_by_group(job) {
            return false;
        }
        let Some(group) = job.after_group().map(str::to_owned) else {
            return false;
        };
        if let Some(job) = self.jobs.get_mut(&id) {
            job.deadline_at = None;
        }
        self.hold_for_group(&group, id, tube_name);
        true
    }

    /// Whether `tube` has a job that only lacks a worker: one that's ready,
    /// and that no pause or `con:` or `rate:` key is holding back. A worker
    /// waiting for a job would have been given it.
    fn is_short_of_workers(&self, tube: &Tube) -> bool {
        tube.has_ready()
            && tube.waiters.is_empty()
            && !tube.is_paused()
            && self.find_best_unblocked_ready(tube).is_some()
    }

    /// Restore the settings a WAL replay found: `con:` limits, `rate:`
    /// intervals and pauses.
    pub(super) fn restore_settings<'a>(
        &mut self,
        settings: impl Iterator<Item = &'a StoredSetting>,
    ) {
        for setting in settings {
            match setting.clone() {
                StoredSetting::ConLimit {
                    key,
                    limit: Some(limit),
                } => self.cons.restore_limit(key, limit),
                StoredSetting::RateInterval {
                    key,
                    interval: Some(interval),
                } => self.rates.restore(key, interval),
                StoredSetting::TubePause {
                    tube: tube_name,
                    pause: Some(pause),
                } => {
                    self.ensure_tube(&tube_name);
                    if let Some(tube) = self.tubes.get_mut(&tube_name) {
                        let left = pause.ends_at.duration_since(jiff::Timestamp::now());
                        tube.pause = pause.length;
                        tube.unpause_at =
                            Some(Instant::now() + Duration::try_from(left).unwrap_or_default());
                    }
                }
                // These aren't in force, so the WAL keeps none.
                StoredSetting::ConLimit { limit: None, .. }
                | StoredSetting::RateInterval { interval: None, .. }
                | StoredSetting::TubePause { pause: None, .. }
                | StoredSetting::Unknown => {}
            }
        }
    }

    /// Restore jobs from WAL replay into server state.
    pub(super) fn restore_jobs(
        &mut self,
        jobs: IdMap<u64, Box<Job>>,
        next_job_id: u64,
        tombstones: Vec<IdpTombstone>,
    ) {
        self.next_job_id = next_job_id;

        // Adopt the replayed map wholesale instead of re-inserting job by
        // job — the per-job path keeps two full job tables alive at once,
        // which at millions of jobs is hundreds of MB of avoidable peak
        // RSS during startup (when the process is most OOM-prone). The
        // index pass below only needs ids plus small cloned fields.
        let ids = self.adopt_jobs(jobs);

        // `ids` is in hash order, but tube.buried is a FIFO whose front
        // must stay the oldest bury (kick semantics). Buried jobs are
        // collected during the loop, with when they were buried, and queued
        // afterwards in that order.
        let mut buried_pending: Vec<(u64, u64, std::sync::Arc<str>)> = Vec::new();

        // Due jobs their groups may still hold, which can be told only once
        // every group's jobs are counted.
        let mut due_waits: Vec<(Instant, u64, std::sync::Arc<str>)> = Vec::new();
        let now = Instant::now();

        for id in ids {
            let Some(job) = self.jobs.get(&id) else {
                continue;
            };
            let tube_name = job.tube_name.clone();
            let state = job.state;
            let pri = job.priority;
            let deadline_at = job.deadline_at;
            let delay = job.delay;
            let buried_at = job.bury.as_ref().map_or(0, |b| b.at);
            let held_idp_key = job.held_idp_key().map(str::to_owned);

            self.ensure_tube(&tube_name);

            match state {
                JobState::Ready => {
                    if let Some(tube) = self.tubes.get_mut(&*tube_name)
                        && let Some(job) = self.jobs.get(&id)
                    {
                        tube.ready.insert(job);
                    }
                    self.ready_ct += 1;
                    if pri < URGENT_THRESHOLD {
                        self.stats.urgent_ct += 1;
                        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                            tube.stat.urgent_ct += 1;
                        }
                    }
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.total_jobs_ct += 1;
                    }
                }
                JobState::Delayed => {
                    // An after-job its group still holds replays as delayed
                    // and due. One its group released stays released
                    // (`held_by_group`).
                    let deadline = deadline_at.unwrap_or(now + delay);
                    if deadline <= now
                        && self.jobs.get(&id).is_some_and(|j| j.after_group().is_some())
                    {
                        due_waits.push((deadline, id, tube_name.clone()));
                    } else if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.delay.insert((deadline, id), id);
                    }
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.total_jobs_ct += 1;
                    }
                }
                JobState::Buried => {
                    buried_pending.push((buried_at, id, tube_name.clone()));
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.buried_ct += 1;
                    }
                    self.stats.buried_ct += 1;
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.total_jobs_ct += 1;
                    }
                }
                // Only one in a session is: the replay put back the others.
                JobState::Reserved => {
                    self.restore_reservation(id);
                    self.stats.reserved_ct += 1;
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.reserved_ct += 1;
                        tube.stat.total_jobs_ct += 1;
                    }
                }
            }

            // Register idempotency key in tube index
            if let Some(key) = &held_idp_key
                && let Some(tube) = self.tubes.get_mut(&*tube_name)
            {
                tube.hold_idp_key(key, id);
            }

            // Rebuild group state
            let Some(job) = self.jobs.get(&id) else {
                continue;
            };
            for group in job.groups() {
                let gs = self
                    .groups
                    .entry(group.to_owned())
                    .or_insert_with(GroupState::new);
                gs.pending += 1;
                if state == JobState::Buried {
                    gs.buried += 1;
                }
            }
            if let Some(after) = job.after_group()
                && super::still_waits(&self.jobs, id)
            {
                let after = after.to_owned();
                let groups: Vec<String> = job.groups().map(str::to_owned).collect();
                for group in &groups {
                    self.add_group_wait(group, &after, id);
                }
            }
        }

        // Hold those jobs again now rather than at the first tick, which can
        // come after a client's first command: its stats would miss them. The
        // rest are left to the tick, as it writes each one's release to the
        // WAL, and there's none attached yet.
        for (deadline, id, tube_name) in due_waits {
            if !self.hold_due_job(id, &tube_name)
                && let Some(tube) = self.tubes.get_mut(&*tube_name)
            {
                tube.delay.insert((deadline, id), id);
            }
        }

        self.restart_session_clocks();

        // Rebuild each tube's buried FIFO oldest-bury-first.
        buried_pending.sort_unstable_by_key(|entry| (entry.0, entry.1));
        for (buried_at, id, tube_name) in buried_pending {
            self.last_buried_at = buried_at;
            if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                tube.buried.push_back(id);
            }
        }

        // Restore idempotency tombstones from WAL. Ones from a pre-v8 WAL
        // have no record yet; build_state writes them once the WAL is attached.
        for tombstone in tombstones {
            self.ensure_tube(&tombstone.tube_name);
            self.insert_tombstone(
                &tombstone.tube_name,
                tombstone.key.into(),
                Cooldown {
                    job_id: tombstone.job_id,
                    expires_at: tombstone.expires_at,
                    record: tombstone.record,
                },
            );
        }
    }
}
