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
                    let hold_for_group = self
                        .jobs
                        .get(&job_id)
                        .is_some_and(|j| self.held_by_group(j));

                    if hold_for_group {
                        // Keep as delayed with no deadline; add to group waiting list
                        if let Some(job) = self.jobs.get_mut(&job_id) {
                            job.deadline_at = None;
                        }
                        if let Some(ag) = self.jobs.get(&job_id).and_then(|j| j.after_group().cloned()) {
                            self.hold_for_group(&ag, job_id, tube_name);
                        }
                    } else if let Some(job) = self.jobs.get_mut(&job_id) {
                        let released_by_group = job.after_group().is_some() && job.reserve_ct == 0;
                        Self::set_job_state(&mut self.cons, &mut self.rates, job, JobState::Ready);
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
            }
        }

        // Expire reserved jobs past TTR. Connections whose cached lower-bound
        // deadline is still in the future are skipped on one comparison — this
        // loop is otherwise O(total reserved jobs) of scattered hash lookups
        // every tick, which `reserve-batch` made the dominant cost.
        let conn_ids: Vec<u64> = self.conns.keys().cloned().collect();
        for conn_id in conn_ids {
            let (expired_jobs, scanned_min): (Vec<u64>, Option<Instant>) = {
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
                (expired, min)
            };

            // We walked the set, so re-establish the exact bound over whatever
            // survives. Expired jobs are excluded — they leave the set below.
            if let Some(conn) = self.conns.get_mut(&conn_id) {
                conn.min_deadline = scanned_min;
            }

            for job_id in expired_jobs {
                // Remove from connection's reserved list
                self.release_concurrency_key(job_id);
                self.unreserve(conn_id, job_id);
                self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(1);
                self.stats.timeout_ct += 1;

                // Re-enqueue as ready
                let mut requeue = None;
                if let Some(job) = self.jobs.get_mut(&job_id) {
                    job.timeout_ct += 1;
                    Self::set_job_state(&mut self.cons, &mut self.rates, job, JobState::Ready);
                    job.reserver_id = None;
                    job.reserved_at = None;
                    job.deadline_at = None;
                    requeue = Some((job.tube_name.clone(), job.ready_key()));
                }
                if let Some((tube_name, key)) = requeue {
                    self.ensure_tube(&tube_name);
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(1);
                        tube.stat.total_timeout_ct += 1;
                        if let Some(job) = self.jobs.get(&job_id) {
                            tube.ready.insert(job);
                        }
                    }
                    self.ready_ct += 1;
                    if key.0 < URGENT_THRESHOLD {
                        self.stats.urgent_ct += 1;
                        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                            tube.stat.urgent_ct += 1;
                        }
                    }
                }
                let pri = self.job_pri(job_id);
                self.wal_write_state_change(
                    job_id,
                    Some(JobState::Ready),
                    pri,
                    Duration::ZERO,
                    0,
                    StateChangeReason::Timeout,
                );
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
            let in_target = |r: Option<RecordRef>| r.is_some_and(|r| r.seq == target_seq);
            let limits: Vec<(String, Option<RecordRef>)> = self
                .cons
                .iter()
                .filter(|(_, k)| in_target(k.limit_record))
                .map(|(key, k)| (key.clone(), k.limit_record))
                .take(count)
                .collect();
            let intervals: Vec<(String, Option<RecordRef>)> = self
                .rates
                .iter()
                .filter(|(_, k)| in_target(k.record))
                .map(|(key, k)| (key.clone(), k.record))
                .take(count)
                .collect();
            let pauses: Vec<String> = self
                .tubes
                .iter()
                .filter(|(_, t)| in_target(t.pause_record) && t.is_paused())
                .map(|(name, _)| name.clone())
                .take(count)
                .collect();
            let op = "compaction setting write";
            for (key, record) in limits {
                self.record_con_limit(op, &key, record);
                let Some(wal) = self.wal.as_mut() else { break };
                wal.record_migration();
            }
            for (key, record) in intervals {
                self.record_rate_interval(op, &key, record);
                let Some(wal) = self.wal.as_mut() else { break };
                wal.record_migration();
            }
            for tube_name in pauses {
                self.record_tube_pause(op, &tube_name);
                let Some(wal) = self.wal.as_mut() else { break };
                wal.record_migration();
            }
        }

        let wal = &mut self.wal;
        self.tubes.retain(|name, tube| {
            // A pause that's over needs no record to say so: replay ignores
            // it.
            if tube.pause_record.is_some()
                && !tube.is_paused()
                && let (Some(record), Some(wal)) = (tube.pause_record.take(), wal.as_mut())
            {
                wal.release_record(record);
            }
            // New connections default to "use default" + "watch default", so
            // always keep it
            name == "default" || !tube.is_idle()
        });

        if now >= self.shrink_check_at {
            self.shrink_check_at = now + SHRINK_CHECK_INTERVAL;
            self.shrink_sparse_collections();
        }
    }

    /// Restore the settings a WAL replay found: `con:` limits, `rate:`
    /// intervals and pauses.
    pub(super) fn restore_settings(&mut self, settings: Vec<(StoredSetting, RecordRef)>) {
        for (setting, record) in settings {
            match setting {
                StoredSetting::ConLimit {
                    key,
                    limit: Some(limit),
                } => self.cons.restore_limit(key, limit, record),
                StoredSetting::RateInterval {
                    key,
                    interval: Some(interval),
                } => self.rates.restore(key, interval, record),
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
                        tube.pause_record = Some(record);
                    }
                }
                // Replay returns none of these.
                StoredSetting::ConLimit { limit: None, .. }
                | StoredSetting::RateInterval { interval: None, .. }
                | StoredSetting::TubePause { pause: None, .. }
                | StoredSetting::Unknown => {}
            }
        }
    }

    /// Restore jobs from WAL replay into server state. `buried_order` is
    /// the replay's bury-event order; buried jobs enter their tube's FIFO
    /// in that order so `kick` stays oldest-first across restarts.
    pub(super) fn restore_jobs(
        &mut self,
        jobs: HashMap<u64, Box<Job>>,
        next_job_id: u64,
        tombstones: Vec<IdpTombstone>,
        buried_order: Vec<u64>,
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
        // collected during the loop and queued afterwards in the replay's
        // bury order.
        let buried_rank: HashMap<u64, usize> = buried_order
            .iter()
            .enumerate()
            .map(|(rank, &id)| (id, rank))
            .collect();
        let mut buried_pending: Vec<(usize, u64, std::sync::Arc<str>)> = Vec::new();

        for id in ids {
            let Some(job) = self.jobs.get(&id) else {
                continue;
            };
            let tube_name = job.tube_name.clone();
            let state = job.state;
            let pri = job.priority;
            let deadline_at = job.deadline_at;
            let delay = job.delay;
            let idempotency_key = job.idempotency_key().cloned();
            let group = job.group().cloned();
            let waits_on = job
                .after_group()
                .filter(|_| super::still_waits(&self.jobs, id))
                .cloned();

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
                    // An after-job its group still holds replays as delayed,
                    // and the tick holds it again when it comes due. One its
                    // group released stays released (`held_by_group`).
                    let deadline = deadline_at.unwrap_or_else(|| Instant::now() + delay);
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.delay.insert((deadline, id), id);
                    }
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.total_jobs_ct += 1;
                    }
                }
                JobState::Buried => {
                    let rank = buried_rank.get(&id).copied().unwrap_or(usize::MAX);
                    buried_pending.push((rank, id, tube_name.clone()));
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.buried_ct += 1;
                    }
                    self.stats.buried_ct += 1;
                    self.stats.total_jobs_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.total_jobs_ct += 1;
                    }
                }
                JobState::Reserved => unreachable!(
                    "WAL deserialization translates Reserved -> Ready before restore_jobs"
                ),
            }

            // Register idempotency key in tube index
            if let Some(ref key_tuple) = idempotency_key
                && let Some(tube) = self.tubes.get_mut(&*tube_name)
            {
                tube.idempotency_keys.insert(key_tuple.0.clone(), id);
            }

            // Rebuild group state
            if let Some(ref grp) = group {
                let gs = self
                    .groups
                    .entry(grp.clone())
                    .or_insert_with(GroupState::new);
                gs.pending += 1;
                if state == JobState::Buried {
                    gs.buried += 1;
                }
            }
            if let (Some(grp), Some(after)) = (&group, &waits_on) {
                self.add_group_wait(grp, after, id);
            }
        }

        // Rebuild each tube's buried FIFO oldest-bury-first. Buried jobs
        // absent from `buried_order` (defensive — e.g. reaped between
        // replay and restore) sort last, ties broken by id.
        buried_pending.sort_unstable_by_key(|entry| (entry.0, entry.1));
        for (_, id, tube_name) in buried_pending {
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
