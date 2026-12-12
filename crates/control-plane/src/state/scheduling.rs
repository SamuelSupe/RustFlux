use std::collections::BTreeSet;

use super::{
    COMPUTE_LEASE_MS, Catalog, JobPhase, LEASE_MS, Lane, Lease, Outcome, Problem, Stream, Target,
    WakeSource, Work, WorkId, aggregate_object, leases::LeaseTokens,
};

impl Catalog {
    pub(crate) fn needs_reconcile(&self, now: u64) -> bool {
        let now = now.max(self.clock);
        self.window_timers
            .first()
            .is_some_and(|timer| timer.0 <= now)
            || self
                .streams
                .values()
                .any(|stream| stream.rescale_ready(now) || stream.job_transition(now).is_some())
    }

    pub(super) fn reconcile(&mut self, now: u64, log_index: u64) {
        let now = self.record_time(now);
        self.fire_timers(now, log_index);
        for stream in self.streams.values_mut() {
            stream.finish_rescale(now, log_index, &mut self.garbage, &mut self.lease_tokens);
            if let Some(phase) = stream.job_transition(now)
                && let Some(job) = &mut stream.job
            {
                job.phase = phase;
            }
        }
    }

    pub(super) fn fire_timers(&mut self, now: u64, log_index: u64) {
        let mut wakes = BTreeSet::new();
        while self
            .window_timers
            .first()
            .is_some_and(|timer| timer.0 <= now)
        {
            let (_, name, shard, key) = self.window_timers.pop_first().expect("due timer");
            let stream = self.streams.get_mut(&name).expect("timer stream");
            let shard = stream.shards.get_mut(&shard).expect("timer shard");
            shard
                .windows
                .get_mut(&key)
                .expect("timer window")
                .timer_fired = true;
            shard.ready_windows.insert(key);
            stream.last_window_wake_ts = Some(now);
            stream.checkpoints.dirty = true;
            stream.wake_job(WakeSource::Window, now, log_index);
            wakes.insert(name);
        }
        for name in &wakes {
            self.sync_stream_activity(name);
        }
        self.warm.wake(wakes.len() as u64, now);
    }

    pub(super) fn rebuild_timers(&mut self) {
        self.window_timers.clear();
        for (name, stream) in &mut self.streams {
            for (&id, shard) in &mut stream.shards {
                shard.ready_windows.clear();
                shard.waiting_events.clear();
                for (key, window) in &shard.windows {
                    if window.pending == 0 {
                        if window.timer_fired {
                            shard.ready_windows.insert(key.clone());
                        } else if window.compute.event_time {
                            shard.waiting_events.insert((window.end_ms, key.clone()));
                        } else {
                            self.window_timers.insert((
                                window.end_ms,
                                name.clone(),
                                id,
                                key.clone(),
                            ));
                        }
                    }
                }
            }
        }
    }

    pub(super) fn rebuild_backlogs(&mut self) {
        self.active_lanes[0].clear();
        self.active_lanes[1].clear();
        for (name, stream) in &mut self.streams {
            stream.backlog_batches = [0, 0];
            for shard in stream.shards.values_mut() {
                shard.raw.backlog = Default::default();
                shard.compute.backlog = Default::default();
                for (&start, pending) in &shard.batches {
                    let bytes = pending.data.frame.length;
                    if pending.raw.is_some() {
                        shard.raw.backlog.insert(start, bytes);
                        stream.backlog_batches[Lane::Raw.index()] += 1;
                    }
                    if pending.compute.is_some() {
                        shard.compute.backlog.insert(start, bytes);
                        stream.backlog_batches[Lane::Compute.index()] += 1;
                    }
                }
            }
            for lane in [Lane::Raw, Lane::Compute] {
                let idx = lane.index();
                let active = stream.has_lane_work(lane);
                stream.in_active_lanes[idx] = active;
                if active {
                    self.active_lanes[idx].insert((stream.last_claim[idx], name.clone()));
                }
            }
        }
    }

    pub(super) fn sync_stream_activity(&mut self, name: &str) {
        let Some(stream) = self.streams.get_mut(name) else {
            return;
        };
        for lane in [Lane::Raw, Lane::Compute] {
            let idx = lane.index();
            let active = stream.has_lane_work(lane);
            if active != stream.in_active_lanes[idx] {
                stream.in_active_lanes[idx] = active;
                let key = (stream.last_claim[idx], name.to_owned());
                if active {
                    self.active_lanes[idx].insert(key);
                } else {
                    self.active_lanes[idx].remove(&key);
                }
            }
        }
    }

    pub(crate) fn can_claim(&self, lane: Lane, token: &str, now: u64) -> bool {
        let now = now.max(self.clock);
        (lane == Lane::Compute
            && self
                .window_timers
                .first()
                .is_some_and(|timer| timer.0 <= now))
            || self.existing_lease(lane, token, now).is_some()
            || self.has_claimable_work(lane, now)
    }

    fn has_claimable_work(&self, lane: Lane, now: u64) -> bool {
        for (_, name) in &self.active_lanes[lane.index()] {
            let Some(stream) = self.streams.get(name) else {
                continue;
            };
            if !stream.job_accepts_claims()
                || lane == Lane::Compute && stream.rescaling_from.is_some()
            {
                continue;
            }
            let parallelism = usize::from(stream.config.pipeline.parallelism);
            let total_shards = stream.shards.len();
            let mut active = 0usize;
            let mut found_ready = false;
            for (seen, shard) in stream.shards.values().enumerate() {
                let progress = shard.progress(lane);
                if progress.leased(now) {
                    active += 1;
                    if active >= parallelism {
                        found_ready = false;
                        break;
                    }
                    continue;
                }
                if !found_ready && progress.retry_at <= now && shard.next(lane).is_some() {
                    found_ready = true;
                    let remaining = total_shards - seen - 1;
                    if active + remaining < parallelism {
                        return true;
                    }
                }
            }
            if found_ready {
                return true;
            }
        }
        false
    }

    pub(crate) fn pg_claim_shard(&self, lane: Lane, token: &str, now: u64) -> Option<(&str, u16)> {
        if let Some((stream, shard, _, lease)) = self.existing_lease(lane, token, now) {
            return (!lease.following.is_empty()).then_some((stream, shard));
        }
        self.candidate(lane, now)
            .and_then(|(stream, shard, target)| {
                matches!(target, Target::Batch(_)).then_some((stream, shard))
            })
    }

    fn candidate(&self, lane: Lane, now: u64) -> Option<(&str, u16, Target)> {
        let mut best: Option<(&str, u16, Target)> = None;
        let mut best_stream_claim = u64::MAX;
        let mut best_shard_attempt = u64::MAX;
        for &(stream_claim, ref name) in &self.active_lanes[lane.index()] {
            // `active_lanes` is ordered ascending by `(last_claim, stream_name)`, so once we have
            // found a valid candidate at `best_stream_claim`, no later higher claim can beat it.
            if stream_claim > best_stream_claim {
                break;
            }
            if stream_claim == best_stream_claim && best_shard_attempt == 0 {
                break;
            }
            let Some(stream) = self.streams.get(name) else {
                continue;
            };
            if !stream.job_accepts_claims()
                || lane == Lane::Compute && stream.rescaling_from.is_some()
            {
                continue;
            }
            let parallelism = usize::from(stream.config.pipeline.parallelism);
            let mut active = 0usize;
            let mut saturated = false;
            let mut stream_best: Option<(u16, Target, u64)> = None;
            for (&id, shard) in &stream.shards {
                let progress = shard.progress(lane);
                if progress.leased(now) {
                    active += 1;
                    if active >= parallelism {
                        saturated = true;
                        break;
                    }
                    continue;
                }
                if progress.retry_at > now {
                    continue;
                }
                if stream_best
                    .as_ref()
                    .is_some_and(|(_, _, attempt)| progress.last_attempt >= *attempt)
                {
                    continue;
                }
                if let Some(target) = shard.next(lane) {
                    stream_best = Some((id, target, progress.last_attempt));
                }
            }
            if !saturated
                && let Some((id, target, attempt)) = stream_best
                && (stream_claim < best_stream_claim
                    || (stream_claim == best_stream_claim && attempt < best_shard_attempt))
            {
                best_stream_claim = stream_claim;
                best_shard_attempt = attempt;
                best = Some((name.as_str(), id, target));
            }
        }
        best
    }

    pub(super) fn claim(
        &mut self,
        lane: Lane,
        token: String,
        now: u64,
        id_at_grant: u64,
        renewable: bool,
        batch: bool,
    ) -> Option<Work> {
        let now = self.record_time(now);
        if lane == Lane::Compute {
            self.fire_timers(now, id_at_grant);
        }
        if let Some((stream, id, shard, lease)) = self.existing_lease(lane, &token, now) {
            return shard.work(stream, id, lane, lease);
        }
        let (name, id, target) = self.candidate(lane, now)?;
        let name = name.to_owned();
        let stream = self.streams.get_mut(&name)?;
        let id_at_grant = stream.epoch(id_at_grant);
        let shard = stream.shards.get_mut(&id)?;
        let lease = Lease {
            id: id_at_grant,
            token,
            until: now
                + if renewable {
                    COMPUTE_LEASE_MS
                } else {
                    LEASE_MS
                },
            renewable,
            checkpoint_object: shard
                .checkpoint_window(lane, &target)
                .map(|window| aggregate_object(&name, id, window, id_at_grant)),
            max_state_bytes: stream.config.pipeline.max_state_bytes,
            following: if batch {
                shard.batch_suffix(lane, &target)
            } else {
                Vec::new()
            },
            target,
        };
        let mut work = shard.work(&name, id, lane, &lease)?;
        if lane == Lane::Compute {
            let mut fresh = true;
            match &lease.target {
                Target::Batch(seq) => {
                    if let Some(batch) = shard.batches.get_mut(seq) {
                        fresh &= !std::mem::replace(&mut batch.leased, true);
                    }
                }
                Target::Window(key) => {
                    if let Some(window) = shard.windows.get_mut(key) {
                        fresh &= !std::mem::replace(&mut window.leased, true);
                    }
                }
            }
            for seq in &lease.following {
                if let Some(batch) = shard.batches.get_mut(seq) {
                    fresh &= !std::mem::replace(&mut batch.leased, true);
                }
            }
            work.fresh = fresh;
        }
        let progress = shard.progress_mut(lane);
        if let Some(previous) = progress.lease.take() {
            self.lease_tokens.remove(lane, &previous);
            self.garbage.extend(previous.checkpoint_object);
        }
        self.lease_tokens.insert(lane, &name, id, &lease);
        progress.lease = Some(lease);
        progress.last_attempt = now;
        let lane_idx = lane.index();
        let old_claim = stream.last_claim[lane_idx];
        stream.last_claim[lane_idx] = now;
        if old_claim != now && stream.in_active_lanes[lane_idx] {
            self.active_lanes[lane_idx].remove(&(old_claim, name.clone()));
            self.active_lanes[lane_idx].insert((now, name));
        }
        if let Some(job) = &mut stream.job
            && matches!(job.phase, JobPhase::Waking)
        {
            job.phase = JobPhase::Active;
        }
        Some(work)
    }

    pub(super) fn renew(&mut self, work: WorkId, now: u64) -> Outcome<()> {
        let now = self.record_time(now);
        self.streams
            .get_mut(&work.stream)
            .ok_or(Problem::Expired)?
            .renew(&work, now)
    }
}

impl Stream {
    pub(super) fn renew(&mut self, work: &WorkId, now: u64) -> Outcome<()> {
        let lease = self
            .shards
            .get_mut(&work.shard)
            .and_then(|shard| shard.progress_mut(work.lane).lease.as_mut())
            .filter(|lease| lease.renewable && lease.id == work.lease_id && lease.until > now)
            .ok_or(Problem::Expired)?;
        lease.until = now + COMPUTE_LEASE_MS;
        Ok(())
    }

    fn active_compute(&self, now: u64) -> usize {
        self.shards
            .values()
            .filter(|shard| shard.compute.leased(now))
            .count()
    }

    pub(super) fn schedule_rescale(
        &mut self,
        desired: u16,
        now: u64,
        log_index: u64,
        garbage: &mut BTreeSet<String>,
        lease_tokens: &mut LeaseTokens,
    ) {
        let active = self
            .rescaling_from
            .unwrap_or(self.config.pipeline.parallelism);
        self.config.pipeline.parallelism = desired;
        self.rescaling_from = (active != desired).then_some(active);
        self.finish_rescale(now, log_index, garbage, lease_tokens);
    }

    fn rescale_ready(&self, now: u64) -> bool {
        self.rescaling_from.is_some()
            && !self.shards.values().any(|shard| shard.compute.leased(now))
    }

    fn finish_rescale(
        &mut self,
        now: u64,
        log_index: u64,
        garbage: &mut BTreeSet<String>,
        lease_tokens: &mut LeaseTokens,
    ) {
        if !self.rescale_ready(now) {
            return;
        }
        for shard in self.shards.values_mut() {
            // Any lease still recorded at the barrier has expired.
            if let Some(expired) = shard.compute.lease.take() {
                lease_tokens.remove(Lane::Compute, &expired);
                garbage.extend(expired.checkpoint_object);
            }
        }
        self.rescaling_from = None;
        self.rescale_epoch = self.epoch(log_index);
    }

    pub(super) fn demand(&self, lane: Lane, now: u64) -> usize {
        if self
            .job
            .as_ref()
            .is_some_and(|job| matches!(job.phase, JobPhase::Suspended { .. }))
        {
            return 0;
        }
        let limit = usize::from(self.config.pipeline.parallelism);
        let ready = self.shards.values().filter_map(|shard| shard.next(lane));
        let demand = if !self.config.pipeline.autoscale {
            ready.take(limit).count()
        } else {
            self.autoscale_demand(lane, now, limit, ready)
        };
        let demand = demand.max(self.keep_idle_slot(lane, now));
        if lane == Lane::Compute && self.rescaling_from.is_some() {
            return demand.max(self.active_compute(now));
        }
        demand
    }

    fn autoscale_demand(
        &self,
        lane: Lane,
        now: u64,
        limit: usize,
        ready: impl Iterator<Item = Target>,
    ) -> usize {
        let (shards, windows) = ready.fold((0, 0), |(shards, windows), target| {
            (
                shards + 1,
                windows + usize::from(matches!(target, Target::Window(_))),
            )
        });
        let backlog = self
            .shards
            .values()
            .map(|shard| shard.progress(lane).backlog.bytes)
            .fold(0u64, u64::saturating_add);
        self.rates
            .target(lane, now, backlog, shards.min(limit))
            .max(windows.min(limit))
    }
}
