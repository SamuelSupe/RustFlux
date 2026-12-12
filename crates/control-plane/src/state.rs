mod batches;
mod checkpoints;
mod delivery;
mod expiry;
mod leases;
mod lifecycle;
mod objects;
mod pg_queues;
pub(crate) mod pg_rows;
mod recovery;
mod restore;
mod routes;
mod scheduling;
mod windows;

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::manifest::CheckpointReceipt as Dedup;
use crate::model::ComputeTarget as Target;
use crate::model::*;
use crate::rates::Rates;
use crate::warm_pool::WarmPool;
use expiry::{Expirations, Expiry};
use leases::LeaseTokens;
use routes::PendingRoutes;

type WindowTimers = BTreeSet<(u64, String, u16, String)>;

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Catalog {
    streams: BTreeMap<String, Stream>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    restores: BTreeMap<String, restore::StagedRestore>,
    uploads: BTreeMap<String, u64>,
    objects: BTreeMap<String, usize>,
    receipts: BTreeMap<String, (u64, Vec<Outcome<Receipt>>)>,
    garbage: BTreeSet<String>,
    gc_after: Option<String>,
    clock: u64,
    #[serde(default)]
    warm: WarmPool,
    #[serde(skip)]
    window_timers: WindowTimers,
    #[serde(skip)]
    manifest_pins: BTreeMap<String, usize>,
    #[serde(skip)]
    isolated_objects: HashSet<String>,
    #[serde(skip)]
    expirations: Expirations,
    #[serde(skip)]
    receipt_expirations: BTreeSet<(u64, String)>,
    #[serde(skip)]
    transient_objects: HashSet<String>,
    #[serde(skip)]
    lease_tokens: LeaseTokens,
    /// Active streams per lane (`[Raw, Compute]`), ordered by `(last_claim, stream_name)` for
    /// O(1)/O(log S) fair scheduling without scanning idle streams.
    #[serde(skip)]
    active_lanes: [BTreeSet<(u64, String)>; 2],
}

#[derive(Deserialize, Serialize)]
struct Stream {
    config: PipelineView,
    #[serde(default, skip_serializing_if = "is_zero")]
    compute_revision: u64,
    high: u64,
    bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pg_queues: Option<BTreeMap<u16, pg_queues::QueueSummary>>,
    #[serde(skip)]
    pg_plans: Option<pg_rows::StoredPlans>,
    #[serde(skip)]
    window_totals: windows::WindowTotals,
    #[serde(default, skip_serializing_if = "is_zero")]
    window_rejections: u64,
    shards: BTreeMap<u16, Shard>,
    dedup: BTreeMap<String, Dedup>,
    #[serde(skip)]
    omitted_receipts: usize,
    #[serde(skip)]
    dedup_expirations: BTreeSet<(u64, String)>,
    #[serde(default)]
    rates: Rates,
    #[serde(default)]
    last_claim: [u64; 2],
    #[serde(default)]
    rescaling_from: Option<u16>,
    #[serde(default)]
    rescale_epoch: u64,
    #[serde(default)]
    last_window_wake_ts: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    epoch_floor: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_watermark_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    job: Option<JobSchedule>,
    #[serde(default)]
    checkpoints: checkpoints::Checkpoints,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    isolated: BTreeMap<u64, Isolation>,
    #[serde(skip)]
    pending_routes: PendingRoutes,
    #[serde(skip)]
    compute_plan: Option<Arc<Compute>>,
    #[serde(skip)]
    backlog_batches: [usize; 2],
    #[serde(skip)]
    in_active_lanes: [bool; 2],
}

#[derive(Default, Deserialize, Serialize)]
struct Shard {
    batches: BTreeMap<u64, Pending>,
    #[serde(skip)]
    omitted_batches: usize,
    windows: BTreeMap<String, Window>,
    #[serde(skip)]
    ready_windows: BTreeSet<String>,
    #[serde(skip)]
    waiting_events: BTreeSet<(u64, String)>,
    raw: Progress,
    compute: Progress,
}

#[derive(Deserialize, Serialize)]
struct Pending {
    data: Data,
    raw: Option<Sink>,
    #[serde(default, with = "crate::snapshot_codec::optional")]
    compute: Option<Arc<Compute>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_sink: Option<Sink>,
    window: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    leased: bool,
}

#[derive(Default, Deserialize, Serialize)]
struct Progress {
    lease: Option<Lease>,
    last_attempt: u64,
    retry_at: u64,
    failures: u32,
    #[serde(default)]
    blocked: Option<BlockedCompute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<ComputeFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_failure: Option<DeliveryFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_reroute: Option<delivery::RerouteReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_retry: Option<(u64, u64)>,
    #[serde(skip)]
    backlog: Backlog,
}

#[derive(Default)]
struct Backlog {
    sequences: VecDeque<u64>,
    bytes: u64,
}

#[derive(Deserialize, Serialize)]
struct Lease {
    id: u64,
    token: String,
    until: u64,
    #[serde(default)]
    renewable: bool,
    target: Target,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    following: Vec<u64>,
    checkpoint_object: Option<String>,
    #[serde(default = "default_state_bytes")]
    max_state_bytes: usize,
}

enum Completion {
    Delivered(Option<CheckpointUpdate>),
    Staged { object: String, offset: u64 },
    Folded,
    Isolated,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl Catalog {
    pub(crate) fn rebuild_indexes(&mut self) {
        for stream in self.streams.values_mut() {
            if stream.compute_revision == 0 {
                stream.compute_revision = stream.config.revision;
            }
            stream.compute_plan = stream.config.pipeline.compute.clone().map(Arc::new);
            for shard in stream.shards.values_mut() {
                if let Some(lease) = &shard.compute.lease {
                    let target = lease.target.clone();
                    let following = lease.following.clone();
                    match target {
                        Target::Batch(seq) => {
                            if let Some(batch) = shard.batches.get_mut(&seq) {
                                batch.leased = true;
                            }
                        }
                        Target::Window(key) => {
                            if let Some(window) = shard.windows.get_mut(&key) {
                                window.leased = true;
                            }
                        }
                    }
                    for seq in following {
                        if let Some(batch) = shard.batches.get_mut(&seq) {
                            batch.leased = true;
                        }
                    }
                }
            }
            stream.rebuild_window_totals();
        }
        self.rebuild_lease_tokens();
        self.rebuild_timers();
        self.rebuild_backlogs();
        self.rebuild_manifest_pins();
        self.rebuild_isolated_objects();
        self.rebuild_expirations();
        self.rebuild_transient_objects();
        self.rebuild_pending_routes();
    }

    pub(crate) fn apply(&mut self, command: Command, log_index: u64) -> Reply {
        match command {
            Command::Configure {
                stream,
                pipeline,
                now,
                check_pending_routes,
            } => Reply::Pipeline(Box::new(self.configure(
                stream,
                *pipeline,
                now,
                log_index,
                check_pending_routes,
            ))),
            Command::Rescale {
                stream,
                parallelism,
                now,
            } => Reply::Pipeline(Box::new(self.rescale(&stream, parallelism, now, log_index))),
            Command::AdvanceWatermark {
                stream,
                event_time_ms,
                now,
            } => Reply::Unit(self.advance_watermark(&stream, event_time_ms, now, log_index)),
            Command::RestoreStream { manifest, sha256 } => {
                Reply::Unit(self.restore_stream(*manifest, sha256))
            }
            Command::BeginRestore { source } => Reply::RestoreOffset(self.begin_restore(source)),
            Command::AppendRestore {
                source,
                offset,
                chunk,
            } => Reply::Unit(self.append_restore(source, offset, chunk)),
            Command::FinishRestore { source } => Reply::Unit(self.finish_restore(source)),
            Command::Prepare { object, now } => Reply::Unit(self.prepare(object, now)),
            Command::Commit {
                object,
                parts,
                now,
                limits,
            } => Reply::Commit(self.commit(object, parts, now, log_index, limits)),
            Command::Claim {
                lane,
                token,
                now,
                renewable,
                batch,
            } => Reply::Work(Box::new(
                self.claim(lane, token, now, log_index, renewable, batch),
            )),
            Command::Renew { work, now } => Reply::Unit(self.renew(work, now)),
            Command::Complete {
                work,
                now,
                success,
                checkpoint,
                state_limit,
                failure,
            } => Reply::Unit(self.complete(work, now, success, checkpoint, state_limit, failure)),
            Command::CompletePrefix {
                work,
                delivered,
                failure,
                now,
                checkpoint,
                state_limit,
                staged_object,
                staged_offsets,
            } => Reply::Unit(self.complete_prefix(
                work,
                delivered,
                failure,
                now,
                checkpoint,
                state_limit,
                staged_object,
                staged_offsets,
            )),
            Command::RecoverCompute {
                stream,
                shard,
                failure_id,
                recovery,
                now,
            } => Reply::Unit(self.recover_compute(stream, shard, failure_id, recovery, now)),
            Command::DeleteIsolation { stream, failure_id } => {
                Reply::Unit(self.delete_isolation(&stream, failure_id))
            }
            Command::RerouteDelivery {
                stream,
                shard,
                lane,
                failure_id,
                reroute,
                now,
            } => Reply::Rerouted(
                self.reroute_delivery(&stream, shard, lane, failure_id, reroute, now),
            ),
            Command::Collect { now } => Reply::Garbage(self.collect(now)),
            Command::Reconcile { now } => {
                self.reconcile(now, log_index);
                Reply::Unit(Ok(()))
            }
            Command::CheckpointBarrier { now, compact } => {
                self.checkpoint_barrier(now, log_index, compact);
                Reply::Unit(Ok(()))
            }
            Command::PublishManifest {
                stream,
                epoch,
                sha256,
            } => Reply::Unit(self.publish_manifest(&stream, epoch, sha256)),
            Command::RejectManifest { stream, epoch } => {
                Reply::Unit(self.reject_manifest(&stream, epoch))
            }
            Command::Warm { worker, slots, now } => {
                let now = self.record_time(now);
                Reply::Unit(self.warm.report(worker, slots, now))
            }
            Command::Deleted { objects } => {
                for object in objects {
                    self.garbage.remove(&object);
                }
                Reply::Unit(Ok(()))
            }
        }
    }

    pub(crate) fn admit(
        &self,
        stream: &str,
        key: Option<&str>,
        digest: [u8; 32],
        now: u64,
    ) -> Outcome<Admission> {
        let stream = self.streams.get(stream).ok_or(Problem::NotFound)?;
        if let Some(key) = key
            && let Some(receipt) = stream.receipt(key, digest, now.max(self.clock))?
        {
            return Ok(Admission::Duplicate(receipt));
        }
        if key.is_some_and(|key| stream.dedup_full(key, now.max(self.clock))) {
            return Err(Problem::Full);
        }
        if stream.config.pipeline.compute.is_none()
            && let Some((target, input)) = stream
                .config
                .pipeline
                .raw
                .as_ref()
                .and_then(Sink::stream_input)
        {
            let schema = self
                .streams
                .get(target)
                .and_then(|stream| window_input(&stream.config.pipeline, input))
                .ok_or(Problem::InvalidRoute)?;
            return Ok(Admission::Routed {
                config: Box::new(stream.config.clone()),
                schema: schema.clone(),
            });
        }
        Ok(Admission::Pipeline(Box::new(stream.config.clone())))
    }

    pub(crate) fn status(&self, stream: &str, now: u64) -> Option<Status> {
        let s = self.streams.get(stream)?;
        Some(s.status(stream, now.max(self.clock)))
    }

    pub(crate) fn all_statuses(&self, now: u64) -> Vec<Status> {
        let now = now.max(self.clock);
        self.streams
            .iter()
            .map(|(name, s)| s.status(name, now))
            .collect()
    }

    pub(crate) fn pipeline(&self, stream: &str) -> Option<&PipelineView> {
        self.streams.get(stream).map(|s| &s.config)
    }

    pub(crate) fn demand(&self, now: u64) -> Demand {
        let now = now.max(self.clock);
        let mut demand = Demand::default();
        for stream in self.streams.values() {
            demand.raw += stream.demand(Lane::Raw, now);
            demand.compute += stream.demand(Lane::Compute, now);
        }
        (demand.warm_slots, demand.warm_target) = self.warm.capacity(now);
        demand.compute = demand.compute.saturating_sub(demand.warm_slots);
        demand
    }

    fn configure(
        &mut self,
        stream: String,
        pipeline: Pipeline,
        now: Option<u64>,
        log_index: u64,
        check_pending_routes: bool,
    ) -> Outcome<PipelineView> {
        pipeline.validate_shape()?;
        if self.restores.contains_key(&stream) {
            return Err(Problem::Conflict);
        }
        self.validate_routes(&stream, &pipeline, check_pending_routes)?;
        let now = now.map(|now| self.record_time(now));
        if let Some(s) = self.streams.get_mut(&stream) {
            if s.config.pipeline.shards != pipeline.shards {
                return Err(Problem::Conflict);
            }
            if s.config.pipeline != pipeline {
                s.invalidate_final_checkpoint();
            }
            if s.config.pipeline.idle_suspend_ms != pipeline.idle_suspend_ms {
                s.configure_job(pipeline.idle_suspend_ms.is_some());
                s.config.pipeline.idle_suspend_ms = pipeline.idle_suspend_ms;
            }
            s.config.pipeline.window_budget = pipeline.window_budget;
            s.config.pipeline.autoscale = pipeline.autoscale;
            s.config.pipeline.max_backlog_bytes = pipeline.max_backlog_bytes;
            if s.config.pipeline.max_state_bytes != pipeline.max_state_bytes {
                for shard in s.shards.values_mut() {
                    if shard.compute.blocked.as_ref().is_some_and(|blocked| {
                        blocked.limit.phase.limit(pipeline.max_state_bytes)
                            > blocked.limit.limit_bytes
                    }) {
                        if let Some(blocked) = &shard.compute.blocked
                            && shard.compute.failure.as_ref().is_some_and(|failure| {
                                failure.target == Target::Batch(blocked.seq_start)
                            })
                        {
                            shard.compute.failure = None;
                        }
                        shard.compute.blocked = None;
                    }
                }
                s.config.pipeline.max_state_bytes = pipeline.max_state_bytes;
            }
            if let Some(now) = now {
                s.schedule_rescale(
                    pipeline.parallelism,
                    now,
                    log_index,
                    &mut self.garbage,
                    &mut self.lease_tokens,
                );
            }
            if s.config.pipeline != pipeline {
                let compute_changed = s.config.pipeline.compute != pipeline.compute;
                s.compute_plan = pipeline.compute.clone().map(Arc::new);
                s.config.revision += 1;
                if compute_changed {
                    s.compute_revision = s.config.revision;
                }
                s.config.pipeline = pipeline;
            }
            return Ok(s.config.clone());
        }
        let config = PipelineView {
            revision: 1,
            pipeline,
        };
        self.streams.insert(stream, Stream::new(config.clone()));
        Ok(config)
    }

    fn rescale(
        &mut self,
        stream: &str,
        parallelism: u16,
        now: Option<u64>,
        log_index: u64,
    ) -> Outcome<PipelineView> {
        let now = now.map(|now| self.record_time(now));
        let s = self.streams.get_mut(stream).ok_or(Problem::NotFound)?;
        if parallelism == 0 || parallelism > s.config.pipeline.shards {
            return Err(Problem::Invalid);
        }
        if s.config.pipeline.parallelism != parallelism {
            s.invalidate_final_checkpoint();
        }
        if let Some(now) = now {
            s.schedule_rescale(
                parallelism,
                now,
                log_index,
                &mut self.garbage,
                &mut self.lease_tokens,
            );
        } else {
            // Preserve the original replay semantics of commands without a timestamp.
            s.config.pipeline.parallelism = parallelism;
        }
        Ok(s.config.clone())
    }

    fn prepare(&mut self, object: String, now: u64) -> Outcome<()> {
        let now = self.record_time(now);
        if self.objects.contains_key(&object)
            || self.garbage.contains(&object)
            || self.receipts.contains_key(&object)
        {
            return Err(Problem::Conflict);
        }
        let until = self.uploads.entry(object.clone()).or_insert_with(|| {
            let until = now + UPLOAD_MS;
            self.expirations.schedule(until, Expiry::Upload(object));
            until
        });
        (*until > now).then_some(()).ok_or(Problem::Expired)
    }

    fn commit(
        &mut self,
        object: String,
        parts: Vec<Part>,
        now: u64,
        log_index: u64,
        limits: CommitLimits,
    ) -> Outcome<Vec<Outcome<Receipt>>> {
        let now = self.record_time(now);
        if let Some((_, receipts)) = self.receipts.get(&object) {
            return Ok(receipts.clone());
        }
        let &until = self.uploads.get(&object).ok_or(Problem::Expired)?;
        if until <= now {
            return Err(Problem::Expired);
        }
        self.uploads.remove(&object);
        self.expirations
            .cancel(until, Expiry::Upload(object.clone()));
        let mut accepted = 0;
        let mut wakes = 0;
        let mut results = Vec::with_capacity(parts.len());
        let same_stream_no_relay = parts.first().is_some_and(|first| {
            parts
                .iter()
                .all(|p| p.relay.is_none() && p.stream == first.stream)
        });
        if same_stream_no_relay {
            let stream_name = parts[0].stream.clone();
            if let Some(stream) = self.streams.get_mut(&stream_name) {
                let has_compute = stream.config.pipeline.compute.is_some();
                let mut compute_active = if !has_compute {
                    true
                } else if stream.backlog_batches[Lane::Compute.index()] == 0
                    && stream.window_totals.count == 0
                {
                    false
                } else {
                    stream
                        .shards
                        .values()
                        .any(|shard| shard.next(Lane::Compute).is_some())
                };
                for part in parts {
                    let shard_id = part.shard;
                    let idle = has_compute && !compute_active;
                    let result = stream
                        .accept(
                            &object,
                            part,
                            now,
                            limits,
                            &mut self.window_timers,
                            &mut self.expirations,
                        )
                        .map(|(receipt, is_new)| {
                            if is_new {
                                accepted += 1;
                                if has_compute {
                                    let shard = &stream.shards[&shard_id];
                                    stream.track_input(
                                        shard_id,
                                        &shard.batches[&receipt.seq_start],
                                        &mut self.transient_objects,
                                    );
                                    if !compute_active && shard.next(Lane::Compute).is_some() {
                                        compute_active = true;
                                    }
                                }
                                stream.wake_job(WakeSource::Input, now, log_index);
                                wakes += u64::from(idle);
                            }
                            receipt
                        });
                    results.push(result);
                }
                if accepted > 0 {
                    for lane in [Lane::Raw, Lane::Compute] {
                        let idx = lane.index();
                        if !stream.in_active_lanes[idx] && stream.has_lane_work(lane) {
                            stream.in_active_lanes[idx] = true;
                            self.active_lanes[idx]
                                .insert((stream.last_claim[idx], stream_name.clone()));
                        }
                    }
                }
            } else {
                results.resize_with(parts.len(), || Err(Problem::NotFound));
            }
        } else {
            for part in parts {
                if let Some(relay) = &part.relay
                    && !self.valid_relay(relay, &part)
                {
                    let duplicate = self.streams.get(&part.stream).and_then(|stream| {
                        stream
                            .receipt(&relay_key(&relay.batch_id), part.digest, now)
                            .transpose()
                    });
                    results.push(duplicate.unwrap_or(Err(Problem::Expired)));
                    continue;
                }
                let result = self
                    .streams
                    .get_mut(&part.stream)
                    .ok_or(Problem::NotFound)
                    .and_then(|stream| {
                        let shard_id = part.shard;
                        let idle = stream.config.pipeline.compute.is_some()
                            && (stream.backlog_batches[Lane::Compute.index()] == 0
                                && stream.window_totals.count == 0
                                || !stream
                                    .shards
                                    .values()
                                    .any(|shard| shard.next(Lane::Compute).is_some()));
                        let (receipt, is_new) = stream.accept(
                            &object,
                            part,
                            now,
                            limits,
                            &mut self.window_timers,
                            &mut self.expirations,
                        )?;
                        if is_new {
                            accepted += 1;
                            if stream.config.pipeline.compute.is_some() {
                                let shard = &stream.shards[&shard_id];
                                stream.track_input(
                                    shard_id,
                                    &shard.batches[&receipt.seq_start],
                                    &mut self.transient_objects,
                                );
                            }
                            stream.wake_job(WakeSource::Input, now, log_index);
                            wakes += u64::from(idle);
                            for lane in [Lane::Raw, Lane::Compute] {
                                let idx = lane.index();
                                if !stream.in_active_lanes[idx] && stream.has_lane_work(lane) {
                                    stream.in_active_lanes[idx] = true;
                                    self.active_lanes[idx].insert((
                                        stream.last_claim[idx],
                                        receipt.stream_id.clone(),
                                    ));
                                }
                            }
                        }
                        Ok(receipt)
                    });
                results.push(result);
            }
        }
        self.warm.wake(wakes, now);
        if accepted == 0 {
            self.garbage.insert(object.clone());
        } else {
            self.objects.insert(object.clone(), accepted);
        }
        let receipt_until = now + UPLOAD_MS;
        self.expirations
            .schedule(receipt_until, Expiry::Receipt(object.clone()));
        self.receipt_expirations
            .insert((receipt_until, object.clone()));
        self.receipts
            .insert(object, (receipt_until, results.clone()));
        self.enforce_receipt_cap();
        Ok(results)
    }

    fn valid_relay(&self, relay: &RelayOrigin, part: &Part) -> bool {
        self.streams
            .get(&relay.stream)
            .and_then(|source| source.shards.get(&relay.shard))
            .and_then(|shard| shard.batches.get(&relay.seq_start))
            .is_some_and(|batch| {
                batch.raw.as_ref().and_then(Sink::stream_input)
                    == Some((
                        part.stream.as_str(),
                        part.source.as_deref().unwrap_or("input"),
                    ))
                    && batch.data.receipt.batch_id == relay.batch_id
                    && batch.data.receipt.record_count == part.records
                    && batch.data.frame.sha256 == part.frame.sha256
                    && batch.data.content_type == part.content_type
                    && batch.data.schema_version == part.schema_version
                    && batch.data.event_time_ms == part.event_time_ms
                    && batch.data.partition == part.partition
                    && part.idem.as_deref() == Some(relay_key(&relay.batch_id).as_str())
            })
    }

    fn record_time(&mut self, now: u64) -> u64 {
        self.clock = self.clock.max(now);
        self.clock
    }

    fn complete(
        &mut self,
        work: WorkId,
        now: u64,
        success: bool,
        checkpoint: Option<CheckpointUpdate>,
        state_limit: Option<StateLimit>,
        failure: Option<FailureReport>,
    ) -> Outcome<()> {
        let now = self.record_time(now);
        let stream = self
            .streams
            .get_mut(&work.stream)
            .ok_or(Problem::NotFound)?;
        let shard = stream
            .shards
            .get_mut(&work.shard)
            .ok_or(Problem::NotFound)?;
        let lease = shard
            .progress(work.lane)
            .lease
            .as_ref()
            .filter(|lease| lease.id == work.lease_id && lease.until > now)
            .ok_or(Problem::Expired)?;
        if !lease.following.is_empty() {
            return Err(Problem::Invalid);
        }
        let target = lease.target.clone();
        let elapsed = now.saturating_sub(shard.progress(work.lane).last_attempt);
        if state_limit.as_ref().is_some_and(|limit| {
            success
                || lease.checkpoint_object.is_none()
                || limit.limit_bytes != limit.phase.limit(lease.max_state_bytes)
                || limit.observed_bytes <= limit.limit_bytes
        }) {
            return Err(Problem::Invalid);
        }
        if success {
            let previous = shard
                .checkpoint_window(work.lane, &target)
                .and_then(|key| shard.windows.get(key))
                .and_then(|window| window.aggregate.as_ref());
            let valid = match (&lease.checkpoint_object, &checkpoint) {
                (None, None) => true,
                (Some(object), Some(update)) => {
                    &update.next.object == object
                        && (1..=lease.max_state_bytes).contains(&update.next.bytes)
                        && update.previous.as_deref() == previous.map(|state| state.object.as_str())
                }
                _ => false,
            };
            if !valid {
                return Err(Problem::Invalid);
            }
        }
        let reroutable = !success
            && failure
                .as_ref()
                .and_then(|report| report.delivery.as_ref())
                .is_some_and(|delivery| delivery.phase == DeliveryPhase::Sending)
            && shard.reroute_sink(work.lane, &target).is_some();
        let progress = shard.progress_mut(work.lane);
        let retired = progress.lease.take().and_then(|lease| {
            self.lease_tokens.remove(work.lane, &lease);
            lease.checkpoint_object
        });
        if !success {
            self.garbage.extend(retired);
            if let Some(mut report) = failure {
                report.reason = report
                    .reason
                    .chars()
                    .take(512)
                    .map(|ch| if ch.is_control() { ' ' } else { ch })
                    .collect();
                if let Some(delivery) = &report.delivery {
                    progress.record_delivery_failure(
                        &work,
                        &target,
                        now,
                        &report.reason,
                        delivery.clone(),
                        reroutable,
                    );
                } else {
                    progress.clear_delivery_failure(&target);
                }
                if work.lane == Lane::Compute {
                    progress.failure = Some(ComputeFailure {
                        id: work.lease_id,
                        shard: work.shard,
                        target: target.clone(),
                        failed_at: now,
                        report,
                    });
                }
            }
            if let (Some(limit), Target::Batch(seq_start)) = (state_limit, target)
                && limit.phase.limit(stream.config.pipeline.max_state_bytes) <= limit.limit_bytes
            {
                if let Some(failure) = &mut progress.failure
                    && failure.target == Target::Batch(seq_start)
                {
                    failure.report.requires_action = true;
                }
                progress.blocked = Some(BlockedCompute {
                    shard: work.shard,
                    seq_start,
                    limit,
                });
                progress.failures = 0;
                progress.retry_at = 0;
                return Ok(());
            }
            progress.failures = (progress.failures + 1).min(6);
            progress.retry_at = now + (250 << progress.failures);
            return Ok(());
        }
        self.finish(work, target, Completion::Delivered(checkpoint), elapsed)
    }

    fn finish(
        &mut self,
        work: WorkId,
        target: Target,
        completion: Completion,
        elapsed: u64,
    ) -> Outcome<()> {
        let now = self.clock;
        let stream = self
            .streams
            .get_mut(&work.stream)
            .expect("completed stream");
        let shard = stream.shards.get_mut(&work.shard).expect("completed shard");
        let progress = shard.progress_mut(work.lane);
        progress.clear_delivery_failure(&target);
        if progress
            .failure
            .as_ref()
            .is_some_and(|failure| failure.target == target)
        {
            progress.failure = None;
        }
        progress.failures = 0;
        progress.retry_at = 0;
        stream.checkpoints.dirty |= work.lane == Lane::Compute;
        let mut retired_window = None;
        let mut finished_window_input = None;
        let mut release_relay = None;
        let window_delivered =
            matches!(target, Target::Window(_)) && matches!(completion, Completion::Delivered(_));
        match target {
            Target::Batch(start) => {
                let batch = shard.batches.get_mut(&start).expect("leased batch");
                let length = batch.data.frame.length;
                if stream.config.pipeline.autoscale && !matches!(completion, Completion::Isolated) {
                    stream.rates.complete(work.lane, now, length, elapsed);
                }
                match work.lane {
                    Lane::Raw => {
                        if let Some((target, input)) =
                            batch.raw.as_ref().and_then(Sink::stream_input)
                        {
                            stream.pending_routes.remove(target, input);
                            release_relay =
                                Some((target.to_owned(), relay_key(&batch.data.receipt.batch_id)));
                        }
                        batch.raw = None;
                    }
                    Lane::Compute => {
                        let config = batch.compute.take().expect("leased compute configuration");
                        batch.delivery_sink = None;
                        if let Some(key) = &batch.window {
                            if let Completion::Staged { object, .. } = &completion {
                                let default_key = checkpoint_key(&batch.data.receipt.batch_id);
                                if &default_key != object {
                                    self.transient_objects.remove(&default_key);
                                }
                                self.transient_objects.insert(object.clone());
                            }
                            finished_window_input = Some((
                                config.window_owner(work.shard),
                                key.clone(),
                                batch.data.clone(),
                                completion,
                            ));
                        } else if config.sink.uses_outbox() {
                            let object = outbox_key(&compute_id(&batch.data.receipt.batch_id));
                            self.transient_objects.remove(&object);
                            self.garbage.insert(object);
                        }
                    }
                }
                if batch.raw.is_none() && batch.compute.is_none() {
                    let batch = shard.batches.remove(&start).expect("completed batch");
                    stream.bytes -= batch.data.frame.length;
                    let live = self
                        .objects
                        .get_mut(&batch.data.object)
                        .expect("referenced object");
                    *live -= 1;
                    if *live == 0 {
                        self.objects.remove(&batch.data.object);
                        if !self.isolated_objects.contains(&batch.data.object) {
                            self.garbage.insert(batch.data.object);
                        }
                    }
                }
                shard.progress_mut(work.lane).backlog.remove(start, length);
                stream.backlog_batches[work.lane.index()] =
                    stream.backlog_batches[work.lane.index()].saturating_sub(1);
            }
            Target::Window(key) => retired_window = Some((work.shard, key)),
        }
        if let Some((owner, key, data, completion)) = finished_window_input
            && stream.finish_window_input(
                (&work.stream, owner, &key),
                data,
                completion,
                &mut self.garbage,
                &mut self.window_timers,
            )
        {
            retired_window = Some((owner, key));
        }
        if let Some((owner, key)) = retired_window {
            let shard = stream.shards.get_mut(&owner).expect("window owner");
            let window = shard.windows.remove(&key).expect("retired window");
            shard.ready_windows.remove(&key);
            stream.window_totals.count -= 1;
            stream.window_totals.input_bytes = stream
                .window_totals
                .input_bytes
                .saturating_sub(window.bytes);
            if window_delivered && stream.config.pipeline.autoscale {
                stream
                    .rates
                    .complete(work.lane, now, window.bytes.max(1), elapsed);
            }
            if window.compute.sink.uses_outbox() {
                let object = outbox_key(&window_id(&work.stream, owner, &key));
                self.transient_objects.remove(&object);
                self.garbage.insert(object);
            }
            if let Some(checkpoint) = window.aggregate
                && !self.isolated_objects.contains(&checkpoint.object)
            {
                self.garbage.insert(checkpoint.object);
            }
            for batch in window.batches {
                self.transient_objects.remove(&batch.object);
                if !self.isolated_objects.contains(&batch.object) {
                    self.garbage.insert(batch.object);
                }
            }
        }
        if let Some((stream_name, key)) = release_relay
            && let Some(stream) = self.streams.get_mut(&stream_name)
            && let Some(entry) = stream.dedup.get_mut(&key)
        {
            let previous = entry.until;
            let next = now + DEDUP_MS;
            entry.until = next;
            stream.invalidate_final_checkpoint();
            stream.schedule_dedup_expiry(previous, next, key.clone());
            self.expirations.reschedule(
                previous,
                next,
                Expiry::Dedup {
                    stream: stream_name,
                    key,
                },
            );
        }
        self.sync_stream_activity(&work.stream);
        Ok(())
    }

    fn collect(&mut self, now: u64) -> Vec<String> {
        let now = self.record_time(now);
        self.expire(now);
        let unpinned = |key: &&String| !self.object_pinned(key);
        let keys: Vec<_> = match &self.gc_after {
            Some(after) => self
                .garbage
                .range::<String, _>((Excluded(after), Unbounded))
                .chain(self.garbage.range::<String, _>(..=after))
                .filter(unpinned)
                .take(GC_BATCH_LIMIT)
                .cloned()
                .collect(),
            None => self
                .garbage
                .iter()
                .filter(unpinned)
                .take(GC_BATCH_LIMIT)
                .cloned()
                .collect(),
        };
        self.gc_after = keys.last().cloned();
        keys
    }
}

pub fn checkpoint_key(batch_id: &str) -> String {
    format!("{WINDOW_CHECKPOINT_OBJECTS}{batch_id}")
}

fn aggregate_object(stream: &str, shard: u16, key: &str, lease_id: u64) -> String {
    format!("{AGGREGATE_OBJECTS}{stream}/{shard}/{key}/{lease_id:020}.arrow")
}

pub fn compute_id(batch_id: &str) -> String {
    format!("compute-{batch_id}")
}

pub fn window_id(stream: &str, shard: u16, key: &str) -> String {
    format!("window-{stream}-{shard}-{key}")
}

pub fn outbox_key(id: &str) -> String {
    format!("{OUTBOX_OBJECTS}{id}")
}

fn window_input<'a>(pipeline: &'a Pipeline, input: &str) -> Option<&'a serde_json::Value> {
    pipeline
        .compute
        .as_ref()
        .filter(|compute| compute.window_ms.is_some())
        .and_then(|compute| compute.input_schema((input != "input").then_some(input)))
}

impl Pipeline {
    pub fn validate_shape(&self) -> Outcome<()> {
        self.validate_shape_detailed().map_err(|_| Problem::Invalid)
    }

    pub fn validate_shape_detailed(&self) -> Result<(), String> {
        if self.shards == 0 || self.shards > MAX_SHARDS {
            return Err(format!(
                "shards must be between 1 and {MAX_SHARDS} (got {})",
                self.shards
            ));
        }
        if self.parallelism == 0 || self.parallelism > self.shards {
            return Err(format!(
                "parallelism ({}) must be between 1 and shards ({})",
                self.parallelism, self.shards
            ));
        }
        if self.raw.is_none() && self.compute.is_none() {
            return Err("at least one of raw or compute lane must be configured".into());
        }
        if self.max_backlog_bytes == 0 {
            return Err("max_backlog_bytes must be greater than 0".into());
        }
        if self.window_budget.max_open_windows == 0 || self.window_budget.max_input_bytes == 0 {
            return Err(
                "window_budget.max_open_windows and max_input_bytes must be greater than 0".into(),
            );
        }
        if self.idle_suspend_ms == Some(0) {
            return Err("idle_suspend_ms must be greater than 0 when enabled".into());
        }
        if !(MIN_STATE_BYTES..=MAX_STATE_BYTES).contains(&self.max_state_bytes) {
            return Err(format!(
                "max_state_bytes must be between {MIN_STATE_BYTES} and {MAX_STATE_BYTES} bytes (1–64 MiB)"
            ));
        }
        if let Some(compute) = &self.compute {
            if let Some(ms) = compute.window_ms
                && !(100..=86_400_000).contains(&ms)
            {
                return Err(
                    "compute.window_ms must be between 100 ms and 86,400,000 ms (24 h)".into(),
                );
            }
            if compute.window_ms.is_none()
                && (compute.incremental.is_some()
                    || !compute.inputs.is_empty()
                    || compute.event_time
                    || compute.global_window)
            {
                return Err(
                    "event_time, global_window, named inputs, and incremental aggregation require compute.window_ms".into(),
                );
            }
            if compute.incremental.is_some() && !compute.inputs.is_empty() {
                return Err(
                    "incremental aggregation requires a single input (cannot combine with compute.inputs)".into(),
                );
            }
            if compute.incremental.is_some() && compute.global_window {
                return Err(
                    "incremental aggregation cannot be combined with compute.global_window".into(),
                );
            }
        }
        Ok(())
    }
}

impl Stream {
    fn status(&self, stream: &str, now: u64) -> Status {
        let mut status = Status {
            stream_id: stream.to_owned(),
            max_state_bytes: self.config.pipeline.max_state_bytes,
            compute_blocked: Vec::new(),
            compute_failures: Vec::new(),
            delivery_failures: Vec::new(),
            isolated_compute_count: self.isolated.len(),
            job: self.job.clone(),
            revision: self.config.revision,
            high_watermark: self.high,
            raw_cursor: self.high,
            compute_cursor: self.high,
            raw_lag_bytes: 0,
            compute_lag_bytes: 0,
            wal_backlog_bytes: self.bytes,
            pending_batches: 0,
            open_windows: self.window_totals.count,
            window_budget: self.config.pipeline.window_budget,
            window_usage: WindowUsage {
                input_bytes: self.window_totals.input_bytes,
                rejected_batches: self.window_rejections,
                ..WindowUsage::default()
            },
            next_fire_ts: None,
            event_watermark_ms: self.event_watermark_ms,
            last_window_wake_ts: self.last_window_wake_ts,
            checkpoint: self.checkpoints.latest(),
            shards: self.config.pipeline.shards,
            parallelism: self.config.pipeline.parallelism,
            compute_parallelism: self
                .rescaling_from
                .unwrap_or(self.config.pipeline.parallelism),
            rescale_epoch: self.rescale_epoch,
            raw_target_slots: self.demand(Lane::Raw, now),
            compute_target_slots: self.demand(Lane::Compute, now),
            state: "suspended".to_owned(),
        };
        let mut computing = false;
        let check_windows = self.window_totals.count > 0;
        for shard in self.shards.values() {
            computing |= shard.compute.leased(now);
            status.compute_blocked.extend(shard.compute.blocked.clone());
            status
                .compute_failures
                .extend(shard.compute.failure.clone());
            status
                .delivery_failures
                .extend(shard.raw.delivery_failure.clone());
            status
                .delivery_failures
                .extend(shard.compute.delivery_failure.clone());
            status.pending_batches += shard.batches.len() + shard.omitted_batches;
            let raw = &shard.raw.backlog;
            let compute = &shard.compute.backlog;
            status.raw_cursor = status.raw_cursor.min(raw.cursor(self.high));
            status.compute_cursor = status.compute_cursor.min(compute.cursor(self.high));
            status.raw_lag_bytes += raw.bytes;
            status.compute_lag_bytes += compute.bytes;
            if check_windows && !shard.windows.is_empty() {
                let mut found_wall = false;
                for window in shard.windows.values() {
                    if !window.compute.event_time {
                        if !found_wall {
                            found_wall = true;
                            status.next_fire_ts = Some(
                                status
                                    .next_fire_ts
                                    .map_or(window.end_ms, |next| next.min(window.end_ms)),
                            );
                        }
                    } else if self
                        .event_watermark_ms
                        .is_none_or(|frontier| frontier < window.end_ms)
                    {
                        status.window_usage.waiting_for_watermark += 1;
                        if let Some(opened) = window.opened_at {
                            status.window_usage.oldest_watermark_wait_ms = status
                                .window_usage
                                .oldest_watermark_wait_ms
                                .max(now.saturating_sub(opened));
                        }
                    }
                }
            }
        }
        if self.rescaling_from.is_some() {
            status.state = "rescaling".to_owned();
        } else if (!status.compute_blocked.is_empty()
            || status
                .compute_failures
                .iter()
                .any(|failure| failure.report.requires_action))
            && status.raw_target_slots == 0
            && status.compute_target_slots == 0
        {
            status.state = "blocked".to_owned();
        } else if let Some(job) = &self.job {
            status.state = job.phase.name().to_owned();
        } else if status.pending_batches != 0 || computing {
            status.state = "active".to_owned();
        } else if status.compute_target_slots != 0 {
            status.state = "waking".to_owned();
        } else if status.open_windows != 0 {
            status.state = "waiting_for_window".to_owned();
        }
        status
    }

    fn new(config: PipelineView) -> Self {
        Self {
            compute_revision: config.revision,
            high: 0,
            bytes: 0,
            pg_queues: None,
            pg_plans: None,
            window_totals: windows::WindowTotals::default(),
            window_rejections: 0,
            shards: BTreeMap::new(),
            dedup: BTreeMap::new(),
            omitted_receipts: 0,
            dedup_expirations: BTreeSet::new(),
            rates: Rates::default(),
            last_claim: [0, 0],
            rescaling_from: None,
            rescale_epoch: 0,
            last_window_wake_ts: None,
            epoch_floor: 0,
            event_watermark_ms: None,
            job: config
                .pipeline
                .idle_suspend_ms
                .map(|_| JobSchedule::default()),
            checkpoints: checkpoints::Checkpoints::default(),
            isolated: BTreeMap::new(),
            pending_routes: PendingRoutes::default(),
            compute_plan: config.pipeline.compute.clone().map(Arc::new),
            backlog_batches: [0, 0],
            in_active_lanes: [false, false],
            config,
        }
    }

    fn has_lane_work(&self, lane: Lane) -> bool {
        self.backlog_batches[lane.index()] > 0
            || (lane == Lane::Compute
                && self.window_totals.count > 0
                && self.shards.values().any(|s| !s.ready_windows.is_empty()))
    }

    fn receipt(&self, key: &str, digest: [u8; 32], now: u64) -> Outcome<Option<Receipt>> {
        match self.dedup.get(key).filter(|entry| entry.until > now) {
            Some(entry) if entry.digest == digest => Ok(Some(entry.receipt.clone())),
            Some(_) => Err(Problem::Conflict),
            None => Ok(None),
        }
    }

    fn accept(
        &mut self,
        object: &str,
        part: Part,
        now: u64,
        limits: CommitLimits,
        window_timers: &mut WindowTimers,
        expirations: &mut Expirations,
    ) -> Outcome<(Receipt, bool)> {
        if let Some(key) = &part.idem
            && let Some(receipt) = self.receipt(key, part.digest, now)?
        {
            return Ok((receipt, false));
        }
        if self.config.revision != part.revision {
            return Err(Problem::StalePipeline);
        }
        if limits.preserve_live_receipts
            && part
                .idem
                .as_deref()
                .is_some_and(|key| self.dedup_full(key, now))
        {
            return Err(Problem::Full);
        }
        let config = &self.config.pipeline;
        if part.records == 0
            || part.shard >= config.shards
            || part.frame.length == 0
            || part.frame.offset.checked_add(part.frame.length).is_none()
            || part.frame.original_len > wal_format::MAX_PAYLOAD_BYTES as u64
            || part.source.as_deref().is_some_and(|source| {
                config
                    .compute
                    .as_ref()
                    .is_none_or(|compute| compute.input_schema(Some(source)).is_none())
            })
            || (config.raw.as_ref().and_then(Sink::stream_input).is_some()
                && part.partition.is_none())
        {
            return Err(Problem::Invalid);
        }
        let seq_end = self.high.checked_add(part.records).ok_or(Problem::Full)?;
        let bytes = self
            .bytes
            .checked_add(part.frame.length)
            .filter(|bytes| *bytes <= config.max_backlog_bytes)
            .ok_or(Problem::Full)?;
        let mut window = None;
        if let Some(compute) = &self.compute_plan
            && let Some(size) = compute.window_ms
        {
            let time = if compute.event_time {
                let time = part.event_time_ms.ok_or(Problem::Invalid)?;
                if self
                    .event_watermark_ms
                    .is_some_and(|watermark| time < watermark)
                {
                    return Err(Problem::LateEvent);
                }
                time
            } else {
                now
            };
            let start_ms = time / size * size;
            let end_ms = start_ms.checked_add(size).ok_or(Problem::Invalid)?;
            let owner = compute.window_owner(part.shard);
            let shard = self.shards.entry(owner).or_default();
            let revision = self.compute_revision.max(1);
            let key = format!("{end_ms:020}-{revision}");
            let existing = shard.windows.get(&key);
            let rows = existing
                .map_or(0, |w| w.records)
                .checked_add(part.records)
                .ok_or(Problem::Full)?;
            let window_bytes = existing
                .map_or(0, |w| w.bytes)
                .checked_add(part.frame.original_len)
                .ok_or(Problem::Full)?;
            let batches = existing.map_or(0, |w| w.accepted) + 1;
            let pending_rows = existing.map_or(0, |w| w.pending_records) + part.records;
            let pending_bytes = existing.map_or(0, |w| w.pending_bytes) + part.frame.original_len;
            let pending_batches = existing.map_or(0, |w| w.pending) + 1;
            if compute.incremental.is_some() {
                // Incremental windows fold batches into bounded aggregate state; cap only
                // unfolded pending inputs so long-lived windows do not deadlock at 512 batches.
                if pending_rows > MAX_WINDOW_ROWS
                    || pending_bytes > MAX_WINDOW_BYTES
                    || pending_batches > MAX_WINDOW_BATCHES
                {
                    return Err(Problem::Full);
                }
            } else if rows > MAX_WINDOW_ROWS
                || window_bytes > MAX_WINDOW_BYTES
                || batches > MAX_WINDOW_BATCHES
            {
                return Err(Problem::Full);
            }
            let count = self.window_totals.count + usize::from(existing.is_none());
            let input_bytes = self.window_totals.input_bytes + part.frame.original_len;
            let budget = config.window_budget;
            if limits.enforce_window_budget
                && (count > budget.max_open_windows || input_bytes > budget.max_input_bytes)
            {
                self.window_rejections = self.window_rejections.saturating_add(1);
                return Err(Problem::WindowCapacity);
            }
            if let Some(window) = existing.filter(|w| w.pending == 0) {
                if window.timer_fired {
                    shard.ready_windows.remove(&key);
                } else if window.compute.event_time {
                    shard.waiting_events.remove(&(end_ms, key.clone()));
                } else {
                    window_timers.remove(&(end_ms, part.stream.clone(), owner, key.clone()));
                }
            }
            let entry = shard.windows.entry(key.clone()).or_insert_with(|| Window {
                start_ms,
                end_ms,
                opened_at: Some(now),
                revision,
                compute: compute.clone(),
                delivery_sink: None,
                batches: Vec::new(),
                records: 0,
                bytes: 0,
                accepted: 0,
                pending: 0,
                pending_records: 0,
                pending_bytes: 0,
                aggregate: None,
                timer_fired: false,
                leased: false,
            });
            entry.records = rows;
            entry.bytes = window_bytes;
            entry.accepted = batches;
            entry.pending = pending_batches;
            entry.pending_records = pending_rows;
            entry.pending_bytes = pending_bytes;
            self.window_totals = windows::WindowTotals { count, input_bytes };
            window = Some(key);
        }

        let receipt = Receipt {
            stream_id: part.stream,
            batch_id: part.batch_id,
            seq_start: self.high + 1,
            seq_end,
            record_count: part.records,
        };
        if let Some(key) = part.idem {
            let until = if part.relay.is_some() {
                u64::MAX
            } else {
                now + DEDUP_MS
            };
            let previous = self.dedup.insert(
                key.clone(),
                Dedup {
                    until,
                    digest: part.digest,
                    receipt: receipt.clone(),
                },
            );
            let prev_until = previous.map_or(u64::MAX, |entry| entry.until);
            self.schedule_dedup_expiry(prev_until, until, key.clone());
            expirations.reschedule(
                prev_until,
                until,
                Expiry::Dedup {
                    stream: receipt.stream_id.clone(),
                    key,
                },
            );
            let evict_through = if limits.preserve_live_receipts {
                now
            } else {
                u64::MAX
            };
            self.enforce_dedup_cap(&receipt.stream_id, expirations, evict_through);
        }
        let shard = self.shards.entry(part.shard).or_default();
        let config = &self.config.pipeline;
        if config.raw.is_some() {
            shard
                .raw
                .backlog
                .insert(receipt.seq_start, part.frame.length);
            self.backlog_batches[Lane::Raw.index()] += 1;
        }
        if config.compute.is_some() {
            shard
                .compute
                .backlog
                .insert(receipt.seq_start, part.frame.length);
            self.backlog_batches[Lane::Compute.index()] += 1;
        }
        if let Some((target, input)) = config.raw.as_ref().and_then(Sink::stream_input) {
            self.pending_routes.insert(target, input);
        }
        shard.batches.insert(
            receipt.seq_start,
            Pending {
                data: Data {
                    object: object.to_owned(),
                    frame: part.frame,
                    receipt: receipt.clone(),
                    content_type: part.content_type,
                    schema_version: part.schema_version,
                    event_time_ms: part.event_time_ms,
                    source: part.source,
                    partition: part.partition,
                },
                raw: config.raw.clone(),
                compute: self.compute_plan.clone(),
                delivery_sink: None,
                window,
                leased: false,
            },
        );
        self.checkpoints.dirty |= config.compute.is_some();
        self.high = seq_end;
        if config.autoscale {
            let added = bytes - self.bytes;
            if config.raw.is_some() {
                self.rates.ingest(Lane::Raw, now, added);
            }
            if config.compute.is_some() {
                self.rates.ingest(Lane::Compute, now, added);
            }
        }
        self.bytes = bytes;
        Ok((receipt, true))
    }
}

impl Progress {
    fn leased(&self, now: u64) -> bool {
        self.lease.as_ref().is_some_and(|lease| lease.until > now)
    }
}

impl Backlog {
    fn cursor(&self, high: u64) -> u64 {
        self.sequences.front().map_or(high, |start| start - 1)
    }

    fn insert(&mut self, start: u64, bytes: u64) {
        debug_assert!(
            self.sequences
                .back()
                .is_none_or(|previous| *previous < start)
        );
        self.sequences.push_back(start);
        self.bytes += bytes;
    }

    fn remove(&mut self, start: u64, bytes: u64) {
        // Only the committed prefix of each lane can leave its backlog.
        let removed = self.sequences.pop_front();
        debug_assert_eq!(removed, Some(start));
        self.bytes -= bytes;
    }
}

impl Shard {
    fn checkpoint_window(&self, lane: Lane, target: &Target) -> Option<&str> {
        let (Lane::Compute, Target::Batch(start)) = (lane, target) else {
            return None;
        };
        let batch = self.batches.get(start)?;
        batch.compute.as_ref()?.incremental.as_ref()?;
        batch.window.as_deref()
    }

    fn progress(&self, lane: Lane) -> &Progress {
        match lane {
            Lane::Raw => &self.raw,
            Lane::Compute => &self.compute,
        }
    }

    fn progress_mut(&mut self, lane: Lane) -> &mut Progress {
        match lane {
            Lane::Raw => &mut self.raw,
            Lane::Compute => &mut self.compute,
        }
    }

    fn next(&self, lane: Lane) -> Option<Target> {
        if self
            .progress(lane)
            .failure
            .as_ref()
            .is_some_and(|failure| failure.report.requires_action)
        {
            return None;
        }
        if lane == Lane::Compute
            && let Some(key) = self.ready_windows.first()
        {
            return Some(Target::Window(key.clone()));
        }
        if self.progress(lane).blocked.is_some() {
            return None;
        }
        self.progress(lane)
            .backlog
            .sequences
            .front()
            .copied()
            .map(Target::Batch)
    }

    fn work(&self, stream: &str, shard: u16, lane: Lane, lease: &Lease) -> Option<Work> {
        let task = match &lease.target {
            Target::Batch(start) => {
                let batch = self.batches.get(start)?;
                match lane {
                    Lane::Raw => Task::Raw {
                        data: batch.data.clone(),
                        sink: batch.raw.clone()?,
                    },
                    Lane::Compute => {
                        let config = batch.compute.as_deref()?.clone();
                        if config.incremental.is_some() {
                            let key = batch.window.as_ref()?;
                            Task::Incremental {
                                data: batch.data.clone(),
                                config,
                                object: lease.checkpoint_object.clone()?,
                                previous: self.windows.get(key)?.aggregate.clone(),
                                max_state_bytes: lease.max_state_bytes,
                            }
                        } else {
                            Task::Compute {
                                data: batch.data.clone(),
                                config,
                                window: batch.window.is_some(),
                                delivery_sink: batch.delivery_sink.clone(),
                            }
                        }
                    }
                }
            }
            Target::Window(key) => Task::Window {
                key: key.clone(),
                window: self.windows.get(key)?.clone(),
            },
        };
        Some(Work {
            stream: stream.to_owned(),
            shard,
            lane,
            lease_id: lease.id,
            task,
            following: lease
                .following
                .iter()
                .map(|seq| self.batches[seq].data.clone())
                .collect(),
            fresh: false,
        })
    }
}

#[cfg(test)]
mod tests;
