use super::*;

#[derive(Deserialize, Serialize)]
pub(super) struct RerouteReceipt {
    id: u64,
    request: DeliveryReroute,
    count: usize,
}

impl Catalog {
    pub(super) fn reroute_delivery(
        &mut self,
        stream_id: &str,
        shard_id: u16,
        lane: Lane,
        id: u64,
        request: DeliveryReroute,
        now: u64,
    ) -> Outcome<usize> {
        let now = self.record_time(now);
        if !request.accept_duplicate_risk || request.sink.stream_input().is_some() {
            return Err(Problem::Invalid);
        }
        let stream = self.streams.get_mut(stream_id).ok_or(Problem::NotFound)?;
        let shard = stream.shards.get_mut(&shard_id).ok_or(Problem::Conflict)?;
        let progress = shard.progress(lane);
        if let Some(receipt) = progress
            .last_reroute
            .as_ref()
            .filter(|receipt| receipt.id == id)
        {
            return if receipt.request == request {
                Ok(receipt.count)
            } else {
                Err(Problem::Conflict)
            };
        }
        let target = progress
            .delivery_failure
            .as_ref()
            .filter(|failure| failure.id == id && failure.reroutable)
            .map(|failure| failure.target.clone())
            .ok_or(Problem::Conflict)?;
        let source = shard
            .reroute_sink(lane, &target)
            .ok_or(Problem::Conflict)?
            .clone();
        if source == request.sink {
            return Err(Problem::Invalid);
        }
        let active = progress.lease.as_ref().filter(|lease| lease.until > now);
        let count = match (&target, &request.scope) {
            (Target::Batch(anchor), DeliveryScope::Batches { seq_start, seq_end })
                if *seq_start > 0
                    && seq_start <= anchor
                    && anchor <= seq_end
                    && *seq_end <= stream.high =>
            {
                let first = shard
                    .batches
                    .range(..=*seq_start)
                    .next_back()
                    .map_or(*seq_start, |(&start, _)| start);
                let mut affected = Vec::new();
                for (&start, batch) in shard.batches.range(first..=*seq_end) {
                    let end = batch.data.receipt.seq_end;
                    if end < *seq_start || batch.reroute_sink(lane) != Some(&source) {
                        continue;
                    }
                    if start < *seq_start
                        || end > *seq_end
                        || (lane == Lane::Compute && batch.window.is_some())
                    {
                        return Err(Problem::InvalidDeliveryScope);
                    }
                    if active.is_some_and(|lease| {
                        lease.target == Target::Batch(start) || lease.following.contains(&start)
                    }) {
                        return Err(Problem::DeliveryInFlight);
                    }
                    affected.push(start);
                }
                for start in &affected {
                    let batch = shard.batches.get_mut(start).expect("selected batch");
                    match lane {
                        Lane::Raw => batch.raw = Some(request.sink.clone()),
                        Lane::Compute => batch.delivery_sink = Some(request.sink.clone()),
                    }
                }
                affected.len()
            }
            (Target::Window(anchor), DeliveryScope::Window { key })
                if lane == Lane::Compute && anchor == key =>
            {
                if active.is_some_and(|lease| lease.target == target) {
                    return Err(Problem::DeliveryInFlight);
                }
                shard
                    .windows
                    .get_mut(key)
                    .ok_or(Problem::Conflict)?
                    .delivery_sink = Some(request.sink.clone());
                1
            }
            _ => return Err(Problem::InvalidDeliveryScope),
        };
        let progress = shard.progress_mut(lane);
        progress.clear_delivery_failure(&target);
        if progress
            .failure
            .as_ref()
            .is_some_and(|failure| failure.target == target && !failure.report.requires_action)
        {
            progress.failure = None;
        }
        progress.failures = 0;
        progress.retry_at = 0;
        progress.last_reroute = Some(RerouteReceipt { id, request, count });
        stream.checkpoints.dirty |= lane == Lane::Compute;
        Ok(count)
    }
}

impl Shard {
    pub(super) fn reroute_sink(&self, lane: Lane, target: &Target) -> Option<&Sink> {
        match target {
            Target::Batch(start) => {
                let batch = self.batches.get(start)?;
                if lane == Lane::Compute && batch.window.is_some() {
                    return None;
                }
                batch.reroute_sink(lane)
            }
            Target::Window(key) if lane == Lane::Compute => {
                let window = self
                    .windows
                    .get(key)
                    .filter(|w| w.compute.sink.uses_outbox())?;
                Some(
                    window
                        .delivery_sink
                        .as_ref()
                        .unwrap_or(&window.compute.sink),
                )
            }
            _ => None,
        }
    }
}

impl Pending {
    fn reroute_sink(&self, lane: Lane) -> Option<&Sink> {
        match lane {
            Lane::Raw => self
                .raw
                .as_ref()
                .filter(|sink| sink.stream_input().is_none()),
            Lane::Compute => {
                // Only the original outbox-backed plan has a durable payload independent of its destination.
                let compute = self
                    .compute
                    .as_ref()
                    .filter(|plan| plan.sink.uses_outbox())?;
                Some(self.delivery_sink.as_ref().unwrap_or(&compute.sink))
            }
        }
    }
}

impl Progress {
    pub(super) fn clear_delivery_failure(&mut self, target: &Target) {
        if self
            .delivery_failure
            .as_ref()
            .is_some_and(|failure| &failure.target == target)
        {
            self.delivery_failure = None;
        }
    }

    pub(super) fn record_delivery_failure(
        &mut self,
        work: &WorkId,
        target: &Target,
        now: u64,
        reason: &str,
        delivery: DeliveryReport,
        reroutable: bool,
    ) {
        let id = self
            .delivery_failure
            .as_ref()
            .filter(|last| &last.target == target && last.delivery.phase == delivery.phase)
            .map_or(work.lease_id, |last| last.id);
        self.delivery_failure = Some(DeliveryFailure {
            id,
            lane: work.lane,
            shard: work.shard,
            target: target.clone(),
            failed_at: now,
            reason: reason.to_owned(),
            reroutable,
            delivery,
        });
    }
}
