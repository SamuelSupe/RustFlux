use super::*;

impl Catalog {
    pub(crate) fn isolation(&self, stream: &str, failure_id: u64) -> Option<&Isolation> {
        self.streams.get(stream)?.isolated.get(&failure_id)
    }

    pub(crate) fn isolations(&self, stream: &str) -> Option<Vec<Isolation>> {
        let stream = self.streams.get(stream)?;
        Some(stream.isolated.values().cloned().collect())
    }

    pub(super) fn delete_isolation(&mut self, name: &str, failure_id: u64) -> Outcome<()> {
        let stream = self.streams.get_mut(name).ok_or(Problem::NotFound)?;
        let removed = stream
            .isolated
            .remove(&failure_id)
            .ok_or(Problem::NotFound)?;
        stream.checkpoints.dirty = true;
        stream.invalidate_final_checkpoint();
        let mut released = HashSet::new();
        pin_inputs(&removed.input, &mut released);
        self.rebuild_isolated_objects();
        for object in released {
            let referenced = self.isolated_objects.contains(&object)
                || self.objects.contains_key(&object)
                || self.transient_objects.contains(&object)
                || self.uploads.contains_key(&object)
                || self.streams.values().any(|stream| {
                    stream.shards.values().any(|shard| {
                        shard
                            .windows
                            .values()
                            .any(|w| w.aggregate.as_ref().is_some_and(|a| a.object == object))
                    })
                });
            if !referenced {
                self.garbage.insert(object);
            }
        }
        Ok(())
    }

    pub(super) fn object_pinned(&self, key: &str) -> bool {
        self.manifest_pins.contains_key(key) || self.isolated_objects.contains(key)
    }

    pub(super) fn rebuild_isolated_objects(&mut self) {
        self.isolated_objects.clear();
        for isolation in self
            .streams
            .values()
            .flat_map(|stream| stream.isolated.values())
        {
            pin_inputs(&isolation.input, &mut self.isolated_objects);
        }
    }

    pub(super) fn recover_compute(
        &mut self,
        name: String,
        shard_id: u16,
        failure_id: u64,
        recovery: ComputeRecovery,
        now: u64,
    ) -> Outcome<()> {
        let now = self.record_time(now);
        let stream = self.streams.get_mut(&name).ok_or(Problem::NotFound)?;
        if let Some(isolation) = stream.isolated.get(&failure_id) {
            return (isolation.failure.shard == shard_id
                && matches!(recovery, ComputeRecovery::Isolate))
            .then_some(())
            .ok_or(Problem::Conflict);
        }
        let shard = stream.shards.get_mut(&shard_id).ok_or(Problem::NotFound)?;
        if let ComputeRecovery::Retry { revision } = recovery
            && shard.compute.last_retry == Some((failure_id, revision))
        {
            return Ok(());
        }
        let failure = shard
            .compute
            .failure
            .as_ref()
            .filter(|failure| failure.id == failure_id && failure.report.requires_action)
            .filter(|_| !shard.compute.leased(now))
            .ok_or(Problem::Conflict)?
            .clone();

        match recovery {
            ComputeRecovery::Retry { revision } => {
                if stream.config.revision != revision {
                    return Err(Problem::StalePipeline);
                }
                let plan = stream.compute_plan.as_ref().ok_or(Problem::Conflict)?;
                shard.repair(&failure.target, plan)?;
                shard.compute.last_retry = Some((failure_id, revision));
                stream.checkpoints.dirty = true;
                shard.compute.failure = None;
                shard.compute.blocked = None;
                shard.compute.retry_at = 0;
                shard.compute.failures = 0;
                Ok(())
            }
            ComputeRecovery::Isolate => {
                let input = match &failure.target {
                    Target::Batch(seq) => {
                        if shard.compute.backlog.sequences.front() != Some(seq) {
                            return Err(Problem::Conflict);
                        }
                        let data = shard
                            .batches
                            .get(seq)
                            .ok_or(Problem::Conflict)?
                            .data
                            .clone();
                        IsolatedInput::Batch { data }
                    }
                    Target::Window(key) => {
                        let window = shard
                            .windows
                            .get(key)
                            .filter(|window| window.pending == 0)
                            .ok_or(Problem::Conflict)?
                            .clone();
                        IsolatedInput::Window { window }
                    }
                };
                pin_inputs(&input, &mut self.isolated_objects);
                let target = failure.target.clone();
                stream.isolated.insert(
                    failure_id,
                    Isolation {
                        failure,
                        isolated_at: now,
                        input,
                    },
                );
                shard.compute.blocked = None;
                self.finish(
                    WorkId {
                        stream: name,
                        shard: shard_id,
                        lane: Lane::Compute,
                        lease_id: failure_id,
                    },
                    target,
                    Completion::Isolated,
                    0,
                )
            }
        }
    }
}

impl Shard {
    fn repair(&mut self, target: &Target, plan: &Arc<Compute>) -> Outcome<()> {
        let compatible = |old: &Compute| {
            old.schema == plan.schema
                && old.inputs == plan.inputs
                && old.window_ms == plan.window_ms
                && old.event_time == plan.event_time
                && old.global_window == plan.global_window
                && old.sink == plan.sink
                && old.incremental.is_some() == plan.incremental.is_some()
        };
        let window_key = match target {
            Target::Batch(seq) => {
                let batch = self.batches.get_mut(seq).ok_or(Problem::Conflict)?;
                if !batch.compute.as_deref().is_some_and(compatible) {
                    return Err(Problem::Conflict);
                }
                let Some(key) = batch.window.as_ref() else {
                    batch.compute = Some(plan.clone());
                    return Ok(());
                };
                key
            }
            Target::Window(key) => key,
        };
        let window = self.windows.get_mut(window_key).ok_or(Problem::Conflict)?;
        if !compatible(&window.compute)
            || (matches!(target, Target::Window(_))
                && window.aggregate.is_some()
                && (window.compute.incremental != plan.incremental
                    || window.compute.stages != plan.stages))
        {
            return Err(Problem::Conflict);
        }
        window.compute = plan.clone();
        let window_key = window_key.clone();
        for batch in self.batches.values_mut() {
            if batch.compute.is_some() && batch.window.as_deref() == Some(window_key.as_str()) {
                batch.compute = Some(plan.clone());
            }
        }
        Ok(())
    }
}

pub(super) fn pin_inputs(input: &IsolatedInput, keys: &mut HashSet<String>) {
    match input {
        IsolatedInput::Batch { data } => {
            keys.insert(data.object.clone());
        }
        IsolatedInput::Window { window } => {
            keys.extend(window.batches.iter().map(|batch| batch.object.clone()));
            keys.extend(window.aggregate.iter().map(|state| state.object.clone()));
        }
    }
}
