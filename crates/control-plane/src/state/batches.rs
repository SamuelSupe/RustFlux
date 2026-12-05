use super::*;

pub(super) const MAX_BATCHES: usize = 16;
const MAX_BYTES: u64 = 1024 * 1024;

impl Shard {
    pub(super) fn batch_suffix(&self, lane: Lane, target: &Target) -> Vec<u64> {
        let Target::Batch(start) = target else {
            return Vec::new();
        };
        let first = &self.batches[start];
        if lane == Lane::Raw && first.raw.as_ref().and_then(Sink::stream_input).is_some() {
            return Vec::new();
        }
        let mut bytes = first.data.frame.original_len;
        let mut result = Vec::new();
        for seq in self
            .progress(lane)
            .backlog
            .sequences
            .iter()
            .take(MAX_BATCHES)
            .skip(1)
        {
            let next = &self.batches[seq];
            bytes = bytes.saturating_add(next.data.frame.original_len);
            if bytes > MAX_BYTES {
                break;
            }
            let compatible = match lane {
                Lane::Raw => first.raw == next.raw,
                Lane::Compute => {
                    first.window == next.window
                        && first.delivery_sink == next.delivery_sink
                        && first.compute == next.compute
                }
            };
            if !compatible {
                break;
            }
            result.push(*seq);
        }
        result
    }
}

impl Catalog {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_prefix(
        &mut self,
        work: WorkId,
        delivered: usize,
        failure: Option<FailureReport>,
        now: u64,
        checkpoint: Option<CheckpointUpdate>,
        state_limit: Option<StateLimit>,
        staged_object: Option<String>,
        staged_offsets: Vec<u64>,
    ) -> Outcome<()> {
        let now = self.record_time(now);
        let shard = self
            .streams
            .get_mut(&work.stream)
            .and_then(|stream| stream.shards.get_mut(&work.shard))
            .ok_or(Problem::NotFound)?;
        let (first, total, has_checkpoint, max_state_bytes, checkpoint_object) = {
            let lease = shard
                .progress(work.lane)
                .lease
                .as_ref()
                .filter(|lease| lease.id == work.lease_id && lease.until > now)
                .ok_or(Problem::Expired)?;
            let Target::Batch(first) = lease.target else {
                return Err(Problem::Invalid);
            };
            (
                first,
                1 + lease.following.len(),
                lease.checkpoint_object.is_some(),
                lease.max_state_bytes,
                lease.checkpoint_object.clone(),
            )
        };
        let reported = delivered
            .checked_add(usize::from(failure.is_some()))
            .ok_or(Problem::Invalid)?;
        if total == 1 || reported == 0 || reported > total {
            return Err(Problem::Invalid);
        }
        if state_limit.as_ref().is_some_and(|limit| {
            failure.is_none()
                || !has_checkpoint
                || limit.limit_bytes != limit.phase.limit(max_state_bytes)
                || limit.observed_bytes <= limit.limit_bytes
        }) {
            return Err(Problem::Invalid);
        }
        let staged = match (&staged_object, staged_offsets.is_empty()) {
            (None, true) => None,
            (Some(object), false) => {
                if work.lane != Lane::Compute
                    || failure.is_some()
                    || checkpoint.is_some()
                    || state_limit.is_some()
                    || has_checkpoint
                    || staged_offsets.len() != delivered
                {
                    return Err(Problem::Invalid);
                }
                let first_batch = shard.batches.get(&first).ok_or(Problem::Invalid)?;
                let expected_object = checkpoint_key(&first_batch.data.receipt.batch_id);
                if first_batch.window.is_none() || object != &expected_object {
                    return Err(Problem::Invalid);
                }
                Some(object.clone())
            }
            _ => return Err(Problem::Invalid),
        };
        if failure.is_none() {
            let previous = shard
                .checkpoint_window(work.lane, &Target::Batch(first))
                .and_then(|key| shard.windows.get(key))
                .and_then(|window| window.aggregate.as_ref());
            let valid = match (&checkpoint_object, &checkpoint) {
                (None, None) => true,
                (Some(object), Some(update)) => {
                    &update.next.object == object
                        && (1..=max_state_bytes).contains(&update.next.bytes)
                        && update.previous.as_deref() == previous.map(|state| state.object.as_str())
                }
                _ => false,
            };
            if !valid {
                return Err(Problem::Invalid);
            }
        } else if checkpoint.is_some() {
            return Err(Problem::Invalid);
        }

        // Validate the whole prefix before changing any cursor.
        let progress = shard.progress_mut(work.lane);
        let lease = progress.lease.as_mut().expect("validated lease");
        let last = if reported == 1 {
            first
        } else {
            lease.following[reported - 2]
        };
        let targets: Vec<u64> = std::iter::once(first)
            .chain(std::mem::take(&mut lease.following))
            .take(reported - 1)
            .collect();
        lease.target = Target::Batch(last);
        let elapsed = now.saturating_sub(progress.last_attempt) / reported as u64;
        progress.last_attempt = now.saturating_sub(elapsed);

        for (index, seq) in targets.into_iter().enumerate() {
            let completion = if let Some(object) = &staged {
                Completion::Staged {
                    object: object.clone(),
                    offset: staged_offsets[index],
                }
            } else if checkpoint.is_some() {
                Completion::Folded
            } else {
                Completion::Delivered(None)
            };
            self.finish(work.clone(), Target::Batch(seq), completion, elapsed)?;
        }
        if let Some(object) = staged {
            let shard = self
                .streams
                .get_mut(&work.stream)
                .and_then(|stream| stream.shards.get_mut(&work.shard))
                .expect("validated shard");
            let progress = shard.progress_mut(work.lane);
            if let Some(retired) = progress.lease.take() {
                self.lease_tokens.remove(work.lane, &retired);
            }
            return self.finish(
                work,
                Target::Batch(last),
                Completion::Staged {
                    object,
                    offset: staged_offsets[reported - 1],
                },
                elapsed,
            );
        }
        self.complete(
            work,
            now,
            failure.is_none(),
            checkpoint,
            state_limit,
            failure,
        )
    }
}
