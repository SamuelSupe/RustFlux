use super::*;
use anyhow::{Context, Result};

// Stored with the stream header in the same transaction as its batch rows.
// A projected write loads both lane heads and at least one successor past
// any prefix it can retire. Only the unloaded counts and bytes carry over.
#[derive(Default, Deserialize, Serialize)]
pub(super) struct QueueSummary {
    pending: usize,
    bytes: [u64; 2],
    first: [Option<u64>; 2],
}

impl Stream {
    pub(super) fn store_queues(&mut self) {
        if self.bytes == 0 {
            self.pg_queues = None;
        }
        let Some(mut queues) = self.pg_queues.take() else {
            return;
        };
        for (&id, shard) in &self.shards {
            if shard.batches.is_empty() {
                if queues.remove(&id).is_some_and(|queue| queue.pending != 0) {
                    return;
                }
                continue;
            }
            let queue = queues.entry(id).or_default();
            queue.pending += shard.batches.len();
            for lane in [Lane::Raw, Lane::Compute] {
                let backlog = &shard.progress(lane).backlog;
                queue.bytes[lane.index()] += backlog.bytes;
                queue.first[lane.index()] = backlog.sequences.front().copied();
                // Never publish a cursor for which the projection omitted the successor.
                // Leaving out the summary makes readers reload the real batches.
                if queue.bytes[lane.index()] != 0 && queue.first[lane.index()].is_none() {
                    return;
                }
            }
        }
        self.pg_queues = Some(queues);
    }
}

impl Catalog {
    pub(crate) fn pg_prepare_queues(&mut self, bounded: bool) -> Result<()> {
        for stream in self.streams.values_mut() {
            if !bounded || stream.bytes == 0 {
                stream.pg_queues = Some(BTreeMap::new());
            } else if let Some(queues) = &mut stream.pg_queues {
                for (&id, queue) in queues {
                    let shard = stream.shards.get(&id).context("missing queue shard")?;
                    queue.pending = queue
                        .pending
                        .checked_sub(shard.batches.len())
                        .context("inconsistent queue count")?;
                    for lane in [Lane::Raw, Lane::Compute] {
                        let bytes = &mut queue.bytes[lane.index()];
                        *bytes = bytes
                            .checked_sub(shard.progress(lane).backlog.bytes)
                            .context("inconsistent queue length")?;
                    }
                }
            } else {
                // A pre-summary writer may have left a nonempty queue. Upgrade
                // only once the projection accounts for every stored byte.
                let visible = stream
                    .shards
                    .values()
                    .flat_map(|s| s.batches.values())
                    .map(|b| b.data.frame.length)
                    .sum::<u64>();
                if visible == stream.bytes {
                    stream.pg_queues = Some(BTreeMap::new());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn pg_legacy_queues(&self) -> Vec<&str> {
        self.streams
            .iter()
            .filter(|(_, stream)| stream.bytes != 0 && stream.pg_queues.is_none())
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// Read-only projection for status and scaling. Never use these synthetic
    /// heads to issue work or to construct a checkpoint.
    pub(crate) fn pg_load_queue_summaries(&mut self) -> Result<()> {
        for stream in self.streams.values_mut() {
            let Some(queues) = stream.pg_queues.take() else {
                continue;
            };
            for (id, queue) in queues {
                let shard = stream.shards.get_mut(&id).context("missing queue shard")?;
                shard.omitted_batches = queue.pending;
                for lane in [Lane::Raw, Lane::Compute] {
                    let backlog = &mut shard.progress_mut(lane).backlog;
                    backlog.bytes = queue.bytes[lane.index()];
                    backlog.sequences.extend(queue.first[lane.index()]);
                }
            }
        }
        Ok(())
    }
}
