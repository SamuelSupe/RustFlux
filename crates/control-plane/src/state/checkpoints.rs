use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{Catalog, JobPhase, JobSchedule, Shard, Stream};
use crate::{
    MANIFEST_OBJECTS, Manifest, ManifestRef, Outcome, PendingInput, Problem, RecoveryPoint,
    ShardCheckpoint, manifest_key,
};

const CHECKPOINT_INTERVAL_MS: u64 = 5_000;

#[derive(Default, Deserialize, Serialize)]
pub(super) struct Checkpoints {
    pub(super) dirty: bool,
    pending: Option<Arc<Manifest>>,
    published: Option<Published>,
}

#[derive(Deserialize, Serialize)]
struct Published {
    reference: ManifestRef,
    objects: BTreeSet<String>,
}

impl Published {
    fn new(manifest: &Manifest, sha256: [u8; 32]) -> Self {
        Self {
            reference: ManifestRef {
                epoch: manifest.epoch,
                object: manifest_key(&manifest.stream_id, manifest.epoch),
                captured_at: manifest.captured_at,
                high_watermark: manifest.high_watermark,
                raw_cursor: manifest.raw_cursor,
                compute_cursor: manifest.compute_cursor,
                next_fire_ts: manifest.next_fire_ts,
                sha256,
            },
            objects: manifest.objects(),
        }
    }
}

impl Checkpoints {
    pub(super) fn pg_references(&self, name: &str) -> (BTreeSet<String>, Vec<String>) {
        let mut pins = BTreeSet::new();
        let mut manifests = Vec::new();
        if let Some(pending) = &self.pending {
            pins.extend(pending.objects());
            manifests.push(manifest_key(name, pending.epoch));
        }
        if let Some(published) = &self.published {
            pins.extend(published.objects.iter().cloned());
            manifests.push(manifest_key(name, published.reference.epoch));
        }
        (pins, manifests)
    }

    pub(super) fn latest(&self) -> Option<ManifestRef> {
        self.published
            .as_ref()
            .map(|published| published.reference.clone())
    }
}

impl Catalog {
    pub(crate) fn checkpoint_due(&self, now: u64) -> bool {
        let now = now.max(self.clock);
        self.streams
            .values()
            .any(|stream| stream.checkpoint_due(now))
    }

    pub(super) fn checkpoint_barrier(&mut self, now: u64, log_index: u64, compact: bool) {
        let now = self.record_time(now);
        for (name, stream) in &mut self.streams {
            if stream.checkpoint_due(now) {
                let epoch = stream.epoch(log_index);
                let final_cut = stream.needs_final_checkpoint();
                let mut manifest = stream.checkpoint(name, now, epoch, final_cut);
                if compact {
                    manifest.version = 2;
                }
                pin(&mut self.manifest_pins, manifest.objects());
                stream.checkpoints.pending = Some(Arc::new(manifest));
                stream.checkpoints.dirty = false;
                if final_cut {
                    stream.capture_final_checkpoint(epoch);
                }
            }
        }
    }

    pub(crate) fn pending_manifest_streams(&self) -> Vec<String> {
        self.streams
            .iter()
            .filter(|(_, stream)| stream.checkpoints.pending.is_some())
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(crate) fn pending_manifest(&self, stream: &str) -> Option<&Arc<Manifest>> {
        self.streams.get(stream)?.checkpoints.pending.as_ref()
    }

    pub(super) fn publish_manifest(
        &mut self,
        stream: &str,
        epoch: u64,
        sha256: [u8; 32],
    ) -> Outcome<()> {
        let state = self.streams.get_mut(stream).ok_or(Problem::NotFound)?;
        let checkpoints = &mut state.checkpoints;
        if let Some(published) = &checkpoints.published
            && published.reference.epoch == epoch
        {
            return (published.reference.sha256 == sha256)
                .then_some(())
                .ok_or(Problem::Conflict);
        }
        let manifest = checkpoints
            .pending
            .take_if(|pending| pending.epoch == epoch)
            .ok_or(Problem::Expired)?;
        let published = Published::new(&manifest, sha256);
        if let Some(previous) = checkpoints.published.replace(published) {
            self.garbage.insert(previous.reference.object);
            unpin(&mut self.manifest_pins, previous.objects);
        }
        state.finish_final_checkpoint(epoch, true);
        Ok(())
    }

    pub(super) fn reject_manifest(&mut self, stream: &str, epoch: u64) -> Outcome<()> {
        let state = self.streams.get_mut(stream).ok_or(Problem::NotFound)?;
        let checkpoints = &mut state.checkpoints;
        let pending = checkpoints
            .pending
            .take_if(|pending| pending.epoch == epoch)
            .ok_or(Problem::Expired)?;
        self.garbage.insert(manifest_key(stream, epoch));
        unpin(&mut self.manifest_pins, pending.objects());
        checkpoints.dirty = true;
        state.finish_final_checkpoint(epoch, false);
        Ok(())
    }

    pub(super) fn restore_stream(
        &mut self,
        mut manifest: Manifest,
        sha256: [u8; 32],
    ) -> Outcome<()> {
        let name = &manifest.stream_id;
        if let Some(stream) = self.streams.get(name) {
            return stream
                .checkpoints
                .latest()
                .is_some_and(|latest| latest.epoch == manifest.epoch && latest.sha256 == sha256)
                .then_some(())
                .ok_or(Problem::Conflict);
        }
        let recovery = manifest.recovery.as_ref().ok_or(Problem::Invalid)?;
        recovery.pipeline.pipeline.validate_shape()?;
        let compute_revision = recovery
            .compute_revision
            .unwrap_or(recovery.pipeline.revision);
        if !matches!(manifest.version, 1 | 2)
            || !(1..=recovery.pipeline.revision).contains(&compute_revision)
            || manifest.epoch > i64::MAX as u64
            || manifest.raw_cursor != Some(manifest.high_watermark)
            || manifest.compute_cursor != manifest.high_watermark
            || recovery.pipeline.pipeline.idle_suspend_ms.is_none()
            || manifest.shards.iter().any(|(&id, shard)| {
                id >= recovery.pipeline.pipeline.shards
                    || shard.compute_cursor != manifest.high_watermark
                    || !shard.pending_inputs.is_empty()
                    || shard
                        .windows
                        .values()
                        .any(|window| window.pending != 0 || window.timer_fired)
            })
        {
            return Err(Problem::Invalid);
        }
        self.validate_routes(name, &recovery.pipeline.pipeline, true)?;
        let published = Published::new(&manifest, sha256);
        let recovery = manifest.recovery.take().expect("validated recovery point");
        let mut stream = Stream::new(recovery.pipeline);
        stream.compute_revision = compute_revision;
        stream.high = manifest.high_watermark;
        stream.epoch_floor = manifest.epoch;
        stream.dedup = recovery.dedup;
        stream.isolated = recovery.isolated;
        stream.event_watermark_ms = recovery.event_watermark_ms;
        stream.last_window_wake_ts = recovery.last_window_wake_ts;
        stream.job = Some(JobSchedule {
            phase: JobPhase::Suspended {
                checkpoint_epoch: manifest.epoch,
            },
            last_wake: recovery.last_wake,
        });
        stream.shards = manifest
            .shards
            .into_iter()
            .map(|(id, shard)| {
                (
                    id,
                    Shard {
                        windows: shard.windows,
                        ..Shard::default()
                    },
                )
            })
            .collect();
        stream.checkpoints.published = Some(published);
        self.streams.insert(manifest.stream_id, stream);
        self.rebuild_indexes();
        Ok(())
    }

    pub(crate) fn rebuild_manifest_pins(&mut self) {
        self.manifest_pins.clear();
        for stream in self.streams.values() {
            if let Some(pending) = &stream.checkpoints.pending {
                pin(&mut self.manifest_pins, pending.objects());
            }
            if let Some(published) = &stream.checkpoints.published {
                pin(&mut self.manifest_pins, published.objects.iter().cloned());
            }
        }
    }

    pub(super) fn manifest_orphan(&self, key: &str) -> bool {
        let Some((stream, file)) = key
            .strip_prefix(MANIFEST_OBJECTS)
            .and_then(|path| path.split_once('/'))
        else {
            return false;
        };
        let Some(epoch) = file
            .strip_suffix(".json")
            .filter(|id| id.len() == 20)
            .and_then(|id| id.parse::<u64>().ok())
        else {
            return false;
        };
        if self
            .restores
            .get(stream)
            .is_some_and(|restore| restore.source.epoch == epoch)
        {
            return false;
        }
        self.streams.get(stream).is_none_or(|stream| {
            let checkpoints = &stream.checkpoints;
            checkpoints
                .pending
                .as_ref()
                .is_none_or(|pending| pending.epoch != epoch)
                && checkpoints
                    .published
                    .as_ref()
                    .is_none_or(|published| published.reference.epoch != epoch)
        })
    }
}

fn pin(pins: &mut BTreeMap<String, usize>, objects: impl IntoIterator<Item = String>) {
    for object in objects {
        *pins.entry(object).or_default() += 1;
    }
}

fn unpin(pins: &mut BTreeMap<String, usize>, objects: BTreeSet<String>) {
    for object in objects {
        if let Entry::Occupied(mut count) = pins.entry(object) {
            if *count.get() == 1 {
                count.remove();
            } else {
                *count.get_mut() -= 1;
            }
        }
    }
}

impl Stream {
    pub(super) fn checkpoint_due(&self, now: u64) -> bool {
        self.checkpoint_ready_at().is_some_and(|at| at <= now)
    }

    pub(super) fn checkpoint_ready_at(&self) -> Option<u64> {
        if self
            .job
            .as_ref()
            .is_some_and(|job| matches!(job.phase, JobPhase::Suspended { .. }))
        {
            return None;
        }
        let checkpoints = &self.checkpoints;
        if checkpoints.pending.is_some() {
            return None;
        }
        match &checkpoints.published {
            _ if self.needs_final_checkpoint() => Some(0),
            Some(previous) if checkpoints.dirty => previous
                .reference
                .captured_at
                .checked_add(CHECKPOINT_INTERVAL_MS),
            None if checkpoints.dirty || self.config.pipeline.compute.is_some() => Some(0),
            _ => None,
        }
    }

    fn checkpoint(&self, name: &str, now: u64, epoch: u64, final_cut: bool) -> Manifest {
        // Each SQL DAG publishes at the end of a lease. Its outstanding inputs remain in the WAL.
        let mut manifest = Manifest {
            version: 1,
            stream_id: name.to_owned(),
            epoch,
            captured_at: now,
            high_watermark: self.high,
            raw_cursor: final_cut.then_some(self.high),
            compute_cursor: self.high,
            next_fire_ts: None,
            shards: BTreeMap::new(),
            recovery: final_cut.then(|| {
                Box::new(RecoveryPoint {
                    pipeline: self.config.clone(),
                    compute_revision: (self.compute_revision != self.config.revision)
                        .then_some(self.compute_revision),
                    dedup: self
                        .dedup
                        .iter()
                        .filter(|(_, entry)| entry.until > now)
                        .map(|(key, entry)| (key.clone(), entry.clone()))
                        .collect(),
                    isolated: self.isolated.clone(),
                    event_watermark_ms: self.event_watermark_ms,
                    last_window_wake_ts: self.last_window_wake_ts,
                    last_wake: self.job.as_ref().and_then(|job| job.last_wake.clone()),
                })
            }),
        };
        for (&id, shard) in &self.shards {
            let backlog = &shard.compute.backlog;
            let pending_inputs = backlog
                .sequences
                .iter()
                .map(|start| {
                    let input = &shard.batches[start];
                    PendingInput {
                        compute: input.compute.clone().expect("queued compute input"),
                        delivery_sink: input.delivery_sink.clone(),
                        data: input.data.clone(),
                        window: input.window.clone(),
                    }
                })
                .collect();
            let compute_cursor = backlog.cursor(self.high);
            manifest.compute_cursor = manifest.compute_cursor.min(compute_cursor);
            if let Some(window) = shard.next_wall_window() {
                manifest.next_fire_ts = Some(
                    manifest
                        .next_fire_ts
                        .map_or(window.end_ms, |current| current.min(window.end_ms)),
                );
            }
            manifest.shards.insert(
                id,
                ShardCheckpoint {
                    compute_cursor,
                    windows: shard.windows.clone(),
                    pending_inputs,
                },
            );
        }
        manifest
    }
}
