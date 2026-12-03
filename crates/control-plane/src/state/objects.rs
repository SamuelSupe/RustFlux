use std::collections::HashSet;

use uuid::Uuid;

use super::{Catalog, Pending, Stream, checkpoint_key, compute_id, outbox_key, window_id};
use crate::{
    AGGREGATE_OBJECTS, CHECKPOINT_SWEEP_LIMIT, MANIFEST_OBJECTS, OUTBOX_OBJECTS, WAL_OBJECTS,
    WINDOW_CHECKPOINT_OBJECTS,
};

impl Catalog {
    pub(super) fn rebuild_transient_objects(&mut self) {
        self.transient_objects.clear();
        for (stream, catalog) in &self.streams {
            for (&shard_id, shard) in &catalog.shards {
                for batch in shard.batches.values() {
                    if let Some(key) = batch.transient_object() {
                        self.transient_objects.insert(key);
                    }
                }
                for (key, window) in &shard.windows {
                    if window.compute.sink.uses_outbox() {
                        self.transient_objects
                            .insert(outbox_key(&window_id(stream, shard_id, key)));
                    }
                    self.transient_objects
                        .extend(window.batches.iter().map(|batch| batch.object.clone()));
                }
            }
        }
    }

    pub(crate) fn checkpoint_orphans(&self, objects: Vec<String>) -> Vec<String> {
        objects
            .into_iter()
            .take(CHECKPOINT_SWEEP_LIMIT)
            .filter(|object| self.orphan(object))
            .collect()
    }

    fn orphan(&self, object: &str) -> bool {
        if self.object_pinned(object) {
            return false;
        }
        if let Some(id) = object.strip_prefix(WAL_OBJECTS) {
            return generated_batch_id(id)
                && !self.objects.contains_key(object)
                && !self.uploads.contains_key(object);
        }
        if let Some(id) = object.strip_prefix(WINDOW_CHECKPOINT_OBJECTS) {
            return generated_batch_id(id) && !self.transient_objects.contains(object);
        }
        if let Some(id) = object.strip_prefix(OUTBOX_OBJECTS) {
            return generated_outbox_id(id) && !self.transient_objects.contains(object);
        }
        if object.starts_with(MANIFEST_OBJECTS) {
            return self.manifest_orphan(object);
        }
        let Some(relative) = object.strip_prefix(AGGREGATE_OBJECTS) else {
            return false;
        };
        let mut parts = relative.splitn(4, '/');
        let (Some(stream), Some(shard), Some(window), Some(file)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return false;
        };
        let Ok(shard_id) = shard.parse::<u16>() else {
            return false;
        };
        if !file
            .strip_suffix(".arrow")
            .is_some_and(|id| id.len() == 20 && id.parse::<u64>().is_ok())
        {
            return false;
        }
        let shard = self
            .streams
            .get(stream)
            .and_then(|stream| stream.shards.get(&shard_id));
        let reserved = shard
            .and_then(|shard| shard.compute.lease.as_ref())
            .and_then(|lease| lease.checkpoint_object.as_deref());
        let committed = shard
            .and_then(|shard| shard.windows.get(window))
            .and_then(|window| window.aggregate.as_ref())
            .map(|state| state.object.as_str());
        // A recorded lease can still publish a command stamped before expiry.
        reserved != Some(object) && committed != Some(object)
    }
}

impl Stream {
    pub(super) fn track_input(&self, id: u16, batch: &Pending, objects: &mut HashSet<String>) {
        if let Some(object) = batch.transient_object() {
            objects.insert(object);
        }
        if let Some(key) = &batch.window {
            let owner = batch
                .compute
                .as_ref()
                .expect("window input plan")
                .window_owner(id);
            let window = &self.shards[&owner].windows[key];
            if window.accepted == 1 && window.compute.sink.uses_outbox() {
                objects.insert(outbox_key(&window_id(
                    &batch.data.receipt.stream_id,
                    owner,
                    key,
                )));
            }
        }
    }
}

impl Pending {
    pub(super) fn transient_object(&self) -> Option<String> {
        let compute = self.compute.as_ref()?;
        let id = &self.data.receipt.batch_id;
        if self.window.is_some() {
            return compute.incremental.is_none().then(|| checkpoint_key(id));
        }
        compute
            .sink
            .uses_outbox()
            .then(|| outbox_key(&compute_id(id)))
    }
}

fn generated_batch_id(id: &str) -> bool {
    id.len() == 36 && Uuid::parse_str(id).is_ok_and(|uuid| uuid.get_version_num() == 7)
}

fn generated_outbox_id(id: &str) -> bool {
    if let Some(batch) = id.strip_prefix("compute-") {
        return generated_batch_id(batch);
    }
    let Some(window) = id.strip_prefix("window-") else {
        return false;
    };
    let mut parts = window.rsplitn(4, '-');
    let (Some(revision), Some(end), Some(shard), Some(stream)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    !stream.is_empty()
        && !stream.contains('/')
        && shard.parse::<u16>().is_ok()
        && end.len() == 20
        && end.parse::<u64>().is_ok()
        && revision.parse::<u64>().is_ok()
}
