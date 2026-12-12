use super::*;
use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;

pub(crate) use super::expiry::{MAX_COMMIT_RECEIPTS, MAX_STREAM_DEDUP_ENTRIES};

pub(crate) const GLOBAL: i16 = 0;
pub(crate) const STREAM: i16 = 1;
pub(crate) const OBJECT: i16 = 2;
pub(crate) const RESTORE_CHUNK: i16 = 3;
pub(crate) type Key = (i16, String, String);
pub(crate) type Rows = BTreeMap<Key, Vec<u8>>;
pub(crate) type RowRefs = BTreeMap<Key, (Vec<String>, Vec<String>)>;

pub(crate) struct PackedRows {
    pub(crate) rows: Rows,
    pub(crate) refs: RowRefs,
}

// A completion can retire every batch in a lease. Retain the next one for the
// lane's cursor and scheduling hints.
pub(crate) const BATCH_HEAD: i64 = (super::batches::MAX_BATCHES + 1) as i64;

pub(super) enum StoredPlans {
    Inline,
    Table(Plans),
}

pub(crate) fn batch_shards(rows: &Rows) -> Result<Vec<(&str, i32)>> {
    #[derive(Deserialize)]
    struct Header {
        shards: BTreeMap<u16, serde::de::IgnoredAny>,
    }
    let mut shards = Vec::new();
    for ((kind, name, field), bytes) in rows {
        if *kind == STREAM && field == "0" {
            let header: Header = crate::snapshot_codec::read(bytes)?;
            shards.extend(
                header
                    .shards
                    .into_keys()
                    .map(|id| (name.as_str(), i32::from(id))),
            );
        }
    }
    Ok(shards)
}

#[derive(Default, Serialize, Deserialize)]
struct ObjectState {
    upload: Option<u64>,
    references: Option<usize>,
    receipt: Option<(u64, Vec<Outcome<Receipt>>)>,
    garbage: bool,
}

fn put(rows: &mut Rows, kind: i16, name: &str, field: &str, value: &impl Serialize) -> Result<()> {
    rows.insert(
        (kind, name.to_owned(), field.to_owned()),
        serde_json::to_vec(value)?,
    );
    Ok(())
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(serde_json::from_slice(bytes)?)
}

impl Catalog {
    pub(crate) fn pg_claim_timer_streams(&self, lane: Lane, now: u64) -> BTreeSet<String> {
        if lane == Lane::Raw {
            return BTreeSet::new();
        }
        self.window_timers
            .iter()
            .take_while(|timer| timer.0 <= now)
            .map(|(_, name, ..)| name.clone())
            .collect()
    }

    pub(crate) fn pg_retain_streams(&mut self, old: &mut Rows, names: &BTreeSet<String>) {
        self.streams.retain(|name, _| names.contains(name));
        old.retain(|(kind, name, _), _| *kind != STREAM || names.contains(name));
    }

    pub(crate) fn has_stream(&self, name: &str) -> bool {
        self.streams.contains_key(name)
    }

    pub(crate) fn route_target(&self, name: &str) -> Option<&str> {
        self.streams
            .get(name)?
            .config
            .pipeline
            .raw
            .as_ref()?
            .stream_input()
            .map(|(target, _)| target)
    }

    pub(crate) fn pg_final_cuts(&self, now: u64) -> Vec<&str> {
        self.streams
            .iter()
            .filter(|(_, s)| s.checkpoint_due(now) && s.needs_final_checkpoint())
            .map(|(name, _)| name.as_str())
            .collect()
    }

    pub(crate) fn pg_due_checkpoints(&self, now: u64) -> BTreeSet<String> {
        self.streams
            .iter()
            .filter(|(_, s)| s.checkpoint_due(now))
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(crate) fn pg_receipt_count(&mut self, owner: &str, total: usize) -> Result<()> {
        if let Some(stream) = self.streams.get_mut(owner) {
            stream.omitted_receipts = total
                .checked_sub(stream.dedup.len())
                .context("inconsistent receipt count")?;
        }
        Ok(())
    }

    pub(crate) fn pg_restore_offset(&self, stream: &str) -> Option<u64> {
        self.restores.get(stream).map(|stage| stage.received)
    }

    pub(crate) fn pg_clock(&self) -> u64 {
        self.clock
    }

    pub(crate) fn pg_take_warm(&mut self) -> WarmPool {
        std::mem::take(&mut self.warm)
    }

    pub(crate) fn pg_observe_clock(&mut self, bytes: &[u8]) -> Result<()> {
        self.clock = self.clock.max(decode(bytes)?);
        Ok(())
    }

    pub(crate) fn pg_advance_clock(&mut self, clock: u64) {
        self.clock = self.clock.max(clock);
    }

    pub(crate) fn pg_include_object(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        let o: ObjectState = decode(bytes)?;
        if let Some(v) = o.upload {
            self.uploads.insert(name.to_owned(), v);
        }
        if let Some(v) = o.references {
            self.objects.insert(name.to_owned(), v);
        }
        if let Some(v) = o.receipt {
            self.receipts.insert(name.to_owned(), v);
        }
        if o.garbage {
            self.garbage.insert(name.to_owned());
        }
        Ok(())
    }

    pub(crate) fn pg_completion_dependencies(
        &self,
        work: &WorkId,
        now: u64,
        release_relay: bool,
    ) -> (BTreeSet<String>, Option<(String, String)>) {
        let shard = self
            .streams
            .get(&work.stream)
            .and_then(|s| s.shards.get(&work.shard));
        let lease = shard
            .and_then(|s| s.progress(work.lane).lease.as_ref())
            .filter(|l| l.id == work.lease_id && l.until > now);
        let mut objects = BTreeSet::new();
        let mut relay = None;
        if let (Some(shard), Some(lease)) = (shard, lease)
            && let Target::Batch(start) = lease.target
        {
            for seq in std::iter::once(&start).chain(&lease.following) {
                if let Some(batch) = shard.batches.get(seq) {
                    // Use the route frozen into this batch, even after pipeline reconfiguration.
                    if release_relay
                        && work.lane == Lane::Raw
                        && let Some((destination, _)) =
                            batch.raw.as_ref().and_then(Sink::stream_input)
                    {
                        relay = Some((
                            destination.to_owned(),
                            relay_key(&batch.data.receipt.batch_id),
                        ));
                    }
                    if (work.lane == Lane::Raw && batch.compute.is_none())
                        || (work.lane == Lane::Compute && batch.raw.is_none())
                    {
                        objects.insert(batch.data.object.clone());
                    }
                }
            }
        }
        (objects, relay)
    }

    pub(crate) fn pg_new_garbage(&self, old: &Rows) -> Vec<String> {
        self.garbage
            .iter()
            .filter(|name| !old.contains_key(&(OBJECT, (*name).clone(), "object".into())))
            .cloned()
            .collect()
    }

    pub(crate) fn pg_unpack(rows: &Rows) -> Result<Self> {
        let mut c = Self::default();
        let mut plans = BTreeMap::new();
        for ((kind, name, field), bytes) in rows {
            if *kind == STREAM && field == "plans" {
                plans.insert(name, decode::<Arc<[Arc<Compute>]>>(bytes)?);
            }
        }
        for ((kind, name, field), bytes) in rows {
            match (*kind, field.as_str()) {
                (GLOBAL, "clock") | (STREAM | OBJECT, "time") => c.pg_observe_clock(bytes)?,
                (GLOBAL, "gc") => c.gc_after = decode(bytes)?,
                (GLOBAL, "warm") => c.warm = decode(bytes)?,
                (GLOBAL, "restore") => {
                    c.restores.insert(name.clone(), decode(bytes)?);
                }
                (RESTORE_CHUNK, _) => {
                    c.restores
                        .get_mut(name)
                        .context("missing staged restore")?
                        .chunks
                        .push(String::from_utf8(bytes.clone())?);
                }
                (OBJECT, "object") => {
                    c.pg_include_object(name, bytes)?;
                }
                (STREAM, field) if field == "plans" || field.starts_with("h:") => {}
                (STREAM, "0") => {
                    c.streams
                        .insert(name.clone(), crate::snapshot_codec::read(bytes)?);
                }
                (STREAM, field) => {
                    let stream = c.streams.get_mut(name).context("missing stream metadata")?;
                    let (section, key) =
                        field.split_once(':').context("invalid stream metadata")?;
                    match section {
                        "d" => {
                            stream
                                .dedup
                                .insert(serde_json::from_str(key)?, decode(bytes)?);
                        }
                        "i" => {
                            stream.isolated.insert(key.parse()?, decode(bytes)?);
                        }
                        "b" | "w" => {
                            let (id, key) = key.split_once(':').context("missing shard key")?;
                            let shard = stream
                                .shards
                                .get_mut(&id.parse()?)
                                .context("unknown shard")?;
                            if section == "b" {
                                shard.batches.insert(
                                    key.parse()?,
                                    crate::snapshot_codec::decode_manifest(
                                        plans.get(name).cloned(),
                                        || decode(bytes),
                                    )?,
                                );
                            } else {
                                shard.windows.insert(
                                    key.to_owned(),
                                    crate::snapshot_codec::decode_manifest(
                                        plans.get(name).cloned(),
                                        || decode(bytes),
                                    )?,
                                );
                            }
                        }
                        _ => bail!("unknown stream field {section}"),
                    }
                }
                _ => bail!("unknown PostgreSQL catalog row type"),
            }
        }
        c.rebuild_indexes();
        for (name, stream) in &mut c.streams {
            if let Some(table) = plans.remove(name) {
                // Keep the same Arc identities that were used to decode batch and window rows.
                stream.pg_plans = Some(StoredPlans::Table(table));
            } else if stream.shards.values().any(|shard| {
                !shard.compute.backlog.sequences.is_empty() || !shard.windows.is_empty()
            }) {
                // Legacy rows outside the projection must keep the same inline format.
                stream.pg_plans = Some(StoredPlans::Inline);
            }
        }
        Ok(c)
    }

    pub(crate) fn pg_pack(
        self,
        full: bool,
        mut projected: Option<&mut Rows>,
    ) -> Result<PackedRows> {
        let mut rows = Rows::new();
        let mut refs = RowRefs::new();
        let pending = self
            .pending_manifest_streams()
            .into_iter()
            .collect::<BTreeSet<_>>();
        if full {
            put(&mut rows, GLOBAL, "", "clock", &self.clock)?;
            put(&mut rows, GLOBAL, "", "warm", &self.warm)?;
            put(&mut rows, GLOBAL, "", "gc", &self.gc_after)?;
            for (name, mut staged) in self.restores {
                let chunks = std::mem::take(&mut staged.chunks);
                let mut offset = staged
                    .received
                    .checked_sub(chunks.iter().map(|s| s.len() as u64).sum())
                    .context("invalid staged restore length")?;
                for chunk in chunks {
                    let next = offset + chunk.len() as u64;
                    rows.insert(
                        (RESTORE_CHUNK, name.clone(), format!("{offset:020}")),
                        chunk.into_bytes(),
                    );
                    offset = next;
                }
                refs.insert(
                    (GLOBAL, name.clone(), "restore".into()),
                    restore_refs(&name, &staged),
                );
                put(&mut rows, GLOBAL, &name, "restore", &staged)?;
            }
        }
        for (name, mut stream) in self.streams {
            stream.store_queues();
            // Presence hints are deliberately conservative. The state machine rechecks eligibility under lock.
            for (key, present) in [
                (
                    "h:raw",
                    stream
                        .shards
                        .values()
                        .any(|s| !s.raw.backlog.sequences.is_empty() || s.raw.lease.is_some()),
                ),
                (
                    "h:compute",
                    stream.shards.values().any(|s| {
                        !s.compute.backlog.sequences.is_empty()
                            || s.compute.lease.is_some()
                            // A staged event-time window stays idle until a watermark commits.
                            || s.windows.values().any(|w| w.pending == 0
                                && (!w.compute.event_time || w.timer_fired))
                    }),
                ),
                (
                    "h:timer",
                    stream.rescaling_from.is_some()
                        || stream
                            .job
                            .as_ref()
                            .is_some_and(|j| !matches!(j.phase, JobPhase::Suspended { .. }))
                        || stream
                            .shards
                            .values()
                            .any(|s| s.next_wall_window().is_some()),
                ),
                ("h:manifest", pending.contains(&name)),
            ] {
                if present {
                    put(&mut rows, STREAM, &name, key, &true)?;
                }
            }
            if let Some(at) = stream.checkpoint_ready_at() {
                put(&mut rows, STREAM, &name, "h:checkpoint", &at)?;
            }
            if stream.receipt_count() >= MAX_STREAM_DEDUP_ENTRIES {
                put(
                    &mut rows,
                    STREAM,
                    &name,
                    "h:quota",
                    &stream.dedup_slot_deadline(),
                )?;
            }
            for (key, receipt) in std::mem::take(&mut stream.dedup) {
                put(
                    &mut rows,
                    STREAM,
                    &name,
                    &format!("d:{}", serde_json::to_string(&key)?),
                    &receipt,
                )?;
            }
            for (key, item) in std::mem::take(&mut stream.isolated) {
                let field = format!("i:{key}");
                refs.insert((STREAM, name.clone(), field.clone()), isolation_refs(&item));
                put(&mut rows, STREAM, &name, &field, &item)?;
            }
            let retained = projected.as_ref().and(stream.pg_plans.as_ref());
            let indices = if matches!(retained, Some(StoredPlans::Inline)) {
                None
            } else {
                let prefix = match retained {
                    Some(StoredPlans::Table(plans)) => plans.as_ref(),
                    _ => &[],
                };
                let all = stream.shards.values().flat_map(|shard| {
                    shard
                        .batches
                        .values()
                        .filter_map(|batch| batch.compute.as_ref())
                        .chain(shard.windows.values().map(|window| &window.compute))
                });
                let table = crate::manifest::PlanTable::append_to(prefix, all)?;
                if !prefix.is_empty()
                    && table.plans.len() == prefix.len()
                    && let Some(old) = projected.as_deref_mut()
                {
                    // Exclude the unchanged dictionary from both sides of the write diff.
                    old.remove(&(STREAM, name.clone(), "plans".into()));
                } else if !table.plans.is_empty() {
                    put(&mut rows, STREAM, &name, "plans", &table.plans)?;
                }
                Some(table.indices)
            };
            let mut encode_batches = || -> Result<()> {
                for (id, shard) in &mut stream.shards {
                    for (seq, batch) in std::mem::take(&mut shard.batches) {
                        let field = format!("b:{id}:{seq}");
                        refs.insert((STREAM, name.clone(), field.clone()), pending_refs(&batch));
                        put(&mut rows, STREAM, &name, &field, &batch)?;
                    }
                    for (key, window) in std::mem::take(&mut shard.windows) {
                        let field = format!("w:{id}:{key}");
                        refs.insert(
                            (STREAM, name.clone(), field.clone()),
                            window_refs(&name, *id, &key, &window),
                        );
                        put(&mut rows, STREAM, &name, &field, &window)?;
                    }
                }
                Ok(())
            };
            if let Some(indices) = indices {
                crate::snapshot_codec::encode_with_table(indices, encode_batches)?;
            } else {
                encode_batches()?;
            }
            refs.insert(
                (STREAM, name.clone(), "0".into()),
                stream_refs(&name, &stream),
            );
            let mut header = Vec::with_capacity(512);
            crate::snapshot_codec::write(&mut header, &stream)?;
            rows.insert((STREAM, name.clone(), "0".into()), header);
            if !full {
                put(&mut rows, STREAM, &name, "time", &self.clock)?;
            }
        }
        let mut objects = BTreeMap::<String, ObjectState>::new();
        for (name, v) in self.uploads {
            objects.entry(name).or_default().upload = Some(v);
        }
        for (name, v) in self.objects {
            objects.entry(name).or_default().references = Some(v);
        }
        for (name, v) in self.receipts {
            objects.entry(name).or_default().receipt = Some(v);
        }
        for name in self.garbage {
            objects.entry(name).or_default().garbage = true;
        }
        for (name, state) in objects {
            put(&mut rows, OBJECT, &name, "object", &state)?;
            if !full {
                put(&mut rows, OBJECT, &name, "time", &self.clock)?;
            }
        }
        Ok(PackedRows { rows, refs })
    }
}

pub(crate) fn renew_header(bytes: &[u8], work: &WorkId, now: u64) -> Result<Outcome<Vec<u8>>> {
    let mut stream: Stream = crate::snapshot_codec::read(bytes)?;
    if let Err(problem) = stream.renew(work, now) {
        return Ok(Err(problem));
    }
    let mut header = Vec::with_capacity(bytes.len() + 16);
    crate::snapshot_codec::write(&mut header, &stream)?;
    Ok(Ok(header))
}

pub(crate) fn invalidate_final_header(bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    let mut stream: Stream = crate::snapshot_codec::read(bytes)?;
    if !stream.invalidate_final_checkpoint() {
        return Ok(None);
    }
    let mut header = Vec::with_capacity(bytes.len());
    crate::snapshot_codec::write(&mut header, &stream)?;
    Ok(Some(header))
}

pub(crate) fn expire_object(bytes: &[u8], now: u64, trim: bool) -> Result<Option<Vec<u8>>> {
    let mut object: ObjectState = decode(bytes)?;
    if object.upload.is_some_and(|at| at != u64::MAX && at <= now) {
        object.upload = None;
        object.garbage = true;
    }
    if trim
        || object
            .receipt
            .as_ref()
            .is_some_and(|(at, _)| *at != u64::MAX && *at <= now)
    {
        object.receipt = None;
    }
    if object.upload.is_none()
        && object.references.is_none()
        && object.receipt.is_none()
        && !object.garbage
    {
        return Ok(None);
    }
    Ok(Some(serde_json::to_vec(&object)?))
}

pub(crate) type Plans = Arc<[Arc<Compute>]>;

fn stream_refs(name: &str, stream: &Stream) -> (Vec<String>, Vec<String>) {
    let (protected, mut live) = stream.checkpoints.pg_references(name);
    live.extend(
        stream
            .shards
            .values()
            .filter_map(|s| s.compute.lease.as_ref()?.checkpoint_object.clone()),
    );
    (protected.into_iter().collect(), live)
}

fn restore_refs(name: &str, stage: &restore::StagedRestore) -> (Vec<String>, Vec<String>) {
    (
        Vec::new(),
        vec![crate::manifest_key(name, stage.source.epoch)],
    )
}

fn isolation_refs(isolation: &Isolation) -> (Vec<String>, Vec<String>) {
    let mut keys = HashSet::new();
    recovery::pin_inputs(&isolation.input, &mut keys);
    (keys.into_iter().collect(), Vec::new())
}

fn pending_refs(batch: &Pending) -> (Vec<String>, Vec<String>) {
    (Vec::new(), batch.transient_object().into_iter().collect())
}

fn window_refs(name: &str, shard: u16, key: &str, w: &Window) -> (Vec<String>, Vec<String>) {
    let mut live = Vec::with_capacity(
        usize::from(w.compute.sink.uses_outbox())
            + usize::from(w.aggregate.is_some())
            + w.batches.len(),
    );
    if w.compute.sink.uses_outbox() {
        live.push(outbox_key(&window_id(name, shard, key)));
    }
    if let Some(state) = &w.aggregate {
        live.push(state.object.clone());
    }
    live.extend(w.batches.iter().map(|d| d.object.clone()));
    (Vec::new(), live)
}

pub(crate) fn object_refs(
    name: &str,
    field: &str,
    bytes: &[u8],
    plans: Option<Plans>,
) -> Result<(Vec<String>, Vec<String>)> {
    if field == "0" {
        let stream: Stream = crate::snapshot_codec::read(bytes)?;
        Ok(stream_refs(name, &stream))
    } else if field == "restore" {
        let stage: restore::StagedRestore = decode(bytes)?;
        Ok(restore_refs(name, &stage))
    } else if field.starts_with("i:") {
        let isolation: Isolation = decode(bytes)?;
        Ok(isolation_refs(&isolation))
    } else if field.starts_with("b:") {
        let batch: Pending = crate::snapshot_codec::decode_manifest(plans, || decode(bytes))?;
        Ok(pending_refs(&batch))
    } else if let Some(window) = field.strip_prefix("w:") {
        let (shard, key) = window
            .split_once(':')
            .context("invalid window reference key")?;
        let w: Window = crate::snapshot_codec::decode_manifest(plans, || decode(bytes))?;
        Ok(window_refs(name, shard.parse()?, key, &w))
    } else {
        bail!("unknown reference source");
    }
}
