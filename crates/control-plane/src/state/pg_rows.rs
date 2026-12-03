use super::*;
use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;

pub(crate) const GLOBAL: i16 = 0;
pub(crate) const STREAM: i16 = 1;
pub(crate) const OBJECT: i16 = 2;
pub(crate) const RESTORE_CHUNK: i16 = 3;
pub(crate) type Key = (i16, String, String);
pub(crate) type Rows = BTreeMap<Key, Vec<u8>>;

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

    pub(crate) fn pg_over_receipt_cap(&self) -> bool {
        self.receipts.len() > expiry::MAX_COMMIT_RECEIPTS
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
                (GLOBAL, "clock") | (STREAM | OBJECT, "time") => {
                    c.clock = c.clock.max(decode(bytes)?)
                }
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
                    let o: ObjectState = decode(bytes)?;
                    if let Some(v) = o.upload {
                        c.uploads.insert(name.clone(), v);
                    }
                    if let Some(v) = o.references {
                        c.objects.insert(name.clone(), v);
                    }
                    if let Some(v) = o.receipt {
                        c.receipts.insert(name.clone(), v);
                    }
                    if o.garbage {
                        c.garbage.insert(name.clone());
                    }
                }
                (STREAM, field) if field == "plans" || field.starts_with("h:") => {}
                (STREAM, "0") => {
                    c.streams
                        .insert(name.clone(), crate::snapshot_codec::read(bytes.as_slice())?);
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
        Ok(c)
    }

    pub(crate) fn pg_pack(self, full: bool) -> Result<Rows> {
        let mut rows = Rows::new();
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
                put(&mut rows, GLOBAL, &name, "restore", &staged)?;
            }
        }
        for (name, mut stream) in self.streams {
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
                            || !s.windows.is_empty()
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
                ("h:checkpoint", stream.checkpoint_due(u64::MAX)),
                ("h:manifest", pending.contains(&name)),
                (
                    "h:quota",
                    stream.dedup.len() >= expiry::MAX_STREAM_DEDUP_ENTRIES,
                ),
            ] {
                if present {
                    put(&mut rows, STREAM, &name, key, &true)?;
                }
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
                put(&mut rows, STREAM, &name, &format!("i:{key}"), &item)?;
            }
            let table =
                crate::manifest::PlanTable::build(stream.shards.values().flat_map(|shard| {
                    shard
                        .batches
                        .values()
                        .filter_map(|batch| batch.compute.as_ref())
                        .chain(shard.windows.values().map(|window| &window.compute))
                }))?;
            if !table.plans.is_empty() {
                put(&mut rows, STREAM, &name, "plans", &table.plans)?;
            }
            crate::snapshot_codec::encode_with_table(table.indices, || -> Result<()> {
                for (id, shard) in &mut stream.shards {
                    for (seq, batch) in std::mem::take(&mut shard.batches) {
                        put(&mut rows, STREAM, &name, &format!("b:{id}:{seq}"), &batch)?;
                    }
                    for (key, window) in std::mem::take(&mut shard.windows) {
                        put(&mut rows, STREAM, &name, &format!("w:{id}:{key}"), &window)?;
                    }
                }
                Ok(())
            })?;
            let mut header = Vec::new();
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
        Ok(rows)
    }
}
