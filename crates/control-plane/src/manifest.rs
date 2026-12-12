use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{Compute, Data, IsolatedInput, Isolation, JobWake, PipelineView, Receipt, Window};

pub const MANIFEST_OBJECTS: &str = "manifests/";
pub const RESTORE_CHUNK_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RestoreSource {
    pub stream: String,
    pub epoch: u64,
    pub sha256: [u8; 32],
    pub bytes: u64,
}

pub fn manifest_key(stream: &str, epoch: u64) -> String {
    format!("{MANIFEST_OBJECTS}{stream}/{epoch:020}.json")
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Manifest {
    pub version: u16,
    pub stream_id: String,
    pub epoch: u64,
    pub captured_at: u64,
    pub high_watermark: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_cursor: Option<u64>,
    pub compute_cursor: u64,
    pub next_fire_ts: Option<u64>,
    pub shards: BTreeMap<u16, ShardCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<Box<RecoveryPoint>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecoveryPoint {
    pub pipeline: PipelineView,
    /// Window keys retain the compute plan's revision across raw-only changes.
    /// Older manifests use the pipeline revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_revision: Option<u64>,
    pub dedup: BTreeMap<String, CheckpointReceipt>,
    pub isolated: BTreeMap<u64, Isolation>,
    pub event_watermark_ms: Option<u64>,
    pub last_window_wake_ts: Option<u64>,
    pub last_wake: Option<JobWake>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CheckpointReceipt {
    pub until: u64,
    pub digest: [u8; 32],
    pub receipt: Receipt,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ShardCheckpoint {
    pub compute_cursor: u64,
    pub windows: BTreeMap<String, Window>,
    pub pending_inputs: Vec<PendingInput>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PendingInput {
    pub data: Data,
    #[serde(with = "crate::snapshot_codec")]
    pub compute: Arc<Compute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_sink: Option<crate::Sink>,
    pub window: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ManifestRef {
    pub epoch: u64,
    pub object: String,
    pub captured_at: u64,
    pub high_watermark: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_cursor: Option<u64>,
    pub compute_cursor: u64,
    pub next_fire_ts: Option<u64>,
    pub sha256: [u8; 32],
}

#[derive(Deserialize)]
struct Header {
    version: u16,
    plans: Option<Vec<Arc<Compute>>>,
}

impl Header {
    fn decode(
        self,
        body: impl FnOnce() -> serde_json::Result<Manifest>,
    ) -> anyhow::Result<Manifest> {
        anyhow::ensure!(
            matches!((self.version, &self.plans), (1, None) | (2, Some(_))),
            "unsupported manifest version or missing plan table"
        );
        Ok(crate::snapshot_codec::decode_manifest(
            self.plans.map(Arc::from),
            body,
        )?)
    }
}

pub(crate) struct PlanTable<'a> {
    pub(crate) indices: HashMap<usize, u64>,
    pub(crate) plans: Vec<&'a Compute>,
}

impl<'a> PlanTable<'a> {
    pub(crate) fn build(all: impl Iterator<Item = &'a Arc<Compute>>) -> anyhow::Result<Self> {
        Self::append_to(&[], all)
    }

    pub(crate) fn append_to(
        existing: &'a [Arc<Compute>],
        all: impl Iterator<Item = &'a Arc<Compute>>,
    ) -> anyhow::Result<Self> {
        let mut indices = HashMap::new();
        let mut definitions = HashMap::new();
        let mut plans = Vec::new();
        // Rows outside a PostgreSQL projection still refer to the original indices.
        for plan in existing {
            let id = plans.len() as u64;
            indices.insert(Arc::as_ptr(plan) as usize, id);
            plans.push(plan.as_ref());
        }
        for plan in all {
            let address = Arc::as_ptr(plan) as usize;
            if let std::collections::hash_map::Entry::Vacant(slot) = indices.entry(address) {
                // Most projected writes reference only already indexed plans.
                // Compare definitions lazily when a new allocation actually appears.
                if definitions.is_empty() {
                    for (id, saved) in existing.iter().enumerate() {
                        definitions
                            .entry(serde_json::to_vec(saved)?)
                            .or_insert(id as u64);
                    }
                }
                // Separate allocations can represent the same plan after recovery.
                let id = definitions
                    .entry(serde_json::to_vec(plan)?)
                    .or_insert_with(|| {
                        let id = plans.len() as u64;
                        plans.push(plan.as_ref());
                        id
                    });
                slot.insert(*id);
            }
        }
        Ok(Self { indices, plans })
    }
}

impl Manifest {
    /// Portable S3 format with a manifest-local plan dictionary.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        if self.version == 1 {
            return Ok(serde_json::to_vec(self)?);
        }
        anyhow::ensure!(self.version == 2, "unsupported manifest version");
        #[derive(Serialize)]
        struct Wire<'a> {
            plans: Vec<&'a Compute>,
            #[serde(flatten)]
            manifest: &'a Manifest,
        }
        let shard_plans = self.shards.values().flat_map(|shard| {
            shard
                .windows
                .values()
                .map(|w| &w.compute)
                .chain(shard.pending_inputs.iter().map(|input| &input.compute))
        });
        let isolated = self
            .recovery
            .iter()
            .flat_map(|r| r.isolated.values())
            .filter_map(|entry| match &entry.input {
                IsolatedInput::Window { window } => Some(&window.compute),
                IsolatedInput::Batch { .. } => None,
            });
        let PlanTable { indices, plans } = PlanTable::build(shard_plans.chain(isolated))?;
        Ok(crate::snapshot_codec::encode_with_table(indices, || {
            serde_json::to_vec(&Wire {
                plans,
                manifest: self,
            })
        })?)
    }

    /// Read a portable v1 or v2 document and share identical plans across its inputs.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        serde_json::from_slice::<Header>(bytes)?.decode(|| serde_json::from_slice(bytes))
    }

    pub(crate) fn read<R: std::io::Read>(open: impl Fn() -> R) -> anyhow::Result<Self> {
        // Reopen staged chunks without joining the whole file in memory.
        serde_json::from_reader::<_, Header>(open())?.decode(|| serde_json::from_reader(open()))
    }

    pub fn objects(&self) -> BTreeSet<String> {
        let mut objects = BTreeSet::new();
        for shard in self.shards.values() {
            objects.extend(
                shard
                    .pending_inputs
                    .iter()
                    .map(|input| input.data.object.clone()),
            );
            for window in shard.windows.values() {
                objects.extend(window.batches.iter().map(|batch| batch.object.clone()));
                objects.extend(window.aggregate.iter().map(|state| state.object.clone()));
            }
        }
        if let Some(recovery) = &self.recovery {
            for isolation in recovery.isolated.values() {
                match &isolation.input {
                    IsolatedInput::Batch { data } => {
                        objects.insert(data.object.clone());
                    }
                    IsolatedInput::Window { window } => {
                        objects.extend(window.batches.iter().map(|batch| batch.object.clone()));
                        objects.extend(window.aggregate.iter().map(|state| state.object.clone()));
                    }
                }
            }
        }
        objects
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn portable_plan_indices_preserve_revisions_and_reencode_deterministically()
    -> anyhow::Result<()> {
        let plan = json!({"sql":"SELECT 1","schema":null,"window_ms":null,"sink":{"type":"object","prefix":"out"}});
        let mut second = plan.clone();
        second["sql"] = json!("SELECT 2");
        let input = |seq: u64, plan: Value| {
            json!({
                "data": {"receipt":{"stream_id":"s","batch_id":format!("batch-{seq}"),"record_count":1,"seq_start":seq,"seq_end":seq},
                  "object":"wal/input","frame":{"offset":seq,"length":1,"original_len":1,"sha256":vec![0;32]},"content_type":"application/x-ndjson","schema_version":null},
                "compute": plan, "window":null
            })
        };
        let legacy = json!({"version":1,"stream_id":"s","epoch":7,"captured_at":1,"high_watermark":3,"compute_cursor":0,
            "next_fire_ts":null,"shards":{"0":{"compute_cursor":0,"windows":{},"pending_inputs":[input(1,plan.clone()),input(2,second),input(3,plan)]}}});
        let mut cut = Manifest::decode(&serde_json::to_vec(&legacy)?)?;
        let old = cut.encode()?;
        assert_eq!(serde_json::from_slice::<Value>(&old)?, legacy);
        let inputs = &mut cut.shards.get_mut(&0).unwrap().pending_inputs;
        assert!(Arc::ptr_eq(&inputs[0].compute, &inputs[2].compute));
        // Equal plans from independent allocations still need the same on-disk index.
        inputs[2].compute = Arc::new((*inputs[0].compute).clone());
        cut.version = 2;
        let encoded = cut.encode()?;
        let mut wire: Value = serde_json::from_slice(&encoded)?;
        assert_eq!(wire["plans"].as_array().unwrap().len(), 2);
        let decoded = Manifest::decode(&encoded)?;
        let pending = &decoded.shards[&0].pending_inputs;
        assert!(Arc::ptr_eq(&pending[0].compute, &pending[2].compute));
        assert_eq!(pending[1].compute.sql, "SELECT 2");
        assert_eq!(decoded.encode()?, encoded);
        wire["shards"]["0"]["pending_inputs"][1]["compute"] = json!(2);
        assert!(Manifest::decode(&serde_json::to_vec(&wire)?).is_err());
        Ok(())
    }
}
