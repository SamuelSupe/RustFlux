use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use wal_format::Frame;

use crate::ManifestRef;

pub const MAX_SHARDS: u16 = 1024;
pub const LEASE_MS: u64 = 45_000;
pub const COMPUTE_LEASE_MS: u64 = 6_000;
pub const DEDUP_MS: u64 = 3_600_000;
pub const UPLOAD_MS: u64 = 600_000;
pub const MAX_WINDOW_BYTES: u64 = 32 * 1024 * 1024;
pub const MAX_WINDOW_ROWS: u64 = 100_000;
pub const MAX_WINDOW_BATCHES: u64 = 512;
pub const MIN_STATE_BYTES: usize = 1024 * 1024;
pub const MAX_STATE_BYTES: usize = 64 * 1024 * 1024;
pub const AGGREGATE_OBJECTS: &str = "aggregate/";
pub const WAL_OBJECTS: &str = "wal/";
pub const WINDOW_CHECKPOINT_OBJECTS: &str = "checkpoint/";
pub const OUTBOX_OBJECTS: &str = "outbox/";
pub const CHECKPOINT_SWEEP_LIMIT: usize = 256;
pub const GC_BATCH_LIMIT: usize = 512;

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Sink {
    Http { url: String },
    Inbox { name: String },
    Object { prefix: String },
    Stream { stream: String, input: String },
}

impl Sink {
    pub fn uses_outbox(&self) -> bool {
        matches!(self, Self::Http { .. } | Self::Inbox { .. })
    }

    pub fn stream_input(&self) -> Option<(&str, &str)> {
        match self {
            Self::Stream { stream, input } => Some((stream, input)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Compute {
    pub sink: Sink,
    pub sql: String,
    pub schema: serde_json::Value,
    #[serde(default)]
    pub window_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub event_time: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub global_window: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<SqlStage>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inputs: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incremental: Option<Incremental>,
}

impl Compute {
    pub(crate) fn window_owner(&self, shard: u16) -> u16 {
        if self.global_window { 0 } else { shard }
    }

    pub fn input_schema(&self, source: Option<&str>) -> Option<&serde_json::Value> {
        match source {
            Some(name) => self.inputs.get(name),
            None => Some(&self.schema),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SqlStage {
    pub name: String,
    pub sql: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Incremental {
    pub partial_sql: String,
    pub merge_sql: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    pub shards: u16,
    pub parallelism: u16,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub autoscale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_suspend_ms: Option<u64>,
    #[serde(default = "default_backlog")]
    pub max_backlog_bytes: u64,
    #[serde(default, skip_serializing_if = "WindowBudget::is_default")]
    pub window_budget: WindowBudget,
    #[serde(default = "default_state_bytes")]
    pub max_state_bytes: usize,
    pub raw: Option<Sink>,
    pub compute: Option<Compute>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct WindowBudget {
    pub max_open_windows: usize,
    pub max_input_bytes: u64,
}

impl Default for WindowBudget {
    fn default() -> Self {
        Self {
            max_open_windows: 1024,
            max_input_bytes: 256 * 1024 * 1024,
        }
    }
}

impl WindowBudget {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

pub const fn default_state_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_backlog() -> u64 {
    20 * 1024 * 1024 * 1024
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PipelineView {
    pub revision: u64,
    pub pipeline: Pipeline,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Admission {
    Pipeline(Box<PipelineView>),
    Routed {
        config: Box<PipelineView>,
        schema: serde_json::Value,
    },
    Duplicate(Receipt),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    Raw,
    Compute,
}

impl Lane {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Raw => 0,
            Self::Compute => 1,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Receipt {
    pub stream_id: String,
    pub batch_id: String,
    pub seq_start: u64,
    pub seq_end: u64,
    pub record_count: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Part {
    pub stream: String,
    pub revision: u64,
    pub shard: u16,
    pub batch_id: String,
    pub idem: Option<String>,
    pub digest: [u8; 32],
    pub records: u64,
    pub content_type: String,
    pub schema_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_time_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayOrigin>,
    pub frame: Frame,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RelayOrigin {
    pub stream: String,
    pub shard: u16,
    pub seq_start: u64,
    pub batch_id: String,
}

pub fn relay_key(batch_id: &str) -> String {
    format!("\0relay/{batch_id}")
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Data {
    pub object: String,
    pub frame: Frame,
    pub content_type: String,
    pub schema_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_time_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    pub receipt: Receipt,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Window {
    pub start_ms: u64,
    pub end_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opened_at: Option<u64>,
    pub revision: u64,
    #[serde(with = "crate::snapshot_codec")]
    pub compute: Arc<Compute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_sink: Option<Sink>,
    pub batches: Vec<Data>,
    pub records: u64,
    pub bytes: u64,
    pub accepted: u64,
    pub pending: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub pending_records: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub pending_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<AggregateCheckpoint>,
    #[serde(default, rename = "wake_counted")]
    pub timer_fired: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub leased: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AggregateCheckpoint {
    pub object: String,
    pub sha256: [u8; 32],
    pub bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CheckpointUpdate {
    pub previous: Option<String>,
    pub next: AggregateCheckpoint,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StatePhase {
    Materialize,
    Encode,
}

impl StatePhase {
    pub fn limit(self, checkpoint_bytes: usize) -> usize {
        match self {
            Self::Materialize => 4 * checkpoint_bytes,
            Self::Encode => checkpoint_bytes,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StateLimit {
    pub phase: StatePhase,
    pub limit_bytes: usize,
    pub observed_bytes: usize,
}

impl std::fmt::Display for StateLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "window {:?} requires at least {} bytes (limit {})",
            self.phase, self.observed_bytes, self.limit_bytes
        )
    }
}

impl std::error::Error for StateLimit {}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BlockedCompute {
    pub shard: u16,
    pub seq_start: u64,
    pub limit: StateLimit,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ComputeTarget {
    Batch(u64),
    Window(String),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FailureReport {
    pub reason: String,
    pub requires_action: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryReport>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryPhase {
    Preparing,
    Sending,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DeliveryReport {
    pub phase: DeliveryPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DeliveryFailure {
    pub id: u64,
    pub lane: Lane,
    pub shard: u16,
    pub target: ComputeTarget,
    pub failed_at: u64,
    pub reason: String,
    pub reroutable: bool,
    #[serde(flatten)]
    pub delivery: DeliveryReport,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeliveryScope {
    Batches { seq_start: u64, seq_end: u64 },
    Window { key: String },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeliveryReroute {
    pub scope: DeliveryScope,
    pub sink: Sink,
    pub accept_duplicate_risk: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ComputeFailure {
    pub id: u64,
    pub shard: u16,
    pub target: ComputeTarget,
    pub failed_at: u64,
    #[serde(flatten)]
    pub report: FailureReport,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ComputeRecovery {
    Retry { revision: u64 },
    Isolate,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IsolatedInput {
    Batch { data: Data },
    Window { window: Window },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Isolation {
    pub failure: ComputeFailure,
    pub isolated_at: u64,
    pub input: IsolatedInput,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Task {
    Raw {
        data: Data,
        sink: Sink,
    },
    Compute {
        data: Data,
        config: Compute,
        window: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delivery_sink: Option<Sink>,
    },
    Incremental {
        data: Data,
        config: Compute,
        object: String,
        previous: Option<AggregateCheckpoint>,
        #[serde(default = "default_state_bytes")]
        max_state_bytes: usize,
    },
    Window {
        key: String,
        window: Window,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Work {
    pub stream: String,
    pub shard: u16,
    pub lane: Lane,
    pub lease_id: u64,
    pub task: Task,
    /// Ordered inputs using the first task's plan and destination for this same lease.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub following: Vec<Data>,
    /// True when none of the inputs in this lease have been leased previously.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fresh: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Problem {
    NotFound,
    Conflict,
    StalePipeline,
    Full,
    WindowCapacity,
    Expired,
    Invalid,
    InvalidRoute,
    LateEvent,
    DeliveryInFlight,
    InvalidDeliveryScope,
}

pub type Outcome<T> = Result<T, Problem>;

/// Persist the checks that applied when a commit was proposed, including on log replay.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct CommitLimits {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enforce_window_budget: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub preserve_live_receipts: bool,
}

impl CommitLimits {
    pub(crate) const CURRENT: Self = Self {
        enforce_window_budget: true,
        preserve_live_receipts: true,
    };
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Command {
    Configure {
        stream: String,
        pipeline: Box<Pipeline>,
        #[serde(default)]
        now: Option<u64>,
        #[serde(default)]
        check_pending_routes: bool,
    },
    Rescale {
        stream: String,
        parallelism: u16,
        #[serde(default)]
        now: Option<u64>,
    },
    AdvanceWatermark {
        stream: String,
        event_time_ms: u64,
        now: u64,
    },
    RestoreStream {
        manifest: Box<crate::Manifest>,
        sha256: [u8; 32],
    },
    BeginRestore {
        source: crate::RestoreSource,
    },
    AppendRestore {
        source: crate::RestoreSource,
        offset: u64,
        chunk: String,
    },
    FinishRestore {
        source: crate::RestoreSource,
    },
    Prepare {
        object: String,
        now: u64,
    },
    Commit {
        object: String,
        parts: Vec<Part>,
        now: u64,
        #[serde(flatten)]
        limits: CommitLimits,
    },
    Claim {
        lane: Lane,
        token: String,
        now: u64,
        #[serde(default)]
        renewable: bool,
        #[serde(default)]
        batch: bool,
    },
    Renew {
        work: WorkId,
        now: u64,
    },
    Complete {
        work: WorkId,
        now: u64,
        success: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<CheckpointUpdate>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_limit: Option<StateLimit>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<FailureReport>,
    },
    /// Retire a group lease. Confirm the first `delivered` inputs and, if present,
    /// record a failure on the next input. All other inputs stay pending.
    CompletePrefix {
        work: WorkId,
        delivered: usize,
        failure: Option<FailureReport>,
        now: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<CheckpointUpdate>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_limit: Option<StateLimit>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        staged_object: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        staged_offsets: Vec<u64>,
    },
    RecoverCompute {
        stream: String,
        shard: u16,
        failure_id: u64,
        recovery: ComputeRecovery,
        now: u64,
    },
    DeleteIsolation {
        stream: String,
        failure_id: u64,
    },
    RerouteDelivery {
        stream: String,
        shard: u16,
        lane: Lane,
        failure_id: u64,
        reroute: DeliveryReroute,
        now: u64,
    },
    Collect {
        now: u64,
    },
    Reconcile {
        now: u64,
    },
    CheckpointBarrier {
        now: u64,
        #[serde(default)]
        compact: bool,
    },
    PublishManifest {
        stream: String,
        epoch: u64,
        sha256: [u8; 32],
    },
    RejectManifest {
        stream: String,
        epoch: u64,
    },
    Warm {
        worker: String,
        slots: u16,
        now: u64,
    },
    Deleted {
        objects: Vec<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WorkId {
    pub stream: String,
    pub shard: u16,
    pub lane: Lane,
    pub lease_id: u64,
}

impl From<&Work> for WorkId {
    fn from(work: &Work) -> Self {
        Self {
            stream: work.stream.clone(),
            shard: work.shard,
            lane: work.lane,
            lease_id: work.lease_id,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Reply {
    Unit(Outcome<()>),
    Pipeline(Box<Outcome<PipelineView>>),
    Commit(Outcome<Vec<Outcome<Receipt>>>),
    Work(Box<Option<Work>>),
    Garbage(Vec<String>),
    RestoreOffset(Outcome<u64>),
    Rerouted(Outcome<usize>),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Status {
    pub stream_id: String,
    #[serde(default = "default_state_bytes")]
    pub max_state_bytes: usize,
    #[serde(default)]
    pub compute_blocked: Vec<BlockedCompute>,
    #[serde(default)]
    pub compute_failures: Vec<ComputeFailure>,
    #[serde(default)]
    pub delivery_failures: Vec<DeliveryFailure>,
    #[serde(default)]
    pub isolated_compute_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobSchedule>,
    pub revision: u64,
    pub high_watermark: u64,
    pub raw_cursor: u64,
    pub compute_cursor: u64,
    pub raw_lag_bytes: u64,
    pub compute_lag_bytes: u64,
    pub wal_backlog_bytes: u64,
    pub pending_batches: usize,
    pub open_windows: usize,
    #[serde(default)]
    pub window_budget: WindowBudget,
    #[serde(default)]
    pub window_usage: WindowUsage,
    pub next_fire_ts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_watermark_ms: Option<u64>,
    #[serde(default)]
    pub last_window_wake_ts: Option<u64>,
    #[serde(default)]
    pub checkpoint: Option<ManifestRef>,
    pub shards: u16,
    pub parallelism: u16,
    #[serde(default)]
    pub compute_parallelism: u16,
    #[serde(default)]
    pub rescale_epoch: u64,
    #[serde(default)]
    pub raw_target_slots: usize,
    #[serde(default)]
    pub compute_target_slots: usize,
    pub state: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct WindowUsage {
    pub input_bytes: u64,
    pub waiting_for_watermark: usize,
    pub oldest_watermark_wait_ms: u64,
    pub rejected_batches: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct JobSchedule {
    pub phase: JobPhase,
    pub last_wake: Option<JobWake>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum JobPhase {
    #[default]
    Active,
    Idle {
        since: u64,
    },
    Draining {
        checkpoint_epoch: Option<u64>,
    },
    Suspended {
        checkpoint_epoch: u64,
    },
    Waking,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeSource {
    Input,
    Window,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JobWake {
    pub source: WakeSource,
    pub epoch: u64,
    pub at: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct Demand {
    pub raw: usize,
    pub compute: usize,
    pub warm_slots: usize,
    pub warm_target: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MetadataBackend {
    Postgres,
    Native,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NativePeerStatus {
    pub node_id: u64,
    pub url: String,
    pub member_role: crate::native::protocol::MemberRole,
    pub is_self: bool,
    pub is_leader: bool,
    pub match_index: u64,
    pub next_index: u64,
    pub replication_lag: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_ms: Option<u64>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_progress_pct: Option<u8>,
    pub healthy: bool,
    #[serde(default)]
    pub rpc_errors: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NativeClusterInfo {
    #[serde(default)]
    pub cluster_id: String,
    pub node_id: u64,
    pub role: String,
    pub term: u64,
    pub leader_id: Option<u64>,
    pub leader_url: Option<String>,
    pub peer_count: usize,
    #[serde(default)]
    pub voter_count: usize,
    #[serde(default)]
    pub learner_count: usize,
    #[serde(default)]
    pub quorum_size: usize,
    #[serde(default)]
    pub healthy_voters: usize,
    #[serde(default)]
    pub commit_index: u64,
    #[serde(default)]
    pub last_log_index: u64,
    pub last_applied: u64,
    pub snapshot_index: u64,
    #[serde(default)]
    pub config_index: u64,
    #[serde(default)]
    pub lease_remaining_ms: u64,
    #[serde(default)]
    pub wal_disk_bytes: u64,
    #[serde(default)]
    pub snapshot_disk_bytes: u64,
    #[serde(default)]
    pub pending_proposals: usize,
    #[serde(default)]
    pub peers: Vec<NativePeerStatus>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterOpError {
    pub status: u16,
    pub message: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterStatusView {
    pub backend: MetadataBackend,
    pub clock_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<NativeClusterInfo>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterTransferResult {
    pub previous_leader_id: u64,
    pub new_leader_id: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterSnapshotResult {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub size: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterMembershipResult {
    pub membership: crate::native::protocol::Membership,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClusterOverview {
    pub backend: MetadataBackend,
    pub clock_ms: u64,
    pub demand: Demand,
    pub streams: Vec<Status>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<NativeClusterInfo>,
}

/// Arc-backed handle for `ClusterOverview` enabling O(1) zero-clone snapshot reads.
#[derive(Clone, Debug)]
pub struct SharedOverview(pub std::sync::Arc<ClusterOverview>);

impl std::ops::Deref for SharedOverview {
    type Target = ClusterOverview;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Serialize for SharedOverview {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SharedOverview {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        ClusterOverview::deserialize(deserializer).map(|v| Self(std::sync::Arc::new(v)))
    }
}

/// Arc-backed handle for `ClusterStatusView` enabling O(1) zero-clone cluster status reads.
#[derive(Clone, Debug)]
pub struct SharedClusterStatus(pub std::sync::Arc<ClusterStatusView>);

impl std::ops::Deref for SharedClusterStatus {
    type Target = ClusterStatusView;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Serialize for SharedClusterStatus {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SharedClusterStatus {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        ClusterStatusView::deserialize(deserializer).map(|v| Self(std::sync::Arc::new(v)))
    }
}
