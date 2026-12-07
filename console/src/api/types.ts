export type MetadataBackend = 'postgres' | 'native';
export type Lane = 'raw' | 'compute';
export type Sink =
  | { type: 'http'; url: string }
  | { type: 'inbox'; name: string }
  | { type: 'object'; prefix: string }
  | { type: 'stream'; stream: string; input: string };
export interface SqlStage { name: string; sql: string }
export interface Incremental { partial_sql: string; merge_sql: string }
export interface WindowBudget { max_open_windows: number; max_input_bytes: number }
export interface ArrowField { name: string; data_type: unknown; nullable: boolean; dict_id?: number; dict_is_ordered?: boolean; metadata?: Record<string, string> }
export interface ArrowSchema { fields: ArrowField[]; metadata?: Record<string, string> }
export interface Compute {
  sink: Sink; sql: string; schema: Record<string, unknown>; window_ms?: number | null;
  event_time?: boolean; global_window?: boolean; stages?: SqlStage[];
  inputs?: Record<string, Record<string, unknown>>; incremental?: Incremental | null;
}
export interface Pipeline {
  shards: number; parallelism: number; autoscale?: boolean; idle_suspend_ms?: number | null;
  max_backlog_bytes?: number; window_budget?: WindowBudget; max_state_bytes?: number;
  raw?: Sink | null; compute?: Compute | null;
}
export interface PipelineView { revision: number; pipeline: Pipeline }
export interface ValidatePipelineResponse { valid: boolean; compiled_sql?: string; pipeline: Pipeline }
export type ComputeTarget = { Batch: number } | { Window: string };
export interface BlockedCompute { shard: number; seq_start: number; limit: { phase: 'materialize' | 'encode'; limit_bytes: number; observed_bytes: number } }
export interface ComputeFailure {
  id: number; shard: number; target: ComputeTarget; failed_at: number; reason: string;
  requires_action: boolean; delivery?: { phase: 'preparing' | 'sending'; http_status?: number };
}
export interface DeliveryFailure {
  id: number; lane: Lane; shard: number; target: ComputeTarget; failed_at: number; reason: string;
  reroutable: boolean; phase: 'preparing' | 'sending'; http_status?: number;
}
export type ComputeRecovery = { action: 'retry'; revision: number } | { action: 'isolate' };
export type DeliveryScope = { type: 'batches'; seq_start: number; seq_end: number } | { type: 'window'; key: string };
export interface DeliveryReroute { scope: DeliveryScope; sink: Sink; accept_duplicate_risk: boolean }
export interface Data {
  object: string; frame: { offset: number; length: number; original_len: number; sha256: number[] };
  content_type: string; schema_version?: string | null; event_time_ms?: number | null;
  source?: string | null; partition?: string | null;
  receipt: { stream_id: string; batch_id: string; seq_start: number; seq_end: number; record_count: number };
}
export interface WindowRecord {
  start_ms: number; end_ms: number; revision: number; batches: Data[]; records: number; bytes: number;
  aggregate?: { object: string; sha256: number[]; bytes: number } | null;
}
export interface Isolation {
  failure: ComputeFailure; isolated_at: number;
  input: { type: 'batch'; data: Data } | { type: 'window'; window: WindowRecord };
}
export interface ManifestRef {
  epoch: number; object: string; sha256: number[]; captured_at?: number;
  high_watermark?: number; compute_cursor?: number; next_fire_ts?: number | null;
}
export type JobPhase =
  | { state: 'active' } | { state: 'idle'; since: number } | { state: 'draining'; checkpoint_epoch?: number | null }
  | { state: 'suspended'; checkpoint_epoch: number } | { state: 'waking' };
export interface Status {
  stream_id: string; max_state_bytes: number; compute_blocked: BlockedCompute[];
  compute_failures: ComputeFailure[]; delivery_failures: DeliveryFailure[]; isolated_compute_count: number;
  job?: { phase: JobPhase; last_wake?: { source: 'input' | 'window'; epoch: number; at: number } | null } | null;
  revision: number; high_watermark: number; raw_cursor: number; compute_cursor: number;
  raw_lag_bytes: number; compute_lag_bytes: number; wal_backlog_bytes: number; pending_batches: number;
  open_windows: number; window_budget: WindowBudget;
  window_usage: { input_bytes: number; waiting_for_watermark: number; oldest_watermark_wait_ms: number; rejected_batches: number };
  next_fire_ts?: number | null; event_watermark_ms?: number | null; last_window_wake_ts?: number | null;
  checkpoint?: ManifestRef | null; shards: number; parallelism: number; compute_parallelism: number;
  rescale_epoch: number; raw_target_slots: number; compute_target_slots: number; state: string;
}
export type MemberRole = 'voter' | 'learner';
export interface NativePeerStatus {
  node_id: number;
  url: string;
  member_role: MemberRole;
  is_self: boolean;
  is_leader: boolean;
  match_index: number;
  next_index: number;
  replication_lag: number;
  last_ack_ms?: number | null;
  state: string;
  snapshot_progress_pct?: number | null;
  healthy: boolean;
  rpc_errors: number;
}
export interface NativeClusterInfo {
  cluster_id: string;
  node_id: number;
  role: string;
  term: number;
  leader_id?: number | null;
  leader_url?: string | null;
  peer_count: number;
  voter_count: number;
  learner_count: number;
  quorum_size: number;
  healthy_voters: number;
  commit_index: number;
  last_log_index: number;
  last_applied: number;
  snapshot_index: number;
  config_index: number;
  lease_remaining_ms: number;
  wal_disk_bytes: number;
  snapshot_disk_bytes: number;
  pending_proposals: number;
  peers: NativePeerStatus[];
}
export interface ClusterStatusView {
  backend: MetadataBackend;
  clock_ms: number;
  native?: NativeClusterInfo | null;
}
export interface Membership {
  config_index: number;
  voters: Record<string, string>;
  learners?: Record<string, string>;
}
export type ConfChange =
  | { op: 'add_learner'; node_id: number; url: string }
  | { op: 'promote_voter'; node_id: number }
  | { op: 'demote_learner'; node_id: number }
  | { op: 'remove_node'; node_id: number }
  | { op: 'update_peer_url'; node_id: number; url: string };
export interface ClusterTransferResult {
  previous_leader_id: number;
  new_leader_id: number;
}
export interface ClusterSnapshotResult {
  last_included_index: number;
  last_included_term: number;
  size: number;
}
export interface ClusterMembershipResult {
  membership: Membership;
}
export interface OverviewResponse {
  version: string; restore_mode: boolean; storage_configured: boolean; backend: MetadataBackend; clock_ms: number;
  demand: { raw: number; compute: number; warm_slots: number; warm_target: number };
  streams: Status[];
  native?: NativeClusterInfo | null;
}
export const DEFAULT_WINDOW_BUDGET: WindowBudget = { max_open_windows: 1024, max_input_bytes: 256 * 1024 * 1024 };
export const DEFAULT_STATE_BYTES = 16 * 1024 * 1024;
export const DEFAULT_BACKLOG_BYTES = 20 * 1024 * 1024 * 1024;
