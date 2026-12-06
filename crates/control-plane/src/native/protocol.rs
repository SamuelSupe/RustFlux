use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Command;

pub type NodeId = u64;

pub const DEFAULT_SNAPSHOT_LOGS: u64 = 16_384;
pub const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;
pub const HEADER_FORWARDED: &str = "x-rustflux-forwarded";
pub const HEADER_LEADER: &str = "x-rustflux-leader";

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ClusterMeta {
    pub cluster_id: String,
    pub node_id: NodeId,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum EntryPayload {
    Noop,
    Command(Box<Command>),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub payload: EntryPayload,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub size: u64,
    pub sha256: [u8; 32],
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoteRequest {
    pub cluster_id: String,
    pub term: u64,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: u64,
    pub pre_vote: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppendRequest {
    pub cluster_id: String,
    pub term: u64,
    pub leader_id: NodeId,
    pub leader_url: String,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<Arc<LogEntry>>,
    pub leader_commit: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppendResponse {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
    pub conflict_term: Option<u64>,
    pub conflict_index: u64,
}

#[derive(Clone, Debug)]
pub struct SnapshotChunkRequest {
    pub cluster_id: String,
    pub term: u64,
    pub leader_id: NodeId,
    pub leader_url: String,
    pub meta: SnapshotMeta,
    pub offset: u64,
    pub data: Vec<u8>,
    pub done: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SnapshotChunkResponse {
    pub term: u64,
    pub accepted: bool,
}

/// Derive a deterministic cluster identifier from the sorted peer roster so nodes from
/// separate clusters can never accept each other's replication RPCs.
pub fn derive_cluster_id(peers: &BTreeMap<NodeId, String>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"rustflux-native-cluster-v1\0");
    for (id, url) in peers {
        hasher.update(id.to_le_bytes());
        hasher.update((url.len() as u64).to_le_bytes());
        hasher.update(url.as_bytes());
    }
    let digest = hasher.finalize();
    format!("{:x}", digest)[..32].to_owned()
}
