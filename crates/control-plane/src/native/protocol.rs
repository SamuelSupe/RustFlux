use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Command;

pub type NodeId = u64;
pub const FORMAT_VERSION: u32 = 2;
pub const DEFAULT_SNAPSHOT_LOGS: u64 = 16_384;
pub const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;
pub const HEADER_FORWARDED: &str = "x-rustflux-forwarded";
pub const HEADER_LEADER: &str = "x-rustflux-leader";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemberRole {
    Voter,
    Learner,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConfChange {
    AddLearner { node_id: NodeId, url: String },
    PromoteVoter { node_id: NodeId },
    DemoteLearner { node_id: NodeId },
    RemoveNode { node_id: NodeId },
    UpdatePeerUrl { node_id: NodeId, url: String },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Membership {
    pub config_index: u64,
    pub voters: BTreeMap<NodeId, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub learners: BTreeMap<NodeId, String>,
}

impl Membership {
    pub fn from_voters(voters: BTreeMap<NodeId, String>) -> Self {
        Self {
            config_index: 0,
            voters,
            learners: BTreeMap::new(),
        }
    }
    pub fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }
    pub fn is_voter(&self, id: NodeId) -> bool {
        self.voters.contains_key(&id)
    }
    pub fn is_learner(&self, id: NodeId) -> bool {
        self.learners.contains_key(&id)
    }
    pub fn contains(&self, id: NodeId) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }
    pub fn peer_count(&self) -> usize {
        self.voters.len() + self.learners.len()
    }
    pub fn peer_url(&self, id: NodeId) -> Option<&str> {
        self.voters
            .get(&id)
            .or_else(|| self.learners.get(&id))
            .map(String::as_str)
    }
    pub fn all_peers(&self) -> impl Iterator<Item = (NodeId, &str, MemberRole)> {
        self.voters
            .iter()
            .map(|(&id, u)| (id, u.as_str(), MemberRole::Voter))
            .chain(
                self.learners
                    .iter()
                    .map(|(&id, u)| (id, u.as_str(), MemberRole::Learner)),
            )
    }
    fn url_in_use(&self, url: &str, ignore: Option<NodeId>) -> bool {
        self.all_peers()
            .any(|(id, u, _)| Some(id) != ignore && u == url)
    }
    pub fn apply_change(&self, index: u64, change: &ConfChange) -> Result<Self> {
        let mut next = self.clone();
        next.config_index = index;
        match change {
            ConfChange::AddLearner { node_id, url } => {
                ensure!(
                    *node_id > 0 && !url.is_empty(),
                    "node_id must be > 0 and URL non-empty"
                );
                ensure!(!self.contains(*node_id), "node {node_id} already exists");
                ensure!(
                    !self.url_in_use(url, None),
                    "peer URL {url} already assigned"
                );
                next.learners.insert(*node_id, url.clone());
            }
            ConfChange::PromoteVoter { node_id } => {
                let Some(url) = next.learners.remove(node_id) else {
                    bail!("node {node_id} is not a learner");
                };
                next.voters.insert(*node_id, url);
            }
            ConfChange::DemoteLearner { node_id } => {
                ensure!(self.voters.len() > 1, "cannot demote last voter {node_id}");
                let Some(url) = next.voters.remove(node_id) else {
                    bail!("cannot demote voter {node_id}");
                };
                next.learners.insert(*node_id, url);
            }
            ConfChange::RemoveNode { node_id } => {
                ensure!(self.contains(*node_id), "node {node_id} not in cluster");
                ensure!(
                    !self.is_voter(*node_id) || self.voters.len() > 1,
                    "cannot remove last voter"
                );
                next.voters.remove(node_id);
                next.learners.remove(node_id);
            }
            ConfChange::UpdatePeerUrl { node_id, url } => {
                ensure!(
                    self.contains(*node_id) && !url.is_empty(),
                    "invalid node or empty URL"
                );
                ensure!(
                    !self.url_in_use(url, Some(*node_id)),
                    "peer URL {url} already assigned"
                );
                if let Some(s) = next
                    .voters
                    .get_mut(node_id)
                    .or_else(|| next.learners.get_mut(node_id))
                {
                    *s = url.clone();
                }
            }
        }
        Ok(next)
    }
}

/// O(log #terms) run-length encoded `(first_index, term)` index shared by `MemLog` & `LocalStore`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct TermRuns {
    runs: VecDeque<(u64, u64)>,
    last_index: u64,
}

impl TermRuns {
    pub(super) fn push(&mut self, index: u64, term: u64) {
        if self.runs.back().is_none_or(|&(_, t)| t != term) {
            self.runs.push_back((index, term));
        }
        self.last_index = index;
    }
    pub(super) fn clear(&mut self) {
        self.runs.clear();
        self.last_index = 0;
    }
    pub(super) fn first_index(&self) -> Option<u64> {
        self.runs.front().map(|&(i, _)| i)
    }
    pub(super) fn last_index(&self, snap_idx: u64) -> u64 {
        if self.runs.is_empty() {
            snap_idx
        } else {
            self.last_index
        }
    }
    pub(super) fn term_at(&self, index: u64, snap_idx: u64, snap_term: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if snap_idx > 0 && index == snap_idx {
            return Some(snap_term);
        }
        if self.runs.is_empty() || index < self.runs[0].0 || index > self.last_index {
            return None;
        }
        let p = self.runs.partition_point(|&(start, _)| start <= index);
        Some(self.runs[p - 1].1)
    }
    pub(super) fn first_index_of_term(&self, target: u64, at: u64, si: u64, st: u64) -> u64 {
        let mut first = at;
        if !self.runs.is_empty() && at >= self.runs[0].0 {
            let p = self
                .runs
                .partition_point(|&(s, _)| s <= at.min(self.last_index));
            if p > 0 && self.runs[p - 1].1 == target {
                first = self.runs[p - 1].0;
            }
        }
        if st == target && si > 0 {
            first.min(si)
        } else {
            first
        }
    }
    pub(super) fn last_index_of_term(&self, target: u64, si: u64, st: u64) -> Option<u64> {
        for (i, &(_, t)) in self.runs.iter().enumerate().rev() {
            if t == target {
                return Some(if i + 1 < self.runs.len() {
                    self.runs[i + 1].0 - 1
                } else {
                    self.last_index
                });
            }
        }
        (st == target && si > 0).then_some(si)
    }
    pub(super) fn truncate_from(&mut self, from: u64) {
        if self.runs.is_empty() || from > self.last_index {
            return;
        }
        while self.runs.back().is_some_and(|&(s, _)| s >= from) {
            self.runs.pop_back();
        }
        self.last_index = if self.runs.is_empty() { 0 } else { from - 1 };
    }
    pub(super) fn prune_before(&mut self, new_first: u64) {
        if self.runs.is_empty() || new_first <= self.runs[0].0 {
            return;
        }
        if new_first > self.last_index {
            self.clear();
            return;
        }
        while self.runs.len() >= 2 && self.runs[1].0 <= new_first {
            self.runs.pop_front();
        }
        self.runs[0].0 = new_first;
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ClusterMeta {
    pub format_version: u32,
    pub cluster_id: String,
    pub node_id: NodeId,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum EntryPayload {
    Noop,
    Command(Box<Command>),
    ConfChange(Membership),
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
    pub membership: Membership,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoteRequest {
    pub cluster_id: Arc<str>,
    pub term: u64,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: u64,
    pub pre_vote: bool,
    #[serde(default)]
    pub force_transfer: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppendRequest {
    pub cluster_id: Arc<str>,
    pub term: u64,
    pub leader_id: NodeId,
    pub leader_url: Arc<str>,
    pub seq: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<Arc<LogEntry>>,
    pub leader_commit: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct AppendResponse {
    pub term: u64,
    pub seq: u64,
    pub success: bool,
    pub match_index: u64,
    pub conflict_term: Option<u64>,
    pub conflict_index: u64,
}

impl AppendResponse {
    pub fn reject(term: u64, seq: u64) -> Self {
        Self {
            term,
            seq,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
pub struct SnapshotChunkRequest {
    pub cluster_id: Arc<str>,
    pub term: u64,
    pub leader_id: NodeId,
    pub leader_url: Arc<str>,
    pub meta: SnapshotMeta,
    pub offset: u64,
    pub data: Vec<u8>,
    pub done: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SnapshotChunkResponse {
    pub term: u64,
    pub accepted: bool,
    pub next_offset: u64,
    pub already_installed: bool,
}

impl SnapshotChunkResponse {
    pub fn reject(term: u64) -> Self {
        Self {
            term,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TimeoutNowRequest {
    pub cluster_id: Arc<str>,
    pub term: u64,
    pub from_leader_id: NodeId,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TimeoutNowResponse {
    pub term: u64,
    pub accepted: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReadIndexRequest {
    pub cluster_id: Arc<str>,
    pub from_node_id: NodeId,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReadIndexResponse {
    pub term: u64,
    pub ok: bool,
    pub read_index: u64,
    pub leader_url: Option<String>,
}

pub fn derive_cluster_id(peers: &BTreeMap<NodeId, String>) -> String {
    let mut h = Sha256::new();
    h.update(b"rustflux-native-cluster-v2\0");
    for (id, url) in peers {
        h.update(id.to_le_bytes());
        h.update((url.len() as u64).to_le_bytes());
        h.update(url.as_bytes());
    }
    format!("{:x}", h.finalize())[..32].to_owned()
}
