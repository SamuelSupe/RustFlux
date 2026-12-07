use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use anyhow::{Result, anyhow, ensure};

use super::protocol::{
    AppendRequest, AppendResponse, ConfChange, EntryPayload, HardState, LogEntry, Membership,
    NodeId, ReadIndexResponse, SnapshotChunkRequest, SnapshotChunkResponse, SnapshotMeta, TermRuns,
    TimeoutNowRequest, TimeoutNowResponse, VoteRequest, VoteResponse,
};
use crate::{Command, NativePeerStatus, stamp};

pub(super) const HEARTBEAT_INTERVAL_MS: u64 = 150;
pub(super) const ELECTION_TIMEOUT_MIN_MS: u64 = 900;
pub(super) const ELECTION_TIMEOUT_MAX_MS: u64 = 1600;
pub(super) const LEASE_WINDOW_MS: u64 = 550; // < ELECTION_TIMEOUT_MIN / 1.5 (600ms)
pub(super) const PROBE_STALE_MS: u64 = 600;
pub(super) const SNAPSHOT_STALE_MS: u64 = 1_500;
pub(super) const READ_BARRIER_TIMEOUT_MS: u64 = 5_000;
pub(super) const TRANSFER_TIMEOUT_MS: u64 = 3_000;
pub(super) const MAX_GROUP_BATCH: usize = 4096;
pub(super) const MAX_APPEND_ENTRIES: usize = 2048;
pub(super) const MAX_APPEND_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_INFLIGHT_APPENDS: usize = 8;
pub(super) const MEM_TAIL_CAPACITY: usize = 4096;
pub(super) const PROMOTE_MAX_LAG: u64 = 64;
const SNAPSHOT_MAX_RETRIES: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum NodeRole {
    Follower = 0,
    Candidate = 1,
    Leader = 2,
}
impl NodeRole {
    pub(super) fn as_str(self) -> &'static str {
        ["follower", "candidate", "leader"][self as usize]
    }
}

#[derive(Debug)]
pub(super) enum NativeError {
    NotLeader(Option<String>),
    Invalid(String),
    Conflict(String),
    Unavailable(anyhow::Error),
}
impl std::fmt::Display for NativeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader(Some(u)) => write!(f, "not leader (current leader: {u})"),
            Self::NotLeader(None) => f.write_str("no active leader elected"),
            Self::Invalid(m) => write!(f, "invalid cluster operation: {m}"),
            Self::Conflict(m) => write!(f, "cluster operation conflict: {m}"),
            Self::Unavailable(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for NativeError {}

#[derive(Clone, Debug)]
pub(super) struct FollowerAppendResult {
    pub resp: AppendResponse,
    pub adopted_cid: Option<String>,
    pub truncated_from: Option<u64>,
    pub appended: Vec<Arc<LogEntry>>,
    pub disk_last_index: u64,
}

/// Shared log storage trait implemented by both `LocalStore` and DST `SimDisk`.
pub(super) trait FollowerLog {
    fn snapshot_index(&self) -> u64;
    fn snapshot_term(&self) -> u64;
    fn last_index(&self) -> u64;
    fn term_at(&self, index: u64) -> Option<u64>;
    fn first_index_of_term(&self, target_term: u64, at_index: u64) -> u64;
    fn truncate_from(&mut self, from_index: u64) -> Result<()>;
    fn append_entries(&mut self, entries: &[Arc<LogEntry>]) -> Result<()>;
}

pub(super) fn apply_follower_append_to_log<L: FollowerLog>(
    log: &mut L,
    req: AppendRequest,
    committed: u64,
    last_new: u64,
    adopted_cid: Option<String>,
) -> Result<FollowerAppendResult> {
    let (si, li) = (log.snapshot_index(), log.last_index());
    let fail = |match_index, conflict_term, conflict_index, adopted_cid| {
        let resp = AppendResponse {
            match_index,
            conflict_term,
            conflict_index,
            ..Default::default()
        };
        Ok(FollowerAppendResult {
            resp,
            adopted_cid,
            truncated_from: None,
            appended: Vec::new(),
            disk_last_index: li,
        })
    };
    if req.prev_log_index > li {
        return fail(li, None, li + 1, adopted_cid);
    }
    if req.prev_log_index < si {
        let st = log.snapshot_term();
        if req.entries.iter().any(|e| e.index == si && e.term != st) {
            return fail(si, Some(st), si + 1, adopted_cid);
        }
    } else {
        let lt = log.term_at(req.prev_log_index);
        if lt != Some(req.prev_log_term) {
            let ci = lt.map_or(si + 1, |ct| log.first_index_of_term(ct, req.prev_log_index));
            return fail(si, lt, ci, adopted_cid);
        }
    }
    let (mut trunc, mut to_app) = (None, Vec::new());
    for e in req.entries {
        if e.index <= si {
            continue;
        }
        if let Some(et) = log.term_at(e.index) {
            if et == e.term {
                continue;
            }
            ensure!(
                e.index > committed,
                "leader conflicted with committed {}",
                e.index
            );
            log.truncate_from(e.index)?;
            trunc = Some(trunc.map_or(e.index, |p: u64| p.min(e.index)));
        }
        to_app.push(e);
    }
    if !to_app.is_empty() {
        log.append_entries(&to_app)?;
    }
    let resp = AppendResponse {
        success: true,
        match_index: last_new.max(si),
        ..Default::default()
    };
    Ok(FollowerAppendResult {
        resp,
        adopted_cid,
        truncated_from: trunc,
        appended: to_app,
        disk_last_index: log.last_index(),
    })
}

#[derive(Clone, Debug)]
struct PeerProgress {
    url: Arc<str>,
    next_index: u64,
    match_index: u64,
    pipelining: bool,
    inflight: VecDeque<(u64, u64, u64)>,
    snap: Option<(SnapshotMeta, u64, Option<u64>)>,
    last_ack_ms: Option<u64>,
    last_ack_seq: u64,
    rpc_errors: u64,
    consecutive_errors: u32,
    read_probe: bool,
}
impl PeerProgress {
    fn new(url: &str, next_index: u64) -> Self {
        Self {
            url: Arc::from(url),
            next_index,
            match_index: 0,
            pipelining: false,
            inflight: VecDeque::new(),
            snap: None,
            last_ack_ms: None,
            last_ack_seq: 0,
            rpc_errors: 0,
            consecutive_errors: 0,
            read_probe: false,
        }
    }
    fn reset_probe(&mut self) {
        self.pipelining = false;
        self.inflight.clear();
        self.snap = None;
    }
}

/// Lock-free O(1)-space in-memory mirror of WAL terms (`TermRuns`), recent tail, and ConfChanges.
#[derive(Clone, Debug, Default)]
pub(super) struct MemLog {
    snapshot: Option<SnapshotMeta>,
    runs: TermRuns,
    tail: VecDeque<Arc<LogEntry>>,
    conf_changes: BTreeMap<u64, Membership>,
}
impl MemLog {
    pub(super) fn new(
        snapshot: Option<SnapshotMeta>,
        runs: TermRuns,
        tail: VecDeque<Arc<LogEntry>>,
        ccs: Vec<(u64, Membership)>,
    ) -> Self {
        Self {
            snapshot,
            runs,
            tail,
            conf_changes: ccs.into_iter().collect(),
        }
    }
    pub(super) fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.snapshot.clone()
    }
    pub(super) fn snapshot_index(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_index)
    }
    pub(super) fn snapshot_term(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_term)
    }
    pub(super) fn first_wal_index(&self) -> Option<u64> {
        self.runs.first_index()
    }
    pub(super) fn last_index(&self) -> u64 {
        self.runs.last_index(self.snapshot_index())
    }
    pub(super) fn term_at(&self, i: u64) -> Option<u64> {
        self.runs
            .term_at(i, self.snapshot_index(), self.snapshot_term())
    }
    pub(super) fn last_index_of_term(&self, t: u64) -> Option<u64> {
        self.runs
            .last_index_of_term(t, self.snapshot_index(), self.snapshot_term())
    }
    pub(super) fn append(&mut self, entries: &[Arc<LogEntry>]) -> bool {
        let mut saw_cc = false;
        for e in entries {
            self.runs.push(e.index, e.term);
            if let EntryPayload::ConfChange(cc) = &e.payload {
                self.conf_changes.insert(e.index, cc.clone());
                saw_cc = true;
            }
            if self.tail.len() == MEM_TAIL_CAPACITY {
                self.tail.pop_front();
            }
            self.tail.push_back(Arc::clone(e));
        }
        saw_cc
    }
    pub(super) fn truncate_from(&mut self, from: u64) -> bool {
        if from > self.last_index() {
            return false;
        }
        self.runs.truncate_from(from);
        let had_cc = !self.conf_changes.split_off(&from).is_empty();
        while self.tail.back().is_some_and(|e| e.index >= from) {
            self.tail.pop_back();
        }
        had_cc
    }
    pub(super) fn install_snapshot(&mut self, meta: SnapshotMeta) {
        self.snapshot = Some(meta);
        self.runs.clear();
        self.tail.clear();
        self.conf_changes.clear();
    }
    /// Preserves any unflushed entries `> snap_idx` even when `first_wal == None` (Invariant I8 / CE-1).
    pub(super) fn update_local_snapshot(&mut self, meta: SnapshotMeta, first_wal: Option<u64>) {
        let si = meta.last_included_index;
        if self
            .snapshot
            .as_ref()
            .is_none_or(|e| si > e.last_included_index)
        {
            self.snapshot = Some(meta);
        }
        self.conf_changes.retain(|&idx, _| idx > si);
        let cut = first_wal.unwrap_or(self.snapshot_index() + 1);
        self.runs.prune_before(cut);
        while self.tail.front().is_some_and(|e| e.index < cut) {
            self.tail.pop_front();
        }
    }
    pub(super) fn read_cached(&self, start: u64, max: usize) -> Option<Vec<Arc<LogEntry>>> {
        if max == 0 || start > self.last_index() {
            return Some(Vec::new());
        }
        let first = self.tail.front()?;
        let skip = start.checked_sub(first.index)? as usize;
        Some(
            self.tail
                .iter()
                .skip(skip)
                .take(max)
                .map(Arc::clone)
                .collect(),
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct RaftCounters {
    pub elections_started: u64,
    pub leader_changes: u64,
    pub step_downs: u64,
    pub transfers_completed: u64,
    pub snapshots_completed: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct HotState {
    pub role: NodeRole,
    #[cfg_attr(not(test), allow(dead_code))]
    pub ready_to_serve: bool,
    pub term: u64,
    pub commit_index: u64,
    pub last_log_index: u64,
    pub last_applied: u64,
    pub snapshot_index: u64,
    pub pending_proposals: u64,
    pub lease_until_ms: Option<u64>,
    pub leader_fresh_until_ms: Option<u64>,
}

#[derive(Clone, Debug)]
pub(super) struct CoreView {
    pub cluster_id: Arc<str>,
    pub self_url: Arc<str>,
    pub hot: HotState,
    pub leader_id: Option<NodeId>,
    pub leader_url: Option<String>,
    pub membership: Arc<Membership>,
    pub peers: Vec<NativePeerStatus>,
    pub counters: RaftCounters,
}

#[derive(Clone, Debug)]
pub(super) enum WalTask {
    HardState(u64, HardState, u64, Option<(u64, u64)>),
    LeaderAppend(u64, Vec<Arc<LogEntry>>),
    FollowerAppend {
        req_id: u64,
        adopt_cid: Option<String>,
        hard_state: Option<(HardState, u64)>,
        committed: u64,
        last_new_index: u64,
        req: AppendRequest,
    },
    SnapshotChunk {
        req_id: u64,
        adopt_cid: Option<String>,
        hard_state: Option<(HardState, u64)>,
        req: SnapshotChunkRequest,
    },
}

#[derive(Debug)]
pub(super) enum CoreReply {
    Vote(VoteResponse),
    Append(AppendResponse),
    SnapshotChunk(SnapshotChunkResponse),
    TimeoutNow(TimeoutNowResponse),
    ReadIndex(ReadIndexResponse),
    ProposalErr(NativeError),
    ReadBarrier(Result<u64, NativeError>),
    Transfer(Result<NodeId, NativeError>),
}

#[derive(Debug)]
pub(super) enum CoreInput {
    HeartbeatTick,
    ElectionTimeout,
    ProposeCommands(Vec<(u64, Command)>, u64),
    ProposeConfChange(u64, ConfChange, u64),
    ReadIndex(u64, Option<String>),
    TransferLeader(u64, Option<NodeId>),
    ManualSnapshot,
    VoteReq(u64, VoteRequest),
    AppendReq(u64, AppendRequest),
    SnapshotChunkReq(u64, SnapshotChunkRequest),
    TimeoutNowReq(u64, TimeoutNowRequest),
    LocalWalFlushed(u64, u64, u64),
    LocalWalError(u64, anyhow::Error),
    HardStateSaved(u64, Result<(u64, u64, bool)>),
    FollowerAppendDone(u64, u64, u64, u64, u64, Result<FollowerAppendResult>),
    SnapshotChunkProcessed(u64, Option<String>, bool, SnapshotChunkResponse),
    SnapshotInstalled(u64, u64, Option<String>, SnapshotMeta, u64, u64),
    SnapshotInstallFailed(u64, u64),
    Applied(u64, u64),
    VoteResp(bool, u64, NodeId, Result<VoteResponse>),
    AppendResp(u64, NodeId, u64, u64, u64, Result<AppendResponse>),
    SnapshotResp(
        u64,
        NodeId,
        u64,
        SnapshotMeta,
        u64,
        u64,
        bool,
        Result<SnapshotChunkResponse>,
    ),
    SnapshotCreated(Result<(SnapshotMeta, Option<u64>)>),
}

#[derive(Debug)]
pub(super) enum RaftAction {
    Wal(WalTask),
    SendVote(NodeId, Arc<str>, VoteRequest),
    SendAppend(NodeId, Arc<str>, u64, u64, AppendRequest, bool),
    SendSnapshotChunk(NodeId, Arc<str>, u64, u64, SnapshotMeta, u64),
    SendTimeoutNow(NodeId, Arc<str>, TimeoutNowRequest),
    Reply(u64, CoreReply),
    ApplyCommitted(u64, u64, Option<Vec<Arc<LogEntry>>>, Vec<(u64, u64)>),
    TriggerSnapshot(u64),
    SyncHotState(HotState),
    PublishView(Arc<CoreView>),
}

#[derive(Clone, Debug)]
enum HsKind {
    InitSingle,
    Election(u64, bool),
    Vote(u64, u64, Option<NodeId>),
    StepDown,
}

struct Ctx<'a> {
    out: &'a mut Vec<RaftAction>,
    now: u64,
    jitter: u64,
}
impl Ctx<'_> {
    #[inline]
    fn push(&mut self, a: RaftAction) {
        self.out.push(a);
    }
    #[inline]
    fn reply(&mut self, id: u64, r: CoreReply) {
        self.out.push(RaftAction::Reply(id, r));
    }
    #[inline]
    fn vote(&mut self, id: u64, term: u64, vote_granted: bool) {
        self.reply(id, CoreReply::Vote(VoteResponse { term, vote_granted }));
    }
    #[inline]
    fn reject_app(&mut self, id: u64, term: u64, seq: u64) {
        self.reply(id, CoreReply::Append(AppendResponse::reject(term, seq)));
    }
    #[inline]
    fn snap_rep(
        &mut self,
        id: u64,
        term: u64,
        accepted: bool,
        next_offset: u64,
        already_installed: bool,
    ) {
        let r = SnapshotChunkResponse {
            term,
            accepted,
            next_offset,
            already_installed,
        };
        self.reply(id, CoreReply::SnapshotChunk(r));
    }
    #[inline]
    fn send_snap(&mut self, p: NodeId, u: Arc<str>, t: u64, m: SnapshotMeta, off: u64) {
        self.push(RaftAction::SendSnapshotChunk(p, u, t, self.now, m, off));
    }
    #[inline]
    fn prop_err(&mut self, id: u64, e: NativeError) {
        self.reply(id, CoreReply::ProposalErr(e));
    }
    #[inline]
    fn xfer(&mut self, id: u64, r: Result<NodeId, NativeError>) {
        self.reply(id, CoreReply::Transfer(r));
    }
}

#[derive(Default)]
pub(super) struct CoreInit {
    pub self_id: NodeId,
    pub self_url: String,
    pub cluster_id: Option<String>,
    pub base_membership: Membership,
    pub hard_state: HardState,
    pub mem_log: MemLog,
    pub local_flushed_index: u64,
    pub initial_commit: u64,
    pub initial_applied: u64,
    pub initial_clock_ms: u64,
    pub snapshot_logs: u64,
    pub now_ms: u64,
    pub initial_jitter_ms: u64,
}

/// Deterministic, Sans-IO Raft Consensus Core.
pub(super) struct RaftCore {
    pub(super) self_id: NodeId,
    pub(super) self_url: Arc<str>,
    pub(super) cluster_id: Option<Arc<str>>,
    base_membership: Arc<Membership>,
    committed_membership: Arc<Membership>,
    effective_membership: Arc<Membership>,
    membership_dirty: bool,
    pending_conf_index: Option<u64>,
    pub(super) mem_log: MemLog,
    pub(super) local_flushed_index: u64,
    wal_inflight: bool,
    installing_snapshot: bool,
    queued_proposals: VecDeque<(u64, EntryPayload)>,
    pending_proposals: VecDeque<(u64, u64)>,
    pending_applied_dispatch: u64,
    pub(super) role: NodeRole,
    pub(super) current_term: u64,
    pub(super) voted_for: Option<NodeId>,
    pub(super) leader_id: Option<NodeId>,
    pub(super) leader_url: Option<String>,
    pub(super) commit_index: u64,
    pub(super) last_applied: u64,
    pub(super) noop_index: u64,
    pub(super) logical_clock_ms: u64,
    leader_since_ms: u64,
    last_leader_contact_ms: u64,
    election_deadline_ms: u64,
    pre_voting: bool,
    pre_votes: BTreeSet<NodeId>,
    votes: BTreeSet<NodeId>,
    next_rpc_seq: u64,
    next_hs_token: u64,
    pending_hs: BTreeMap<u64, HsKind>,
    peers: BTreeMap<NodeId, PeerProgress>,
    read_barriers: Vec<(u64, u64, u64, u64)>,
    active_transfer: Option<(u64, NodeId, u64, Option<u64>)>,
    snapshot_logs: u64,
    pub(super) snapshot_in_progress: bool,
    pub(super) counters: RaftCounters,
}

impl RaftCore {
    pub(super) fn new(i: CoreInit) -> (Self, Vec<RaftAction>) {
        let base = Arc::new(i.base_membership);
        // Invariant I2 (Bug #1): suppress votes on restart when term > 0.
        let contact = if i.hard_state.current_term > 0 {
            i.now_ms
        } else {
            i.now_ms.saturating_sub(ELECTION_TIMEOUT_MAX_MS)
        };
        let mut c = Self {
            self_id: i.self_id,
            self_url: Arc::from(i.self_url),
            cluster_id: i.cluster_id.map(Arc::from),
            committed_membership: Arc::clone(&base),
            effective_membership: Arc::clone(&base),
            base_membership: base,
            membership_dirty: true,
            pending_conf_index: None,
            mem_log: i.mem_log,
            local_flushed_index: i.local_flushed_index,
            wal_inflight: false,
            installing_snapshot: false,
            queued_proposals: VecDeque::new(),
            pending_proposals: VecDeque::new(),
            pending_applied_dispatch: i.initial_applied,
            role: NodeRole::Follower,
            current_term: i.hard_state.current_term,
            voted_for: i.hard_state.voted_for,
            leader_id: None,
            leader_url: None,
            commit_index: i.initial_commit,
            last_applied: i.initial_applied,
            noop_index: i.initial_commit,
            logical_clock_ms: i.initial_clock_ms,
            leader_since_ms: i.now_ms,
            last_leader_contact_ms: contact,
            election_deadline_ms: i.now_ms + ELECTION_TIMEOUT_MIN_MS + i.initial_jitter_ms,
            pre_voting: false,
            pre_votes: BTreeSet::new(),
            votes: BTreeSet::new(),
            next_rpc_seq: 1,
            next_hs_token: 1,
            pending_hs: BTreeMap::new(),
            peers: BTreeMap::new(),
            read_barriers: Vec::new(),
            active_transfer: None,
            snapshot_logs: i.snapshot_logs.max(128),
            snapshot_in_progress: false,
            counters: RaftCounters::default(),
        };
        c.recompute_memberships();
        let mut actions = Vec::new();
        let mut cx = Ctx {
            out: &mut actions,
            now: i.now_ms,
            jitter: i.initial_jitter_ms,
        };
        if c.is_single_voter() {
            (c.role, c.leader_id, c.leader_url) = (
                NodeRole::Leader,
                Some(c.self_id),
                Some(c.self_url.to_string()),
            );
            if c.current_term == 0 {
                (c.current_term, c.voted_for) = (1, Some(c.self_id));
                c.emit_hs(HsKind::InitSingle, None, &mut cx);
            }
            c.sync_peers();
        }
        c.emit_view(&mut cx, true);
        (c, actions)
    }

    pub(super) fn election_deadline_ms(&self) -> u64 {
        self.election_deadline_ms
    }
    pub(super) fn should_watch_election(&self) -> bool {
        self.cluster_id.is_some()
            && self.role != NodeRole::Leader
            && self.effective_membership.is_voter(self.self_id)
            && !self.is_single_voter()
    }
    /// Invariant I6 (CE-5): single-voter fast paths require BOTH committed & effective single-voter.
    pub(super) fn is_single_voter(&self) -> bool {
        self.committed_membership.voters.len() == 1
            && self.effective_membership.voters.len() == 1
            && self.effective_membership.is_voter(self.self_id)
    }
    pub(super) fn is_ready_leader(&self) -> bool {
        self.role == NodeRole::Leader
            && self.last_applied >= self.noop_index
            && self.active_transfer.is_none()
            && self.effective_membership.is_voter(self.self_id)
    }
    #[cfg(test)]
    pub(super) fn committed_membership(&self) -> &Membership {
        &self.committed_membership
    }
    #[cfg(test)]
    pub(super) fn is_peer_pipelining(&self, id: NodeId) -> bool {
        self.peers
            .get(&id)
            .is_some_and(|p| p.pipelining && p.snap.is_none())
    }
    #[cfg(test)]
    pub(super) fn peer_next_index(&self, id: NodeId) -> Option<u64> {
        self.peers.get(&id).map(|p| p.next_index)
    }

    fn not_leader_err(&self) -> NativeError {
        NativeError::NotLeader(
            (self.role != NodeRole::Leader)
                .then(|| self.leader_url.clone())
                .flatten(),
        )
    }

    pub(super) fn hot_state(&self, now: u64) -> HotState {
        let ready = self.is_ready_leader();
        let lease = ready.then(|| self.quorum_lease_until_ms(now)).flatten();
        let fresh = match self.role {
            NodeRole::Leader => lease,
            NodeRole::Follower if self.leader_url.is_some() => Some(
                self.last_leader_contact_ms
                    .saturating_add(ELECTION_TIMEOUT_MAX_MS),
            ),
            _ => None,
        };
        HotState {
            role: self.role,
            ready_to_serve: ready,
            term: self.current_term,
            commit_index: self.commit_index,
            last_log_index: self.mem_log.last_index(),
            last_applied: self.last_applied,
            snapshot_index: self.mem_log.snapshot_index(),
            pending_proposals: (self.pending_proposals.len() + self.queued_proposals.len()) as u64,
            lease_until_ms: lease,
            leader_fresh_until_ms: fresh,
        }
    }

    pub(super) fn build_view(&self, now: u64) -> Arc<CoreView> {
        let hot = self.hot_state(now);
        let ll = hot.last_log_index;
        let peers = self
            .effective_membership
            .all_peers()
            .map(|(id, url, member_role)| {
                let (is_self, is_leader) = (id == self.self_id, self.leader_id == Some(id));
                let mut st = NativePeerStatus {
                    node_id: id,
                    url: url.to_owned(),
                    member_role,
                    is_self,
                    is_leader,
                    match_index: 0,
                    next_index: 0,
                    replication_lag: 0,
                    last_ack_ms: None,
                    state: String::new(),
                    snapshot_progress_pct: None,
                    healthy: false,
                    rpc_errors: 0,
                };
                if is_self {
                    (
                        st.match_index,
                        st.next_index,
                        st.last_ack_ms,
                        st.state,
                        st.healthy,
                    ) = (
                        self.local_flushed_index,
                        ll + 1,
                        Some(0),
                        "self".into(),
                        true,
                    );
                } else if let Some(p) = self.peers.get(&id) {
                    let age = p.last_ack_ms.map(|t| now.saturating_sub(t));
                    let s = if p.snap.is_some() {
                        "snapshot"
                    } else if p.pipelining {
                        "replicate"
                    } else {
                        "probe"
                    };
                    let pct = p.snap.as_ref().and_then(|(m, o, _)| {
                        (m.size > 0).then(|| (o.saturating_mul(100) / m.size).min(100) as u8)
                    });
                    (st.match_index, st.next_index, st.replication_lag) = (
                        p.match_index,
                        p.next_index,
                        ll.saturating_sub(p.match_index),
                    );
                    (
                        st.last_ack_ms,
                        st.state,
                        st.snapshot_progress_pct,
                        st.rpc_errors,
                    ) = (age, s.into(), pct, p.rpc_errors);
                    st.healthy = self.role == NodeRole::Leader
                        && age.is_some_and(|a| a < ELECTION_TIMEOUT_MIN_MS);
                } else {
                    st.state = if is_leader { "leader" } else { "peer" }.into();
                    st.healthy = is_leader
                        && self.role == NodeRole::Follower
                        && now.saturating_sub(self.last_leader_contact_ms)
                            < ELECTION_TIMEOUT_MIN_MS;
                }
                st
            })
            .collect();
        Arc::new(CoreView {
            cluster_id: self.cluster_id.clone().unwrap_or_else(|| Arc::from("")),
            self_url: Arc::clone(&self.self_url),
            hot,
            leader_id: self.leader_id,
            leader_url: self.leader_url.clone(),
            membership: Arc::clone(&self.effective_membership),
            peers,
            counters: self.counters.clone(),
        })
    }

    /// Unified Sans-IO state transition writing actions into a caller-reused `out` buffer.
    pub(super) fn step(
        &mut self,
        out: &mut Vec<RaftAction>,
        now: u64,
        jitter: u64,
        input: CoreInput,
    ) {
        out.clear();
        let cx = &mut Ctx { out, now, jitter };
        match input {
            CoreInput::HeartbeatTick => self.on_heartbeat_tick(cx),
            CoreInput::ElectionTimeout if self.should_watch_election() => self.start_pre_vote(cx),
            CoreInput::ElectionTimeout => {}
            CoreInput::ProposeCommands(props, wall) => {
                if !self.is_ready_leader() {
                    for (id, _) in props {
                        cx.prop_err(id, self.not_leader_err());
                    }
                    return;
                }
                for (id, cmd) in props {
                    self.queued_proposals
                        .push_back((id, EntryPayload::Command(Box::new(cmd))));
                }
                self.flush_queued(cx, wall);
            }
            CoreInput::ProposeConfChange(id, cc, wall) => self.on_propose_cc(cx, id, cc, wall),
            CoreInput::ReadIndex(id, cid) => self.on_read_index(cx, id, cid.as_deref()),
            CoreInput::TransferLeader(id, tgt) => self.on_transfer(cx, id, tgt),
            CoreInput::ManualSnapshot => self.maybe_snapshot(cx, true),
            CoreInput::VoteReq(id, req) => self.on_vote_req(cx, id, req),
            CoreInput::AppendReq(id, req) => self.on_append_req(cx, id, req),
            CoreInput::SnapshotChunkReq(id, req) => self.on_snap_req(cx, id, req),
            CoreInput::TimeoutNowReq(id, req) => {
                let ok = self.cluster_id.as_deref() == Some(req.cluster_id.as_ref())
                    && req.term == self.current_term
                    && self.effective_membership.is_voter(self.self_id)
                    && self.effective_membership.is_voter(req.from_leader_id);
                cx.reply(
                    id,
                    CoreReply::TimeoutNow(TimeoutNowResponse {
                        term: self.current_term,
                        accepted: ok,
                    }),
                );
                if ok && self.role != NodeRole::Leader {
                    self.start_election(cx, true);
                }
            }
            CoreInput::LocalWalFlushed(term, last, wall) => {
                if term == self.current_term && self.role == NodeRole::Leader {
                    self.wal_inflight = false;
                    self.local_flushed_index = self.local_flushed_index.max(last);
                    self.advance_commit(cx);
                    self.flush_queued(cx, wall);
                }
            }
            CoreInput::LocalWalError(term, err) => self.on_wal_error(cx, term, err),
            CoreInput::HardStateSaved(tok, res) => self.on_hs_saved(cx, tok, res),
            CoreInput::FollowerAppendDone(id, t, seq, lc, ln, res) => {
                self.on_follower_append_done(cx, (id, t, seq, lc, ln), res)
            }
            CoreInput::SnapshotChunkProcessed(id, cid, was_done, resp) => {
                if was_done {
                    self.installing_snapshot = false;
                }
                if resp.accepted
                    && let Some(c) = cid
                {
                    self.cluster_id.get_or_insert_with(|| Arc::from(c));
                }
                cx.reply(id, CoreReply::SnapshotChunk(resp));
            }
            CoreInput::SnapshotInstalled(id, term, cid, meta, clk, no) => {
                self.installing_snapshot = false;
                if let Some(c) = cid {
                    self.cluster_id.get_or_insert_with(|| Arc::from(c));
                }
                if meta.last_included_index > self.commit_index {
                    let idx = meta.last_included_index;
                    self.base_membership = Arc::new(meta.membership.clone());
                    self.mem_log.install_snapshot(meta);
                    (
                        self.local_flushed_index,
                        self.commit_index,
                        self.last_applied,
                        self.pending_applied_dispatch,
                    ) = (idx, idx, idx, idx);
                    self.logical_clock_ms = self.logical_clock_ms.max(clk);
                    self.membership_dirty = true;
                    self.recompute_memberships();
                }
                cx.snap_rep(id, term.max(self.current_term), true, no, false);
                self.emit_view(cx, true);
            }
            CoreInput::SnapshotInstallFailed(id, term) => {
                self.installing_snapshot = false;
                cx.snap_rep(id, term.max(self.current_term), false, 0, false);
            }
            CoreInput::Applied(la, clk) => {
                let was = self.is_ready_leader();
                (self.last_applied, self.logical_clock_ms) =
                    (self.last_applied.max(la), self.logical_clock_ms.max(clk));
                self.resolve_read_barriers(cx);
                self.maybe_snapshot(cx, false);
                self.emit_view(cx, self.is_ready_leader() != was);
            }
            CoreInput::VoteResp(pre, term, peer, resp) => {
                self.on_vote_resp(cx, pre, term, peer, resp)
            }
            CoreInput::AppendResp(t, p, seq, sat, sl, resp) => {
                self.on_append_resp(cx, (t, p, seq, sat, sl), resp)
            }
            CoreInput::SnapshotResp(t, p, sat, m, o, no, d, resp) => {
                self.on_snap_resp(cx, (t, p, sat, o, no, d), m, resp)
            }
            CoreInput::SnapshotCreated(res) => {
                self.snapshot_in_progress = false;
                match res {
                    Ok((m, fw)) => {
                        self.counters.snapshots_completed += 1;
                        if m.last_included_index >= self.mem_log.snapshot_index() {
                            (self.base_membership, self.membership_dirty) =
                                (Arc::new(m.membership.clone()), true);
                        }
                        self.mem_log.update_local_snapshot(m, fw);
                        self.recompute_memberships();
                        self.emit_view(cx, true);
                    }
                    Err(e) => tracing::warn!(%e, "background metadata snapshot failed"),
                }
            }
        }
    }

    pub(super) fn fail_all_pending(&mut self, out: &mut Vec<RaftAction>) {
        let l = &self.leader_url;
        for (id, _) in self.queued_proposals.drain(..) {
            out.push(RaftAction::Reply(
                id,
                CoreReply::ProposalErr(NativeError::NotLeader(l.clone())),
            ));
        }
        for (_, id) in self.pending_proposals.drain(..) {
            out.push(RaftAction::Reply(
                id,
                CoreReply::ProposalErr(NativeError::Unavailable(anyhow!(
                    "outcome of an appended proposal could not be confirmed"
                ))),
            ));
        }
        for (id, _, _, _) in self.read_barriers.drain(..) {
            out.push(RaftAction::Reply(
                id,
                CoreReply::ReadBarrier(Err(NativeError::NotLeader(l.clone()))),
            ));
        }
        if let Some((id, _, _, _)) = self.active_transfer.take() {
            out.push(RaftAction::Reply(
                id,
                CoreReply::Transfer(Err(NativeError::Unavailable(anyhow!(
                    "outcome of the leadership transfer could not be confirmed"
                )))),
            ));
        }
    }

    fn on_heartbeat_tick(&mut self, cx: &mut Ctx<'_>) {
        if self.role != NodeRole::Leader {
            return;
        }
        if let Some((id, tgt, dl, sent)) = self.active_transfer {
            if cx.now >= dl {
                self.active_transfer = None;
                cx.xfer(
                    id,
                    Err(NativeError::Unavailable(anyhow!(
                        "transfer to node {tgt} timed out"
                    ))),
                );
                if sent.is_some() {
                    self.step_down(cx, self.current_term, None, None);
                    return;
                }
            } else if self
                .peers
                .get(&tgt)
                .is_some_and(|p| p.match_index >= self.mem_log.last_index())
                && sent.is_none_or(|s| cx.now.saturating_sub(s) >= HEARTBEAT_INTERVAL_MS)
            {
                self.send_timeout_now(cx);
            }
        }
        for p in self.peers.values_mut() {
            if let Some((_, _, s @ Some(_))) = &mut p.snap {
                if cx.now.saturating_sub(s.unwrap()) >= SNAPSHOT_STALE_MS {
                    *s = None;
                }
            } else if p
                .inflight
                .front()
                .is_some_and(|i| cx.now.saturating_sub(i.1) >= PROBE_STALE_MS)
            {
                if p.pipelining {
                    (p.next_index, p.pipelining) = (p.match_index + 1, false);
                }
                p.inflight.clear();
            }
        }
        if self.is_single_voter() {
            self.resolve_read_barriers(cx);
            self.emit_view(cx, true);
            if self.effective_membership.peer_count() > 1 {
                self.replicate_all(cx, true);
            }
            return;
        }
        if cx.now.saturating_sub(self.quorum_last_contact_ms(cx.now)) >= ELECTION_TIMEOUT_MIN_MS {
            tracing::warn!(
                node_id = self.self_id,
                term = self.current_term,
                "lost quorum; stepping down"
            );
            self.step_down(cx, self.current_term, None, None);
            return;
        }
        self.resolve_read_barriers(cx);
        self.replicate_all(cx, true);
        self.emit_view(cx, true);
    }

    fn on_propose_cc(&mut self, cx: &mut Ctx<'_>, id: u64, cc: ConfChange, wall: u64) {
        if !self.is_ready_leader() {
            cx.prop_err(id, self.not_leader_err());
            return;
        }
        let busy = self.pending_conf_index.is_some()
            || self
                .queued_proposals
                .iter()
                .any(|(_, p)| matches!(p, EntryPayload::ConfChange(_)));
        if busy {
            cx.prop_err(
                id,
                NativeError::Conflict("membership change already in progress".into()),
            );
            return;
        }
        let next_mem = match self.effective_membership.apply_change(0, &cc) {
            Ok(m) => m,
            Err(e) => {
                cx.prop_err(id, NativeError::Invalid(e.to_string()));
                return;
            }
        };
        if let ConfChange::PromoteVoter { node_id } = &cc {
            let err = match self.peers.get(node_id) {
                None => Some(format!("learner {node_id} not contacted yet")),
                Some(p) => {
                    let lag = self.mem_log.last_index().saturating_sub(p.match_index);
                    let fresh = p
                        .last_ack_ms
                        .is_some_and(|t| cx.now.saturating_sub(t) < ELECTION_TIMEOUT_MIN_MS);
                    (lag > PROMOTE_MAX_LAG || !fresh)
                        .then(|| format!("learner {node_id} lag={lag} healthy={fresh}"))
                }
            };
            if let Some(m) = err {
                cx.prop_err(id, NativeError::Conflict(m));
                return;
            }
        }
        self.queued_proposals
            .push_back((id, EntryPayload::ConfChange(next_mem)));
        self.flush_queued(cx, wall);
    }

    fn on_read_index(&mut self, cx: &mut Ctx<'_>, id: u64, remote_cid: Option<&str>) {
        if let Some(cid) = remote_cid
            && (self.cluster_id.as_deref() != Some(cid) || !self.is_ready_leader())
        {
            let r = ReadIndexResponse {
                term: self.current_term,
                ok: false,
                read_index: 0,
                leader_url: self.leader_url.clone(),
            };
            cx.reply(id, CoreReply::ReadIndex(r));
            return;
        }
        if !self.is_ready_leader() {
            cx.reply(id, CoreReply::ReadBarrier(Err(self.not_leader_err())));
            return;
        }
        if self.is_single_voter() {
            if self.last_applied >= self.commit_index {
                cx.reply(id, CoreReply::ReadBarrier(Ok(self.commit_index)));
            } else {
                self.read_barriers.push((id, self.commit_index, 0, cx.now));
            }
            return;
        }
        self.read_barriers
            .push((id, self.commit_index, self.next_rpc_seq, cx.now));
        for &v in self.effective_membership.voters.keys() {
            if v != self.self_id
                && let Some(p) = self.peers.get_mut(&v)
            {
                p.read_probe = true;
            }
        }
        self.replicate_all(cx, true);
    }

    fn on_transfer(&mut self, cx: &mut Ctx<'_>, id: u64, target: Option<NodeId>) {
        if self.role != NodeRole::Leader
            || self.last_applied < self.noop_index
            || !self.effective_membership.is_voter(self.self_id)
        {
            cx.xfer(id, Err(self.not_leader_err()));
            return;
        }
        if self.effective_membership.voters.len() <= 1 {
            cx.xfer(
                id,
                Err(NativeError::Invalid(
                    "cannot transfer in single-voter cluster".into(),
                )),
            );
            return;
        }
        let now = cx.now;
        let tgt = match target {
            Some(t) if t == self.self_id => {
                cx.xfer(id, Ok(self.self_id));
                return;
            }
            Some(t) if !self.effective_membership.is_voter(t) => {
                cx.xfer(
                    id,
                    Err(NativeError::Invalid(format!("node {t} is not a voter"))),
                );
                return;
            }
            Some(t) => t,
            None => match self
                .effective_membership
                .voters
                .keys()
                .copied()
                .filter(|&v| v != self.self_id)
                .max_by_key(|v| {
                    let p = self.peers.get(v);
                    (
                        p.and_then(|p| p.last_ack_ms)
                            .is_some_and(|t| now.saturating_sub(t) < ELECTION_TIMEOUT_MIN_MS),
                        p.map_or(0, |p| p.match_index),
                    )
                }) {
                Some(t) => t,
                None => {
                    cx.xfer(id, Err(NativeError::Invalid("no eligible voter".into())));
                    return;
                }
            },
        };
        if let Some((pid, _, _, _)) = self.active_transfer.take() {
            cx.xfer(
                pid,
                Err(NativeError::Conflict("superseded by newer transfer".into())),
            );
        }
        // CE-25: fail un-flushed queued proposals immediately so they cannot strand if transfer times out.
        for (qid, _) in self.queued_proposals.drain(..) {
            cx.prop_err(qid, NativeError::NotLeader(None));
        }
        self.active_transfer = Some((id, tgt, now + TRANSFER_TIMEOUT_MS, None));
        self.emit_view(cx, true);
        if self
            .peers
            .get(&tgt)
            .is_some_and(|p| p.match_index >= self.mem_log.last_index())
        {
            self.send_timeout_now(cx);
        } else {
            self.replicate_peer(cx, tgt, true);
        }
    }

    fn on_vote_req(&mut self, cx: &mut Ctx<'_>, req_id: u64, req: VoteRequest) {
        let now = cx.now;
        if self.cluster_id.as_deref() != Some(req.cluster_id.as_ref())
            || !self.effective_membership.is_voter(req.candidate_id)
        {
            cx.vote(req_id, self.current_term, false);
            return;
        }
        let alive = !(req.force_transfer && !req.pre_vote)
            && match self.role {
                NodeRole::Leader => self.quorum_lease_until_ms(now).is_some_and(|u| now < u),
                NodeRole::Follower => {
                    now.saturating_sub(self.last_leader_contact_ms) < ELECTION_TIMEOUT_MIN_MS
                }
                NodeRole::Candidate => false,
            };
        if alive {
            cx.vote(req_id, self.current_term, false);
            return;
        }
        let li = self.local_flushed_index;
        let log_ok =
            (req.last_log_term, req.last_log_index) >= (self.mem_log.term_at(li).unwrap_or(0), li);
        if req.pre_vote {
            cx.vote(
                req_id,
                self.current_term,
                req.term >= self.current_term && log_ok,
            );
            return;
        }
        if req.term < self.current_term {
            cx.vote(req_id, self.current_term, false);
            return;
        }
        let tc = req.term > self.current_term;
        if tc {
            self.revoke_to_follower(cx, req.term, None, None);
        }
        if (self.voted_for.is_none() || self.voted_for == Some(req.candidate_id)) && log_ok {
            let prev_vote = self.voted_for;
            self.voted_for = Some(req.candidate_id);
            self.reset_election(cx);
            self.emit_hs(
                HsKind::Vote(req_id, self.current_term, prev_vote),
                Some((req.last_log_term, req.last_log_index)),
                cx,
            );
            self.emit_view(cx, true);
        } else {
            if tc {
                self.emit_hs(HsKind::StepDown, None, cx);
                self.emit_view(cx, true);
            }
            cx.vote(req_id, self.current_term, false);
        }
    }

    /// Accept an authenticated same-cluster leader RPC (Raft §4.1: lagging followers must accept
    /// AppendEntries/InstallSnapshot from newly promoted or re-addressed leaders, CE-20 / CE-21).
    fn accept_leader_rpc(
        &mut self,
        cx: &mut Ctx<'_>,
        cid: &str,
        term: u64,
        lid: NodeId,
        lurl: &str,
    ) -> Option<(Option<(HardState, u64)>, bool)> {
        if self.cluster_id.as_deref().is_some_and(|c| c != cid)
            || term < self.current_term
            || lid == 0
            || lurl.is_empty()
        {
            return None;
        }
        let (mut hs, mut ch) = (None, false);
        if term > self.current_term || self.role != NodeRole::Follower {
            let persist = term > self.current_term;
            self.revoke_to_follower(cx, term, Some(lid), Some(lurl.to_owned()));
            ch = true;
            if persist {
                hs = Some((self.hard_state(), self.commit_index));
            }
        } else if self.leader_id != Some(lid) || self.leader_url.as_deref() != Some(lurl) {
            (self.leader_id, self.leader_url, ch) = (Some(lid), Some(lurl.to_owned()), true);
        }
        self.last_leader_contact_ms = cx.now;
        self.reset_election(cx);
        Some((hs, ch))
    }

    fn on_append_req(&mut self, cx: &mut Ctx<'_>, req_id: u64, req: AppendRequest) {
        let Some((hs, ch)) = self.accept_leader_rpc(
            cx,
            &req.cluster_id,
            req.term,
            req.leader_id,
            &req.leader_url,
        ) else {
            cx.reject_app(req_id, self.current_term, req.seq);
            return;
        };
        if self.installing_snapshot {
            if hs.is_some() {
                self.emit_hs(HsKind::StepDown, None, cx);
            }
            cx.reject_app(req_id, self.current_term, req.seq);
            self.emit_view(cx, ch);
            return;
        }
        let mut exp = req.prev_log_index;
        let mut prev_t = req.prev_log_term;
        for e in &req.entries {
            let Some(next) = exp.checked_add(1) else {
                if hs.is_some() {
                    self.emit_hs(HsKind::StepDown, None, cx);
                }
                cx.reject_app(req_id, self.current_term, req.seq);
                self.emit_view(cx, ch);
                return;
            };
            exp = next;
            let bad_cc = matches!(&e.payload, EntryPayload::ConfChange(m) if m.voters.is_empty());
            if e.index != exp || e.term == 0 || e.term > req.term || e.term < prev_t || bad_cc {
                if hs.is_some() {
                    self.emit_hs(HsKind::StepDown, None, cx);
                }
                cx.reject_app(req_id, self.current_term, req.seq);
                self.emit_view(cx, ch);
                return;
            }
            prev_t = e.term;
        }
        let adopt_cid = self
            .cluster_id
            .is_none()
            .then(|| req.cluster_id.to_string());
        cx.push(RaftAction::Wal(WalTask::FollowerAppend {
            req_id,
            adopt_cid,
            hard_state: hs,
            committed: self.commit_index,
            last_new_index: exp,
            req,
        }));
        self.emit_view(cx, ch);
    }

    fn on_follower_append_done(
        &mut self,
        cx: &mut Ctx<'_>,
        (req_id, term, seq, lc, ln): (u64, u64, u64, u64, u64),
        out: Result<FollowerAppendResult>,
    ) {
        let Ok(FollowerAppendResult {
            mut resp,
            adopted_cid,
            truncated_from,
            appended,
            disk_last_index,
        }) = out
        else {
            cx.reject_app(req_id, self.current_term, seq);
            return;
        };
        if disk_last_index < self.mem_log.snapshot_index() {
            cx.reject_app(req_id, self.current_term, seq);
            return;
        }
        let mut ch = false;
        if let Some(cid) = adopted_cid
            && self.cluster_id.is_none()
        {
            (self.cluster_id, ch) = (Some(Arc::from(cid)), true);
        }
        if let Some(from) = truncated_from
            && self.mem_log.truncate_from(from)
        {
            self.membership_dirty = true;
        }
        if !appended.is_empty() && self.mem_log.append(&appended) {
            self.membership_dirty = true;
        }
        self.local_flushed_index = disk_last_index;
        ch |= self.recompute_memberships();
        (resp.term, resp.seq) = (self.current_term, seq);
        if term == self.current_term && resp.success && lc > self.commit_index {
            let nc = lc.min(ln).min(self.local_flushed_index);
            if nc > self.commit_index {
                self.commit_index = nc;
                if !self.mem_log.conf_changes.is_empty() {
                    self.membership_dirty = true;
                    ch |= self.recompute_memberships();
                }
                self.dispatch_apply(cx);
            }
        }
        cx.reply(req_id, CoreReply::Append(resp));
        self.emit_view(cx, ch);
    }

    fn on_snap_req(&mut self, cx: &mut Ctx<'_>, req_id: u64, req: SnapshotChunkRequest) {
        let Some((hs, ch)) = self.accept_leader_rpc(
            cx,
            &req.cluster_id,
            req.term,
            req.leader_id,
            &req.leader_url,
        ) else {
            cx.snap_rep(req_id, self.current_term, false, 0, false);
            return;
        };
        if req.meta.membership.voters.is_empty() || req.meta.size == 0 {
            if hs.is_some() {
                self.emit_hs(HsKind::StepDown, None, cx);
            }
            cx.snap_rep(req_id, self.current_term, false, 0, false);
            self.emit_view(cx, ch);
            return;
        }
        if req.meta.last_included_index <= self.commit_index {
            if hs.is_some() {
                self.emit_hs(HsKind::StepDown, None, cx);
            }
            cx.snap_rep(req_id, self.current_term, true, req.meta.size, true);
            self.emit_view(cx, true);
            return;
        }
        if self.installing_snapshot {
            if hs.is_some() {
                self.emit_hs(HsKind::StepDown, None, cx);
            }
            cx.snap_rep(req_id, self.current_term, false, 0, false);
            self.emit_view(cx, ch);
            return;
        }
        if req.done {
            self.installing_snapshot = true;
        }
        let adopt_cid = self
            .cluster_id
            .is_none()
            .then(|| req.cluster_id.to_string());
        cx.push(RaftAction::Wal(WalTask::SnapshotChunk {
            req_id,
            adopt_cid,
            hard_state: hs,
            req,
        }));
        self.emit_view(cx, true);
    }

    fn on_hs_saved(&mut self, cx: &mut Ctx<'_>, token: u64, res: Result<(u64, u64, bool)>) {
        let Some(kind) = self.pending_hs.remove(&token) else {
            return;
        };
        match (kind, res) {
            (HsKind::Election(term, force_transfer), Ok((di, dt, _))) => {
                self.trim_unflushed(di);
                if self.role != NodeRole::Candidate || self.current_term != term {
                    return;
                }
                // CE-23: when effective_membership shrank to a single voter (self), self-vote meets quorum.
                if self.votes.len() >= self.effective_membership.quorum() {
                    self.become_leader(cx);
                    return;
                }
                if let Some(cid) = self.cluster_id.clone() {
                    self.broadcast_vote(
                        cx,
                        VoteRequest {
                            cluster_id: cid,
                            term,
                            candidate_id: self.self_id,
                            last_log_index: di,
                            last_log_term: dt,
                            pre_vote: false,
                            force_transfer,
                        },
                    );
                }
            }
            (HsKind::Election(term, _), Err(e)) => {
                tracing::error!(%e, term, "election hard_state failed");
                if self.role == NodeRole::Candidate && self.current_term == term {
                    self.role = NodeRole::Follower;
                    self.reset_election(cx);
                    self.emit_view(cx, true);
                }
            }
            (HsKind::Vote(rid, term, prev), Ok((di, _, ok))) => {
                self.local_flushed_index = di.max(self.commit_index);
                if !ok && self.current_term == term {
                    self.voted_for = prev;
                }
                cx.vote(rid, term, ok);
            }
            (HsKind::Vote(rid, term, prev), Err(e)) => {
                tracing::error!(%e, "vote hard_state failed");
                if self.current_term == term {
                    self.voted_for = prev;
                }
                cx.vote(rid, term, false);
            }
            (HsKind::InitSingle, Ok((di, _, _))) => {
                self.local_flushed_index = self.local_flushed_index.max(di)
            }
            (HsKind::StepDown, Ok((di, _, _))) => {
                if self.role != NodeRole::Leader {
                    self.trim_unflushed(di);
                } else {
                    self.local_flushed_index = di;
                }
            }
            (_, Err(e)) => tracing::error!(%e, "hard_state persistence failed"),
        }
    }

    fn trim_unflushed(&mut self, disk_idx: u64) {
        let disk_idx = disk_idx.max(self.commit_index);
        self.local_flushed_index = disk_idx;
        if self.mem_log.last_index() > disk_idx {
            if self.mem_log.truncate_from(disk_idx + 1) {
                self.membership_dirty = true;
            }
            self.recompute_memberships();
        }
    }

    fn on_wal_error(&mut self, cx: &mut Ctx<'_>, term: u64, err: anyhow::Error) {
        tracing::error!(%err, term, "local WAL append failed");
        if term != self.current_term || self.role != NodeRole::Leader {
            return;
        }
        self.wal_inflight = false;
        self.trim_unflushed(self.local_flushed_index);
        while self
            .pending_proposals
            .back()
            .is_some_and(|&(i, _)| i > self.local_flushed_index)
        {
            let (_, id) = self.pending_proposals.pop_back().unwrap();
            cx.prop_err(
                id,
                NativeError::Unavailable(anyhow!("local WAL failed: {err}")),
            );
        }
        for (id, _) in self.queued_proposals.drain(..) {
            cx.prop_err(
                id,
                NativeError::Unavailable(anyhow!("local WAL failed: {err}")),
            );
        }
        if !self.is_single_voter() {
            self.step_down(cx, self.current_term, None, None);
        } else {
            self.emit_view(cx, true);
        }
    }

    fn on_vote_resp(
        &mut self,
        cx: &mut Ctx<'_>,
        pre: bool,
        term: u64,
        peer: NodeId,
        resp: Result<VoteResponse>,
    ) {
        let valid = self.effective_membership.is_voter(peer)
            && if pre {
                self.pre_voting && term == self.current_term + 1 && self.role != NodeRole::Leader
            } else {
                self.role == NodeRole::Candidate && term == self.current_term
            };
        let Ok(r) = resp else {
            return;
        };
        if !valid {
            return;
        }
        if r.term > self.current_term {
            self.step_down(cx, r.term, None, None);
            return;
        }
        if r.vote_granted {
            let q = self.effective_membership.quorum();
            if pre {
                self.pre_votes.insert(peer);
                if self.pre_votes.len() >= q {
                    self.start_election(cx, false);
                }
            } else {
                self.votes.insert(peer);
                if self.votes.len() >= q {
                    self.become_leader(cx);
                }
            }
        }
    }

    fn on_append_resp(
        &mut self,
        cx: &mut Ctx<'_>,
        (term, peer, seq, sat, sl): (u64, NodeId, u64, u64, u64),
        resp: Result<AppendResponse>,
    ) {
        if self.role != NodeRole::Leader || term != self.current_term {
            return;
        }
        let Some(p) = self.peers.get_mut(&peer) else {
            return;
        };
        let resp = match resp {
            Ok(r) => r,
            Err(_) => {
                (p.rpc_errors, p.consecutive_errors) = (p.rpc_errors + 1, p.consecutive_errors + 1);
                if p.snap.is_none() && p.inflight.iter().any(|i| i.0 == seq) {
                    if p.pipelining {
                        (p.next_index, p.pipelining) = (p.match_index + 1, false);
                    }
                    p.inflight.clear();
                }
                return;
            }
        };
        if resp.term > self.current_term {
            self.step_down(cx, resp.term, None, None);
            return;
        }
        if resp.success {
            (p.consecutive_errors, p.last_ack_ms, p.last_ack_seq) = (
                0,
                Some(p.last_ack_ms.map_or(sat, |t| t.max(sat))),
                p.last_ack_seq.max(seq),
            );
            let m = p.match_index.max(resp.match_index.min(sl));
            (p.match_index, p.next_index) = (m, p.next_index.max(m + 1));
            if p.snap.is_none() {
                p.pipelining = true;
                while p.inflight.front().is_some_and(|i| i.0 <= seq) {
                    p.inflight.pop_front();
                }
            }
            let more = m < self.mem_log.last_index() || p.read_probe;
            self.advance_commit(cx);
            if self
                .active_transfer
                .is_some_and(|(_, tid, _, sent)| tid == peer && sent.is_none())
                && m >= self.mem_log.last_index()
            {
                self.send_timeout_now(cx);
            } else if self.role == NodeRole::Leader && more {
                self.replicate_peer(cx, peer, false);
            }
        } else {
            if p.snap.is_some() {
                return;
            }
            let Some(pos) = p.inflight.iter().position(|i| i.0 == seq) else {
                return;
            };
            let prev = p.inflight[pos].2;
            if p.pipelining && prev < p.match_index {
                p.inflight.remove(pos);
                return;
            }
            p.reset_probe();
            if resp.conflict_index == 0 {
                p.next_index = p.match_index + 1;
                return;
            }
            let next = resp
                .conflict_term
                .and_then(|ct| self.mem_log.last_index_of_term(ct).map(|l| l + 1))
                .unwrap_or_else(|| resp.conflict_index.max(1));
            let floor = p.match_index + 1;
            p.next_index = next.min(prev.max(floor)).max(floor);
            self.replicate_peer(cx, peer, false);
        }
    }

    fn on_snap_resp(
        &mut self,
        cx: &mut Ctx<'_>,
        (term, peer, sat, off, no, done): (u64, NodeId, u64, u64, u64, bool),
        meta: SnapshotMeta,
        resp: Result<SnapshotChunkResponse>,
    ) {
        if self.role != NodeRole::Leader || term != self.current_term {
            return;
        }
        if let Ok(r) = &resp
            && r.term > self.current_term
        {
            self.step_down(cx, r.term, None, None);
            return;
        }
        let Some(p) = self.peers.get_mut(&peer) else {
            return;
        };
        if !matches!(&p.snap, Some((c, co, _)) if c.last_included_index == meta.last_included_index && *co == off)
        {
            return;
        }
        let url = Arc::clone(&p.url);
        match resp {
            Ok(r) if r.accepted => {
                (p.consecutive_errors, p.last_ack_ms) =
                    (0, Some(p.last_ack_ms.map_or(sat, |t| t.max(sat))));
                if done || r.already_installed {
                    p.match_index = p.match_index.max(meta.last_included_index);
                    p.next_index = p.match_index + 1;
                    p.reset_probe();
                    self.advance_commit(cx);
                    if self.role == NodeRole::Leader {
                        self.replicate_peer(cx, peer, false);
                    }
                } else {
                    let next = r.next_offset.max(no).min(meta.size);
                    p.snap = Some((meta.clone(), next, Some(cx.now)));
                    cx.send_snap(peer, url, term, meta, next);
                    self.emit_view(cx, true);
                }
            }
            Ok(r) if r.next_offset <= meta.size && r.next_offset != off => {
                p.snap = Some((meta.clone(), r.next_offset, Some(cx.now)));
                cx.send_snap(peer, url, term, meta, r.next_offset);
            }
            Ok(_) => p.reset_probe(),
            Err(_) => {
                (p.rpc_errors, p.consecutive_errors) = (p.rpc_errors + 1, p.consecutive_errors + 1);
                if p.consecutive_errors <= SNAPSHOT_MAX_RETRIES {
                    p.snap = Some((meta, off, None));
                } else {
                    p.reset_probe();
                }
            }
        }
    }

    fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }
    }
    fn reset_election(&mut self, cx: &Ctx<'_>) {
        self.election_deadline_ms = cx.now + ELECTION_TIMEOUT_MIN_MS + cx.jitter;
    }
    #[inline]
    fn emit_view(&self, cx: &mut Ctx<'_>, full: bool) {
        cx.push(if full {
            RaftAction::PublishView(self.build_view(cx.now))
        } else {
            RaftAction::SyncHotState(self.hot_state(cx.now))
        });
    }
    fn emit_hs(&mut self, kind: HsKind, check: Option<(u64, u64)>, cx: &mut Ctx<'_>) {
        let tok = self.next_hs_token;
        self.next_hs_token = self.next_hs_token.saturating_add(1);
        self.pending_hs.insert(tok, kind);
        cx.push(RaftAction::Wal(WalTask::HardState(
            tok,
            self.hard_state(),
            self.commit_index,
            check,
        )));
    }
    fn broadcast_vote(&self, cx: &mut Ctx<'_>, req: VoteRequest) {
        for (&peer, url) in &self.effective_membership.voters {
            if peer != self.self_id {
                cx.push(RaftAction::SendVote(
                    peer,
                    Arc::from(url.as_str()),
                    req.clone(),
                ));
            }
        }
    }

    fn recompute_memberships(&mut self) -> bool {
        if !self.membership_dirty && self.mem_log.conf_changes.is_empty() {
            return false;
        }
        self.membership_dirty = false;
        let (com, eff, pend) = if self.mem_log.conf_changes.is_empty() {
            (
                Arc::clone(&self.base_membership),
                Arc::clone(&self.base_membership),
                None,
            )
        } else {
            let com = self
                .mem_log
                .conf_changes
                .range(..=self.commit_index)
                .next_back()
                .map(|(_, m)| Arc::new(m.clone()))
                .unwrap_or_else(|| Arc::clone(&self.base_membership));
            let (eff, pend) = self
                .mem_log
                .conf_changes
                .range((self.commit_index + 1)..)
                .next_back()
                .map_or_else(
                    || (Arc::clone(&com), None),
                    |(&i, m)| (Arc::new(m.clone()), Some(i)),
                );
            (com, eff, pend)
        };
        let ch = self.effective_membership != eff
            || self.committed_membership != com
            || self.pending_conf_index != pend;
        (
            self.committed_membership,
            self.effective_membership,
            self.pending_conf_index,
        ) = (com, eff, pend);
        if let Some(u) = self.effective_membership.peer_url(self.self_id)
            && self.self_url.as_ref() != u
        {
            self.self_url = Arc::from(u);
            if self.role == NodeRole::Leader {
                self.leader_url = Some(self.self_url.to_string());
            }
        }
        if self.role == NodeRole::Leader {
            self.sync_peers();
        }
        ch
    }

    fn sync_peers(&mut self) {
        let (def, sid, em) = (
            self.mem_log.last_index() + 1,
            self.self_id,
            &self.effective_membership,
        );
        self.peers.retain(|&id, _| id != sid && em.contains(id));
        for (id, url, _) in em.all_peers() {
            if id != sid {
                self.peers
                    .entry(id)
                    .and_modify(|p| {
                        if p.url.as_ref() != url {
                            p.url = Arc::from(url);
                        }
                    })
                    .or_insert_with(|| PeerProgress::new(url, def));
            }
        }
    }

    fn flush_queued(&mut self, cx: &mut Ctx<'_>, wall: u64) {
        if self.queued_proposals.is_empty() || !self.is_ready_leader() || self.wal_inflight {
            return;
        }
        let take = if matches!(
            self.queued_proposals.front(),
            Some((_, EntryPayload::ConfChange(_)))
        ) {
            1
        } else {
            self.queued_proposals
                .iter()
                .take(MAX_GROUP_BATCH)
                .take_while(|(_, p)| !matches!(p, EntryPayload::ConfChange(_)))
                .count()
        };
        let now = wall.max(self.logical_clock_ms);
        self.logical_clock_ms = now;
        let (base, term) = (self.mem_log.last_index(), self.current_term);
        let mut entries = Vec::with_capacity(take);
        for i in 0..take {
            let (id, mut payload) = self.queued_proposals.pop_front().unwrap();
            let index = base + 1 + i as u64;
            match &mut payload {
                EntryPayload::Command(cmd) => stamp(cmd, now),
                EntryPayload::ConfChange(mem) => mem.config_index = index,
                EntryPayload::Noop => {}
            }
            entries.push(Arc::new(LogEntry {
                index,
                term,
                payload,
            }));
            self.pending_proposals.push_back((index, id));
        }
        if self.mem_log.append(&entries) {
            self.membership_dirty = true;
            self.recompute_memberships();
            self.emit_view(cx, true);
        }
        self.wal_inflight = true;
        cx.push(RaftAction::Wal(WalTask::LeaderAppend(term, entries)));
        if self.effective_membership.peer_count() > 1 {
            self.replicate_all(cx, false);
        }
    }

    fn start_pre_vote(&mut self, cx: &mut Ctx<'_>) {
        let Some(cid) = self.cluster_id.clone() else {
            return;
        };
        self.reset_election(cx);
        (
            self.pre_voting,
            self.pre_votes,
            self.leader_id,
            self.leader_url,
        ) = (true, BTreeSet::from([self.self_id]), None, None);
        // CE-23: if effective_membership is already single-voter (e.g. uncommitted 2->1 shrink),
        // self pre-vote satisfies quorum immediately instead of waiting for zero peers.
        if self.pre_votes.len() >= self.effective_membership.quorum() {
            self.start_election(cx, false);
            return;
        }
        let li = self.local_flushed_index;
        self.broadcast_vote(
            cx,
            VoteRequest {
                cluster_id: cid,
                term: self.current_term + 1,
                candidate_id: self.self_id,
                last_log_index: li,
                last_log_term: self.mem_log.term_at(li).unwrap_or(0),
                pre_vote: true,
                force_transfer: false,
            },
        );
        self.emit_view(cx, true);
    }

    fn start_election(&mut self, cx: &mut Ctx<'_>, force_transfer: bool) {
        (
            self.pre_voting,
            self.counters.elections_started,
            self.current_term,
        ) = (
            false,
            self.counters.elections_started + 1,
            self.current_term + 1,
        );
        (self.voted_for, self.role, self.leader_id, self.leader_url) =
            (Some(self.self_id), NodeRole::Candidate, None, None);
        self.votes = BTreeSet::from([self.self_id]);
        self.reset_election(cx);
        self.emit_hs(
            HsKind::Election(self.current_term, force_transfer),
            None,
            cx,
        );
        self.emit_view(cx, true);
    }

    fn become_leader(&mut self, cx: &mut Ctx<'_>) {
        (
            self.role,
            self.counters.leader_changes,
            self.leader_since_ms,
        ) = (NodeRole::Leader, self.counters.leader_changes + 1, cx.now);
        (
            self.leader_id,
            self.leader_url,
            self.pre_voting,
            self.active_transfer,
        ) = (
            Some(self.self_id),
            Some(self.self_url.to_string()),
            false,
            None,
        );
        self.peers.clear();
        let noop_idx = self.mem_log.last_index() + 1;
        let noop = Arc::new(LogEntry {
            index: noop_idx,
            term: self.current_term,
            payload: EntryPayload::Noop,
        });
        self.mem_log.append(std::slice::from_ref(&noop));
        (self.wal_inflight, self.noop_index) = (true, noop_idx);
        cx.push(RaftAction::Wal(WalTask::LeaderAppend(
            self.current_term,
            vec![noop],
        )));
        for (id, url, _) in self.effective_membership.all_peers() {
            if id != self.self_id {
                self.peers.insert(id, PeerProgress::new(url, noop_idx));
            }
        }
        tracing::info!(
            node_id = self.self_id,
            term = self.current_term,
            noop_index = noop_idx,
            "elected native leader"
        );
        self.emit_view(cx, true);
        self.replicate_all(cx, true);
    }

    fn revoke_to_follower(
        &mut self,
        cx: &mut Ctx<'_>,
        new_term: u64,
        lid: Option<NodeId>,
        lurl: Option<String>,
    ) {
        if new_term > self.current_term {
            (self.current_term, self.voted_for) = (new_term, None);
        }
        if self.role == NodeRole::Leader {
            self.counters.step_downs += 1;
            if let Some((id, _, _, _)) = self.active_transfer.take() {
                let res = lid
                    .inspect(|_| self.counters.transfers_completed += 1)
                    .ok_or_else(|| NativeError::NotLeader(lurl.clone()));
                cx.xfer(id, res);
            }
            tracing::info!(
                node_id = self.self_id,
                term = self.current_term,
                "stepping down from native leadership"
            );
        }
        (
            self.role,
            self.pre_voting,
            self.wal_inflight,
            self.leader_id,
            self.leader_url,
        ) = (NodeRole::Follower, false, false, lid, lurl);
        self.peers.clear();
        self.reset_election(cx);
        self.fail_all_pending(cx.out);
    }

    fn step_down(
        &mut self,
        cx: &mut Ctx<'_>,
        new_term: u64,
        lid: Option<NodeId>,
        lurl: Option<String>,
    ) {
        self.revoke_to_follower(cx, new_term, lid, lurl);
        self.emit_hs(HsKind::StepDown, None, cx);
        self.emit_view(cx, true);
    }

    fn send_timeout_now(&mut self, cx: &mut Ctx<'_>) {
        let (Some(cid), Some(tr)) = (self.cluster_id.clone(), self.active_transfer.as_mut()) else {
            return;
        };
        let Some(url) = self.peers.get(&tr.1).map(|p| Arc::clone(&p.url)) else {
            return;
        };
        tr.3 = Some(cx.now);
        cx.push(RaftAction::SendTimeoutNow(
            tr.1,
            url,
            TimeoutNowRequest {
                cluster_id: cid,
                term: self.current_term,
                from_leader_id: self.self_id,
            },
        ));
    }

    fn replicate_all(&mut self, cx: &mut Ctx<'_>, force: bool) {
        if self.role != NodeRole::Leader || self.peers.is_empty() {
            return;
        }
        let (mut st, n) = ([0u64; 16], self.peers.len());
        if n <= st.len() {
            for (s, &id) in st.iter_mut().zip(self.peers.keys()) {
                *s = id;
            }
            for &id in &st[..n] {
                self.replicate_peer(cx, id, force);
            }
        } else {
            let ids: Vec<_> = self.peers.keys().copied().collect();
            for id in ids {
                self.replicate_peer(cx, id, force);
            }
        }
    }

    fn replicate_peer(&mut self, cx: &mut Ctx<'_>, peer: NodeId, force: bool) {
        if self.role != NodeRole::Leader {
            return;
        }
        let (Some(cid), Some(p)) = (self.cluster_id.as_ref(), self.peers.get(&peer)) else {
            return;
        };
        if let Some((meta, off, sent)) = &p.snap {
            if sent.is_none() {
                let (m, o, url) = (meta.clone(), *off, Arc::clone(&p.url));
                self.peers.get_mut(&peer).unwrap().snap = Some((m.clone(), o, Some(cx.now)));
                cx.send_snap(peer, url, self.current_term, m, o);
            }
            return;
        }
        let lim = if p.pipelining {
            MAX_INFLIGHT_APPENDS
        } else {
            1
        };
        if p.inflight.len() >= lim
            || (p.next_index > self.mem_log.last_index() && !force && !p.read_probe)
        {
            return;
        }
        let (ni, url, cid, si) = (
            p.next_index,
            Arc::clone(&p.url),
            Arc::clone(cid),
            self.mem_log.snapshot_index(),
        );
        if ni < self.mem_log.first_wal_index().unwrap_or(si + 1) && si > 0 {
            if let Some(m) = self.mem_log.snapshot_meta() {
                let p = self.peers.get_mut(&peer).unwrap();
                p.reset_probe();
                p.snap = Some((m.clone(), 0, Some(cx.now)));
                cx.send_snap(peer, url, self.current_term, m, 0);
            }
            return;
        }
        let (prev_i, seq) = (ni.saturating_sub(1), self.next_rpc_seq);
        let prev_t = self.mem_log.term_at(prev_i).unwrap_or(0);
        self.next_rpc_seq = self.next_rpc_seq.saturating_add(1);
        let (entries, cold) = self
            .mem_log
            .read_cached(ni, MAX_APPEND_ENTRIES)
            .map_or((Vec::new(), true), |e| (e, false));
        let sl = entries.last().map_or(prev_i, |e| e.index);
        let p = self.peers.get_mut(&peer).unwrap();
        p.read_probe = false;
        if cold {
            p.reset_probe();
        } else if p.pipelining && sl >= ni {
            p.next_index = sl + 1;
        }
        p.inflight.push_back((seq, cx.now, prev_i));
        let req = AppendRequest {
            cluster_id: cid,
            term: self.current_term,
            leader_id: self.self_id,
            leader_url: Arc::clone(&self.self_url),
            seq,
            prev_log_index: prev_i,
            prev_log_term: prev_t,
            entries,
            leader_commit: self.commit_index,
        };
        cx.push(RaftAction::SendAppend(peer, url, cx.now, sl, req, cold));
    }

    fn quorum_of(&self, f: impl Fn(NodeId, Option<&PeerProgress>) -> Option<u64>) -> Option<u64> {
        let q = self.effective_membership.quorum();
        let (mut st, mut len, mut ov) = ([0u64; 16], 0usize, None::<Vec<u64>>);
        for &v in self.effective_membership.voters.keys() {
            let Some(val) = f(v, (v != self.self_id).then(|| self.peers.get(&v)).flatten()) else {
                continue;
            };
            if let Some(vec) = &mut ov {
                vec.push(val);
            } else if len < st.len() {
                st[len] = val;
                len += 1;
            } else {
                let mut vec = Vec::with_capacity(32);
                vec.extend_from_slice(&st);
                vec.push(val);
                ov = Some(vec);
            }
        }
        let sl = match &mut ov {
            Some(v) => v.as_mut_slice(),
            None => &mut st[..len],
        };
        (sl.len() >= q).then(|| {
            sl.sort_unstable_by(|a, b| b.cmp(a));
            sl[q - 1]
        })
    }

    fn advance_commit(&mut self, cx: &mut Ctx<'_>) {
        let mut ch = false;
        if let Some(qm) = self.quorum_of(|v, p| {
            Some(if v == self.self_id {
                self.local_flushed_index
            } else {
                p.map_or(0, |p| p.match_index)
            })
        }) {
            let cand = qm.min(self.local_flushed_index);
            if cand > self.commit_index && self.mem_log.term_at(cand) == Some(self.current_term) {
                self.commit_index = cand;
                if !self.mem_log.conf_changes.is_empty() {
                    self.membership_dirty = true;
                    ch = self.recompute_memberships();
                }
                self.dispatch_apply(cx);
                if !self.committed_membership.is_voter(self.self_id) {
                    self.step_down(cx, self.current_term, None, None);
                    return;
                }
            }
        }
        self.resolve_read_barriers(cx);
        self.emit_view(cx, ch);
    }

    fn dispatch_apply(&mut self, cx: &mut Ctx<'_>) {
        if self.pending_applied_dispatch >= self.commit_index {
            return;
        }
        let (from, to) = (self.pending_applied_dispatch + 1, self.commit_index);
        let cached = self.mem_log.read_cached(from, (to - from + 1) as usize);
        let mut ids = Vec::new();
        while self
            .pending_proposals
            .front()
            .is_some_and(|&(i, _)| i <= to)
        {
            let pair = self.pending_proposals.pop_front().unwrap();
            if pair.0 >= from {
                ids.push(pair);
            }
        }
        self.pending_applied_dispatch = to;
        cx.push(RaftAction::ApplyCommitted(from, to, cached, ids));
    }

    fn maybe_snapshot(&mut self, cx: &mut Ctx<'_>, manual: bool) {
        let due = if manual {
            // The apply queue captures the snapshot after all committed entries already
            // dispatched to it, even when their Applied event has not reached Raft yet.
            self.pending_applied_dispatch > self.mem_log.snapshot_index()
        } else {
            self.last_applied
                .saturating_sub(self.mem_log.snapshot_index())
                >= self.snapshot_logs
        };
        if !self.snapshot_in_progress && due {
            self.snapshot_in_progress = true;
            cx.push(RaftAction::TriggerSnapshot(
                (self.snapshot_logs / 4).min(super::storage::COMPACT_RETAIN_TAIL),
            ));
        }
    }

    fn quorum_acks(&self, now: u64) -> Option<u64> {
        self.quorum_of(|v, p| {
            if v == self.self_id {
                Some(now)
            } else {
                p.and_then(|p| p.last_ack_ms)
            }
        })
    }
    fn quorum_last_contact_ms(&self, now: u64) -> u64 {
        if self.is_single_voter() {
            now
        } else {
            self.quorum_acks(now)
                .map_or(self.leader_since_ms, |t| t.max(self.leader_since_ms))
        }
    }
    pub(super) fn quorum_lease_until_ms(&self, now: u64) -> Option<u64> {
        if self.role != NodeRole::Leader
            || self.active_transfer.is_some()
            || !self.effective_membership.is_voter(self.self_id)
        {
            return None;
        }
        if self.is_single_voter() {
            Some(now.saturating_add(3_600_000))
        } else {
            self.quorum_acks(now)
                .map(|s| s.saturating_add(LEASE_WINDOW_MS))
        }
    }

    fn resolve_read_barriers(&mut self, cx: &mut Ctx<'_>) {
        if self.read_barriers.is_empty() {
            return;
        }
        let q_seq = self.quorum_of(|v, p| {
            if v == self.self_id {
                Some(u64::MAX)
            } else {
                p.and_then(|p| (p.last_ack_seq > 0).then_some(p.last_ack_seq))
            }
        });
        let (single, applied) = (self.is_single_voter(), self.last_applied);
        self.read_barriers.retain(|&(id, ri, ms, cr)| {
            if applied >= ri && (single || q_seq.is_some_and(|s| s >= ms)) {
                cx.reply(id, CoreReply::ReadBarrier(Ok(ri)));
                false
            } else if cx.now.saturating_sub(cr) >= READ_BARRIER_TIMEOUT_MS {
                cx.reply(
                    id,
                    CoreReply::ReadBarrier(Err(NativeError::Unavailable(anyhow!(
                        "read index timed out"
                    )))),
                );
                false
            } else {
                true
            }
        });
    }
}
