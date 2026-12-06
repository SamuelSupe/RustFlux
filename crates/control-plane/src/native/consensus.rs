use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, mpsc as std_mpsc};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until};

use super::protocol::{
    AppendRequest, AppendResponse, EntryPayload, HardState, LogEntry, NodeId, SNAPSHOT_CHUNK_BYTES,
    SnapshotChunkRequest, SnapshotChunkResponse, SnapshotMeta, VoteRequest, VoteResponse,
    derive_cluster_id,
};
use super::storage::LocalStore;
use super::transfer::PeerTransport;
use crate::{Command, Reply, now_ms, stamp, state::Catalog};

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(150);
const ELECTION_TIMEOUT_MIN: Duration = Duration::from_millis(900);
const ELECTION_TIMEOUT_MAX: Duration = Duration::from_millis(1600);
/// Strictly less than `ELECTION_TIMEOUT_MIN / 1.5` (600 ms) to guard against monotonic clock rate
/// drift, and > 3.6x `HEARTBEAT_INTERVAL` so isolated jitter never drops leadership.
const LEASE_WINDOW: Duration = Duration::from_millis(550);
const READ_BARRIER_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_GROUP_BATCH: usize = 4096;
const MAX_APPEND_ENTRIES: usize = 2048;
const MAX_APPEND_BYTES: usize = 8 * 1024 * 1024;
const MEM_TAIL_CAPACITY: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NodeRole {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub(super) struct NativeConfig {
    pub node_id: NodeId,
    pub peers: BTreeMap<NodeId, String>,
    pub data_dir: PathBuf,
    pub internal_token: String,
    pub snapshot_logs: u64,
}

#[derive(Debug)]
pub(super) enum NativeError {
    NotLeader(Option<String>),
    Unavailable(anyhow::Error),
}

impl std::fmt::Display for NativeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader(Some(url)) => write!(f, "not leader (current leader: {url})"),
            Self::NotLeader(None) => f.write_str("no active leader elected"),
            Self::Unavailable(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for NativeError {}

pub(super) struct AppliedState {
    pub catalog: Catalog,
    pub last_applied: u64,
    pub last_applied_term: u64,
    pub snapshot_index: u64,
}

type ReadBarrier = (u64, Instant, oneshot::Sender<Result<(), NativeError>>);

#[derive(Clone, Debug)]
pub(super) struct LeaderView {
    pub role: NodeRole,
    pub term: u64,
    pub leader_id: Option<NodeId>,
    pub leader_url: Option<String>,
    pub ready_to_serve: bool,
    pub lease_until: Option<Instant>,
    pub leader_fresh_until: Option<Instant>,
}

impl LeaderView {
    pub(super) fn is_active_leader(&self) -> bool {
        self.role == NodeRole::Leader
            && self.ready_to_serve
            && self.lease_until.is_some_and(|until| Instant::now() < until)
    }

    pub(super) fn has_fresh_leader(&self) -> bool {
        self.leader_url.is_some()
            && self
                .leader_fresh_until
                .is_some_and(|until| Instant::now() < until)
    }
}

pub(super) struct Proposal {
    pub command: Command,
    pub reply: oneshot::Sender<Result<Reply, NativeError>>,
}

pub(super) enum ConsensusMsg {
    Propose(Proposal),
    ReadIndex(oneshot::Sender<Result<(), NativeError>>),
    Vote(VoteRequest, oneshot::Sender<VoteResponse>),
    Append(AppendRequest, oneshot::Sender<AppendResponse>),
    SnapshotChunk(SnapshotChunkRequest, oneshot::Sender<SnapshotChunkResponse>),
}

enum PeerEvent {
    LocalWalFlushed {
        term: u64,
        last_index: u64,
    },
    LocalWalError {
        term: u64,
        err: anyhow::Error,
    },
    PreVoteResult {
        term: u64,
        peer: NodeId,
        resp: Result<VoteResponse>,
    },
    VoteResult {
        term: u64,
        peer: NodeId,
        resp: Result<VoteResponse>,
    },
    AppendResult {
        term: u64,
        peer: NodeId,
        sent_at: Instant,
        sent_last_index: u64,
        resp: Result<AppendResponse>,
    },
    SnapshotResult {
        term: u64,
        peer: NodeId,
        sent_at: Instant,
        meta: SnapshotMeta,
        next_offset: u64,
        done: bool,
        resp: Result<SnapshotChunkResponse>,
    },
    SnapshotCreated(Result<(SnapshotMeta, Option<u64>)>),
}

struct FollowerAppendOutcome {
    resp: AppendResponse,
    truncated_from: Option<u64>,
    appended: Vec<Arc<LogEntry>>,
    disk_last_index: u64,
}

enum WalOp {
    LeaderAppend {
        term: u64,
        entries: Vec<Arc<LogEntry>>,
    },
    SaveHardState {
        state: HardState,
        reply: oneshot::Sender<Result<(u64, u64)>>,
    },
    FollowerAppend {
        prev_index: u64,
        prev_term: u64,
        committed: u64,
        last_new_index: u64,
        entries: Vec<Arc<LogEntry>>,
        reply: oneshot::Sender<Result<FollowerAppendOutcome>>,
    },
    ReceiveSnapshotChunk {
        meta: SnapshotMeta,
        offset: u64,
        data: Vec<u8>,
        done: bool,
        reply: oneshot::Sender<Result<Option<Catalog>>>,
    },
    CommitLocalSnapshot {
        meta: SnapshotMeta,
        retain_tail: u64,
        reply: oneshot::Sender<Result<Option<u64>>>,
    },
    ReadEntries {
        start_index: u64,
        max_entries: usize,
        max_bytes: usize,
        reply: oneshot::Sender<Result<Vec<Arc<LogEntry>>>>,
    },
}

/// Lock-free in-memory mirror of WAL indices/terms and recent `Arc<LogEntry>` entries owned
/// exclusively by `ConsensusActor`. All disk I/O runs asynchronously on the dedicated `WalWorker`
/// thread so the consensus loop never blocks on `Mutex<LocalStore>` or `spawn_blocking`.
struct MemLog {
    snapshot: Option<SnapshotMeta>,
    base_index: u64,
    terms: VecDeque<u64>,
    tail: VecDeque<Arc<LogEntry>>,
}

impl MemLog {
    fn from_store(store: &LocalStore) -> Self {
        let (base_index, terms, tail) = store.snapshot_terms_and_tail();
        Self {
            snapshot: store.snapshot_meta(),
            base_index,
            terms: VecDeque::from(terms),
            tail,
        }
    }

    fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.snapshot.clone()
    }

    fn snapshot_index(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(0, |meta| meta.last_included_index)
    }

    fn snapshot_term(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(0, |meta| meta.last_included_term)
    }

    fn first_wal_index(&self) -> Option<u64> {
        (!self.terms.is_empty()).then_some(self.base_index)
    }

    fn last_index(&self) -> u64 {
        if self.terms.is_empty() {
            self.snapshot_index()
        } else {
            self.base_index + self.terms.len() as u64 - 1
        }
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if let Some(meta) = &self.snapshot
            && index == meta.last_included_index
        {
            return Some(meta.last_included_term);
        }
        if !self.terms.is_empty() && index >= self.base_index {
            let offset = (index - self.base_index) as usize;
            if let Some(&term) = self.terms.get(offset) {
                return Some(term);
            }
        }
        None
    }

    fn last_index_of_term(&self, target_term: u64) -> Option<u64> {
        for (offset, &term) in self.terms.iter().enumerate().rev() {
            if term == target_term {
                return Some(self.base_index + offset as u64);
            }
            if term < target_term {
                break;
            }
        }
        if self.snapshot_term() == target_term && self.snapshot_index() > 0 {
            return Some(self.snapshot_index());
        }
        None
    }

    fn append(&mut self, entries: &[Arc<LogEntry>]) {
        if entries.is_empty() {
            return;
        }
        if self.terms.is_empty() {
            self.base_index = entries[0].index;
        }
        for entry in entries {
            self.terms.push_back(entry.term);
            if self.tail.len() == MEM_TAIL_CAPACITY {
                self.tail.pop_front();
            }
            self.tail.push_back(Arc::clone(entry));
        }
    }

    fn truncate_from(&mut self, from_index: u64) {
        let last = self.last_index();
        if from_index > last {
            return;
        }
        if !self.terms.is_empty() {
            let keep = from_index.saturating_sub(self.base_index) as usize;
            self.terms.truncate(keep);
        }
        while self
            .tail
            .back()
            .is_some_and(|entry| entry.index >= from_index)
        {
            self.tail.pop_back();
        }
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta) {
        self.base_index = meta.last_included_index + 1;
        self.snapshot = Some(meta);
        self.terms.clear();
        self.tail.clear();
    }

    fn update_local_snapshot(&mut self, meta: SnapshotMeta, first_wal: Option<u64>) {
        if self
            .snapshot
            .as_ref()
            .is_none_or(|existing| meta.last_included_index > existing.last_included_index)
        {
            self.snapshot = Some(meta);
        }
        if let Some(new_first) = first_wal {
            while !self.terms.is_empty() && self.base_index < new_first {
                self.terms.pop_front();
                self.base_index += 1;
            }
            while self
                .tail
                .front()
                .is_some_and(|entry| entry.index < new_first)
            {
                self.tail.pop_front();
            }
        } else {
            self.terms.clear();
            self.tail.clear();
            self.base_index = self.snapshot_index() + 1;
        }
    }

    fn read_cached(&self, start_index: u64, max_entries: usize) -> Option<Vec<Arc<LogEntry>>> {
        if max_entries == 0 || start_index > self.last_index() {
            return Some(Vec::new());
        }
        let first_cached = self.tail.front()?;
        if start_index < first_cached.index {
            return None;
        }
        let skip = (start_index - first_cached.index) as usize;
        let out: Vec<Arc<LogEntry>> = self
            .tail
            .iter()
            .skip(skip)
            .take(max_entries)
            .map(Arc::clone)
            .collect();
        Some(out)
    }
}

pub(super) struct ConsensusHandle {
    pub msg_tx: mpsc::Sender<ConsensusMsg>,
    pub applied: Arc<RwLock<AppliedState>>,
    pub view: Arc<RwLock<LeaderView>>,
    pub node_id: NodeId,
    pub peer_count: usize,
    pub self_url: String,
    pub transport: PeerTransport,
    clock_origin: Instant,
    lease_deadline_ns: Arc<AtomicU64>,
    stop_tx: watch::Sender<bool>,
}

impl ConsensusHandle {
    /// Lock-free ~1 ns check for whether this node currently holds a valid Leader Quorum Lease.
    pub(super) fn is_active_leader(&self) -> bool {
        let deadline = self.lease_deadline_ns.load(Ordering::Acquire);
        if deadline == 0 {
            return false;
        }
        let elapsed = self
            .clock_origin
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        elapsed < deadline
    }
}

impl Drop for ConsensusHandle {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

pub(super) async fn start(config: NativeConfig) -> Result<ConsensusHandle> {
    ensure!(config.node_id > 0, "native metadata node ID must be > 0");
    let self_url = config
        .peers
        .get(&config.node_id)
        .cloned()
        .context("local node ID is absent from RUSTFLUX_META_PEERS")?;
    let cluster_id = derive_cluster_id(&config.peers);
    let transport = PeerTransport::new(config.internal_token.clone())?;
    let peer_count = config.peers.len();
    let is_single_node = peer_count == 1;

    let data_dir = config.data_dir.clone();
    let node_id = config.node_id;
    let cid = cluster_id.clone();
    let (store, initial_catalog, initial_applied, initial_applied_term, initial_commit) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let store = LocalStore::open(&data_dir, node_id, &cid)?;
            let (mut catalog, mut applied_idx, mut applied_term) =
                match store.load_snapshot_catalog()? {
                    Some((meta, catalog)) => {
                        (catalog, meta.last_included_index, meta.last_included_term)
                    }
                    None => (Catalog::default(), 0, 0),
                };
            let mut commit_index = applied_idx;
            if is_single_node {
                // In single-node mode (quorum=1), every durable local WAL entry is committed.
                let last = store.last_index();
                let mut cursor = applied_idx + 1;
                while cursor <= last {
                    let entries = store.read_entries(cursor, 512, 16 * 1024 * 1024)?;
                    if entries.is_empty() {
                        break;
                    }
                    for entry in entries {
                        if let EntryPayload::Command(cmd) = &entry.payload {
                            catalog.apply((**cmd).clone(), entry.index);
                        }
                        applied_idx = entry.index;
                        applied_term = entry.term;
                        commit_index = entry.index;
                    }
                    cursor = applied_idx + 1;
                }
            }
            Ok((store, catalog, applied_idx, applied_term, commit_index))
        })
        .await??;

    let hard_state = store.hard_state();
    let initial_snapshot_index = store.snapshot_index();
    let initial_flushed_index = store.last_index();
    let snap_dir = store.snap_dir();
    let mem_log = MemLog::from_store(&store);
    let last_clock = initial_catalog.pg_clock().max(now_ms());
    let applied = Arc::new(RwLock::new(AppliedState {
        catalog: initial_catalog,
        last_applied: initial_applied,
        last_applied_term: initial_applied_term,
        snapshot_index: initial_snapshot_index,
    }));

    let clock_origin = Instant::now();
    let lease_deadline_ns = Arc::new(AtomicU64::new(0));
    let initial_view = if is_single_node {
        let lease = Instant::now() + Duration::from_secs(3600);
        lease_deadline_ns.store(
            lease
                .saturating_duration_since(clock_origin)
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64,
            Ordering::Release,
        );
        LeaderView {
            role: NodeRole::Leader,
            term: hard_state.current_term.max(1),
            leader_id: Some(config.node_id),
            leader_url: Some(self_url.clone()),
            ready_to_serve: true,
            lease_until: Some(lease),
            leader_fresh_until: Some(lease),
        }
    } else {
        LeaderView {
            role: NodeRole::Follower,
            term: hard_state.current_term,
            leader_id: None,
            leader_url: None,
            ready_to_serve: false,
            lease_until: None,
            leader_fresh_until: None,
        }
    };
    let view = Arc::new(RwLock::new(initial_view));
    let (msg_tx, msg_rx) = mpsc::channel(16_384);
    let (peer_tx, peer_rx) = mpsc::channel::<PeerEvent>(1024);
    let (wal_tx, wal_rx) = std_mpsc::channel::<WalOp>();
    let (stop_tx, stop_rx) = watch::channel(false);

    spawn_wal_worker(store, wal_rx, peer_tx.clone())?;

    let mut actor = ConsensusActor {
        self_id: config.node_id,
        self_url: self_url.clone(),
        cluster_id,
        peers: config.peers,
        quorum: 0,
        transport: transport.clone(),
        wal_tx,
        mem_log,
        local_flushed_index: initial_flushed_index,
        wal_inflight: false,
        queued_proposals: Vec::new(),
        snap_dir,
        applied: applied.clone(),
        view: view.clone(),
        clock_origin,
        lease_deadline_ns: lease_deadline_ns.clone(),
        role: if is_single_node {
            NodeRole::Leader
        } else {
            NodeRole::Follower
        },
        current_term: hard_state.current_term,
        voted_for: hard_state.voted_for,
        leader_id: is_single_node.then_some(config.node_id),
        leader_url: is_single_node.then(|| self_url.clone()),
        commit_index: initial_commit,
        noop_index: initial_commit,
        last_clock_ms: last_clock,
        leader_since: Instant::now(),
        last_leader_contact: Instant::now() - ELECTION_TIMEOUT_MAX,
        election_deadline: next_election_deadline(),
        pre_votes: BTreeSet::new(),
        votes: BTreeSet::new(),
        pre_voting: false,
        next_index: BTreeMap::new(),
        match_index: BTreeMap::new(),
        peer_inflight: BTreeMap::new(),
        peer_last_ack: BTreeMap::new(),
        pending_proposals: BTreeMap::new(),
        read_barriers: Vec::new(),
        snapshot_logs: config.snapshot_logs.max(128),
        snapshot_in_progress: false,
    };
    actor.quorum = actor.peers.len() / 2 + 1;
    if is_single_node {
        if actor.current_term == 0 {
            let _ = actor.persist_hard_state(1, Some(actor.self_id)).await?;
        }
        actor.publish_view();
    }

    tokio::spawn(actor.run(msg_rx, peer_tx, peer_rx, stop_rx));

    Ok(ConsensusHandle {
        msg_tx,
        applied,
        view,
        node_id,
        peer_count,
        self_url,
        transport,
        clock_origin,
        lease_deadline_ns,
        stop_tx,
    })
}

fn spawn_wal_worker(
    mut store: LocalStore,
    rx: std_mpsc::Receiver<WalOp>,
    peer_tx: mpsc::Sender<PeerEvent>,
) -> Result<()> {
    std::thread::Builder::new()
        .name("rf-wal-io".into())
        .spawn(move || {
            let mut pending: Option<WalOp> = None;
            loop {
                let op = match pending.take() {
                    Some(op) => op,
                    None => match rx.recv() {
                        Ok(op) => op,
                        Err(_) => break,
                    },
                };
                match op {
                    WalOp::LeaderAppend { term, mut entries } => {
                        // Automatically coalesce consecutive leader batches queued during the
                        // previous fdatasync into ONE write_all + ONE fdatasync syscall.
                        while entries.len() < MAX_GROUP_BATCH * 2 {
                            match rx.try_recv() {
                                Ok(WalOp::LeaderAppend {
                                    term: next_term,
                                    entries: more,
                                }) if next_term == term
                                    && more.first().is_some_and(|first| {
                                        entries
                                            .last()
                                            .is_some_and(|last| first.index == last.index + 1)
                                    }) =>
                                {
                                    entries.extend(more);
                                }
                                Ok(other) => {
                                    pending = Some(other);
                                    break;
                                }
                                Err(_) => break,
                            }
                        }
                        if entries.is_empty() {
                            continue;
                        }
                        match store.append_entries(&entries) {
                            Ok(()) => {
                                let last_index = store.last_index();
                                let _ = peer_tx
                                    .blocking_send(PeerEvent::LocalWalFlushed { term, last_index });
                            }
                            Err(err) => {
                                let _ =
                                    peer_tx.blocking_send(PeerEvent::LocalWalError { term, err });
                            }
                        }
                    }
                    WalOp::SaveHardState { state, reply } => {
                        let res = store
                            .save_hard_state(state)
                            .map(|()| (store.last_index(), store.last_term()));
                        let _ = reply.send(res);
                    }
                    WalOp::FollowerAppend {
                        prev_index,
                        prev_term,
                        committed,
                        last_new_index,
                        entries,
                        reply,
                    } => {
                        let res = apply_follower_append(
                            &mut store,
                            prev_index,
                            prev_term,
                            committed,
                            last_new_index,
                            entries,
                        );
                        let _ = reply.send(res);
                    }
                    WalOp::ReceiveSnapshotChunk {
                        meta,
                        offset,
                        data,
                        done,
                        reply,
                    } => {
                        let res = store.receive_snapshot_chunk(meta, offset, &data, done);
                        let _ = reply.send(res);
                    }
                    WalOp::CommitLocalSnapshot {
                        meta,
                        retain_tail,
                        reply,
                    } => {
                        let res = store
                            .commit_local_snapshot(meta, retain_tail)
                            .map(|()| store.first_wal_index());
                        let _ = reply.send(res);
                    }
                    WalOp::ReadEntries {
                        start_index,
                        max_entries,
                        max_bytes,
                        reply,
                    } => {
                        let res = store.read_entries(start_index, max_entries, max_bytes);
                        let _ = reply.send(res);
                    }
                }
            }
            // Drop `store` explicitly on exit to release `meta.lock` cleanly.
            drop(store);
        })
        .context("spawn dedicated WAL I/O worker thread")?;
    Ok(())
}

fn apply_follower_append(
    store: &mut LocalStore,
    prev_index: u64,
    prev_term: u64,
    committed: u64,
    last_new_index: u64,
    entries: Vec<Arc<LogEntry>>,
) -> Result<FollowerAppendOutcome> {
    let snap_idx = store.snapshot_index();
    let last_idx = store.last_index();

    if prev_index > last_idx {
        return Ok(FollowerAppendOutcome {
            resp: AppendResponse {
                term: 0,
                success: false,
                match_index: last_idx,
                conflict_term: None,
                conflict_index: last_idx + 1,
            },
            truncated_from: None,
            appended: Vec::new(),
            disk_last_index: last_idx,
        });
    }

    if prev_index >= snap_idx {
        let local_term = store.term_at(prev_index);
        if local_term != Some(prev_term) {
            let conflict_term = local_term;
            let conflict_index = match conflict_term {
                Some(ct) => store.first_index_of_term(ct, prev_index),
                None => snap_idx + 1,
            };
            return Ok(FollowerAppendOutcome {
                resp: AppendResponse {
                    term: 0,
                    success: false,
                    match_index: snap_idx,
                    conflict_term,
                    conflict_index,
                },
                truncated_from: None,
                appended: Vec::new(),
                disk_last_index: last_idx,
            });
        }
    }

    let mut truncated_from = None;
    let mut to_append = Vec::new();
    for entry in entries {
        if entry.index <= snap_idx {
            continue;
        }
        if let Some(existing_term) = store.term_at(entry.index) {
            if existing_term == entry.term {
                continue;
            }
            ensure!(
                entry.index > committed,
                "leader conflicted with committed log index {}",
                entry.index
            );
            store.truncate_from(entry.index)?;
            truncated_from =
                Some(truncated_from.map_or(entry.index, |prev: u64| prev.min(entry.index)));
        }
        to_append.push(entry);
    }
    if !to_append.is_empty() {
        store.append_entries(&to_append)?;
    }
    Ok(FollowerAppendOutcome {
        resp: AppendResponse {
            term: 0,
            success: true,
            match_index: last_new_index,
            conflict_term: None,
            conflict_index: 0,
        },
        truncated_from,
        appended: to_append,
        disk_last_index: store.last_index(),
    })
}

struct ConsensusActor {
    self_id: NodeId,
    self_url: String,
    cluster_id: String,
    peers: BTreeMap<NodeId, String>,
    quorum: usize,
    transport: PeerTransport,
    wal_tx: std_mpsc::Sender<WalOp>,
    mem_log: MemLog,
    local_flushed_index: u64,
    wal_inflight: bool,
    queued_proposals: Vec<Proposal>,
    snap_dir: PathBuf,
    applied: Arc<RwLock<AppliedState>>,
    view: Arc<RwLock<LeaderView>>,
    clock_origin: Instant,
    lease_deadline_ns: Arc<AtomicU64>,
    role: NodeRole,
    current_term: u64,
    voted_for: Option<NodeId>,
    leader_id: Option<NodeId>,
    leader_url: Option<String>,
    commit_index: u64,
    noop_index: u64,
    last_clock_ms: u64,
    leader_since: Instant,
    last_leader_contact: Instant,
    election_deadline: Instant,
    pre_votes: BTreeSet<NodeId>,
    votes: BTreeSet<NodeId>,
    pre_voting: bool,
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    peer_inflight: BTreeMap<NodeId, bool>,
    peer_last_ack: BTreeMap<NodeId, Instant>,
    pending_proposals: BTreeMap<u64, oneshot::Sender<Result<Reply, NativeError>>>,
    read_barriers: Vec<ReadBarrier>,
    snapshot_logs: u64,
    snapshot_in_progress: bool,
}

impl ConsensusActor {
    async fn run(
        mut self,
        mut msg_rx: mpsc::Receiver<ConsensusMsg>,
        peer_tx: mpsc::Sender<PeerEvent>,
        mut peer_rx: mpsc::Receiver<PeerEvent>,
        mut stop: watch::Receiver<bool>,
    ) {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            let election_sleep = self.election_deadline;
            let watch_election = self.peers.len() > 1 && self.role != NodeRole::Leader;
            tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        self.fail_pending();
                        break;
                    }
                }
                msg = msg_rx.recv() => {
                    let Some(first) = msg else {
                        self.fail_pending();
                        break;
                    };
                    match first {
                        ConsensusMsg::Propose(proposal) => {
                            let mut batch = vec![proposal];
                            // Drain immediately queued proposals to coalesce into one WAL fdatasync + RPC.
                            while batch.len() < MAX_GROUP_BATCH {
                                match msg_rx.try_recv() {
                                    Ok(ConsensusMsg::Propose(next)) => batch.push(next),
                                    Ok(other) => {
                                        self.handle_non_propose(other, &peer_tx).await;
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            self.handle_proposals(batch, &peer_tx).await;
                        }
                        other => self.handle_non_propose(other, &peer_tx).await,
                    }
                }
                Some(event) = peer_rx.recv() => {
                    self.handle_peer_event(event, &peer_tx).await;
                }
                _ = heartbeat.tick() => {
                    if self.role == NodeRole::Leader {
                        if self.peers.len() == 1 {
                            self.publish_view();
                        } else if self.quorum_last_contact().elapsed() >= ELECTION_TIMEOUT_MIN {
                            // Raft Check-Quorum (§6.2): step down promptly if partitioned from majority
                            // so stalled writes/reads fail fast instead of hanging until client timeout.
                            tracing::warn!(
                                node_id = self.self_id,
                                term = self.current_term,
                                "lost quorum contact; stepping down from native metadata leadership"
                            );
                            let _ = self.become_follower(self.current_term, None, None).await;
                        } else {
                            self.publish_view();
                            self.sweep_expired_read_barriers();
                            self.replicate_all_peers(&peer_tx);
                        }
                    }
                }
                _ = sleep_until(election_sleep), if watch_election => {
                    self.start_pre_vote(&peer_tx);
                }
            }
        }
    }

    async fn handle_non_propose(&mut self, msg: ConsensusMsg, peer_tx: &mpsc::Sender<PeerEvent>) {
        match msg {
            ConsensusMsg::Propose(_) => unreachable!(),
            ConsensusMsg::ReadIndex(reply) => {
                if !self.is_ready_leader() {
                    let _ = reply.send(Err(NativeError::NotLeader(self.leader_url.clone())));
                    return;
                }
                if self.peers.len() == 1 {
                    let _ = reply.send(Ok(()));
                    return;
                }
                let created_at = Instant::now();
                self.read_barriers
                    .push((self.commit_index, created_at, reply));
                self.replicate_all_peers(peer_tx);
            }
            ConsensusMsg::Vote(req, reply) => {
                let resp = self.on_vote_request(req).await;
                let _ = reply.send(resp);
            }
            ConsensusMsg::Append(req, reply) => {
                let resp = self.on_append_request(req, peer_tx).await;
                let _ = reply.send(resp);
            }
            ConsensusMsg::SnapshotChunk(req, reply) => {
                let resp = self.on_snapshot_chunk(req).await;
                let _ = reply.send(resp);
            }
        }
    }

    fn is_ready_leader(&self) -> bool {
        self.role == NodeRole::Leader
            && self.applied.read().expect("applied read").last_applied >= self.noop_index
    }

    async fn handle_proposals(&mut self, batch: Vec<Proposal>, peer_tx: &mpsc::Sender<PeerEvent>) {
        if !self.is_ready_leader() {
            let leader = if self.role == NodeRole::Leader {
                None
            } else {
                self.leader_url.clone()
            };
            for item in batch {
                let _ = item.reply.send(Err(NativeError::NotLeader(leader.clone())));
            }
            return;
        }

        // Fast-path: drop idle read-like commands without touching WAL when lease is valid.
        let lease_valid = self.view.read().expect("view read").is_active_leader();
        let mut to_commit = Vec::with_capacity(batch.len());
        if lease_valid {
            let now = now_ms().max(self.last_clock_ms);
            let guard = self.applied.read().expect("applied read");
            for item in batch {
                let idle = match &item.command {
                    Command::Claim { lane, token, .. }
                        if !guard.catalog.can_claim(*lane, token, now) =>
                    {
                        Some(Reply::Work(Box::new(None)))
                    }
                    Command::Reconcile { .. } if !guard.catalog.needs_reconcile(now) => {
                        Some(Reply::Unit(Ok(())))
                    }
                    Command::CheckpointBarrier { .. } if !guard.catalog.checkpoint_due(now) => {
                        Some(Reply::Unit(Ok(())))
                    }
                    Command::Collect { .. } if !guard.catalog.needs_collect(now) => {
                        Some(Reply::Garbage(Vec::new()))
                    }
                    _ => None,
                };
                if let Some(reply) = idle {
                    let _ = item.reply.send(Ok(reply));
                } else {
                    to_commit.push(item);
                }
            }
        } else {
            to_commit = batch;
        }
        if to_commit.is_empty() {
            return;
        }
        self.queued_proposals.extend(to_commit);
        // Coalesce concurrent arrivals while an earlier WAL fdatasync is in flight so bursts
        // collapse into ONE write_all + ONE fdatasync + ONE parallel AppendEntries RPC.
        if !self.wal_inflight {
            self.flush_queued_proposals(peer_tx);
        }
    }

    fn flush_queued_proposals(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        if self.queued_proposals.is_empty() || !self.is_ready_leader() || self.wal_inflight {
            return;
        }
        let take = self.queued_proposals.len().min(MAX_GROUP_BATCH);
        let to_commit: Vec<Proposal> = self.queued_proposals.drain(..take).collect();
        let now = now_ms().max(self.last_clock_ms);
        self.last_clock_ms = now;
        let base_index = self.mem_log.last_index();
        let term = self.current_term;
        let mut entries = Vec::with_capacity(to_commit.len());
        let mut replies = Vec::with_capacity(to_commit.len());
        for (i, mut item) in to_commit.into_iter().enumerate() {
            let index = base_index + 1 + i as u64;
            stamp(&mut item.command, now);
            entries.push(Arc::new(LogEntry {
                index,
                term,
                payload: EntryPayload::Command(Box::new(item.command)),
            }));
            replies.push((index, item.reply));
        }

        // Stage into RAM log and dispatch local WAL flush + follower replication IN PARALLEL
        // (Raft §10.2.1). `commit_index` never advances past `local_flushed_index`, preserving
        // strict durability while overlapping local fdatasync with network RTT + peer fdatasync.
        self.mem_log.append(&entries);
        if self
            .wal_tx
            .send(WalOp::LeaderAppend { term, entries })
            .is_err()
        {
            self.mem_log.truncate_from(base_index + 1);
            for (_, tx) in replies {
                let _ = tx.send(Err(NativeError::Unavailable(anyhow!(
                    "local WAL worker stopped"
                ))));
            }
            return;
        }
        self.wal_inflight = true;
        for (index, tx) in replies {
            self.pending_proposals.insert(index, tx);
        }

        if self.peers.len() > 1 {
            self.replicate_all_peers(peer_tx);
        }
    }

    async fn on_vote_request(&mut self, req: VoteRequest) -> VoteResponse {
        if req.cluster_id != self.cluster_id || !self.peers.contains_key(&req.candidate_id) {
            return VoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        // Always compare candidate log up-to-dateness against our durably flushed log tip.
        let last_index = self.local_flushed_index;
        let last_term = self.mem_log.term_at(last_index).unwrap_or(0);
        let log_ok = (req.last_log_term, req.last_log_index) >= (last_term, last_index);

        // Enforce Raft Leader Lease (§6.2): refuse both PreVote and Vote while an active leader
        // lease holds (or a follower heard from its leader within ELECTION_TIMEOUT_MIN).
        let leader_alive = match self.role {
            NodeRole::Leader => self
                .quorum_lease_until()
                .is_some_and(|until| Instant::now() < until),
            NodeRole::Follower => self.last_leader_contact.elapsed() < ELECTION_TIMEOUT_MIN,
            NodeRole::Candidate => false,
        };
        if leader_alive {
            return VoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        if req.pre_vote {
            return VoteResponse {
                term: self.current_term,
                vote_granted: req.term >= self.current_term && log_ok,
            };
        }

        if req.term < self.current_term {
            return VoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        if req.term > self.current_term
            && let Err(err) = self.become_follower(req.term, None, None).await
        {
            tracing::error!(%err, "failed to persist higher term");
            return VoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        // Re-check log up-to-dateness after FIFO hard-state sync on step-down.
        let last_index = self.local_flushed_index;
        let last_term = self.mem_log.term_at(last_index).unwrap_or(0);
        let log_ok = (req.last_log_term, req.last_log_index) >= (last_term, last_index);
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(req.candidate_id);
        if can_vote && log_ok {
            if let Err(err) = self
                .persist_hard_state(self.current_term, Some(req.candidate_id))
                .await
            {
                tracing::error!(%err, "failed to persist vote");
                return VoteResponse {
                    term: self.current_term,
                    vote_granted: false,
                };
            }
            self.election_deadline = next_election_deadline();
            return VoteResponse {
                term: self.current_term,
                vote_granted: true,
            };
        }
        VoteResponse {
            term: self.current_term,
            vote_granted: false,
        }
    }

    async fn on_append_request(
        &mut self,
        req: AppendRequest,
        peer_tx: &mpsc::Sender<PeerEvent>,
    ) -> AppendResponse {
        if req.cluster_id != self.cluster_id
            || req.term < self.current_term
            || self.peers.get(&req.leader_id) != Some(&req.leader_url)
        {
            return AppendResponse {
                term: self.current_term,
                success: false,
                match_index: 0,
                conflict_term: None,
                conflict_index: 0,
            };
        }
        if req.term > self.current_term || self.role != NodeRole::Follower {
            if let Err(err) = self
                .become_follower(req.term, Some(req.leader_id), Some(req.leader_url.clone()))
                .await
            {
                tracing::error!(%err, "failed to step down on append");
                return AppendResponse {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: 0,
                };
            }
        } else {
            self.leader_id = Some(req.leader_id);
            self.leader_url = Some(req.leader_url.clone());
            self.publish_view();
        }
        self.last_leader_contact = Instant::now();
        self.election_deadline = next_election_deadline();

        let prev_index = req.prev_log_index;
        let prev_term = req.prev_log_term;
        let mut expected = prev_index;
        for entry in &req.entries {
            expected += 1;
            if entry.index != expected {
                return AppendResponse {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: 0,
                };
            }
        }
        // Raft §5.3 Rule 5: commit_index and match_index MUST NOT advance past `last_new_index`,
        // otherwise an empty heartbeat could falsely commit a stale uncommitted local suffix.
        let last_new_index = expected;
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .wal_tx
            .send(WalOp::FollowerAppend {
                prev_index,
                prev_term,
                committed: self.commit_index,
                last_new_index,
                entries: req.entries,
                reply: reply_tx,
            })
            .is_err()
        {
            return AppendResponse {
                term: self.current_term,
                success: false,
                match_index: 0,
                conflict_term: None,
                conflict_index: 0,
            };
        }

        let outcome = match reply_rx.await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(err)) => {
                tracing::error!(%err, "follower WAL append failed");
                return AppendResponse {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: 0,
                };
            }
            Err(_) => {
                return AppendResponse {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: 0,
                };
            }
        };

        if let Some(from) = outcome.truncated_from {
            self.mem_log.truncate_from(from);
        }
        if !outcome.appended.is_empty() {
            self.mem_log.append(&outcome.appended);
        }
        self.local_flushed_index = outcome.disk_last_index;

        let mut resp = outcome.resp;
        resp.term = self.current_term;

        if resp.success && req.leader_commit > self.commit_index {
            let new_commit = req.leader_commit.min(last_new_index);
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.apply_committed(peer_tx).await;
            }
        }
        self.publish_view();
        resp
    }

    async fn on_snapshot_chunk(&mut self, req: SnapshotChunkRequest) -> SnapshotChunkResponse {
        if req.cluster_id != self.cluster_id
            || req.term < self.current_term
            || self.peers.get(&req.leader_id) != Some(&req.leader_url)
        {
            return SnapshotChunkResponse {
                term: self.current_term,
                accepted: false,
            };
        }
        if req.term > self.current_term || self.role != NodeRole::Follower {
            if let Err(err) = self
                .become_follower(req.term, Some(req.leader_id), Some(req.leader_url.clone()))
                .await
            {
                tracing::error!(%err, "failed to step down on snapshot");
                return SnapshotChunkResponse {
                    term: self.current_term,
                    accepted: false,
                };
            }
        } else {
            self.leader_id = Some(req.leader_id);
            self.leader_url = Some(req.leader_url.clone());
            self.publish_view();
        }
        self.last_leader_contact = Instant::now();
        self.election_deadline = next_election_deadline();
        self.publish_view();

        if req.meta.last_included_index <= self.commit_index {
            return SnapshotChunkResponse {
                term: self.current_term,
                accepted: true,
            };
        }

        let snap_meta = req.meta.clone();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .wal_tx
            .send(WalOp::ReceiveSnapshotChunk {
                meta: req.meta,
                offset: req.offset,
                data: req.data,
                done: req.done,
                reply: reply_tx,
            })
            .is_err()
        {
            return SnapshotChunkResponse {
                term: self.current_term,
                accepted: false,
            };
        }

        match reply_rx.await {
            Ok(Ok(Some(catalog))) => {
                let clock = catalog.pg_clock();
                {
                    let mut guard = self.applied.write().expect("applied write");
                    guard.catalog = catalog;
                    guard.last_applied = snap_meta.last_included_index;
                    guard.last_applied_term = snap_meta.last_included_term;
                    guard.snapshot_index = snap_meta.last_included_index;
                }
                self.mem_log.install_snapshot(snap_meta.clone());
                self.local_flushed_index = snap_meta.last_included_index;
                self.commit_index = self.commit_index.max(snap_meta.last_included_index);
                self.last_clock_ms = self.last_clock_ms.max(clock);
                SnapshotChunkResponse {
                    term: self.current_term,
                    accepted: true,
                }
            }
            Ok(Ok(None)) => SnapshotChunkResponse {
                term: self.current_term,
                accepted: true,
            },
            Ok(Err(err)) => {
                tracing::warn!(%err, "rejected snapshot chunk");
                SnapshotChunkResponse {
                    term: self.current_term,
                    accepted: false,
                }
            }
            Err(_) => SnapshotChunkResponse {
                term: self.current_term,
                accepted: false,
            },
        }
    }

    fn start_pre_vote(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        self.election_deadline = next_election_deadline();
        self.pre_voting = true;
        self.pre_votes.clear();
        self.pre_votes.insert(self.self_id); // Self vote
        self.leader_id = None;
        self.leader_url = None;
        self.publish_view();
        let last_log_index = self.local_flushed_index;
        let last_log_term = self.mem_log.term_at(last_log_index).unwrap_or(0);
        let next_term = self.current_term + 1;
        let req = VoteRequest {
            cluster_id: self.cluster_id.clone(),
            term: next_term,
            candidate_id: self.self_id,
            last_log_index,
            last_log_term,
            pre_vote: true,
        };
        for (&peer_id, url) in &self.peers {
            if peer_id == self.self_id {
                continue;
            }
            let transport = self.transport.clone();
            let url = url.clone();
            let req = req.clone();
            let tx = peer_tx.clone();
            tokio::spawn(async move {
                let resp = transport.send_vote(&url, &req).await;
                let _ = tx
                    .send(PeerEvent::PreVoteResult {
                        term: next_term,
                        peer: peer_id,
                        resp,
                    })
                    .await;
            });
        }
    }

    async fn start_election(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        self.pre_voting = false;
        let new_term = self.current_term + 1;
        let (last_log_index, last_log_term) =
            match self.persist_hard_state(new_term, Some(self.self_id)).await {
                Ok(pos) => pos,
                Err(err) => {
                    tracing::error!(%err, "failed to persist election term");
                    return;
                }
            };
        self.role = NodeRole::Candidate;
        self.leader_id = None;
        self.leader_url = None;
        self.votes.clear();
        self.votes.insert(self.self_id);
        self.election_deadline = next_election_deadline();
        self.publish_view();

        let req = VoteRequest {
            cluster_id: self.cluster_id.clone(),
            term: new_term,
            candidate_id: self.self_id,
            last_log_index,
            last_log_term,
            pre_vote: false,
        };
        for (&peer_id, url) in &self.peers {
            if peer_id == self.self_id {
                continue;
            }
            let transport = self.transport.clone();
            let url = url.clone();
            let req = req.clone();
            let tx = peer_tx.clone();
            tokio::spawn(async move {
                let resp = transport.send_vote(&url, &req).await;
                let _ = tx
                    .send(PeerEvent::VoteResult {
                        term: new_term,
                        peer: peer_id,
                        resp,
                    })
                    .await;
            });
        }
    }

    async fn become_leader(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        self.role = NodeRole::Leader;
        self.leader_since = Instant::now();
        self.leader_id = Some(self.self_id);
        self.leader_url = Some(self.self_url.clone());
        self.pre_voting = false;
        self.next_index.clear();
        self.match_index.clear();
        self.peer_inflight.clear();
        self.peer_last_ack.clear();

        // Append a current-term No-op barrier (Raft §5.4.2) before serving writes or reads.
        let noop_idx = self.mem_log.last_index() + 1;
        let noop = Arc::new(LogEntry {
            index: noop_idx,
            term: self.current_term,
            payload: EntryPayload::Noop,
        });
        self.mem_log.append(std::slice::from_ref(&noop));
        if self
            .wal_tx
            .send(WalOp::LeaderAppend {
                term: self.current_term,
                entries: vec![noop],
            })
            .is_err()
        {
            tracing::error!("failed to enqueue leader no-op barrier; stepping down");
            self.mem_log.truncate_from(noop_idx);
            let _ = self.become_follower(self.current_term, None, None).await;
            return;
        }
        self.wal_inflight = true;
        self.noop_index = noop_idx;
        for &peer_id in self.peers.keys() {
            if peer_id == self.self_id {
                continue;
            }
            self.next_index.insert(peer_id, noop_idx);
            self.match_index.insert(peer_id, 0);
            self.peer_inflight.insert(peer_id, false);
        }
        tracing::info!(
            node_id = self.self_id,
            term = self.current_term,
            noop_index = noop_idx,
            "elected native metadata leader"
        );
        self.publish_view();
        self.replicate_all_peers(peer_tx);
    }

    async fn become_follower(
        &mut self,
        new_term: u64,
        leader_id: Option<NodeId>,
        leader_url: Option<String>,
    ) -> Result<()> {
        let voted_for = if new_term > self.current_term {
            None
        } else {
            self.voted_for
        };
        // Always route through FIFO `persist_hard_state` so any in-flight `LeaderAppend` flushes
        // before role/term transition and `local_flushed_index` matches disk strictly.
        let (synced_idx, _) = self.persist_hard_state(new_term, voted_for).await?;
        if self.mem_log.last_index() > synced_idx {
            self.mem_log.truncate_from(synced_idx + 1);
        }
        if self.role == NodeRole::Leader {
            tracing::info!(
                node_id = self.self_id,
                term = new_term,
                "stepping down from native metadata leadership"
            );
        }
        self.role = NodeRole::Follower;
        self.pre_voting = false;
        self.wal_inflight = false;
        self.leader_id = leader_id;
        self.leader_url = leader_url;
        self.peer_inflight.clear();
        self.peer_last_ack.clear();
        self.election_deadline = next_election_deadline();
        self.fail_pending();
        self.publish_view();
        Ok(())
    }

    async fn persist_hard_state(
        &mut self,
        term: u64,
        voted_for: Option<NodeId>,
    ) -> Result<(u64, u64)> {
        let next = HardState {
            current_term: term,
            voted_for,
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        self.wal_tx
            .send(WalOp::SaveHardState {
                state: next,
                reply: reply_tx,
            })
            .map_err(|_| anyhow!("WAL worker stopped"))?;
        let (disk_last_index, disk_last_term) = reply_rx
            .await
            .map_err(|_| anyhow!("WAL worker dropped hard-state reply"))??;
        self.current_term = term;
        self.voted_for = voted_for;
        self.local_flushed_index = disk_last_index;
        Ok((disk_last_index, disk_last_term))
    }

    fn replicate_all_peers(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        if self.role != NodeRole::Leader {
            return;
        }
        let peer_ids: Vec<NodeId> = self
            .peers
            .keys()
            .copied()
            .filter(|&id| id != self.self_id)
            .collect();
        for peer_id in peer_ids {
            self.replicate_peer(peer_id, peer_tx);
        }
    }

    fn replicate_peer(&mut self, peer_id: NodeId, peer_tx: &mpsc::Sender<PeerEvent>) {
        if self.role != NodeRole::Leader || *self.peer_inflight.get(&peer_id).unwrap_or(&false) {
            return;
        }
        let Some(url) = self.peers.get(&peer_id).cloned() else {
            return;
        };
        let next_idx = *self.next_index.get(&peer_id).unwrap_or(&1);
        let term = self.current_term;
        let sent_at = Instant::now();

        let snap_idx = self.mem_log.snapshot_index();
        let first_wal = self.mem_log.first_wal_index().unwrap_or(snap_idx + 1);
        let plan = if next_idx < first_wal && snap_idx > 0 {
            self.mem_log.snapshot_meta().map(ReplicatePlan::Snapshot)
        } else {
            let prev_index = next_idx.saturating_sub(1);
            let prev_term = self.mem_log.term_at(prev_index).unwrap_or(0);
            match self.mem_log.read_cached(next_idx, MAX_APPEND_ENTRIES) {
                Some(entries) => Some(ReplicatePlan::Append {
                    prev_index,
                    prev_term,
                    entries,
                }),
                None => Some(ReplicatePlan::AppendCold {
                    next_idx,
                    prev_index,
                    prev_term,
                }),
            }
        };

        let Some(plan) = plan else { return };
        self.peer_inflight.insert(peer_id, true);
        let transport = self.transport.clone();
        let cluster_id = self.cluster_id.clone();
        let leader_id = self.self_id;
        let leader_url = self.self_url.clone();
        let leader_commit = self.commit_index;
        let tx = peer_tx.clone();

        match plan {
            ReplicatePlan::Append {
                prev_index,
                prev_term,
                entries,
            } => {
                let sent_last_index = entries.last().map_or(prev_index, |e| e.index);
                let req = AppendRequest {
                    cluster_id,
                    term,
                    leader_id,
                    leader_url,
                    prev_log_index: prev_index,
                    prev_log_term: prev_term,
                    entries,
                    leader_commit,
                };
                tokio::spawn(async move {
                    let resp = transport.send_append(&url, &req).await;
                    let _ = tx
                        .send(PeerEvent::AppendResult {
                            term,
                            peer: peer_id,
                            sent_at,
                            sent_last_index,
                            resp,
                        })
                        .await;
                });
            }
            ReplicatePlan::AppendCold {
                next_idx,
                prev_index,
                prev_term,
            } => {
                let wal_tx = self.wal_tx.clone();
                tokio::spawn(async move {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if wal_tx
                        .send(WalOp::ReadEntries {
                            start_index: next_idx,
                            max_entries: MAX_APPEND_ENTRIES,
                            max_bytes: MAX_APPEND_BYTES,
                            reply: reply_tx,
                        })
                        .is_err()
                    {
                        let _ = tx
                            .send(PeerEvent::AppendResult {
                                term,
                                peer: peer_id,
                                sent_at,
                                sent_last_index: prev_index,
                                resp: Err(anyhow!("WAL worker stopped")),
                            })
                            .await;
                        return;
                    }
                    let entries = match reply_rx.await {
                        Ok(Ok(entries)) => entries,
                        Ok(Err(err)) => {
                            let _ = tx
                                .send(PeerEvent::AppendResult {
                                    term,
                                    peer: peer_id,
                                    sent_at,
                                    sent_last_index: prev_index,
                                    resp: Err(err),
                                })
                                .await;
                            return;
                        }
                        Err(_) => {
                            let _ = tx
                                .send(PeerEvent::AppendResult {
                                    term,
                                    peer: peer_id,
                                    sent_at,
                                    sent_last_index: prev_index,
                                    resp: Err(anyhow!("WAL worker dropped read reply")),
                                })
                                .await;
                            return;
                        }
                    };
                    let sent_last_index = entries.last().map_or(prev_index, |e| e.index);
                    let req = AppendRequest {
                        cluster_id,
                        term,
                        leader_id,
                        leader_url,
                        prev_log_index: prev_index,
                        prev_log_term: prev_term,
                        entries,
                        leader_commit,
                    };
                    let resp = transport.send_append(&url, &req).await;
                    let _ = tx
                        .send(PeerEvent::AppendResult {
                            term,
                            peer: peer_id,
                            sent_at,
                            sent_last_index,
                            resp,
                        })
                        .await;
                });
            }
            ReplicatePlan::Snapshot(meta) => {
                self.send_snapshot_chunk_task(peer_id, url, term, meta, 0, sent_at, tx);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn send_snapshot_chunk_task(
        &self,
        peer_id: NodeId,
        url: String,
        term: u64,
        meta: SnapshotMeta,
        offset: u64,
        sent_at: Instant,
        tx: mpsc::Sender<PeerEvent>,
    ) {
        let snap_dir = self.snap_dir.clone();
        let transport = self.transport.clone();
        let cluster_id = self.cluster_id.clone();
        let leader_id = self.self_id;
        let leader_url = self.self_url.clone();
        tokio::spawn(async move {
            let chunk_res = tokio::task::spawn_blocking({
                let meta = meta.clone();
                move || {
                    super::storage::read_snapshot_chunk_file(
                        &snap_dir,
                        &meta,
                        offset,
                        SNAPSHOT_CHUNK_BYTES,
                    )
                }
            })
            .await;
            let (data, done) = match chunk_res {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    let _ = tx
                        .send(PeerEvent::SnapshotResult {
                            term,
                            peer: peer_id,
                            sent_at,
                            meta,
                            next_offset: offset,
                            done: false,
                            resp: Err(err),
                        })
                        .await;
                    return;
                }
                Err(err) => {
                    let _ = tx
                        .send(PeerEvent::SnapshotResult {
                            term,
                            peer: peer_id,
                            sent_at,
                            meta,
                            next_offset: offset,
                            done: false,
                            resp: Err(err.into()),
                        })
                        .await;
                    return;
                }
            };
            let next_offset = offset + data.len() as u64;
            let req = SnapshotChunkRequest {
                cluster_id,
                term,
                leader_id,
                leader_url,
                meta: meta.clone(),
                offset,
                data,
                done,
            };
            let resp = transport.send_snapshot_chunk(&url, req).await;
            let _ = tx
                .send(PeerEvent::SnapshotResult {
                    term,
                    peer: peer_id,
                    sent_at,
                    meta,
                    next_offset,
                    done,
                    resp,
                })
                .await;
        });
    }

    async fn handle_peer_event(&mut self, event: PeerEvent, peer_tx: &mpsc::Sender<PeerEvent>) {
        match event {
            PeerEvent::LocalWalFlushed { term, last_index } => {
                if term != self.current_term || self.role != NodeRole::Leader {
                    return;
                }
                self.wal_inflight = false;
                self.local_flushed_index = self.local_flushed_index.max(last_index);
                if self.peers.len() == 1 {
                    if self.local_flushed_index > self.commit_index {
                        self.commit_index = self.local_flushed_index;
                        self.apply_committed(peer_tx).await;
                    }
                    self.publish_view();
                } else {
                    self.advance_commit_and_lease(peer_tx).await;
                }
                if !self.queued_proposals.is_empty() && self.is_ready_leader() {
                    self.flush_queued_proposals(peer_tx);
                }
            }
            PeerEvent::LocalWalError { term, err } => {
                tracing::error!(%err, term, "local WAL append failed");
                if term != self.current_term || self.role != NodeRole::Leader {
                    return;
                }
                self.wal_inflight = false;
                self.mem_log.truncate_from(self.local_flushed_index + 1);
                let failed: Vec<u64> = self
                    .pending_proposals
                    .range((self.local_flushed_index + 1)..)
                    .map(|(&idx, _)| idx)
                    .collect();
                for idx in failed {
                    if let Some(tx) = self.pending_proposals.remove(&idx) {
                        let _ = tx.send(Err(NativeError::Unavailable(anyhow!(
                            "local WAL append failed: {err}"
                        ))));
                    }
                }
                for item in self.queued_proposals.drain(..) {
                    let _ = item.reply.send(Err(NativeError::Unavailable(anyhow!(
                        "local WAL append failed: {err}"
                    ))));
                }
                if self.peers.len() > 1 {
                    let _ = self.become_follower(self.current_term, None, None).await;
                }
            }
            PeerEvent::PreVoteResult { term, peer, resp } => {
                if !self.pre_voting
                    || term != self.current_term + 1
                    || self.role == NodeRole::Leader
                {
                    return;
                }
                if let Ok(resp) = resp {
                    if resp.term > self.current_term {
                        let _ = self.become_follower(resp.term, None, None).await;
                        return;
                    }
                    if resp.vote_granted {
                        self.pre_votes.insert(peer);
                        if self.pre_votes.len() >= self.quorum {
                            self.start_election(peer_tx).await;
                        }
                    }
                }
            }
            PeerEvent::VoteResult { term, peer, resp } => {
                if self.role != NodeRole::Candidate || term != self.current_term {
                    return;
                }
                if let Ok(resp) = resp {
                    if resp.term > self.current_term {
                        let _ = self.become_follower(resp.term, None, None).await;
                        return;
                    }
                    if resp.vote_granted {
                        self.votes.insert(peer);
                        if self.votes.len() >= self.quorum {
                            self.become_leader(peer_tx).await;
                        }
                    }
                }
            }
            PeerEvent::AppendResult {
                term,
                peer,
                sent_at,
                sent_last_index,
                resp,
            } => {
                self.peer_inflight.insert(peer, false);
                if self.role != NodeRole::Leader || term != self.current_term {
                    return;
                }
                let Ok(resp) = resp else { return };
                if resp.term > self.current_term {
                    let _ = self.become_follower(resp.term, None, None).await;
                    return;
                }
                if resp.success {
                    self.peer_last_ack.insert(peer, sent_at);
                    let prev_match = *self.match_index.get(&peer).unwrap_or(&0);
                    let matched = prev_match.max(resp.match_index.min(sent_last_index));
                    self.match_index.insert(peer, matched);
                    self.next_index.insert(peer, matched + 1);
                    self.advance_commit_and_lease(peer_tx).await;

                    let local_last = self.mem_log.last_index();
                    if matched < local_last {
                        self.replicate_peer(peer, peer_tx);
                    }
                } else {
                    // `conflict_index == 0` signals a follower I/O or internal failure, not a log
                    // mismatch — back off until the next heartbeat instead of spin-looping.
                    if resp.conflict_index == 0 {
                        return;
                    }
                    let prev_next = *self.next_index.get(&peer).unwrap_or(&1);
                    // Fast conflict backtracking using (conflict_term, conflict_index).
                    let next = if let Some(ct) = resp.conflict_term {
                        match self.mem_log.last_index_of_term(ct) {
                            Some(last_of_ct) => last_of_ct + 1,
                            None => resp.conflict_index.max(1),
                        }
                    } else {
                        resp.conflict_index.max(1)
                    };
                    let bounded_next = next.min(prev_next.saturating_sub(1).max(1));
                    self.next_index.insert(peer, bounded_next);
                    if bounded_next < prev_next {
                        self.replicate_peer(peer, peer_tx);
                    }
                }
            }
            PeerEvent::SnapshotResult {
                term,
                peer,
                sent_at,
                meta,
                next_offset,
                done,
                resp,
            } => {
                if self.role != NodeRole::Leader || term != self.current_term {
                    self.peer_inflight.insert(peer, false);
                    return;
                }
                match resp {
                    Ok(resp) if resp.term > self.current_term => {
                        self.peer_inflight.insert(peer, false);
                        let _ = self.become_follower(resp.term, None, None).await;
                    }
                    Ok(resp) if resp.accepted => {
                        self.peer_last_ack.insert(peer, sent_at);
                        if done {
                            self.peer_inflight.insert(peer, false);
                            self.match_index.insert(peer, meta.last_included_index);
                            self.next_index.insert(peer, meta.last_included_index + 1);
                            self.advance_commit_and_lease(peer_tx).await;
                            self.replicate_peer(peer, peer_tx);
                        } else if let Some(url) = self.peers.get(&peer).cloned() {
                            self.publish_view();
                            self.resolve_read_barriers();
                            self.send_snapshot_chunk_task(
                                peer,
                                url,
                                term,
                                meta,
                                next_offset,
                                Instant::now(),
                                peer_tx.clone(),
                            );
                        } else {
                            self.peer_inflight.insert(peer, false);
                        }
                    }
                    _ => {
                        self.peer_inflight.insert(peer, false);
                    }
                }
            }
            PeerEvent::SnapshotCreated(result) => {
                self.snapshot_in_progress = false;
                match result {
                    Ok((meta, first_wal)) => {
                        self.mem_log.update_local_snapshot(meta.clone(), first_wal);
                        let mut guard = self.applied.write().expect("applied write");
                        guard.snapshot_index = guard.snapshot_index.max(meta.last_included_index);
                    }
                    Err(err) => {
                        tracing::warn!(%err, "background metadata snapshot failed");
                    }
                }
            }
        }
    }

    async fn advance_commit_and_lease(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        let mut matches = Vec::with_capacity(self.peers.len());
        matches.push(self.local_flushed_index);
        for (&peer_id, &m) in &self.match_index {
            if peer_id != self.self_id {
                matches.push(m);
            }
        }
        matches.sort_unstable_by(|a, b| b.cmp(a));
        if matches.len() >= self.quorum {
            let candidate = matches[self.quorum - 1].min(self.local_flushed_index);
            if candidate > self.commit_index
                && self.mem_log.term_at(candidate) == Some(self.current_term)
            {
                self.commit_index = candidate;
                self.apply_committed(peer_tx).await;
            }
        }
        self.publish_view();
        self.resolve_read_barriers();
    }

    fn quorum_last_contact(&self) -> Instant {
        if self.peers.len() == 1 {
            return Instant::now();
        }
        let mut acks = Vec::with_capacity(self.peers.len());
        acks.push(Instant::now());
        for (&peer_id, &ack_time) in &self.peer_last_ack {
            if peer_id != self.self_id {
                acks.push(ack_time);
            }
        }
        if acks.len() < self.quorum {
            return self.leader_since;
        }
        acks.sort_unstable_by(|a, b| b.cmp(a));
        acks[self.quorum - 1].max(self.leader_since)
    }

    fn sweep_expired_read_barriers(&mut self) {
        if self.read_barriers.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut remaining = Vec::with_capacity(self.read_barriers.len());
        for (req_index, created_at, tx) in self.read_barriers.drain(..) {
            if now.saturating_duration_since(created_at) >= READ_BARRIER_TIMEOUT {
                let _ = tx.send(Err(NativeError::Unavailable(anyhow!(
                    "read index quorum barrier timed out"
                ))));
            } else {
                remaining.push((req_index, created_at, tx));
            }
        }
        self.read_barriers = remaining;
    }

    fn quorum_lease_until(&self) -> Option<Instant> {
        if self.role != NodeRole::Leader {
            return None;
        }
        if self.peers.len() == 1 {
            return Some(Instant::now() + Duration::from_secs(3600));
        }
        let mut acks = Vec::with_capacity(self.peers.len());
        acks.push(Instant::now()); // Self
        for (&peer_id, &ack_time) in &self.peer_last_ack {
            if peer_id != self.self_id {
                acks.push(ack_time);
            }
        }
        if acks.len() < self.quorum {
            return None;
        }
        acks.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_sent_at = acks[self.quorum - 1];
        Some(quorum_sent_at + LEASE_WINDOW)
    }

    fn resolve_read_barriers(&mut self) {
        if self.read_barriers.is_empty() {
            return;
        }
        let last_applied = self.applied.read().expect("applied read").last_applied;
        let mut acks = Vec::with_capacity(self.peers.len());
        acks.push(Instant::now());
        for (&peer_id, &t) in &self.peer_last_ack {
            if peer_id != self.self_id {
                acks.push(t);
            }
        }
        acks.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_ack = (acks.len() >= self.quorum).then(|| acks[self.quorum - 1]);

        let mut remaining = Vec::new();
        for (req_index, created_at, tx) in self.read_barriers.drain(..) {
            if last_applied >= req_index && quorum_ack.is_some_and(|ack| ack >= created_at) {
                let _ = tx.send(Ok(()));
            } else {
                remaining.push((req_index, created_at, tx));
            }
        }
        self.read_barriers = remaining;
    }

    async fn apply_committed(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        loop {
            let last_applied = self.applied.read().expect("applied read").last_applied;
            if last_applied >= self.commit_index {
                break;
            }
            let target = self.commit_index;
            let count = (target - last_applied).min(2048) as usize;
            let entries = match self.mem_log.read_cached(last_applied + 1, count) {
                Some(entries) => entries,
                None => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if self
                        .wal_tx
                        .send(WalOp::ReadEntries {
                            start_index: last_applied + 1,
                            max_entries: count,
                            max_bytes: 16 * 1024 * 1024,
                            reply: reply_tx,
                        })
                        .is_err()
                    {
                        break;
                    }
                    match reply_rx.await {
                        Ok(Ok(entries)) => entries,
                        Ok(Err(err)) => {
                            tracing::error!(%err, "failed reading committed WAL entries to apply");
                            break;
                        }
                        Err(_) => break,
                    }
                }
            };
            if entries.is_empty() {
                break;
            }
            let mut responses = Vec::with_capacity(entries.len());
            {
                let mut guard = self.applied.write().expect("applied write");
                for entry in entries {
                    if entry.index <= guard.last_applied {
                        continue;
                    }
                    let reply = match &entry.payload {
                        EntryPayload::Noop => None,
                        EntryPayload::Command(cmd) => {
                            Some(guard.catalog.apply((**cmd).clone(), entry.index))
                        }
                    };
                    guard.last_applied = entry.index;
                    guard.last_applied_term = entry.term;
                    self.last_clock_ms = self.last_clock_ms.max(guard.catalog.pg_clock());
                    if let Some(reply) = reply {
                        responses.push((entry.index, reply));
                    }
                }
            }
            for (idx, reply) in responses {
                if let Some(tx) = self.pending_proposals.remove(&idx) {
                    let _ = tx.send(Ok(reply));
                }
            }
        }
        self.publish_view();
        self.resolve_read_barriers();
        self.maybe_trigger_snapshot(peer_tx);
    }

    fn maybe_trigger_snapshot(&mut self, peer_tx: &mpsc::Sender<PeerEvent>) {
        if self.snapshot_in_progress {
            return;
        }
        let last_applied = self.applied.read().expect("applied read").last_applied;
        let snap_idx = self.mem_log.snapshot_index();
        if last_applied.saturating_sub(snap_idx) < self.snapshot_logs {
            return;
        }
        self.snapshot_in_progress = true;
        let retain_tail = (self.snapshot_logs / 4).min(super::storage::COMPACT_RETAIN_TAIL);
        let snap_dir = self.snap_dir.clone();
        let applied = self.applied.clone();
        let wal_tx = self.wal_tx.clone();
        let tx = peer_tx.clone();
        tokio::spawn(async move {
            let staged_res = tokio::task::spawn_blocking(move || {
                // Capture (last_applied, last_applied_term, catalog) atomically under ONE read
                // guard, then drop the lock BEFORE fsync/rename so writers never block on sync.
                let staged = {
                    let guard = applied.read().expect("applied read");
                    super::storage::encode_snapshot_to_tmp(
                        &snap_dir,
                        guard.last_applied,
                        guard.last_applied_term,
                        &guard.catalog,
                    )?
                };
                super::storage::finalize_snapshot(staged)
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|res| res);

            let res = match staged_res {
                Ok(meta) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if wal_tx
                        .send(WalOp::CommitLocalSnapshot {
                            meta: meta.clone(),
                            retain_tail,
                            reply: reply_tx,
                        })
                        .is_err()
                    {
                        Err(anyhow!("WAL worker stopped"))
                    } else {
                        match reply_rx.await {
                            Ok(Ok(first_wal)) => Ok((meta, first_wal)),
                            Ok(Err(err)) => Err(err),
                            Err(_) => Err(anyhow!("WAL worker dropped snapshot commit reply")),
                        }
                    }
                }
                Err(err) => Err(err),
            };
            let _ = tx.send(PeerEvent::SnapshotCreated(res)).await;
        });
    }

    fn publish_view(&self) {
        let ready = self.role == NodeRole::Leader
            && self.applied.read().expect("applied read").last_applied >= self.noop_index;
        let lease_until = if ready {
            self.quorum_lease_until()
        } else {
            None
        };
        let deadline_ns = lease_until.map_or(0, |until| {
            until
                .saturating_duration_since(self.clock_origin)
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64
        });
        self.lease_deadline_ns.store(deadline_ns, Ordering::Release);

        let leader_fresh_until = match self.role {
            NodeRole::Leader => lease_until,
            NodeRole::Follower if self.leader_url.is_some() => {
                Some(self.last_leader_contact + ELECTION_TIMEOUT_MAX)
            }
            _ => None,
        };
        let mut guard = self.view.write().expect("view write");
        guard.role = self.role;
        guard.term = self.current_term;
        guard.leader_id = self.leader_id;
        guard.leader_url = self.leader_url.clone();
        guard.ready_to_serve = ready;
        guard.lease_until = lease_until;
        guard.leader_fresh_until = leader_fresh_until;
    }

    fn fail_pending(&mut self) {
        let leader = self.leader_url.clone();
        for item in self.queued_proposals.drain(..) {
            let _ = item.reply.send(Err(NativeError::NotLeader(leader.clone())));
        }
        for (_, tx) in std::mem::take(&mut self.pending_proposals) {
            let _ = tx.send(Err(NativeError::NotLeader(leader.clone())));
        }
        for (_, _, tx) in self.read_barriers.drain(..) {
            let _ = tx.send(Err(NativeError::NotLeader(leader.clone())));
        }
    }
}

enum ReplicatePlan {
    Append {
        prev_index: u64,
        prev_term: u64,
        entries: Vec<Arc<LogEntry>>,
    },
    AppendCold {
        next_idx: u64,
        prev_index: u64,
        prev_term: u64,
    },
    Snapshot(SnapshotMeta),
}

fn next_election_deadline() -> Instant {
    let span = (ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN).as_millis() as u64;
    let entropy = u64::from_le_bytes(
        uuid::Uuid::now_v7().as_bytes()[8..]
            .try_into()
            .expect("uuid tail"),
    );
    let jitter = Duration::from_millis(entropy % span.max(1));
    Instant::now() + ELECTION_TIMEOUT_MIN + jitter
}
