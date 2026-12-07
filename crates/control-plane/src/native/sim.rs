//! Deterministic Simulation Testing (DST) harness & Bug-to-Property Test Suite for `RaftCore`.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::sync::Arc;

use anyhow::anyhow;

use super::core::{
    CoreInit, CoreInput, CoreReply, CoreView, ELECTION_TIMEOUT_MAX_MS, ELECTION_TIMEOUT_MIN_MS,
    FollowerLog, HEARTBEAT_INTERVAL_MS, HotState, MemLog, NodeRole, RaftAction, RaftCore, WalTask,
    apply_follower_append_to_log,
};
use super::protocol::{
    AppendRequest, AppendResponse, ConfChange, EntryPayload, HardState, LogEntry, Membership,
    NodeId, SnapshotChunkRequest, SnapshotChunkResponse, SnapshotMeta, TermRuns, TimeoutNowRequest,
    VoteRequest, VoteResponse,
};
use crate::Command;

type SnapData = BTreeMap<u64, (u64, String)>;

#[derive(Clone)]
struct SimRng(u64);
impl SimRng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_1dd1)
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            lo
        } else {
            lo + self.next_u64() % (hi - lo + 1)
        }
    }
    fn chance(&mut self, pct: u64) -> bool {
        pct > 0 && self.next_u64() % 100 < pct
    }
}

fn entry_fp(e: &LogEntry) -> (u64, String) {
    let lbl = match &e.payload {
        EntryPayload::Noop => "noop".to_owned(),
        EntryPayload::Command(c) => match c.as_ref() {
            Command::Prepare { object, .. } => format!("cmd:{object}"),
            o => format!("cmd:{o:?}"),
        },
        EntryPayload::ConfChange(cc) => format!("cc:{cc:?}"),
    };
    (e.term, lbl)
}

#[derive(Clone, Default)]
struct SimDisk {
    cluster_id: Option<String>,
    hard_state: HardState,
    snapshot: Option<SnapshotMeta>,
    wal: BTreeMap<u64, Arc<LogEntry>>,
    snaps: BTreeMap<u64, SnapData>,
    fail_next_wal: bool,
    fail_next_hs: bool,
    fail_next_adopt: bool,
    incoming_snap: Option<(SnapshotMeta, u64)>,
}

impl SimDisk {
    fn new(cluster_id: Option<String>) -> Self {
        Self {
            cluster_id,
            ..Self::default()
        }
    }
    fn last_term(&self) -> u64 {
        self.wal
            .last_key_value()
            .map_or(self.snapshot_term(), |(_, e)| e.term)
    }
    fn adopt_cid(&mut self, cid: &str) -> anyhow::Result<()> {
        if self.fail_next_adopt {
            self.fail_next_adopt = false;
            anyhow::bail!("injected adopt fault");
        }
        if let Some(ex) = &self.cluster_id {
            anyhow::ensure!(ex == cid, "cid mismatch");
        } else {
            self.cluster_id = Some(cid.to_owned());
        }
        Ok(())
    }
    fn to_mem_log(&self) -> MemLog {
        let (mut runs, mut tail, mut ccs) = (TermRuns::default(), VecDeque::new(), Vec::new());
        for e in self.wal.values() {
            runs.push(e.index, e.term);
            if let EntryPayload::ConfChange(cc) = &e.payload {
                ccs.push((e.index, cc.clone()));
            }
            if tail.len() == 4096 {
                tail.pop_front();
            }
            tail.push_back(Arc::clone(e));
        }
        MemLog::new(self.snapshot.clone(), runs, tail, ccs)
    }
}

impl FollowerLog for SimDisk {
    fn snapshot_index(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_index)
    }
    fn snapshot_term(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_term)
    }
    fn last_index(&self) -> u64 {
        self.wal
            .last_key_value()
            .map_or(self.snapshot_index(), |(&i, _)| i)
    }
    fn term_at(&self, i: u64) -> Option<u64> {
        if i == 0 {
            Some(0)
        } else if self
            .snapshot
            .as_ref()
            .is_some_and(|m| m.last_included_index == i)
        {
            Some(self.snapshot_term())
        } else {
            self.wal.get(&i).map(|e| e.term)
        }
    }
    fn first_index_of_term(&self, target: u64, at: u64) -> u64 {
        let mut f = at;
        for (&i, e) in self.wal.range(..=at).rev() {
            if e.term == target {
                f = i;
            } else {
                break;
            }
        }
        if self.snapshot_term() == target && self.snapshot_index() > 0 {
            f.min(self.snapshot_index())
        } else {
            f
        }
    }
    fn truncate_from(&mut self, from: u64) -> anyhow::Result<()> {
        self.wal.split_off(&from);
        Ok(())
    }
    fn append_entries(&mut self, es: &[Arc<LogEntry>]) -> anyhow::Result<()> {
        for e in es {
            self.wal.insert(e.index, Arc::clone(e));
        }
        Ok(())
    }
}

struct SimNode {
    id: NodeId,
    url: String,
    alive: bool,
    disk: SimDisk,
    core: Option<RaftCore>,
    last_hot: Option<HotState>,
    last_view: Option<Arc<CoreView>>,
    applied: SnapData,
    bootstrap: Membership,
    snapshot_logs: u64,
}

#[derive(Clone, Debug)]
enum NetMsg {
    VoteReq(VoteRequest),
    VoteResp(bool, u64, VoteResponse),
    AppendReq(u64, u64, AppendRequest),
    AppendResp(u64, u64, u64, u64, AppendResponse),
    SnapReq(u64, u64, SnapshotMeta, u64, SnapData),
    SnapResp(
        u64,
        u64,
        SnapshotMeta,
        u64,
        u64,
        bool,
        SnapshotChunkResponse,
    ),
    TimeoutNow(TimeoutNowRequest),
}

#[derive(Clone, Debug)]
enum SimEvent {
    Tick(NodeId, bool),
    Disk(NodeId, WalTask, Option<SnapData>),
    Apply(NodeId, u64, u64, Vec<(u64, u64)>),
    Net(NodeId, NodeId, NetMsg),
}

struct Sched(u64, u64, SimEvent);
impl PartialEq for Sched {
    fn eq(&self, o: &Self) -> bool {
        (self.0, self.1) == (o.0, o.1)
    }
}
impl Eq for Sched {}
impl PartialOrd for Sched {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Sched {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (self.0, self.1).cmp(&(o.0, o.1))
    }
}

#[derive(Clone, Copy)]
struct Chaos(u64, u64, u64, u64, u64, u64); // drop, dup, net_min, net_max, disk_min, disk_max
const CLEAN: Chaos = Chaos(0, 0, 1, 5, 1, 3);

struct RpcMeta {
    from: NodeId,
    sat: u64,
    sl: u64,
    pre: bool,
    term: u64,
    snap: Option<(SnapshotMeta, u64, u64, bool)>,
}

struct SimCluster {
    seed: u64,
    rng: SimRng,
    now_ms: u64,
    event_seq: u64,
    queue: BinaryHeap<Reverse<Sched>>,
    nodes: BTreeMap<NodeId, SimNode>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    chaos: Chaos,
    next_id: u64,
    rpc_meta: BTreeMap<u64, RpcMeta>,
    proposal_outcomes: BTreeMap<u64, Result<u64, String>>,
    read_floor: BTreeMap<u64, u64>,
    read_outcomes: BTreeMap<u64, Result<u64, String>>,
    transfer_outcomes: BTreeMap<u64, Result<NodeId, String>>,
    leaders_by_term: BTreeMap<u64, NodeId>,
    committed: SnapData,
    max_acked_write: u64,
    total_writes: u64,
    total_reads: u64,
    total_transfers: u64,
}

impl SimCluster {
    fn new(seed: u64, n: usize, snap_logs: u64, chaos: Chaos) -> Self {
        let voters: BTreeMap<_, _> = (1..=(n as u64))
            .map(|i| (i, format!("http://sim-{i}:8080")))
            .collect();
        let (mem, cid) = (
            Membership::from_voters(voters),
            format!("sim-cluster-{seed}"),
        );
        let mut s = Self {
            seed,
            rng: SimRng::new(seed),
            now_ms: 10_000,
            event_seq: 0,
            queue: BinaryHeap::new(),
            nodes: BTreeMap::new(),
            blocked: BTreeSet::new(),
            chaos,
            next_id: 1,
            rpc_meta: BTreeMap::new(),
            proposal_outcomes: BTreeMap::new(),
            read_floor: BTreeMap::new(),
            read_outcomes: BTreeMap::new(),
            transfer_outcomes: BTreeMap::new(),
            leaders_by_term: BTreeMap::new(),
            committed: BTreeMap::new(),
            max_acked_write: 0,
            total_writes: 0,
            total_reads: 0,
            total_transfers: 0,
        };
        for id in 1..=(n as u64) {
            s.nodes.insert(
                id,
                SimNode {
                    id,
                    url: format!("http://sim-{id}:8080"),
                    alive: false,
                    disk: SimDisk::new(Some(cid.clone())),
                    core: None,
                    last_hot: None,
                    last_view: None,
                    applied: BTreeMap::new(),
                    bootstrap: mem.clone(),
                    snapshot_logs: snap_logs,
                },
            );
            s.start_node(id);
        }
        s
    }

    fn add_joining_node(&mut self, id: NodeId) -> String {
        let url = format!("http://sim-{id}:8080");
        self.nodes.insert(
            id,
            SimNode {
                id,
                url: url.clone(),
                alive: false,
                disk: SimDisk::new(None),
                core: None,
                last_hot: None,
                last_view: None,
                applied: BTreeMap::new(),
                bootstrap: Membership::default(),
                snapshot_logs: 256,
            },
        );
        self.start_node(id);
        url
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }
    fn jitter(&mut self) -> u64 {
        self.rng
            .range(0, ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS)
    }
    fn disk_delay(&mut self) -> u64 {
        self.rng.range(self.chaos.4, self.chaos.5)
    }
    fn schedule(&mut self, delay: u64, ev: SimEvent) {
        self.event_seq += 1;
        self.queue
            .push(Reverse(Sched(self.now_ms + delay, self.event_seq, ev)));
    }
    fn step_node(&mut self, id: NodeId, input: CoreInput) {
        let (now, j, mut acts) = (self.now_ms, self.jitter(), Vec::new());
        if let Some(c) = self.nodes.get_mut(&id).and_then(|n| n.core.as_mut()) {
            c.step(&mut acts, now, j, input);
        }
        self.process_actions(id, acts);
    }

    fn start_node(&mut self, id: NodeId) {
        let (j, now) = (self.jitter(), self.now_ms);
        let n = self.nodes.get_mut(&id).unwrap();
        let base = n
            .disk
            .snapshot
            .as_ref()
            .map_or_else(|| n.bootstrap.clone(), |s| s.membership.clone());
        let ia = n.disk.snapshot_index();
        let single_throughout = base.voters.len() == 1
            && base.is_voter(id)
            && n.disk.wal.values().all(|e| {
                !matches!(
                    &e.payload,
                    EntryPayload::ConfChange(m) if !(m.voters.len() == 1 && m.is_voter(id))
                )
            });
        let ic = if single_throughout {
            n.disk.last_index()
        } else {
            ia
        };
        let mut app = n
            .disk
            .snapshot
            .as_ref()
            .and_then(|s| n.disk.snaps.get(&s.last_included_index).cloned())
            .unwrap_or_default();
        if ic > ia {
            for (&idx, e) in n.disk.wal.range((ia + 1)..=ic) {
                app.insert(idx, entry_fp(e));
            }
        }
        let (core, acts) = RaftCore::new(CoreInit {
            self_id: id,
            self_url: n.url.clone(),
            cluster_id: n.disk.cluster_id.clone(),
            base_membership: base,
            hard_state: n.disk.hard_state.clone(),
            mem_log: n.disk.to_mem_log(),
            local_flushed_index: n.disk.last_index(),
            initial_commit: ic,
            initial_applied: ic,
            initial_clock_ms: now,
            snapshot_logs: n.snapshot_logs,
            now_ms: now,
            initial_jitter_ms: j,
        });
        let dl = core.election_deadline_ms();
        (n.core, n.applied, n.alive) = (Some(core), app, true);
        self.process_actions(id, acts);
        self.schedule(HEARTBEAT_INTERVAL_MS, SimEvent::Tick(id, true));
        self.schedule(dl.saturating_sub(now), SimEvent::Tick(id, false));
    }

    fn crash_node(&mut self, id: NodeId) {
        if let Some(n) = self.nodes.get_mut(&id) {
            (
                n.alive,
                n.core,
                n.last_hot,
                n.last_view,
                n.disk.incoming_snap,
            ) = (false, None, None, None, None);
        }
    }
    fn isolate_node(&mut self, id: NodeId) {
        let all: Vec<_> = self.nodes.keys().copied().collect();
        for o in all {
            if o != id {
                self.blocked.insert((id, o));
                self.blocked.insert((o, id));
            }
        }
    }
    fn partition(&mut self, a: &[NodeId], b: &[NodeId]) {
        for &x in a {
            for &y in b {
                self.blocked.insert((x, y));
                self.blocked.insert((y, x));
            }
        }
    }
    fn heal_all(&mut self) {
        self.blocked.clear();
    }
    fn leader(&self) -> Option<NodeId> {
        self.nodes.values().find_map(|n| {
            (n.alive && n.core.as_ref().is_some_and(RaftCore::is_ready_leader)).then_some(n.id)
        })
    }

    fn propose_write(&mut self, target: NodeId, tag: String) -> u64 {
        let id = self.alloc_id();
        if self.nodes.get(&target).is_some_and(|n| n.core.is_some()) {
            self.step_node(
                target,
                CoreInput::ProposeCommands(
                    vec![(
                        id,
                        Command::Prepare {
                            object: tag,
                            now: self.now_ms,
                        },
                    )],
                    self.now_ms,
                ),
            );
        } else {
            self.proposal_outcomes.insert(id, Err("node dead".into()));
        }
        id
    }
    fn propose_cc(&mut self, target: NodeId, cc: ConfChange) -> u64 {
        let id = self.alloc_id();
        if self.nodes.get(&target).is_some_and(|n| n.core.is_some()) {
            self.step_node(target, CoreInput::ProposeConfChange(id, cc, self.now_ms));
        } else {
            self.proposal_outcomes.insert(id, Err("node dead".into()));
        }
        id
    }
    fn request_read(&mut self, target: NodeId) -> u64 {
        let id = self.alloc_id();
        self.read_floor.insert(id, self.max_acked_write);
        if self.nodes.get(&target).is_some_and(|n| n.core.is_some()) {
            self.step_node(target, CoreInput::ReadIndex(id, None));
        } else {
            self.read_outcomes.insert(id, Err("node dead".into()));
        }
        id
    }
    fn request_transfer(&mut self, leader: NodeId, target: Option<NodeId>) -> u64 {
        let id = self.alloc_id();
        if self.nodes.get(&leader).is_some_and(|n| n.core.is_some()) {
            self.step_node(leader, CoreInput::TransferLeader(id, target));
        } else {
            self.transfer_outcomes.insert(id, Err("node dead".into()));
        }
        id
    }

    fn send_net(&mut self, from: NodeId, to: NodeId, msg: NetMsg) {
        if self.blocked.contains(&(from, to)) || self.rng.chance(self.chaos.0) {
            return;
        }
        let d = self.rng.range(self.chaos.2, self.chaos.3);
        if self.rng.chance(self.chaos.1) {
            let dd = self.rng.range(self.chaos.2, self.chaos.3 + 30);
            self.schedule(dd, SimEvent::Net(from, to, msg.clone()));
        }
        self.schedule(d, SimEvent::Net(from, to, msg));
    }

    fn process_actions(&mut self, nid: NodeId, actions: Vec<RaftAction>) {
        for act in actions {
            match act {
                RaftAction::Wal(task) => {
                    let sd = match &task {
                        WalTask::SnapshotChunk { req, .. } if req.done && !req.data.is_empty() => {
                            serde_json::from_slice(&req.data).ok()
                        }
                        _ => None,
                    };
                    let d = self.disk_delay();
                    self.schedule(d, SimEvent::Disk(nid, task, sd));
                }
                RaftAction::SendVote(p, _, r) => self.send_net(nid, p, NetMsg::VoteReq(r)),
                RaftAction::SendAppend(p, _, sat, mut sl, mut req, cold) => {
                    if cold {
                        req.entries = self.nodes[&nid]
                            .disk
                            .wal
                            .range((req.prev_log_index + 1)..)
                            .take(64)
                            .map(|(_, e)| Arc::clone(e))
                            .collect();
                        sl = req.entries.last().map_or(req.prev_log_index, |e| e.index);
                    }
                    self.send_net(nid, p, NetMsg::AppendReq(sat, sl, req));
                }
                RaftAction::SendSnapshotChunk(p, _, term, sat, meta, off) => {
                    let sd = self.nodes[&nid]
                        .disk
                        .snaps
                        .get(&meta.last_included_index)
                        .cloned()
                        .unwrap_or_default();
                    self.send_net(nid, p, NetMsg::SnapReq(term, sat, meta, off, sd));
                }
                RaftAction::SendTimeoutNow(p, _, req) => {
                    self.send_net(nid, p, NetMsg::TimeoutNow(req))
                }
                RaftAction::Reply(id, rep) => match rep {
                    CoreReply::Vote(r) => {
                        if let Some(m) = self.rpc_meta.remove(&id) {
                            self.send_net(nid, m.from, NetMsg::VoteResp(m.pre, m.term, r));
                        }
                    }
                    CoreReply::Append(r) => {
                        if let Some(m) = self.rpc_meta.remove(&id) {
                            self.send_net(
                                nid,
                                m.from,
                                NetMsg::AppendResp(m.term, r.seq, m.sat, m.sl, r),
                            );
                        }
                    }
                    CoreReply::SnapshotChunk(r) => {
                        if let Some(m) = self.rpc_meta.remove(&id)
                            && let Some((meta, off, no, done)) = m.snap
                        {
                            self.send_net(
                                nid,
                                m.from,
                                NetMsg::SnapResp(m.term, m.sat, meta, off, no, done, r),
                            );
                        }
                    }
                    CoreReply::TimeoutNow(_) | CoreReply::ReadIndex(_) => {
                        self.rpc_meta.remove(&id);
                    }
                    CoreReply::ProposalErr(e) => {
                        self.proposal_outcomes.insert(id, Err(e.to_string()));
                    }
                    CoreReply::ReadBarrier(res) => match res {
                        Ok(idx) => {
                            let fl = self.read_floor.get(&id).copied().unwrap_or(0);
                            assert!(
                                idx >= fl,
                                "DST READ LINEARIZABILITY (seed={}): {idx} < {fl}",
                                self.seed
                            );
                            self.total_reads += 1;
                            self.read_outcomes.insert(id, Ok(idx));
                        }
                        Err(e) => {
                            self.read_outcomes.insert(id, Err(e.to_string()));
                        }
                    },
                    CoreReply::Transfer(res) => match res {
                        Ok(nl) => {
                            self.total_transfers += 1;
                            self.transfer_outcomes.insert(id, Ok(nl));
                        }
                        Err(e) => {
                            self.transfer_outcomes.insert(id, Err(e.to_string()));
                        }
                    },
                },
                RaftAction::ApplyCommitted(from, to, _, pids) => {
                    let d = self.disk_delay();
                    self.schedule(d, SimEvent::Apply(nid, from, to, pids));
                }
                RaftAction::TriggerSnapshot(retain) => {
                    let (meta, fw) = {
                        let n = self.nodes.get_mut(&nid).unwrap();
                        let c = n.core.as_ref().unwrap();
                        let (idx, term) = (
                            c.last_applied,
                            n.disk.term_at(c.last_applied).unwrap_or(c.current_term),
                        );
                        n.disk.snaps.insert(idx, n.applied.clone());
                        let meta = snap_meta(idx, term, c.committed_membership().clone());
                        n.disk.snapshot = Some(meta.clone());
                        let keep = idx.saturating_sub(retain);
                        if keep > 0 {
                            n.disk.wal.retain(|&i, _| i >= keep);
                        }
                        (meta, n.disk.wal.first_key_value().map(|(&i, _)| i))
                    };
                    self.step_node(nid, CoreInput::SnapshotCreated(Ok((meta, fw))));
                }
                RaftAction::SyncHotState(h) => {
                    if let Some(n) = self.nodes.get_mut(&nid) {
                        n.last_hot = Some(h);
                    }
                }
                RaftAction::PublishView(v) => {
                    if let Some(n) = self.nodes.get_mut(&nid) {
                        (n.last_hot, n.last_view) = (Some(v.hot), Some(v));
                    }
                }
            }
        }
    }

    fn run(&mut self, delta_ms: u64) {
        let end = self.now_ms + delta_ms;
        while let Some(Reverse(top)) = self.queue.peek() {
            if top.0 > end {
                break;
            }
            let Reverse(Sched(at, _, ev)) = self.queue.pop().unwrap();
            self.now_ms = at;
            self.handle_event(ev);
            self.check_invariants();
        }
        if self.now_ms < end {
            self.now_ms = end;
            self.check_invariants();
        }
    }

    fn handle_event(&mut self, ev: SimEvent) {
        let now = self.now_ms;
        match ev {
            SimEvent::Tick(id, true) => {
                if self.nodes.get(&id).is_some_and(|n| n.alive) {
                    self.step_node(id, CoreInput::HeartbeatTick);
                    self.schedule(HEARTBEAT_INTERVAL_MS, SimEvent::Tick(id, true));
                }
            }
            SimEvent::Tick(id, false) => {
                if self.nodes.get(&id).is_some_and(|n| n.alive) {
                    let c = self.nodes[&id].core.as_ref().unwrap();
                    if c.should_watch_election() && now >= c.election_deadline_ms() {
                        self.step_node(id, CoreInput::ElectionTimeout);
                    }
                    let dl = self.nodes[&id]
                        .core
                        .as_ref()
                        .unwrap()
                        .election_deadline_ms();
                    self.schedule(dl.saturating_sub(now).max(50), SimEvent::Tick(id, false));
                }
            }
            SimEvent::Disk(id, task, snap_data) => {
                if self.nodes.get(&id).is_some_and(|n| n.alive) {
                    let input = match task {
                        WalTask::LeaderAppend(term, es) => {
                            let d = &mut self.nodes.get_mut(&id).unwrap().disk;
                            if d.fail_next_wal {
                                d.fail_next_wal = false;
                                CoreInput::LocalWalError(term, anyhow!("WAL fault"))
                            } else {
                                if es.first().is_some_and(|e| e.index == d.last_index() + 1) {
                                    let _ = d.append_entries(&es);
                                }
                                CoreInput::LocalWalFlushed(term, d.last_index(), now)
                            }
                        }
                        WalTask::HardState(tok, st, _, check) => {
                            let d = &mut self.nodes.get_mut(&id).unwrap().disk;
                            let res = if d.fail_next_hs {
                                d.fail_next_hs = false;
                                Err(anyhow!("HS fault"))
                            } else {
                                let (li, lt) = (d.last_index(), d.last_term());
                                if let Some((ct, ci)) = check
                                    && (ct, ci) < (lt, li)
                                {
                                    if st.current_term > d.hard_state.current_term {
                                        d.hard_state = HardState {
                                            current_term: st.current_term,
                                            voted_for: None,
                                        };
                                    }
                                    Ok((li, lt, false))
                                } else {
                                    d.hard_state = st;
                                    Ok((li, lt, true))
                                }
                            };
                            CoreInput::HardStateSaved(tok, res)
                        }
                        WalTask::FollowerAppend {
                            req_id,
                            adopt_cid,
                            hard_state,
                            committed,
                            last_new_index,
                            req,
                        } => {
                            let (term, seq, lc) = (req.term, req.seq, req.leader_commit);
                            let d = &mut self.nodes.get_mut(&id).unwrap().disk;
                            let out = if d.fail_next_wal {
                                d.fail_next_wal = false;
                                Err(anyhow!("follower WAL fault"))
                            } else {
                                (|| {
                                    if let Some(cid) = &adopt_cid {
                                        d.adopt_cid(cid)?;
                                    }
                                    if let Some((hs, _)) = hard_state {
                                        d.hard_state = hs;
                                    }
                                    apply_follower_append_to_log(
                                        d,
                                        req,
                                        committed,
                                        last_new_index,
                                        adopt_cid,
                                    )
                                })()
                            };
                            CoreInput::FollowerAppendDone(
                                req_id,
                                term,
                                seq,
                                lc,
                                last_new_index,
                                out,
                            )
                        }
                        WalTask::SnapshotChunk {
                            req_id,
                            adopt_cid,
                            hard_state,
                            req,
                        } => {
                            let sd = snap_data.unwrap_or_default();
                            let res = (|| -> anyhow::Result<(bool, u64, bool)> {
                                let d = &mut self.nodes.get_mut(&id).unwrap().disk;
                                if let Some(cid) = &adopt_cid {
                                    d.adopt_cid(cid)?;
                                }
                                if let Some((hs, _)) = hard_state {
                                    d.hard_state = hs;
                                }
                                if req.offset == 0 {
                                    d.incoming_snap = Some((req.meta.clone(), 0));
                                }
                                Ok(match &mut d.incoming_snap {
                                    Some((inc, w)) if *inc == req.meta => {
                                        if *w != req.offset {
                                            (false, *w, false)
                                        } else {
                                            *w = (*w + 128).min(req.meta.size);
                                            if req.done {
                                                d.incoming_snap = None;
                                                d.snapshot = Some(req.meta.clone());
                                                d.wal.clear();
                                                d.snaps.insert(
                                                    req.meta.last_included_index,
                                                    sd.clone(),
                                                );
                                                (true, req.meta.size, true)
                                            } else {
                                                (true, *w, false)
                                            }
                                        }
                                    }
                                    _ => (false, 0, false),
                                })
                            })();
                            let (ok, no, inst) = res.unwrap_or((false, 0, false));
                            if inst {
                                self.nodes.get_mut(&id).unwrap().applied = sd;
                                CoreInput::SnapshotInstalled(
                                    req_id, req.term, adopt_cid, req.meta, now, no,
                                )
                            } else {
                                let resp = SnapshotChunkResponse {
                                    term: self.nodes[&id].core.as_ref().unwrap().current_term,
                                    accepted: ok,
                                    next_offset: no,
                                    already_installed: false,
                                };
                                CoreInput::SnapshotChunkProcessed(
                                    req_id,
                                    ok.then_some(adopt_cid).flatten(),
                                    req.done,
                                    resp,
                                )
                            }
                        }
                    };
                    self.step_node(id, input);
                }
            }
            SimEvent::Apply(id, from, to, pids) => {
                if self.nodes.get(&id).is_some_and(|n| n.alive) {
                    let mut newly = 0u64;
                    {
                        let n = self.nodes.get_mut(&id).unwrap();
                        for idx in from..=to {
                            if let Some(e) = n.disk.wal.get(&idx) {
                                let fp = entry_fp(e);
                                if let Some(exp) = self.committed.get(&idx) {
                                    assert_eq!(
                                        exp, &fp,
                                        "DST SM SAFETY seed={} n={id} idx={idx}",
                                        self.seed
                                    );
                                } else {
                                    self.committed.insert(idx, fp.clone());
                                }
                                n.applied.insert(idx, fp);
                                newly = idx;
                            }
                        }
                    }
                    for (idx, pid) in pids {
                        self.max_acked_write = self.max_acked_write.max(idx);
                        self.total_writes += 1;
                        self.proposal_outcomes.insert(pid, Ok(idx));
                    }
                    if newly > 0 {
                        self.step_node(id, CoreInput::Applied(newly, now));
                    }
                }
            }
            SimEvent::Net(from, to, msg) => {
                if self.nodes.get(&to).is_some_and(|n| n.alive) {
                    let input = match msg {
                        NetMsg::VoteReq(req) => {
                            let id = self.alloc_id();
                            self.rpc_meta.insert(
                                id,
                                RpcMeta {
                                    from,
                                    sat: now,
                                    sl: 0,
                                    pre: req.pre_vote,
                                    term: req.term,
                                    snap: None,
                                },
                            );
                            CoreInput::VoteReq(id, req)
                        }
                        NetMsg::VoteResp(pre, term, r) => {
                            CoreInput::VoteResp(pre, term, from, Ok(r))
                        }
                        NetMsg::AppendReq(sat, sl, req) => {
                            let id = self.alloc_id();
                            self.rpc_meta.insert(
                                id,
                                RpcMeta {
                                    from,
                                    sat,
                                    sl,
                                    pre: false,
                                    term: req.term,
                                    snap: None,
                                },
                            );
                            CoreInput::AppendReq(id, req)
                        }
                        NetMsg::AppendResp(term, seq, sat, sl, r) => {
                            CoreInput::AppendResp(term, from, seq, sat, sl, Ok(r))
                        }
                        NetMsg::SnapReq(term, sat, meta, off, sd) => {
                            let no = (off + 128).min(meta.size);
                            let done = no >= meta.size;
                            let data = if done {
                                serde_json::to_vec(&sd).unwrap_or_default()
                            } else {
                                vec![0; 16]
                            };
                            let s = &self.nodes[&from];
                            let (cid, lurl) = (
                                Arc::from(s.disk.cluster_id.as_deref().unwrap_or("")),
                                Arc::from(s.url.as_str()),
                            );
                            let id = self.alloc_id();
                            self.rpc_meta.insert(
                                id,
                                RpcMeta {
                                    from,
                                    sat,
                                    sl: 0,
                                    pre: false,
                                    term,
                                    snap: Some((meta.clone(), off, no, done)),
                                },
                            );
                            CoreInput::SnapshotChunkReq(
                                id,
                                SnapshotChunkRequest {
                                    cluster_id: cid,
                                    term,
                                    leader_id: from,
                                    leader_url: lurl,
                                    meta,
                                    offset: off,
                                    data,
                                    done,
                                },
                            )
                        }
                        NetMsg::SnapResp(term, sat, meta, off, no, done, r) => {
                            CoreInput::SnapshotResp(term, from, sat, meta, off, no, done, Ok(r))
                        }
                        NetMsg::TimeoutNow(req) => {
                            let id = self.alloc_id();
                            CoreInput::TimeoutNowReq(id, req)
                        }
                    };
                    self.step_node(to, input);
                }
            }
        }
    }

    fn check_invariants(&mut self) {
        let mut leases = Vec::new();
        let live: Vec<NodeId> = self
            .nodes
            .values()
            .filter(|n| n.alive)
            .map(|n| n.id)
            .collect();
        for &id in &live {
            let n = &self.nodes[&id];
            let c = n.core.as_ref().unwrap();
            if c.role == NodeRole::Leader {
                if let Some(&p) = self.leaders_by_term.get(&c.current_term) {
                    assert_eq!(p, id, "DST ELECTION SAFETY seed={}", self.seed);
                } else {
                    self.leaders_by_term.insert(c.current_term, id);
                }
                for (&idx, (et, _)) in &self.committed {
                    if idx > c.mem_log.snapshot_index() {
                        assert_eq!(
                            c.mem_log.term_at(idx),
                            Some(*et),
                            "DST LEADER COMPLETENESS seed={}",
                            self.seed
                        );
                    }
                }
            }
            if let Some(h) = n.last_hot
                && h.role == NodeRole::Leader
                && h.ready_to_serve
                && h.lease_until_ms.is_some_and(|u| self.now_ms < u)
            {
                leases.push((id, h.term, h.lease_until_ms));
                assert!(
                    c.last_applied >= self.max_acked_write,
                    "DST LEASE LINEARIZABILITY seed={}",
                    self.seed
                );
            }
        }
        assert!(
            leases.len() <= 1,
            "DST LEADER LEASE SAFETY seed={} t={}: {leases:?}",
            self.seed,
            self.now_ms
        );
        for i in 0..live.len() {
            for j in (i + 1)..live.len() {
                let (a, b) = (&self.nodes[&live[i]], &self.nodes[&live[j]]);
                if let Some(hi) = a.disk.wal.iter().rev().find_map(|(&idx, ea)| {
                    b.disk
                        .wal
                        .get(&idx)
                        .filter(|eb| ea.term == eb.term)
                        .map(|_| idx)
                }) {
                    for idx in (a.disk.snapshot_index().max(b.disk.snapshot_index()) + 1)..=hi {
                        if let (Some(ea), Some(eb)) = (a.disk.wal.get(&idx), b.disk.wal.get(&idx)) {
                            assert_eq!(
                                entry_fp(ea),
                                entry_fp(eb),
                                "DST LOG MATCHING seed={}",
                                self.seed
                            );
                        }
                    }
                }
            }
        }
    }
}

fn snap_meta(idx: u64, term: u64, membership: Membership) -> SnapshotMeta {
    SnapshotMeta {
        last_included_index: idx,
        last_included_term: term,
        size: 256,
        sha256: [idx as u8; 32],
        membership,
    }
}
fn ok_app(seq: u64, m: u64) -> Result<AppendResponse, anyhow::Error> {
    Ok(AppendResponse {
        term: 2,
        seq,
        success: true,
        match_index: m,
        ..AppendResponse::default()
    })
}
fn ok_vote(term: u64) -> Result<VoteResponse, anyhow::Error> {
    Ok(VoteResponse {
        term,
        vote_granted: true,
    })
}
fn unit_voters(n: u64) -> BTreeMap<NodeId, String> {
    (1..=n).map(|i| (i, format!("http://n{i}:8080"))).collect()
}
fn prep(tag: &str, now: u64) -> Command {
    Command::Prepare {
        object: tag.into(),
        now,
    }
}

fn make_unit(
    id: NodeId,
    voters: BTreeMap<NodeId, String>,
    term: u64,
) -> (RaftCore, Vec<RaftAction>) {
    RaftCore::new(CoreInit {
        self_id: id,
        self_url: voters
            .get(&id)
            .cloned()
            .unwrap_or_else(|| format!("http://n{id}:8080")),
        cluster_id: (!voters.is_empty()).then(|| "prop-cid".to_owned()),
        base_membership: Membership::from_voters(voters),
        hard_state: HardState {
            current_term: term,
            voted_for: None,
        },
        mem_log: MemLog::new(None, TermRuns::default(), VecDeque::new(), Vec::new()),
        local_flushed_index: 0,
        initial_commit: 0,
        initial_applied: 0,
        initial_clock_ms: 1000,
        snapshot_logs: 100_000,
        now_ms: 1000,
        initial_jitter_ms: 0,
    })
}

fn elect_1(c: &mut RaftCore, a: &mut Vec<RaftAction>, peers: &[NodeId]) {
    c.step(a, 2000, 0, CoreInput::ElectionTimeout);
    for &p in peers {
        c.step(a, 2005, 0, CoreInput::VoteResp(true, 2, p, ok_vote(1)));
    }
    c.step(a, 2006, 0, CoreInput::HardStateSaved(1, Ok((0, 0, true))));
    for &p in peers {
        c.step(a, 2010, 0, CoreInput::VoteResp(false, 2, p, ok_vote(2)));
    }
    c.step(a, 2011, 0, CoreInput::LocalWalFlushed(2, 1, 2011));
    for (i, &p) in peers.iter().enumerate() {
        let s = (i + 1) as u64;
        c.step(
            a,
            2012,
            0,
            CoreInput::AppendResp(2, p, s, 2010, 1, ok_app(s, 1)),
        );
    }
    c.step(a, 2012, 0, CoreInput::Applied(1, 2012));
    assert!(c.is_ready_leader());
}

// ============================================================================
// Core DST Chaos Suites (167 seeded runs) + Bug-to-Property Suites (B1..B13)
// ============================================================================

#[test]
fn dst_random_chaos_3node_and_5node() {
    for (sz, seeds) in [(3usize, 1u64..=40), (5usize, 101u64..=125)] {
        for seed in seeds {
            let mut sim = SimCluster::new(seed, sz, 128, Chaos(8, 4, 1, 55, 1, 15));
            let mut wseq = 0u64;
            for r in 0..30 {
                sim.run(300);
                match r % 6 {
                    1 => {
                        if let Some(l) = sim.leader() {
                            sim.isolate_node(l);
                        }
                    }
                    2 | 5 => sim.heal_all(),
                    3 => {
                        let v = (seed % sz as u64) + 1;
                        sim.crash_node(v);
                        sim.run(120);
                        sim.start_node(v);
                    }
                    4 => {
                        if sz >= 5 {
                            sim.partition(&[1, 2], &[3, 4, 5]);
                        } else {
                            sim.partition(&[1], &[2, 3]);
                        }
                    }
                    _ => {}
                }
                if let Some(l) = sim.leader() {
                    for _ in 0..4 {
                        wseq += 1;
                        sim.propose_write(l, format!("s{seed}-w{wseq}"));
                    }
                    sim.request_read(l);
                }
            }
            sim.heal_all();
            for id in 1..=(sz as u64) {
                if !sim.nodes[&id].alive {
                    sim.start_node(id);
                }
            }
            sim.run(4_000);
            let l = sim
                .leader()
                .unwrap_or_else(|| panic!("no leader seed={seed}"));
            let (fw, fr) = (
                sim.propose_write(l, format!("final-{seed}")),
                sim.request_read(l),
            );
            sim.run(2_000);
            assert!(
                matches!(sim.proposal_outcomes.get(&fw), Some(Ok(_)))
                    && matches!(sim.read_outcomes.get(&fr), Some(Ok(_)))
            );
            assert!(sim.total_writes > 0 && sim.total_reads > 0);
        }
    }
}

#[test]
fn dst_dynamic_membership_scale_1_to_3_and_remove_leader() {
    let mut sim = SimCluster::new(901, 1, 128, Chaos(3, 2, 2, 15, 1, 4));
    sim.run(200);
    assert_eq!(sim.leader(), Some(1));
    for i in 0..140u64 {
        sim.propose_write(1, format!("pre-{i}"));
        sim.run(10);
    }
    sim.run(500);
    assert!(sim.nodes[&1].disk.snapshot_index() >= 128);
    for nid in [2u64, 3u64] {
        let url = sim.add_joining_node(nid);
        let a = sim.propose_cc(1, ConfChange::AddLearner { node_id: nid, url });
        sim.run(2_000);
        assert!(matches!(sim.proposal_outcomes.get(&a), Some(Ok(_))));
        let p = sim.propose_cc(1, ConfChange::PromoteVoter { node_id: nid });
        sim.run(1_000);
        assert!(matches!(sim.proposal_outcomes.get(&p), Some(Ok(_))));
    }
    assert_eq!(
        sim.nodes[&1]
            .core
            .as_ref()
            .unwrap()
            .committed_membership()
            .voters
            .len(),
        3
    );
    let rm = sim.propose_cc(1, ConfChange::RemoveNode { node_id: 1 });
    sim.run(3_000);
    assert!(matches!(sim.proposal_outcomes.get(&rm), Some(Ok(_))));
    assert_eq!(
        sim.nodes[&1].core.as_ref().unwrap().role,
        NodeRole::Follower
    );
    let nl = sim.leader().expect("leader in {2,3}");
    assert!(nl == 2 || nl == 3);
    let post = sim.propose_write(nl, "post".into());
    sim.run(1_000);
    assert!(matches!(sim.proposal_outcomes.get(&post), Some(Ok(_))));
}

#[test]
fn dst_figure8_commit_safety() {
    for seed in 2000u64..2050 {
        let mut sim = SimCluster::new(seed, 5, 256, Chaos(10, 5, 1, 40, 1, 10));
        sim.run(2_500);
        let mut seq = 0u64;
        for step in 0..12 {
            if let Some(l) = sim.leader() {
                seq += 1;
                sim.propose_write(l, format!("fig8-{seed}-{seq}"));
                let p = if l == 1 { 2 } else { 1 };
                let others: Vec<_> = (1..=5).filter(|&n| n != l && n != p).collect();
                sim.partition(&[l, p], &others);
                sim.run(80);
                sim.crash_node(l);
                sim.heal_all();
                sim.run(1_800);
                sim.start_node(l);
                if step % 2 == 0 {
                    sim.run(500);
                }
            } else {
                sim.heal_all();
                sim.run(1_200);
            }
        }
        sim.heal_all();
        for id in 1..=5 {
            if !sim.nodes[&id].alive {
                sim.start_node(id);
            }
        }
        sim.run(4_000);
        let l = sim.leader().unwrap_or_else(|| panic!("fig8 seed={seed}"));
        let chk = sim.propose_write(l, format!("fig8-final-{seed}"));
        sim.run(1_500);
        assert!(matches!(sim.proposal_outcomes.get(&chk), Some(Ok(_))));
    }
}

#[test]
fn prop_b1_fast_restart_lease_safety() {
    for seed in 500u64..535 {
        let mut sim = SimCluster::new(seed, 3, 256, CLEAN);
        sim.run(3_000);
        let l = sim.leader().expect("leader");
        let fs: Vec<_> = (1..=3).filter(|&i| i != l).collect();
        let p = sim.propose_write(l, "pre".into());
        sim.run(200);
        assert!(matches!(sim.proposal_outcomes.get(&p), Some(Ok(_))));
        sim.isolate_node(l);
        for &f in &fs {
            sim.crash_node(f);
        }
        sim.run(1 + (seed * 37) % 520);
        for &f in &fs {
            sim.start_node(f);
        }
        sim.run(3_000);
        assert_ne!(sim.leader().expect("new leader"), l);
    }
}

#[test]
fn prop_b2_io_fault_unconditional_stepdown() {
    for seed in 700u64..725 {
        let mut sim = SimCluster::new(seed, if seed % 2 == 0 { 3 } else { 5 }, 256, CLEAN);
        sim.run(3_000);
        let l = sim.leader().expect("leader");
        let d = &mut sim.nodes.get_mut(&l).unwrap().disk;
        (d.fail_next_wal, d.fail_next_hs) = (true, true);
        let pid = sim.propose_write(l, "fault".into());
        sim.run(100);
        assert!(matches!(sim.proposal_outcomes.get(&pid), Some(Err(_))));
        let c = sim.nodes[&l].core.as_ref().unwrap();
        assert!(c.role == NodeRole::Follower && c.quorum_lease_until_ms(sim.now_ms).is_none());
        sim.run(3_000);
        let nl = sim.leader().expect("failover");
        let ok = sim.propose_write(nl, "post".into());
        sim.run(500);
        assert!(matches!(sim.proposal_outcomes.get(&ok), Some(Ok(_))));
    }
}

#[test]
fn prop_b3_fifo_wal_vs_vote_log_freshness() {
    let mut rng = SimRng::new(0xB303);
    for _ in 0..80 {
        let (mut c, mut a) = make_unit(1, unit_voters(3), 1);
        elect_1(&mut c, &mut a, &[2]);
        let extra = rng.range(1, 5);
        c.step(
            &mut a,
            3000,
            0,
            CoreInput::VoteReq(
                99,
                VoteRequest {
                    cluster_id: Arc::from("prop-cid"),
                    term: 3,
                    candidate_id: 2,
                    last_log_index: 1,
                    last_log_term: 2,
                    pre_vote: false,
                    force_transfer: true,
                },
            ),
        );
        let tok = a
            .iter()
            .find_map(|x| match x {
                RaftAction::Wal(WalTask::HardState(t, _, _, Some((2, 1)))) => Some(*t),
                _ => None,
            })
            .unwrap();
        c.step(
            &mut a,
            3001,
            0,
            CoreInput::HardStateSaved(tok, Ok((1 + extra, 2, false))),
        );
        assert!(
            a.iter()
                .any(|x| matches!(x, RaftAction::Reply(99, CoreReply::Vote(r)) if !r.vote_granted))
                && c.voted_for.is_none()
        );
    }
}

#[test]
fn prop_b4_timeout_now_delay_and_expiry_isolation() {
    for seed in 1200u64..1225 {
        let mut sim = SimCluster::new(seed, 3, 256, Chaos(8, 6, 2, 35, 1, 6));
        sim.run(3_000);
        let l = sim.leader().expect("leader");
        let tgt = if l == 1 { 2 } else { 1 };
        sim.propose_write(l, format!("pre-{seed}"));
        let xfer = sim.request_transfer(l, Some(tgt));
        if seed % 2 == 0 {
            sim.isolate_node(tgt);
            sim.run(3_200);
            sim.heal_all();
        }
        sim.run(3_500);
        let nl = sim.leader().expect("leader");
        if matches!(sim.transfer_outcomes.get(&xfer), Some(Ok(t)) if *t == tgt) {
            assert_eq!(nl, tgt);
        }
        let after = sim.propose_write(nl, format!("post-{seed}"));
        sim.run(1_000);
        assert!(matches!(sim.proposal_outcomes.get(&after), Some(Ok(_))));
    }
}

#[test]
fn prop_b5_init_single_node_concurrent_proposal_no_truncation() {
    for n in 1u64..=40 {
        let (mut c, mut a) = make_unit(1, unit_voters(1), 0);
        let tok = a
            .iter()
            .find_map(|x| match x {
                RaftAction::Wal(WalTask::HardState(t, _, _, _)) => Some(*t),
                _ => None,
            })
            .unwrap();
        let props: Vec<_> = (1..=n).map(|i| (i, prep(&format!("o-{i}"), 100))).collect();
        c.step(&mut a, 100, 0, CoreInput::ProposeCommands(props, 100));
        c.step(
            &mut a,
            101,
            0,
            CoreInput::HardStateSaved(tok, Ok((0, 0, true))),
        );
        assert_eq!(c.mem_log.last_index(), n);
        c.step(&mut a, 102, 0, CoreInput::LocalWalFlushed(1, n, 102));
        assert!(
            a.iter()
                .any(|x| matches!(x, RaftAction::ApplyCommitted(_, to, _, _) if *to == n))
        );
    }
}

#[test]
fn prop_b6_stale_inflight_recovery_under_heavy_loss() {
    for seed in 1600u64..1620 {
        let mut sim = SimCluster::new(seed, 3, 128, Chaos(25, 5, 2, 30, 1, 5));
        sim.run(5_000);
        let mut ok = false;
        for att in 0..5 {
            let Some(l) = sim.leader() else {
                sim.run(2_000);
                continue;
            };
            let w = sim.propose_write(l, format!("heavy-{seed}-{att}"));
            sim.run(3_000);
            match sim.proposal_outcomes.get(&w) {
                Some(Ok(_)) => {
                    ok = true;
                    break;
                }
                Some(Err(e)) if e.contains("not leader") || e.contains("no active leader") => {
                    continue;
                }
                other => panic!("stalled seed={seed} att={att}: {other:?}"),
            }
        }
        assert!(ok, "failed commit under 25% loss seed={seed}");
    }
}

#[test]
fn prop_b7_single_voter_guard_during_uncommitted_remove() {
    for t in 1u64..=60 {
        let (mut c, mut a) = make_unit(1, unit_voters(2), 1);
        elect_1(&mut c, &mut a, &[2]);
        assert!(!c.is_single_voter());
        c.step(
            &mut a,
            2020,
            0,
            CoreInput::ProposeConfChange(100 + t, ConfChange::RemoveNode { node_id: 2 }, 2020),
        );
        assert!(
            !c.is_single_voter()
                && c.quorum_lease_until_ms(2020)
                    .is_none_or(|u| u <= 2020 + 600)
        );
        c.step(&mut a, 2020, 0, CoreInput::ReadIndex(200 + t, None));
        assert!(
            !a.iter()
                .any(|x| matches!(x, RaftAction::Reply(_, CoreReply::ReadBarrier(Ok(_)))))
        );
        c.step(&mut a, 2025, 0, CoreInput::LocalWalFlushed(2, 2, 2025));
        assert!(c.is_single_voter());
    }
}

#[test]
fn prop_b8_conf_change_batch_isolation_and_self_removal() {
    let mut rng = SimRng::new(0xB808);
    for _ in 0..80 {
        let (mut c, mut a) = make_unit(1, unit_voters(3), 1);
        elect_1(&mut c, &mut a, &[2]);
        c.step(
            &mut a,
            2020,
            0,
            CoreInput::ProposeCommands(vec![(1, prep("a", 2020))], 2020),
        );
        let (pre, post, mut pid) = (rng.range(0, 4), rng.range(1, 4), 10u64);
        for _ in 0..pre {
            pid += 1;
            c.step(
                &mut a,
                2020,
                0,
                CoreInput::ProposeCommands(vec![(pid, prep("pre", 2020))], 2020),
            );
        }
        pid += 1;
        let cc = if rng.chance(50) {
            ConfChange::RemoveNode { node_id: 1 }
        } else {
            ConfChange::AddLearner {
                node_id: 4,
                url: "http://n4:8080".into(),
            }
        };
        c.step(&mut a, 2020, 0, CoreInput::ProposeConfChange(pid, cc, 2020));
        for _ in 0..post {
            pid += 1;
            c.step(
                &mut a,
                2020,
                0,
                CoreInput::ProposeCommands(vec![(pid, prep("post", 2020))], 2020),
            );
        }
        let mut idx = 2u64;
        for _ in 0..4 {
            c.step(&mut a, 2025, 0, CoreInput::LocalWalFlushed(2, idx, 2025));
            for x in &a {
                if let RaftAction::Wal(WalTask::LeaderAppend(_, es)) = x {
                    if es
                        .iter()
                        .any(|e| matches!(e.payload, EntryPayload::ConfChange(_)))
                    {
                        assert_eq!(es.len(), 1);
                    }
                    idx = es.last().unwrap().index;
                }
            }
        }
    }
}

#[test]
fn manual_snapshot_includes_a_commit_awaiting_its_applied_event() {
    let (mut core, mut actions) = make_unit(1, unit_voters(1), 1);
    core.step(
        &mut actions,
        1001,
        0,
        CoreInput::ProposeConfChange(
            7,
            ConfChange::AddLearner {
                node_id: 2,
                url: "http://n2:8080".into(),
            },
            1001,
        ),
    );
    core.step(&mut actions, 1001, 0, CoreInput::ManualSnapshot);
    assert!(actions.is_empty());

    core.step(
        &mut actions,
        1002,
        0,
        CoreInput::LocalWalFlushed(1, 1, 1002),
    );
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, RaftAction::ApplyCommitted(1, 1, _, _)))
    );
    core.step(&mut actions, 1002, 0, CoreInput::ManualSnapshot);
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, RaftAction::TriggerSnapshot(_)))
    );
}

#[test]
fn prop_b9_memlog_local_snapshot_preserves_unflushed_tail() {
    let mut rng = SimRng::new(0xB909);
    for _ in 0..150 {
        let mut log = MemLog::new(None, TermRuns::default(), VecDeque::new(), Vec::new());
        let (si, extra, mut t) = (rng.range(1, 50), rng.range(1, 30), 1u64);
        let all: Vec<_> = (1..=(si + extra))
            .map(|i| {
                if rng.chance(15) {
                    t += 1;
                }
                Arc::new(LogEntry {
                    index: i,
                    term: t,
                    payload: EntryPayload::Noop,
                })
            })
            .collect();
        log.append(&all);
        let st = all[(si - 1) as usize].term;
        log.update_local_snapshot(snap_meta(si, st, Membership::default()), None);
        assert_eq!((log.last_index(), log.term_at(si)), (si + extra, Some(st)));
        for e in &all[si as usize..] {
            assert_eq!(log.term_at(e.index), Some(e.term));
        }
        assert_eq!(
            log.read_cached(si + 1, extra as usize).unwrap().len(),
            extra as usize
        );
    }
}

#[test]
fn prop_b10_snapshot_install_gates_concurrent_append() {
    let voters = unit_voters(3);
    for si in 10u64..90 {
        let (mut f, mut a) = make_unit(2, voters.clone(), 1);
        let meta = snap_meta(si, 2, Membership::from_voters(voters.clone()));
        f.step(
            &mut a,
            2000,
            0,
            CoreInput::SnapshotChunkReq(
                1,
                SnapshotChunkRequest {
                    cluster_id: Arc::from("prop-cid"),
                    term: 2,
                    leader_id: 1,
                    leader_url: Arc::from("http://n1:8080"),
                    meta: meta.clone(),
                    offset: 0,
                    data: vec![0; 256],
                    done: true,
                },
            ),
        );
        assert!(
            a.iter()
                .any(|x| matches!(x, RaftAction::Wal(WalTask::SnapshotChunk { .. })))
        );
        let mk = |seq| AppendRequest {
            cluster_id: Arc::from("prop-cid"),
            term: 2,
            leader_id: 1,
            leader_url: Arc::from("http://n1:8080"),
            seq,
            prev_log_index: si,
            prev_log_term: 2,
            leader_commit: si + 1,
            entries: vec![Arc::new(LogEntry {
                index: si + 1,
                term: 2,
                payload: EntryPayload::Noop,
            })],
        };
        f.step(&mut a, 2005, 0, CoreInput::AppendReq(2, mk(7)));
        assert!(
            !a.iter()
                .any(|x| matches!(x, RaftAction::Wal(WalTask::FollowerAppend { .. })))
        );
        assert!(a.iter().any(|x| matches!(x, RaftAction::Reply(2, CoreReply::Append(r)) if !r.success && r.conflict_index == 0)));
        f.step(
            &mut a,
            2010,
            0,
            CoreInput::SnapshotInstalled(1, 2, None, meta, 2010, 256),
        );
        f.step(&mut a, 2015, 0, CoreInput::AppendReq(3, mk(8)));
        assert!(
            a.iter()
                .any(|x| matches!(x, RaftAction::Wal(WalTask::FollowerAppend { .. })))
        );
    }
}

#[test]
fn prop_b11_out_of_order_append_and_stale_snapshot_resp_isolation() {
    let mut rng = SimRng::new(0xB110);
    for _ in 0..120 {
        let (mut c, mut a) = make_unit(1, unit_voters(3), 1);
        elect_1(&mut c, &mut a, &[2]);
        let es: Vec<_> = (1..=5u64)
            .map(|i| (i, prep(&format!("x-{i}"), 2020)))
            .collect();
        c.step(&mut a, 2020, 0, CoreInput::ProposeCommands(es, 2020));
        let s1 = a
            .iter()
            .find_map(|x| match x {
                RaftAction::SendAppend(2, _, _, _, r, _) => Some(r.seq),
                _ => None,
            })
            .unwrap();
        c.step(&mut a, 2021, 0, CoreInput::LocalWalFlushed(2, 6, 2021));
        c.step(
            &mut a,
            2022,
            0,
            CoreInput::AppendResp(2, 2, s1, 2020, 6, ok_app(s1, 6)),
        );
        c.step(
            &mut a,
            2023,
            0,
            CoreInput::ProposeCommands(vec![(99, prep("y", 2023))], 2023),
        );
        let s2 = a
            .iter()
            .find_map(|x| match x {
                RaftAction::SendAppend(2, _, _, _, r, _) => Some(r.seq),
                _ => None,
            })
            .unwrap();
        c.step(
            &mut a,
            2024,
            0,
            CoreInput::AppendResp(2, 2, s1, 2020, 6, Err(anyhow!("stale"))),
        );
        assert!(c.is_peer_pipelining(2));
        let low = rng.range(1, 5);
        c.step(
            &mut a,
            2025,
            0,
            CoreInput::AppendResp(
                2,
                2,
                s2,
                2023,
                7,
                Ok(AppendResponse {
                    term: 2,
                    seq: s2,
                    conflict_index: low,
                    ..Default::default()
                }),
            ),
        );
        assert!(c.peer_next_index(2).unwrap() >= 7);
        c.step(
            &mut a,
            2026,
            0,
            CoreInput::AppendResp(2, 2, s2 + 100, 2025, 7, ok_app(s2 + 100, 7)),
        );
        let sr = SnapshotChunkResponse {
            term: 2,
            accepted: true,
            next_offset: 128,
            already_installed: false,
        };
        c.step(
            &mut a,
            2027,
            0,
            CoreInput::SnapshotResp(
                2,
                2,
                2000,
                snap_meta(3, 1, Membership::default()),
                0,
                128,
                false,
                Ok(sr),
            ),
        );
        assert!(c.is_peer_pipelining(2));
    }
}

#[test]
fn prop_b12_rule5_and_snapshot_boundary_conflict_safety() {
    let mut rng = SimRng::new(0xB120);
    for _ in 0..150 {
        let (si, st) = (rng.range(5, 30), rng.range(2, 5));
        let mut disk = SimDisk::new(Some("cid".into()));
        disk.snapshot = Some(snap_meta(si, st, Membership::default()));
        let prev = si.saturating_sub(rng.range(1, 4));
        let mk = |bad: bool| AppendRequest {
            cluster_id: Arc::from("cid"),
            term: st,
            leader_id: 1,
            leader_url: Arc::from("http://n1"),
            seq: 1,
            prev_log_index: prev,
            prev_log_term: st,
            leader_commit: si,
            entries: ((prev + 1)..=(si + 2))
                .map(|i| {
                    Arc::new(LogEntry {
                        index: i,
                        term: if bad && i == si { st + 1 } else { st },
                        payload: EntryPayload::Noop,
                    })
                })
                .collect(),
        };
        let bad = apply_follower_append_to_log(&mut disk, mk(true), si, si + 2, None).unwrap();
        assert!(!bad.resp.success && bad.resp.conflict_index == si + 1);
        let good = apply_follower_append_to_log(&mut disk, mk(false), si, si + 2, None).unwrap();
        assert!(good.resp.success && good.appended.len() == 2 && disk.last_index() == si + 2);
    }
}

#[test]
fn prop_b13_adopt_cluster_id_atomic_on_disk_fault() {
    for seed in 1900u64..1950 {
        let mut sim = SimCluster::new(seed, 3, 256, CLEAN);
        sim.run(2_500);
        let l = sim.leader().expect("leader");
        let url4 = sim.add_joining_node(4);
        sim.nodes.get_mut(&4).unwrap().disk.fail_next_adopt = true;
        let add4 = sim.propose_cc(
            l,
            ConfChange::AddLearner {
                node_id: 4,
                url: url4,
            },
        );
        sim.run(40);
        let n4 = &sim.nodes[&4];
        assert_eq!(
            n4.disk.cluster_id.as_deref(),
            n4.core.as_ref().unwrap().cluster_id.as_deref()
        );
        sim.run(2_500);
        assert!(
            matches!(sim.proposal_outcomes.get(&add4), Some(Ok(_)))
                && sim.nodes[&4].disk.cluster_id.is_some()
        );
        assert_eq!(
            sim.nodes[&4].disk.cluster_id.as_deref(),
            sim.nodes[&4].core.as_ref().unwrap().cluster_id.as_deref()
        );
    }
}

/// Property B18 (CE-18, CE-19, A5): term durability on early-returned RPCs,
/// duplicate-vote failure preserves persisted `voted_for`, and single-voter ReadIndex timeout.
#[test]
fn prop_b18_term_durability_duplicate_vote_and_single_voter_read_timeout() {
    let mem3 = Membership::from_voters(
        (1..=3)
            .map(|i| (i, format!("http://127.0.0.1:990{i}")))
            .collect(),
    );
    let cid: Arc<str> = Arc::from("prop-b18");
    let mut actions = Vec::new();
    let has_hs_term = |acts: &[RaftAction], term: u64| {
        acts.iter().any(|a| {
            matches!(
                a,
                RaftAction::Wal(WalTask::HardState(_, hs, _, _)) if hs.current_term == term
            )
        })
    };

    // 1. CE-18: Higher-term SnapshotChunkReq (already committed) & non-contiguous AppendReq
    //    MUST persist bumped HardState term before replying.
    let (mut core, _) = RaftCore::new(CoreInit {
        self_id: 1,
        self_url: "http://127.0.0.1:9901".into(),
        cluster_id: Some(cid.to_string()),
        base_membership: mem3.clone(),
        hard_state: HardState {
            current_term: 2,
            voted_for: None,
        },
        local_flushed_index: 5,
        initial_commit: 5,
        initial_applied: 5,
        now_ms: 1_000,
        ..Default::default()
    });
    let stale_snap = SnapshotChunkRequest {
        cluster_id: Arc::clone(&cid),
        term: 4,
        leader_id: 2,
        leader_url: Arc::from("http://127.0.0.1:9902"),
        meta: SnapshotMeta {
            last_included_index: 3,
            last_included_term: 2,
            size: 64,
            sha256: [0; 32],
            membership: mem3.clone(),
        },
        offset: 0,
        data: vec![0; 64],
        done: true,
    };
    core.step(
        &mut actions,
        2_000,
        0,
        CoreInput::SnapshotChunkReq(1, stale_snap),
    );
    assert!(
        has_hs_term(&actions, 4),
        "CE-18: stale snapshot must persist bumped term"
    );

    let non_contig = AppendRequest {
        cluster_id: Arc::clone(&cid),
        term: 6,
        leader_id: 2,
        leader_url: Arc::from("http://127.0.0.1:9902"),
        seq: 1,
        prev_log_index: 5,
        prev_log_term: 2,
        entries: vec![Arc::new(LogEntry {
            index: 9,
            term: 6,
            payload: EntryPayload::Noop,
        })],
        leader_commit: 5,
    };
    core.step(&mut actions, 2_100, 0, CoreInput::AppendReq(2, non_contig));
    assert!(
        has_hs_term(&actions, 6),
        "CE-18: non-contiguous append must persist bumped term"
    );

    // 2. CE-19: Duplicate VoteReq for already-voted candidate must never erase voted_for on I/O error.
    let vote_req = |cand| VoteRequest {
        cluster_id: Arc::clone(&cid),
        term: 7,
        candidate_id: cand,
        last_log_index: 10,
        last_log_term: 6,
        pre_vote: false,
        force_transfer: false,
    };
    core.step(&mut actions, 5_000, 0, CoreInput::VoteReq(10, vote_req(2)));
    let tok1 = actions
        .iter()
        .find_map(|a| match a {
            RaftAction::Wal(WalTask::HardState(t, _, _, _)) => Some(*t),
            _ => None,
        })
        .expect("vote hs");
    core.step(
        &mut actions,
        5_010,
        0,
        CoreInput::HardStateSaved(tok1, Ok((5, 2, true))),
    );
    assert_eq!(core.voted_for, Some(2));
    core.step(&mut actions, 5_020, 0, CoreInput::VoteReq(11, vote_req(2)));
    let tok2 = actions
        .iter()
        .find_map(|a| match a {
            RaftAction::Wal(WalTask::HardState(t, _, _, _)) => Some(*t),
            _ => None,
        })
        .expect("dup vote hs");
    core.step(
        &mut actions,
        5_030,
        0,
        CoreInput::HardStateSaved(tok2, Err(anyhow!("transient io"))),
    );
    assert_eq!(
        core.voted_for,
        Some(2),
        "CE-19: persisted vote must not be erased"
    );
    core.step(&mut actions, 5_040, 0, CoreInput::VoteReq(12, vote_req(3)));
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Reply(12, CoreReply::Vote(r)) if !r.vote_granted
    )));

    // 3. A5: Single-voter pending ReadIndex times out cleanly on HeartbeatTick if apply stalls.
    let mem1 = Membership::from_voters(BTreeMap::from([(1, "http://127.0.0.1:9901".into())]));
    let (mut single, _) = RaftCore::new(CoreInit {
        self_id: 1,
        self_url: "http://127.0.0.1:9901".into(),
        cluster_id: Some("single".into()),
        base_membership: mem1,
        hard_state: HardState {
            current_term: 1,
            voted_for: Some(1),
        },
        local_flushed_index: 10,
        initial_commit: 5,
        initial_applied: 5,
        now_ms: 100,
        ..Default::default()
    });
    single.commit_index = 8;
    single.step(&mut actions, 200, 0, CoreInput::ReadIndex(99, None));
    assert!(actions.is_empty());
    single.step(
        &mut actions,
        200 + super::core::READ_BARRIER_TIMEOUT_MS + 1,
        0,
        CoreInput::HeartbeatTick,
    );
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, RaftAction::Reply(99, CoreReply::ReadBarrier(Err(_)))))
    );

    // 4. CE-25: Un-flushed queued proposals must be failed immediately when TransferLeader starts
    //    so they cannot strand if the transfer times out without stepping down.
    let (mut lcore, _) = make_unit(1, unit_voters(3), 1);
    elect_1(&mut lcore, &mut actions, &[2, 3]);
    lcore.step(
        &mut actions,
        2_020,
        0,
        CoreInput::ProposeCommands(vec![(501, prep("inflight", 2_020))], 2_020),
    );
    // WAL is now inflight; proposal 502 enters queued_proposals.
    lcore.step(
        &mut actions,
        2_021,
        0,
        CoreInput::ProposeCommands(vec![(502, prep("queued", 2_021))], 2_021),
    );
    lcore.step(
        &mut actions,
        2_022,
        0,
        CoreInput::TransferLeader(503, Some(2)),
    );
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, RaftAction::Reply(502, CoreReply::ProposalErr(_)))),
        "CE-25: queued proposal 502 must fail immediately on TransferLeader"
    );

    // 5. CE-28: Malformed AppendReq (u64::MAX overflow, term==0, term>req.term, empty-voter CC)
    //    and empty-voter SnapshotChunkReq must be rejected cleanly without panicking.
    let (mut fcore, _) = make_unit(2, unit_voters(3), 2);
    let cid_u: Arc<str> = Arc::from("prop-cid");
    let bad_apps = [
        AppendRequest {
            cluster_id: Arc::clone(&cid_u),
            term: 3,
            leader_id: 1,
            leader_url: Arc::from("http://n1:8080"),
            seq: 1,
            prev_log_index: u64::MAX,
            prev_log_term: 2,
            entries: vec![Arc::new(LogEntry {
                index: 0,
                term: 3,
                payload: EntryPayload::Noop,
            })],
            leader_commit: 0,
        },
        AppendRequest {
            cluster_id: Arc::clone(&cid_u),
            term: 3,
            leader_id: 1,
            leader_url: Arc::from("http://n1:8080"),
            seq: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Arc::new(LogEntry {
                index: 1,
                term: 0,
                payload: EntryPayload::Noop,
            })],
            leader_commit: 0,
        },
        AppendRequest {
            cluster_id: Arc::clone(&cid_u),
            term: 3,
            leader_id: 1,
            leader_url: Arc::from("http://n1:8080"),
            seq: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Arc::new(LogEntry {
                index: 1,
                term: 4,
                payload: EntryPayload::Noop,
            })],
            leader_commit: 0,
        },
        AppendRequest {
            cluster_id: Arc::clone(&cid_u),
            term: 3,
            leader_id: 1,
            leader_url: Arc::from("http://n1:8080"),
            seq: 4,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Arc::new(LogEntry {
                index: 1,
                term: 3,
                payload: EntryPayload::ConfChange(Membership::default()),
            })],
            leader_commit: 0,
        },
    ];
    for (idx, bad) in bad_apps.into_iter().enumerate() {
        let rid = 600 + idx as u64;
        fcore.step(&mut actions, 3_000, 0, CoreInput::AppendReq(rid, bad));
        assert!(actions.iter().any(|a| matches!(
            a,
            RaftAction::Reply(id, CoreReply::Append(r)) if *id == rid && !r.success
        )));
    }
    let bad_snap = SnapshotChunkRequest {
        cluster_id: cid_u,
        term: 4,
        leader_id: 1,
        leader_url: Arc::from("http://n1:8080"),
        meta: SnapshotMeta {
            last_included_index: 10,
            last_included_term: 4,
            size: 64,
            sha256: [0; 32],
            membership: Membership::default(),
        },
        offset: 0,
        data: vec![0; 64],
        done: true,
    };
    fcore.step(
        &mut actions,
        3_100,
        0,
        CoreInput::SnapshotChunkReq(610, bad_snap),
    );
    assert!(actions.iter().any(|a| matches!(
        a,
        RaftAction::Reply(610, CoreReply::SnapshotChunk(r)) if !r.accepted
    )));
}

/// Property B19 (CE-20, CE-21, CE-23): lagging follower catches up after leader UpdatePeerUrl
/// or newly promoted voter becoming leader, and 2->1 leader self-removal elects survivor cleanly.
#[test]
fn prop_b19_lagging_follower_new_leader_url_and_2_to_1_election() {
    // 1. CE-20 + CE-21: Partition lagging follower, update leader URL, add & promote node 4,
    //    transfer leadership to node 4, then heal lagging follower — must catch up cleanly.
    for seed in 2100u64..2108 {
        let mut sim = SimCluster::new(seed, 3, 512, CLEAN);
        sim.run(2_500);
        let l1 = sim.leader().expect("initial leader");
        let lag = (1..=3u64).find(|&i| i != l1).unwrap();
        sim.isolate_node(lag);
        let new_l1_url = format!("http://sim-{l1}-migrated:8080");
        let upd = sim.propose_cc(
            l1,
            ConfChange::UpdatePeerUrl {
                node_id: l1,
                url: new_l1_url.clone(),
            },
        );
        sim.run(2_000);
        assert!(matches!(sim.proposal_outcomes.get(&upd), Some(Ok(_))));
        assert_eq!(
            sim.nodes[&l1].core.as_ref().unwrap().leader_url.as_deref(),
            Some(new_l1_url.as_str()),
            "CE-20: leader_url must track UpdatePeerUrl"
        );
        let url4 = sim.add_joining_node(4);
        let add4 = sim.propose_cc(
            l1,
            ConfChange::AddLearner {
                node_id: 4,
                url: url4,
            },
        );
        sim.run(2_500);
        assert!(matches!(sim.proposal_outcomes.get(&add4), Some(Ok(_))));
        let prom4 = sim.propose_cc(l1, ConfChange::PromoteVoter { node_id: 4 });
        sim.run(2_500);
        assert!(matches!(sim.proposal_outcomes.get(&prom4), Some(Ok(_))));
        let xfer = sim.request_transfer(l1, Some(4));
        sim.run(3_000);
        assert_eq!(
            sim.leader(),
            Some(4),
            "seed={seed}: xfer={:?}",
            sim.transfer_outcomes.get(&xfer)
        );
        let w = sim.propose_write(4, "after-new-leader".into());
        sim.run(2_000);
        assert!(matches!(sim.proposal_outcomes.get(&w), Some(Ok(_))));

        // Heal lagging follower whose stale membership still has old URL and does NOT know node 4!
        sim.heal_all();
        sim.run(3_000);
        let l4_commit = sim.nodes[&4].core.as_ref().unwrap().commit_index;
        let lag_core = sim.nodes[&lag].core.as_ref().unwrap();
        assert_eq!(
            lag_core.last_applied, l4_commit,
            "CE-20/CE-21 seed={seed}: lagging follower failed to catch up from new leader 4"
        );
        assert!(lag_core.committed_membership().is_voter(4));
        // CE-24: Restarting the pre-snapshot joining node 4 must preserve full 4-voter membership.
        sim.crash_node(4);
        sim.start_node(4);
        sim.run(2_500);
        assert_eq!(
            sim.nodes[&4]
                .core
                .as_ref()
                .unwrap()
                .committed_membership()
                .voters
                .len(),
            4,
            "CE-24 seed={seed}: joining node 4 lost cluster membership across pre-snapshot restart"
        );
    }

    // 2. CE-23: 2-node cluster where leader removes itself — survivor must elect itself
    //    without deadlocking in PreVote / Election when effective_membership shrinks to 1 voter.
    for seed in 2200u64..2210 {
        let mut sim = SimCluster::new(seed, 2, 256, CLEAN);
        sim.run(2_500);
        let l = sim.leader().expect("2-node leader");
        let surv = if l == 1 { 2 } else { 1 };
        let rm = sim.propose_cc(l, ConfChange::RemoveNode { node_id: l });
        sim.run(4_000);
        assert!(matches!(sim.proposal_outcomes.get(&rm), Some(Ok(_))));
        assert_eq!(
            sim.leader(),
            Some(surv),
            "CE-23 seed={seed}: survivor {surv} must elect itself after 2->1 shrink"
        );
        let w = sim.propose_write(surv, "post-shrink".into());
        sim.run(1_500);
        assert!(matches!(sim.proposal_outcomes.get(&w), Some(Ok(_))));
    }
}
