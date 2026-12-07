use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, mpsc as std_mpsc};
use std::time::{Duration, Instant as StdInstant};

use anyhow::{Context, Result, anyhow, ensure};
use tokio::sync::{Mutex as TokioMutex, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until};

use super::NativeOptions;
use super::core::{
    CoreInit, CoreInput, CoreReply, CoreView, ELECTION_TIMEOUT_MAX_MS, ELECTION_TIMEOUT_MIN_MS,
    FollowerAppendResult, FollowerLog, HEARTBEAT_INTERVAL_MS, HotState, MAX_APPEND_BYTES,
    MAX_APPEND_ENTRIES, MAX_GROUP_BATCH, MemLog, NativeError, NodeRole, RaftAction, RaftCore,
    WalTask, apply_follower_append_to_log,
};
use super::protocol::{
    AppendRequest, AppendResponse, ConfChange, EntryPayload, HardState, LogEntry, Membership,
    NodeId, ReadIndexResponse, SNAPSHOT_CHUNK_BYTES, SnapshotChunkRequest, SnapshotChunkResponse,
    SnapshotMeta, TimeoutNowRequest, TimeoutNowResponse, VoteRequest, VoteResponse,
    derive_cluster_id,
};
use super::storage::{
    LocalStore, encode_catalog_to_ram, read_snapshot_chunk_file, write_and_finalize_snapshot,
};
use super::transfer::PeerTransport;
use crate::{Command, Reply, now_ms, state::Catalog};

impl FollowerLog for LocalStore {
    fn snapshot_index(&self) -> u64 {
        LocalStore::snapshot_index(self)
    }
    fn snapshot_term(&self) -> u64 {
        LocalStore::snapshot_term(self)
    }
    fn last_index(&self) -> u64 {
        LocalStore::last_index(self)
    }
    fn term_at(&self, i: u64) -> Option<u64> {
        LocalStore::term_at(self, i)
    }
    fn first_index_of_term(&self, t: u64, at: u64) -> u64 {
        LocalStore::first_index_of_term(self, t, at)
    }
    fn truncate_from(&mut self, from: u64) -> Result<()> {
        LocalStore::truncate_from(self, from)
    }
    fn append_entries(&mut self, es: &[Arc<LogEntry>]) -> Result<()> {
        LocalStore::append_entries(self, es)
    }
}

/// Shared idle fast-path filter reused by `NativeControl::propose` and `ActorRunner`.
#[inline]
pub(super) fn try_idle_fast_reply(c: &Catalog, cmd: &Command, now: u64) -> Option<Reply> {
    match cmd {
        Command::Claim { lane, token, .. } if !c.can_claim(*lane, token, now) => {
            Some(Reply::Work(Box::new(None)))
        }
        Command::Reconcile { .. } if !c.needs_reconcile(now) => Some(Reply::Unit(Ok(()))),
        Command::CheckpointBarrier { .. } if !c.checkpoint_due(now) => Some(Reply::Unit(Ok(()))),
        Command::Collect { .. } if !c.needs_collect(now) => Some(Reply::Garbage(Vec::new())),
        _ => None,
    }
}

pub(super) struct AppliedState {
    pub catalog: Catalog,
    pub membership: Membership,
    pub last_applied: u64,
    pub last_applied_term: u64,
    pub snapshot_index: u64,
}

#[derive(Default)]
pub(super) struct WalTelemetry {
    pub fsync_count: AtomicU64,
    pub fsync_duration_ms_sum: AtomicU64,
    pub fsync_duration_ms_max: AtomicU64,
    pub group_commit_entries: AtomicU64,
    pub wal_disk_bytes: AtomicU64,
    pub snapshot_disk_bytes: AtomicU64,
    pub snapshot_last_duration_ms: AtomicU64,
}

impl WalTelemetry {
    fn record_fsync(&self, entries: usize, ms: u64, disk: (u64, u64)) {
        self.fsync_count.fetch_add(1, Ordering::Relaxed);
        self.fsync_duration_ms_sum.fetch_add(ms, Ordering::Relaxed);
        self.fsync_duration_ms_max.fetch_max(ms, Ordering::Relaxed);
        self.group_commit_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
        self.update_disk(disk);
    }
    fn update_disk(&self, (w, s): (u64, u64)) {
        self.wal_disk_bytes.store(w, Ordering::Relaxed);
        self.snapshot_disk_bytes.store(s, Ordering::Relaxed);
    }
}

/// Lock-free atomic state updated in ~2ns by `SyncHotState` & `PublishView`.
#[derive(Default)]
pub(super) struct AtomicHotState {
    pub lease_deadline_ns: AtomicU64,
    pub leader_fresh_deadline_ns: AtomicU64,
    pub term: AtomicU64,
    pub commit_index: AtomicU64,
    pub last_log_index: AtomicU64,
    pub last_applied: AtomicU64,
    pub snapshot_index: AtomicU64,
    pub pending_proposals: AtomicU64,
    pub view_epoch: AtomicU64,
}

impl AtomicHotState {
    fn store_hot(&self, h: HotState) {
        let ns = |o: Option<u64>| o.map_or(0, |ms| ms.saturating_mul(1_000_000));
        self.term.store(h.term, Ordering::Relaxed);
        self.commit_index.store(h.commit_index, Ordering::Relaxed);
        self.last_log_index
            .store(h.last_log_index, Ordering::Relaxed);
        self.last_applied.store(h.last_applied, Ordering::Relaxed);
        self.snapshot_index
            .store(h.snapshot_index, Ordering::Relaxed);
        self.pending_proposals
            .store(h.pending_proposals, Ordering::Relaxed);
        self.leader_fresh_deadline_ns
            .store(ns(h.leader_fresh_until_ms), Ordering::Release);
        self.lease_deadline_ns
            .store(ns(h.lease_until_ms), Ordering::Release);
    }
}

pub(super) enum ConsensusMsg {
    Propose(Command, oneshot::Sender<Result<Reply, NativeError>>),
    ConfChange(ConfChange, oneshot::Sender<Result<Membership, NativeError>>),
    ReadIndex(oneshot::Sender<Result<u64, NativeError>>),
    RemoteReadIndex(String, oneshot::Sender<ReadIndexResponse>),
    TransferLeader(Option<NodeId>, oneshot::Sender<Result<NodeId, NativeError>>),
    TriggerSnapshot(oneshot::Sender<Result<SnapshotMeta, NativeError>>),
    Vote(VoteRequest, oneshot::Sender<VoteResponse>),
    Append(AppendRequest, oneshot::Sender<AppendResponse>),
    SnapshotChunk(SnapshotChunkRequest, oneshot::Sender<SnapshotChunkResponse>),
    TimeoutNow(TimeoutNowRequest, oneshot::Sender<TimeoutNowResponse>),
}

enum ReplyTx {
    Cmd(oneshot::Sender<Result<Reply, NativeError>>),
    Conf(oneshot::Sender<Result<Membership, NativeError>>),
    ReadLocal(oneshot::Sender<Result<u64, NativeError>>),
    ReadRemote(oneshot::Sender<ReadIndexResponse>),
    Transfer(oneshot::Sender<Result<NodeId, NativeError>>),
    Vote(oneshot::Sender<VoteResponse>),
    Append(oneshot::Sender<AppendResponse>),
    Snap(oneshot::Sender<SnapshotChunkResponse>),
    TimeoutNow(oneshot::Sender<TimeoutNowResponse>),
}

enum ReadTx {
    Async(oneshot::Sender<Result<Vec<Arc<LogEntry>>>>),
    Sync(std_mpsc::SyncSender<Result<Vec<Arc<LogEntry>>>>),
}

enum WalOp {
    Task(WalTask),
    CommitSnap(SnapshotMeta, u64),
    Read(u64, usize, usize, ReadTx),
    Shutdown,
}

enum ApplyOp {
    Committed(u64, u64, Option<Vec<Arc<LogEntry>>>, Vec<(u64, ReplyTx)>),
    InstallSnapshot(u64, u64, Option<String>, SnapshotMeta, Box<Catalog>, u64),
    TakeSnapshot(u64),
    Shutdown,
}

pub(super) struct ConsensusHandle {
    pub msg_tx: mpsc::Sender<ConsensusMsg>,
    pub applied: Arc<RwLock<AppliedState>>,
    pub applied_watch: watch::Receiver<u64>,
    pub view: Arc<RwLock<Arc<CoreView>>>,
    pub hot: Arc<AtomicHotState>,
    pub wal_stats: Arc<WalTelemetry>,
    pub node_id: NodeId,
    pub follower_reads: bool,
    pub transport: PeerTransport,
    clock_origin: Instant,
    stop_tx: watch::Sender<bool>,
    done_rx: Arc<TokioMutex<Option<oneshot::Receiver<()>>>>,
}

impl ConsensusHandle {
    #[inline]
    pub(super) fn elapsed_ns(&self) -> u64 {
        self.clock_origin
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64
    }
    #[inline]
    pub(super) fn is_active_leader_at(&self, ns: u64) -> bool {
        let dl = self.hot.lease_deadline_ns.load(Ordering::Acquire);
        dl != 0 && ns < dl
    }
    #[inline]
    pub(super) fn has_fresh_leader_at(&self, ns: u64) -> bool {
        let dl = self.hot.leader_fresh_deadline_ns.load(Ordering::Acquire);
        dl != 0 && ns < dl
    }
    #[inline]
    pub(super) fn is_active_leader(&self) -> bool {
        self.is_active_leader_at(self.elapsed_ns())
    }
    #[inline]
    pub(super) fn has_fresh_leader(&self) -> bool {
        self.has_fresh_leader_at(self.elapsed_ns())
    }
    #[inline]
    pub(super) fn lease_remaining_ms_at(&self, ns: u64) -> u64 {
        self.hot
            .lease_deadline_ns
            .load(Ordering::Acquire)
            .saturating_sub(ns)
            / 1_000_000
    }
    #[inline]
    pub(super) fn view_arc(&self) -> Arc<CoreView> {
        Arc::clone(&self.view.read().expect("view"))
    }
    /// Dynamic local advertised URL reflecting `UpdatePeerUrl` conf changes (Invariant I15 / CE-13).
    #[inline]
    pub(super) fn self_url(&self) -> Arc<str> {
        Arc::clone(&self.view.read().expect("view").self_url)
    }

    pub(super) async fn prepare_shutdown(&self) {
        let v = self.view_arc();
        if v.hot.role != NodeRole::Leader || v.membership.voters.len() <= 1 {
            return;
        }
        let (tx, rx) = oneshot::channel();
        if self
            .msg_tx
            .send(ConsensusMsg::TransferLeader(None, tx))
            .await
            .is_ok()
            && let Ok(Ok(Ok(t))) = tokio::time::timeout(Duration::from_secs(2), rx).await
        {
            tracing::info!(
                node_id = self.node_id,
                new_leader = t,
                "transferred leadership before shutdown"
            );
        }
    }

    pub(super) async fn shutdown(&self) {
        let _ = self.stop_tx.send(true);
        if let Some(rx) = self.done_rx.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
        }
    }
}
impl Drop for ConsensusHandle {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

pub(super) async fn start(opt: NativeOptions) -> Result<ConsensusHandle> {
    ensure!(
        opt.node_id > 0 && !opt.self_url.is_empty(),
        "node_id must be > 0 and self_url non-empty"
    );
    let cid = opt
        .cluster_id
        .clone()
        .or_else(|| (!opt.peers.is_empty()).then(|| derive_cluster_id(&opt.peers)));
    let transport = PeerTransport::new(
        opt.internal_token.clone(),
        opt.internal_token_previous.clone(),
        opt.tls.as_ref(),
    )?;
    let (data_dir, node_id, join, peers) = (
        opt.data_dir.clone(),
        opt.node_id,
        opt.join_mode,
        opt.peers.clone(),
    );
    let (store, catalog, applied_mem, base_mem, a_idx, a_term, c_idx) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let store = LocalStore::open(&data_dir, node_id, cid.as_deref(), join)?;
            let (mut cat, base, mut ai, mut at) = match store.load_snapshot_catalog()? {
                Some((m, c)) => (c, m.membership, m.last_included_index, m.last_included_term),
                None => (Catalog::default(), Membership::from_voters(peers), 0, 0),
            };
            let mut single_throughout = base.voters.len() == 1 && base.is_voter(node_id);
            for (_, m) in &store.wal_conf_changes {
                single_throughout &= m.voters.len() == 1 && m.is_voter(node_id);
            }
            let (mut ci, mut amem) = (ai, base.clone());
            // Invariant I6/CE-17: only unilaterally replay & commit WAL if membership stayed single-voter throughout.
            if single_throughout {
                let (li, lt) = store.replay_wal(ai, |e| match &e.payload {
                    EntryPayload::Noop => {}
                    EntryPayload::Command(cmd) => {
                        cat.apply((**cmd).clone(), e.index);
                    }
                    EntryPayload::ConfChange(m) => {
                        amem = m.clone();
                    }
                })?;
                if li > ai {
                    (ai, at, ci) = (li, lt, li);
                }
            }
            Ok((store, cat, amem, base, ai, at, ci))
        })
        .await??;

    let snap_dir = store.snap_dir.clone();
    let (runs, tail) = store.snapshot_terms_and_tail();
    let mem_log = MemLog::new(
        store.snapshot.clone(),
        runs,
        tail,
        store.wal_conf_changes.clone(),
    );
    let last_clock = catalog.pg_clock().max(now_ms());
    let wal_stats = Arc::new(WalTelemetry::default());
    wal_stats.update_disk(store.disk_usage());
    let applied = Arc::new(RwLock::new(AppliedState {
        catalog,
        membership: applied_mem,
        last_applied: a_idx,
        last_applied_term: a_term,
        snapshot_index: store.snapshot_index(),
    }));
    let (applied_watch_tx, applied_watch) = watch::channel(a_idx);
    let (clock_origin, hot) = (Instant::now(), Arc::new(AtomicHotState::default()));

    let (core, init_actions) = RaftCore::new(CoreInit {
        self_id: opt.node_id,
        self_url: opt.self_url,
        cluster_id: store.cluster_id().map(str::to_owned),
        base_membership: base_mem,
        hard_state: store.hard_state.clone(),
        mem_log,
        local_flushed_index: store.last_index(),
        initial_commit: c_idx,
        initial_applied: a_idx,
        initial_clock_ms: last_clock,
        snapshot_logs: opt.snapshot_logs,
        now_ms: 0,
        initial_jitter_ms: random_jitter_ms(),
    });
    let init_view = core.build_view(0);
    hot.store_hot(init_view.hot);
    let view = Arc::new(RwLock::new(init_view));

    let (msg_tx, msg_rx) = mpsc::channel(16_384);
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let (wal_tx, wal_rx) = std_mpsc::channel();
    let (apply_tx, apply_rx) = std_mpsc::channel();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (done_tx, done_rx) = oneshot::channel();

    let wal_thread = spawn_wal_worker(
        store,
        wal_rx,
        apply_tx.clone(),
        ev_tx.clone(),
        wal_stats.clone(),
    )?;
    let apply_thread = spawn_apply_worker(
        applied.clone(),
        applied_watch_tx,
        apply_rx,
        wal_tx.clone(),
        snap_dir.clone(),
        ev_tx.clone(),
        wal_stats.clone(),
    )?;

    let mut runner = ActorRunner {
        core,
        clock_origin,
        hot: hot.clone(),
        view: view.clone(),
        applied: applied.clone(),
        transport: transport.clone(),
        snap_dir,
        wal_tx,
        apply_tx,
        event_tx: ev_tx,
        next_id: 1,
        replies: HashMap::new(),
        manual_snap_replies: Vec::new(),
        actions: init_actions,
    };
    runner.drain_actions();

    tokio::spawn(async move {
        runner.run(msg_rx, ev_rx, stop_rx).await;
        let _ = runner.wal_tx.send(WalOp::Shutdown);
        let _ = runner.apply_tx.send(ApplyOp::Shutdown);
        drop(runner);
        let _ = tokio::task::spawn_blocking(move || {
            let _ = wal_thread.join();
            let _ = apply_thread.join();
        })
        .await;
        let _ = done_tx.send(());
    });

    Ok(ConsensusHandle {
        msg_tx,
        applied,
        applied_watch,
        view,
        hot,
        wal_stats,
        node_id: opt.node_id,
        follower_reads: opt.follower_reads,
        transport,
        clock_origin,
        stop_tx,
        done_rx: Arc::new(TokioMutex::new(Some(done_rx))),
    })
}

fn wal_save_hs(
    store: &mut LocalStore,
    state: HardState,
    floor: u64,
    check: Option<(u64, u64)>,
) -> Result<(u64, u64, bool)> {
    let (di, dt) = (store.last_index(), store.last_term());
    if let Some((ct, ci)) = check
        && (ct, ci) < (dt, di)
    {
        let prev = &store.hard_state;
        let hs = HardState {
            current_term: state.current_term.max(prev.current_term),
            voted_for: (state.current_term <= prev.current_term)
                .then_some(prev.voted_for)
                .flatten(),
        };
        store.save_hard_state(hs, floor).map(|()| (di, dt, false))
    } else {
        store.save_hard_state(state, floor).map(|()| (di, dt, true))
    }
}

fn spawn_wal_worker(
    mut store: LocalStore,
    rx: std_mpsc::Receiver<WalOp>,
    apply_tx: std_mpsc::Sender<ApplyOp>,
    ev_tx: mpsc::UnboundedSender<CoreInput>,
    stats: Arc<WalTelemetry>,
) -> Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("rf-wal-io".into())
        .spawn(move || {
            let (mut pending, mut floor) = (None::<WalOp>, store.snapshot_index());
            while let Some(op) = pending.take().or_else(|| rx.recv().ok()) {
                match op {
                    WalOp::Task(WalTask::LeaderAppend(term, mut es)) => {
                        while es.len() < MAX_GROUP_BATCH * 2 {
                            match rx.try_recv() {
                                Ok(WalOp::Task(WalTask::LeaderAppend(nt, m)))
                                    if nt == term
                                        && m.first().is_some_and(|f| {
                                            es.last().is_some_and(|l| f.index == l.index + 1)
                                        }) =>
                                {
                                    es.extend(m);
                                }
                                Ok(o) => {
                                    pending = Some(o);
                                    break;
                                }
                                Err(_) => break,
                            }
                        }
                        if es.is_empty() {
                            continue;
                        }
                        let (n, t0) = (es.len(), StdInstant::now());
                        let ev = match store.append_entries(&es) {
                            Ok(()) => {
                                stats.record_fsync(
                                    n,
                                    t0.elapsed().as_millis() as u64,
                                    store.disk_usage(),
                                );
                                CoreInput::LocalWalFlushed(term, store.last_index(), now_ms())
                            }
                            Err(e) => CoreInput::LocalWalError(term, e),
                        };
                        let _ = ev_tx.send(ev);
                    }
                    WalOp::Task(WalTask::HardState(tok, st, hint, check)) => {
                        floor = floor.max(hint);
                        let _ = ev_tx.send(CoreInput::HardStateSaved(
                            tok,
                            wal_save_hs(&mut store, st, floor, check),
                        ));
                    }
                    WalOp::Task(WalTask::FollowerAppend {
                        req_id,
                        adopt_cid,
                        hard_state,
                        committed,
                        last_new_index,
                        req,
                    }) => {
                        floor = floor.max(committed);
                        let (term, seq, lc, n, t0) = (
                            req.term,
                            req.seq,
                            req.leader_commit,
                            req.entries.len(),
                            StdInstant::now(),
                        );
                        let out = (|| -> Result<FollowerAppendResult> {
                            if let Some(cid) = &adopt_cid {
                                store.adopt_cluster_id(cid)?;
                            }
                            if let Some((hs, h)) = hard_state {
                                floor = floor.max(h);
                                store.save_hard_state(hs, floor)?;
                            } else if req.term > store.hard_state.current_term {
                                // CE-26: self-heal if an earlier HardState persist for this term failed transiently.
                                store.save_hard_state(
                                    HardState {
                                        current_term: req.term,
                                        voted_for: None,
                                    },
                                    floor,
                                )?;
                            }
                            apply_follower_append_to_log(
                                &mut store,
                                req,
                                floor,
                                last_new_index,
                                adopt_cid,
                            )
                        })();
                        if out.is_ok() && n > 0 {
                            stats.record_fsync(
                                n,
                                t0.elapsed().as_millis() as u64,
                                store.disk_usage(),
                            );
                        } else {
                            stats.update_disk(store.disk_usage());
                        }
                        let _ = ev_tx.send(CoreInput::FollowerAppendDone(
                            req_id,
                            term,
                            seq,
                            lc,
                            last_new_index,
                            out,
                        ));
                    }
                    WalOp::Task(WalTask::SnapshotChunk {
                        req_id,
                        adopt_cid,
                        hard_state,
                        req,
                    }) => {
                        let (term, done) = (req.term, req.done);
                        let res = (|| -> Result<_> {
                            if let Some(cid) = &adopt_cid {
                                store.adopt_cluster_id(cid)?;
                            }
                            if let Some((hs, h)) = hard_state {
                                floor = floor.max(h);
                                store.save_hard_state(hs, floor)?;
                            } else if req.term > store.hard_state.current_term {
                                // CE-26: self-heal if an earlier HardState persist for this term failed transiently.
                                store.save_hard_state(
                                    HardState {
                                        current_term: req.term,
                                        voted_for: None,
                                    },
                                    floor,
                                )?;
                            }
                            store.receive_snapshot_chunk(req.meta, req.offset, &req.data, done)
                        })();
                        stats.update_disk(store.disk_usage());
                        match res {
                            Ok((_, no, Some((meta, cat)))) => {
                                floor = floor.max(meta.last_included_index);
                                if apply_tx
                                    .send(ApplyOp::InstallSnapshot(
                                        req_id, term, adopt_cid, meta, cat, no,
                                    ))
                                    .is_err()
                                {
                                    let _ =
                                        ev_tx.send(CoreInput::SnapshotInstallFailed(req_id, term));
                                }
                            }
                            Ok((ok, no, None)) => {
                                let r = SnapshotChunkResponse {
                                    term,
                                    accepted: ok,
                                    next_offset: no,
                                    already_installed: false,
                                };
                                let _ = ev_tx.send(CoreInput::SnapshotChunkProcessed(
                                    req_id,
                                    ok.then_some(adopt_cid).flatten(),
                                    done,
                                    r,
                                ));
                            }
                            Err(e) => {
                                tracing::warn!(%e, "rejected snapshot chunk");
                                let _ = ev_tx.send(CoreInput::SnapshotChunkProcessed(
                                    req_id,
                                    None,
                                    done,
                                    SnapshotChunkResponse::reject(term),
                                ));
                            }
                        }
                    }
                    WalOp::CommitSnap(m, r) => {
                        let res = store
                            .commit_local_snapshot(m.clone(), r)
                            .map(|()| (m, store.first_wal_index()));
                        stats.update_disk(store.disk_usage());
                        let _ = ev_tx.send(CoreInput::SnapshotCreated(res));
                    }
                    WalOp::Read(s, me, mb, tx) => {
                        let res = store.read_entries(s, me, mb);
                        match tx {
                            ReadTx::Async(t) => {
                                let _ = t.send(res);
                            }
                            ReadTx::Sync(t) => {
                                let _ = t.send(res);
                            }
                        }
                    }
                    WalOp::Shutdown => break,
                }
            }
        })
        .context("spawn WAL worker")
}

fn spawn_apply_worker(
    applied: Arc<RwLock<AppliedState>>,
    watch_tx: watch::Sender<u64>,
    rx: std_mpsc::Receiver<ApplyOp>,
    wal_tx: std_mpsc::Sender<WalOp>,
    snap_dir: PathBuf,
    ev_tx: mpsc::UnboundedSender<CoreInput>,
    stats: Arc<WalTelemetry>,
) -> Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("rf-apply".into())
        .spawn(move || {
            // Invariant I14 (CE-9): track background snapshot encoder thread and join on shutdown.
            let mut active_snap: Option<std::thread::JoinHandle<()>> = None;
            while let Ok(op) = rx.recv() {
                match op {
                    ApplyOp::Committed(from, to, mut cached, replies) => {
                        let mut rmap: HashMap<u64, ReplyTx> = replies.into_iter().collect();
                        // CE-27: If a previous batch aborted early on a transient WAL error,
                        // discard partial cache and self-heal strictly from `last_applied + 1`.
                        let applied_now = applied.read().expect("applied").last_applied;
                        let mut cur = if applied_now.saturating_add(1) < from {
                            cached = None;
                            applied_now + 1
                        } else {
                            from
                        };
                        let (mut la, mut clk) = (0u64, 0u64);
                        while cur <= to {
                            let es = if let Some(c) = cached.take() {
                                c
                            } else {
                                let (rtx, rrx) = std_mpsc::sync_channel(1);
                                if wal_tx
                                    .send(WalOp::Read(
                                        cur,
                                        (to - cur + 1).min(2048) as usize,
                                        16 * 1024 * 1024,
                                        ReadTx::Sync(rtx),
                                    ))
                                    .is_err()
                                {
                                    break;
                                }
                                match rrx.recv() {
                                    Ok(Ok(e)) => e,
                                    Ok(Err(e)) => {
                                        tracing::error!(%e, "read WAL");
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            };
                            if es.is_empty() {
                                break;
                            }
                            let (mut cmds, mut ccs, mut gap) = (Vec::new(), Vec::new(), false);
                            {
                                let mut g = applied.write().expect("applied");
                                for e in es {
                                    cur = e.index + 1;
                                    if e.index <= g.last_applied {
                                        continue;
                                    }
                                    if e.index != g.last_applied + 1 {
                                        tracing::error!(
                                            expected = g.last_applied + 1,
                                            got = e.index,
                                            "non-contiguous apply entry; halting batch"
                                        );
                                        gap = true;
                                        break;
                                    }
                                    match &e.payload {
                                        EntryPayload::Noop => {}
                                        EntryPayload::Command(c) => cmds.push((
                                            e.index,
                                            g.catalog.apply((**c).clone(), e.index),
                                        )),
                                        EntryPayload::ConfChange(m) => {
                                            g.membership = m.clone();
                                            ccs.push((e.index, m.clone()));
                                        }
                                    }
                                    (g.last_applied, g.last_applied_term, la) =
                                        (e.index, e.term, e.index);
                                    clk = clk.max(g.catalog.pg_clock());
                                }
                            }
                            for (i, r) in cmds {
                                if let Some(ReplyTx::Cmd(t)) = rmap.remove(&i) {
                                    let _ = t.send(Ok(r));
                                }
                            }
                            for (i, m) in ccs {
                                if let Some(ReplyTx::Conf(t)) = rmap.remove(&i) {
                                    let _ = t.send(Ok(m));
                                }
                            }
                            if gap {
                                break;
                            }
                        }
                        if la > 0 {
                            let _ = watch_tx.send_replace(la);
                            let _ = ev_tx.send(CoreInput::Applied(la, clk));
                        }
                    }
                    ApplyOp::InstallSnapshot(rid, term, cid, meta, cat, no) => {
                        let clk = cat.pg_clock();
                        let new_applied = {
                            let mut g = applied.write().expect("applied");
                            if meta.last_included_index > g.last_applied {
                                (g.catalog, g.membership) = (*cat, meta.membership.clone());
                                (g.last_applied, g.last_applied_term, g.snapshot_index) = (
                                    meta.last_included_index,
                                    meta.last_included_term,
                                    meta.last_included_index,
                                );
                            }
                            g.last_applied
                        };
                        let _ = watch_tx.send_replace(new_applied);
                        let _ =
                            ev_tx.send(CoreInput::SnapshotInstalled(rid, term, cid, meta, clk, no));
                    }
                    ApplyOp::TakeSnapshot(retain) => {
                        if let Some(prev) = active_snap.take() {
                            let _ = prev.join();
                        }
                        let t0 = StdInstant::now();
                        let enc = {
                            let g = applied.read().expect("applied");
                            encode_catalog_to_ram(
                                g.last_applied,
                                g.last_applied_term,
                                g.membership.clone(),
                                &g.catalog,
                            )
                        };
                        let (sd, wt, et, ws, ap) = (
                            snap_dir.clone(),
                            wal_tx.clone(),
                            ev_tx.clone(),
                            stats.clone(),
                            applied.clone(),
                        );
                        let spawned = enc.and_then(|enc| {
                            std::thread::Builder::new()
                                .name("rf-snap-encode".into())
                                .spawn(move || match write_and_finalize_snapshot(&sd, enc) {
                                    Ok(meta) => {
                                        ws.snapshot_last_duration_ms.store(
                                            t0.elapsed().as_millis() as u64,
                                            Ordering::Relaxed,
                                        );
                                        {
                                            let mut g = ap.write().expect("applied");
                                            g.snapshot_index =
                                                g.snapshot_index.max(meta.last_included_index);
                                        }
                                        if wt.send(WalOp::CommitSnap(meta, retain)).is_err() {
                                            let _ = et.send(CoreInput::SnapshotCreated(Err(
                                                anyhow!("WAL stopped"),
                                            )));
                                        }
                                    }
                                    Err(e) => {
                                        let _ = et.send(CoreInput::SnapshotCreated(Err(e)));
                                    }
                                })
                                .map_err(anyhow::Error::from)
                        });
                        match spawned {
                            Ok(h) => active_snap = Some(h),
                            Err(e) => {
                                let _ = ev_tx.send(CoreInput::SnapshotCreated(Err(e)));
                            }
                        }
                    }
                    ApplyOp::Shutdown => break,
                }
            }
            if let Some(h) = active_snap {
                let _ = h.join();
            }
        })
        .context("spawn apply worker")
}

struct ActorRunner {
    core: RaftCore,
    clock_origin: Instant,
    hot: Arc<AtomicHotState>,
    view: Arc<RwLock<Arc<CoreView>>>,
    applied: Arc<RwLock<AppliedState>>,
    transport: PeerTransport,
    snap_dir: PathBuf,
    wal_tx: std_mpsc::Sender<WalOp>,
    apply_tx: std_mpsc::Sender<ApplyOp>,
    event_tx: mpsc::UnboundedSender<CoreInput>,
    next_id: u64,
    replies: HashMap<u64, ReplyTx>,
    manual_snap_replies: Vec<oneshot::Sender<Result<SnapshotMeta, NativeError>>>,
    actions: Vec<RaftAction>,
}

impl ActorRunner {
    #[inline]
    fn now_ms(&self) -> u64 {
        self.clock_origin.elapsed().as_millis() as u64
    }
    #[inline]
    fn alloc_reply(&mut self, tx: ReplyTx) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.replies.insert(id, tx);
        id
    }

    fn step_core(&mut self, input: CoreInput) {
        if let CoreInput::SnapshotCreated(res) = &input {
            match res {
                Ok((m, _)) => {
                    for tx in self.manual_snap_replies.drain(..) {
                        let _ = tx.send(Ok(m.clone()));
                    }
                }
                Err(e) => self.fail_manual_snaps(&format!("{e:#}")),
            }
        }
        let (now, j) = (self.now_ms(), random_jitter_ms());
        self.core.step(&mut self.actions, now, j, input);
        self.drain_actions();
    }

    async fn run(
        &mut self,
        mut msg_rx: mpsc::Receiver<ConsensusMsg>,
        mut ev_rx: mpsc::UnboundedReceiver<CoreInput>,
        mut stop: watch::Receiver<bool>,
    ) {
        let mut hb = tokio::time::interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let dl = self.clock_origin + Duration::from_millis(self.core.election_deadline_ms());
            let watch_el = self.core.should_watch_election();
            tokio::select! {
                _ = stop.changed() => if *stop.borrow() {
                    self.actions.clear(); self.core.fail_all_pending(&mut self.actions); self.drain_actions();
                    self.fail_manual_snaps("node shutting down"); break;
                },
                msg = msg_rx.recv() => match msg {
                    None => { self.actions.clear(); self.core.fail_all_pending(&mut self.actions); self.drain_actions(); break; }
                    Some(ConsensusMsg::Propose(c, t)) => {
                        let mut batch = vec![(c, t)];
                        let mut next = None;
                        while batch.len() < MAX_GROUP_BATCH {
                            match msg_rx.try_recv() {
                                Ok(ConsensusMsg::Propose(c, t)) => batch.push((c, t)),
                                Ok(o) => {
                                    next = Some(o);
                                    break;
                                }
                                Err(_) => break,
                            }
                        }
                        self.handle_proposals(batch);
                        if let Some(o) = next {
                            self.handle_msg(o);
                        }
                    }
                    Some(o) => self.handle_msg(o),
                },
                Some(ev) = ev_rx.recv() => {
                    self.step_core(ev);
                    for _ in 0..128 { match ev_rx.try_recv() { Ok(ev) => self.step_core(ev), Err(_) => break } }
                }
                _ = hb.tick() => self.step_core(CoreInput::HeartbeatTick),
                _ = sleep_until(dl), if watch_el => self.step_core(CoreInput::ElectionTimeout),
            }
        }
    }

    fn handle_proposals(
        &mut self,
        batch: Vec<(Command, oneshot::Sender<Result<Reply, NativeError>>)>,
    ) {
        let now = self.now_ms();
        let ok = self.core.is_ready_leader()
            && self
                .core
                .quorum_lease_until_ms(now)
                .is_some_and(|u| now < u);
        let to_commit = if ok {
            let g = self.applied.read().expect("applied");
            let wall = now_ms()
                .max(g.catalog.pg_clock())
                .max(self.core.logical_clock_ms);
            let mut out = Vec::with_capacity(batch.len());
            for (cmd, tx) in batch {
                if let Some(r) = try_idle_fast_reply(&g.catalog, &cmd, wall) {
                    let _ = tx.send(Ok(r));
                } else {
                    out.push((cmd, tx));
                }
            }
            out
        } else {
            batch
        };
        if to_commit.is_empty() {
            return;
        }
        let items = to_commit
            .into_iter()
            .map(|(c, t)| (self.alloc_reply(ReplyTx::Cmd(t)), c))
            .collect();
        self.step_core(CoreInput::ProposeCommands(items, now_ms()));
    }

    fn handle_msg(&mut self, msg: ConsensusMsg) {
        let input = match msg {
            ConsensusMsg::Propose(_, _) => unreachable!(),
            ConsensusMsg::ConfChange(cc, tx) => {
                CoreInput::ProposeConfChange(self.alloc_reply(ReplyTx::Conf(tx)), cc, now_ms())
            }
            ConsensusMsg::ReadIndex(tx) => {
                CoreInput::ReadIndex(self.alloc_reply(ReplyTx::ReadLocal(tx)), None)
            }
            ConsensusMsg::RemoteReadIndex(cid, tx) => {
                CoreInput::ReadIndex(self.alloc_reply(ReplyTx::ReadRemote(tx)), Some(cid))
            }
            ConsensusMsg::TransferLeader(t, tx) => {
                CoreInput::TransferLeader(self.alloc_reply(ReplyTx::Transfer(tx)), t)
            }
            ConsensusMsg::TriggerSnapshot(tx) => {
                if self.core.snapshot_in_progress {
                    self.manual_snap_replies.push(tx);
                    return;
                }
                let (now, j) = (self.now_ms(), random_jitter_ms());
                self.core
                    .step(&mut self.actions, now, j, CoreInput::ManualSnapshot);
                if self.actions.is_empty() {
                    let res = self.core.mem_log.snapshot_meta().ok_or_else(|| {
                        NativeError::Conflict(
                            "no new entries to snapshot or snapshot in progress".into(),
                        )
                    });
                    let _ = tx.send(res);
                } else {
                    self.manual_snap_replies.push(tx);
                    self.drain_actions();
                }
                return;
            }
            ConsensusMsg::Vote(r, tx) => CoreInput::VoteReq(self.alloc_reply(ReplyTx::Vote(tx)), r),
            ConsensusMsg::Append(r, tx) => {
                CoreInput::AppendReq(self.alloc_reply(ReplyTx::Append(tx)), r)
            }
            ConsensusMsg::SnapshotChunk(r, tx) => {
                CoreInput::SnapshotChunkReq(self.alloc_reply(ReplyTx::Snap(tx)), r)
            }
            ConsensusMsg::TimeoutNow(r, tx) => {
                CoreInput::TimeoutNowReq(self.alloc_reply(ReplyTx::TimeoutNow(tx)), r)
            }
        };
        self.step_core(input);
    }

    fn fail_manual_snaps(&mut self, msg: &str) {
        for tx in self.manual_snap_replies.drain(..) {
            let _ = tx.send(Err(NativeError::Unavailable(anyhow!("{msg}"))));
        }
    }

    fn deliver_reply(&mut self, id: u64, reply: CoreReply) {
        let Some(tx) = self.replies.remove(&id) else {
            return;
        };
        match (tx, reply) {
            (ReplyTx::Vote(t), CoreReply::Vote(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::Append(t), CoreReply::Append(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::Snap(t), CoreReply::SnapshotChunk(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::TimeoutNow(t), CoreReply::TimeoutNow(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::ReadRemote(t), CoreReply::ReadIndex(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::Cmd(t), CoreReply::ProposalErr(e)) => {
                let _ = t.send(Err(e));
            }
            (ReplyTx::Conf(t), CoreReply::ProposalErr(e)) => {
                let _ = t.send(Err(e));
            }
            (ReplyTx::ReadLocal(t), CoreReply::ReadBarrier(r)) => {
                let _ = t.send(r);
            }
            (ReplyTx::ReadRemote(t), CoreReply::ReadBarrier(r)) => {
                let (ok, read_index) = r.map_or((false, 0), |i| (true, i));
                let _ = t.send(ReadIndexResponse {
                    term: self.core.current_term,
                    ok,
                    read_index,
                    leader_url: self.core.leader_url.clone(),
                });
            }
            (ReplyTx::Transfer(t), CoreReply::Transfer(r)) => {
                let _ = t.send(r);
            }
            _ => {}
        }
    }

    fn drain_actions(&mut self) {
        let mut actions = std::mem::take(&mut self.actions);
        for action in actions.drain(..) {
            match action {
                RaftAction::Wal(task) => {
                    let fb = match &task {
                        WalTask::HardState(tok, _, _, _) => {
                            CoreInput::HardStateSaved(*tok, Err(anyhow!("WAL stopped")))
                        }
                        WalTask::LeaderAppend(term, _) => {
                            CoreInput::LocalWalError(*term, anyhow!("WAL stopped"))
                        }
                        WalTask::FollowerAppend { req_id, req, .. } => {
                            CoreInput::FollowerAppendDone(
                                *req_id,
                                req.term,
                                req.seq,
                                req.leader_commit,
                                0,
                                Err(anyhow!("WAL stopped")),
                            )
                        }
                        WalTask::SnapshotChunk { req_id, req, .. } => {
                            CoreInput::SnapshotChunkProcessed(
                                *req_id,
                                None,
                                req.done,
                                SnapshotChunkResponse::reject(req.term),
                            )
                        }
                    };
                    if self.wal_tx.send(WalOp::Task(task)).is_err() {
                        let _ = self.event_tx.send(fb);
                    }
                }
                RaftAction::SendVote(peer, url, req) => {
                    let (tr, tx, t, pre) = (
                        self.transport.clone(),
                        self.event_tx.clone(),
                        req.term,
                        req.pre_vote,
                    );
                    tokio::spawn(async move {
                        let _ = tx.send(CoreInput::VoteResp(
                            pre,
                            t,
                            peer,
                            tr.send_vote(&url, &req).await,
                        ));
                    });
                }
                RaftAction::SendAppend(peer, url, sat, mut sl, mut req, cold) => {
                    let (wt, tr, tx) = (
                        self.wal_tx.clone(),
                        self.transport.clone(),
                        self.event_tx.clone(),
                    );
                    tokio::spawn(async move {
                        let (term, seq) = (req.term, req.seq);
                        let resp = if cold {
                            let (rtx, rrx) = oneshot::channel();
                            let read = if wt
                                .send(WalOp::Read(
                                    req.prev_log_index + 1,
                                    MAX_APPEND_ENTRIES,
                                    MAX_APPEND_BYTES,
                                    ReadTx::Async(rtx),
                                ))
                                .is_ok()
                            {
                                rrx.await
                                    .map_err(|_| anyhow!("WAL dropped"))
                                    .and_then(|r| r)
                            } else {
                                Err(anyhow!("WAL stopped"))
                            };
                            match read {
                                Ok(es) => {
                                    sl = es.last().map_or(req.prev_log_index, |e| e.index);
                                    req.entries = es;
                                    tr.send_append(&url, &req).await
                                }
                                Err(e) => Err(e),
                            }
                        } else {
                            tr.send_append(&url, &req).await
                        };
                        let _ = tx.send(CoreInput::AppendResp(term, peer, seq, sat, sl, resp));
                    });
                }
                RaftAction::SendSnapshotChunk(peer, url, term, sat, meta, off) => {
                    let (sd, tr, tx) = (
                        self.snap_dir.clone(),
                        self.transport.clone(),
                        self.event_tx.clone(),
                    );
                    let (cid, lid, lurl) = (
                        self.core
                            .cluster_id
                            .clone()
                            .unwrap_or_else(|| Arc::from("")),
                        self.core.self_id,
                        Arc::clone(&self.core.self_url),
                    );
                    tokio::spawn(async move {
                        let m = meta.clone();
                        let read = tokio::task::spawn_blocking(move || {
                            read_snapshot_chunk_file(&sd, &m, off, SNAPSHOT_CHUNK_BYTES)
                        })
                        .await
                        .map_err(anyhow::Error::from)
                        .and_then(|r| r);
                        let (no, done, resp) = match read {
                            Ok((data, done)) => {
                                let no = off + data.len() as u64;
                                let req = SnapshotChunkRequest {
                                    cluster_id: cid,
                                    term,
                                    leader_id: lid,
                                    leader_url: lurl,
                                    meta: meta.clone(),
                                    offset: off,
                                    data,
                                    done,
                                };
                                (no, done, tr.send_snapshot_chunk(&url, req).await)
                            }
                            Err(e) => (off, false, Err(e)),
                        };
                        let _ = tx.send(CoreInput::SnapshotResp(
                            term, peer, sat, meta, off, no, done, resp,
                        ));
                    });
                }
                RaftAction::SendTimeoutNow(peer, url, req) => {
                    let tr = self.transport.clone();
                    tokio::spawn(async move {
                        if let Err(e) = tr.send_timeout_now(&url, &req).await {
                            tracing::debug!(%e, peer, %url, "TimeoutNow failed");
                        }
                    });
                }
                RaftAction::Reply(id, r) => self.deliver_reply(id, r),
                RaftAction::ApplyCommitted(from, to, cached, pids) => {
                    let rs = pids
                        .into_iter()
                        .filter_map(|(i, p)| Some((i, self.replies.remove(&p)?)))
                        .collect();
                    let _ = self.apply_tx.send(ApplyOp::Committed(from, to, cached, rs));
                }
                RaftAction::TriggerSnapshot(r) => {
                    let _ = self.apply_tx.send(ApplyOp::TakeSnapshot(r));
                }
                RaftAction::SyncHotState(h) => self.hot.store_hot(h),
                RaftAction::PublishView(v) => {
                    self.hot.store_hot(v.hot);
                    *self.view.write().expect("view") = v;
                    self.hot.view_epoch.fetch_add(1, Ordering::Release);
                }
            }
        }
        self.actions = actions;
    }
}

fn random_jitter_ms() -> u64 {
    let span = ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS;
    u64::from_le_bytes(
        uuid::Uuid::now_v7().as_bytes()[8..]
            .try_into()
            .expect("uuid"),
    ) % span.max(1)
}
