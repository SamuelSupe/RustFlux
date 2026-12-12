mod core;
pub(crate) mod protocol;
mod runtime;
#[cfg(test)]
mod sim;
mod storage;
mod tail;
mod tls;
mod transfer;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Serialize;
use tokio::sync::{oneshot, watch};
use tokio::time;

use core::{NativeError, NodeRole};
use protocol::{
    AppendRequest, HEADER_FORWARDED, HEADER_LEADER, NodeId, ReadIndexRequest, SnapshotChunkRequest,
    SnapshotMeta, TimeoutNowRequest, VoteRequest,
};
use runtime::{ConsensusHandle, ConsensusMsg, try_idle_fast_reply};
use transfer::hex_decode_32;

use crate::{
    ClusterMembershipResult, ClusterOpError, ClusterOverview, ClusterSnapshotResult,
    ClusterStatusView, ClusterTransferResult, Command, GC_BATCH_LIMIT, Manifest, MetadataBackend,
    NativeClusterInfo, Reply, Request, ResponseBody, SharedClusterStatus, SharedOverview, now_ms,
    state::Catalog,
};

pub use protocol::{ConfChange, DEFAULT_SNAPSHOT_LOGS, MemberRole, Membership};
pub use storage::{StoreInspection, VerifyReport, force_new_cluster, inspect_dir, verify_dir};
pub use tls::InternalTlsConfig;

#[derive(Clone, Debug)]
pub struct NativeOptions {
    pub node_id: NodeId,
    pub self_url: String,
    pub peers: BTreeMap<NodeId, String>,
    pub cluster_id: Option<String>,
    pub join_mode: bool,
    pub follower_reads: bool,
    pub data_dir: PathBuf,
    pub internal_token: String,
    pub internal_token_previous: Option<String>,
    pub snapshot_logs: u64,
    pub tls: Option<InternalTlsConfig>,
}

impl NativeOptions {
    pub fn single(data_dir: PathBuf, local_url: String, internal_token: String) -> Self {
        Self {
            node_id: 1,
            self_url: local_url.clone(),
            peers: BTreeMap::from([(1, local_url)]),
            cluster_id: None,
            join_mode: false,
            follower_reads: false,
            data_dir,
            internal_token,
            internal_token_previous: None,
            snapshot_logs: DEFAULT_SNAPSHOT_LOGS,
            tls: None,
        }
    }
}

const OVERVIEW_TTL_NS: u64 = 250_000_000;
const STATUS_TTL_NS: u64 = 100_000_000;
const METRICS_TTL_NS: u64 = 250_000_000;
const FOLLOWER_READ_WAIT_MS: u64 = 50;

#[derive(Clone, Copy, PartialEq, Eq)]
struct TelemetryKey {
    epoch: u64,
    term: u64,
    commit: u64,
    last_log: u64,
    applied: u64,
    snap: u64,
    pending: u64,
    wal_b: u64,
    snap_b: u64,
    fsyncs: u64,
    leader: bool,
    fresh: bool,
}

struct TtlCache<K, V>(RwLock<Option<(K, u64, V)>>);
impl<K: Copy + Eq, V: Clone> TtlCache<K, V> {
    fn new() -> Self {
        Self(RwLock::new(None))
    }
    fn clear(&self) {
        *self.0.write().expect("cache") = None;
    }
    fn get(&self, key: K, now: u64, ttl: u64) -> Option<V> {
        let g = self.0.read().expect("cache");
        g.as_ref()
            .filter(|(k, at, _)| *k == key && now.saturating_sub(*at) < ttl)
            .map(|(_, _, v)| v.clone())
    }
    fn set(&self, key: K, now: u64, val: V) {
        *self.0.write().expect("cache") = Some((key, now, val));
    }
}

#[derive(Clone)]
pub(crate) struct NativeControl {
    handle: Arc<ConsensusHandle>,
    overview_cache: Arc<TtlCache<[u64; 5], SharedOverview>>,
    status_cache: Arc<TtlCache<TelemetryKey, SharedClusterStatus>>,
    metrics_cache: Arc<TtlCache<TelemetryKey, Bytes>>,
}

#[inline]
fn effective_now_ms(c: &Catalog) -> u64 {
    now_ms().max(c.pg_clock())
}

impl NativeControl {
    pub(crate) async fn open(options: NativeOptions) -> Result<Self> {
        Ok(Self {
            handle: Arc::new(runtime::start(options).await?),
            overview_cache: Arc::new(TtlCache::new()),
            status_cache: Arc::new(TtlCache::new()),
            metrics_cache: Arc::new(TtlCache::new()),
        })
    }

    #[inline]
    pub(crate) fn is_leader(&self) -> bool {
        self.handle.is_active_leader()
    }
    pub(crate) async fn prepare_shutdown(&self) {
        self.handle.prepare_shutdown().await;
    }
    pub(crate) async fn shutdown(&self) {
        self.handle.shutdown().await;
    }
    pub(crate) fn leader_url(&self) -> Option<String> {
        self.handle
            .has_fresh_leader()
            .then(|| self.handle.view_arc().leader_url.clone())
            .flatten()
    }

    /// Lock-free readiness probe (zero RwLock / clone on active Leader!).
    pub(crate) async fn ready(&self) -> Result<()> {
        let now_ns = self.handle.elapsed_ns();
        if self.handle.is_active_leader_at(now_ns) {
            return Ok(());
        }
        if self.handle.has_fresh_leader_at(now_ns) {
            let v = self.handle.view_arc();
            if v.leader_url
                .as_deref()
                .is_some_and(|l| l != v.self_url.as_ref())
            {
                return Ok(());
            }
        }
        Err(anyhow!("native metadata cluster has no active leader"))
    }

    fn invalidate_caches(&self) {
        self.overview_cache.clear();
        self.status_cache.clear();
        self.metrics_cache.clear();
    }

    #[inline]
    fn telemetry_key_at(&self, now_ns: u64) -> TelemetryKey {
        let (h, w) = (&self.handle.hot, &self.handle.wal_stats);
        let r = Ordering::Relaxed;
        TelemetryKey {
            epoch: h.view_epoch.load(Ordering::Acquire),
            term: h.term.load(r),
            commit: h.commit_index.load(r),
            last_log: h.last_log_index.load(r),
            applied: h.last_applied.load(r),
            snap: h.snapshot_index.load(r),
            pending: h.pending_proposals.load(r),
            wal_b: w.wal_disk_bytes.load(r),
            snap_b: w.snapshot_disk_bytes.load(r),
            fsyncs: w.fsync_count.load(r),
            leader: self.handle.is_active_leader_at(now_ns),
            fresh: self.handle.has_fresh_leader_at(now_ns),
        }
    }

    async fn read_barrier(&self, force_quorum: bool) -> Result<()> {
        if !force_quorum && self.is_leader() {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.handle
            .msg_tx
            .send(ConsensusMsg::ReadIndex(tx))
            .await
            .map_err(|_| anyhow!("actor stopped"))?;
        let _ = rx
            .await
            .map_err(|_| anyhow!("read barrier dropped"))?
            .map_err(anyhow::Error::from)?;
        Ok(())
    }

    async fn try_follower_read_barrier(&self) -> bool {
        if !self.handle.follower_reads || !self.handle.has_fresh_leader() {
            return false;
        }
        let v = self.handle.view_arc();
        let Some(lurl) = v.leader_url.as_deref() else {
            return false;
        };
        if v.cluster_id.is_empty() || lurl == v.self_url.as_ref() {
            return false;
        }
        let req = ReadIndexRequest {
            cluster_id: Arc::clone(&v.cluster_id),
            from_node_id: self.handle.node_id,
        };
        let Ok(resp) = self.handle.transport.send_read_index(lurl, &req).await else {
            return false;
        };
        if !resp.ok {
            return false;
        }
        let mut rx = self.handle.applied_watch.clone();
        if *rx.borrow() >= resp.read_index {
            return true;
        }
        let wait = async {
            loop {
                if *rx.borrow_and_update() >= resp.read_index {
                    return true;
                }
                if rx.changed().await.is_err() {
                    return false;
                }
            }
        };
        matches!(
            time::timeout(Duration::from_millis(FOLLOWER_READ_WAIT_MS), wait).await,
            Ok(true)
        )
    }

    async fn propose(&self, cmd: Command) -> Result<Reply> {
        let is_idle = matches!(
            cmd,
            Command::Claim { .. }
                | Command::Reconcile { .. }
                | Command::CheckpointBarrier { .. }
                | Command::Collect { .. }
        );
        if self.is_leader() && is_idle {
            let g = self.handle.applied.read().expect("applied read");
            if let Some(r) = try_idle_fast_reply(&g.catalog, &cmd, effective_now_ms(&g.catalog)) {
                return Ok(r);
            }
        }
        let (tx, rx) = oneshot::channel();
        self.handle
            .msg_tx
            .send(ConsensusMsg::Propose(cmd, tx))
            .await
            .map_err(|_| anyhow!("actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("proposal dropped"))?
            .map_err(anyhow::Error::from)
    }

    fn build_native_info(&self, v: &core::CoreView, now_ns: u64) -> NativeClusterInfo {
        let (h, w, r) = (&self.handle.hot, &self.handle.wal_stats, Ordering::Relaxed);
        let healthy = v
            .peers
            .iter()
            .filter(|p| p.member_role == MemberRole::Voter && p.healthy)
            .count();
        NativeClusterInfo {
            cluster_id: v.cluster_id.to_string(),
            node_id: self.handle.node_id,
            role: v.hot.role.as_str().to_owned(),
            term: h.term.load(r),
            leader_id: v.leader_id,
            leader_url: v.leader_url.clone(),
            peer_count: v.membership.peer_count(),
            voter_count: v.membership.voters.len(),
            learner_count: v.membership.learners.len(),
            quorum_size: v.membership.quorum(),
            healthy_voters: healthy,
            commit_index: h.commit_index.load(r),
            last_log_index: h.last_log_index.load(r),
            last_applied: h.last_applied.load(r),
            snapshot_index: h.snapshot_index.load(r),
            config_index: v.membership.config_index,
            lease_remaining_ms: self.handle.lease_remaining_ms_at(now_ns),
            wal_disk_bytes: w.wal_disk_bytes.load(r),
            snapshot_disk_bytes: w.snapshot_disk_bytes.load(r),
            pending_proposals: h.pending_proposals.load(r) as usize,
            peers: v.peers.clone(),
        }
    }

    pub(crate) async fn collect_page(&self) -> Result<(Vec<String>, bool)> {
        if !self.is_leader() {
            return Ok((Vec::new(), false));
        }
        let needed = {
            let g = self.handle.applied.read().expect("applied read");
            g.catalog.needs_collect(effective_now_ms(&g.catalog))
        };
        if !needed {
            return Ok((Vec::new(), false));
        }
        let Reply::Garbage(keys) = self.propose(Command::Collect { now: 0 }).await? else {
            anyhow::bail!("unexpected collect reply");
        };
        let due = {
            let g = self.handle.applied.read().expect("applied read");
            g.catalog.has_due_expirations(effective_now_ms(&g.catalog))
        };
        Ok((keys.clone(), due || keys.len() >= GC_BATCH_LIMIT))
    }

    fn cluster_status_at(&self, now_ns: u64) -> SharedClusterStatus {
        let key = self.telemetry_key_at(now_ns);
        if let Some(st) = self.status_cache.get(key, now_ns, STATUS_TTL_NS) {
            return st;
        }
        let v = self.handle.view_arc();
        let now = effective_now_ms(&self.handle.applied.read().expect("applied read").catalog);
        let st = SharedClusterStatus(Arc::new(ClusterStatusView {
            backend: MetadataBackend::Native,
            clock_ms: now,
            native: Some(self.build_native_info(&v, now_ns)),
        }));
        self.status_cache.set(key, now_ns, st.clone());
        st
    }

    fn render_metrics_body(&self) -> Option<Bytes> {
        let now_ns = self.handle.elapsed_ns();
        let key = self.telemetry_key_at(now_ns);
        if !(key.leader || key.fresh) {
            return None;
        }
        if let Some(b) = self.metrics_cache.get(key, now_ns, METRICS_TTL_NS) {
            return Some(b);
        }
        use std::fmt::Write;
        let v = self.handle.view_arc();
        let i = self.build_native_info(&v, now_ns);
        // Invariant I16 (CE-16): on Followers in N>=5 clusters, fresh leader contact implies healthy quorum.
        let qok = (key.leader && i.healthy_voters >= i.quorum_size) || (!key.leader && key.fresh);
        let (c, w, r) = (&v.counters, &self.handle.wal_stats, Ordering::Relaxed);
        let g = self.handle.applied.read().expect("applied read");
        let now = effective_now_ms(&g.catalog);
        let d = g.catalog.demand(now);
        let mut s = String::with_capacity(2048);
        let _ = write!(
            s,
            "# TYPE rustflux_worker_demand gauge\n\
             rustflux_worker_demand{{lane=\"raw\"}} {}\n\
             rustflux_worker_demand{{lane=\"compute\"}} {}\n",
            d.raw, d.compute
        );
        let (gt, ct) = ("gauge", "counter");
        let rows: [(&str, &str, u64); 26] = [
            ("warm_slots", gt, d.warm_slots as u64),
            ("warm_pool_target", gt, d.warm_target as u64),
            ("maintenance_leader", gt, u64::from(key.leader)),
            ("native_term", gt, i.term),
            ("native_commit_index", gt, i.commit_index),
            ("native_last_log_index", gt, i.last_log_index),
            ("native_applied_index", gt, g.last_applied),
            ("native_snapshot_index", gt, g.snapshot_index),
            ("native_quorum_healthy", gt, u64::from(qok)),
            ("native_voters_total", gt, i.voter_count as u64),
            ("native_learners_total", gt, i.learner_count as u64),
            ("native_healthy_voters", gt, i.healthy_voters as u64),
            ("native_lease_remaining_ms", gt, i.lease_remaining_ms),
            ("native_pending_proposals", gt, i.pending_proposals as u64),
            ("native_wal_disk_bytes", gt, i.wal_disk_bytes),
            ("native_snapshot_disk_bytes", gt, i.snapshot_disk_bytes),
            ("native_elections_total", ct, c.elections_started),
            ("native_leader_changes_total", ct, c.leader_changes),
            ("native_step_downs_total", ct, c.step_downs),
            ("native_transfers_total", ct, c.transfers_completed),
            ("native_snapshots_total", ct, c.snapshots_completed),
            (
                "native_snapshot_last_duration_ms",
                gt,
                w.snapshot_last_duration_ms.load(r),
            ),
            ("native_wal_fsync_count_total", ct, w.fsync_count.load(r)),
            (
                "native_wal_fsync_duration_ms_sum",
                ct,
                w.fsync_duration_ms_sum.load(r),
            ),
            (
                "native_wal_fsync_duration_ms_max",
                gt,
                w.fsync_duration_ms_max.load(r),
            ),
            (
                "native_group_commit_entries_total",
                ct,
                w.group_commit_entries.load(r),
            ),
        ];
        for (k, ty, val) in rows {
            let _ = writeln!(s, "# TYPE rustflux_{k} {ty}\nrustflux_{k} {val}");
        }
        if v.hot.role == NodeRole::Leader && !i.peers.is_empty() {
            s.push_str("# TYPE rustflux_native_peer_match_index gauge\n# TYPE rustflux_native_peer_lag gauge\n# TYPE rustflux_native_peer_healthy gauge\n# TYPE rustflux_native_peer_rpc_errors_total counter\n");
            for p in i.peers.iter().filter(|p| !p.is_self) {
                let role = if p.member_role == MemberRole::Voter {
                    "voter"
                } else {
                    "learner"
                };
                let _ = write!(
                    s,
                    "rustflux_native_peer_match_index{{peer_id=\"{id}\",role=\"{role}\"}} {}\n\
                     rustflux_native_peer_lag{{peer_id=\"{id}\",role=\"{role}\"}} {}\n\
                     rustflux_native_peer_healthy{{peer_id=\"{id}\",role=\"{role}\"}} {}\n\
                     rustflux_native_peer_rpc_errors_total{{peer_id=\"{id}\",role=\"{role}\"}} {}\n",
                    p.match_index,
                    p.replication_lag,
                    u8::from(p.healthy),
                    p.rpc_errors,
                    id = p.node_id,
                );
            }
        }
        g.catalog.write_window_metrics(&mut s, now);
        let body = Bytes::from(s);
        self.metrics_cache.set(key, now_ns, body.clone());
        Some(body)
    }

    fn serve_local_read(&self, request: Request) -> Result<ResponseBody> {
        let g = self.handle.applied.read().expect("applied read");
        match request {
            Request::Overview => {
                let (now_ns, v) = (self.handle.elapsed_ns(), self.handle.view_arc());
                let key = [
                    g.last_applied,
                    g.snapshot_index,
                    self.handle.hot.term.load(Ordering::Relaxed),
                    v.membership.config_index,
                    self.handle.hot.view_epoch.load(Ordering::Acquire),
                ];
                if let Some(ov) = self.overview_cache.get(key, now_ns, OVERVIEW_TTL_NS) {
                    return Ok(ResponseBody::Overview(ov));
                }
                let now = effective_now_ms(&g.catalog);
                let ov = SharedOverview(Arc::new(ClusterOverview {
                    backend: MetadataBackend::Native,
                    clock_ms: now,
                    demand: g.catalog.demand(now),
                    streams: g.catalog.all_statuses(now),
                    native: Some(self.build_native_info(&v, now_ns)),
                }));
                drop(g);
                self.overview_cache.set(key, now_ns, ov.clone());
                Ok(ResponseBody::Overview(ov))
            }
            Request::ClusterStatus => {
                drop(g);
                Ok(ResponseBody::ClusterStatus(
                    self.cluster_status_at(self.handle.elapsed_ns()),
                ))
            }
            Request::Pipeline(n) => Ok(ResponseBody::Pipeline(Box::new(
                g.catalog.pipeline(&n).cloned(),
            ))),
            Request::Status(n) => Ok(ResponseBody::Status(Box::new(
                g.catalog.status(&n, effective_now_ms(&g.catalog)),
            ))),
            Request::Isolations(s) => Ok(ResponseBody::Isolations(g.catalog.isolations(&s))),
            Request::Isolation { stream, failure_id } => Ok(ResponseBody::Isolation(Box::new(
                g.catalog.isolation(&stream, failure_id).cloned(),
            ))),
            Request::Admit {
                stream,
                key,
                digest,
            } => Ok(ResponseBody::Admit(g.catalog.admit(
                &stream,
                key.as_deref(),
                digest,
                effective_now_ms(&g.catalog),
            ))),
            _ => unreachable!("non-read request"),
        }
    }

    async fn cluster_op<T, R>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, NativeError>>) -> ConsensusMsg,
        map: impl FnOnce(T) -> R,
    ) -> Result<std::result::Result<R, ClusterOpError>> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .msg_tx
            .send(make(tx))
            .await
            .map_err(|_| anyhow!("actor stopped"))?;
        match rx.await.map_err(|_| anyhow!("op reply dropped"))? {
            Ok(v) => {
                self.invalidate_caches();
                Ok(Ok(map(v)))
            }
            Err(NativeError::Invalid(message)) => Ok(Err(ClusterOpError {
                status: 400,
                message,
            })),
            Err(NativeError::Conflict(message)) => Ok(Err(ClusterOpError {
                status: 409,
                message,
            })),
            Err(other) => Err(other.into()),
        }
    }

    pub(crate) async fn request(&self, req: Request) -> Result<ResponseBody> {
        match req {
            Request::Write(cmd) => Ok(ResponseBody::Write(self.propose(cmd).await?)),
            Request::ClusterStatus => {
                let mut now_ns = self.handle.elapsed_ns();
                if !self.handle.is_active_leader_at(now_ns) {
                    self.read_barrier(false).await?;
                    now_ns = self.handle.elapsed_ns();
                }
                Ok(ResponseBody::ClusterStatus(self.cluster_status_at(now_ns)))
            }
            Request::TransferLeader { target_node_id } => {
                let prev = self.handle.node_id;
                let res = self
                    .cluster_op(
                        |tx| ConsensusMsg::TransferLeader(target_node_id, tx),
                        |id| ClusterTransferResult {
                            previous_leader_id: prev,
                            new_leader_id: id,
                        },
                    )
                    .await?;
                Ok(ResponseBody::TransferLeader(res))
            }
            Request::TriggerSnapshot => {
                self.read_barrier(false).await?;
                let res = self
                    .cluster_op(ConsensusMsg::TriggerSnapshot, |m| ClusterSnapshotResult {
                        last_included_index: m.last_included_index,
                        last_included_term: m.last_included_term,
                        size: m.size,
                    })
                    .await?;
                Ok(ResponseBody::TriggerSnapshot(res))
            }
            Request::MembershipChange(cc) => {
                let res = self
                    .cluster_op(
                        |tx| ConsensusMsg::ConfChange(cc, tx),
                        |membership| ClusterMembershipResult { membership },
                    )
                    .await?;
                Ok(ResponseBody::MembershipChange(res))
            }
            Request::CheckpointOrphans(objs) => {
                self.read_barrier(true).await?;
                Ok(ResponseBody::CheckpointOrphans(
                    self.handle
                        .applied
                        .read()
                        .expect("applied read")
                        .catalog
                        .checkpoint_orphans(objs),
                ))
            }
            read_req => {
                self.read_barrier(false).await?;
                self.serve_local_read(read_req)
            }
        }
    }

    async fn proxy_to_leader(&self, leader: &str, body: Bytes) -> Response {
        match self.handle.transport.proxy_control(leader, body).await {
            Ok((status, hint, body)) => {
                let mut r =
                    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response();
                if let Ok(v) = HeaderValue::from_str(hint.as_deref().unwrap_or(leader)) {
                    r.headers_mut().insert(HEADER_LEADER, v);
                }
                r
            }
            Err(e) => {
                tracing::debug!(%e, %leader, "standby proxy failed");
                if e.downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_connect)
                {
                    unavailable_with_hint(Some(leader))
                } else {
                    StatusCode::BAD_GATEWAY.into_response()
                }
            }
        }
    }

    pub(crate) async fn handle_http_control(&self, headers: HeaderMap, body: Bytes) -> Response {
        let (fwd, self_url) = (
            headers.contains_key(HEADER_FORWARDED),
            self.handle.self_url(),
        );
        if !self.is_leader() {
            if self.handle.follower_reads
                && !fwd
                && let Ok(req) = serde_json::from_slice::<Request>(&body)
                && matches!(
                    req,
                    Request::Pipeline(_)
                        | Request::Status(_)
                        | Request::Isolations(_)
                        | Request::Isolation { .. }
                        | Request::Admit { .. }
                )
                && self.try_follower_read_barrier().await
                && let Ok(reply) = self.serve_local_read(req)
            {
                let mut r = Json(reply).into_response();
                if let Some(l) = self.leader_url()
                    && let Ok(v) = HeaderValue::from_str(&l)
                {
                    r.headers_mut().insert(HEADER_LEADER, v);
                }
                return r;
            }
            let hint = self.leader_url();
            if !fwd
                && let Some(l) = hint.as_deref()
                && l != self_url.as_ref()
            {
                return self.proxy_to_leader(l, body).await;
            }
            return unavailable_with_hint(hint.as_deref());
        }
        let Ok(req) = serde_json::from_slice::<Request>(&body) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let changes_state = req.changes_state();
        match self.request(req).await {
            Ok(reply) => {
                let mut r = Json(reply).into_response();
                if let Ok(v) = HeaderValue::from_str(&self_url) {
                    r.headers_mut().insert(HEADER_LEADER, v);
                }
                r
            }
            Err(err) => {
                if changes_state && !not_leader(&err) {
                    tracing::debug!(%err, "native control outcome could not be confirmed");
                    return StatusCode::BAD_GATEWAY.into_response();
                }
                let hint = err
                    .downcast_ref::<NativeError>()
                    .and_then(|e| match e {
                        NativeError::NotLeader(u) => u.clone(),
                        _ => None,
                    })
                    .or_else(|| self.leader_url());
                if !fwd
                    && let Some(l) = hint.as_deref()
                    && l != self_url.as_ref()
                {
                    return self.proxy_to_leader(l, body).await;
                }
                tracing::debug!(%err, "native control unavailable");
                unavailable_with_hint(hint.as_deref())
            }
        }
    }

    pub(crate) fn internal_routes(&self) -> Router {
        Router::new()
            .route("/_meta/vote", post(handle_vote))
            .route("/_meta/append", post(handle_append))
            .route("/_meta/snapshot", post(handle_snapshot))
            .route("/_meta/timeout_now", post(handle_timeout_now))
            .route("/_meta/read_index", post(handle_read_index))
            .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
            .with_state(self.clone())
    }

    pub(crate) fn metrics_router(&self) -> Router {
        Router::new()
            .route("/_metrics", get(metrics))
            .with_state(self.clone())
    }

    #[cfg(test)]
    pub(crate) fn progress(&self) -> (u64, u64) {
        let g = self.handle.applied.read().expect("applied read");
        (g.last_applied, g.snapshot_index)
    }

    pub(crate) async fn reconcile(self, mut stop: watch::Receiver<bool>) {
        let mut iv = time::interval(Duration::from_millis(100));
        iv.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        while !*stop.borrow() {
            tokio::select! { _ = stop.changed() => break, _ = iv.tick() => {} }
            if !self.is_leader() {
                continue;
            }
            let due = {
                let g = self.handle.applied.read().expect("applied read");
                g.catalog.needs_reconcile(effective_now_ms(&g.catalog))
            };
            if due && let Err(e) = self.propose(Command::Reconcile { now: 0 }).await {
                tracing::debug!(%e, "reconcile retry");
            }
        }
    }

    pub(crate) async fn checkpoint_barrier(&self) -> Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let due = {
            let g = self.handle.applied.read().expect("applied read");
            g.catalog.checkpoint_due(effective_now_ms(&g.catalog))
        };
        if due {
            self.propose(Command::CheckpointBarrier {
                now: 0,
                compact: true,
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn pending_manifest_streams(&self) -> Result<Vec<String>> {
        self.read_barrier(false).await?;
        Ok(self
            .handle
            .applied
            .read()
            .expect("applied read")
            .catalog
            .pending_manifest_streams())
    }

    pub(crate) async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        self.read_barrier(false).await?;
        Ok(self
            .handle
            .applied
            .read()
            .expect("applied read")
            .catalog
            .pending_manifest(stream)
            .cloned())
    }
}

pub(super) fn not_leader(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<NativeError>(),
        Some(NativeError::NotLeader(_))
    )
}

fn unavailable_with_hint(leader: Option<&str>) -> Response {
    let mut r = StatusCode::SERVICE_UNAVAILABLE.into_response();
    if let Some(u) = leader
        && let Ok(v) = HeaderValue::from_str(u)
    {
        r.headers_mut().insert(HEADER_LEADER, v);
    }
    r
}

async fn dispatch_rpc<R: Serialize>(
    c: &NativeControl,
    f: impl FnOnce(oneshot::Sender<R>) -> ConsensusMsg,
) -> Response {
    let (tx, rx) = oneshot::channel();
    if c.handle.msg_tx.send(f(tx)).await.is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(r) => Json(r).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn handle_vote(State(c): State<NativeControl>, Json(r): Json<VoteRequest>) -> Response {
    dispatch_rpc(&c, |tx| ConsensusMsg::Vote(r, tx)).await
}
async fn handle_timeout_now(
    State(c): State<NativeControl>,
    Json(r): Json<TimeoutNowRequest>,
) -> Response {
    dispatch_rpc(&c, |tx| ConsensusMsg::TimeoutNow(r, tx)).await
}
async fn handle_read_index(
    State(c): State<NativeControl>,
    Json(r): Json<ReadIndexRequest>,
) -> Response {
    dispatch_rpc(&c, |tx| {
        ConsensusMsg::RemoteReadIndex(r.cluster_id.to_string(), tx)
    })
    .await
}

async fn handle_append(
    State(c): State<NativeControl>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let dec;
    let sl: &[u8] = if headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("zstd"))
    {
        match wal_format::zstd_decompress(&body, 64 * 1024 * 1024) {
            Ok(b) => {
                dec = b;
                &dec
            }
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    } else {
        &body
    };
    let Ok(req) = serde_json::from_slice::<AppendRequest>(sl) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    dispatch_rpc(&c, |tx| ConsensusMsg::Append(req, tx)).await
}

async fn handle_snapshot(
    State(c): State<NativeControl>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let parse = || -> Result<SnapshotChunkRequest> {
        let h = |k| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .with_context(|| format!("missing {k}"))
        };
        Ok(SnapshotChunkRequest {
            cluster_id: Arc::from(h("x-meta-cluster")?),
            term: h("x-meta-term")?.parse()?,
            leader_id: h("x-meta-leader-id")?.parse()?,
            leader_url: Arc::from(h("x-meta-leader-url")?),
            meta: SnapshotMeta {
                last_included_index: h("x-meta-snap-index")?.parse()?,
                last_included_term: h("x-meta-snap-term")?.parse()?,
                size: h("x-meta-snap-size")?.parse()?,
                sha256: hex_decode_32(h("x-meta-snap-sha256")?)?,
                membership: serde_json::from_str(h("x-meta-snap-membership")?)?,
            },
            offset: h("x-meta-offset")?.parse()?,
            data: body.to_vec(),
            done: h("x-meta-done")? == "1",
        })
    };
    match parse() {
        Ok(req) => dispatch_rpc(&c, |tx| ConsensusMsg::SnapshotChunk(req, tx)).await,
        Err(_) => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn metrics(State(c): State<NativeControl>) -> Response {
    match c.render_metrics_body() {
        Some(body) => ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::{Admission, Client, Control, Lane, Part, Pipeline, Sink};

    fn cfg_cmd(stream: &str) -> Command {
        Command::Configure {
            stream: stream.into(),
            now: None,
            check_pending_routes: true,
            pipeline: Box::new(Pipeline {
                shards: 1,
                parallelism: 1,
                autoscale: false,
                idle_suspend_ms: None,
                max_backlog_bytes: 1024 * 1024,
                window_budget: Default::default(),
                max_state_bytes: crate::default_state_bytes(),
                raw: Some(Sink::Object {
                    prefix: "raw".into(),
                }),
                compute: None,
            }),
        }
    }

    fn test_part(stream: &str, idem: &str) -> Part {
        Part {
            stream: stream.into(),
            revision: 1,
            shard: 0,
            batch_id: idem.into(),
            idem: Some(idem.into()),
            digest: [7u8; 32],
            records: 3,
            content_type: wal_format::NDJSON.into(),
            schema_version: None,
            event_time_ms: None,
            source: None,
            partition: None,
            relay: None,
            frame: wal_format::Frame {
                offset: 8,
                length: 16,
                original_len: 32,
                sha256: [1u8; 32],
            },
        }
    }

    fn tmp_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rf_{tag}_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }
    fn free_addr() -> std::net::SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    struct ClusterNode {
        id: NodeId,
        addr: std::net::SocketAddr,
        url: String,
        dir: PathBuf,
        control: Option<Control>,
        server: Option<tokio::task::JoinHandle<()>>,
    }

    impl ClusterNode {
        async fn start(
            &mut self,
            peers: &BTreeMap<NodeId, String>,
            tok: &str,
            snap: u64,
            join: bool,
            fr: bool,
        ) -> Result<()> {
            let ctrl = Control::open_native(NativeOptions {
                node_id: self.id,
                self_url: self.url.clone(),
                peers: peers.clone(),
                cluster_id: None,
                join_mode: join,
                follower_reads: fr,
                data_dir: self.dir.clone(),
                internal_token: tok.to_owned(),
                internal_token_previous: None,
                snapshot_logs: snap,
                tls: None,
            })
            .await?;
            let router = ctrl.router().merge(ctrl.metrics_router());
            let l = tokio::net::TcpListener::bind(self.addr).await?;
            self.server = Some(tokio::spawn(async move {
                let _ = axum::serve(l, router).await;
            }));
            self.control = Some(ctrl);
            Ok(())
        }
        async fn stop(&mut self) {
            if let Some(s) = self.server.take() {
                s.abort();
            }
            if let Some(c) = self.control.take() {
                c.shutdown().await;
            }
        }
    }

    async fn spawn_cluster(
        name: &str,
        n: usize,
        snap: u64,
        fr: bool,
    ) -> Result<(Vec<ClusterNode>, BTreeMap<NodeId, String>, String)> {
        let tok = "native-cluster-test-token-123456".to_owned();
        let ls: Vec<_> = (0..n)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0"))
            .collect::<std::io::Result<_>>()?;
        let addrs: Vec<_> = ls.iter().map(|l| l.local_addr().unwrap()).collect();
        drop(ls);
        let (mut peers, mut nodes) = (BTreeMap::new(), Vec::new());
        for (i, addr) in addrs.into_iter().enumerate() {
            let (id, url) = ((i + 1) as u64, format!("http://{addr}"));
            peers.insert(id, url.clone());
            nodes.push(ClusterNode {
                id,
                addr,
                url,
                dir: tmp_dir(&format!("{name}_n{id}")),
                control: None,
                server: None,
            });
        }
        for node in &mut nodes {
            node.start(&peers, &tok, snap, false, fr).await?;
        }
        Ok((nodes, peers, tok))
    }

    async fn cleanup(nodes: &mut [ClusterNode]) {
        for n in nodes {
            n.stop().await;
            let _ = std::fs::remove_dir_all(&n.dir);
        }
    }

    async fn wait_until<F, Fut>(secs: u64, msg: &str, mut f: F) -> Result<()>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let dl = tokio::time::Instant::now() + Duration::from_secs(secs);
        while !f().await {
            anyhow::ensure!(tokio::time::Instant::now() < dl, "{msg}");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    }

    async fn wait_leader(nodes: &[ClusterNode]) -> Result<usize> {
        let dl = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(p) = nodes
                .iter()
                .position(|n| n.control.as_ref().is_some_and(Control::is_leader))
            {
                return Ok(p);
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < dl,
                "timed out waiting for leader"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn commit_one(client: &Client, stream: &str, key: &str) -> Result<(String, u64)> {
        let wal = format!("wal/{}", uuid::Uuid::now_v7());
        assert!(matches!(
            client
                .write(Command::Prepare {
                    object: wal.clone(),
                    now: 0
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        let Reply::Commit(Ok(r)) = client
            .write(Command::Commit {
                object: wal.clone(),
                parts: vec![test_part(stream, key)],
                now: 0,
                limits: Default::default(),
            })
            .await?
        else {
            anyhow::bail!("commit failed");
        };
        Ok((wal, r[0].as_ref().unwrap().seq_end))
    }

    async fn post_ctrl(
        http: &reqwest::Client,
        url: &str,
        tok: &str,
        req: &Request,
    ) -> Result<ResponseBody> {
        Ok(http
            .post(format!("{url}/_control"))
            .bearer_auth(tok)
            .json(req)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    #[tokio::test]
    async fn single_node_persists_catalog_across_graceful_shutdown_and_restart() -> Result<()> {
        let (dir, tok, url) = (
            tmp_dir("single"),
            "test-internal-token-123456",
            "http://127.0.0.1:18080".to_owned(),
        );
        {
            let node =
                Control::open_native(NativeOptions::single(dir.clone(), url.clone(), tok.into()))
                    .await?;
            assert!(node.is_leader() && node.ready().await.is_ok());
            assert!(
                matches!(node.request(Request::Write(cfg_cmd("logs"))).await?, ResponseBody::Write(Reply::Pipeline(v)) if matches!(*v, Ok(ref p) if p.revision == 1))
            );
            let wal = format!("wal/{}", uuid::Uuid::now_v7());
            assert!(matches!(
                node.request(Request::Write(Command::Prepare {
                    object: wal.clone(),
                    now: 0
                }))
                .await?,
                ResponseBody::Write(Reply::Unit(Ok(())))
            ));
            let ResponseBody::Write(Reply::Commit(Ok(r))) = node
                .request(Request::Write(Command::Commit {
                    object: wal,
                    parts: vec![test_part("logs", "k-1")],
                    now: 0,
                    limits: Default::default(),
                }))
                .await?
            else {
                anyhow::bail!("commit failed");
            };
            assert_eq!(r[0].as_ref().unwrap().seq_end, 3);
            node.shutdown().await;
        }
        let re = Control::open_native(NativeOptions::single(dir.clone(), url, tok.into())).await?;
        assert!(re.is_leader());
        let ResponseBody::Status(st) = re.request(Request::Status("logs".into())).await? else {
            anyhow::bail!("status");
        };
        assert_eq!(st.context("missing stream")?.high_watermark, 3);
        assert!(
            matches!(re.request(Request::Admit { stream: "logs".into(), key: Some("k-1".into()), digest: [7u8; 32] }).await?, ResponseBody::Admit(Ok(Admission::Duplicate(d))) if d.seq_end == 3)
        );
        re.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn three_node_cluster_elects_proxies_replicates_and_fails_over() -> Result<()> {
        let (mut nodes, peers, tok) =
            spawn_cluster("failover", 3, DEFAULT_SNAPSHOT_LOGS, false).await?;
        let li = wait_leader(&nodes).await?;
        let fi = (li + 1) % 3;
        let (lurl, furl) = (nodes[li].url.clone(), nodes[fi].url.clone());
        let fctrl = nodes[fi].control.clone().unwrap();
        wait_until(5, "follower ready", || async {
            fctrl.ready().await.is_ok()
        })
        .await?;

        let http = reqwest::Client::new();
        let resp = http
            .post(format!("{furl}/_control"))
            .bearer_auth(&tok)
            .json(&Request::Write(cfg_cmd("orders")))
            .send()
            .await?;
        assert_eq!(
            (
                resp.status(),
                resp.headers()
                    .get(HEADER_LEADER)
                    .and_then(|v| v.to_str().ok())
            ),
            (reqwest::StatusCode::OK, Some(lurl.as_str()))
        );
        assert!(
            matches!(resp.json::<ResponseBody>().await?, ResponseBody::Write(Reply::Pipeline(ref v)) if matches!(v.as_ref(), Ok(p) if p.revision == 1))
        );

        let lr = http
            .post(format!("{furl}/_control"))
            .bearer_auth(&tok)
            .header(HEADER_FORWARDED, "1")
            .json(&Request::Status("orders".into()))
            .send()
            .await?;
        assert_eq!(
            (
                lr.status(),
                lr.headers()
                    .get(HEADER_LEADER)
                    .and_then(|v| v.to_str().ok())
            ),
            (
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
                Some(lurl.as_str())
            )
        );

        let client = Client::new(http, peers.values().cloned().collect(), tok);
        let (wal1, seq) = commit_one(&client, "orders", "k-1").await?;
        assert_eq!(seq, 3);
        let Reply::Work(work) = client
            .write(Command::Claim {
                lane: Lane::Raw,
                token: "w-1".into(),
                now: 0,
                renewable: true,
                batch: true,
            })
            .await?
        else {
            anyhow::bail!("claim");
        };
        let work = work.context("work")?;
        assert!(matches!(
            client
                .write(Command::Renew {
                    work: (&work).into(),
                    now: 0
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        assert!(
            matches!(client.request(Request::CheckpointOrphans(vec![wal1])).await?, ResponseBody::CheckpointOrphans(o) if o.is_empty())
        );

        nodes[li].stop().await;
        assert_ne!(wait_leader(&nodes).await?, li);
        assert!(
            matches!(client.request(Request::Admit { stream: "orders".into(), key: Some("k-1".into()), digest: [7u8; 32] }).await?, ResponseBody::Admit(Ok(Admission::Duplicate(d))) if d.seq_end == 3)
        );
        assert!(matches!(
            client
                .write(Command::Complete {
                    work: (&work).into(),
                    now: 0,
                    success: true,
                    checkpoint: None,
                    state_limit: None,
                    failure: None
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        let ResponseBody::Status(st) = client.request(Request::Status("orders".into())).await?
        else {
            anyhow::bail!("status");
        };
        let st = st.context("orders")?;
        assert_eq!((st.high_watermark, st.raw_cursor), (3, 3));
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test]
    async fn graceful_leadership_transfer_hands_off_fast_with_zero_data_loss() -> Result<()> {
        let (mut nodes, peers, tok) = spawn_cluster("xfer", 3, DEFAULT_SNAPSHOT_LOGS, true).await?;
        let li = wait_leader(&nodes).await?;
        let ti = (li + 1) % 3;
        let tid = nodes[ti].id;
        let http = reqwest::Client::new();
        let client = Client::new(http.clone(), peers.values().cloned().collect(), tok.clone());
        assert!(matches!(client.write(cfg_cmd("xfer_s")).await?, Reply::Pipeline(v) if v.is_ok()));
        assert!(
            matches!(post_ctrl(&http, &nodes[ti].url, &tok, &Request::Status("xfer_s".into())).await?, ResponseBody::Status(s) if s.is_some())
        );

        let t0 = Instant::now();
        let ResponseBody::TransferLeader(Ok(res)) = client
            .request(Request::TransferLeader {
                target_node_id: Some(tid),
            })
            .await?
        else {
            anyhow::bail!("xfer");
        };
        assert!(res.new_leader_id == tid && t0.elapsed() < Duration::from_millis(800));
        let tctrl = nodes[ti].control.clone().unwrap();
        wait_until(3, "target leader", || async { tctrl.is_leader() }).await?;
        let ResponseBody::TriggerSnapshot(Ok(snap)) =
            client.request(Request::TriggerSnapshot).await?
        else {
            anyhow::bail!("snap");
        };
        assert!(snap.last_included_index >= 1 && snap.size > 0);
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test]
    async fn dynamic_membership_adds_learner_promotes_voter_and_removes_node() -> Result<()> {
        let (mut nodes, peers, tok) = spawn_cluster("dyn_mem", 3, 128, false).await?;
        let _ = wait_leader(&nodes).await?;
        let client = Client::new(
            reqwest::Client::new(),
            peers.values().cloned().collect(),
            tok.clone(),
        );
        assert!(matches!(client.write(cfg_cmd("dyn")).await?, Reply::Pipeline(v) if v.is_ok()));

        let addr4 = free_addr();
        let url4 = format!("http://{addr4}");
        let mut n4 = ClusterNode {
            id: 4,
            addr: addr4,
            url: url4.clone(),
            dir: tmp_dir("dyn_n4"),
            control: None,
            server: None,
        };
        n4.start(&BTreeMap::new(), &tok, 128, true, false).await?;
        let ResponseBody::MembershipChange(Ok(a)) = client
            .request(Request::MembershipChange(ConfChange::AddLearner {
                node_id: 4,
                url: url4,
            }))
            .await?
        else {
            anyhow::bail!("add");
        };
        assert!(a.membership.is_learner(4));
        wait_until(5, "learner 4 lag", || async {
            matches!(client.request(Request::ClusterStatus).await, Ok(ResponseBody::ClusterStatus(cs))
                if cs.native.as_ref().is_some_and(|n| n.peers.iter().any(|p| p.node_id == 4 && p.healthy && p.replication_lag == 0)))
        }).await?;
        let ResponseBody::MembershipChange(Ok(p)) = client
            .request(Request::MembershipChange(ConfChange::PromoteVoter {
                node_id: 4,
            }))
            .await?
        else {
            anyhow::bail!("promote");
        };
        assert!(p.membership.is_voter(4) && p.membership.voters.len() == 4);
        let ResponseBody::MembershipChange(Ok(r)) = client
            .request(Request::MembershipChange(ConfChange::RemoveNode {
                node_id: 4,
            }))
            .await?
        else {
            anyhow::bail!("remove");
        };
        assert!(!r.membership.contains(4) && r.membership.voters.len() == 3);
        n4.stop().await;
        let _ = std::fs::remove_dir_all(&n4.dir);
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test]
    async fn lagging_follower_catches_up_via_chunked_snapshot() -> Result<()> {
        let (mut nodes, peers, tok) = spawn_cluster("snap_catchup", 3, 128, false).await?;
        let li = wait_leader(&nodes).await?;
        let (si, lag) = ((li + 1) % 3, (li + 2) % 3);
        nodes[lag].stop().await;
        let client = Client::new(
            reqwest::Client::new(),
            vec![nodes[li].url.clone(), nodes[si].url.clone()],
            tok.clone(),
        );
        assert!(matches!(client.write(cfg_cmd("metrics")).await?, Reply::Pipeline(v) if v.is_ok()));
        for i in 0..140u64 {
            let _ = commit_one(&client, "metrics", &format!("k-{i}")).await?;
        }
        let lctrl = nodes[li].control.clone().unwrap();
        let _ = wait_until(5, "snapshot", || async {
            lctrl.native_progress().is_some_and(|(_, s)| s >= 256)
        })
        .await;

        nodes[lag].start(&peers, &tok, 128, false, false).await?;
        let fctrl = nodes[lag].control.clone().unwrap();
        wait_until(10, "snapshot catchup", || async {
            fctrl
                .native_progress()
                .is_some_and(|(a, s)| a >= 280 && s >= 128)
        })
        .await?;
        nodes[li].stop().await;
        let nl = wait_leader(&nodes).await?;
        assert!(nl == si || nl == lag);
        let vc = Client::new(
            reqwest::Client::new(),
            vec![nodes[si].url.clone(), nodes[lag].url.clone()],
            tok,
        );
        let ResponseBody::Status(st) = vc.request(Request::Status("metrics".into())).await? else {
            anyhow::bail!("status");
        };
        assert_eq!(st.context("metrics")?.high_watermark, 140 * 3);
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test]
    async fn idle_collect_skips_wal_writes() -> Result<()> {
        let dir = tmp_dir("idle_gc");
        let node = Control::open_native(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18089".into(),
            "test-idle-gc-token-123456".into(),
        ))
        .await?;
        assert!(
            matches!(node.request(Request::Write(cfg_cmd("logs"))).await?, ResponseBody::Write(Reply::Pipeline(v)) if v.is_ok())
        );
        let (before, _) = node.native_progress().context("progress")?;
        for _ in 0..5 {
            assert_eq!(node.collect_page().await?, (Vec::new(), false));
        }
        assert_eq!(node.native_progress().context("progress")?.0, before);
        node.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn empty_heartbeat_does_not_commit_uncommitted_follower_suffix() -> Result<()> {
        use protocol::{AppendResponse, EntryPayload, LogEntry, derive_cluster_id};
        let (tok, addr) = ("raft-rule5-test-token-123456".to_owned(), free_addr());
        let url2 = format!("http://{addr}");
        let peers = BTreeMap::from([
            (1u64, "http://127.0.0.1:1".into()),
            (2, url2.clone()),
            (3, "http://127.0.0.1:2".into()),
        ]);
        let cid: Arc<str> = Arc::from(derive_cluster_id(&peers));
        let mut node = ClusterNode {
            id: 2,
            addr,
            url: url2.clone(),
            dir: tmp_dir("rule5"),
            control: None,
            server: None,
        };
        node.start(&peers, &tok, DEFAULT_SNAPSHOT_LOGS, false, false)
            .await?;

        let http = reqwest::Client::new();
        let send = |req: &AppendRequest| {
            http.post(format!("{url2}/_meta/append"))
                .bearer_auth(&tok)
                .json(req)
                .send()
        };
        let r1: AppendResponse = send(&AppendRequest {
            cluster_id: Arc::clone(&cid),
            term: 1,
            leader_id: 1,
            leader_url: Arc::from(peers[&1].as_str()),
            seq: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 1,
            entries: vec![
                Arc::new(LogEntry {
                    index: 1,
                    term: 1,
                    payload: EntryPayload::Noop,
                }),
                Arc::new(LogEntry {
                    index: 2,
                    term: 1,
                    payload: EntryPayload::Command(Box::new(cfg_cmd("uncommitted"))),
                }),
            ],
        })
        .await?
        .error_for_status()?
        .json()
        .await?;
        assert!(r1.success && r1.match_index == 2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            node.control.as_ref().unwrap().native_progress(),
            Some((1, 0))
        );

        let r2: AppendResponse = send(&AppendRequest {
            cluster_id: cid,
            term: 2,
            leader_id: 3,
            leader_url: Arc::from(peers[&3].as_str()),
            seq: 2,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: Vec::new(),
            leader_commit: 2,
        })
        .await?
        .error_for_status()?
        .json()
        .await?;
        assert!(r2.success && r2.match_index == 1);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            node.control.as_ref().unwrap().native_progress(),
            Some((1, 0))
        );
        node.stop().await;
        let _ = std::fs::remove_dir_all(&node.dir);
        Ok(())
    }

    #[tokio::test]
    async fn leader_steps_down_on_quorum_loss_and_fails_stalled_writes() -> Result<()> {
        let (mut nodes, _, _) =
            spawn_cluster("quorum_loss", 3, DEFAULT_SNAPSHOT_LOGS, false).await?;
        let li = wait_leader(&nodes).await?;
        nodes[(li + 1) % 3].stop().await;
        nodes[(li + 2) % 3].stop().await;
        let lctrl = nodes[li].control.clone().unwrap();
        let c = lctrl.clone();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::spawn(async move { c.request(Request::Write(cfg_cmd("stalled"))).await }),
        )
        .await
        .context("hung")??;
        assert!(res.is_err());
        wait_until(2, "step down", || async {
            !lctrl.is_leader() && lctrl.ready().await.is_err()
        })
        .await?;
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test]
    async fn overview_cluster_status_and_rich_metrics_expose_peer_telemetry() -> Result<()> {
        let (mut nodes, _, tok) =
            spawn_cluster("console_reads", 5, DEFAULT_SNAPSHOT_LOGS, false).await?;
        let li = wait_leader(&nodes).await?;
        let fi = (li + 1) % 5;
        let (lurl, furl) = (nodes[li].url.clone(), nodes[fi].url.clone());
        let fctrl = nodes[fi].control.clone().unwrap();
        wait_until(5, "follower ready", || async {
            fctrl.ready().await.is_ok()
        })
        .await?;
        assert!(
            matches!(nodes[li].control.as_ref().unwrap().request(Request::Write(cfg_cmd("events"))).await?, ResponseBody::Write(Reply::Pipeline(v)) if matches!(*v, Ok(ref p) if p.revision == 1))
        );

        let http = reqwest::Client::new();
        let ResponseBody::Overview(ov) = post_ctrl(&http, &furl, &tok, &Request::Overview).await?
        else {
            anyhow::bail!("overview");
        };
        let n = ov.native.as_ref().context("native")?;
        assert_eq!(
            (
                ov.backend,
                ov.streams.len(),
                n.role.as_str(),
                n.voter_count,
                n.quorum_size
            ),
            (MetadataBackend::Native, 1, "leader", 5, 3)
        );
        assert!(n.last_applied >= 1 && n.wal_disk_bytes > 0);
        let lmet = http
            .get(format!("{lurl}/_metrics"))
            .bearer_auth(&tok)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        assert!(
            lmet.contains("rustflux_native_quorum_healthy 1")
                && lmet.contains("rustflux_native_peer_match_index{")
                && lmet.contains("rustflux_native_wal_fsync_count_total ")
        );
        // Invariant I16 (CE-16): 5-node Follower MUST also report quorum_healthy == 1!
        let fmet = http
            .get(format!("{furl}/_metrics"))
            .bearer_auth(&tok)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        assert!(
            fmet.contains("rustflux_native_quorum_healthy 1"),
            "5-node follower metrics: {fmet}"
        );
        cleanup(&mut nodes).await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "benchmark"]
    async fn bench_native_idle_claim_and_writes() -> Result<()> {
        let dir = tmp_dir("bench_single");
        let node = Control::open_native(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18201".into(),
            "bench-token-123456".into(),
        ))
        .await?;
        let _ = node.request(Request::Write(cfg_cmd("logs"))).await?;

        let t0 = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for w in 0..64usize {
            let n = node.clone();
            set.spawn(async move {
                let tok = format!("w-{w}");
                for _ in 0..1000 {
                    let r = n
                        .request(Request::Write(Command::Claim {
                            lane: Lane::Raw,
                            token: tok.clone(),
                            now: 0,
                            renewable: true,
                            batch: true,
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(r, ResponseBody::Write(Reply::Work(w)) if w.is_none()));
                }
            });
        }
        while let Some(r) = set.join_next().await {
            r?;
        }
        let dt = t0.elapsed();
        eprintln!(
            "BENCH native_idle_claim (64 tasks): 64000 ops in {dt:.2?} ({:.0} ops/s)",
            64_000.0 / dt.as_secs_f64()
        );

        for (label, tasks, target) in [
            ("native_single_writes", 256usize, Some(node.clone())),
            ("native_3node_writes", 128usize, None),
        ] {
            let (mut cluster, ctrl) = if let Some(c) = target {
                (Vec::new(), c)
            } else {
                let (ns, _, _) = spawn_cluster("bench3", 3, DEFAULT_SNAPSHOT_LOGS, false).await?;
                let l = ns[wait_leader(&ns).await?].control.clone().unwrap();
                (ns, l)
            };
            let t1 = Instant::now();
            let mut wset = tokio::task::JoinSet::new();
            for t in 0..tasks {
                let n = ctrl.clone();
                wset.spawn(async move {
                    for i in 0..16usize {
                        let r = n
                            .request(Request::Write(Command::Prepare {
                                object: format!("wal/{label}-{t}-{i}"),
                                now: 0,
                            }))
                            .await
                            .unwrap();
                        assert!(matches!(r, ResponseBody::Write(Reply::Unit(Ok(())))));
                    }
                });
            }
            while let Some(r) = wset.join_next().await {
                r?;
            }
            let d = t1.elapsed();
            let ops = (tasks * 16) as f64;
            eprintln!(
                "BENCH {label} ({tasks} concurrent): {} ops in {d:.2?} ({:.0} ops/s)",
                tasks * 16,
                ops / d.as_secs_f64()
            );
            if cluster.is_empty() {
                node.shutdown().await;
                let _ = std::fs::remove_dir_all(&dir);
            } else {
                cleanup(&mut cluster).await;
            }
        }
        Ok(())
    }

    /// Regression for CE-17 (A1): an uncommitted RemoveNode in WAL that shrinks a multi-voter
    /// cluster down to a single voter MUST NOT be unilaterally committed/applied on restart.
    #[tokio::test]
    async fn uncommitted_self_shrink_does_not_auto_commit_on_restart() -> Result<()> {
        let dir = tmp_dir("ce17_restart");
        let peers = BTreeMap::from([
            (1u64, "http://127.0.0.1:19991".to_owned()),
            (2u64, "http://127.0.0.1:19992".to_owned()),
        ]);
        let cid = protocol::derive_cluster_id(&peers);
        {
            let mut store = storage::LocalStore::open(&dir, 1, Some(&cid), false)?;
            let shrunk = Membership::from_voters(peers.clone())
                .apply_change(1, &ConfChange::RemoveNode { node_id: 2 })?;
            store.append_entries(&[
                Arc::new(protocol::LogEntry {
                    index: 1,
                    term: 1,
                    payload: protocol::EntryPayload::ConfChange(shrunk),
                }),
                Arc::new(protocol::LogEntry {
                    index: 2,
                    term: 1,
                    payload: protocol::EntryPayload::Command(Box::new(cfg_cmd("uncommitted"))),
                }),
            ])?;
        }
        let node = NativeControl::open(NativeOptions {
            node_id: 1,
            self_url: peers[&1].clone(),
            peers,
            cluster_id: Some(cid),
            join_mode: false,
            follower_reads: false,
            data_dir: dir.clone(),
            internal_token: "ce17-test-token-123456".into(),
            internal_token_previous: None,
            snapshot_logs: DEFAULT_SNAPSHOT_LOGS,
            tls: None,
        })
        .await?;
        assert_eq!(node.progress().0, 0);
        assert!(!node.is_leader());
        node.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "benchmark"]
    async fn bench_native_hot_paths() -> Result<()> {
        use super::core::CoreInput;
        use axum::body::to_bytes;
        fn report(name: &str, n: u64, d: Duration) {
            eprintln!(
                "HOTPATH {name}: {n} ops in {d:.2?} ({:.2} ns/op, {:.0} ops/s)",
                d.as_nanos() as f64 / n as f64,
                n as f64 / d.as_secs_f64()
            );
        }
        let ok_app = |seq, m| {
            Ok(protocol::AppendResponse {
                term: 2,
                seq,
                success: true,
                match_index: m,
                ..Default::default()
            })
        };
        let ok_v = |term| {
            Ok(protocol::VoteResponse {
                term,
                vote_granted: true,
            })
        };
        let peers: BTreeMap<NodeId, String> = (1..=3)
            .map(|i| (i, format!("http://127.0.0.1:900{i}")))
            .collect();
        let (mut c, mut acts) = core::RaftCore::new(core::CoreInit {
            self_id: 1,
            self_url: peers[&1].clone(),
            cluster_id: Some("bench-cid".into()),
            base_membership: Membership::from_voters(peers),
            hard_state: protocol::HardState {
                current_term: 1,
                voted_for: Some(1),
            },
            initial_clock_ms: 1000,
            snapshot_logs: 1_000_000,
            now_ms: 1000,
            ..Default::default()
        });
        c.step(&mut acts, 2000, 0, CoreInput::ElectionTimeout);
        c.step(&mut acts, 2005, 0, CoreInput::VoteResp(true, 2, 2, ok_v(1)));
        c.step(
            &mut acts,
            2006,
            0,
            CoreInput::HardStateSaved(1, Ok((0, 0, true))),
        );
        c.step(
            &mut acts,
            2010,
            0,
            CoreInput::VoteResp(false, 2, 2, ok_v(2)),
        );
        c.step(&mut acts, 2011, 0, CoreInput::LocalWalFlushed(2, 1, 2011));
        c.step(
            &mut acts,
            2012,
            0,
            CoreInput::AppendResp(2, 2, 1, 2010, 1, ok_app(1, 1)),
        );
        c.step(&mut acts, 2012, 0, CoreInput::Applied(1, 2012));
        assert!(c.is_ready_leader());

        let (mut idx, mut seq, t) = (1u64, 10u64, Instant::now());
        for i in 0..50_000u64 {
            (idx, seq) = (idx + 1, seq + 1);
            let now = 2020 + (i / 100);
            let cmd = Command::Prepare {
                object: "wal/b".into(),
                now,
            };
            c.step(
                &mut acts,
                now,
                0,
                CoreInput::ProposeCommands(vec![(i + 1, cmd)], now),
            );
            c.step(&mut acts, now, 0, CoreInput::LocalWalFlushed(2, idx, now));
            c.step(
                &mut acts,
                now,
                0,
                CoreInput::AppendResp(2, 2, seq, now, idx, ok_app(seq, idx)),
            );
            c.step(&mut acts, now, 0, CoreInput::Applied(idx, now));
        }
        report("core_step", 50_000, t.elapsed());

        let t = Instant::now();
        for i in 0..200_000u64 {
            c.step(&mut acts, 3000 + i, 0, CoreInput::Applied(idx, 3000 + i));
        }
        report("core_on_applied", 200_000, t.elapsed());

        let dir = tmp_dir("hotpath");
        let node = NativeControl::open(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18301".into(),
            "hotpath-token-123456".into(),
        ))
        .await?;
        for s in 0..64usize {
            let _ = node
                .request(Request::Write(cfg_cmd(&format!("stream-{s:02}"))))
                .await?;
        }

        let t = Instant::now();
        for _ in 0..100_000u64 {
            node.ready().await?;
        }
        report("ready_probe", 100_000, t.elapsed());

        let t = Instant::now();
        for _ in 0..50_000u64 {
            let _ = node.request(Request::ClusterStatus).await?;
        }
        report("cluster_status", 50_000, t.elapsed());

        let t = Instant::now();
        for _ in 0..50_000u64 {
            assert!(node.render_metrics_body().is_some());
        }
        report("metrics_body_64s", 50_000, t.elapsed());

        let t = Instant::now();
        for _ in 0..2_000u64 {
            let r = metrics(State(node.clone())).await;
            assert!(
                r.status() == StatusCode::OK
                    && !to_bytes(r.into_body(), 1024 * 1024)
                        .await
                        .unwrap()
                        .is_empty()
            );
        }
        report("metrics_scrape_64s", 2_000, t.elapsed());

        let wdir = tmp_dir("wal_bench");
        let mut store = storage::LocalStore::open(&wdir, 1, Some("bench-wal"), false)?;
        let batch: Vec<_> = (1..=50_000u64)
            .map(|i| {
                Arc::new(protocol::LogEntry {
                    index: i,
                    term: if i <= 25_000 { 1 } else { 2 },
                    payload: protocol::EntryPayload::Noop,
                })
            })
            .collect();
        store.append_entries(&batch)?;

        let (mut acc, t) = (0u64, Instant::now());
        for i in 0..1_000_000u64 {
            acc = acc.wrapping_add(
                store
                    .term_at(1 + (i.wrapping_mul(2654435761) % 50_000))
                    .unwrap_or(0),
            );
        }
        std::hint::black_box(acc);
        report("wal_term_at_50k", 1_000_000, t.elapsed());

        let (mut fi, t) = (0u64, Instant::now());
        for i in 0..2_000u64 {
            fi = fi.wrapping_add(store.first_index_of_term(2, 49_001 + (i % 999)));
        }
        std::hint::black_box(fi);
        report("wal_first_index_of_term_25k", 2_000, t.elapsed());

        let (runs, _) = store.snapshot_terms_and_tail();
        let mem = core::MemLog::new(None, runs, Default::default(), Vec::new());
        let (mut li, t) = (0u64, Instant::now());
        for i in 0..1_000_000u64 {
            li = li.wrapping_add(mem.last_index_of_term(1 + (i & 1)).unwrap_or(0));
        }
        std::hint::black_box(li);
        report("mem_last_index_of_term_50k", 1_000_000, t.elapsed());

        let t = Instant::now();
        for _ in 0..1_000u64 {
            std::hint::black_box(store.snapshot_terms_and_tail());
        }
        report("store_handoff_50k", 1_000, t.elapsed());

        node.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&wdir);
        Ok(())
    }
}
