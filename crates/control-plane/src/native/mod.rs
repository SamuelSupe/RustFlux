mod consensus;
pub(crate) mod protocol;
mod storage;
mod transfer;

use std::collections::BTreeMap;
use std::path::PathBuf;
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
use tokio::sync::{oneshot, watch};
use tokio::time;

use consensus::{ConsensusHandle, ConsensusMsg, NativeError};
use protocol::{
    AppendRequest, HEADER_FORWARDED, HEADER_LEADER, NodeId, SnapshotChunkRequest, SnapshotMeta,
    VoteRequest,
};
use transfer::hex_decode_32;

use crate::{
    ClusterOverview, Command, GC_BATCH_LIMIT, Manifest, MetadataBackend, NativeClusterInfo, Reply,
    Request, ResponseBody, now_ms,
};

pub use protocol::DEFAULT_SNAPSHOT_LOGS;

#[derive(Clone, Debug)]
pub struct NativeOptions {
    pub node_id: NodeId,
    pub peers: BTreeMap<NodeId, String>,
    pub data_dir: PathBuf,
    pub internal_token: String,
    pub snapshot_logs: u64,
}

impl NativeOptions {
    pub fn single(data_dir: PathBuf, local_url: String, internal_token: String) -> Self {
        Self {
            node_id: 1,
            peers: BTreeMap::from([(1, local_url)]),
            data_dir,
            internal_token,
            snapshot_logs: DEFAULT_SNAPSHOT_LOGS,
        }
    }
}

const OVERVIEW_CACHE_TTL_MS: u64 = 250;

struct CachedOverview {
    last_applied: u64,
    snapshot_index: u64,
    term: u64,
    cached_at_ms: u64,
    overview: crate::SharedOverview,
}

#[derive(Clone)]
pub(crate) struct NativeControl {
    handle: Arc<ConsensusHandle>,
    overview_cache: Arc<RwLock<Option<CachedOverview>>>,
}

impl NativeControl {
    pub(crate) async fn open(options: NativeOptions) -> Result<Self> {
        let cfg = consensus::NativeConfig {
            node_id: options.node_id,
            peers: options.peers,
            data_dir: options.data_dir,
            internal_token: options.internal_token,
            snapshot_logs: options.snapshot_logs,
        };
        let handle = consensus::start(cfg).await?;
        Ok(Self {
            handle: Arc::new(handle),
            overview_cache: Arc::new(RwLock::new(None)),
        })
    }

    pub(crate) fn is_leader(&self) -> bool {
        self.handle.is_active_leader()
    }

    pub(crate) fn leader_url(&self) -> Option<String> {
        let view = self.handle.view.read().expect("leader view read");
        view.has_fresh_leader()
            .then(|| view.leader_url.clone())
            .flatten()
    }

    pub(crate) async fn ready(&self) -> Result<()> {
        let view = self.handle.view.read().expect("leader view read").clone();
        if view.is_active_leader() {
            return Ok(());
        }
        if view.has_fresh_leader()
            && let Some(leader) = view.leader_url
            && leader != self.handle.self_url
        {
            return Ok(());
        }
        Err(anyhow!("native metadata cluster has no active leader"))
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
            .map_err(|_| anyhow!("consensus actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("consensus actor dropped read barrier"))?
            .map_err(anyhow::Error::from)
    }

    async fn propose(&self, command: Command) -> Result<Reply> {
        // Lock-free multi-core fast-path for idle read-like commands under valid Leader lease:
        // avoids funneling idle worker Claim/Reconcile/Collect polls through ConsensusActor.
        if self.is_leader() {
            match &command {
                Command::Claim { lane, token, .. } => {
                    let guard = self.handle.applied.read().expect("applied read");
                    if !guard.catalog.can_claim(*lane, token, now_ms()) {
                        return Ok(Reply::Work(Box::new(None)));
                    }
                }
                Command::Reconcile { .. } => {
                    let guard = self.handle.applied.read().expect("applied read");
                    if !guard.catalog.needs_reconcile(now_ms()) {
                        return Ok(Reply::Unit(Ok(())));
                    }
                }
                Command::CheckpointBarrier { .. } => {
                    let guard = self.handle.applied.read().expect("applied read");
                    if !guard.catalog.checkpoint_due(now_ms()) {
                        return Ok(Reply::Unit(Ok(())));
                    }
                }
                Command::Collect { .. } => {
                    let guard = self.handle.applied.read().expect("applied read");
                    if !guard.catalog.needs_collect(now_ms()) {
                        return Ok(Reply::Garbage(Vec::new()));
                    }
                }
                _ => {}
            }
        }
        let (tx, rx) = oneshot::channel();
        self.handle
            .msg_tx
            .send(ConsensusMsg::Propose(consensus::Proposal {
                command,
                reply: tx,
            }))
            .await
            .map_err(|_| anyhow!("consensus actor stopped"))?;
        rx.await
            .map_err(|_| anyhow!("consensus actor dropped proposal"))?
            .map_err(anyhow::Error::from)
    }

    pub(crate) async fn collect_page(&self) -> Result<(Vec<String>, bool)> {
        if !self.is_leader() {
            return Ok((Vec::new(), false));
        }
        let needed = {
            let guard = self.handle.applied.read().expect("applied read");
            guard.catalog.needs_collect(now_ms())
        };
        if !needed {
            return Ok((Vec::new(), false));
        }
        let reply = self.propose(Command::Collect { now: 0 }).await?;
        let Reply::Garbage(keys) = reply else {
            anyhow::bail!("unexpected collect reply");
        };
        let due = {
            let guard = self.handle.applied.read().expect("applied read");
            guard.catalog.has_due_expirations(now_ms())
        };
        Ok((keys.clone(), due || keys.len() >= GC_BATCH_LIMIT))
    }

    pub(crate) async fn request(&self, request: Request) -> Result<ResponseBody> {
        match request {
            Request::Write(cmd) => Ok(ResponseBody::Write(self.propose(cmd).await?)),
            Request::Overview => {
                self.read_barrier(false).await?;
                let view = self.handle.view.read().expect("leader view read").clone();
                let guard = self.handle.applied.read().expect("applied read");
                let now = now_ms().max(guard.catalog.pg_clock());
                if let Some(cached) = self.overview_cache.read().expect("overview cache").as_ref()
                    && cached.last_applied == guard.last_applied
                    && cached.snapshot_index == guard.snapshot_index
                    && cached.term == view.term
                    && now.saturating_sub(cached.cached_at_ms) < OVERVIEW_CACHE_TTL_MS
                {
                    return Ok(ResponseBody::Overview(cached.overview.clone()));
                }
                let role = match view.role {
                    consensus::NodeRole::Leader => "leader",
                    consensus::NodeRole::Follower => "follower",
                    consensus::NodeRole::Candidate => "candidate",
                };
                let overview = crate::SharedOverview(Arc::new(ClusterOverview {
                    backend: MetadataBackend::Native,
                    clock_ms: now,
                    demand: guard.catalog.demand(now),
                    streams: guard.catalog.all_statuses(now),
                    native: Some(NativeClusterInfo {
                        node_id: self.handle.node_id,
                        role: role.to_owned(),
                        term: view.term,
                        leader_id: view.leader_id,
                        leader_url: view.leader_url,
                        peer_count: self.handle.peer_count,
                        last_applied: guard.last_applied,
                        snapshot_index: guard.snapshot_index,
                    }),
                }));
                let last_applied = guard.last_applied;
                let snapshot_index = guard.snapshot_index;
                drop(guard);
                *self.overview_cache.write().expect("overview cache write") =
                    Some(CachedOverview {
                        last_applied,
                        snapshot_index,
                        term: view.term,
                        cached_at_ms: now,
                        overview: overview.clone(),
                    });
                Ok(ResponseBody::Overview(overview))
            }
            Request::Pipeline(name) => {
                self.read_barrier(false).await?;
                let guard = self.handle.applied.read().expect("applied read");
                let pipeline = guard.catalog.pipeline(&name).cloned();
                Ok(ResponseBody::Pipeline(Box::new(pipeline)))
            }
            Request::Status(name) => {
                self.read_barrier(false).await?;
                let guard = self.handle.applied.read().expect("applied read");
                let status = guard.catalog.status(&name, now_ms());
                Ok(ResponseBody::Status(Box::new(status)))
            }
            Request::Isolations(stream) => {
                self.read_barrier(false).await?;
                let guard = self.handle.applied.read().expect("applied read");
                Ok(ResponseBody::Isolations(guard.catalog.isolations(&stream)))
            }
            Request::Isolation { stream, failure_id } => {
                self.read_barrier(false).await?;
                let guard = self.handle.applied.read().expect("applied read");
                let entry = guard.catalog.isolation(&stream, failure_id).cloned();
                Ok(ResponseBody::Isolation(Box::new(entry)))
            }
            Request::Admit {
                stream,
                key,
                digest,
            } => {
                self.read_barrier(false).await?;
                let guard = self.handle.applied.read().expect("applied read");
                let result = guard
                    .catalog
                    .admit(&stream, key.as_deref(), digest, now_ms());
                Ok(ResponseBody::Admit(result))
            }
            Request::CheckpointOrphans(objects) => {
                // Always verify fresh majority quorum before authorizing physical S3 deletion.
                self.read_barrier(true).await?;
                let guard = self.handle.applied.read().expect("applied read");
                Ok(ResponseBody::CheckpointOrphans(
                    guard.catalog.checkpoint_orphans(objects),
                ))
            }
        }
    }

    pub(crate) async fn handle_http_control(&self, headers: HeaderMap, body: Bytes) -> Response {
        let forwarded = headers.contains_key(HEADER_FORWARDED);
        if !self.is_leader() {
            if forwarded {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            if let Some(leader) = self.leader_url()
                && leader != self.handle.self_url
            {
                return match self.handle.transport.proxy_control(&leader, body).await {
                    Ok((status, resp_body)) => {
                        let mut response = (
                            status,
                            [(header::CONTENT_TYPE, "application/json")],
                            resp_body,
                        )
                            .into_response();
                        if status.is_success()
                            && let Ok(val) = HeaderValue::from_str(&leader)
                        {
                            response.headers_mut().insert(HEADER_LEADER, val);
                        }
                        response
                    }
                    Err(err) => {
                        tracing::debug!(%err, %leader, "standby proxy to leader failed");
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                };
            }
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }

        let req: Request = match serde_json::from_slice(&body) {
            Ok(req) => req,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        };
        match self.request(req).await {
            Ok(reply) => {
                let mut response = Json(reply).into_response();
                if let Ok(val) = HeaderValue::from_str(&self.handle.self_url) {
                    response.headers_mut().insert(HEADER_LEADER, val);
                }
                response
            }
            Err(err) => {
                if !forwarded
                    && let Some(NativeError::NotLeader(Some(leader))) =
                        err.downcast_ref::<NativeError>()
                    && leader != &self.handle.self_url
                    && let Ok((status, resp_body)) =
                        self.handle.transport.proxy_control(leader, body).await
                {
                    let mut response = (
                        status,
                        [(header::CONTENT_TYPE, "application/json")],
                        resp_body,
                    )
                        .into_response();
                    if status.is_success()
                        && let Ok(val) = HeaderValue::from_str(leader)
                    {
                        response.headers_mut().insert(HEADER_LEADER, val);
                    }
                    return response;
                }
                tracing::debug!(%err, "native control request unavailable");
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        }
    }

    pub(crate) fn internal_routes(&self) -> Router {
        Router::new()
            .route("/_meta/vote", post(handle_vote))
            .route("/_meta/append", post(handle_append))
            .route("/_meta/snapshot", post(handle_snapshot))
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
        let guard = self.handle.applied.read().expect("applied read");
        (guard.last_applied, guard.snapshot_index)
    }

    pub(crate) async fn reconcile(self, mut stop: watch::Receiver<bool>) {
        let mut interval = time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = interval.tick() => {}
            }
            if !self.is_leader() {
                continue;
            }
            let due = {
                let guard = self.handle.applied.read().expect("applied read");
                guard.catalog.needs_reconcile(now_ms())
            };
            if due && let Err(err) = self.propose(Command::Reconcile { now: 0 }).await {
                tracing::debug!(%err, "native reconcile will retry");
            }
        }
    }

    pub(crate) async fn checkpoint_barrier(&self) -> Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let due = {
            let guard = self.handle.applied.read().expect("applied read");
            guard.catalog.checkpoint_due(now_ms())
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
        let guard = self.handle.applied.read().expect("applied read");
        Ok(guard.catalog.pending_manifest_streams())
    }

    pub(crate) async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        self.read_barrier(false).await?;
        let guard = self.handle.applied.read().expect("applied read");
        Ok(guard.catalog.pending_manifest(stream).cloned())
    }
}

async fn handle_vote(
    State(control): State<NativeControl>,
    Json(req): Json<VoteRequest>,
) -> Response {
    let (tx, rx) = oneshot::channel();
    if control
        .handle
        .msg_tx
        .send(ConsensusMsg::Vote(req, tx))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(resp) => Json(resp).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn handle_append(
    State(control): State<NativeControl>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let req: AppendRequest = if headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("zstd"))
    {
        let decoded = match wal_format::zstd_decompress(&body, 64 * 1024 * 1024) {
            Ok(bytes) => bytes,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        };
        match serde_json::from_slice(&decoded) {
            Ok(req) => req,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    } else {
        match serde_json::from_slice(&body) {
            Ok(req) => req,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    };
    let (tx, rx) = oneshot::channel();
    if control
        .handle
        .msg_tx
        .send(ConsensusMsg::Append(req, tx))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(resp) => Json(resp).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn handle_snapshot(
    State(control): State<NativeControl>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let parse_req = || -> Result<SnapshotChunkRequest> {
        let header_str = |name: &'static str| -> Result<&str> {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .with_context(|| format!("missing header {name}"))
        };
        Ok(SnapshotChunkRequest {
            cluster_id: header_str("x-meta-cluster")?.to_owned(),
            term: header_str("x-meta-term")?.parse()?,
            leader_id: header_str("x-meta-leader-id")?.parse()?,
            leader_url: header_str("x-meta-leader-url")?.to_owned(),
            meta: SnapshotMeta {
                last_included_index: header_str("x-meta-snap-index")?.parse()?,
                last_included_term: header_str("x-meta-snap-term")?.parse()?,
                size: header_str("x-meta-snap-size")?.parse()?,
                sha256: hex_decode_32(header_str("x-meta-snap-sha256")?)?,
            },
            offset: header_str("x-meta-offset")?.parse()?,
            data: body.to_vec(),
            done: header_str("x-meta-done")? == "1",
        })
    };
    let req = match parse_req() {
        Ok(req) => req,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let (tx, rx) = oneshot::channel();
    if control
        .handle
        .msg_tx
        .send(ConsensusMsg::SnapshotChunk(req, tx))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(resp) => Json(resp).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn metrics(State(control): State<NativeControl>) -> Response {
    let (body, ok) = {
        let view = control
            .handle
            .view
            .read()
            .expect("leader view read")
            .clone();
        let leader = view.is_active_leader();
        let guard = control.handle.applied.read().expect("applied read");
        let now = now_ms().max(guard.catalog.pg_clock());
        let demand = guard.catalog.demand(now);
        let mut body = format!(
            concat!(
                "# TYPE rustflux_worker_demand gauge\n",
                "rustflux_worker_demand{{lane=\"raw\"}} {}\nrustflux_worker_demand{{lane=\"compute\"}} {}\n",
                "# TYPE rustflux_warm_slots gauge\nrustflux_warm_slots {}\n",
                "# TYPE rustflux_warm_pool_target gauge\nrustflux_warm_pool_target {}\n",
                "# TYPE rustflux_maintenance_leader gauge\nrustflux_maintenance_leader {}\n",
                "# TYPE rustflux_native_term gauge\nrustflux_native_term {}\n",
                "# TYPE rustflux_native_applied_index gauge\nrustflux_native_applied_index {}\n",
                "# TYPE rustflux_native_snapshot_index gauge\nrustflux_native_snapshot_index {}\n",
            ),
            demand.raw,
            demand.compute,
            demand.warm_slots,
            demand.warm_target,
            u8::from(leader),
            view.term,
            guard.last_applied,
            guard.snapshot_index,
        );
        guard.catalog.write_window_metrics(&mut body, now);
        (body, leader || view.has_fresh_leader())
    };
    if ok {
        ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
    } else {
        StatusCode::SERVICE_UNAVAILABLE.into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Admission, Client, Control, Lane, Part, Pipeline, Sink};

    fn test_pipeline() -> Pipeline {
        Pipeline {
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

    #[tokio::test]
    async fn single_node_persists_catalog_across_restart() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("rf_single_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let token = "test-internal-token-123456";
        let url = "http://127.0.0.1:18080".to_owned();

        {
            let node = Control::open_native(NativeOptions::single(
                dir.clone(),
                url.clone(),
                token.into(),
            ))
            .await?;
            assert!(node.is_leader());
            assert!(node.ready().await.is_ok());

            let ResponseBody::Write(Reply::Pipeline(view)) = node
                .request(Request::Write(Command::Configure {
                    stream: "logs".into(),
                    pipeline: Box::new(test_pipeline()),
                    now: None,
                    check_pending_routes: true,
                }))
                .await?
            else {
                anyhow::bail!("configure failed");
            };
            let Ok(view) = *view else {
                anyhow::bail!("configure returned problem");
            };
            assert_eq!(view.revision, 1);

            let wal = format!("wal/{}", uuid::Uuid::now_v7());
            assert!(matches!(
                node.request(Request::Write(Command::Prepare {
                    object: wal.clone(),
                    now: 0,
                }))
                .await?,
                ResponseBody::Write(Reply::Unit(Ok(())))
            ));
            let ResponseBody::Write(Reply::Commit(Ok(receipts))) = node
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
            assert_eq!(receipts[0].as_ref().unwrap().seq_end, 3);
        }

        // Brief yield so consensus actor drop releases the directory lock cleanly.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let reopened =
            Control::open_native(NativeOptions::single(dir.clone(), url, token.into())).await?;
        assert!(reopened.is_leader());
        let ResponseBody::Status(status) = reopened.request(Request::Status("logs".into())).await?
        else {
            anyhow::bail!("expected status");
        };
        assert_eq!(status.context("missing stream")?.high_watermark, 3);
        let ResponseBody::Admit(Ok(Admission::Duplicate(dup))) = reopened
            .request(Request::Admit {
                stream: "logs".into(),
                key: Some("k-1".into()),
                digest: [7u8; 32],
            })
            .await?
        else {
            anyhow::bail!("expected persisted duplicate receipt");
        };
        assert_eq!(dup.seq_end, 3);

        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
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
            token: &str,
            snap_logs: u64,
        ) -> Result<()> {
            let control = Control::open_native(NativeOptions {
                node_id: self.id,
                peers: peers.clone(),
                data_dir: self.dir.clone(),
                internal_token: token.to_owned(),
                snapshot_logs: snap_logs,
            })
            .await?;
            let router = control.router().merge(control.metrics_router());
            let listener = tokio::net::TcpListener::bind(self.addr).await?;
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            });
            self.control = Some(control);
            self.server = Some(server);
            Ok(())
        }

        fn stop(&mut self) {
            if let Some(srv) = self.server.take() {
                srv.abort();
            }
            self.control = None;
        }
    }

    async fn spawn_3node(
        name: &str,
        snap_logs: u64,
    ) -> Result<(Vec<ClusterNode>, BTreeMap<NodeId, String>, String)> {
        let token = "native-cluster-test-token-123456".to_owned();
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(std::net::TcpListener::bind("127.0.0.1:0")?);
        }
        let addrs: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        drop(listeners);

        let mut peers = BTreeMap::new();
        let mut nodes = Vec::new();
        for (idx, addr) in addrs.into_iter().enumerate() {
            let id = (idx + 1) as u64;
            let url = format!("http://{addr}");
            peers.insert(id, url.clone());
            let dir =
                std::env::temp_dir().join(format!("rf_{name}_n{id}_{}", uuid::Uuid::now_v7()));
            std::fs::create_dir_all(&dir)?;
            nodes.push(ClusterNode {
                id,
                addr,
                url,
                dir,
                control: None,
                server: None,
            });
        }
        for node in &mut nodes {
            node.start(&peers, &token, snap_logs).await?;
        }
        Ok((nodes, peers, token))
    }

    async fn wait_leader(nodes: &[ClusterNode]) -> Result<usize> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(pos) = nodes
                .iter()
                .position(|n| n.control.as_ref().is_some_and(Control::is_leader))
            {
                return Ok(pos);
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("timed out waiting for native leader election");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn three_node_cluster_elects_proxies_replicates_and_fails_over() -> Result<()> {
        let (mut nodes, peers, token) = spawn_3node("failover", DEFAULT_SNAPSHOT_LOGS).await?;
        let leader_idx = wait_leader(&nodes).await?;
        let follower_idx = (leader_idx + 1) % 3;
        let leader_url = nodes[leader_idx].url.clone();
        let follower_url = nodes[follower_idx].url.clone();

        // Wait briefly for the follower to observe leader_url via heartbeat.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while nodes[follower_idx]
            .control
            .as_ref()
            .unwrap()
            .ready()
            .await
            .is_err()
        {
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("follower never became ready");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let http = reqwest::Client::new();
        // 1. Send Configure directly to the Follower: must transparently proxy to Leader and emit X-RustFlux-Leader.
        let cfg_req = Request::Write(Command::Configure {
            stream: "orders".into(),
            pipeline: Box::new(test_pipeline()),
            now: None,
            check_pending_routes: true,
        });
        let resp = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .json(&cfg_req)
            .send()
            .await?;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(HEADER_LEADER)
                .and_then(|v| v.to_str().ok()),
            Some(leader_url.as_str())
        );
        let body: ResponseBody = resp.json().await?;
        assert!(matches!(
            body,
            ResponseBody::Write(Reply::Pipeline(ref view))
                if matches!(view.as_ref(), Ok(v) if v.revision == 1)
        ));

        // 2. Single-hop forwarding guard: Follower MUST reject requests already marked forwarded.
        let loop_resp = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .header(HEADER_FORWARDED, "1")
            .json(&Request::Status("orders".into()))
            .send()
            .await?;
        assert_eq!(loop_resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

        // 3. Use Client across all 3 URLs for Prepare, Commit, Claim, Renew, Complete, and CheckpointOrphans.
        let client = Client::new(
            http.clone(),
            peers.values().cloned().collect(),
            token.clone(),
        );
        let wal1 = format!("wal/{}", uuid::Uuid::now_v7());
        assert!(matches!(
            client
                .write(Command::Prepare {
                    object: wal1.clone(),
                    now: 0
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        let Reply::Commit(Ok(receipts)) = client
            .write(Command::Commit {
                object: wal1.clone(),
                parts: vec![test_part("orders", "k-1")],
                now: 0,
                limits: Default::default(),
            })
            .await?
        else {
            anyhow::bail!("commit failed");
        };
        assert_eq!(receipts[0].as_ref().unwrap().seq_end, 3);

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
            anyhow::bail!("claim failed");
        };
        let work = work.context("expected leased work")?;
        assert!(matches!(
            client
                .write(Command::Renew {
                    work: (&work).into(),
                    now: 0
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        // CheckpointOrphans exercises the ReadIndex quorum barrier.
        let ResponseBody::CheckpointOrphans(orphans) = client
            .request(Request::CheckpointOrphans(vec![wal1.clone()]))
            .await?
        else {
            anyhow::bail!("expected orphans response");
        };
        assert!(orphans.is_empty());

        // 4. Kill the active Leader and confirm automatic failover & zero data loss!
        nodes[leader_idx].stop();
        let new_leader_idx = wait_leader(&nodes).await?;
        assert_ne!(new_leader_idx, leader_idx);

        // Verify previous commit and receipt survived failover, and new writes commit on 2/3 quorum.
        let ResponseBody::Admit(Ok(Admission::Duplicate(dup))) = client
            .request(Request::Admit {
                stream: "orders".into(),
                key: Some("k-1".into()),
                digest: [7u8; 32],
            })
            .await?
        else {
            anyhow::bail!("receipt lost across failover");
        };
        assert_eq!(dup.seq_end, 3);

        assert!(matches!(
            client
                .write(Command::Complete {
                    work: (&work).into(),
                    now: 0,
                    success: true,
                    checkpoint: None,
                    state_limit: None,
                    failure: None,
                })
                .await?,
            Reply::Unit(Ok(()))
        ));

        let ResponseBody::Status(status) = client.request(Request::Status("orders".into())).await?
        else {
            anyhow::bail!("expected status");
        };
        let status = status.context("missing orders status")?;
        assert_eq!((status.high_watermark, status.raw_cursor), (3, 3));

        for node in &mut nodes {
            node.stop();
            let _ = std::fs::remove_dir_all(&node.dir);
        }
        Ok(())
    }

    #[tokio::test]
    async fn lagging_follower_catches_up_via_chunked_snapshot() -> Result<()> {
        let (mut nodes, peers, token) = spawn_3node("snap_catchup", 128).await?;
        let leader_idx = wait_leader(&nodes).await?;
        let lagging_idx = (leader_idx + 2) % 3;
        let survivor_idx = (leader_idx + 1) % 3;

        // Take Node `lagging_idx` offline before committing enough ops to trigger compaction.
        nodes[lagging_idx].stop();
        let client = Client::new(
            reqwest::Client::new(),
            vec![
                nodes[leader_idx].url.clone(),
                nodes[survivor_idx].url.clone(),
            ],
            token.clone(),
        );
        assert!(matches!(
            client
                .write(Command::Configure {
                    stream: "metrics".into(),
                    pipeline: Box::new(test_pipeline()),
                    now: None,
                    check_pending_routes: true,
                })
                .await?,
            Reply::Pipeline(ref view) if view.is_ok()
        ));
        for i in 0..140u64 {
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
            let Reply::Commit(Ok(res)) = client
                .write(Command::Commit {
                    object: wal,
                    parts: vec![test_part("metrics", &format!("k-{i}"))],
                    now: 0,
                    limits: Default::default(),
                })
                .await?
            else {
                anyhow::bail!("commit {i} failed");
            };
            assert!(res[0].is_ok());
        }

        // Wait briefly for the leader's second compaction snapshot to finish and prune segment 1.
        let compact_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while nodes[leader_idx]
            .control
            .as_ref()
            .and_then(Control::native_progress)
            .is_none_or(|(_, snap)| snap < 256)
        {
            if tokio::time::Instant::now() >= compact_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Bring lagging node back online and wait for it to install the chunked snapshot and catch up.
        nodes[lagging_idx].start(&peers, &token, 128).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut observed_snap = 0u64;
        loop {
            if let Some((applied, snap)) = nodes[lagging_idx]
                .control
                .as_ref()
                .and_then(Control::native_progress)
            {
                observed_snap = snap;
                if applied >= 280 && snap >= 128 {
                    break;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!(
                    "lagging follower failed to catch up via chunked snapshot (snap={observed_snap})"
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Kill the original leader and verify the recovered node participates cleanly.
        nodes[leader_idx].stop();
        let new_leader = wait_leader(&nodes).await?;
        assert!(new_leader == survivor_idx || new_leader == lagging_idx);

        let verify_client = Client::new(
            reqwest::Client::new(),
            vec![
                nodes[survivor_idx].url.clone(),
                nodes[lagging_idx].url.clone(),
            ],
            token,
        );
        let ResponseBody::Status(status) = verify_client
            .request(Request::Status("metrics".into()))
            .await?
        else {
            anyhow::bail!("expected status");
        };
        assert_eq!(status.context("missing stream")?.high_watermark, 140 * 3);

        for node in &mut nodes {
            node.stop();
            let _ = std::fs::remove_dir_all(&node.dir);
        }
        Ok(())
    }

    #[tokio::test]
    async fn idle_collect_skips_wal_writes() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("rf_idle_gc_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let node = Control::open_native(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18089".into(),
            "test-idle-gc-token-123456".into(),
        ))
        .await?;
        let ResponseBody::Write(Reply::Pipeline(view)) = node
            .request(Request::Write(Command::Configure {
                stream: "logs".into(),
                pipeline: Box::new(test_pipeline()),
                now: None,
                check_pending_routes: true,
            }))
            .await?
        else {
            anyhow::bail!("configure failed");
        };
        assert!(view.is_ok());

        let (applied_before, _) = node.native_progress().context("native progress")?;
        for _ in 0..5 {
            let (keys, more) = node.collect_page().await?;
            assert!(keys.is_empty() && !more);
        }
        let (applied_after, _) = node.native_progress().context("native progress")?;
        assert_eq!(
            applied_after, applied_before,
            "idle collect_page must not append to WAL"
        );

        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn empty_heartbeat_does_not_commit_uncommitted_follower_suffix() -> Result<()> {
        use protocol::{AppendResponse, EntryPayload, LogEntry, derive_cluster_id};

        let token = "raft-rule5-test-token-123456".to_owned();
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        drop(listener);
        let url_2 = format!("http://{addr}");
        let peers = BTreeMap::from([
            (1u64, "http://127.0.0.1:1".to_owned()),
            (2u64, url_2.clone()),
            (3u64, "http://127.0.0.1:2".to_owned()),
        ]);
        let cluster_id = derive_cluster_id(&peers);
        let dir = std::env::temp_dir().join(format!("rf_rule5_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;

        let mut node = ClusterNode {
            id: 2,
            addr,
            url: url_2.clone(),
            dir: dir.clone(),
            control: None,
            server: None,
        };
        node.start(&peers, &token, DEFAULT_SNAPSHOT_LOGS).await?;

        let http = reqwest::Client::new();
        // Append entries 1 and 2 from term 1, committing ONLY index 1 (index 2 stays uncommitted).
        let append1 = AppendRequest {
            cluster_id: cluster_id.clone(),
            term: 1,
            leader_id: 1,
            leader_url: peers[&1].clone(),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![
                Arc::new(LogEntry {
                    index: 1,
                    term: 1,
                    payload: EntryPayload::Noop,
                }),
                Arc::new(LogEntry {
                    index: 2,
                    term: 1,
                    payload: EntryPayload::Command(Box::new(Command::Configure {
                        stream: "uncommitted".into(),
                        pipeline: Box::new(test_pipeline()),
                        now: Some(100),
                        check_pending_routes: true,
                    })),
                }),
            ],
            leader_commit: 1,
        };
        let resp1: AppendResponse = http
            .post(format!("{url_2}/_meta/append"))
            .bearer_auth(&token)
            .json(&append1)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(resp1.success);
        assert_eq!(resp1.match_index, 2);
        assert_eq!(
            node.control.as_ref().unwrap().native_progress(),
            Some((1, 0))
        );

        // New leader in term 2 sends an empty heartbeat anchored at prev_log_index=1 with
        // leader_commit=2. Per Raft §5.3 Rule 5, the follower MUST report match_index=1 and MUST
        // NOT commit/apply its stale uncommitted term-1 entry at index 2.
        let hb = AppendRequest {
            cluster_id,
            term: 2,
            leader_id: 3,
            leader_url: peers[&3].clone(),
            prev_log_index: 1,
            prev_log_term: 1,
            entries: Vec::new(),
            leader_commit: 2,
        };
        let resp2: AppendResponse = http
            .post(format!("{url_2}/_meta/append"))
            .bearer_auth(&token)
            .json(&hb)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(resp2.success);
        assert_eq!(resp2.match_index, 1);
        assert_eq!(
            node.control.as_ref().unwrap().native_progress(),
            Some((1, 0)),
            "empty heartbeat must never commit an unverified local suffix"
        );

        node.stop();
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn leader_steps_down_on_quorum_loss_and_fails_stalled_writes() -> Result<()> {
        let (mut nodes, _peers, _token) = spawn_3node("quorum_loss", DEFAULT_SNAPSHOT_LOGS).await?;
        let leader_idx = wait_leader(&nodes).await?;
        let follower_a = (leader_idx + 1) % 3;
        let follower_b = (leader_idx + 2) % 3;

        // Partition the leader from the entire cluster by stopping both followers.
        nodes[follower_a].stop();
        nodes[follower_b].stop();

        let leader_ctrl = nodes[leader_idx].control.clone().unwrap();
        let stalled_write = tokio::spawn({
            let ctrl = leader_ctrl.clone();
            async move {
                ctrl.request(Request::Write(Command::Configure {
                    stream: "stalled".into(),
                    pipeline: Box::new(test_pipeline()),
                    now: None,
                    check_pending_routes: true,
                }))
                .await
            }
        });

        // Check-Quorum must step down the partitioned leader promptly (< 3s) and reject the
        // stalled write without hanging for the 65s HTTP timeout.
        let write_res = tokio::time::timeout(Duration::from_secs(3), stalled_write)
            .await
            .context("stalled write hung instead of failing fast on quorum loss")??;
        assert!(write_res.is_err());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while leader_ctrl.is_leader() || leader_ctrl.ready().await.is_ok() {
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("partitioned leader failed to step down and drop readiness");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        for node in &mut nodes {
            node.stop();
            let _ = std::fs::remove_dir_all(&node.dir);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "benchmark"]
    async fn bench_native_idle_claim_and_writes() -> Result<()> {
        // 1. Single-node idle Claim concurrency (64 tasks x 1000 claims = 64,000 claims)
        let dir = std::env::temp_dir().join(format!("rf_bench_single_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let node = Control::open_native(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18201".into(),
            "bench-token-123456".into(),
        ))
        .await?;
        let _ = node
            .request(Request::Write(Command::Configure {
                stream: "logs".into(),
                pipeline: Box::new(test_pipeline()),
                now: None,
                check_pending_routes: true,
            }))
            .await?;

        let t0 = std::time::Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for w in 0..64usize {
            let n = node.clone();
            set.spawn(async move {
                let tok = format!("w-{w}");
                for _ in 0..1000 {
                    let res = n
                        .request(Request::Write(Command::Claim {
                            lane: Lane::Raw,
                            token: tok.clone(),
                            now: 0,
                            renewable: true,
                            batch: true,
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(res, ResponseBody::Write(Reply::Work(w)) if w.is_none()));
                }
            });
        }
        while let Some(res) = set.join_next().await {
            res?;
        }
        let dt_idle = t0.elapsed();
        eprintln!(
            "BENCH native_idle_claim (64 tasks): 64000 ops in {:.2?} ({:.0} ops/s)",
            dt_idle,
            64_000.0 / dt_idle.as_secs_f64()
        );

        // 2. Single-node durable concurrent writes (256 tasks x 16 = 4,096 durable Prepare writes)
        let t1 = std::time::Instant::now();
        let mut wset = tokio::task::JoinSet::new();
        for t in 0..256usize {
            let n = node.clone();
            wset.spawn(async move {
                for i in 0..16usize {
                    let res = n
                        .request(Request::Write(Command::Prepare {
                            object: format!("wal/bench-s-{t}-{i}"),
                            now: 0,
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(res, ResponseBody::Write(Reply::Unit(Ok(())))));
                }
            });
        }
        while let Some(res) = wset.join_next().await {
            res?;
        }
        let dt_single = t1.elapsed();
        eprintln!(
            "BENCH native_single_writes (256 concurrent): 4096 durable ops in {:.2?} ({:.0} ops/s)",
            dt_single,
            4096.0 / dt_single.as_secs_f64()
        );
        drop(node);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = std::fs::remove_dir_all(&dir);

        // 3. 3-node local-PVC cluster durable concurrent writes (128 tasks x 16 = 2,048 quorum writes)
        let (mut nodes, _peers, _token) = spawn_3node("bench3", DEFAULT_SNAPSHOT_LOGS).await?;
        let leader_idx = wait_leader(&nodes).await?;
        let leader = nodes[leader_idx].control.clone().unwrap();
        let t2 = std::time::Instant::now();
        let mut cset = tokio::task::JoinSet::new();
        for t in 0..128usize {
            let n = leader.clone();
            cset.spawn(async move {
                for i in 0..16usize {
                    let res = n
                        .request(Request::Write(Command::Prepare {
                            object: format!("wal/bench-3-{t}-{i}"),
                            now: 0,
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(res, ResponseBody::Write(Reply::Unit(Ok(())))));
                }
            });
        }
        while let Some(res) = cset.join_next().await {
            res?;
        }
        let dt_cluster = t2.elapsed();
        eprintln!(
            "BENCH native_3node_writes (128 concurrent): 2048 quorum ops in {:.2?} ({:.0} ops/s)",
            dt_cluster,
            2048.0 / dt_cluster.as_secs_f64()
        );
        for node in &mut nodes {
            node.stop();
            let _ = std::fs::remove_dir_all(&node.dir);
        }
        Ok(())
    }

    #[tokio::test]
    async fn overview_pipeline_and_isolations_work_on_native_and_via_follower_proxy() -> Result<()>
    {
        let (mut nodes, _peers, token) =
            spawn_3node("console_reads", DEFAULT_SNAPSHOT_LOGS).await?;
        let leader_idx = wait_leader(&nodes).await?;
        let follower_idx = (leader_idx + 1) % 3;
        let follower_url = nodes[follower_idx].url.clone();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while nodes[follower_idx]
            .control
            .as_ref()
            .unwrap()
            .ready()
            .await
            .is_err()
        {
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("follower never became ready");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let leader = nodes[leader_idx].control.as_ref().unwrap();
        let ResponseBody::Write(Reply::Pipeline(view)) = leader
            .request(Request::Write(Command::Configure {
                stream: "events".into(),
                pipeline: Box::new(test_pipeline()),
                now: None,
                check_pending_routes: true,
            }))
            .await?
        else {
            anyhow::bail!("configure failed");
        };
        assert_eq!((*view).unwrap().revision, 1);

        let http = reqwest::Client::new();
        let overview_resp: ResponseBody = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .json(&Request::Overview)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let ResponseBody::Overview(overview) = overview_resp else {
            anyhow::bail!("expected overview response");
        };
        assert_eq!(overview.backend, MetadataBackend::Native);
        assert_eq!(overview.streams.len(), 1);
        assert_eq!(overview.streams[0].stream_id, "events");
        let native = overview
            .native
            .as_ref()
            .context("expected native cluster info")?;
        assert_eq!(native.role, "leader");
        assert_eq!(native.peer_count, 3);
        assert!(native.last_applied >= 1);

        let pipe_resp: ResponseBody = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .json(&Request::Pipeline("events".into()))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let ResponseBody::Pipeline(pipe) = pipe_resp else {
            anyhow::bail!("expected pipeline response");
        };
        let pipe = (*pipe).context("missing configured pipeline")?;
        assert_eq!(pipe.revision, 1);
        assert_eq!(pipe.pipeline.shards, 1);

        let iso_resp: ResponseBody = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .json(&Request::Isolations("events".into()))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(matches!(iso_resp, ResponseBody::Isolations(Some(items)) if items.is_empty()));

        let missing_resp: ResponseBody = http
            .post(format!("{follower_url}/_control"))
            .bearer_auth(&token)
            .json(&Request::Isolations("unknown".into()))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(matches!(missing_resp, ResponseBody::Isolations(None)));

        for node in &mut nodes {
            node.stop();
            let _ = std::fs::remove_dir_all(&node.dir);
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "benchmark"]
    async fn bench_native_overview_64x64_uncached_vs_cached() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("rf_bench_ov_{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        let ctrl = NativeControl::open(NativeOptions::single(
            dir.clone(),
            "http://127.0.0.1:18099".into(),
            "bench-token-123456".into(),
        ))
        .await?;

        let pipe = Pipeline {
            shards: 64,
            parallelism: 8,
            autoscale: true,
            idle_suspend_ms: None,
            max_backlog_bytes: 20 * 1024 * 1024 * 1024,
            window_budget: Default::default(),
            max_state_bytes: crate::default_state_bytes(),
            raw: Some(Sink::Object {
                prefix: "raw".into(),
            }),
            compute: Some(crate::Compute {
                sink: Sink::Object {
                    prefix: "agg".into(),
                },
                sql: "SELECT count(*) FROM input".into(),
                schema: serde_json::Value::Null,
                window_ms: Some(60_000),
                event_time: true,
                global_window: false,
                stages: Vec::new(),
                inputs: Default::default(),
                incremental: None,
            }),
        };
        for i in 0..64 {
            let stream = format!("stream-{i:02}");
            ctrl.request(Request::Write(Command::Configure {
                stream: stream.clone(),
                pipeline: Box::new(pipe.clone()),
                now: None,
                check_pending_routes: true,
            }))
            .await?;
            // Commit 32 distinct event-time windows across 32 shards per stream (2,048 open windows total!)
            let wal = format!("wal/bench-{i}");
            ctrl.request(Request::Write(Command::Prepare {
                object: wal.clone(),
                now: 0,
            }))
            .await?;
            let parts: Vec<Part> = (0..32u16)
                .map(|shard| Part {
                    stream: stream.clone(),
                    revision: 1,
                    shard,
                    batch_id: format!("b-{i}-{shard}"),
                    idem: None,
                    digest: [i as u8; 32],
                    records: 10,
                    content_type: wal_format::NDJSON.into(),
                    schema_version: None,
                    event_time_ms: Some(1_700_000_000_000 + u64::from(shard) * 60_000),
                    source: None,
                    partition: None,
                    relay: None,
                    frame: wal_format::Frame {
                        offset: 8,
                        length: 64,
                        original_len: 128,
                        sha256: [1; 32],
                    },
                })
                .collect();
            ctrl.request(Request::Write(Command::Commit {
                object: wal,
                parts,
                now: 0,
                limits: Default::default(),
            }))
            .await?;
        }

        let iters = 200usize;
        // Baseline: uncached full catalog scan (demand + all_statuses)
        let t_uncached = std::time::Instant::now();
        for _ in 0..iters {
            let guard = ctrl.handle.applied.read().expect("applied read");
            let now = now_ms().max(guard.catalog.pg_clock());
            let _d = guard.catalog.demand(now);
            let _s = guard.catalog.all_statuses(now);
        }
        let dt_uncached = t_uncached.elapsed();

        // Warm up cache
        let _ = ctrl.request(Request::Overview).await?;
        let t_cached = std::time::Instant::now();
        for _ in 0..iters {
            let _ = ctrl.request(Request::Overview).await?;
        }
        let dt_cached = t_cached.elapsed();

        eprintln!(
            "BENCH native_overview (64 streams x 64 shards, 2048 open windows, {} iters): uncached={:.2?} ({:.1} us/op), cached={:.2?} ({:.1} us/op), speedup={:.1}x",
            iters,
            dt_uncached,
            dt_uncached.as_secs_f64() * 1e6 / iters as f64,
            dt_cached,
            dt_cached.as_secs_f64() * 1e6 / iters as f64,
            dt_uncached.as_secs_f64() / dt_cached.as_secs_f64(),
        );
        drop(ctrl);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
