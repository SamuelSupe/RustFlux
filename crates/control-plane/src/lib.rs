mod manifest;
mod model;
mod rates;
mod snapshot_codec;
mod state;
mod store;
mod transport;
mod warm_pool;

pub use manifest::*;
pub use model::*;
pub use state::{checkpoint_key, compute_id, outbox_key, window_id};

use std::collections::BTreeMap;

use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use openraft::{BasicNode, Config as RaftConfig, Raft, SnapshotPolicy, storage::Adaptor};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time};

use crate::store::Store;
use crate::transport::Network;

const LEADER_HEADER: &str = "x-rustflux-leader";

openraft::declare_raft_types!(pub Config: D = Command, R = Reply, SnapshotData = tokio::fs::File);

#[derive(Clone)]
pub struct Control {
    raft: Raft<Config>,
    store: Store,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Request {
    Write(Command),
    Status(String),
    Isolation {
        stream: String,
        failure_id: u64,
    },
    CheckpointOrphans(Vec<String>),
    Admit {
        stream: String,
        key: Option<String>,
        digest: [u8; 32],
    },
}

#[derive(Debug, Deserialize, Serialize)]
pub enum ResponseBody {
    Write(Reply),
    Status(Box<Option<Status>>),
    Isolation(Box<Option<Isolation>>),
    CheckpointOrphans(Vec<String>),
    Admit(Outcome<Admission>),
}

impl Control {
    pub async fn open(
        path: &Path,
        id: u64,
        token: String,
        client: reqwest::Client,
    ) -> Result<Self> {
        let store = Store::open(path, id)?;
        let (log, machine) = Adaptor::new(store.clone());
        let snapshot_logs = std::env::var("RUSTFLUX_RAFT_SNAPSHOT_LOGS")
            .ok()
            .map(|value| value.parse::<u64>())
            .transpose()?
            .unwrap_or(2048);
        anyhow::ensure!(
            snapshot_logs >= 256,
            "RUSTFLUX_RAFT_SNAPSHOT_LOGS must be at least 256"
        );
        let config = RaftConfig {
            cluster_name: "rustflux".to_owned(),
            heartbeat_interval: 200,
            election_timeout_min: 800,
            election_timeout_max: 1500,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_logs),
            max_in_snapshot_log_to_keep: 128,
            snapshot_max_chunk_size: 256 * 1024,
            // The final chunk is acknowledged after decoding and persisting the snapshot.
            install_snapshot_timeout: 10_000,
            max_payload_entries: 64,
            ..Default::default()
        }
        .validate()?;
        let raft = Raft::new(
            id,
            Arc::new(config),
            Network { client, token },
            log,
            machine,
        )
        .await?;
        Ok(Self { raft, store })
    }

    pub async fn bootstrap(&self, members: BTreeMap<u64, String>) -> Result<()> {
        if !self.raft.is_initialized().await? {
            let members = members
                .into_iter()
                .map(|(id, addr)| (id, BasicNode::new(addr)))
                .collect::<BTreeMap<_, _>>();
            self.raft.initialize(members).await?;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        let _ = self.store.flush_committed();
        self.raft.shutdown().await?;
        self.store.flush_committed()?;
        Ok(())
    }

    /// Resolves when the local Raft core has stopped and can no longer serve requests.
    pub async fn wait_for_failure(&self) -> anyhow::Error {
        let mut metrics = self.raft.metrics();
        match metrics.wait_for(|state| state.running_state.is_err()).await {
            Ok(state) => state.running_state.as_ref().unwrap_err().clone().into(),
            Err(_) => anyhow!("Raft metrics channel closed"),
        }
    }

    pub fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        metrics.current_leader == Some(metrics.id)
    }

    fn leader_url(&self) -> Option<String> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        let leader = metrics.current_leader?;
        metrics
            .membership_config
            .membership()
            .get_node(&leader)
            .map(|node| node.addr.clone())
    }

    pub async fn reconcile(self, mut stop: watch::Receiver<bool>) {
        let mut interval = time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = interval.tick() => {}
            }
            let now = now_ms();
            if self.is_leader()
                && self
                    .store
                    .view(|catalog| catalog.needs_reconcile(now))
                    .await
            {
                tokio::select! {
                    _ = stop.changed() => break,
                    result = time::timeout(Duration::from_secs(2), self.raft.client_write(Command::Reconcile { now })) => {
                        if !matches!(result, Ok(Ok(_))) {
                            tracing::debug!(?result, "scheduling reconciliation will retry");
                        }
                    }
                }
            }
        }
    }

    pub async fn checkpoint_barrier(&self) -> Result<()> {
        let now = now_ms();
        if self.store.view(|catalog| catalog.checkpoint_due(now)).await {
            self.raft
                .client_write(Command::CheckpointBarrier { now, compact: true })
                .await?;
        }
        Ok(())
    }

    pub async fn pending_manifest_streams(&self) -> Vec<String> {
        self.store
            .view(|catalog| catalog.pending_manifest_streams())
            .await
    }

    pub async fn pending_manifest(&self, stream: &str) -> Option<Arc<Manifest>> {
        self.store
            .view(|catalog| catalog.pending_manifest(stream).cloned())
            .await
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/_control", post(request))
            .route("/_raft/append", post(append))
            .route("/_raft/vote", post(vote))
            .route("/_raft/snapshot", post(snapshot))
            .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
            .with_state(self.clone())
    }

    pub fn metrics_router(&self) -> Router {
        Router::new()
            .route("/_metrics", get(metrics))
            .with_state(self.clone())
    }

    pub async fn request(&self, request: Request) -> Result<ResponseBody> {
        if let Request::Write(mut command) = request {
            let now = now_ms();
            match &mut command {
                Command::Configure {
                    now: time,
                    check_pending_routes,
                    ..
                } => {
                    *time = Some(now);
                    *check_pending_routes = true;
                }
                Command::Rescale { now: time, .. } => {
                    *time = Some(now);
                }
                Command::Commit {
                    now: time, limits, ..
                } => {
                    *time = now;
                    *limits = CommitLimits::CURRENT;
                }
                Command::Prepare { now: time, .. }
                | Command::Claim { now: time, .. }
                | Command::Renew { now: time, .. }
                | Command::CompletePrefix { now: time, .. }
                | Command::Complete { now: time, .. }
                | Command::RecoverCompute { now: time, .. }
                | Command::RerouteDelivery { now: time, .. }
                | Command::AdvanceWatermark { now: time, .. }
                | Command::Warm { now: time, .. }
                | Command::Collect { now: time }
                | Command::Reconcile { now: time }
                | Command::CheckpointBarrier { now: time, .. } => *time = now,
                _ => {}
            }
            match command {
                Command::Claim {
                    lane, ref token, ..
                } if self.raft.current_leader().await == Some(self.raft.metrics().borrow().id) => {
                    if !self
                        .store
                        .view(|catalog| catalog.can_claim(lane, token, now))
                        .await
                    {
                        return Ok(ResponseBody::Write(Reply::Work(Box::new(None))));
                    }
                }
                Command::Collect { .. }
                    if self.raft.current_leader().await
                        == Some(self.raft.metrics().borrow().id)
                        && !self.store.view(|catalog| catalog.has_gc(now)).await =>
                {
                    return Ok(ResponseBody::Write(Reply::Garbage(Vec::new())));
                }
                _ => {}
            }
            let reply = self.raft.client_write(command).await?;
            return Ok(ResponseBody::Write(reply.data));
        }
        self.raft.ensure_linearizable().await?;
        Ok(self
            .store
            .view(|catalog| match request {
                Request::Status(stream) => {
                    ResponseBody::Status(Box::new(catalog.status(&stream, now_ms())))
                }
                Request::Isolation { stream, failure_id } => ResponseBody::Isolation(Box::new(
                    catalog.isolation(&stream, failure_id).cloned(),
                )),
                Request::CheckpointOrphans(objects) => {
                    ResponseBody::CheckpointOrphans(catalog.checkpoint_orphans(objects))
                }
                Request::Admit {
                    stream,
                    key,
                    digest,
                } => ResponseBody::Admit(catalog.admit(&stream, key.as_deref(), digest, now_ms())),
                Request::Write(_) => unreachable!(),
            })
            .await)
    }
}

async fn metrics(State(control): State<Control>) -> Response {
    match tokio::time::timeout(Duration::from_secs(2), control.raft.ensure_linearizable()).await {
        Ok(Ok(_)) => {
            let body = control.store.view(|catalog| {
                let now = now_ms();
                let demand = catalog.demand(now);
                let mut body = format!(
                concat!(
                    "# TYPE rustflux_worker_demand gauge\nrustflux_worker_demand{{lane=\"raw\"}} {}\n",
                    "rustflux_worker_demand{{lane=\"compute\"}} {}\n",
                    "# TYPE rustflux_warm_slots gauge\nrustflux_warm_slots {}\n",
                    "# TYPE rustflux_warm_pool_target gauge\nrustflux_warm_pool_target {}\n",
                ),
                demand.raw, demand.compute, demand.warm_slots, demand.warm_target
            );
                catalog.write_window_metrics(&mut body, now);
                body
            }).await;
            ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
        }
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn request(State(control): State<Control>, Json(req): Json<Request>) -> Response {
    match control.request(req).await {
        Ok(reply) => Json(reply).into_response(),
        Err(err) => {
            tracing::debug!(%err, "control request unavailable");
            let mut response = StatusCode::SERVICE_UNAVAILABLE.into_response();
            if let Some(leader) = control.leader_url()
                && let Ok(value) = header::HeaderValue::from_str(&leader)
            {
                response.headers_mut().insert(LEADER_HEADER, value);
            }
            response
        }
    }
}

async fn append(
    State(control): State<Control>,
    Json(req): Json<AppendEntriesRequest<Config>>,
) -> impl IntoResponse {
    Json(control.raft.append_entries(req).await)
}

async fn vote(
    State(control): State<Control>,
    Json(req): Json<VoteRequest<u64>>,
) -> impl IntoResponse {
    Json(control.raft.vote(req).await)
}

async fn snapshot(
    State(control): State<Control>,
    Json(req): Json<InstallSnapshotRequest<Config>>,
) -> impl IntoResponse {
    Json(control.raft.install_snapshot(req).await)
}

#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    http: reqwest::Client,
    urls: Vec<String>,
    token: String,
    preferred: AtomicUsize,
    local: Option<(String, Control)>,
}

impl Client {
    pub fn new(http: reqwest::Client, urls: Vec<String>, token: String) -> Self {
        assert!(
            !urls.is_empty(),
            "at least one control endpoint is required"
        );
        Self {
            inner: Arc::new(ClientInner {
                http,
                urls,
                token,
                preferred: AtomicUsize::new(0),
                local: None,
            }),
        }
    }

    pub fn use_local(&mut self, url: String, control: Control) {
        Arc::get_mut(&mut self.inner)
            .expect("configure client before sharing it")
            .local = Some((url, control));
    }

    pub async fn request(&self, request: Request) -> Result<ResponseBody> {
        let count = self.inner.urls.len();
        let start = self.inner.preferred.load(Ordering::Relaxed) % count;
        let mut tried = vec![false; count];
        let mut next = Some(start);
        let mut last = anyhow!("no control endpoint available");
        while let Some(index) = next {
            tried[index] = true;
            match self.send(&self.inner.urls[index], &request).await {
                Ok(response) => {
                    self.inner.preferred.store(index, Ordering::Relaxed);
                    return Ok(response);
                }
                Err((err, hint)) => {
                    last = err;
                    next = hint
                        .and_then(|leader| self.inner.urls.iter().position(|url| url == &leader))
                        .filter(|&leader_idx| !tried[leader_idx])
                        .or_else(|| {
                            (1..count)
                                .map(|offset| (start + offset) % count)
                                .find(|&candidate| !tried[candidate])
                        });
                }
            }
        }
        Err(last.context("Raft leader unavailable"))
    }

    async fn send(
        &self,
        base: &str,
        request: &Request,
    ) -> std::result::Result<ResponseBody, (anyhow::Error, Option<String>)> {
        let timeout = if matches!(request, Request::Write(Command::FinishRestore { .. })) {
            Duration::from_secs(60)
        } else {
            Duration::from_secs(2)
        };
        if let Some((url, control)) = &self.inner.local
            && base == url
        {
            return match tokio::time::timeout(timeout, control.request(request.clone())).await {
                Ok(Ok(response)) => Ok(response),
                Ok(Err(err)) => Err((err, control.leader_url())),
                Err(err) => Err((err.into(), control.leader_url())),
            };
        }
        let response = self
            .inner
            .http
            .post(format!("{base}/_control"))
            .bearer_auth(&self.inner.token)
            .timeout(timeout)
            .json(request)
            .send()
            .await
            .map_err(|err| (err.into(), None))?;
        let hint = response
            .headers()
            .get(LEADER_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let response = response
            .error_for_status()
            .map_err(|err| (err.into(), hint.clone()))?;
        response.json().await.map_err(|err| (err.into(), hint))
    }

    pub async fn write(&self, command: Command) -> Result<Reply> {
        match self.request(Request::Write(command)).await? {
            ResponseBody::Write(reply) => Ok(reply),
            _ => Err(anyhow!("unexpected control write reply")),
        }
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
