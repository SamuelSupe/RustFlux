use super::*;
use crate::store::Store;
use crate::transport::Network;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use openraft::{BasicNode, Config as RaftConfig, Raft, SnapshotPolicy, storage::Adaptor};
use std::{collections::BTreeMap, path::Path};

openraft::declare_raft_types!(pub Config: D = Command, R = Reply, SnapshotData = tokio::fs::File);

#[derive(Clone)]
pub struct Control {
    raft: Raft<Config>,
    store: Store,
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

    pub(super) fn leader_url(&self) -> Option<String> {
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

    pub async fn pending_manifest_streams(&self) -> Result<Vec<String>> {
        Ok(self
            .store
            .view(|catalog| catalog.pending_manifest_streams())
            .await)
    }

    pub async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        Ok(self
            .store
            .view(|catalog| catalog.pending_manifest(stream).cloned())
            .await)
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
            stamp(&mut command, now);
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
