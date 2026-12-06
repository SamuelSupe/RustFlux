mod manifest;
mod model;
mod native;
mod postgres;
mod rates;
mod snapshot_codec;
mod state;
mod warm_pool;

pub use manifest::*;
pub use model::*;
pub use native::{DEFAULT_SNAPSHOT_LOGS, NativeOptions};
pub use state::{checkpoint_key, compute_id, outbox_key, window_id};

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time};

use native::NativeControl;
use native::protocol::HEADER_LEADER;
use postgres::PgControl;

#[derive(Clone)]
pub struct Control(Arc<Backend>);

enum Backend {
    Postgres(PgControl),
    Native(NativeControl),
}

impl Control {
    pub async fn open_postgres(url: &str) -> Result<Self> {
        Ok(Self(Arc::new(Backend::Postgres(
            PgControl::open_postgres(url).await?,
        ))))
    }

    pub async fn open_native(options: NativeOptions) -> Result<Self> {
        Ok(Self(Arc::new(Backend::Native(
            NativeControl::open(options).await?,
        ))))
    }

    pub async fn ready(&self) -> Result<()> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.ready().await,
            Backend::Native(native) => native.ready().await,
        }
    }

    pub async fn collect_page(&self) -> Result<(Vec<String>, bool)> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.collect_page().await,
            Backend::Native(native) => native.collect_page().await,
        }
    }

    pub async fn request(&self, request: Request) -> Result<ResponseBody> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.request(request).await,
            Backend::Native(native) => native.request(request).await,
        }
    }

    pub fn router(&self) -> Router {
        let control = Router::new()
            .route("/_control", post(handle_control_http))
            .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
            .with_state(self.clone());
        match self.0.as_ref() {
            Backend::Postgres(_) => control,
            Backend::Native(native) => control.merge(native.internal_routes()),
        }
    }

    pub fn metrics_router(&self) -> Router {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.metrics_router(),
            Backend::Native(native) => native.metrics_router(),
        }
    }

    pub fn is_leader(&self) -> bool {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.is_leader(),
            Backend::Native(native) => native.is_leader(),
        }
    }

    pub async fn reconcile(self, stop: watch::Receiver<bool>) {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.clone().reconcile(stop).await,
            Backend::Native(native) => native.clone().reconcile(stop).await,
        }
    }

    pub async fn checkpoint_barrier(&self) -> Result<()> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.checkpoint_barrier().await,
            Backend::Native(native) => native.checkpoint_barrier().await,
        }
    }

    pub async fn pending_manifest_streams(&self) -> Result<Vec<String>> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.pending_manifest_streams().await,
            Backend::Native(native) => native.pending_manifest_streams().await,
        }
    }

    pub async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        match self.0.as_ref() {
            Backend::Postgres(pg) => pg.pending_manifest(stream).await,
            Backend::Native(native) => native.pending_manifest(stream).await,
        }
    }

    #[cfg(test)]
    pub(crate) fn native_progress(&self) -> Option<(u64, u64)> {
        match self.0.as_ref() {
            Backend::Postgres(_) => None,
            Backend::Native(native) => Some(native.progress()),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Request {
    Write(Command),
    Overview,
    Pipeline(String),
    Status(String),
    Isolations(String),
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
    Overview(SharedOverview),
    Pipeline(Box<Option<PipelineView>>),
    Status(Box<Option<Status>>),
    Isolations(Option<Vec<Isolation>>),
    Isolation(Box<Option<Isolation>>),
    CheckpointOrphans(Vec<String>),
    Admit(Outcome<Admission>),
}

fn stamp(command: &mut Command, now: u64) {
    match command {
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
}

async fn handle_control_http(
    State(control): State<Control>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match control.0.as_ref() {
        Backend::Native(native) => native.handle_http_control(headers, body).await,
        Backend::Postgres(pg) => {
            let req: Request = match serde_json::from_slice(&body) {
                Ok(req) => req,
                Err(_) => return StatusCode::BAD_REQUEST.into_response(),
            };
            match pg.request(req).await {
                Ok(reply) => Json(reply).into_response(),
                Err(err) => {
                    tracing::debug!(%err, "control request unavailable");
                    StatusCode::SERVICE_UNAVAILABLE.into_response()
                }
            }
        }
    }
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
    leader_hint: AtomicUsize,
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
                leader_hint: AtomicUsize::new(usize::MAX),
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
        let hint = self.inner.leader_hint.load(Ordering::Relaxed);
        let start = if let Some((local_url, local_ctrl)) = &self.inner.local
            && (matches!(local_ctrl.0.as_ref(), Backend::Postgres(_)) || local_ctrl.is_leader())
            && let Some(local_idx) = self.inner.urls.iter().position(|url| url == local_url)
        {
            local_idx
        } else if hint < count {
            hint
        } else if count > 1 {
            // Control replicas in PG mode are stateless peers; spread traffic evenly.
            self.inner.preferred.fetch_add(1, Ordering::Relaxed) % count
        } else {
            0
        };
        let mut last = anyhow!("no control endpoint available");
        for offset in 0..count {
            let index = (start + offset) % count;
            if count > 1
                && let Some((local_url, local_ctrl)) = &self.inner.local
                && self.inner.urls[index] == *local_url
                && matches!(local_ctrl.0.as_ref(), Backend::Native(_))
                && !local_ctrl.is_leader()
            {
                continue;
            }
            match self.send(&self.inner.urls[index], &request).await {
                Ok(response) => return Ok(response),
                Err(err) => {
                    if index == hint {
                        let _ = self.inner.leader_hint.compare_exchange(
                            hint,
                            usize::MAX,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        );
                    }
                    last = err;
                }
            }
        }
        Err(last.context("control service unavailable"))
    }

    async fn send(&self, base: &str, request: &Request) -> Result<ResponseBody> {
        let timeout = match request {
            Request::Write(Command::FinishRestore { .. }) => Duration::from_secs(60),
            Request::Write(
                Command::Commit { .. }
                | Command::Complete { .. }
                | Command::CompletePrefix { .. }
                | Command::CheckpointBarrier { .. }
                | Command::Collect { .. },
            )
            | Request::Overview => Duration::from_secs(5),
            _ => Duration::from_secs(2),
        };
        if let Some((url, control)) = &self.inner.local
            && base == url
        {
            return tokio::time::timeout(timeout, control.request(request.clone())).await?;
        }
        let response = self
            .inner
            .http
            .post(format!("{base}/_control"))
            .bearer_auth(&self.inner.token)
            .timeout(timeout)
            .json(request)
            .send()
            .await?
            .error_for_status()?;
        // Only pin a leader hint that matches an explicitly configured trusted control endpoint.
        if let Some(hint) = response
            .headers()
            .get(HEADER_LEADER)
            .and_then(|v| v.to_str().ok())
            && let Some(idx) = self.inner.urls.iter().position(|url| url == hint)
        {
            self.inner.leader_hint.store(idx, Ordering::Relaxed);
        }
        Ok(response.json().await?)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn client_balances_across_stateless_endpoints_and_fails_over() -> Result<()> {
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));
        let make_server = |hits: Arc<AtomicUsize>, fail_first: bool| async move {
            let app = Router::new().route(
                "/_control",
                post(move || {
                    let hits = hits.clone();
                    async move {
                        let n = hits.fetch_add(1, Ordering::AcqRel);
                        if fail_first && n == 0 {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        Json(ResponseBody::Status(Box::new(None))).into_response()
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let handle = tokio::spawn(async move { axum::serve(listener, app).await });
            (url, handle)
        };
        let (url_a, srv_a) = make_server(hits_a.clone(), true).await;
        let (url_b, srv_b) = make_server(hits_b.clone(), false).await;

        let client = Client::new(
            reqwest::Client::new(),
            vec![url_a, url_b],
            "test-token-123456".into(),
        );
        // 4 requests: first hits A (503) -> fails over to B; remaining 3 round-robin across A and B.
        for _ in 0..4 {
            assert!(matches!(
                client.request(Request::Status("s".into())).await?,
                ResponseBody::Status(s) if s.is_none()
            ));
        }
        srv_a.abort();
        srv_b.abort();
        assert!(hits_a.load(Ordering::Acquire) >= 2);
        assert!(hits_b.load(Ordering::Acquire) >= 2);
        Ok(())
    }

    #[tokio::test]
    async fn client_pins_trusted_leader_hint_and_ignores_untrusted_hints() -> Result<()> {
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));

        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url_b = format!("http://{}", listener_b.local_addr()?);
        let url_b_hdr = url_b.clone();

        let app_a = Router::new().route(
            "/_control",
            post({
                let hits = hits_a.clone();
                let leader = url_b_hdr.clone();
                move || {
                    let hits = hits.clone();
                    let leader = leader.clone();
                    async move {
                        hits.fetch_add(1, Ordering::AcqRel);
                        (
                            [(HEADER_LEADER, leader)],
                            Json(ResponseBody::Status(Box::new(None))),
                        )
                            .into_response()
                    }
                }
            }),
        );
        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url_a = format!("http://{}", listener_a.local_addr()?);
        let srv_a = tokio::spawn(async move { axum::serve(listener_a, app_a).await });

        let app_b = Router::new().route(
            "/_control",
            post({
                let hits = hits_b.clone();
                move || {
                    let hits = hits.clone();
                    async move {
                        hits.fetch_add(1, Ordering::AcqRel);
                        (
                            [(HEADER_LEADER, "http://evil-unconfigured:9999")],
                            Json(ResponseBody::Status(Box::new(None))),
                        )
                            .into_response()
                    }
                }
            }),
        );
        let srv_b = tokio::spawn(async move { axum::serve(listener_b, app_b).await });

        let client = Client::new(
            reqwest::Client::new(),
            vec![url_a, url_b],
            "test-token-123456".into(),
        );
        for _ in 0..5 {
            assert!(matches!(
                client.request(Request::Status("s".into())).await?,
                ResponseBody::Status(s) if s.is_none()
            ));
        }
        srv_a.abort();
        srv_b.abort();
        // First request hits A and receives leader hint B; remaining 4 hit B directly.
        assert_eq!(hits_a.load(Ordering::Acquire), 1);
        assert_eq!(hits_b.load(Ordering::Acquire), 4);
        Ok(())
    }
}
