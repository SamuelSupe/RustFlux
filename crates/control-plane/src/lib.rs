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
pub use native::{
    ConfChange, DEFAULT_SNAPSHOT_LOGS, InternalTlsConfig, MemberRole, Membership, NativeOptions,
    StoreInspection, VerifyReport, force_new_cluster, inspect_dir, verify_dir,
};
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

    pub async fn prepare_shutdown(&self) {
        if let Backend::Native(native) = self.0.as_ref() {
            native.prepare_shutdown().await;
        }
    }

    pub async fn shutdown(&self) {
        if let Backend::Native(native) = self.0.as_ref() {
            native.shutdown().await;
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
    ClusterStatus,
    TransferLeader {
        target_node_id: Option<u64>,
    },
    TriggerSnapshot,
    MembershipChange(ConfChange),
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

impl Request {
    fn changes_state(&self) -> bool {
        matches!(
            self,
            Self::Write(_)
                | Self::MembershipChange(_)
                | Self::TransferLeader { .. }
                | Self::TriggerSnapshot
        )
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub enum ResponseBody {
    Write(Reply),
    Overview(SharedOverview),
    ClusterStatus(SharedClusterStatus),
    TransferLeader(Result<ClusterTransferResult, ClusterOpError>),
    TriggerSnapshot(Result<ClusterSnapshotResult, ClusterOpError>),
    MembershipChange(Result<ClusterMembershipResult, ClusterOpError>),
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

enum SendError {
    /// Rejection or connection error before execution.
    Retryable {
        err: anyhow::Error,
        hint_idx: Option<usize>,
    },
    /// The endpoint may have executed the request without returning a valid reply.
    Uncertain(anyhow::Error),
}

/// Remain compatible with peers that still use the previous token during a rollout.
/// A 401 is returned before the authenticated handler can run.
pub async fn send_with_internal_token(
    req: reqwest::RequestBuilder,
    token: &str,
    previous: Option<&str>,
) -> reqwest::Result<reqwest::Response> {
    let fallback = previous
        .filter(|old| *old != token)
        .and_then(|old| req.try_clone().map(|retry| retry.bearer_auth(old)));
    let response = req.bearer_auth(token).send().await?;
    if response.status() == StatusCode::UNAUTHORIZED
        && let Some(retry) = fallback
    {
        return retry.send().await;
    }
    Ok(response)
}

#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    http: reqwest::Client,
    urls: Vec<String>,
    token: String,
    previous_token: Option<String>,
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
                previous_token: None,
                preferred: AtomicUsize::new(0),
                leader_hint: AtomicUsize::new(usize::MAX),
                local: None,
            }),
        }
    }

    pub fn with_previous_token(mut self, previous_token: Option<String>) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("configure client before sharing it")
            .previous_token = previous_token;
        self
    }

    pub fn use_local(&mut self, url: String, control: Control) {
        Arc::get_mut(&mut self.inner)
            .expect("configure client before sharing it")
            .local = Some((url, control));
    }

    pub async fn request(&self, request: Request) -> Result<ResponseBody> {
        let changes_state = request.changes_state();
        let count = self.inner.urls.len();
        let max_passes = if count > 1 { 3 } else { 1 };
        let mut last = anyhow!("no control endpoint available");

        for pass in 0..max_passes {
            if pass > 0 {
                let backoff_ms = if pass == 1 { 80 } else { 200 };
                time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let hint = self.inner.leader_hint.load(Ordering::Relaxed);
            let start = if let Some((local_url, local_ctrl)) = &self.inner.local
                && (matches!(local_ctrl.0.as_ref(), Backend::Postgres(_)) || local_ctrl.is_leader())
                && let Some(local_idx) = self.inner.urls.iter().position(|url| url == local_url)
            {
                local_idx
            } else if hint < count {
                hint
            } else if count > 1 {
                self.inner.preferred.fetch_add(1, Ordering::Relaxed) % count
            } else {
                0
            };

            let mut saw_retryable = false;
            let mut next_redirect: Option<usize> = None;
            let mut tried = vec![false; count];

            for _ in 0..count {
                let index = match next_redirect.take().filter(|&r| !tried[r]) {
                    Some(redir) => redir,
                    None => match (0..count).map(|o| (start + o) % count).find(|&i| !tried[i]) {
                        Some(i) => i,
                        None => break,
                    },
                };
                tried[index] = true;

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
                    Err(SendError::Retryable { err, hint_idx }) => {
                        saw_retryable = true;
                        if let Some(h) = hint_idx {
                            self.inner.leader_hint.store(h, Ordering::Relaxed);
                            if h != index && !tried[h] {
                                next_redirect = Some(h);
                            }
                        } else if index == hint {
                            let _ = self.inner.leader_hint.compare_exchange(
                                hint,
                                usize::MAX,
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                            );
                        }
                        last = err;
                    }
                    Err(SendError::Uncertain(err)) => {
                        if index == hint {
                            let _ = self.inner.leader_hint.compare_exchange(
                                hint,
                                usize::MAX,
                                Ordering::Relaxed,
                                Ordering::Relaxed,
                            );
                        }
                        if changes_state {
                            return Err(err.context("control request outcome is unknown"));
                        }
                        last = err;
                    }
                }
            }
            if !saw_retryable {
                break;
            }
        }
        Err(last.context("control service unavailable"))
    }

    async fn send(
        &self,
        base: &str,
        request: &Request,
    ) -> std::result::Result<ResponseBody, SendError> {
        let timeout = match request {
            Request::Write(Command::FinishRestore { .. }) => Duration::from_secs(60),
            Request::TriggerSnapshot => Duration::from_secs(30),
            Request::TransferLeader { .. } | Request::MembershipChange(_) => {
                Duration::from_secs(10)
            }
            Request::Write(
                Command::Commit { .. }
                | Command::Complete { .. }
                | Command::CompletePrefix { .. }
                | Command::CheckpointBarrier { .. }
                | Command::Collect { .. },
            )
            | Request::Overview
            | Request::ClusterStatus => Duration::from_secs(5),
            _ => Duration::from_secs(2),
        };
        if let Some((url, control)) = &self.inner.local
            && base == url
        {
            return match tokio::time::timeout(timeout, control.request(request.clone())).await {
                Ok(Ok(resp)) => Ok(resp),
                Ok(Err(err))
                    if request.changes_state()
                        && matches!(control.0.as_ref(), Backend::Native(_))
                        && !native::not_leader(&err) =>
                {
                    Err(SendError::Uncertain(err))
                }
                Ok(Err(err)) => Err(SendError::Retryable {
                    err,
                    hint_idx: None,
                }),
                Err(err) => Err(SendError::Uncertain(err.into())),
            };
        }
        let req = self
            .inner
            .http
            .post(format!("{base}/_control"))
            .timeout(timeout)
            .json(request);
        let response = match send_with_internal_token(
            req,
            &self.inner.token,
            self.inner.previous_token.as_deref(),
        )
        .await
        {
            Ok(resp) => resp,
            Err(err) => {
                if err.is_connect() {
                    return Err(SendError::Retryable {
                        err: err.into(),
                        hint_idx: None,
                    });
                }
                return Err(SendError::Uncertain(err.into()));
            }
        };

        // Always inspect trusted X-RustFlux-Leader header BEFORE error_for_status so 503 redirects
        // immediately update leader_hint during failovers and transfers.
        let hint_idx = response
            .headers()
            .get(HEADER_LEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|hint| self.inner.urls.iter().position(|url| url == hint));
        if let Some(idx) = hint_idx {
            self.inner.leader_hint.store(idx, Ordering::Relaxed);
        }

        let status = response.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(SendError::Retryable {
                err: anyhow!("control endpoint {base} rejected authentication"),
                hint_idx: None,
            });
        }
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            return Err(SendError::Retryable {
                err: anyhow!("control endpoint {base} returned 503 Service Unavailable"),
                hint_idx,
            });
        }
        let response = response
            .error_for_status()
            .map_err(|err| SendError::Uncertain(err.into()))?;
        response
            .json()
            .await
            .map_err(|err| SendError::Uncertain(err.into()))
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
    async fn client_can_use_previous_token_during_a_rolling_upgrade() -> Result<()> {
        let app = Router::new().route(
            "/_control",
            post(|headers: HeaderMap| async move {
                if headers
                    .get(axum::http::header::AUTHORIZATION)
                    .is_some_and(|value| value == "Bearer previous-token")
                {
                    return Json(ResponseBody::Status(Box::new(None))).into_response();
                }
                StatusCode::UNAUTHORIZED.into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = Client::new(reqwest::Client::new(), vec![url], "new-token".into())
            .with_previous_token(Some("previous-token".into()));
        assert!(matches!(
            client.request(Request::Status("stream".into())).await?,
            ResponseBody::Status(_)
        ));
        task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn client_does_not_repeat_a_mutation_when_the_outcome_is_unknown() -> Result<()> {
        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let second = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let urls = [first.local_addr()?, second.local_addr()?].map(|addr| format!("http://{addr}"));
        let retried = Arc::new(AtomicUsize::new(0));
        let calls = retried.clone();
        let a = tokio::spawn(async move {
            axum::serve(
                first,
                Router::new().route(
                    "/_control",
                    post(|Json(req): Json<Request>| async move {
                        if matches!(req, Request::TriggerSnapshot) {
                            "invalid reply".into_response()
                        } else {
                            StatusCode::BAD_GATEWAY.into_response()
                        }
                    }),
                ),
            )
            .await
        });
        let b = tokio::spawn(async move {
            axum::serve(
                second,
                Router::new().route(
                    "/_control",
                    post(move || async move {
                        calls.fetch_add(1, Ordering::Relaxed);
                        StatusCode::BAD_REQUEST
                    }),
                ),
            )
            .await
        });
        let client = Client::new(
            reqwest::Client::new(),
            urls.to_vec(),
            "internal-token".into(),
        );
        for request in [
            Request::TriggerSnapshot,
            Request::TransferLeader {
                target_node_id: None,
            },
        ] {
            // Start at the same endpoint for both failure modes.
            client.inner.preferred.store(0, Ordering::Relaxed);
            assert!(
                client
                    .request(request)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("outcome is unknown")
            );
        }
        assert_eq!(retried.load(Ordering::Relaxed), 0);
        a.abort();
        b.abort();
        Ok(())
    }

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
    async fn client_pins_trusted_leader_hint_even_on_503_and_ignores_untrusted_hints() -> Result<()>
    {
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));
        let hits_c = Arc::new(AtomicUsize::new(0));

        let listener_c = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url_c = format!("http://{}", listener_c.local_addr()?);

        // Node A returns 503 with X-RustFlux-Leader pointing to C!
        let app_a = Router::new().route(
            "/_control",
            post({
                let hits = hits_a.clone();
                let leader = url_c.clone();
                move || {
                    let hits = hits.clone();
                    let leader = leader.clone();
                    async move {
                        hits.fetch_add(1, Ordering::AcqRel);
                        (StatusCode::SERVICE_UNAVAILABLE, [(HEADER_LEADER, leader)]).into_response()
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
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            }),
        );
        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url_b = format!("http://{}", listener_b.local_addr()?);
        let srv_b = tokio::spawn(async move { axum::serve(listener_b, app_b).await });

        // Node C succeeds and emits an untrusted evil hint that must be ignored.
        let app_c = Router::new().route(
            "/_control",
            post({
                let hits = hits_c.clone();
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
        let srv_c = tokio::spawn(async move { axum::serve(listener_c, app_c).await });

        let client = Client::new(
            reqwest::Client::new(),
            vec![url_a, url_b, url_c],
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
        srv_c.abort();
        // First request hits A (503 + X-RustFlux-Leader=C), jumps straight to C skipping B!
        assert_eq!(hits_a.load(Ordering::Acquire), 1);
        assert_eq!(hits_b.load(Ordering::Acquire), 0);
        assert_eq!(hits_c.load(Ordering::Acquire), 5);
        Ok(())
    }

    /// Property B15 (Bug #10 / Invariant I18): Across random cluster sizes & leader positions,
    /// a 503 with trusted X-RustFlux-Leader jumps straight to the hinted leader and pins it,
    /// while untrusted external hints are strictly ignored.
    #[tokio::test]
    async fn prop_b15_client_503_leader_hint_routing_and_allowlist() -> Result<()> {
        for trial in 0usize..12 {
            let n = 3 + (trial % 3); // 3, 4, or 5 nodes
            let leader_idx = (trial * 7 + 2) % n;
            let mut listeners = Vec::new();
            let mut urls = Vec::new();
            for _ in 0..n {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                urls.push(format!("http://{}", l.local_addr()?));
                listeners.push(l);
            }
            let leader_url = urls[leader_idx].clone();
            let hits: Vec<_> = (0..n).map(|_| Arc::new(AtomicUsize::new(0))).collect();
            let mut srvs = Vec::new();
            for (i, l) in listeners.into_iter().enumerate() {
                let h = hits[i].clone();
                let lurl = leader_url.clone();
                let is_leader = i == leader_idx;
                let app = Router::new().route(
                    "/_control",
                    post(move || {
                        let h = h.clone();
                        let lurl = lurl.clone();
                        async move {
                            h.fetch_add(1, Ordering::AcqRel);
                            if is_leader {
                                (
                                    [(HEADER_LEADER, "http://evil-hint.invalid:9999")],
                                    Json(ResponseBody::Status(Box::new(None))),
                                )
                                    .into_response()
                            } else {
                                (StatusCode::SERVICE_UNAVAILABLE, [(HEADER_LEADER, lurl)])
                                    .into_response()
                            }
                        }
                    }),
                );
                srvs.push(tokio::spawn(async move { axum::serve(l, app).await }));
            }
            let client = Client::new(
                reqwest::Client::new(),
                urls,
                "prop-client-token-123456".into(),
            );
            for _ in 0..4 {
                assert!(matches!(
                    client.request(Request::Status("p".into())).await?,
                    ResponseBody::Status(s) if s.is_none()
                ));
            }
            for s in srvs {
                s.abort();
            }
            // Leader served all 4 requests; at most 1 non-leader probe occurred before pinning!
            assert_eq!(hits[leader_idx].load(Ordering::Acquire), 4);
            let non_leader_hits: usize = hits
                .iter()
                .enumerate()
                .filter(|&(i, _)| i != leader_idx)
                .map(|(_, h)| h.load(Ordering::Acquire))
                .sum();
            assert!(
                non_leader_hits <= 1,
                "trial {trial}: non_leader_hits={non_leader_hits}"
            );
        }
        // A10: Stale 503 redirect (0 -> 2, where 2 also returns 503 without hint) must still try
        // the remaining untried node (1) within the same pass rather than skipping it.
        let mut listeners = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            urls.push(format!("http://{}", l.local_addr()?));
            listeners.push(l);
        }
        let stale_target = urls[2].clone();
        let hits: Vec<_> = (0..3).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let mut srvs = Vec::new();
        for (i, l) in listeners.into_iter().enumerate() {
            let h = hits[i].clone();
            let stale = stale_target.clone();
            let app = Router::new().route(
                "/_control",
                post(move || {
                    let h = h.clone();
                    let stale = stale.clone();
                    async move {
                        h.fetch_add(1, Ordering::AcqRel);
                        match i {
                            0 => (StatusCode::SERVICE_UNAVAILABLE, [(HEADER_LEADER, stale)])
                                .into_response(),
                            2 => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                            _ => Json(ResponseBody::Status(Box::new(None))).into_response(),
                        }
                    }
                }),
            );
            srvs.push(tokio::spawn(async move { axum::serve(l, app).await }));
        }
        let client = Client::new(reqwest::Client::new(), urls, "stale-hint-token-1234".into());
        assert!(matches!(
            client.request(Request::Status("s".into())).await?,
            ResponseBody::Status(s) if s.is_none()
        ));
        for s in srvs {
            s.abort();
        }
        // Single pass hit each node at most once and reached the true leader (node 1).
        assert_eq!(hits[1].load(Ordering::Acquire), 1);
        assert!(hits[0].load(Ordering::Acquire) <= 1 && hits[2].load(Ordering::Acquire) <= 1);
        Ok(())
    }
}
