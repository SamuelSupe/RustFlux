mod manifest;
mod model;
mod rates;
mod snapshot_codec;
mod state;
mod warm_pool;

pub use manifest::*;
pub use model::*;
pub use state::{checkpoint_key, compute_id, outbox_key, window_id};

mod postgres;
pub use postgres::Control;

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
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time};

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

async fn request(State(control): State<Control>, Json(req): Json<Request>) -> Response {
    match control.request(req).await {
        Ok(reply) => Json(reply).into_response(),
        Err(err) => {
            tracing::debug!(%err, "control request unavailable");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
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
        let start = if let Some((local_url, _)) = &self.inner.local
            && let Some(local_idx) = self.inner.urls.iter().position(|url| url == local_url)
        {
            local_idx
        } else if count > 1 {
            // Control replicas are stateless peers backed by PostgreSQL; spread traffic evenly.
            self.inner.preferred.fetch_add(1, Ordering::Relaxed) % count
        } else {
            0
        };
        let mut last = anyhow!("no control endpoint available");
        for offset in 0..count {
            let index = (start + offset) % count;
            match self.send(&self.inner.urls[index], &request).await {
                Ok(response) => return Ok(response),
                Err(err) => last = err,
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
            ) => Duration::from_secs(5),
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
}
