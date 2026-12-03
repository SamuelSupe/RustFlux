mod manifest;
mod model;
mod rates;
mod snapshot_codec;
mod state;
#[cfg(feature = "raft")]
mod store;
#[cfg(feature = "raft")]
mod transport;
mod warm_pool;

pub use manifest::*;
pub use model::*;
pub use state::{checkpoint_key, compute_id, outbox_key, window_id};

#[cfg(feature = "raft")]
mod raft;
#[cfg(feature = "raft")]
pub use raft::{Config, Control};
#[cfg(not(feature = "raft"))]
mod postgres;
#[cfg(not(feature = "raft"))]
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

const LEADER_HEADER: &str = "x-rustflux-leader";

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
        Err(last.context("control service unavailable"))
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
