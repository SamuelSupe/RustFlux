use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::{body::Bytes, http::StatusCode};
use serde::{Serialize, de::DeserializeOwned};

use super::protocol::{
    AppendRequest, AppendResponse, HEADER_FORWARDED, HEADER_LEADER, ReadIndexRequest,
    ReadIndexResponse, SnapshotChunkRequest, SnapshotChunkResponse, TimeoutNowRequest,
    TimeoutNowResponse, VoteRequest, VoteResponse,
};
use super::tls::InternalTlsConfig;

#[derive(Clone)]
pub(super) struct PeerTransport {
    http: reqwest::Client,
    token: String,
    previous_token: Option<String>,
}

impl PeerTransport {
    pub(super) fn new(
        token: String,
        previous_token: Option<String>,
        tls: Option<&InternalTlsConfig>,
    ) -> Result<Self> {
        let mut b = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(600))
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(32)
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_nodelay(true);
        if let Some(t) = tls
            && t.is_client_enabled()
        {
            b = b.use_preconfigured_tls(t.build_client_config()?);
        }
        Ok(Self {
            http: b.build()?,
            token,
            previous_token,
        })
    }

    fn post(&self, url: String, ms: u64) -> reqwest::RequestBuilder {
        self.http.post(url).timeout(Duration::from_millis(ms))
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
        crate::send_with_internal_token(request, &self.token, self.previous_token.as_deref()).await
    }

    async fn post_json<Q: Serialize, R: DeserializeOwned>(
        &self,
        base: &str,
        p: &str,
        ms: u64,
        req: &Q,
    ) -> Result<R> {
        let base = base.trim_end_matches('/');
        Ok(self
            .send(self.post(format!("{base}{p}"), ms).json(req))
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub(super) async fn send_vote(&self, b: &str, r: &VoteRequest) -> Result<VoteResponse> {
        self.post_json(b, "/_meta/vote", 1200, r).await
    }
    pub(super) async fn send_timeout_now(
        &self,
        b: &str,
        r: &TimeoutNowRequest,
    ) -> Result<TimeoutNowResponse> {
        self.post_json(b, "/_meta/timeout_now", 1200, r).await
    }
    pub(super) async fn send_read_index(
        &self,
        b: &str,
        r: &ReadIndexRequest,
    ) -> Result<ReadIndexResponse> {
        self.post_json(b, "/_meta/read_index", 1500, r).await
    }

    pub(super) async fn send_append(
        &self,
        base: &str,
        req: &AppendRequest,
    ) -> Result<AppendResponse> {
        let base = base.trim_end_matches('/');
        let json = serde_json::to_vec(req)?;
        let b = self
            .post(format!("{base}/_meta/append"), 2000)
            .header("content-type", "application/json");
        let b = if json.len() > 16 * 1024
            && let Ok(z) = wal_format::zstd_compress(&json, 1)
            && z.len() + 256 < json.len()
        {
            b.header("content-encoding", "zstd").body(z)
        } else {
            b.body(json)
        };
        Ok(self.send(b).await?.error_for_status()?.json().await?)
    }

    pub(super) async fn send_snapshot_chunk(
        &self,
        base: &str,
        req: SnapshotChunkRequest,
    ) -> Result<SnapshotChunkResponse> {
        let base = base.trim_end_matches('/');
        let m = &req.meta;
        let hdrs = [
            ("content-type", "application/octet-stream".into()),
            ("x-meta-cluster", req.cluster_id.to_string()),
            ("x-meta-term", req.term.to_string()),
            ("x-meta-leader-id", req.leader_id.to_string()),
            ("x-meta-leader-url", req.leader_url.to_string()),
            ("x-meta-snap-index", m.last_included_index.to_string()),
            ("x-meta-snap-term", m.last_included_term.to_string()),
            ("x-meta-snap-size", m.size.to_string()),
            ("x-meta-snap-sha256", hex_encode(&m.sha256)),
            (
                "x-meta-snap-membership",
                serde_json::to_string(&m.membership)?,
            ),
            ("x-meta-offset", req.offset.to_string()),
            ("x-meta-done", if req.done { "1" } else { "0" }.into()),
        ];
        let b = hdrs.into_iter().fold(
            self.post(format!("{base}/_meta/snapshot"), 15_000),
            |b, (k, v)| b.header(k, v),
        );
        Ok(self
            .send(b.body(req.data))
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub(super) async fn proxy_control(
        &self,
        leader: &str,
        body: Bytes,
    ) -> Result<(StatusCode, Option<String>, Bytes)> {
        let leader = leader.trim_end_matches('/');
        let req = self
            .post(format!("{leader}/_control"), 65_000)
            .header("content-type", "application/json")
            .header(HEADER_FORWARDED, "1")
            .body(body);
        let resp = self.send(req).await?;
        let st =
            StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
        let hint = resp
            .headers()
            .get(HEADER_LEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        Ok((st, hint, resp.bytes().await?))
    }
}

pub(super) fn hex_encode(bytes: &[u8; 32]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(64), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

pub(super) fn hex_decode_32(hex: &str) -> Result<[u8; 32]> {
    ensure!(
        hex.len() == 64 && hex.is_ascii(),
        "invalid hex sha256 length"
    );
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).context("invalid hex sha256")?;
    }
    Ok(out)
}
