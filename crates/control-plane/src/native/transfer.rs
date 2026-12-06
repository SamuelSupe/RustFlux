use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::{body::Bytes, http::StatusCode};

use super::protocol::{
    AppendRequest, AppendResponse, HEADER_FORWARDED, SnapshotChunkRequest, SnapshotChunkResponse,
    VoteRequest, VoteResponse,
};

#[derive(Clone)]
pub(super) struct PeerTransport {
    http: reqwest::Client,
    token: String,
}

impl PeerTransport {
    pub(super) fn new(token: String) -> Result<Self> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(600))
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(32)
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_nodelay(true)
            .build()?;
        Ok(Self { http, token })
    }

    pub(super) async fn send_vote(&self, base: &str, req: &VoteRequest) -> Result<VoteResponse> {
        let resp = self
            .http
            .post(format!("{base}/_meta/vote"))
            .bearer_auth(&self.token)
            .timeout(Duration::from_millis(1200))
            .json(req)
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json().await?)
    }

    pub(super) async fn send_append(
        &self,
        base: &str,
        req: &AppendRequest,
    ) -> Result<AppendResponse> {
        let json = serde_json::to_vec(req)?;
        let builder = self
            .http
            .post(format!("{base}/_meta/append"))
            .bearer_auth(&self.token)
            .timeout(Duration::from_millis(2000))
            .header("content-type", "application/json");
        let resp = if json.len() > 16 * 1024
            && let Ok(compressed) = wal_format::zstd_compress(&json, 1)
            && compressed.len() + 256 < json.len()
        {
            builder
                .header("content-encoding", "zstd")
                .body(compressed)
                .send()
                .await?
                .error_for_status()?
        } else {
            builder.body(json).send().await?.error_for_status()?
        };
        Ok(resp.json().await?)
    }

    pub(super) async fn send_snapshot_chunk(
        &self,
        base: &str,
        req: SnapshotChunkRequest,
    ) -> Result<SnapshotChunkResponse> {
        let sha_hex = hex_encode(&req.meta.sha256);
        let resp = self
            .http
            .post(format!("{base}/_meta/snapshot"))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(10))
            .header("content-type", "application/octet-stream")
            .header("x-meta-cluster", &req.cluster_id)
            .header("x-meta-term", req.term.to_string())
            .header("x-meta-leader-id", req.leader_id.to_string())
            .header("x-meta-leader-url", &req.leader_url)
            .header(
                "x-meta-snap-index",
                req.meta.last_included_index.to_string(),
            )
            .header("x-meta-snap-term", req.meta.last_included_term.to_string())
            .header("x-meta-snap-size", req.meta.size.to_string())
            .header("x-meta-snap-sha256", sha_hex)
            .header("x-meta-offset", req.offset.to_string())
            .header("x-meta-done", if req.done { "1" } else { "0" })
            .body(req.data)
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json().await?)
    }

    /// Single-hop transparent proxy from a Standby/Follower node to the current Leader.
    pub(super) async fn proxy_control(
        &self,
        leader_url: &str,
        body: Bytes,
    ) -> Result<(StatusCode, Bytes)> {
        let resp = self
            .http
            .post(format!("{leader_url}/_control"))
            .bearer_auth(&self.token)
            .header("content-type", "application/json")
            .header(HEADER_FORWARDED, "1")
            .timeout(Duration::from_secs(65))
            .body(body)
            .send()
            .await?;
        let status =
            StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
        let bytes = resp.bytes().await?;
        Ok((status, bytes))
    }
}

pub(super) fn hex_encode(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub(super) fn hex_decode_32(hex: &str) -> Result<[u8; 32]> {
    ensure!(hex.len() == 64, "invalid hex sha256 length");
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).context("invalid hex sha256")?;
    }
    Ok(out)
}
