use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use control_plane::{Request as ControlRequest, ResponseBody, SharedOverview};
use serde::Serialize;
use tokio::sync::OnceCell;

use super::{Api, ApiError, ApiResult};

const OVERVIEW_HTTP_CACHE_TTL: Duration = Duration::from_millis(200);

#[derive(Clone)]
struct Snapshot {
    body: Bytes,
    etag: HeaderValue,
    cached_at: Instant,
}

type Refresh = OnceCell<ApiResult<Snapshot>>;

#[derive(Default)]
pub(crate) struct OverviewCache {
    current: Mutex<Arc<Refresh>>,
}

impl OverviewCache {
    pub(super) fn invalidate(&self) {
        *self.current.lock().expect("overview cache") = Arc::default();
    }

    fn refresh(&self, bypass: bool) -> Arc<Refresh> {
        // Readers share one in-flight request. Replacing the cell detaches
        // earlier requests, so a late response cannot undo invalidation.
        let mut current = self.current.lock().expect("overview cache");
        if bypass
            || current.get().is_some_and(|reply| match reply {
                Ok(snapshot) => snapshot.cached_at.elapsed() >= OVERVIEW_HTTP_CACHE_TTL,
                Err(_) => true,
            })
        {
            *current = Arc::default();
        }
        Arc::clone(&current)
    }
}

#[derive(Serialize)]
struct OverviewResponse {
    version: &'static str,
    restore_mode: bool,
    storage_configured: bool,
    #[serde(flatten)]
    cluster: SharedOverview,
}

async fn fetch_overview(api: &Api) -> ApiResult<SharedOverview> {
    match api
        .control
        .request(ControlRequest::Overview)
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::Overview(cluster) => Ok(cluster),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected overview response"
        ))),
    }
}

async fn load_snapshot(api: &Api) -> ApiResult<Snapshot> {
    let body = Bytes::from(
        serde_json::to_vec(&OverviewResponse {
            version: env!("CARGO_PKG_VERSION"),
            restore_mode: api.restore_mode,
            storage_configured: api.store.is_some(),
            cluster: fetch_overview(api).await?,
        })
        .map_err(|err| ApiError::unavailable(err.into()))?,
    );
    let hash = crate::console::fnv1a_64(&body);
    let etag = HeaderValue::from_str(&format!("\"{hash:016x}\""))
        .map_err(|err| ApiError::unavailable(err.into()))?;
    Ok(Snapshot {
        body,
        etag,
        cached_at: Instant::now(),
    })
}

pub(super) async fn overview(State(api): State<Api>, headers: HeaderMap) -> ApiResult<Response> {
    let bypass = headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("no-cache"));
    let refresh = api.overview_cache.refresh(bypass);
    let entry = refresh.get_or_init(|| load_snapshot(&api)).await.clone()?;
    if crate::console::etag_matches(&headers, entry.etag.to_str().unwrap_or_default()) {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().insert(header::ETAG, entry.etag);
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        return Ok(resp);
    }
    let mut resp = (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
        ],
        entry.body,
    )
        .into_response();
    resp.headers_mut().insert(header::ETAG, entry.etag);
    Ok(resp)
}

pub(super) async fn streams(State(api): State<Api>) -> ApiResult<impl IntoResponse> {
    let cluster = fetch_overview(&api).await?;
    let body =
        serde_json::to_vec(&cluster.streams).map_err(|err| ApiError::unavailable(err.into()))?;
    Ok((
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Bytes::from(body),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::post};
    use control_plane::Client;
    use tokio::{sync::Semaphore, time::timeout};

    #[tokio::test]
    async fn overview_refresh_does_not_republish_an_invalidated_snapshot() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        type Mock = (Arc<AtomicUsize>, Arc<Notify>, Arc<Notify>);
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let control = Router::new()
            .route(
                "/_control",
                post(|State((calls, started, release)): State<Mock>| async move {
                    let number = calls.fetch_add(1, Ordering::SeqCst);
                    if number == 0 {
                        started.notify_one();
                        release.notified().await;
                    }
                    Json(ResponseBody::Overview(SharedOverview(Arc::new(
                        control_plane::ClusterOverview {
                            backend: control_plane::MetadataBackend::Postgres,
                            clock_ms: if number == 0 { 1 } else { 2 },
                            demand: Default::default(),
                            streams: vec![],
                            native: None,
                        },
                    ))))
                }),
            )
            .with_state((calls.clone(), started.clone(), release.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, control).await });
        let api = Api {
            control: Client::new(
                reqwest::Client::new(),
                vec![url],
                "overview-test-internal".into(),
            ),
            runtime: crate::compute::runtime()?,
            ingest: None,
            store: None,
            restore_mode: false,
            blocked_authorities: Default::default(),
            inbox_reads: Arc::new(Semaphore::new(4)),
            overview_cache: Default::default(),
        };
        let old = tokio::spawn(overview(State(api.clone()), HeaderMap::new()));
        timeout(Duration::from_secs(3), started.notified()).await?;
        api.invalidate_overview();
        let refreshed = futures::future::join_all(
            (0..8).map(|_| overview(State(api.clone()), HeaderMap::new())),
        )
        .await;
        release.notify_one();
        let old = old.await?.unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, old.headers()[header::ETAG].clone());
        let current = overview(State(api), headers).await.unwrap();
        server.abort();
        assert_eq!(current.status(), StatusCode::OK);
        for response in refreshed {
            assert_eq!(
                response.unwrap().headers()[header::ETAG],
                current.headers()[header::ETAG]
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        Ok(())
    }
}
