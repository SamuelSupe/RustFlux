use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use control_plane::{
    Client, ClusterOpError, Command, ComputeRecovery, ConfChange, DeliveryReroute, Lane, Problem,
    RESTORE_CHUNK_BYTES, Reply, Request as ControlRequest, ResponseBody, RestoreSource,
    SharedOverview, Sink,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::{TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::console::CorsAllowlist;
use crate::ingest::Ingest;

mod pipeline;

const OVERVIEW_HTTP_CACHE_TTL: Duration = Duration::from_millis(200);

#[derive(Clone)]
pub(crate) struct CachedOverviewHttp {
    body: Bytes,
    etag: HeaderValue,
    cached_at: Instant,
}

#[derive(Clone)]
pub struct Api {
    pub(crate) control: Client,
    pub(crate) runtime: Arc<RuntimeEnv>,
    pub(crate) ingest: Option<Ingest>,
    pub(crate) store: Option<opendal::Operator>,
    pub(crate) restore_mode: bool,
    pub(crate) blocked_authorities: Arc<Vec<String>>,
    pub(crate) inbox_reads: Arc<Semaphore>,
    pub(crate) overview_cache: Arc<RwLock<Option<CachedOverviewHttp>>>,
}

impl Api {
    fn invalidate_overview(&self) {
        if let Ok(mut guard) = self.overview_cache.write() {
            *guard = None;
        }
    }
}

#[derive(Clone)]
pub struct Auth {
    primary: [u8; 32],
    previous: Option<[u8; 32]>,
}

#[derive(Clone)]
pub struct RelayRoute;

impl Auth {
    pub fn new(token: &str) -> Self {
        Self {
            primary: Sha256::digest(token.as_bytes()).into(),
            previous: None,
        }
    }

    pub fn with_previous(token: &str, previous: Option<&str>) -> Self {
        Self {
            primary: Sha256::digest(token.as_bytes()).into(),
            previous: previous.map(|prev| Sha256::digest(prev.as_bytes()).into()),
        }
    }

    pub fn matches(&self, token: &str) -> bool {
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let primary_ok = bool::from(self.primary.ct_eq(&digest));
        let previous_ok = self
            .previous
            .is_some_and(|prev| bool::from(prev.ct_eq(&digest)));
        primary_ok | previous_ok
    }
}

pub async fn authorize(State(auth): State<Auth>, req: Request, next: Next) -> Response {
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if token.is_some_and(|token| auth.matches(token)) {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response()
    }
}

pub fn management_router(api: Api, admin: Auth, cors: CorsAllowlist) -> Router {
    let mut management = Router::new()
        .route("/v1/overview", get(overview))
        .route("/v1/cluster", get(cluster_status))
        .route("/v1/cluster/transfer-leader", post(transfer_leader))
        .route("/v1/cluster/snapshot", post(trigger_snapshot))
        .route("/v1/cluster/members", post(change_cluster_member))
        .route("/v1/streams", get(streams))
        .route("/v1/streams/{stream}/status", get(status))
        .route("/v1/streams/{stream}/watermark", post(watermark))
        .route("/v1/streams/{stream}/restore", post(restore_stream))
        .route("/v1/pipelines/{stream}", get(get_pipeline).put(configure))
        .route("/v1/pipelines/{stream}/validate", post(validate_pipeline))
        .route("/v1/pipelines/{stream}/rescale", post(rescale))
        .route(
            "/v1/streams/{stream}/compute-failures/{shard}/{id}",
            post(recover_compute),
        )
        .route(
            "/v1/streams/{stream}/delivery-failures/{lane}/{shard}/{id}/reroute",
            post(reroute_delivery),
        )
        .route("/v1/streams/{stream}/quarantine", get(isolations))
        .route(
            "/v1/streams/{stream}/quarantine/{id}",
            get(isolation).delete(delete_isolation),
        )
        .layer(DefaultBodyLimit::max(256 * 1024))
        .route_layer(middleware::from_fn_with_state(admin, authorize))
        .with_state(api);
    if !cors.is_empty() {
        management = management.layer(middleware::from_fn_with_state(
            cors,
            crate::console::cors_middleware,
        ));
    }
    management
}

pub fn router(api: Api, write: Auth, admin: Auth, internal: Auth, cors: CorsAllowlist) -> Router {
    let ingestion = Router::new()
        .route("/v1/streams/{stream}/ingest", post(crate::ingest::handle))
        .route_layer(middleware::from_fn_with_state(write, authorize))
        .with_state(api.clone());
    let management = management_router(api.clone(), admin, cors);
    let relay = Router::new()
        .route("/_ingest/{stream}", post(crate::ingest::handle))
        .layer(Extension(RelayRoute))
        .route_layer(middleware::from_fn_with_state(internal.clone(), authorize))
        .with_state(api.clone());
    let inbox = Router::new()
        .route("/_inbox/{name}", post(inbox))
        .layer(DefaultBodyLimit::max(wal_format::MAX_PAYLOAD_BYTES))
        .route_layer(middleware::from_fn_with_state(internal, authorize))
        .with_state(api);
    ingestion.merge(management).merge(relay).merge(inbox)
}

pub type ApiResult<T> = Result<T, ApiError>;

#[derive(Debug)]
pub struct ApiError {
    pub code: StatusCode,
    pub message: String,
}

impl ApiError {
    pub fn new(code: StatusCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    pub fn unavailable(error: anyhow::Error) -> Self {
        tracing::warn!(%error, "request could not be confirmed");
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "request could not be confirmed; retry with the same idempotency key",
        )
    }

    pub fn busy() -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, "ingest capacity reached")
    }

    fn coordination_unavailable(error: anyhow::Error) -> Self {
        tracing::warn!(%error, "cluster operation could not be confirmed");
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster operation could not be confirmed; check cluster status before retrying",
        )
    }
}

impl From<Problem> for ApiError {
    fn from(problem: Problem) -> Self {
        match problem {
            Problem::NotFound => {
                Self::new(StatusCode::NOT_FOUND, "stream has no configured pipeline")
            }
            Problem::Conflict => Self::new(
                StatusCode::CONFLICT,
                "immutable stream configuration or conflicting idempotency key",
            ),
            Problem::StalePipeline => Self::new(
                StatusCode::CONFLICT,
                "pipeline changed during request; retry",
            ),
            Problem::Full => Self::busy(),
            Problem::WindowCapacity => {
                Self::new(StatusCode::TOO_MANY_REQUESTS, "open window budget reached")
            }
            Problem::Expired => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "upload reservation expired; retry",
            ),
            Problem::Invalid => Self::invalid("invalid pipeline, shard, or record configuration"),
            Problem::InvalidRoute => Self::new(
                StatusCode::CONFLICT,
                "stream route has a cycle, missing destination, or incompatible input schema",
            ),
            Problem::LateEvent => Self::new(
                StatusCode::CONFLICT,
                "event time precedes the committed watermark",
            ),
            Problem::DeliveryInFlight => Self::new(
                StatusCode::CONFLICT,
                "delivery is in flight; retry after the attempt finishes",
            ),
            Problem::InvalidDeliveryScope => Self::invalid(
                "scope must include the failed delivery and cover whole batches or one exact window",
            ),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response =
            (self.code, Json(serde_json::json!({"error": self.message}))).into_response();
        if self.code == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        response
    }
}

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|value| value.is_ascii_alphanumeric() || b"-_.".contains(&value))
        && name != "."
        && name != ".."
}

pub fn check_stream(stream: &str) -> ApiResult<()> {
    if valid_name(stream) {
        Ok(())
    } else {
        Err(ApiError::invalid("invalid stream identifier"))
    }
}

pub fn optional_header(headers: &HeaderMap, name: &'static str) -> ApiResult<Option<String>> {
    headers
        .get(name)
        .map(|value| {
            let value = value
                .to_str()
                .map_err(|_| ApiError::invalid(format!("invalid {name}")))?;
            if value.is_empty() || value.len() > 128 {
                return Err(ApiError::invalid(format!("invalid {name} length")));
            }
            Ok(value.to_owned())
        })
        .transpose()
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

async fn overview(State(api): State<Api>, headers: HeaderMap) -> ApiResult<Response> {
    let bypass = headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("no-cache"));
    let cached = (!bypass)
        .then(|| {
            api.overview_cache
                .read()
                .ok()
                .and_then(|g| g.clone())
                .filter(|c| c.cached_at.elapsed() < OVERVIEW_HTTP_CACHE_TTL)
        })
        .flatten();
    let entry = match cached {
        Some(entry) => entry,
        None => {
            let cluster = fetch_overview(&api).await?;
            let body = Bytes::from(
                serde_json::to_vec(&OverviewResponse {
                    version: env!("CARGO_PKG_VERSION"),
                    restore_mode: api.restore_mode,
                    storage_configured: api.store.is_some(),
                    cluster,
                })
                .map_err(|err| ApiError::unavailable(err.into()))?,
            );
            let hash = crate::console::fnv1a_64(&body);
            let etag = HeaderValue::from_str(&format!("\"{hash:016x}\""))
                .map_err(|err| ApiError::unavailable(err.into()))?;
            let fresh = CachedOverviewHttp {
                body,
                etag,
                cached_at: Instant::now(),
            };
            if let Ok(mut guard) = api.overview_cache.write() {
                *guard = Some(fresh.clone());
            }
            fresh
        }
    };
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

async fn streams(State(api): State<Api>) -> ApiResult<impl IntoResponse> {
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

async fn get_pipeline(
    State(api): State<Api>,
    Path(stream): Path<String>,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    match api
        .control
        .request(ControlRequest::Pipeline(stream))
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::Pipeline(result) => Ok(Json((*result).ok_or(Problem::NotFound)?)),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected pipeline response"
        ))),
    }
}

#[derive(Serialize)]
struct ValidatePipelineResponse {
    valid: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    compiled_sql: Option<String>,
    pipeline: control_plane::Pipeline,
}

async fn parse_and_validate(
    api: &Api,
    stream: &str,
    body: &RawValue,
    check_shape: bool,
) -> Result<control_plane::Pipeline, Response> {
    check_stream(stream).map_err(IntoResponse::into_response)?;
    let (mut pipeline, dql) = pipeline::parse(body)?;
    if check_shape {
        pipeline
            .validate_shape_detailed()
            .map_err(|msg| ApiError::invalid(msg).into_response())?;
    }
    for sink in pipeline
        .raw
        .iter()
        .chain(pipeline.compute.iter().map(|compute| &compute.sink))
    {
        validate_sink(sink, &api.blocked_authorities).map_err(IntoResponse::into_response)?;
    }
    if let Some(compute) = &mut pipeline.compute {
        let dql = dql.as_deref().map(|query| (stream, query));
        crate::compute::validate(api.runtime.clone(), compute, dql)
            .await
            .map_err(|err| ApiError::invalid(format!("{err:#}")).into_response())?;
    }
    Ok(pipeline)
}

async fn validate_pipeline(
    State(api): State<Api>,
    Path(stream): Path<String>,
    Json(body): Json<Box<RawValue>>,
) -> Result<impl IntoResponse, Response> {
    let pipeline = parse_and_validate(&api, &stream, &body, true).await?;
    let compiled_sql = pipeline.compute.as_ref().map(|compute| compute.sql.clone());
    Ok(Json(ValidatePipelineResponse {
        valid: true,
        compiled_sql,
        pipeline,
    }))
}

async fn configure(
    State(api): State<Api>,
    Path(stream): Path<String>,
    Json(body): Json<Box<RawValue>>,
) -> Result<impl IntoResponse, Response> {
    let pipeline = parse_and_validate(&api, &stream, &body, false).await?;
    let result = pipeline_reply(
        api.control
            .write(Command::Configure {
                stream: stream.clone(),
                pipeline: Box::new(pipeline),
                now: None,
                check_pending_routes: false,
            })
            .await,
    );
    if result.is_ok() {
        api.invalidate_overview();
        if let Some(ingest) = &api.ingest {
            ingest.invalidate_stream(&stream);
        }
    }
    result.map_err(IntoResponse::into_response)
}

fn validate_sink(sink: &Sink, blocked_authorities: &[String]) -> ApiResult<()> {
    match sink {
        Sink::Stream { stream, input } if valid_name(stream) && valid_name(input) => Ok(()),
        Sink::Inbox { name } if valid_name(name) => Ok(()),
        Sink::Object { prefix }
            if !prefix.is_empty() && prefix.len() <= 256 && prefix.split('/').all(valid_name) =>
        {
            Ok(())
        }
        Sink::Http { url } => {
            crate::ssrf::validate_http_sink_url(url, blocked_authorities).map_err(ApiError::invalid)
        }
        _ => Err(ApiError::invalid("invalid sink destination")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rescale {
    parallelism: u16,
}

async fn rescale(
    State(api): State<Api>,
    Path(stream): Path<String>,
    Json(body): Json<Rescale>,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    let result = pipeline_reply(
        api.control
            .write(Command::Rescale {
                stream: stream.clone(),
                parallelism: body.parallelism,
                now: None,
            })
            .await,
    );
    if result.is_ok() {
        api.invalidate_overview();
        if let Some(ingest) = &api.ingest {
            ingest.invalidate_stream(&stream);
        }
    }
    result
}

fn pipeline_reply(reply: anyhow::Result<Reply>) -> ApiResult<Json<control_plane::PipelineView>> {
    match reply.map_err(ApiError::unavailable)? {
        Reply::Pipeline(result) => Ok(Json((*result)?)),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected pipeline response"
        ))),
    }
}

async fn status(
    State(api): State<Api>,
    Path(stream): Path<String>,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    match api
        .control
        .request(ControlRequest::Status(stream))
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::Status(result) => Ok(Json((*result).ok_or(Problem::NotFound)?)),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected status response"
        ))),
    }
}

async fn recover_compute(
    State(api): State<Api>,
    Path((stream, shard, failure_id)): Path<(String, u16, u64)>,
    Json(recovery): Json<ComputeRecovery>,
) -> ApiResult<StatusCode> {
    check_stream(&stream)?;
    let reply = api
        .control
        .write(Command::RecoverCompute {
            stream,
            shard,
            failure_id,
            recovery,
            now: 0,
        })
        .await
        .map_err(ApiError::unavailable)?;
    match reply {
        Reply::Unit(Ok(())) => {
            api.invalidate_overview();
            Ok(StatusCode::NO_CONTENT)
        }
        Reply::Unit(Err(Problem::Conflict)) => Err(ApiError::new(
            StatusCode::CONFLICT,
            "failure is no longer actionable or pipeline is incompatible with the retained input",
        )),
        Reply::Unit(Err(problem)) => Err(problem.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected compute recovery response"
        ))),
    }
}

async fn reroute_delivery(
    State(api): State<Api>,
    Path((stream, lane, shard, failure_id)): Path<(String, Lane, u16, u64)>,
    Json(reroute): Json<DeliveryReroute>,
) -> ApiResult<Json<serde_json::Value>> {
    check_stream(&stream)?;
    validate_sink(&reroute.sink, &api.blocked_authorities)?;
    if !reroute.accept_duplicate_risk || reroute.sink.stream_input().is_some() {
        return Err(ApiError::invalid(
            "rerouting requires accept_duplicate_risk=true and an HTTP, inbox, or object sink",
        ));
    }
    match api
        .control
        .write(Command::RerouteDelivery {
            stream,
            shard,
            lane,
            failure_id,
            reroute,
            now: 0,
        })
        .await
        .map_err(ApiError::unavailable)?
    {
        Reply::Rerouted(Ok(count)) => {
            api.invalidate_overview();
            Ok(Json(serde_json::json!({ "rerouted": count })))
        }
        Reply::Rerouted(Err(Problem::Conflict)) => Err(ApiError::new(
            StatusCode::CONFLICT,
            "delivery failure is no longer actionable or this failure ID already has a different reroute",
        )),
        Reply::Rerouted(Err(Problem::Invalid)) => Err(ApiError::invalid(
            "rerouting requires a different HTTP, inbox, or object sink",
        )),
        Reply::Rerouted(Err(problem)) => Err(problem.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected delivery reroute response"
        ))),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Watermark {
    event_time_ms: u64,
}

async fn watermark(
    State(api): State<Api>,
    Path(stream): Path<String>,
    Json(body): Json<Watermark>,
) -> ApiResult<StatusCode> {
    check_stream(&stream)?;
    match api
        .control
        .write(Command::AdvanceWatermark {
            stream,
            event_time_ms: body.event_time_ms,
            now: 0,
        })
        .await
        .map_err(ApiError::unavailable)?
    {
        Reply::Unit(Ok(())) => {
            api.invalidate_overview();
            Ok(StatusCode::NO_CONTENT)
        }
        Reply::Unit(Err(Problem::Conflict)) => Err(ApiError::new(
            StatusCode::CONFLICT,
            "watermark would move backwards",
        )),
        Reply::Unit(Err(problem)) => Err(problem.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected watermark response"
        ))),
    }
}

async fn inbox(
    State(api): State<Api>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult<StatusCode> {
    check_stream(&name)?;
    let id = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= 512)
        .ok_or_else(|| ApiError::invalid("a delivery Idempotency-Key is required"))?;
    let kind = optional_header(&headers, "content-type")?
        .ok_or_else(|| ApiError::invalid("delivery Content-Type is required"))?;
    let store = api.store.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "object storage is not configured on this instance",
        )
    })?;
    let key = format!("inbox/{name}/{:x}", Sha256::digest(id));
    if !crate::storage::put_if_absent(store, &key, body.clone(), &kind)
        .await
        .map_err(ApiError::unavailable)?
    {
        let _permit = api
            .inbox_reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApiError::busy())?;
        let metadata = timeout(Duration::from_secs(15), store.stat(&key))
            .await
            .map_err(|error| ApiError::unavailable(error.into()))?
            .map_err(|error| ApiError::unavailable(error.into()))?;
        if metadata.content_type() != Some(kind.as_str())
            || metadata.content_length() != body.len() as u64
            || timeout(Duration::from_secs(15), store.read(&key))
                .await
                .map_err(|error| ApiError::unavailable(error.into()))?
                .map_err(|error| ApiError::unavailable(error.into()))?
                .to_bytes()
                != body
        {
            return Err(Problem::Conflict.into());
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestorePoint {
    epoch: u64,
    sha256: [u8; 32],
}

async fn restore_stream(
    State(api): State<Api>,
    Path(name): Path<String>,
    Json(point): Json<RestorePoint>,
) -> ApiResult<StatusCode> {
    check_stream(&name)?;
    if !api.restore_mode {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "restore mode is required",
        ));
    }
    let store = api.store.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "object storage is not configured on this console instance; configure S3 or restore via ingest",
        )
    })?;
    let key = control_plane::manifest_key(&name, point.epoch);
    let body = timeout(Duration::from_secs(30), store.read(&key))
        .await
        .map_err(|error| ApiError::unavailable(error.into()))?
        .map_err(|error| ApiError::unavailable(error.into()))?
        .to_bytes();
    let source = RestoreSource {
        stream: name,
        epoch: point.epoch,
        sha256: point.sha256,
        bytes: body.len() as u64,
    };
    let objects = {
        let body = body.clone();
        let source = source.clone();
        tokio::task::spawn_blocking(move || {
            if Sha256::digest(&body).as_slice() != source.sha256 {
                return Err(ApiError::invalid(
                    "restore manifest SHA-256 differs from request",
                ));
            }
            let manifest: control_plane::Manifest = control_plane::Manifest::decode(&body)
                .map_err(|_| ApiError::invalid("invalid restore manifest"))?;
            if manifest.epoch != source.epoch
                || manifest.stream_id != source.stream
                || manifest.recovery.is_none()
            {
                return Err(ApiError::invalid(
                    "a final suspension checkpoint for this stream is required",
                ));
            }
            Ok(manifest.objects())
        })
        .await
        .map_err(|error| ApiError::unavailable(error.into()))??
    };
    stream::iter(objects.into_iter().map(Ok))
        .try_for_each_concurrent(8, |key| async move {
            timeout(Duration::from_secs(15), store.stat(&key))
                .await
                .map_err(|error| ApiError::unavailable(error.into()))?
                .map(|_| ())
                .map_err(|error| ApiError::unavailable(error.into()))
        })
        .await?;
    let text = std::str::from_utf8(&body)
        .map_err(|_| ApiError::invalid("invalid UTF-8 in restore manifest"))?;
    let mut offset = match api
        .control
        .write(Command::BeginRestore {
            source: source.clone(),
        })
        .await
        .map_err(ApiError::unavailable)?
    {
        Reply::RestoreOffset(result) => usize::try_from(result.map_err(restore_problem)?)
            .map_err(|error| ApiError::unavailable(error.into()))?,
        _ => {
            return Err(ApiError::unavailable(anyhow::anyhow!(
                "unexpected restore offset response"
            )));
        }
    };
    if !text.is_char_boundary(offset) {
        return Err(ApiError::unavailable(anyhow::anyhow!(
            "invalid restore offset"
        )));
    }
    while offset < text.len() {
        let end =
            text.floor_char_boundary(offset.saturating_add(RESTORE_CHUNK_BYTES).min(text.len()));
        restore_reply(
            api.control
                .write(Command::AppendRestore {
                    source: source.clone(),
                    offset: offset as u64,
                    chunk: text[offset..end].to_owned(),
                })
                .await
                .map_err(ApiError::unavailable)?,
        )?;
        offset = end;
    }
    restore_reply(
        api.control
            .write(Command::FinishRestore { source })
            .await
            .map_err(ApiError::unavailable)?,
    )?;
    api.invalidate_overview();
    Ok(StatusCode::NO_CONTENT)
}

fn restore_problem(problem: Problem) -> ApiError {
    if problem == Problem::Conflict {
        ApiError::new(
            StatusCode::CONFLICT,
            "stream already exists or conflicts with an unfinished restore",
        )
    } else {
        problem.into()
    }
}

fn restore_reply(reply: Reply) -> ApiResult<()> {
    match reply {
        Reply::Unit(result) => result.map_err(restore_problem),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected restore response"
        ))),
    }
}

async fn isolations(
    State(api): State<Api>,
    Path(stream): Path<String>,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    match api
        .control
        .request(ControlRequest::Isolations(stream))
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::Isolations(entries) => Ok(Json(entries.ok_or(Problem::NotFound)?)),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected isolations response"
        ))),
    }
}

async fn isolation(
    State(api): State<Api>,
    Path((stream, failure_id)): Path<(String, u64)>,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    match api
        .control
        .request(ControlRequest::Isolation { stream, failure_id })
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::Isolation(entry) => (*entry).map(Json).ok_or_else(|| {
            ApiError::new(StatusCode::NOT_FOUND, "isolated compute input not found")
        }),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected isolation response"
        ))),
    }
}

impl From<ClusterOpError> for ApiError {
    fn from(err: ClusterOpError) -> Self {
        let code = StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_REQUEST);
        Self::new(code, err.message)
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransferLeaderBody {
    #[serde(default)]
    target_node_id: Option<u64>,
}

fn validate_peer_endpoint(raw: &str) -> ApiResult<String> {
    let url = reqwest::Url::parse(raw.trim()).map_err(|_| ApiError::invalid("invalid peer URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ApiError::invalid(
            "peer URL must be an origin-only http(s) endpoint without path, query, or credentials",
        ));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

async fn cluster_status(State(api): State<Api>) -> ApiResult<impl IntoResponse> {
    match api
        .control
        .request(ControlRequest::ClusterStatus)
        .await
        .map_err(ApiError::unavailable)?
    {
        ResponseBody::ClusterStatus(view) => Ok(Json(view)),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected cluster status response"
        ))),
    }
}

async fn transfer_leader(State(api): State<Api>, body: Bytes) -> ApiResult<impl IntoResponse> {
    let req: TransferLeaderBody = if body.is_empty() {
        TransferLeaderBody::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|_| ApiError::invalid("invalid transfer-leader JSON body"))?
    };
    match api
        .control
        .request(ControlRequest::TransferLeader {
            target_node_id: req.target_node_id,
        })
        .await
        .map_err(ApiError::coordination_unavailable)?
    {
        ResponseBody::TransferLeader(Ok(res)) => {
            api.invalidate_overview();
            Ok(Json(res))
        }
        ResponseBody::TransferLeader(Err(err)) => Err(err.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected transfer-leader response"
        ))),
    }
}

async fn trigger_snapshot(State(api): State<Api>) -> ApiResult<impl IntoResponse> {
    match api
        .control
        .request(ControlRequest::TriggerSnapshot)
        .await
        .map_err(ApiError::coordination_unavailable)?
    {
        ResponseBody::TriggerSnapshot(Ok(res)) => {
            api.invalidate_overview();
            Ok(Json(res))
        }
        ResponseBody::TriggerSnapshot(Err(err)) => Err(err.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected snapshot trigger response"
        ))),
    }
}

async fn change_cluster_member(
    State(api): State<Api>,
    Json(mut change): Json<ConfChange>,
) -> ApiResult<impl IntoResponse> {
    match &mut change {
        ConfChange::AddLearner { url, .. } | ConfChange::UpdatePeerUrl { url, .. } => {
            *url = validate_peer_endpoint(url)?;
        }
        _ => {}
    }
    match api
        .control
        .request(ControlRequest::MembershipChange(change))
        .await
        .map_err(ApiError::coordination_unavailable)?
    {
        ResponseBody::MembershipChange(Ok(res)) => {
            api.invalidate_overview();
            Ok(Json(res))
        }
        ResponseBody::MembershipChange(Err(err)) => Err(err.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected membership change response"
        ))),
    }
}

async fn delete_isolation(
    State(api): State<Api>,
    Path((stream, failure_id)): Path<(String, u64)>,
) -> ApiResult<StatusCode> {
    check_stream(&stream)?;
    match api
        .control
        .write(Command::DeleteIsolation { stream, failure_id })
        .await
        .map_err(ApiError::unavailable)?
    {
        Reply::Unit(Ok(())) => {
            api.invalidate_overview();
            Ok(StatusCode::NO_CONTENT)
        }
        Reply::Unit(Err(Problem::NotFound)) => Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "isolated compute input not found",
        )),
        Reply::Unit(Err(problem)) => Err(problem.into()),
        _ => Err(ApiError::unavailable(anyhow::anyhow!(
            "unexpected quarantine deletion response"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use control_plane::{Control, NativeOptions};

    const ADMIN_TOKEN: &str = "test-admin-token-123456";
    const WRITE_TOKEN: &str = "test-write-token-123456";
    const INTERNAL_TOKEN: &str = "test-internal-token-123456";

    async fn setup_api(
        restore_mode: bool,
        with_store: bool,
        cors: CorsAllowlist,
    ) -> anyhow::Result<(
        String,
        tokio::task::JoinHandle<()>,
        tempfile::TempDir,
        Control,
    )> {
        let dir = tempfile::tempdir()?;
        let local_url = "http://127.0.0.1:1".to_owned();
        let node = Control::open_native(NativeOptions::single(
            dir.path().to_path_buf(),
            local_url.clone(),
            INTERNAL_TOKEN.to_owned(),
        ))
        .await?;
        let mut client = Client::new(
            reqwest::Client::new(),
            vec![local_url.clone()],
            INTERNAL_TOKEN.to_owned(),
        );
        client.use_local(local_url, node.clone());
        let store = if with_store {
            Some(opendal::Operator::new(opendal::services::Memory::default())?.finish())
        } else {
            None
        };
        let api = Api {
            control: client,
            runtime: crate::compute::runtime()?,
            ingest: None,
            store,
            restore_mode,
            blocked_authorities: Arc::new(vec!["control.internal:8080".into()]),
            inbox_reads: Arc::new(Semaphore::new(4)),
            overview_cache: Arc::new(RwLock::new(None)),
        };
        let app = management_router(api, Auth::new(ADMIN_TOKEN), cors);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok((base, srv, dir, node))
    }

    #[tokio::test]
    async fn management_endpoints_overview_pipeline_validate_and_quarantine() -> anyhow::Result<()>
    {
        let (base, srv, _dir, _node) = setup_api(
            false,
            false,
            CorsAllowlist::new(vec!["http://localhost:5173".into()]),
        )
        .await?;
        let http = reqwest::Client::new();

        // Unauthorized request is rejected
        let unauth = http.get(format!("{base}/v1/overview")).send().await?;
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // Management router does not expose public ingest endpoint
        let ingest_res = http
            .post(format!("{base}/v1/streams/logs/ingest"))
            .bearer_auth(WRITE_TOKEN)
            .body("{}\n")
            .send()
            .await?;
        assert_eq!(ingest_res.status(), StatusCode::NOT_FOUND);

        // CORS preflight works for allow-listed origin without Authorization header
        let preflight = http
            .request(reqwest::Method::OPTIONS, format!("{base}/v1/overview"))
            .header(header::ORIGIN, "http://localhost:5173")
            .send()
            .await?;
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            preflight
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "http://localhost:5173"
        );

        // Dry-run validate DQL pipeline without mutating state
        let dql_body = serde_json::json!({
            "shards": 2,
            "parallelism": 1,
            "raw": { "type": "object", "prefix": "raw" },
            "compute": {
                "sink": { "type": "object", "prefix": "agg" },
                "window_ms": 60000,
                "event_time": true,
                "schema": {
                    "fields": [
                        { "name": "service", "data_type": "Utf8", "nullable": false, "dict_id": 0, "dict_is_ordered": false, "metadata": {} },
                        { "name": "status", "data_type": "Int64", "nullable": false, "dict_id": 0, "dict_is_ordered": false, "metadata": {} }
                    ],
                    "metadata": {}
                },
                "dql": "L::dql_logs:(count(*) AS errors) {status >= 500} BY service"
            }
        });
        let val_res = http
            .post(format!("{base}/v1/pipelines/dql_logs/validate"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&dql_body)
            .send()
            .await?;
        assert_eq!(val_res.status(), StatusCode::OK);
        let val_json: serde_json::Value = val_res.json().await?;
        assert_eq!(val_json["valid"], true);
        assert!(
            val_json["compiled_sql"]
                .as_str()
                .unwrap()
                .contains("SELECT")
        );

        // Validate did not create the pipeline
        let missing_pipe = http
            .get(format!("{base}/v1/pipelines/dql_logs"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?;
        assert_eq!(missing_pipe.status(), StatusCode::NOT_FOUND);

        // Invalid shape and SSRF sink are rejected by validate with actionable messages
        let bad_shape = serde_json::json!({
            "shards": 1,
            "parallelism": 4,
            "raw": { "type": "object", "prefix": "raw" }
        });
        let bad_shape_res = http
            .post(format!("{base}/v1/pipelines/bad/validate"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&bad_shape)
            .send()
            .await?;
        assert_eq!(bad_shape_res.status(), StatusCode::BAD_REQUEST);
        let bad_shape_json: serde_json::Value = bad_shape_res.json().await?;
        assert!(
            bad_shape_json["error"]
                .as_str()
                .unwrap()
                .contains("parallelism (4) must be between 1 and shards (1)")
        );
        let ssrf_body = serde_json::json!({
            "shards": 1,
            "parallelism": 1,
            "raw": { "type": "http", "url": "http://control.internal:8080/_control" }
        });
        assert_eq!(
            http.post(format!("{base}/v1/pipelines/ssrf/validate"))
                .bearer_auth(ADMIN_TOKEN)
                .json(&ssrf_body)
                .send()
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );

        // Create pipeline via PUT, then read back via GET /v1/pipelines/{id}, /v1/overview, /v1/streams, /quarantine
        let put_res = http
            .put(format!("{base}/v1/pipelines/dql_logs"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&dql_body)
            .send()
            .await?;
        assert_eq!(put_res.status(), StatusCode::OK);

        let pipe_res = http
            .get(format!("{base}/v1/pipelines/dql_logs"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?;
        assert_eq!(pipe_res.status(), StatusCode::OK);
        let pipe_json: serde_json::Value = pipe_res.json().await?;
        assert_eq!(pipe_json["revision"], 1);
        assert_eq!(pipe_json["pipeline"]["shards"], 2);

        let ov_res = http
            .get(format!("{base}/v1/overview"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?;
        assert_eq!(ov_res.status(), StatusCode::OK);
        let ov_json: serde_json::Value = ov_res.json().await?;
        assert_eq!(ov_json["backend"], "native");
        assert_eq!(ov_json["restore_mode"], false);
        assert_eq!(ov_json["storage_configured"], false);
        assert_eq!(ov_json["streams"].as_array().unwrap().len(), 1);
        assert_eq!(ov_json["streams"][0]["stream_id"], "dql_logs");

        let streams_res: Vec<serde_json::Value> = http
            .get(format!("{base}/v1/streams"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(streams_res.len(), 1);

        let quarantine_res: Vec<serde_json::Value> = http
            .get(format!("{base}/v1/streams/dql_logs/quarantine"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert!(quarantine_res.is_empty());

        srv.abort();
        Ok(())
    }

    #[tokio::test]
    async fn restore_requires_storage_when_console_has_no_s3() -> anyhow::Result<()> {
        let (base, srv, _dir, _node) = setup_api(true, false, CorsAllowlist::default()).await?;
        let http = reqwest::Client::new();
        let sha256 = [0u8; 32];
        let res = http
            .post(format!("{base}/v1/streams/logs/restore"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&serde_json::json!({
                "epoch": 1,
                "sha256": sha256
            }))
            .send()
            .await?;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        srv.abort();
        Ok(())
    }

    #[tokio::test]
    async fn prop_i6_i7_console_route_isolation_and_overview_cache_linearizability()
    -> anyhow::Result<()> {
        let (base, srv, _dir, _node) = setup_api(
            false,
            false,
            CorsAllowlist::new(vec!["http://localhost:5173".into()]),
        )
        .await?;
        let http = reqwest::Client::new();

        // I6: Role::Console management_router must NEVER expose data-plane or internal routes
        for (method, path) in [
            (reqwest::Method::POST, "/v1/streams/logs/ingest"),
            (reqwest::Method::POST, "/_ingest"),
            (reqwest::Method::POST, "/_inbox/test"),
            (reqwest::Method::GET, "/_inbox/test"),
            (reqwest::Method::POST, "/_control"),
            (reqwest::Method::GET, "/_metrics"),
        ] {
            let res = http
                .request(method.clone(), format!("{base}{path}"))
                .bearer_auth(ADMIN_TOKEN)
                .send()
                .await?;
            assert_eq!(
                res.status(),
                StatusCode::NOT_FOUND,
                "Role::Console unexpectedly exposed {method} {path}"
            );
        }

        // I7: Overview ETag + 304 + strict read-your-writes cache invalidation across 20 mutations
        let mut last_etag = String::new();
        for step in 1u64..=10 {
            let stream = format!("s-{step}.js");
            let shards = 4u16;
            let body = serde_json::json!({
                "shards": shards,
                "parallelism": 1,
                "raw": { "type": "object", "prefix": "raw" }
            });
            assert_eq!(
                http.put(format!("{base}/v1/pipelines/{stream}"))
                    .bearer_auth(ADMIN_TOKEN)
                    .json(&body)
                    .send()
                    .await?
                    .status(),
                StatusCode::OK
            );

            // Immediately request /v1/overview with prior ETag — MUST NOT return stale 304!
            let mut req = http
                .get(format!("{base}/v1/overview"))
                .bearer_auth(ADMIN_TOKEN)
                .header(header::ORIGIN, "http://localhost:5173");
            if !last_etag.is_empty() {
                req = req.header(header::IF_NONE_MATCH, &last_etag);
            }
            let ov_res = req.send().await?;
            assert_eq!(
                ov_res.status(),
                StatusCode::OK,
                "stale 304 after PUT step {step}"
            );
            assert_eq!(
                ov_res
                    .headers()
                    .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                    .unwrap(),
                "ETag, Retry-After"
            );
            let new_etag = ov_res
                .headers()
                .get(header::ETAG)
                .unwrap()
                .to_str()?
                .to_owned();
            assert_ne!(new_etag, last_etag);
            let ov: serde_json::Value = ov_res.json().await?;
            assert_eq!(ov["streams"].as_array().unwrap().len(), step as usize);

            // Second GET with fresh ETag MUST return 304 Not Modified
            let cached_304 = http
                .get(format!("{base}/v1/overview"))
                .bearer_auth(ADMIN_TOKEN)
                .header(header::IF_NONE_MATCH, &new_etag)
                .send()
                .await?;
            assert_eq!(cached_304.status(), StatusCode::NOT_MODIFIED);

            // Rescale mutation must immediately invalidate cache
            assert_eq!(
                http.post(format!("{base}/v1/pipelines/{stream}/rescale"))
                    .bearer_auth(ADMIN_TOKEN)
                    .json(&serde_json::json!({ "parallelism": 3 }))
                    .send()
                    .await?
                    .status(),
                StatusCode::OK
            );
            let after_rescale = http
                .get(format!("{base}/v1/overview"))
                .bearer_auth(ADMIN_TOKEN)
                .header(header::IF_NONE_MATCH, &new_etag)
                .send()
                .await?;
            assert_eq!(
                after_rescale.status(),
                StatusCode::OK,
                "stale 304 after rescale"
            );
            last_etag = after_rescale
                .headers()
                .get(header::ETAG)
                .unwrap()
                .to_str()?
                .to_owned();
            let ov2: serde_json::Value = after_rescale.json().await?;
            let found = ov2["streams"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["stream_id"] == stream)
                .unwrap();
            assert_eq!(found["parallelism"], 3);
        }

        srv.abort();
        Ok(())
    }

    #[tokio::test]
    #[ignore = "benchmark"]
    async fn bench_http_overview_64x64_uncached_vs_cached_and_304() -> anyhow::Result<()> {
        let (base, srv, _dir, node) = setup_api(false, false, CorsAllowlist::default()).await?;
        let http = reqwest::Client::new();

        // Populate 64 streams x 64 shards = 4,096 shards
        for i in 0..64 {
            let stream = format!("stream-{i:02}");
            let pipe = control_plane::Pipeline {
                shards: 64,
                parallelism: 8,
                autoscale: true,
                idle_suspend_ms: None,
                max_backlog_bytes: 20 * 1024 * 1024 * 1024,
                window_budget: control_plane::WindowBudget::default(),
                max_state_bytes: 16 * 1024 * 1024,
                raw: Some(Sink::Object {
                    prefix: "raw".into(),
                }),
                compute: None,
            };
            node.request(ControlRequest::Write(Command::Configure {
                stream,
                pipeline: Box::new(pipe),
                now: Some(1),
                check_pending_routes: true,
            }))
            .await?;
        }

        // Direct in-process Api handler benchmark (isolates handler from TCP loopback framing)
        let local_url = "http://127.0.0.1:1".to_owned();
        let mut client = Client::new(
            reqwest::Client::new(),
            vec![local_url.clone()],
            INTERNAL_TOKEN.into(),
        );
        client.use_local(local_url, node.clone());
        let direct_api = Api {
            control: client,
            runtime: crate::compute::runtime()?,
            ingest: None,
            store: None,
            restore_mode: false,
            blocked_authorities: Arc::new(Vec::new()),
            inbox_reads: Arc::new(Semaphore::new(4)),
            overview_cache: Arc::new(RwLock::new(None)),
        };

        let mut nocache_hdr = HeaderMap::new();
        nocache_hdr.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        let warm_direct = overview(State(direct_api.clone()), HeaderMap::new())
            .await
            .unwrap();
        let direct_etag = warm_direct.headers().get(header::ETAG).unwrap().clone();
        let mut inm_hdr = HeaderMap::new();
        inm_hdr.insert(header::IF_NONE_MATCH, direct_etag);

        let handler_iters = 500usize;
        let t_h_nocache = std::time::Instant::now();
        for _ in 0..handler_iters {
            let r = overview(State(direct_api.clone()), nocache_hdr.clone())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
        }
        let dt_h_nocache = t_h_nocache.elapsed();

        let fast_iters = 10_000usize;
        let t_h_cached = std::time::Instant::now();
        for _ in 0..fast_iters {
            let r = overview(State(direct_api.clone()), HeaderMap::new())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
        }
        let dt_h_cached = t_h_cached.elapsed();

        let t_h_304 = std::time::Instant::now();
        for _ in 0..fast_iters {
            let r = overview(State(direct_api.clone()), inm_hdr.clone())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::NOT_MODIFIED);
        }
        let dt_h_304 = t_h_304.elapsed();

        // Loopback TCP HTTP benchmark
        let iters = 200usize;
        let warm = http
            .get(format!("{base}/v1/overview"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?;
        let etag = warm
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()?
            .to_owned();
        let body_len = warm.bytes().await?.len();

        let t_http_nocache = std::time::Instant::now();
        for _ in 0..iters {
            let res = http
                .get(format!("{base}/v1/overview"))
                .bearer_auth(ADMIN_TOKEN)
                .header(header::CACHE_CONTROL, "no-cache")
                .send()
                .await?;
            assert_eq!(res.status(), StatusCode::OK);
            let _ = res.bytes().await?;
        }
        let dt_http_nocache = t_http_nocache.elapsed();

        let t_http_304 = std::time::Instant::now();
        for _ in 0..iters {
            let res = http
                .get(format!("{base}/v1/overview"))
                .bearer_auth(ADMIN_TOKEN)
                .header(header::IF_NONE_MATCH, &etag)
                .send()
                .await?;
            assert_eq!(res.status(), StatusCode::NOT_MODIFIED);
        }
        let dt_http_304 = t_http_304.elapsed();

        let h_nc_us = dt_h_nocache.as_secs_f64() * 1e6 / handler_iters as f64;
        let h_c_us = dt_h_cached.as_secs_f64() * 1e6 / fast_iters as f64;
        let h_304_us = dt_h_304.as_secs_f64() * 1e6 / fast_iters as f64;
        eprintln!(
            "BENCH overview_64x64 (payload={body_len} B): handler_nocache={h_nc_us:.1} us/op, handler_cached_200={h_c_us:.2} us/op ({:.1}x), handler_304={h_304_us:.2} us/op ({:.1}x) | tcp_nocache={:.2} ms/op, tcp_304={:.2} ms/op ({:.1}x)",
            h_nc_us / h_c_us,
            h_nc_us / h_304_us,
            dt_http_nocache.as_secs_f64() * 1e3 / iters as f64,
            dt_http_304.as_secs_f64() * 1e3 / iters as f64,
            dt_http_nocache.as_secs_f64() / dt_http_304.as_secs_f64(),
        );
        srv.abort();
        Ok(())
    }

    #[tokio::test]
    async fn cluster_admin_endpoints_and_dual_token_rotation_work() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let local_url = "http://127.0.0.1:1".to_owned();
        let node = Control::open_native(NativeOptions::single(
            dir.path().to_path_buf(),
            local_url.clone(),
            INTERNAL_TOKEN.to_owned(),
        ))
        .await?;
        let mut client = Client::new(
            reqwest::Client::new(),
            vec![local_url.clone()],
            INTERNAL_TOKEN.to_owned(),
        );
        client.use_local(local_url, node.clone());
        let api = Api {
            control: client,
            runtime: crate::compute::runtime()?,
            ingest: None,
            store: None,
            restore_mode: false,
            blocked_authorities: Arc::new(Vec::new()),
            inbox_reads: Arc::new(Semaphore::new(4)),
            overview_cache: Arc::new(RwLock::new(None)),
        };
        let prev_token = "previous-admin-token-987654";
        let app = management_router(
            api,
            Auth::with_previous(ADMIN_TOKEN, Some(prev_token)),
            CorsAllowlist::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let http = reqwest::Client::new();

        // Both primary and previous admin tokens are accepted during rotation; unknown rejected.
        let r1 = http
            .get(format!("{base}/v1/cluster"))
            .bearer_auth(prev_token)
            .send()
            .await?;
        assert_eq!(r1.status(), StatusCode::OK);
        let body: serde_json::Value = r1.json().await?;
        assert_eq!(body["backend"], "native");
        assert_eq!(body["native"]["voter_count"], 1);
        assert_eq!(body["native"]["quorum_size"], 1);

        let bad = http
            .get(format!("{base}/v1/cluster"))
            .bearer_auth("wrong-token-00000000")
            .send()
            .await?;
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

        // Transfer leader on single-voter cluster returns 400 Invalid cleanly.
        let xfer = http
            .post(format!("{base}/v1/cluster/transfer-leader"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&serde_json::json!({}))
            .send()
            .await?;
        assert_eq!(xfer.status(), StatusCode::BAD_REQUEST);

        // Invalid peer URL on AddLearner is rejected with 400 before hitting consensus.
        let bad_url = http
            .post(format!("{base}/v1/cluster/members"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&serde_json::json!({
                "op": "add_learner",
                "node_id": 2,
                "url": "http://127.0.0.1:9002/path-not-allowed"
            }))
            .send()
            .await?;
        assert_eq!(bad_url.status(), StatusCode::BAD_REQUEST);

        // AddLearner with valid URL commits cleanly, and TriggerSnapshot produces a snapshot.
        let add_ok = http
            .post(format!("{base}/v1/cluster/members"))
            .bearer_auth(ADMIN_TOKEN)
            .json(&serde_json::json!({
                "op": "add_learner",
                "node_id": 2,
                "url": "http://127.0.0.1:19992"
            }))
            .send()
            .await?;
        assert_eq!(add_ok.status(), StatusCode::OK);
        let add_json: serde_json::Value = add_ok.json().await?;
        assert!(add_json["membership"]["learners"]["2"].is_string());

        let snap_ok = http
            .post(format!("{base}/v1/cluster/snapshot"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await?;
        assert_eq!(snap_ok.status(), StatusCode::OK);
        let snap_json: serde_json::Value = snap_ok.json().await?;
        assert!(snap_json["last_included_index"].as_u64().unwrap() >= 1);

        srv.abort();
        node.shutdown().await;
        Ok(())
    }

    #[test]
    fn prop_b16_dual_token_rotation_and_peer_url_validation() {
        let mut rng = 0xB160_1234_u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _ in 0..100 {
            let primary = format!("tok-primary-{:016x}", next());
            let prev = format!("tok-prev-{:016x}", next());
            let other = format!("tok-other-{:016x}", next());
            let auth = Auth::with_previous(&primary, Some(&prev));
            assert!(auth.matches(&primary));
            assert!(auth.matches(&prev));
            assert!(!auth.matches(&other));
            assert!(!auth.matches(""));
            let single = Auth::new(&primary);
            assert!(single.matches(&primary) && !single.matches(&prev));
        }

        // Valid origins (IPv4, DNS, IPv6, optional trailing slash) normalize cleanly without trailing '/'.
        for (raw, expected) in [
            ("http://127.0.0.1:8080", "http://127.0.0.1:8080"),
            (
                "https://node-1.internal:9443/",
                "https://node-1.internal:9443",
            ),
            ("http://[::1]:8080", "http://[::1]:8080"),
        ] {
            assert_eq!(validate_peer_endpoint(raw).unwrap(), expected);
        }
        // Invalid URLs (userinfo, path, query, fragment, bad scheme, bad port) MUST be rejected.
        for bad in [
            "",
            "ftp://127.0.0.1:8080",
            "http://user:pass@127.0.0.1:8080",
            "http://127.0.0.1:8080/api",
            "http://127.0.0.1:8080?x=1",
            "http://127.0.0.1:8080#frag",
            "http://127.0.0.1:99999",
            "http://:8080",
        ] {
            assert!(validate_peer_endpoint(bad).is_err(), "must reject {bad}");
        }
    }
}
