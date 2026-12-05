use std::sync::Arc;
use std::time::Duration;

use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use control_plane::{
    Client, Command, ComputeRecovery, DeliveryReroute, Lane, Problem, RESTORE_CHUNK_BYTES, Reply,
    Request as ControlRequest, ResponseBody, RestoreSource, Sink,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::{TryStreamExt, stream};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::ingest::Ingest;

mod pipeline;

#[derive(Clone)]
pub struct Api {
    pub(crate) control: Client,
    pub(crate) runtime: Arc<RuntimeEnv>,
    pub(crate) ingest: Option<Ingest>,
    pub(crate) store: opendal::Operator,
    pub(crate) restore_mode: bool,
    pub(crate) blocked_authorities: Arc<Vec<String>>,
    pub(crate) inbox_reads: Arc<Semaphore>,
}

#[derive(Clone)]
pub struct Auth([u8; 32]);

#[derive(Clone)]
pub struct RelayRoute;

impl Auth {
    pub fn new(token: &str) -> Self {
        Self(Sha256::digest(token.as_bytes()).into())
    }
}

pub async fn authorize(State(auth): State<Auth>, req: Request, next: Next) -> Response {
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if token
        .is_some_and(|token| bool::from(auth.0.ct_eq(Sha256::digest(token.as_bytes()).as_slice())))
    {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response()
    }
}

pub fn router(api: Api, write: Auth, admin: Auth, internal: Auth) -> Router {
    let ingestion = Router::new()
        .route("/v1/streams/{stream}/ingest", post(crate::ingest::handle))
        .route_layer(middleware::from_fn_with_state(write, authorize));
    let management = Router::new()
        .route("/v1/streams/{stream}/status", get(status))
        .route("/v1/streams/{stream}/watermark", post(watermark))
        .route("/v1/streams/{stream}/restore", post(restore_stream))
        .route("/v1/pipelines/{stream}", put(configure))
        .route("/v1/pipelines/{stream}/rescale", post(rescale))
        .route(
            "/v1/streams/{stream}/compute-failures/{shard}/{id}",
            post(recover_compute),
        )
        .route(
            "/v1/streams/{stream}/delivery-failures/{lane}/{shard}/{id}/reroute",
            post(reroute_delivery),
        )
        .route(
            "/v1/streams/{stream}/quarantine/{id}",
            get(isolation).delete(delete_isolation),
        )
        .layer(DefaultBodyLimit::max(256 * 1024))
        .route_layer(middleware::from_fn_with_state(admin, authorize));
    let relay = Router::new()
        .route("/_ingest/{stream}", post(crate::ingest::handle))
        .layer(Extension(RelayRoute))
        .route_layer(middleware::from_fn_with_state(internal.clone(), authorize));
    let inbox = Router::new()
        .route("/_inbox/{name}", post(inbox))
        .layer(DefaultBodyLimit::max(wal_format::MAX_PAYLOAD_BYTES))
        .route_layer(middleware::from_fn_with_state(internal, authorize));
    ingestion
        .merge(management)
        .merge(relay)
        .merge(inbox)
        .with_state(api)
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

async fn configure(
    State(api): State<Api>,
    Path(stream): Path<String>,
    Json(body): Json<Box<RawValue>>,
) -> Result<impl IntoResponse, Response> {
    check_stream(&stream).map_err(IntoResponse::into_response)?;
    let (mut pipeline, dql) = pipeline::parse(&body)?;
    for sink in pipeline
        .raw
        .iter()
        .chain(pipeline.compute.iter().map(|compute| &compute.sink))
    {
        validate_sink(sink, &api.blocked_authorities).map_err(IntoResponse::into_response)?;
    }
    if let Some(compute) = &mut pipeline.compute {
        let dql = dql.as_deref().map(|query| (stream.as_str(), query));
        crate::compute::validate(api.runtime, compute, dql)
            .await
            .map_err(|err| ApiError::invalid(format!("{err:#}")).into_response())?;
    }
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
    if result.is_ok()
        && let Some(ingest) = &api.ingest
    {
        ingest.invalidate_stream(&stream);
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
    if result.is_ok()
        && let Some(ingest) = &api.ingest
    {
        ingest.invalidate_stream(&stream);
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
        Reply::Unit(Ok(())) => Ok(StatusCode::NO_CONTENT),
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
        Reply::Rerouted(Ok(count)) => Ok(Json(serde_json::json!({ "rerouted": count }))),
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
        Reply::Unit(Ok(())) => Ok(StatusCode::NO_CONTENT),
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
    let key = format!("inbox/{name}/{:x}", Sha256::digest(id));
    if !crate::storage::put_if_absent(&api.store, &key, body.clone(), &kind)
        .await
        .map_err(ApiError::unavailable)?
    {
        let _permit = api
            .inbox_reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApiError::busy())?;
        let metadata = timeout(Duration::from_secs(15), api.store.stat(&key))
            .await
            .map_err(|error| ApiError::unavailable(error.into()))?
            .map_err(|error| ApiError::unavailable(error.into()))?;
        if metadata.content_type() != Some(kind.as_str())
            || metadata.content_length() != body.len() as u64
            || timeout(Duration::from_secs(15), api.store.read(&key))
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
    let key = control_plane::manifest_key(&name, point.epoch);
    let body = timeout(Duration::from_secs(30), api.store.read(&key))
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
    let store = &api.store;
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
        Reply::Unit(Ok(())) => Ok(StatusCode::NO_CONTENT),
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
