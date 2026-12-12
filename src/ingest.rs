use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use arrow_schema::SchemaRef;
use axum::{
    Json,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{StatusCode, header},
    response::IntoResponse,
};
use bytes::Bytes;
use control_plane::{
    Admission, Client, Command, Part, PipelineView, Problem, Receipt, RelayOrigin, Reply,
    Request as ControlRequest, ResponseBody, Sink, WAL_OBJECTS, relay_key,
};
use opendal::Operator;
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout};
use uuid::Uuid;
use wal_format::{ARROW, BatchHeader, Frame, MAX_PAYLOAD_BYTES, NDJSON, PROTOBUF, Writer};

use crate::api::{Api, ApiError, ApiResult, RelayRoute, check_stream, optional_header};
use crate::{payload, storage};

const GROUP_BYTES: usize = 8 * 1024 * 1024;
const GROUP_WAIT: Duration = Duration::from_millis(200);
const GROUP_IDLE: Duration = Duration::from_millis(20);
const GROUP_BUSY_IDLE: Duration = Duration::from_millis(70);
const HOT_SHARD_REQUESTS: usize = 16;
const GROUP_REQUESTS: usize = 64;
const DEFAULT_UPLOADS: usize = 16;
const DEFAULT_INGEST_CONCURRENCY: usize = 256;
const PIPELINE_CACHE_TTL: Duration = Duration::from_millis(500);
const MAX_CACHED_PIPELINES: usize = 4096;

#[derive(Clone)]
pub struct Ingest {
    tx: mpsc::Sender<Queued>,
    bodies: Arc<Semaphore>,
    queue_kib: Arc<Semaphore>,
    round_robin: Arc<AtomicU64>,
    cache: Arc<RwLock<IngestCache>>,
}

#[derive(Default)]
struct IngestCache {
    pipelines: HashMap<String, (Instant, Arc<CachedPipeline>)>,
}

struct CachedPipeline {
    config: PipelineView,
    compute_schema: Option<SchemaRef>,
    named_schemas: HashMap<String, SchemaRef>,
    routed_schema_raw: Option<serde_json::Value>,
    routed_schema: Option<SchemaRef>,
}

impl CachedPipeline {
    fn build(config: PipelineView, routed: Option<&serde_json::Value>) -> Result<Self> {
        let mut compute_schema = None;
        let mut named_schemas = HashMap::new();
        if let Some(compute) = &config.pipeline.compute {
            compute_schema = Some(payload::schema(&compute.schema)?);
            for (name, schema) in &compute.inputs {
                named_schemas.insert(name.clone(), payload::schema(schema)?);
            }
        }
        let routed_schema = routed.map(payload::schema).transpose()?;
        Ok(Self {
            config,
            compute_schema,
            named_schemas,
            routed_schema_raw: routed.cloned(),
            routed_schema,
        })
    }

    fn schema_for(
        &self,
        source: Option<&str>,
        partitioned: bool,
        timestamped: bool,
        routes: bool,
    ) -> ApiResult<Option<SchemaRef>> {
        if routes && !partitioned {
            return Err(ApiError::invalid("stream routes require X-Partition-Key"));
        }
        if let Some(compute) = &self.config.pipeline.compute {
            if compute.event_time && !timestamped {
                return Err(ApiError::invalid(
                    "event-time pipelines require X-Event-Time-Ms",
                ));
            }
            if !partitioned
                && self.config.pipeline.shards > 1
                && !compute.global_window
                && !compute.inputs.is_empty()
            {
                return Err(ApiError::invalid(
                    "multi-input pipelines require X-Partition-Key",
                ));
            }
            match source {
                Some(name) => self
                    .named_schemas
                    .get(name)
                    .cloned()
                    .map(Some)
                    .ok_or_else(|| ApiError::invalid("unknown input source")),
                None => Ok(self.compute_schema.clone()),
            }
        } else if source.is_some() {
            Err(ApiError::invalid("unknown input source"))
        } else {
            Ok(self.routed_schema.clone())
        }
    }
}

pub struct Batcher {
    rx: mpsc::Receiver<Queued>,
    control: Client,
    store: Operator,
    uploads: usize,
}

struct Queued {
    body: Bytes,
    payload_sha256: [u8; 32],
    part: Part,
    reply: oneshot::Sender<Result<Receipt, Problem>>,
}

// The validator, encoder and stale-pipeline retry may outlive one another.
// Keep one reservation until the last Bytes handle drops, including on cancellation.
struct IngestBody {
    data: Bytes,
    _capacity: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for IngestBody {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Ingest {
    pub fn channel(control: Client, store: Operator) -> (Self, Batcher) {
        let concurrency = std::env::var("RUSTFLUX_INGEST_CONCURRENCY")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&n| (1..=2048).contains(&n))
            .unwrap_or(DEFAULT_INGEST_CONCURRENCY);
        let uploads = std::env::var("RUSTFLUX_INGEST_UPLOADS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&n| (1..=64).contains(&n))
            .unwrap_or(DEFAULT_UPLOADS);
        let (tx, rx) = mpsc::channel(concurrency.max(128));
        let round_robin = u64::from_le_bytes(
            Uuid::now_v7().as_bytes()[8..]
                .try_into()
                .expect("UUID tail"),
        );
        (
            Self {
                tx,
                bodies: Arc::new(Semaphore::new(concurrency)),
                queue_kib: Arc::new(Semaphore::new(64 * 1024)),
                round_robin: Arc::new(AtomicU64::new(round_robin)),
                cache: Arc::new(RwLock::new(IngestCache::default())),
            },
            Batcher {
                rx,
                control,
                store,
                uploads,
            },
        )
    }

    pub fn invalidate_stream(&self, stream: &str) {
        let mut cache = self.cache.write().expect("ingest cache write lock");
        cache.pipelines.remove(stream);
    }

    fn cached_pipeline(&self, stream: &str) -> Option<Arc<CachedPipeline>> {
        let cache = self.cache.read().expect("ingest cache read lock");
        cache
            .pipelines
            .get(stream)
            .filter(|(at, _)| at.elapsed() < PIPELINE_CACHE_TTL)
            .map(|(_, entry)| Arc::clone(entry))
    }

    fn update_pipeline(
        &self,
        stream: &str,
        config: PipelineView,
        routed: Option<&serde_json::Value>,
    ) -> Result<Arc<CachedPipeline>> {
        {
            let cache = self.cache.read().expect("ingest cache read lock");
            if let Some((at, existing)) = cache.pipelines.get(stream)
                && existing.config.revision == config.revision
                && existing.config.pipeline == config.pipeline
                && existing.routed_schema_raw.as_ref() == routed
                && at.elapsed() < PIPELINE_CACHE_TTL / 2
            {
                return Ok(existing.clone());
            }
        }
        {
            let mut cache = self.cache.write().expect("ingest cache write lock");
            if let Some((at, existing)) = cache.pipelines.get_mut(stream)
                && existing.config.revision == config.revision
                && existing.config.pipeline == config.pipeline
                && existing.routed_schema_raw.as_ref() == routed
            {
                *at = Instant::now();
                return Ok(existing.clone());
            }
        }
        let parsed = Arc::new(CachedPipeline::build(config, routed)?);
        let mut cache = self.cache.write().expect("ingest cache write lock");
        let now = Instant::now();
        if cache.pipelines.len() >= MAX_CACHED_PIPELINES && !cache.pipelines.contains_key(stream) {
            // Make room in batches without forcing all recently refreshed
            // streams to read their configuration from the control plane again.
            let mut fetched: Vec<_> = cache.pipelines.values().map(|(at, _)| *at).collect();
            let cutoff = *fetched.select_nth_unstable(MAX_CACHED_PIPELINES / 8 - 1).1;
            cache
                .pipelines
                .retain(|_, (at, _)| *at > cutoff && now.duration_since(*at) < PIPELINE_CACHE_TTL);
        }
        cache
            .pipelines
            .insert(stream.to_owned(), (now, Arc::clone(&parsed)));
        Ok(parsed)
    }
}

pub async fn handle(
    State(api): State<Api>,
    Path(stream): Path<String>,
    request: Request,
) -> ApiResult<impl IntoResponse> {
    check_stream(&stream)?;
    let ingest = api
        .ingest
        .ok_or_else(|| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "ingest unavailable"))?;
    let request_slot = ingest
        .bodies
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::busy())?;
    let headers = request.headers();
    let relay = request
        .extensions()
        .get::<RelayRoute>()
        .map(|_| relay_origin(headers))
        .transpose()?;
    let kind = optional_header(headers, "content-type")?
        .map(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
        .filter(|kind| matches!(kind.as_str(), ARROW | NDJSON | PROTOBUF))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported content type",
            )
        })?;
    let encoding = optional_header(headers, "content-encoding")?
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !matches!(encoding.as_str(), "" | "identity" | "zstd" | "lz4") {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported content encoding",
        ));
    }
    let partition = optional_header(headers, "x-partition-key")?;
    let idem = match &relay {
        Some(origin) => Some(relay_key(&origin.batch_id)),
        None => optional_header(headers, "x-idempotency-key")?,
    };
    let schema_version = optional_header(headers, "x-schema-version")?;
    let event_time_ms = optional_header(headers, "x-event-time-ms")?
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| ApiError::invalid("invalid X-Event-Time-Ms"))
        })
        .transpose()?;
    let source = optional_header(headers, "x-input-source")?.filter(|name| name != "input");
    if headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|len| len.parse::<usize>().ok())
        .is_some_and(|len| len > MAX_PAYLOAD_BYTES)
    {
        return Err(too_large());
    }
    let body = timeout(
        Duration::from_secs(15),
        to_bytes(request.into_body(), MAX_PAYLOAD_BYTES),
    )
    .await
    .map_err(|_| ApiError::new(StatusCode::REQUEST_TIMEOUT, "request body timed out"))?
    .map_err(|err| {
        use std::error::Error;
        if err
            .source()
            .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
        {
            too_large()
        } else {
            ApiError::invalid("could not read request body")
        }
    })?;
    let queue = ingest.queue_kib.clone();
    let media = kind.clone();
    let receipt_hash = idem.as_ref().map(|_| {
        let mut hash = Sha256::new();
        if let Some(time) = event_time_ms {
            hash.update(b"rustflux-event-time-v1\0");
            hash.update(time.to_le_bytes());
        }
        if let Some(source) = &source {
            hash.update(b"rustflux-input-source-v1\0");
            hash.update((source.len() as u64).to_le_bytes());
            hash.update(source);
        }
        for value in [
            Some(media.as_str()),
            partition.as_deref(),
            schema_version.as_deref(),
        ] {
            let value = value.unwrap_or_default();
            hash.update((value.len() as u64).to_le_bytes());
            hash.update(value);
        }
        hash
    });
    let prefetched_entry = idem
        .is_none()
        .then(|| ingest.cached_pipeline(&stream))
        .flatten();
    let prefetched_schema = prefetched_entry.as_ref().map(|entry| {
        let routes = entry
            .config
            .pipeline
            .raw
            .as_ref()
            .and_then(Sink::stream_input)
            .is_some();
        entry.schema_for(
            source.as_deref(),
            partition.is_some(),
            event_time_ms.is_some(),
            routes,
        )
    });
    let fused_schema = match &prefetched_schema {
        Some(Ok(schema)) => Some(schema.clone()),
        _ => None,
    };
    let inline_fast = (encoding.is_empty() || encoding == "identity")
        && body.len() <= 8 * 1024
        && fused_schema.as_ref().is_none_or(Option::is_none);
    let prepare_body = move || {
        let body = match payload::decompress(&body, &encoding)
            .map_err(|err| ApiError::invalid(err.to_string()))?
        {
            Some(decoded) => Bytes::from(decoded),
            None => body,
        };
        if body.len() > MAX_PAYLOAD_BYTES {
            return Err(too_large());
        }
        let capacity = queue
            .try_acquire_many_owned(body.len().div_ceil(1024).max(1) as u32)
            .map_err(|_| ApiError::busy())?;
        let body = Bytes::from_owner(IngestBody {
            data: body,
            _capacity: capacity,
        });
        let (payload_sha256, digest): ([u8; 32], [u8; 32]) = if let Some(mut hash) = receipt_hash {
            let mut payload_hash = Sha256::new();
            for chunk in body.chunks(16 * 1024) {
                payload_hash.update(chunk);
                hash.update(chunk);
            }
            (payload_hash.finalize().into(), hash.finalize().into())
        } else {
            // Every frame needs an integrity checksum. Only keyed writes retain a receipt digest.
            (Sha256::digest(&body).into(), [0; 32])
        };
        let fused_count = fused_schema.map(|schema| {
            payload::count(&body, &media, schema).map_err(|err| ApiError::invalid(err.to_string()))
        });
        Ok::<_, ApiError>((body, payload_sha256, digest, request_slot, fused_count))
    };
    let (body, payload_sha256, digest, request_slot, fused_count) = if inline_fast {
        prepare_body()?
    } else {
        tokio::task::spawn_blocking(prepare_body)
            .await
            .map_err(|err| ApiError::unavailable(err.into()))??
    };

    let mut request_slot = Some(request_slot);
    let mut cached_only = idem.is_none();
    let mut rejected_revision = None;
    let mut prevalidated = match (prefetched_entry, prefetched_schema, fused_count) {
        (Some(entry), Some(Ok(_)), Some(Ok(records))) => Some((entry, records)),
        (Some(entry), Some(Ok(_)), Some(Err(error))) | (Some(entry), Some(Err(error)), None) => {
            rejected_revision = Some((entry, error));
            cached_only = false;
            None
        }
        _ => None,
    };
    for attempt in 0..2 {
        let (entry, pre_records) = if let Some((entry, records)) = prevalidated.take() {
            (entry, Some(records))
        } else {
            let (entry, from_cache) =
                if cached_only && let Some(cached) = ingest.cached_pipeline(&stream) {
                    (cached, true)
                } else {
                    let entry = match api
                        .control
                        .request(ControlRequest::Admit {
                            stream: stream.clone(),
                            key: idem.clone(),
                            digest,
                        })
                        .await
                        .map_err(ApiError::unavailable)?
                    {
                        ResponseBody::Admit(result) => match result? {
                            Admission::Duplicate(receipt) => {
                                return Ok((StatusCode::ACCEPTED, Json(receipt)));
                            }
                            Admission::Pipeline(config) => ingest
                                .update_pipeline(&stream, *config, None)
                                .map_err(ApiError::unavailable)?,
                            Admission::Routed { config, schema } => ingest
                                .update_pipeline(&stream, *config, Some(&schema))
                                .map_err(ApiError::unavailable)?,
                        },
                        _ => {
                            return Err(ApiError::unavailable(anyhow!(
                                "unexpected admission response"
                            )));
                        }
                    };
                    (entry, false)
                };
            if let Some((rejected, error)) = rejected_revision.take()
                && rejected.config.revision == entry.config.revision
                && rejected.routed_schema_raw == entry.routed_schema_raw
            {
                return Err(error);
            }
            let routes = entry
                .config
                .pipeline
                .raw
                .as_ref()
                .and_then(Sink::stream_input)
                .is_some();
            let validated = match entry.schema_for(
                source.as_deref(),
                partition.is_some(),
                event_time_ms.is_some(),
                routes,
            ) {
                Ok(schema) => {
                    let held_slot = match request_slot.take() {
                        Some(permit) => permit,
                        None => ingest
                            .bodies
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| ApiError::busy())?,
                    };
                    let body = body.clone();
                    let kind = kind.clone();
                    // Retain both permits while decoding, even if the HTTP request is canceled.
                    let (records, held_slot) = tokio::task::spawn_blocking(move || {
                        (payload::count(&body, &kind, schema), held_slot)
                    })
                    .await
                    .map_err(|err| ApiError::unavailable(err.into()))?;
                    request_slot = Some(held_slot);
                    match records {
                        Ok(records) => Ok(records),
                        Err(err) => Err(ApiError::invalid(err.to_string())),
                    }
                }
                Err(error) => Err(error),
            };
            let records = match validated {
                Ok(records) => records,
                Err(error) if from_cache => {
                    rejected_revision = Some((entry, error));
                    cached_only = false;
                    continue;
                }
                Err(error) => return Err(error),
            };
            (entry, Some(records))
        };
        let records = pre_records.expect("validated record count");
        let config = &entry.config;
        let routes = config
            .pipeline
            .raw
            .as_ref()
            .and_then(Sink::stream_input)
            .is_some();
        let shard_key = partition.as_ref().map_or_else(
            || ingest.round_robin.fetch_add(1, Ordering::Relaxed),
            |key| {
                u64::from_le_bytes(
                    Sha256::digest(key.as_bytes())[..8]
                        .try_into()
                        .expect("hash prefix"),
                )
            },
        );
        let shard = (shard_key % u64::from(config.pipeline.shards)) as u16;
        let part = Part {
            stream: stream.clone(),
            revision: config.revision,
            shard,
            batch_id: Uuid::now_v7().to_string(),
            idem: idem.clone(),
            digest,
            records,
            content_type: kind.clone(),
            schema_version: schema_version.clone(),
            event_time_ms,
            source: source.clone(),
            partition: if routes || relay.is_some() {
                partition.clone()
            } else {
                None
            },
            relay: relay.clone(),
            frame: Frame::default(),
        };
        let (reply, response) = oneshot::channel();
        ingest
            .tx
            .try_send(Queued {
                body: body.clone(),
                payload_sha256,
                part,
                reply,
            })
            .map_err(|err| {
                if matches!(err, mpsc::error::TrySendError::Full(_)) {
                    ApiError::busy()
                } else {
                    ApiError::unavailable(anyhow!("batch writer stopped"))
                }
            })?;
        drop(request_slot.take());
        match response
            .await
            .map_err(|err| ApiError::unavailable(err.into()))?
        {
            Ok(receipt) => {
                return Ok((StatusCode::ACCEPTED, Json(receipt)));
            }
            Err(Problem::StalePipeline) if attempt == 0 => {
                ingest.invalidate_stream(&stream);
                cached_only = false;
                continue;
            }
            Err(problem) => return Err(problem.into()),
        }
    }
    Err(Problem::StalePipeline.into())
}

fn relay_origin(headers: &axum::http::HeaderMap) -> ApiResult<RelayOrigin> {
    let required = |name| {
        optional_header(headers, name)?.ok_or_else(|| ApiError::invalid(format!("missing {name}")))
    };
    let stream = required("x-stream-id")?;
    check_stream(&stream)?;
    let batch_id = required("x-batch-id")?;
    Uuid::parse_str(&batch_id).map_err(|_| ApiError::invalid("invalid source batch id"))?;
    Ok(RelayOrigin {
        stream,
        batch_id,
        shard: required("x-virtual-shard")?
            .parse()
            .map_err(|_| ApiError::invalid("invalid source shard"))?,
        seq_start: required("x-seq-start")?
            .parse()
            .map_err(|_| ApiError::invalid("invalid source sequence"))?,
    })
}

fn too_large() -> ApiError {
    ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request exceeds 16 MiB")
}

impl Batcher {
    pub async fn run(mut self) {
        let mut uploads = JoinSet::new();
        let mut last_received = None;
        while let Some(first) = self.rx.recv().await {
            let received = Instant::now();
            let mut idle = if last_received
                .is_some_and(|last| received.duration_since(last) < GROUP_BUSY_IDLE)
            {
                GROUP_BUSY_IDLE
            } else {
                GROUP_IDLE
            };
            last_received = Some(received);
            while uploads.len() >= self.uploads {
                join_upload(uploads.join_next().await);
            }
            let mut bytes = first.body.len();
            let mut group = vec![first];
            let deadline = Instant::now() + GROUP_WAIT;
            let mut wait_for_full_group = false;
            while bytes < GROUP_BYTES && group.len() < GROUP_REQUESTS {
                tokio::select! {
                    biased;
                    _ = sleep_until(deadline) => break,
                    next = self.rx.recv() => {
                        let Some(next) = next else { break; };
                        bytes += next.body.len();
                        group.push(next);
                        last_received = Some(Instant::now());
                        idle = GROUP_BUSY_IDLE;
                    }
                    _ = tokio::time::sleep(idle), if !wait_for_full_group => {
                        let shards = group.iter().map(|q| (q.part.stream.as_str(), q.part.shard));
                        if !has_hot_shard(shards) {
                            break;
                        }
                        // This group already fills a shard lease; further arrivals cannot undo that.
                        wait_for_full_group = true;
                    }
                }
            }
            // Isolate WAL objects per stream so a blocked or quarantined stream
            // cannot pin WAL objects belonging to healthy streams.
            let mut by_stream: BTreeMap<String, Vec<Queued>> = BTreeMap::new();
            for item in group {
                by_stream
                    .entry(item.part.stream.clone())
                    .or_default()
                    .push(item);
            }
            for (_, stream_group) in by_stream {
                while uploads.len() >= self.uploads {
                    join_upload(uploads.join_next().await);
                }
                let store = self.store.clone();
                let control = self.control.clone();
                uploads.spawn(async move {
                    flush(stream_group, control, store).await;
                });
            }
            while let Some(joined) = uploads.try_join_next() {
                join_upload(Some(joined));
            }
        }
        while let Some(joined) = uploads.join_next().await {
            join_upload(Some(joined));
        }
    }
}

fn has_hot_shard<'a>(mut shards: impl ExactSizeIterator<Item = (&'a str, u16)>) -> bool {
    if shards.len() < HOT_SHARD_REQUESTS {
        return false;
    }
    let mut counts = HashMap::new();
    shards.any(|shard| {
        let count = counts.entry(shard).or_insert(0);
        *count += 1;
        *count >= HOT_SHARD_REQUESTS
    })
}

fn join_upload(result: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(error)) = result {
        tracing::error!(%error, "batch upload task stopped");
    }
}

async fn flush(mut group: Vec<Queued>, control: Client, store: Operator) {
    group.sort_by(|a, b| (a.part.shard, &a.part.stream).cmp(&(b.part.shard, &b.part.stream)));
    let group = match tokio::task::spawn_blocking(move || pack(group)).await {
        Ok(Ok(packed)) => packed,
        Ok(Err(error)) => {
            tracing::error!(%error, "could not encode WAL");
            return;
        }
        Err(error) => {
            tracing::error!(%error, "WAL encoder stopped");
            return;
        }
    };
    let (bytes, parts, senders) = group;
    let object = format!("{WAL_OBJECTS}{}", Uuid::now_v7());
    match persist(control, store, object, parts, bytes).await {
        Ok(outcome) => {
            for (reply, result) in senders.into_iter().zip(outcome) {
                let _ = reply.send(result);
            }
        }
        Err(error) => {
            tracing::warn!(%error, "WAL flush could not be confirmed");
            drop(senders);
        }
    }
}

type Packed = (
    Vec<u8>,
    Vec<Part>,
    Vec<oneshot::Sender<Result<Receipt, Problem>>>,
);

fn pack(group: Vec<Queued>) -> Result<Packed> {
    let estimated_bytes: usize = group
        .iter()
        .map(|q| q.body.len() / 2 + 256)
        .sum::<usize>()
        .min(MAX_PAYLOAD_BYTES);
    let mut wal = Writer::with_capacity(estimated_bytes, group.len());
    let mut senders = Vec::with_capacity(group.len());
    let mut parts = Vec::with_capacity(group.len());
    for request in group {
        let Queued {
            body,
            payload_sha256,
            mut part,
            reply,
        } = request;
        part.frame = wal.push_with_sha256(
            BatchHeader {
                stream: part.stream.clone(),
                batch_id: part.batch_id.clone(),
                shard: part.shard,
                records: part.records,
                created_ms: control_plane::now_ms(),
                content_type: part.content_type.clone(),
                schema_version: part.schema_version.clone(),
                event_time_ms: part.event_time_ms,
                source: part.source.clone(),
                partition: part.partition.clone(),
            },
            &body,
            payload_sha256,
        )?;
        parts.push(part);
        senders.push(reply);
    }
    Ok((wal.finish()?, parts, senders))
}

async fn persist(
    control: Client,
    store: Operator,
    object: String,
    parts: Vec<Part>,
    bytes: Vec<u8>,
) -> Result<Vec<control_plane::Outcome<Receipt>>> {
    match control
        .write(Command::Prepare {
            object: object.clone(),
            now: 0,
        })
        .await?
    {
        Reply::Unit(Ok(())) => {}
        reply => anyhow::bail!("could not reserve WAL upload: {reply:?}"),
    }
    storage::put_once(&store, &object, bytes, "application/octet-stream")
        .await
        .context("WAL PUT failed")?;
    let count = parts.len();
    let command = Command::Commit {
        object,
        parts,
        now: 0,
        limits: Default::default(),
    };
    let mut last_error = anyhow!("could not confirm WAL commit");
    for delay_ms in [0u64, 100, 250, 500, 1000] {
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        match control.write(command.clone()).await {
            Ok(Reply::Commit(Ok(receipts))) if receipts.len() == count => return Ok(receipts),
            Ok(Reply::Commit(Err(Problem::Expired))) => {
                anyhow::bail!("WAL upload reservation expired before commit");
            }
            Ok(reply) => anyhow::bail!("could not confirm WAL commit: {reply:?}"),
            Err(error) => {
                tracing::debug!(%error, "retrying WAL commit with same object");
                last_error = error;
            }
        }
    }
    Err(last_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quiet_groups_coalesce_by_stream_and_shard() {
        let mut group: Vec<_> = (0..16u16).map(|shard| ("a", shard)).collect();
        group.extend(std::iter::repeat_n(("b", 0), 15));
        assert!(!has_hot_shard(group.iter().copied()));
        group.push(("b", 0));
        assert!(has_hot_shard(group.iter().copied()));
    }

    #[tokio::test]
    async fn waiting_for_commit_keeps_the_retry_body_within_the_ingest_budget() -> Result<()> {
        let store = Operator::new(opendal::services::Memory::default())?.finish();
        let control = Client::new(
            reqwest::Client::new(),
            vec!["http://127.0.0.1:1".into()],
            "test-token-123456".into(),
        );
        let (mut ingest, mut batcher) = Ingest::channel(control.clone(), store);
        ingest.queue_kib = Arc::new(Semaphore::new(1));
        let runtime = crate::compute::runtime()?;
        ingest.update_pipeline(
            "logs",
            PipelineView {
                revision: 1,
                pipeline: serde_json::from_value(serde_json::json!({
                    "shards": 1, "parallelism": 1, "raw": {"type": "object", "prefix": "logs"}
                }))?,
            },
            None,
        )?;
        let api = Api {
            control,
            runtime,
            ingest: Some(ingest),
            store: None,
            restore_mode: false,
            blocked_authorities: Default::default(),
            inbox_reads: Arc::new(Semaphore::new(1)),
            overview_cache: Default::default(),
        };
        let send = || {
            handle(
                State(api.clone()),
                Path("logs".into()),
                Request::builder()
                    .header(header::CONTENT_TYPE, NDJSON)
                    .body(axum::body::Body::from("{}\n"))
                    .unwrap(),
            )
        };
        let first = send();
        tokio::pin!(first);
        let queued = tokio::select! {
            Some(item) = batcher.rx.recv() => item,
            _ = &mut first => panic!("admission failed before enqueue"),
        };
        let (_, _, replies) = pack(vec![queued])?;
        tokio::select! {
            result = send() => assert!(matches!(result, Err(e) if e.code == StatusCode::TOO_MANY_REQUESTS)),
            Some(_) = batcher.rx.recv() => panic!("an unconfirmed payload escaped the byte budget"),
        }
        drop(replies);
        assert!(first.await.is_err());
        tokio::select! {
            Some(_) = batcher.rx.recv() => (),
            _ = send() => panic!("capacity was not returned after the failed upload"),
        }
        Ok(())
    }

    #[test]
    fn routed_schema_change_refreshes_cached_pipeline_without_source_revision_bump() -> Result<()> {
        let store = Operator::new(opendal::services::Memory::default())?.finish();
        let control = Client::new(
            reqwest::Client::new(),
            vec!["http://127.0.0.1:1".into()],
            "test-token-123456".into(),
        );
        let (ingest, _batcher) = Ingest::channel(control, store);
        let config = PipelineView {
            revision: 1,
            pipeline: serde_json::from_value(serde_json::json!({
                "shards": 1,
                "parallelism": 1,
                "raw": {"type": "stream", "stream": "dest", "input": "events"}
            }))?,
        };
        let schema_v1 =
            serde_json::to_value(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "v",
                arrow_schema::DataType::Int64,
                false,
            )]))?;
        let schema_v2 =
            serde_json::to_value(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "v",
                arrow_schema::DataType::Utf8,
                false,
            )]))?;

        let first = ingest.update_pipeline("src", config.clone(), Some(&schema_v1))?;
        assert_eq!(
            first.routed_schema.as_ref().unwrap().field(0).data_type(),
            &arrow_schema::DataType::Int64
        );
        let second = ingest.update_pipeline("src", config, Some(&schema_v2))?;
        assert_eq!(
            second.routed_schema.as_ref().unwrap().field(0).data_type(),
            &arrow_schema::DataType::Utf8
        );
        // Bursts of new streams must not evict every recently refreshed schema.
        {
            let mut cache = ingest.cache.write().unwrap();
            let earlier = cache.pipelines["src"].0 - Duration::from_millis(10);
            for i in 1..MAX_CACHED_PIPELINES {
                cache
                    .pipelines
                    .insert(i.to_string(), (earlier, first.clone()));
            }
        }
        ingest.update_pipeline("another", second.config.clone(), Some(&schema_v2))?;
        let cached = ingest
            .cached_pipeline("src")
            .context("lost the refreshed route")?;
        assert_eq!(cached.routed_schema, second.routed_schema);
        Ok(())
    }
}
