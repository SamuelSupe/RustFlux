use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use control_plane::{
    COMPUTE_LEASE_MS, CheckpointUpdate, Client, Command, Compute, Data, DeliveryPhase,
    DeliveryReport, FailureReport, Lane, Problem, Reply, Sink, StateLimit, Task, Work,
    checkpoint_key, compute_id, outbox_key, send_with_internal_token, window_id,
};
use datafusion::{arrow::record_batch::RecordBatch, execution::runtime_env::RuntimeEnv};
use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;
use tokio::sync::watch;
use uuid::Uuid;
use wal_format::NDJSON;

use crate::{checkpoint, compute, payload, storage};

#[derive(Clone)]
pub struct Worker {
    pub control: Client,
    pub store: Operator,
    pub http: reqwest::Client,
    pub sink_http: reqwest::Client,
    pub runtime: Arc<RuntimeEnv>,
    pub ingest_url: Option<String>,
    pub internal_token: String,
    pub internal_token_previous: Option<String>,
}

impl Worker {
    pub async fn run(&self, lane: Lane, mut stop: watch::Receiver<bool>) {
        let mut token = Uuid::now_v7().to_string();
        // Per-slot jitter prevents synchronized polling waves across worker pools.
        let jitter_ms = u64::from(Uuid::now_v7().as_bytes()[15] % 50);
        let mut idle_ms = 75u64;
        while !*stop.borrow() {
            match self
                .control
                .write(Command::Claim {
                    lane,
                    token: token.clone(),
                    now: 0,
                    renewable: true,
                    batch: true,
                })
                .await
            {
                Ok(Reply::Work(work)) => {
                    if let Some(work) = *work {
                        idle_ms = 75;
                        self.attempt(work).await;
                        token = Uuid::now_v7().to_string();
                        continue;
                    }
                }
                Ok(_) => tracing::warn!(?lane, "unexpected work claim response"),
                Err(error) => tracing::debug!(%error, ?lane, "could not claim work"),
            }
            let sleep = Duration::from_millis(idle_ms + jitter_ms);
            idle_ms = (idle_ms * 2).min(300);
            tokio::select! {
                _ = stop.changed() => {}
                _ = tokio::time::sleep(sleep) => {}
            }
        }
    }

    async fn attempt(&self, mut work: Work) {
        let id = control_plane::WorkId::from(&work);
        let completion = async {
            let command = self.execute_lease(&mut work).await;
            let mut last_error = None;
            for delay_ms in [0u64, 100, 250, 500, 1000] {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                match self.control.write(command.clone()).await {
                    Ok(reply) => return Ok(reply),
                    Err(error) => {
                        tracing::debug!(
                            %error,
                            stream = %id.stream,
                            shard = id.shard,
                            lane = ?id.lane,
                            "retrying worker completion acknowledgement"
                        );
                        last_error = Some(error);
                    }
                }
            }
            Err(last_error.expect("completion retry recorded an error"))
        };
        let result = tokio::select! {
            biased;
            result = completion => result,
            () = self.renew_until_expired(&id) => {
                tracing::debug!(stream = %id.stream, shard = id.shard, lane = ?id.lane, "worker lease lost");
                return;
            }
        };
        match result {
            Ok(Reply::Unit(Ok(()))) => {}
            Ok(reply) => tracing::debug!(?reply, "worker lease no longer current"),
            Err(error) => tracing::warn!(%error, "could not commit worker progress"),
        }
    }

    async fn execute_lease(&self, work: &mut Work) -> Command {
        let following = std::mem::take(&mut work.following);
        let id = control_plane::WorkId::from(&*work);
        if !following.is_empty() {
            if matches!(&work.task, Task::Compute { window: true, .. }) {
                return self
                    .execute_window_staging_batch(work, id, &following)
                    .await;
            }
            if matches!(&work.task, Task::Incremental { .. }) {
                return self.execute_incremental_batch(work, id, &following).await;
            }
        }
        let mut cached = std::collections::VecDeque::new();
        let mut session = None;
        let started = tokio::time::Instant::now();
        for delivered in 0..=following.len() {
            let result = tokio::time::timeout(Duration::from_secs(30), async {
                if !following.is_empty() && cached.is_empty() {
                    let first = match &work.task {
                        Task::Raw { data, .. } | Task::Compute { data, .. } => data,
                        _ => unreachable!("batched delivery requires batch inputs"),
                    };
                    cached =
                        storage::adjacent_frames(&self.store, first, &following[delivered..]).await;
                }
                self.execute(work, cached.pop_front(), &mut session).await
            })
            .await
            .context("delivery timed out")
            .and_then(|result| result);
            let failure = result
                .as_ref()
                .err()
                .map(|error| failure_report(work, error));
            if following.is_empty() {
                return Command::Complete {
                    work: id,
                    now: 0,
                    success: result.is_ok(),
                    state_limit: result
                        .as_ref()
                        .err()
                        .and_then(|e| e.downcast_ref::<StateLimit>())
                        .cloned(),
                    checkpoint: result.ok().flatten(),
                    failure,
                };
            }
            if failure.is_some()
                || delivered == following.len()
                || started.elapsed() >= Duration::from_secs(1)
            {
                return Command::CompletePrefix {
                    work: id,
                    now: 0,
                    delivered: delivered + usize::from(result.is_ok()),
                    failure,
                    checkpoint: None,
                    state_limit: None,
                    staged_object: None,
                    staged_offsets: Vec::new(),
                };
            }
            match &mut work.task {
                Task::Raw { data, .. } | Task::Compute { data, .. } => {
                    *data = following[delivered].clone()
                }
                _ => unreachable!("batched delivery requires batch inputs"),
            }
        }
        unreachable!("every lease contains an input")
    }

    async fn execute_window_staging_batch(
        &self,
        work: &Work,
        id: control_plane::WorkId,
        following: &[Data],
    ) -> Command {
        let Task::Compute {
            data: first,
            window: true,
            ..
        } = &work.task
        else {
            unreachable!("window staging batch requires windowed compute task");
        };
        let all: Vec<Data> = std::iter::once(first.clone())
            .chain(following.iter().cloned())
            .collect();
        let batch_result: Result<(String, Vec<u64>)> =
            tokio::time::timeout(Duration::from_secs(30), async {
                let frames = self.fetch_frames(&all).await?;
                let pairs: Vec<(wal_format::Frame, Bytes)> =
                    all.iter().map(|d| d.frame.clone()).zip(frames).collect();
                let (combined, offsets) = tokio::task::spawn_blocking(move || {
                    let total_len: usize = pairs.iter().map(|(_, encoded)| encoded.len()).sum();
                    let mut combined = Vec::with_capacity(total_len);
                    let mut offsets = Vec::with_capacity(pairs.len());
                    for (frame, encoded) in pairs {
                        wal_format::decode(&frame, &encoded)?;
                        offsets.push(combined.len() as u64);
                        combined.extend_from_slice(&encoded);
                    }
                    Ok::<_, anyhow::Error>((combined, offsets))
                })
                .await??;
                let object = checkpoint_key(&first.receipt.batch_id);
                self.stage_frames(&object, combined.into()).await?;
                Ok((object, offsets))
            })
            .await
            .context("window staging batch timed out")
            .and_then(|result| result);

        match batch_result {
            Ok((staged_object, staged_offsets)) => Command::CompletePrefix {
                work: id,
                delivered: all.len(),
                failure: None,
                now: 0,
                checkpoint: None,
                state_limit: None,
                staged_object: Some(staged_object),
                staged_offsets,
            },
            Err(_) => {
                // Fall back to executing the first batch alone so failure diagnostics pinpoint it.
                let mut session = None;
                let result = tokio::time::timeout(
                    Duration::from_secs(30),
                    self.execute(work, None, &mut session),
                )
                .await
                .context("window staging timed out")
                .and_then(|result| result);
                let failure = result
                    .as_ref()
                    .err()
                    .map(|error| failure_report(work, error));
                Command::CompletePrefix {
                    work: id,
                    delivered: usize::from(result.is_ok()),
                    failure,
                    now: 0,
                    checkpoint: None,
                    state_limit: None,
                    staged_object: None,
                    staged_offsets: Vec::new(),
                }
            }
        }
    }

    async fn execute_incremental_batch(
        &self,
        work: &Work,
        id: control_plane::WorkId,
        following: &[Data],
    ) -> Command {
        let Task::Incremental {
            data: first,
            config,
            object,
            previous,
            max_state_bytes,
        } = &work.task
        else {
            unreachable!("incremental batch requires incremental task");
        };
        let all: Vec<Data> = std::iter::once(first.clone())
            .chain(following.iter().cloned())
            .collect();
        let batch_result: Result<CheckpointUpdate> =
            tokio::time::timeout(Duration::from_secs(30), async {
                let prior = match previous {
                    Some(state) => Some(checkpoint::read(&self.store, state).await?),
                    None => None,
                };
                let frames = self.fetch_frames(&all).await?;
                let mut batch_inputs = Vec::with_capacity(all.len());
                for (data, frame) in all.iter().zip(frames) {
                    batch_inputs.push(
                        self.inputs(config, std::slice::from_ref(data), Some(frame))
                            .await?,
                    );
                }
                let state = compute::aggregate_batch(
                    self.runtime.clone(),
                    config,
                    batch_inputs,
                    prior,
                    *max_state_bytes,
                )
                .await
                .map_err(query_failure)?;
                let next = checkpoint::write(&self.store, object.clone(), state).await?;
                Ok(CheckpointUpdate {
                    previous: previous.as_ref().map(|state| state.object.clone()),
                    next,
                })
            })
            .await
            .context("incremental batch timed out")
            .and_then(|result| result);

        match batch_result {
            Ok(update) => Command::CompletePrefix {
                work: id,
                delivered: all.len(),
                failure: None,
                now: 0,
                checkpoint: Some(update),
                state_limit: None,
                staged_object: None,
                staged_offsets: Vec::new(),
            },
            Err(_) => {
                // Fall back to executing the first batch alone so BlockedCompute / ComputeFailure
                // pinpoints the exact failing batch sequence.
                let mut session = None;
                let result = tokio::time::timeout(
                    Duration::from_secs(30),
                    self.execute(work, None, &mut session),
                )
                .await
                .context("incremental execution timed out")
                .and_then(|result| result);
                let failure = result
                    .as_ref()
                    .err()
                    .map(|error| failure_report(work, error));
                let state_limit = result
                    .as_ref()
                    .err()
                    .and_then(|e| e.downcast_ref::<StateLimit>())
                    .cloned();
                let checkpoint = result.ok().flatten();
                Command::CompletePrefix {
                    work: id,
                    delivered: usize::from(failure.is_none()),
                    failure,
                    now: 0,
                    checkpoint,
                    state_limit,
                    staged_object: None,
                    staged_offsets: Vec::new(),
                }
            }
        }
    }

    async fn stage_frames(&self, object: &str, encoded: Bytes) -> Result<()> {
        if !storage::put_if_absent(
            &self.store,
            object,
            encoded.clone(),
            "application/octet-stream",
        )
        .await?
        {
            // After a lost acknowledgement the previous lease can have staged a different suffix.
            let existing = tokio::time::timeout(
                Duration::from_secs(15),
                self.store.read_with(object).range(0..encoded.len() as u64),
            )
            .await??;
            anyhow::ensure!(
                existing.to_bytes() == encoded,
                "staged checkpoint prefix differs"
            );
        }
        Ok(())
    }

    async fn fetch_frames(&self, data: &[Data]) -> Result<Vec<Bytes>> {
        let mut results = Vec::with_capacity(data.len());
        let mut index = 0;
        while index < data.len() {
            let prefetched =
                storage::adjacent_frames(&self.store, &data[index], &data[index + 1..]).await;
            if !prefetched.is_empty() {
                index += prefetched.len();
                results.extend(prefetched);
            } else {
                results.push(storage::read_frame(&self.store, &data[index]).await?);
                index += 1;
            }
        }
        Ok(results)
    }

    async fn renew_until_expired(&self, work: &control_plane::WorkId) {
        use tokio::time::{Instant, sleep_until, timeout_at};
        let ttl = Duration::from_millis(COMPUTE_LEASE_MS);
        let mut valid_until = Instant::now() + ttl;
        let mut delay = ttl / 3;
        loop {
            sleep_until((Instant::now() + delay).min(valid_until)).await;
            let sent_at = Instant::now();
            if sent_at >= valid_until {
                return;
            }
            match timeout_at(
                valid_until,
                self.control.write(Command::Renew {
                    work: work.clone(),
                    now: 0,
                }),
            )
            .await
            {
                Ok(Ok(Reply::Unit(Ok(())))) => {
                    valid_until = sent_at + ttl;
                    delay = ttl / 3;
                }
                Ok(Ok(Reply::Unit(Err(Problem::Expired)))) => return,
                _ => {
                    let now = Instant::now();
                    if now >= valid_until {
                        return;
                    }
                    let remaining = valid_until.saturating_duration_since(now);
                    delay = (ttl / 12).min(remaining / 2).max(Duration::from_millis(50));
                }
            }
        }
    }

    async fn execute(
        &self,
        work: &Work,
        encoded: Option<Bytes>,
        session: &mut Option<datafusion::prelude::SessionContext>,
    ) -> Result<Option<CheckpointUpdate>> {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-stream-id", work.stream.parse()?);
        headers.insert("x-virtual-shard", work.shard.to_string().parse()?);

        match &work.task {
            Task::Raw { data, sink } => {
                let encoded = match encoded {
                    Some(bytes) => bytes,
                    None => storage::read_frame(&self.store, data).await?,
                };
                let frame = data.frame.clone();
                let body =
                    tokio::task::spawn_blocking(move || wal_format::decode(&frame, &encoded))
                        .await??;
                batch_headers(data, &mut headers)?;
                let id = format!("raw-{}", data.receipt.batch_id);
                self.deliver(work, sink, &id, &data.content_type, body.into(), headers)
                    .await
                    .context(Sending)?;
            }
            Task::Compute {
                data, window: true, ..
            } => {
                let encoded = match encoded {
                    Some(bytes) => bytes,
                    None => storage::read_frame(&self.store, data).await?,
                };
                let encoded = tokio::task::spawn_blocking({
                    let frame = data.frame.clone();
                    move || {
                        wal_format::decode(&frame, &encoded)?;
                        Ok::<_, anyhow::Error>(encoded)
                    }
                })
                .await??;
                self.stage_frames(&checkpoint_key(&data.receipt.batch_id), encoded)
                    .await?;
            }
            Task::Incremental {
                data,
                config,
                object,
                previous,
                max_state_bytes,
            } => {
                let prior = match previous {
                    Some(state) => Some(checkpoint::read(&self.store, state).await?),
                    None => None,
                };
                let inputs = self
                    .inputs(config, std::slice::from_ref(data), encoded)
                    .await?;
                let state = compute::aggregate(
                    self.runtime.clone(),
                    config,
                    inputs,
                    prior,
                    *max_state_bytes,
                )
                .await
                .map_err(query_failure)?;
                let next = checkpoint::write(&self.store, object.clone(), state).await?;
                return Ok(Some(CheckpointUpdate {
                    previous: previous.as_ref().map(|state| state.object.clone()),
                    next,
                }));
            }
            Task::Compute {
                data,
                config,
                window: false,
                delivery_sink,
            } => {
                let id = compute_id(&data.receipt.batch_id);
                let body = self
                    .output(work, &config.sink, &id, async {
                        let inputs = self
                            .inputs(config, std::slice::from_ref(data), encoded)
                            .await?;
                        compute::run_batch(self.runtime.clone(), inputs, config, session)
                            .await
                            .map_err(query_failure)
                    })
                    .await?;
                batch_headers(data, &mut headers)?;
                let sink = delivery_sink.as_ref().unwrap_or(&config.sink);
                self.deliver(work, sink, &id, NDJSON, body, headers)
                    .await
                    .context(Sending)?;
            }
            Task::Window { key, window } => {
                let id = window_id(&work.stream, work.shard, key);
                let body = self
                    .output(work, &window.compute.sink, &id, async {
                        let config = &window.compute;
                        if config.incremental.is_some() {
                            let state = window
                                .aggregate
                                .as_ref()
                                .context("window aggregate is missing")?;
                            let (schema, batches) = checkpoint::read(&self.store, state).await?;
                            return compute::run(
                                self.runtime.clone(),
                                compute::Inputs::single(schema, batches),
                                &[],
                                &config.sql,
                            )
                            .await
                            .map_err(query_failure);
                        }
                        let inputs = self.inputs(config, &window.batches, None).await?;
                        compute::run(self.runtime.clone(), inputs, &config.stages, &config.sql)
                            .await
                            .map_err(query_failure)
                    })
                    .await?;
                headers.insert("x-window-start-ms", window.start_ms.to_string().parse()?);
                headers.insert("x-window-end-ms", window.end_ms.to_string().parse()?);
                let sink = window
                    .delivery_sink
                    .as_ref()
                    .unwrap_or(&window.compute.sink);
                self.deliver(work, sink, &id, NDJSON, body, headers)
                    .await
                    .context(Sending)?;
            }
        }
        Ok(None)
    }

    async fn inputs(
        &self,
        config: &Compute,
        data: &[Data],
        mut encoded: Option<Bytes>,
    ) -> Result<compute::Inputs> {
        let mut inputs = compute::Inputs::new(config)?;
        let prefetched: Vec<Option<Bytes>> = if data.len() > 1 && encoded.is_none() {
            self.fetch_frames(data)
                .await?
                .into_iter()
                .map(Some)
                .collect()
        } else {
            data.iter().map(|_| encoded.take()).collect()
        };
        let decoded = stream::iter(data.iter().cloned().zip(prefetched))
            .map(|(data, encoded)| {
                let schema = inputs.schema(data.source.as_deref());
                async move {
                    let batches = self.load(&data, schema?, encoded).await?;
                    Ok::<_, anyhow::Error>((data.source, batches))
                }
            })
            .buffered(8)
            .try_collect::<Vec<_>>()
            .await?;
        for (source, batches) in decoded {
            inputs.extend(source.as_deref(), batches)?;
        }
        Ok(inputs)
    }

    async fn output(
        &self,
        work: &Work,
        sink: &Sink,
        id: &str,
        compute: impl Future<Output = Result<Vec<u8>>>,
    ) -> Result<Bytes> {
        if let Sink::Object { prefix } = sink {
            return match compute.await {
                Ok(body) => Ok(body.into()),
                Err(error) if error.is::<QueryExecution>() => {
                    // An earlier attempt may have written its result before losing the lease.
                    match tokio::time::timeout(
                        Duration::from_secs(15),
                        self.store.read(&sink_key(work, prefix, id)),
                    )
                    .await
                    .context("object sink recovery read timed out")?
                    {
                        Ok(body) => Ok(body.to_bytes()),
                        Err(read) if read.kind() == opendal::ErrorKind::NotFound => Err(error),
                        Err(read) => Err(read.into()),
                    }
                }
                Err(error) => Err(error),
            };
        }
        // Persist the winning result before delivery so retries send identical bytes.
        let key = outbox_key(id);
        if !work.fresh {
            match tokio::time::timeout(Duration::from_secs(15), self.store.read(&key))
                .await
                .context("outbox read timed out")?
            {
                Ok(body) => return Ok(body.to_bytes()),
                Err(error) if error.kind() == opendal::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        let body = Bytes::from(compute.await?);
        if storage::put_if_absent(&self.store, &key, body.clone(), NDJSON).await? {
            return Ok(body);
        }
        Ok(
            tokio::time::timeout(Duration::from_secs(15), self.store.read(&key))
                .await
                .context("outbox conflict read timed out")??
                .to_bytes(),
        )
    }

    async fn load(
        &self,
        data: &Data,
        schema: arrow_schema::SchemaRef,
        encoded: Option<Bytes>,
    ) -> Result<Vec<RecordBatch>> {
        let encoded = match encoded {
            Some(bytes) => bytes,
            None => storage::read_frame(&self.store, data).await?,
        };
        let frame = data.frame.clone();
        let kind = data.content_type.clone();
        tokio::task::spawn_blocking(move || {
            let body = wal_format::decode(&frame, &encoded)?;
            payload::batches(&body, &kind, Some(schema))
        })
        .await?
    }

    async fn deliver(
        &self,
        work: &Work,
        sink: &Sink,
        id: &str,
        kind: &str,
        body: Bytes,
        mut headers: reqwest::header::HeaderMap,
    ) -> Result<()> {
        match sink {
            Sink::Stream { stream, input } => {
                let base = self
                    .ingest_url
                    .as_deref()
                    .context("RUSTFLUX_INGEST_URL is required for a stream route")?;
                let Task::Raw { data, .. } = &work.task else {
                    return Err(anyhow!("a stream route requires raw data"));
                };
                let partition = data
                    .partition
                    .as_deref()
                    .context("a stream route requires a partition key")?;
                headers.insert("x-input-source", input.parse()?);
                let request = self
                    .http
                    .post(format!("{base}/_ingest/{stream}"))
                    .headers(headers)
                    .header("content-type", kind)
                    .header("x-partition-key", partition)
                    .header("x-idempotency-key", id)
                    .timeout(Duration::from_secs(25))
                    .body(body);
                let mut response = send_with_internal_token(
                    request,
                    &self.internal_token,
                    self.internal_token_previous.as_deref(),
                )
                .await
                .map_err(reqwest::Error::without_url)?;
                if response.status() != reqwest::StatusCode::ACCEPTED {
                    return Err(SinkHttpStatus(response.status()).into());
                }
                // Drain a small response body so HTTP/1.1 keep-alive connections can be reused.
                let _ = tokio::time::timeout(Duration::from_millis(50), response.chunk()).await;
                Ok(())
            }
            Sink::Object { prefix } => {
                let key = sink_key(work, prefix, id);
                storage::put_once(&self.store, &key, body, kind).await
            }
            Sink::Http { url } => {
                deliver_http(
                    self.sink_http.post(url).headers(headers),
                    id,
                    kind,
                    body,
                    None,
                )
                .await
            }
            Sink::Inbox { name } => {
                let base = self
                    .ingest_url
                    .as_deref()
                    .context("RUSTFLUX_INGEST_URL is required for an inbox sink")?;
                let request = self
                    .http
                    .post(format!("{base}/_inbox/{name}"))
                    .headers(headers);
                deliver_http(
                    request,
                    id,
                    kind,
                    body,
                    Some((
                        &self.internal_token,
                        self.internal_token_previous.as_deref(),
                    )),
                )
                .await
            }
        }
    }
}

fn failure_report(work: &Work, error: &anyhow::Error) -> FailureReport {
    let status = error.downcast_ref::<SinkHttpStatus>();
    let sending = error.is::<Sending>();
    let delivery = if sending || work.lane == Lane::Raw {
        Some(DeliveryReport {
            phase: if sending {
                DeliveryPhase::Sending
            } else {
                DeliveryPhase::Preparing
            },
            http_status: status.map(|error| error.0.as_u16()),
        })
    } else {
        None
    };
    let reason = if let Some(error) = error.downcast_ref::<opendal::Error>() {
        format!("object storage returned {}", error.kind())
    } else {
        error.root_cause().to_string().chars().take(512).collect()
    };
    tracing::warn!(%reason, stream = %work.stream, shard = work.shard, lane = ?work.lane, "worker attempt failed");
    FailureReport {
        reason,
        requires_action: !error.is::<StateLimit>() && error.is::<QueryExecution>(),
        delivery,
    }
}

async fn deliver_http(
    request: reqwest::RequestBuilder,
    id: &str,
    kind: &str,
    body: Bytes,
    credentials: Option<(&str, Option<&str>)>,
) -> Result<()> {
    let request = request
        .header("content-type", kind)
        .header("idempotency-key", id)
        .timeout(Duration::from_secs(15))
        .body(body);
    let mut response = match credentials {
        Some((token, previous)) => send_with_internal_token(request, token, previous).await,
        None => request.send().await,
    }
    .map_err(reqwest::Error::without_url)?;
    if !response.status().is_success() {
        return Err(SinkHttpStatus(response.status()).into());
    }
    let _ = tokio::time::timeout(Duration::from_millis(50), response.chunk()).await;
    Ok(())
}

fn sink_key(work: &Work, prefix: &str, id: &str) -> String {
    format!("sink/{prefix}/{}/{}/{id}", work.stream, work.shard)
}

#[derive(Debug)]
struct Sending;

impl std::fmt::Display for Sending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("sending to sink")
    }
}

#[derive(Debug)]
struct SinkHttpStatus(reqwest::StatusCode);

impl std::fmt::Display for SinkHttpStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sink returned HTTP {}", self.0)
    }
}

impl std::error::Error for SinkHttpStatus {}

#[derive(Debug)]
struct QueryExecution;

impl std::fmt::Display for QueryExecution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("compute query failed")
    }
}

fn query_failure(error: anyhow::Error) -> anyhow::Error {
    use datafusion::error::DataFusionError;
    if error
        .downcast_ref::<DataFusionError>()
        .is_some_and(|error| matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)))
    {
        return error;
    }
    error.context(QueryExecution)
}

fn batch_headers(data: &Data, headers: &mut reqwest::header::HeaderMap) -> Result<()> {
    if let Some(time) = data.event_time_ms {
        headers.insert("x-event-time-ms", time.to_string().parse()?);
    }
    headers.insert("x-batch-id", data.receipt.batch_id.parse()?);
    headers.insert("x-seq-start", data.receipt.seq_start.to_string().parse()?);
    headers.insert("x-seq-end", data.receipt.seq_end.to_string().parse()?);
    if let Some(version) = &data.schema_version {
        headers.insert("x-schema-version", version.parse()?);
    }
    if let Some(source) = &data.source {
        headers.insert("x-input-source", source.parse()?);
    }
    Ok(())
}

pub async fn warm_heartbeat(control: Client, slots: u16, mut stop: watch::Receiver<bool>) {
    let worker = Uuid::now_v7().to_string();
    while !*stop.borrow() {
        let result = control
            .write(Command::Warm {
                worker: worker.clone(),
                slots,
                now: 0,
            })
            .await;
        if !matches!(result, Ok(Reply::Unit(Ok(())))) {
            tracing::debug!(?result, "warm worker registration unavailable");
        }
        tokio::select! {
            _ = stop.changed() => {}
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
        }
    }
    let _ = control
        .write(Command::Warm {
            worker,
            slots: 0,
            now: 0,
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::State, routing::post};
    use control_plane::{Receipt, Request, ResponseBody};
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    #[tokio::test]
    async fn worker_renews_lease_while_delivery_acknowledgement_is_pending() -> Result<()> {
        let renewed = Arc::new(Notify::new());
        let acknowledged = Arc::new(AtomicBool::new(false));
        let app = Router::new()
            .route(
                "/sink",
                post(|| async {
                    tokio::time::sleep(Duration::from_millis(1250)).await;
                }),
            )
            .route(
                "/_control",
                post(
                    |State((renewed, ack)): State<(Arc<Notify>, Arc<AtomicBool>)>,
                     Json(request): Json<Request>| async move {
                        let result = match request {
                            Request::Write(Command::Renew { .. }) => {
                                renewed.notify_one();
                                Ok(())
                            }
                            Request::Write(Command::Complete { success: true, .. }) => {
                                tokio::time::timeout(
                                    Duration::from_millis(1750),
                                    renewed.notified(),
                                )
                                .await
                                .map_err(|_| Problem::Expired)
                                .map(|()| {
                                    ack.store(true, Ordering::Release);
                                })
                            }
                            _ => Err(Problem::Invalid),
                        };
                        Json(ResponseBody::Write(Reply::Unit(result)))
                    },
                ),
            )
            .with_state((renewed, acknowledged.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let store = Operator::new(opendal::services::Memory::default())?.finish();
        let payload = b"{\"value\":1}\n";
        let encoded = zstd::stream::encode_all(payload.as_slice(), 1)?;
        let frame = wal_format::Frame {
            offset: 0,
            length: encoded.len() as u64,
            original_len: payload.len() as u64,
            sha256: Sha256::digest(payload).into(),
        };
        store.write("test-input", encoded).await?;
        let http = reqwest::Client::new();
        let worker = Worker {
            control: Client::new(http.clone(), vec![url.clone()], "test-only".into()),
            store,
            sink_http: http.clone(),
            http,
            runtime: Arc::new(RuntimeEnv::default()),
            ingest_url: None,
            internal_token: "test-only".into(),
            internal_token_previous: None,
        };
        let work = Work {
            stream: "source".into(),
            shard: 0,
            lane: Lane::Raw,
            lease_id: 1,
            task: Task::Raw {
                data: Data {
                    object: "test-input".into(),
                    content_type: NDJSON.into(),
                    frame,
                    schema_version: None,
                    event_time_ms: None,
                    source: None,
                    partition: None,
                    receipt: Receipt {
                        stream_id: "source".into(),
                        batch_id: "batch".into(),
                        seq_start: 1,
                        seq_end: 1,
                        record_count: 1,
                    },
                },
                sink: Sink::Http {
                    url: format!("{url}/sink"),
                },
            },
            following: Vec::new(),
            fresh: true,
        };
        let result = tokio::time::timeout(Duration::from_secs(6), worker.attempt(work)).await;
        server.abort();
        result?;
        assert!(
            acknowledged.load(Ordering::Acquire),
            "control requires a renewal before it can acknowledge delivery"
        );
        Ok(())
    }

    #[tokio::test]
    async fn worker_retries_transient_completion_acknowledgement_error() -> Result<()> {
        use std::sync::atomic::AtomicUsize;

        let attempts = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/sink", post(|| async { axum::http::StatusCode::OK }))
            .route(
                "/_control",
                post(
                    |State(attempts): State<Arc<AtomicUsize>>, Json(request): Json<Request>| async move {
                        if matches!(request, Request::Write(Command::Complete { success: true, .. }))
                        {
                            let n = attempts.fetch_add(1, Ordering::AcqRel);
                            if n == 0 {
                                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                            }
                            return Json(ResponseBody::Write(Reply::Unit(Ok(())))).into_response();
                        }
                        Json(ResponseBody::Write(Reply::Unit(Ok(())))).into_response()
                    },
                ),
            )
            .with_state(attempts.clone());
        use axum::response::IntoResponse;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let store = Operator::new(opendal::services::Memory::default())?.finish();
        let payload = b"{\"value\":1}\n";
        let encoded = zstd::stream::encode_all(payload.as_slice(), 1)?;
        let frame = wal_format::Frame {
            offset: 0,
            length: encoded.len() as u64,
            original_len: payload.len() as u64,
            sha256: Sha256::digest(payload).into(),
        };
        store.write("test-retry", encoded).await?;
        let http = reqwest::Client::new();
        let worker = Worker {
            control: Client::new(http.clone(), vec![url.clone()], "test-only".into()),
            store,
            sink_http: http.clone(),
            http,
            runtime: Arc::new(RuntimeEnv::default()),
            ingest_url: None,
            internal_token: "test-only".into(),
            internal_token_previous: None,
        };
        let work = Work {
            stream: "source".into(),
            shard: 0,
            lane: Lane::Raw,
            lease_id: 1,
            task: Task::Raw {
                data: Data {
                    object: "test-retry".into(),
                    content_type: NDJSON.into(),
                    frame,
                    schema_version: None,
                    event_time_ms: None,
                    source: None,
                    partition: None,
                    receipt: Receipt {
                        stream_id: "source".into(),
                        batch_id: "batch".into(),
                        seq_start: 1,
                        seq_end: 1,
                        record_count: 1,
                    },
                },
                sink: Sink::Http {
                    url: format!("{url}/sink"),
                },
            },
            following: Vec::new(),
            fresh: true,
        };
        worker.attempt(work).await;
        server.abort();
        assert_eq!(attempts.load(Ordering::Acquire), 2);
        Ok(())
    }
}
