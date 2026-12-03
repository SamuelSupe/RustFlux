use std::sync::atomic::AtomicU8;

use control_plane::{
    Command as ControlCommand, JobPhase, Manifest, Problem, Reply, RestoreSource, WakeSource,
};
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::*;

struct Engine {
    s3: S3,
    disks: tempfile::TempDir,
    nodes: [SocketAddr; 4],
    ingress: String,
    members: String,
    http: Client,
    pools: AtomicU8,
}

impl Engine {
    fn new() -> Result<Arc<Self>> {
        let ports = (0..4)
            .map(|_| ReservePort::bind("127.0.0.1:0"))
            .collect::<std::io::Result<Vec<_>>>()?;
        let nodes = [
            ports[0].local_addr()?,
            ports[1].local_addr()?,
            ports[2].local_addr()?,
            ports[3].local_addr()?,
        ];
        Ok(Arc::new(Self {
            s3: S3::from_env()?,
            disks: tempfile::tempdir()?,
            nodes,
            ingress: format!("http://{}", nodes[1]),
            members: format!("1=http://{}", nodes[0]),
            http: Client::builder().timeout(Duration::from_secs(5)).build()?,
            pools: AtomicU8::new(0),
        }))
    }

    fn start(&self, role: &str, port: usize, disk: Option<&str>, restore: bool) -> Result<Process> {
        let disk = disk.map(|name| self.disks.path().join(name));
        let mut command = Process::command(
            role,
            self.nodes[port],
            &self.s3,
            &self.members,
            disk.as_deref().map(|path| (1, path)),
        );
        command
            .env("RUSTFLUX_WORKER_SLOTS", "1")
            .env("RUSTFLUX_INGEST_URL", &self.ingress)
            .env("RUSTFLUX_RESTORE_MODE", if restore { "1" } else { "0" });
        Ok(Process(command.spawn()?))
    }

    fn scaler(self: &Arc<Self>) -> tokio::task::JoinHandle<Result<()>> {
        let engine = self.clone();
        tokio::spawn(async move {
            let mut running = [None, None];
            loop {
                if let Ok((_, metrics)) = leader(&engine.http, &engine.nodes[..1]).await {
                    for (index, lane) in ["raw", "compute"].iter().enumerate() {
                        let prefix = format!("rustflux_worker_demand{{lane=\"{lane}\"}} ");
                        if let Some(demand) =
                            metrics.lines().find_map(|line| line.strip_prefix(&prefix))
                        {
                            if demand.parse::<u64>()? == 0 {
                                drop(running[index].take());
                            } else if running[index].is_none() {
                                running[index] =
                                    Some(engine.start(lane, index + 2, None, false)?);
                            }
                        }
                    }
                    engine.pools.store(
                        running.iter().map(|item| u8::from(item.is_some())).sum(),
                        Ordering::Release,
                    );
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
    }

    async fn configure(&self, name: &str, pipeline: &Value) -> Result<()> {
        eventually("configure job", || async {
            self.http
                .put(format!("{}/v1/pipelines/{name}", self.ingress))
                .bearer_auth(ADMIN)
                .json(pipeline)
                .send()
                .await?
                .error_for_status()?;
            Ok(Some(()))
        })
        .await
    }

    async fn state(&self, name: &str) -> Result<Status> {
        status(&self.http, &self.ingress, name).await
    }

    fn event(&self, name: &str, key: &str, at: u64, body: String) -> reqwest::RequestBuilder {
        self.http
            .post(format!("{}/v1/streams/{name}/ingest", self.ingress))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .header("x-idempotency-key", key)
            .header("x-event-time-ms", at)
            .body(body)
    }

    fn watermark(&self, name: &str, at: u64) -> reqwest::RequestBuilder {
        self.http
            .post(format!("{}/v1/streams/{name}/watermark", self.ingress))
            .bearer_auth(ADMIN)
            .json(&json!({"event_time_ms":at}))
    }

    async fn suspended(&self, name: &str, high: u64, windows: usize) -> Result<Status> {
        eventually(
            "job is suspended with a published manifest and zero worker processes",
            || async {
                let state = self.state(name).await?;
                let final_cut = match state.job.as_ref().map(|job| &job.phase) {
                    Some(JobPhase::Suspended { checkpoint_epoch }) => {
                        state.checkpoint.as_ref().is_some_and(|manifest| {
                            manifest.epoch == *checkpoint_epoch
                                && manifest.raw_cursor == Some(high)
                                && manifest.compute_cursor == high
                        })
                    }
                    _ => false,
                };
                Ok((final_cut
                    && state.high_watermark == high
                    && state.raw_cursor == high
                    && state.compute_cursor == high
                    && state.wal_backlog_bytes == 0
                    && state.open_windows == windows
                    && state.raw_target_slots == 0
                    && state.compute_target_slots == 0
                    && self.pools.load(Ordering::Acquire) == 0)
                    .then_some(state))
            },
        )
        .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn zero_worker_job_wakes_on_input_and_wall_window_after_s3_only_restore() -> Result<()> {
    let engine = Engine::new()?;
    let store = engine.s3.operator()?;
    let control = engine.start("control", 0, Some("original.redb"), false)?;
    let ingest = engine.start("ingest", 1, None, false)?;
    let scaler = engine.scaler();
    let h2 = Client::builder()
        .http2_prior_knowledge()
        .timeout(Duration::from_secs(5))
        .build()?;
    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))?;
    let window_ms = 18_000;
    engine.configure("sleep", &json!({
        "shards": 1, "parallelism": 1, "idle_suspend_ms": 550,
        "raw": {"type":"object","prefix":"sleep-raw"},
        "compute": {
            "schema":schema, "window_ms":window_ms, "sink":{"type":"object","prefix":"sleep-compute"},
            "incremental": {
                "partial_sql":"SELECT SUM(value) AS total FROM input",
                "merge_sql":"SELECT SUM(total) AS total FROM input"
            }, "sql":"SELECT total FROM input"
        }
    })).await?;
    let remaining = window_ms - control_plane::now_ms() % window_ms;
    if remaining < 12_000 {
        sleep(Duration::from_millis(remaining + 30)).await;
    }
    let send = |token: &'static str, value: i64| {
        deliver(
            &h2,
            &engine.ingress,
            "sleep",
            token,
            NDJSON,
            "identity",
            json!({"value": value}).to_string().into_bytes(),
        )
    };
    let first = send("first", 7).await?;
    let before = engine.suspended("sleep", 1, 1).await?;
    let next_window = before.next_fire_ts.context("missing saved window timer")?;
    let second = send("second", 11).await?;
    let after_write = engine.suspended("sleep", 2, 1).await?;
    assert_eq!(first.seq_end + 1, second.seq_end);
    assert_eq!(after_write.next_fire_ts, Some(next_window));
    let input_wake = after_write
        .job
        .as_ref()
        .unwrap()
        .last_wake
        .as_ref()
        .unwrap();
    assert_eq!(input_wake.source, WakeSource::Input);
    let checkpoint = after_write.checkpoint.unwrap();
    let manifest: Manifest =
        control_plane::Manifest::decode(&store.read(&checkpoint.object).await?.to_vec())?;
    assert_eq!(manifest.next_fire_ts, Some(next_window));
    assert!(
        manifest.shards[&0]
            .windows
            .values()
            .all(|window| window.aggregate.is_some())
    );
    assert!(manifest.epoch > input_wake.epoch);

    drop(ingest);
    drop(control);
    let _control = engine.start("control", 0, Some("fresh.redb"), true)?;
    let _ingest = engine.start("ingest", 1, None, true)?;
    let restore_url = format!("{}/v1/streams/sleep/restore", engine.ingress);
    let restored = eventually(
        "import the RustFS manifest into a fresh Raft database",
        || async {
            engine
                .http
                .post(&restore_url)
                .bearer_auth(ADMIN)
                .json(&json!({"epoch":checkpoint.epoch,"sha256":checkpoint.sha256}))
                .send()
                .await?
                .error_for_status()?;
            Ok(Some(engine.state("sleep").await?))
        },
    )
    .await?;
    assert_eq!(
        (
            restored.raw_cursor,
            restored.compute_cursor,
            restored.high_watermark
        ),
        (2, 2, 2)
    );
    assert_eq!(restored.state, "suspended");
    assert_eq!(restored.next_fire_ts, Some(next_window));
    assert_eq!(send("second", 11).await?, second);
    assert_eq!(
        engine
            .suspended("sleep", 2, 1)
            .await?
            .job
            .unwrap()
            .last_wake
            .unwrap()
            .epoch,
        input_wake.epoch
    );

    let after_timer = engine.suspended("sleep", 2, 0).await?;
    let timer_wake = after_timer.job.unwrap().last_wake.unwrap();
    assert_eq!(timer_wake.source, WakeSource::Window);
    assert!(timer_wake.epoch > checkpoint.epoch && timer_wake.at >= next_window);
    assert_eq!(after_timer.next_fire_ts, None);
    let raw = objects(&store, "sink/sleep-raw/sleep/").await?;
    let computed = objects(&store, "sink/sleep-compute/sleep/").await?;
    assert_eq!(raw.len(), 2);
    assert_eq!(computed.len(), 1);
    let result: Value = serde_json::from_slice(&store.read(&computed[0]).await?.to_vec())?;
    assert_eq!(result, json!({"total":18}));
    scaler.abort();
    let _ = scaler.await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn event_watermark_joins_distinct_shards_and_http_inbox_deduplicates() -> Result<()> {
    let engine = Engine::new()?;
    let store = engine.s3.operator()?;
    let _control = engine.start("control", 0, Some("event.redb"), false)?;
    let ingress = engine.start("ingest", 1, None, false)?;
    let scaler = engine.scaler();
    let schema = serde_json::to_value(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))?;
    engine.configure("join", &json!({
        "shards": 8, "parallelism": 2, "idle_suspend_ms": 450,
        "raw": {"type":"object","prefix":"join-raw"},
        "compute": {
            "schema":schema, "inputs":{"labels":schema}, "window_ms":1000,
            "event_time":true,"global_window":true, "sink":{"type":"inbox","name":"joined"},
            "sql":"SELECT a.id, a.value + b.value AS total FROM input a JOIN labels b ON a.id = b.id"
        }
    })).await?;
    let send = |id: &str, key: &str, source: &str, timestamp: u64, value: i64| {
        engine
            .http
            .post(format!("{}/v1/streams/join/ingest", engine.ingress))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .header("x-input-source", source)
            .header("x-partition-key", key)
            .header("x-idempotency-key", id)
            .header("x-event-time-ms", timestamp)
            .body(json!({"id":7,"value":value}).to_string())
    };
    let shard = |key: &str| u64::from_le_bytes(Sha256::digest(key)[..8].try_into().unwrap()) % 8;
    let left = "left";
    let right = (0..32)
        .map(|i| format!("right-{i}"))
        .find(|key| shard(key) != shard(left))
        .unwrap();
    let first: Receipt = send("left", left, "input", 900, 7)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    send("right", &right, "labels", 100, 11)
        .send()
        .await?
        .error_for_status()?;
    let sleeping = engine.suspended("join", 2, 1).await?;
    assert_eq!(sleeping.next_fire_ts, None);
    assert!(objects(&store, "inbox/joined/").await?.is_empty());
    let partitions = objects(&store, "sink/join-raw/join/").await?;
    assert_eq!(partitions.len(), 2);
    for key in [left, right.as_str()] {
        assert!(
            partitions
                .iter()
                .any(|path| path.starts_with(&format!("sink/join-raw/join/{}/", shard(key))))
        );
    }
    let watermark = |time| {
        engine
            .http
            .post(format!("{}/v1/streams/join/watermark", engine.ingress))
            .bearer_auth(ADMIN)
            .json(&json!({"event_time_ms":time}))
    };
    assert_eq!(
        watermark(999).send().await?.status(),
        StatusCode::NO_CONTENT
    );
    assert!(objects(&store, "inbox/joined/").await?.is_empty());
    assert_eq!(
        watermark(1_000).send().await?.status(),
        StatusCode::NO_CONTENT
    );
    let joined = engine.suspended("join", 2, 0).await?;
    assert_eq!(joined.event_watermark_ms, Some(1_000));
    assert_eq!(
        joined.job.unwrap().last_wake.unwrap().source,
        WakeSource::Window
    );
    assert_eq!(watermark(999).send().await?.status(), StatusCode::CONFLICT);
    assert_eq!(
        send("too-late", left, "input", 999, 3)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        send("left", left, "input", 900, 7)
            .send()
            .await?
            .error_for_status()?
            .json::<Receipt>()
            .await?,
        first
    );
    assert_eq!(engine.state("join").await?.high_watermark, 2);

    let inbox = objects(&store, "inbox/joined/").await?;
    assert_eq!(inbox.len(), 1);
    let body = store.read(&inbox[0]).await?.to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&body)?,
        json!({"id":7,"total":18})
    );
    drop(ingress);
    let _ingress = engine.start("ingest", 1, None, false)?;
    let key = control_plane::window_id("join", 0, "00000000000000001000-1");
    let replay = || {
        engine
            .http
            .post(format!("{}/_inbox/joined", engine.ingress))
            .bearer_auth(INTERNAL)
            .header("content-type", NDJSON)
            .header("idempotency-key", &key)
    };
    eventually(
        "HTTP receiver reuses the durable acknowledgement after restart",
        || async {
            Ok(
                (replay().body(body.clone()).send().await?.status() == StatusCode::NO_CONTENT)
                    .then_some(()),
            )
        },
    )
    .await?;
    assert_eq!(
        replay().body("different").send().await?.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(objects(&store, "inbox/joined/").await?, inbox);
    assert_eq!(store.read(&inbox[0]).await?.to_bytes(), body);
    scaler.abort();
    let _ = scaler.await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn oversized_manifest_import_resumes_and_preserves_window_outputs() -> Result<()> {
    const WINDOWS: usize = 96;
    let engine = Engine::new()?;
    let store = engine.s3.operator()?;
    let control = engine.start("control", 0, Some("original.redb"), false)?;
    let ingress = engine.start("ingest", 1, None, false)?;
    let scaler = engine.scaler();
    let schema = serde_json::to_value(
        Schema::new(vec![Field::new("value", DataType::Int64, false)])
            .with_metadata([("description".to_owned(), "窗".repeat(65_536))].into()),
    )?;
    engine.configure("large", &json!({
        "shards": 1, "parallelism": 1, "idle_suspend_ms": 450,
        "raw": {"type":"object","prefix":"large-raw"},
        "compute": {"schema":schema, "event_time":true, "window_ms":1000,
            "sink":{"type":"object","prefix":"large-compute"}, "sql":"SELECT value FROM input"}
    })).await?;
    let event = |value: usize| {
        engine.event(
            "large",
            &format!("window-{value}"),
            value as u64 * 1000,
            json!({"value":value}).to_string(),
        )
    };
    let receipts = stream::iter(1..=WINDOWS)
        .map(|value| {
            let request = event(value);
            async move {
                Ok::<Receipt, anyhow::Error>(
                    request.send().await?.error_for_status()?.json().await?,
                )
            }
        })
        .buffered(12)
        .try_collect::<Vec<_>>()
        .await?;
    let original = engine.suspended("large", WINDOWS as u64, WINDOWS).await?;
    let cut = original.checkpoint.context("missing portable checkpoint")?;
    let bytes = store.read(&cut.object).await?.to_bytes();
    assert_eq!(Sha256::digest(&bytes).as_slice(), cut.sha256);
    let mut legacy = Manifest::decode(&bytes)?;
    let json: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json["plans"].as_array().unwrap().len(), 1);
    let compact_bytes = bytes.len();
    assert!(compact_bytes < 1024 * 1024);
    // Restore an independently stored v1 checkpoint large enough to require chunked import.
    legacy.version = 1;
    legacy.epoch += 1;
    let bytes = legacy.encode()?;
    assert!(bytes.len() > wal_format::MAX_PAYLOAD_BYTES);
    let mut cut = cut;
    cut.epoch = legacy.epoch;
    cut.sha256 = Sha256::digest(&bytes).into();
    let key = control_plane::manifest_key("large", cut.epoch);
    let manifest = std::str::from_utf8(&bytes)?;
    let source = RestoreSource {
        stream: "large".to_owned(),
        epoch: cut.epoch,
        sha256: cut.sha256,
        bytes: bytes.len() as u64,
    };
    let first_chunk_end = manifest.floor_char_boundary(control_plane::RESTORE_CHUNK_BYTES);
    drop(ingress);
    drop(control);
    store.write(&key, bytes.clone()).await?;
    let control = engine.start("control", 0, Some("fresh.redb"), true)?;
    let _ingest = engine.start("ingest", 1, None, true)?;
    let client = control_plane::Client::new(
        engine.http.clone(),
        vec![format!("http://{}", engine.nodes[0])],
        INTERNAL.to_owned(),
    );
    let begin = || ControlCommand::BeginRestore {
        source: source.clone(),
    };
    eventually("begin fresh restore", || async {
        Ok(matches!(client.write(begin()).await?, Reply::RestoreOffset(Ok(0))).then_some(()))
    })
    .await?;
    for _ in 0..2 {
        assert!(matches!(
            client
                .write(ControlCommand::AppendRestore {
                    source: source.clone(),
                    offset: 0,
                    chunk: manifest[..first_chunk_end].to_owned(),
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
    }
    assert!(matches!(
        client
            .write(ControlCommand::FinishRestore {
                source: source.clone()
            })
            .await?,
        Reply::Unit(Err(Problem::Conflict))
    ));
    drop(control);
    let _control = engine.start("control", 0, Some("fresh.redb"), true)?;
    eventually("resume staged restore after restarting the fresh node", || async {
        Ok(matches!(client.write(begin()).await?, Reply::RestoreOffset(Ok(offset)) if offset == first_chunk_end as u64).then_some(()))
    }).await?;
    assert_eq!(
        engine
            .http
            .get(format!("{}/v1/streams/large/status", engine.ingress))
            .bearer_auth(ADMIN)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let url = format!("{}/v1/streams/large/restore", engine.ingress);
    for _ in 0..2 {
        assert_eq!(
            engine
                .http
                .post(&url)
                .bearer_auth(ADMIN)
                .timeout(Duration::from_secs(90))
                .json(&json!({"epoch":cut.epoch, "sha256":cut.sha256}))
                .send()
                .await?
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    let restored = engine.suspended("large", WINDOWS as u64, WINDOWS).await?;
    assert_eq!(
        restored.window_usage.input_bytes,
        original.window_usage.input_bytes
    );
    assert_eq!(restored.window_usage.waiting_for_watermark, WINDOWS);
    assert_eq!(
        event(1)
            .send()
            .await?
            .error_for_status()?
            .json::<Receipt>()
            .await?,
        receipts[0]
    );
    engine
        .watermark("large", (WINDOWS as u64 + 1) * 1000)
        .send()
        .await?
        .error_for_status()?;
    engine.suspended("large", WINDOWS as u64, 0).await?;
    assert_outputs(&store, "large", WINDOWS).await?;
    eprintln!(
        "v2 manifest {compact_bytes} bytes, restored {}-byte v1 manifest after restart at byte {}, verified {} values on each lane",
        bytes.len(),
        first_chunk_end,
        WINDOWS
    );
    scaler.abort();
    let _ = scaler.await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn watermark_stall_enforces_stream_window_budgets_after_wal_drains() -> Result<()> {
    let engine = Engine::new()?;
    let store = engine.s3.operator()?;
    let _control = engine.start("control", 0, Some("quota.redb"), false)?;
    let _ingest = engine.start("ingest", 1, None, false)?;
    let scaler = engine.scaler();
    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))?;
    engine.configure("quota", &json!({
        "shards":1, "parallelism":1, "idle_suspend_ms":450,
        "window_budget":{"max_open_windows":2,"max_input_bytes":36},
        "raw":{"type":"object","prefix":"quota-raw"},
        "compute":{"schema":schema,"event_time":true,"window_ms":1000,
            "sink":{"type":"object","prefix":"quota-compute"},"sql":"SELECT value FROM input"}
    })).await?;
    let event = |value: usize| {
        engine.event(
            "quota",
            &format!("event-{value}"),
            value as u64 * 1000,
            json!({"value":value}).to_string(),
        )
    };
    for value in 1..=2 {
        assert_eq!(event(value).send().await?.status(), StatusCode::ACCEPTED);
    }
    let stalled = engine.suspended("quota", 2, 2).await?;
    assert_eq!(stalled.window_usage.input_bytes, 22);
    assert_eq!(stalled.window_usage.waiting_for_watermark, 2);
    assert!(stalled.window_usage.oldest_watermark_wait_ms > 0);
    let too_many = event(3);
    let too_large = engine.event(
        "quota",
        "byte-limit",
        2000,
        "{\"value\":20}        ".to_owned(),
    );
    for request in [too_many, too_large] {
        let response = request.send().await?;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "1");
        assert!(
            response
                .text()
                .await?
                .contains("open window budget reached")
        );
    }
    let after = engine.state("quota").await?;
    assert_eq!(
        (after.high_watermark, after.raw_cursor, after.compute_cursor),
        (2, 2, 2)
    );
    assert_eq!(after.open_windows, 2);
    assert_eq!(after.wal_backlog_bytes, 0);
    assert_eq!(after.window_usage.rejected_batches, 2);
    let (_, metrics) = leader(&engine.http, &engine.nodes[..1]).await?;
    assert!(
        metrics
            .lines()
            .any(|line| line == "rustflux_windows_waiting_for_watermark{stream=\"quota\"} 2")
    );
    assert!(metrics.lines().any(|line| line == "rustflux_window_budget_rejected_batches_total{stream=\"quota\"} 2"));

    engine
        .watermark("quota", 2000)
        .send()
        .await?
        .error_for_status()?;
    let resumed = engine.suspended("quota", 2, 1).await?;
    assert_eq!(resumed.window_usage.input_bytes, 11);
    assert_eq!(resumed.window_usage.waiting_for_watermark, 1);
    let retry: Receipt = event(3).send().await?.error_for_status()?.json().await?;
    assert_eq!((retry.seq_start, retry.seq_end), (3, 3));
    assert_eq!(
        engine
            .suspended("quota", 3, 2)
            .await?
            .window_usage
            .input_bytes,
        22
    );
    engine
        .watermark("quota", 4000)
        .send()
        .await?
        .error_for_status()?;
    let drained = engine.suspended("quota", 3, 0).await?;
    assert_eq!(drained.window_usage.input_bytes, 0);
    assert_eq!(drained.window_usage.waiting_for_watermark, 0);
    assert_outputs(&store, "quota", 3).await?;
    scaler.abort();
    let _ = scaler.await;
    Ok(())
}

async fn assert_outputs(store: &Operator, name: &str, count: usize) -> Result<()> {
    for lane in ["raw", "compute"] {
        let prefix = format!("sink/{name}-{lane}/{name}/");
        let mut values = stream::iter(objects(store, &prefix).await?)
            .map(|object| async move {
                let row: Value = serde_json::from_slice(&store.read(&object).await?.to_vec())?;
                row["value"].as_u64().context("missing output value")
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        values.sort_unstable();
        assert_eq!(values, (1..=count as u64).collect::<Vec<_>>());
    }
    Ok(())
}
