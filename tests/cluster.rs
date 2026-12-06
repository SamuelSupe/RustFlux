#[path = "cluster/prefix.rs"]
mod prefix;

#[path = "cluster/backlog.rs"]
mod backlog;

#[path = "cluster/delivery.rs"]
mod delivery;

#[path = "cluster/recovery.rs"]
mod recovery;

#[path = "cluster/serverless.rs"]
mod serverless;

#[path = "cluster/budget.rs"]
mod budget;

#[path = "cluster/stateful.rs"]
mod stateful;

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener as ReservePort};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use arrow_schema::{DataType, Field, Schema};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use control_plane::{Compute, Pipeline, Receipt, Sink, Status};
use datafusion::arrow::{array::Int64Array, ipc::writer::StreamWriter, record_batch::RecordBatch};
use opendal::{Operator, services};
use reqwest::Client;
use tokio::time::sleep;
use uuid::Uuid;
use wal_format::{ARROW, NDJSON, PROTOBUF};

const INTERNAL: &str = "rustflux-qa-internal-token";
const ADMIN: &str = "rustflux-qa-admin-token";
const INGEST: &str = "rustflux-qa-ingest-token";

#[path = "cluster/pg_database.rs"]
mod pg_database;

struct S3 {
    pg: pg_database::Databases,
    endpoint: String,
    bucket: String,
    root: String,
    access: String,
    secret: String,
}

impl S3 {
    fn from_env() -> Result<Self> {
        Ok(Self {
            endpoint: std::env::var("RUSTFLUX_TEST_S3_ENDPOINT")?,
            pg: pg_database::Databases::new()?,
            bucket: std::env::var("RUSTFLUX_TEST_S3_BUCKET")?,
            root: format!("cluster-qa-{}", Uuid::now_v7()),
            access: std::env::var("RUSTFLUX_TEST_S3_ACCESS_KEY")?,
            secret: std::env::var("RUSTFLUX_TEST_S3_SECRET_KEY")?,
        })
    }

    fn operator(&self) -> Result<Operator> {
        Ok(Operator::new(
            services::S3::default()
                .endpoint(&self.endpoint)
                .bucket(&self.bucket)
                .root(&self.root)
                .region("us-east-1")
                .access_key_id(&self.access)
                .secret_access_key(&self.secret),
        )?
        .finish())
    }
}

struct Process(Child);

impl Process {
    fn start(role: &str, bind: SocketAddr, s3: &S3, control_urls: &str) -> Result<Self> {
        Ok(Self(Self::command(role, bind, s3, control_urls).spawn()?))
    }

    fn command(role: &str, bind: SocketAddr, s3: &S3, control_urls: &str) -> Command {
        let binary = std::env::var_os("RUSTFLUX_TEST_BINARY")
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_rustflux").into());
        let mut command = Command::new(binary);
        command
            .arg(role)
            .env("RUSTFLUX_BIND", bind.to_string())
            .env("RUSTFLUX_CONTROL_URLS", control_urls)
            .env("RUSTFLUX_INTERNAL_TOKEN", INTERNAL)
            .env("RUSTFLUX_ADMIN_TOKEN", ADMIN)
            .env("RUSTFLUX_TOKEN", INGEST)
            .env("RUSTFLUX_STORAGE", "s3")
            .env("RUSTFLUX_S3_ENDPOINT", &s3.endpoint)
            .env("RUSTFLUX_S3_BUCKET", &s3.bucket)
            .env("RUSTFLUX_S3_ROOT", &s3.root)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", &s3.access)
            .env("AWS_SECRET_ACCESS_KEY", &s3.secret)
            .env_remove("AWS_SESSION_TOKEN")
            .env_remove("RUSTFLUX_METRICS_TOKEN")
            .env_remove("RUSTFLUX_AWS_SPOT_NOTICE")
            .env_remove("RUSTFLUX_INGEST_URL")
            .env("RUST_LOG", "rustflux=error")
            .env("RUSTFLUX_WORKER_SLOTS", "2")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::null());
        command.env_remove("RUSTFLUX_POSTGRES_URL");
        if role == "control" {
            command.env("RUSTFLUX_POSTGRES_URL", s3.pg.url(false));
        }
        command
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Default)]
struct RawSink {
    down: AtomicBool,
    ack_blocked: AtomicBool,
    hold_response: AtomicBool,
    messages: Mutex<BTreeMap<String, Bytes>>,
}

async fn raw_sink(State(sink): State<Arc<RawSink>>, headers: HeaderMap, body: Bytes) -> StatusCode {
    if sink.down.load(Ordering::Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    let Some(key) = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
    else {
        return StatusCode::BAD_REQUEST;
    };
    {
        let mut messages = sink.messages.lock().unwrap();
        match messages.entry(key.to_owned()) {
            std::collections::btree_map::Entry::Occupied(entry) if *entry.get() != body => {
                return StatusCode::CONFLICT;
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(body);
            }
            _ => {}
        }
    }
    while sink.hold_response.load(Ordering::Relaxed) {
        sleep(Duration::from_millis(50)).await;
    }
    if sink.ack_blocked.load(Ordering::Relaxed) {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}

async fn eventually<T, F, Fut>(reason: &str, mut attempt: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<T>>>,
{
    let until = Instant::now() + Duration::from_secs(20);
    let mut last = None;
    while Instant::now() < until {
        match attempt().await {
            Ok(Some(value)) => return Ok(value),
            Ok(None) => {}
            Err(error) => last = Some(error),
        }
        sleep(Duration::from_millis(100)).await;
    }
    anyhow::bail!("{reason}: {last:?}")
}

async fn status(client: &Client, ingress: &str, stream: &str) -> Result<Status> {
    Ok(client
        .get(format!("{ingress}/v1/streams/{stream}/status"))
        .bearer_auth(ADMIN)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

async fn deliver(
    client: &Client,
    ingress: &str,
    stream: &str,
    key: &str,
    kind: &str,
    encoding: &str,
    body: Vec<u8>,
) -> Result<Receipt> {
    let response = client
        .post(format!("{ingress}/v1/streams/{stream}/ingest"))
        .bearer_auth(INGEST)
        .header("content-type", kind)
        .header("content-encoding", encoding)
        .header("x-partition-key", "service-a")
        .header("x-idempotency-key", key)
        .body(body)
        .send()
        .await?;
    ensure!(
        response.version() == reqwest::Version::HTTP_2,
        "client did not use HTTP/2"
    );
    ensure!(
        response.status() == StatusCode::ACCEPTED,
        "ingest status {}: {}",
        response.status(),
        response.text().await?
    );
    Ok(response.json().await?)
}

async fn leader(client: &Client, addresses: &[SocketAddr]) -> Result<(usize, String)> {
    for (i, addr) in addresses.iter().enumerate() {
        let response = client
            .get(format!("http://{addr}/_metrics"))
            .bearer_auth(INTERNAL)
            .send()
            .await;
        if let Ok(response) = response
            && response.status().is_success()
        {
            let metrics = response.text().await?;
            if metrics
                .lines()
                .any(|line| line == "rustflux_maintenance_leader 1")
            {
                return Ok((i, metrics));
            }
        }
    }
    anyhow::bail!("no maintenance leader")
}

async fn objects(op: &Operator, prefix: &str) -> Result<Vec<String>> {
    Ok(op
        .list_with(prefix)
        .recursive(true)
        .await?
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_owned())
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn replicated_wal_survives_failover_and_isolates_output_lanes() -> Result<()> {
    verify_replicated_wal(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires PostgreSQL and an S3-compatible test bucket"]
async fn native_wal_survives_failover_and_isolates_output_lanes() -> Result<()> {
    verify_replicated_wal(true).await
}

async fn verify_replicated_wal(native: bool) -> Result<()> {
    let s3 = S3::from_env()?;
    let op = s3.operator()?;
    let ports = (0..7)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let control_addrs = &addrs[..3];
    let control_urls = control_addrs
        .iter()
        .map(|addr| format!("http://{addr}"))
        .collect::<Vec<_>>()
        .join(",");
    let meta_dirs = tempfile::tempdir()?;
    let peers = control_addrs
        .iter()
        .enumerate()
        .map(|(index, addr)| format!("{}=http://{addr}", index + 1))
        .collect::<Vec<_>>()
        .join(",");
    let start_control = |i: usize| -> Result<Process> {
        let mut command = Process::command("control", addrs[i], &s3, &control_urls);
        if native {
            command
                .env_remove("RUSTFLUX_POSTGRES_URL")
                .env("RUSTFLUX_META_BACKEND", "native")
                .env("RUSTFLUX_META_PEERS", &peers)
                .env("RUSTFLUX_META_NODE_ID", (i + 1).to_string())
                .env("RUSTFLUX_META_DIR", meta_dirs.path().join(i.to_string()));
        }
        Ok(Process(command.spawn()?))
    };
    let mut cluster = vec![
        Some(start_control(0)?),
        Some(start_control(1)?),
        Some(start_control(2)?),
    ];
    let _ingest = Process::start("ingest", addrs[3], &s3, &control_urls)?;
    let _ingest_other = Process::start("ingest", addrs[6], &s3, &control_urls)?;
    let _raw = Process::start("raw", addrs[4], &s3, &control_urls)?;
    let compute = Process::start("compute", addrs[5], &s3, &control_urls)?;
    let ingress = format!("http://{}", addrs[3]);
    let ingress_other = format!("http://{}", addrs[6]);
    let sink = Arc::new(RawSink::default());
    sink.down.store(true, Ordering::Relaxed);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let sink_url = format!("http://{}", listener.local_addr()?);
    let replay_sink = Arc::new(RawSink::default());
    replay_sink.hold_response.store(true, Ordering::Relaxed);
    let app = Router::new()
        .route("/raw", post(raw_sink))
        .with_state(sink.clone())
        .merge(
            Router::new()
                .route("/replay", post(raw_sink))
                .with_state(replay_sink.clone()),
        );
    let sink_task = tokio::spawn(async move { axum::serve(listener, app).await });

    let http = Client::builder().timeout(Duration::from_secs(3)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(10))
        .http2_prior_knowledge()
        .build()?;
    let first_leader = eventually("maintenance leader election", || async {
        Ok(Some(leader(&http, control_addrs).await?.0))
    })
    .await?;
    let client = control_plane::Client::new(
        http.clone(),
        control_addrs
            .iter()
            .map(|addr| format!("http://{addr}"))
            .collect(),
        INTERNAL.to_owned(),
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let schema_value = serde_json::to_value(&*schema)?;
    let pipeline = Pipeline {
        shards: 8,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 64 * 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: control_plane::default_state_bytes(),
        raw: Some(Sink::Http {
            url: format!("{sink_url}/raw"),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "windows".to_owned(),
            },
            schema: schema_value.clone(),
            sql: "SELECT count(*) AS events, sum(value) AS total FROM input".to_owned(),
            window_ms: Some(8_000),
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    let config_url = format!("{ingress}/v1/pipelines/logs");
    eventually("configure logs", || async {
        http.put(&config_url)
            .bearer_auth(ADMIN)
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    assert_eq!(
        http.get(format!("{ingress}/v1/streams/logs/status"))
            .bearer_auth(INGEST)
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        http.post(format!("{ingress}/v1/streams/logs/ingest"))
            .bearer_auth(INGEST)
            .header("content-type", "text/plain")
            .body("bad")
            .send()
            .await?
            .status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    assert_eq!(
        h2.post(format!("{ingress}/v1/streams/logs/ingest"))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .body(vec![0; wal_format::MAX_PAYLOAD_BYTES + 1])
            .send()
            .await?
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let oversized_zstd = zstd::bulk::compress(&vec![0; wal_format::MAX_PAYLOAD_BYTES + 1], 1)?;
    assert_eq!(
        h2.post(format!("{ingress}/v1/streams/logs/ingest"))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .header("content-encoding", "zstd")
            .body(oversized_zstd)
            .send()
            .await?
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );

    // Start near a window boundary to leave time to stop the compute pool before the timer fires.
    let remaining = 8_000 - control_plane::now_ms() % 8_000;
    if remaining < 4_000 {
        sleep(Duration::from_millis(remaining + 100)).await;
    }
    let lines = b"{\"value\":1}\n{\"value\":2}\n{\"value\":3}\n";
    let split = lines.iter().position(|&byte| byte == b'\n').unwrap() + 1;
    let mut zip = zstd::bulk::compress(&lines[..split], 1)?;
    zip.extend(zstd::bulk::compress(&lines[split..], 1)?);
    let (one, retry) = tokio::join!(
        deliver(
            &h2,
            &ingress,
            "logs",
            "window-1",
            NDJSON,
            "zstd",
            zip.clone()
        ),
        deliver(&h2, &ingress_other, "logs", "window-1", NDJSON, "zstd", zip),
    );
    let one = one?;
    assert_eq!(one, retry?);
    assert_eq!((one.seq_start, one.seq_end, one.record_count), (1, 3, 3));
    let staged = eventually("window checkpoint with raw sink unavailable", || async {
        let view = status(&http, &ingress, "logs").await?;
        Ok((view.compute_cursor == 3 && view.open_windows == 1).then_some(view))
    })
    .await?;
    assert_eq!((staged.raw_cursor, staged.compute_cursor), (0, 3));
    let retained = objects(&op, "wal/").await?;
    assert!(!retained.is_empty());
    let staged_objects = objects(&op, "checkpoint/").await?;
    assert_eq!(staged_objects.len(), 1);
    assert!(matches!(
        client.request(control_plane::Request::CheckpointOrphans(staged_objects.clone())).await?,
        control_plane::ResponseBody::CheckpointOrphans(objects) if objects.is_empty()
    ));
    drop(compute);
    let due = staged.next_fire_ts.context("window has no timer")?;
    assert!(control_plane::now_ms() < due);
    drop(cluster[first_leader].take());
    let new_leader = eventually("another control replica takes over maintenance", || async {
        Ok(Some(leader(&http, control_addrs).await?.0))
    })
    .await?;
    assert_ne!(new_leader, first_leader);
    cluster[first_leader] = Some(start_control(first_leader)?);
    eventually(
        "new leader commits the window wake without compute workers",
        || async {
            let (_, demand) = leader(&http, control_addrs).await?;
            let state = status(&http, &ingress, "logs").await?;
            Ok((state.last_window_wake_ts.is_some_and(|wake| wake >= due)
                && demand
                    .lines()
                    .any(|line| line == "rustflux_worker_demand{lane=\"compute\"} 1"))
            .then_some(()))
        },
    )
    .await?;
    assert!(objects(&op, "sink/windows/logs/").await?.is_empty());
    let compute = Process::start("compute", addrs[5], &s3, &control_urls)?;
    let result_key = eventually("timer output after worker restart", || async {
        Ok(objects(&op, "sink/windows/logs/").await?.pop())
    })
    .await?;
    let result = op.read(&result_key).await?.to_vec();
    let row: serde_json::Value = serde_json::from_slice(&result)?;
    assert_eq!(row, serde_json::json!({"events": 3, "total": 6}));
    assert_eq!(status(&http, &ingress, "logs").await?.raw_cursor, 0);
    assert!(!objects(&op, "wal/").await?.is_empty());

    let rescale_url = format!("{config_url}/rescale");
    http.post(rescale_url)
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({"parallelism": 2}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(status(&http, &ingress, "logs").await?.parallelism, 2);
    let wire = Pipeline {
        shards: 4,
        parallelism: 2,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 64 * 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: control_plane::default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "raw".to_owned(),
        }),
        compute: Some(Compute {
            sink: Sink::Object {
                prefix: "sql".to_owned(),
            },
            schema: schema_value.clone(),
            sql: "SELECT value * 2 AS doubled FROM input WHERE value > 2".to_owned(),
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    http.put(format!("{ingress}/v1/pipelines/wire"))
        .bearer_auth(ADMIN)
        .json(&wire)
        .send()
        .await?
        .error_for_status()?;
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![2, 9]))])?;
    let mut arrow = Vec::new();
    let mut writer = StreamWriter::try_new(&mut arrow, &schema)?;
    writer.write(&batch)?;
    writer.finish()?;
    drop(writer);
    let mut lz4 = lz4_flex::frame::FrameEncoder::new(Vec::new());
    std::io::Write::write_all(&mut lz4, &arrow)?;
    let compressed_arrow = lz4.finish()?;
    let row = b"{\"value\":4}";
    let protobuf = [vec![10, row.len() as u8], row.to_vec()].concat();
    let arrow_receipt = deliver(
        &h2,
        &ingress,
        "wire",
        "arrow-1",
        ARROW,
        "lz4",
        compressed_arrow,
    )
    .await?;
    let proto_receipt = deliver(
        &h2, &ingress, "wire", "proto-1", PROTOBUF, "identity", protobuf,
    )
    .await?;
    assert_eq!((arrow_receipt.seq_end, proto_receipt.seq_end), (2, 3));
    let rows = eventually("SQL output for Arrow and Protobuf", || async {
        let keys = objects(&op, "sink/sql/wire/").await?;
        Ok((keys.len() == 2).then_some(keys))
    })
    .await?;
    let mut doubled = Vec::new();
    for key in rows {
        let row: serde_json::Value = serde_json::from_slice(&op.read(&key).await?.to_vec())?;
        doubled.push(row["doubled"].as_i64().context("invalid SQL result")?);
    }
    doubled.sort_unstable();
    assert_eq!(doubled, [8, 18]);

    let replay = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 1024,
        window_budget: Default::default(),
        max_state_bytes: control_plane::default_state_bytes(),
        raw: None,
        compute: Some(Compute {
            sink: Sink::Http {
                url: format!("{sink_url}/replay"),
            },
            schema: schema_value,
            sql: "SELECT random() AS nonce FROM input".to_owned(),
            window_ms: None,
            event_time: false,
            global_window: false,
            stages: Vec::new(),
            inputs: Default::default(),
            incremental: None,
        }),
    };
    http.put(format!("{ingress}/v1/pipelines/replay"))
        .bearer_auth(ADMIN)
        .json(&replay)
        .send()
        .await?
        .error_for_status()?;
    deliver(
        &h2,
        &ingress,
        "replay",
        "retry-1",
        NDJSON,
        "identity",
        lines.to_vec(),
    )
    .await?;
    eventually(
        "HTTP result persisted before an ambiguous sink acknowledgement",
        || async { Ok((!replay_sink.messages.lock().unwrap().is_empty()).then_some(())) },
    )
    .await?;
    let outbox_objects = objects(&op, "outbox/").await?;
    assert_eq!(outbox_objects.len(), 1);
    assert_eq!(status(&http, &ingress, "replay").await?.compute_cursor, 0);
    let replay_started = Instant::now();
    let reference = eventually(
        "published manifest includes the unconfirmed input",
        || async {
            let state = status(&http, &ingress, "replay").await?;
            Ok(state
                .checkpoint
                .filter(|c| c.compute_cursor == 0 && c.high_watermark == 3))
        },
    )
    .await?;
    let bytes = op.read(&reference.object).await?.to_vec();
    use sha2::{Digest, Sha256};
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    assert_eq!(digest, reference.sha256);
    let cut = control_plane::Manifest::decode(&bytes)?;
    assert_eq!((cut.high_watermark, cut.compute_cursor), (3, 0));
    assert_eq!(cut.shards[&0].pending_inputs[0].data.receipt.seq_end, 3);

    sleep(
        Duration::from_millis(control_plane::COMPUTE_LEASE_MS + 250)
            .saturating_sub(replay_started.elapsed()),
    )
    .await;
    assert!(matches!(
        client.request(control_plane::Request::CheckpointOrphans(outbox_objects.clone())).await?,
        control_plane::ResponseBody::CheckpointOrphans(objects) if objects.is_empty()
    ));
    let late_keys = retained
        .into_iter()
        .chain(staged_objects)
        .chain(outbox_objects)
        .collect::<Vec<_>>();
    assert!(matches!(
        client.write(control_plane::Command::Claim {
            lane: control_plane::Lane::Compute,
            token: "contender".to_owned(),
            now: 0,
            renewable: true,
            batch: false,
        }).await?,
        control_plane::Reply::Work(work) if work.is_none()
    ));
    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(9);
    drop(compute);
    replay_sink.hold_response.store(false, Ordering::Relaxed);
    let _compute = Process::start("compute", addrs[5], &s3, &control_urls)?;
    tokio::time::timeout_at(
        recovery_deadline,
        eventually("replacement confirms the same HTTP result", || async {
            let state = status(&http, &ingress, "replay").await?;
            Ok((state.compute_cursor == 3).then_some(()))
        }),
    )
    .await
    .context("recovery exceeded 9 seconds after SIGKILL")??;

    sink.down.store(false, Ordering::Relaxed);
    eventually("all sinks and checkpoint GC finish", || async {
        let a = status(&http, &ingress, "logs").await?;
        let b = status(&http, &ingress, "wire").await?;
        let replay_state = status(&http, &ingress, "replay").await?;
        let drained = [a, b, replay_state].iter().all(|state| {
            state.raw_cursor == state.high_watermark
                && state.compute_cursor == state.high_watermark
                && state.open_windows == 0
        });
        Ok((drained
            && objects(&op, "wal/").await?.is_empty()
            && objects(&op, "checkpoint/").await?.is_empty()
            && objects(&op, "outbox/").await?.is_empty())
        .then_some(()))
    })
    .await?;
    eventually("control acknowledges drained-object deletion", || async {
        let reply = client
            .write(control_plane::Command::Collect { now: 0 })
            .await?;
        Ok(
            matches!(reply, control_plane::Reply::Garbage(objects) if objects.is_empty())
                .then_some(()),
        )
    })
    .await?;
    for key in &late_keys {
        op.write(key, Bytes::from_static(b"late store write"))
            .await?;
    }
    eventually(
        "sweeper removes late WAL, staged input, and outbox writes",
        || async {
            Ok((objects(&op, "wal/").await?.is_empty()
                && objects(&op, "checkpoint/").await?.is_empty()
                && objects(&op, "outbox/").await?.is_empty())
            .then_some(()))
        },
    )
    .await?;
    {
        let data = sink.messages.lock().unwrap();
        assert_eq!(data.len(), 1);
        assert_eq!(data.values().next().unwrap().as_ref(), lines);
    }
    assert_eq!(objects(&op, "sink/windows/logs/").await?.len(), 1);
    assert_eq!(replay_sink.messages.lock().unwrap().len(), 1);
    let mut raw_arrow = false;
    for key in objects(&op, "sink/raw/wire/").await? {
        raw_arrow |= op.read(&key).await?.to_vec() == arrow;
    }
    assert!(raw_arrow);

    for node in &mut cluster {
        drop(node.take());
    }
    for (i, node) in cluster.iter_mut().enumerate() {
        *node = Some(start_control(i)?);
    }
    eventually(
        "control state survives restart of the entire control group",
        || async {
            let state = status(&http, &ingress, "logs").await?;
            Ok((state.high_watermark == 3 && state.raw_cursor == 3).then_some(()))
        },
    )
    .await?;
    let recovered = deliver(
        &h2,
        &ingress,
        "logs",
        "window-1",
        NDJSON,
        "identity",
        lines.to_vec(),
    )
    .await?;
    assert_eq!(recovered, one);
    assert_eq!(status(&http, &ingress, "logs").await?.high_watermark, 3);

    sink_task.abort();
    Ok(())
}
