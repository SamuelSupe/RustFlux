use futures::{StreamExt, TryStreamExt, stream};

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn concurrent_ingest_and_compute_survive_a_raw_backlog() -> Result<()> {
    const BATCHES: u64 = 640;
    let s3 = S3::from_env()?;
    let store = s3.operator()?;
    let disk = tempfile::tempdir()?;
    let ports = (0..4)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addresses = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let members = format!("1=http://{}", addresses[0]);
    let raft_path = disk.path().join("raft.redb");
    let control = Process::start(
        "control",
        addresses[0],
        &s3,
        &members,
        Some((1, &raft_path)),
    )?;
    let _ingest = Process::start("ingest", addresses[1], &s3, &members, None)?;
    let _compute = Process(
        Process::command("compute", addresses[2], &s3, &members, None)
            .env("RUSTFLUX_WORKER_SLOTS", "8")
            .spawn()?,
    );
    let http = Client::builder().timeout(Duration::from_secs(8)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;
    let ingress = format!("http://{}", addresses[1]);
    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))?;
    let pipeline = serde_json::json!({
        "shards": 16,
        "parallelism": 8,
        "autoscale": true,
        "raw": {"type": "object", "prefix": "backlog-raw"},
        "compute": {
            "sink": {"type": "object", "prefix": "backlog-compute"},
            "sql": "SELECT value FROM input",
            "schema": schema,
        }
    });
    eventually("configure backlog pipeline", || async {
        http.put(format!("{ingress}/v1/pipelines/backlog"))
            .bearer_auth(ADMIN)
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    let started = Instant::now();
    let url = format!("{ingress}/v1/streams/backlog/ingest");
    let receipts = stream::iter(0..BATCHES)
        .map(|value| {
            let url = &url;
            let h2 = &h2;
            async move {
                eventually("accept batch under backpressure", || async {
                    let response = h2
                        .post(url)
                        .bearer_auth(INGEST)
                        .header("content-type", NDJSON)
                        .header("x-idempotency-key", format!("backlog-{value}"))
                        .header("x-partition-key", format!("source-{}", value % 32))
                        .body(format!("{{\"value\":{value}}}\n"))
                        .send()
                        .await?;
                    if matches!(
                        response.status(),
                        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
                    ) {
                        return Ok(None);
                    }
                    let receipt: Receipt = response.error_for_status()?.json().await?;
                    Ok(Some((value, receipt)))
                })
                .await
            }
        })
        .buffer_unordered(48)
        .try_collect::<Vec<_>>()
        .await?;
    let accepted = started.elapsed();
    let mut sequences: Vec<_> = receipts
        .iter()
        .map(|(_, receipt)| receipt.seq_end)
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=BATCHES).collect::<Vec<_>>());

    let held = eventually("compute catches up while raw has no workers", || async {
        let state = status(&http, &ingress, "backlog").await?;
        Ok((state.compute_cursor == BATCHES).then_some(state))
    })
    .await?;
    let computed = started.elapsed();
    assert_eq!(held.raw_cursor, 0);
    assert_eq!(held.compute_lag_bytes, 0);
    assert!(held.raw_lag_bytes > 0);
    assert!(!objects(&store, "wal/").await?.is_empty());
    assert_eq!(
        objects(&store, "sink/backlog-compute/backlog/")
            .await?
            .len(),
        BATCHES as usize
    );

    let raw_started = Instant::now();
    let _raw = Process(
        Process::command("raw", addresses[3], &s3, &members, None)
            .env("RUSTFLUX_WORKER_SLOTS", "8")
            .spawn()?,
    );
    eventually("raw catches up and releases WAL", || async {
        let state = status(&http, &ingress, "backlog").await?;
        Ok(
            (state.raw_cursor == BATCHES && objects(&store, "wal/").await?.is_empty())
                .then_some(()),
        )
    })
    .await?;
    assert_eq!(
        objects(&store, "sink/backlog-raw/backlog/").await?.len(),
        BATCHES as usize
    );
    eprintln!(
        "backlog workload: {BATCHES} durable ACKs in {accepted:?}, compute caught up in {computed:?}, raw catch-up and GC in {:?}",
        raw_started.elapsed()
    );
    drop(control);
    let _control = Process::start(
        "control",
        addresses[0],
        &s3,
        &members,
        Some((1, &raft_path)),
    )?;
    let restored = eventually("control restores progress after backlog drains", || async {
        Ok(Some(status(&http, &ingress, "backlog").await?))
    })
    .await?;
    assert_eq!(
        (
            restored.raw_cursor,
            restored.compute_cursor,
            restored.high_watermark
        ),
        (BATCHES, BATCHES, BATCHES)
    );
    assert_eq!((restored.raw_lag_bytes, restored.compute_lag_bytes), (0, 0));
    let replay = h2
        .post(url)
        .bearer_auth(INGEST)
        .header("content-type", NDJSON)
        .header("x-idempotency-key", "backlog-0")
        .header("x-partition-key", "source-0")
        .body("{\"value\":0}\n")
        .send()
        .await?
        .error_for_status()?
        .json::<Receipt>()
        .await?;
    let original = receipts
        .iter()
        .find(|(value, _)| *value == 0)
        .map(|(_, first)| first)
        .context("missing initial receipt")?;
    assert_eq!(&replay, original);
    assert_eq!(
        status(&http, &ingress, "backlog").await?.high_watermark,
        BATCHES
    );
    Ok(())
}
