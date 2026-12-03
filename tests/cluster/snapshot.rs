use futures::{StreamExt, TryStreamExt, stream};
use redb::ReadableDatabase;
use sha2::{Digest, Sha256};
use wal_format::{BatchHeader, Writer};

use super::*;

const BATCHES: usize = 4096;
pub(super) const GROUP: usize = 4;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn restores_snapshot_with_a_full_dual_lane_backlog() -> Result<()> {
    let storage = S3::from_env()?;
    let store = storage.operator()?;
    let dir = tempfile::tempdir()?;
    let raft_db = dir.path().join("raft.redb");
    let ports = (0..4)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let endpoint = format!("http://{}", addrs[0]);
    let members = format!("1={endpoint}");
    let start_control =
        || Process::start("control", addrs[0], &storage, &members, Some((1, &raft_db)));
    let start_worker = |role, addr| {
        Ok::<_, anyhow::Error>(Process(
            Process::command(role, addr, &storage, &members, None)
                .env("RUSTFLUX_WORKER_SLOTS", "12")
                .spawn()?,
        ))
    };
    let control_process = start_control()?;
    let _ingest = Process::start("ingest", addrs[1], &storage, &members, None)?;
    let ingress = format!("http://{}", addrs[1]);
    let http = Client::builder().timeout(Duration::from_secs(6)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(6))
        .http2_prior_knowledge()
        .build()?;
    let client = control_plane::Client::new(http.clone(), vec![endpoint], INTERNAL.to_owned());
    let sink = Arc::new(RawSink::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let sink_url = format!("http://{}/raw", listener.local_addr()?);
    let app = Router::new()
        .route("/raw", post(raw_sink))
        .with_state(sink.clone());
    let sink_task = tokio::spawn(async move { axum::serve(listener, app).await });

    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))?;
    let window_config = serde_json::json!({
        "shards": 1, "parallelism": 1,
        "compute": {
            "schema": schema,
            "window_ms": 86_400_000,
            "sink": {"type": "object", "prefix": "snapshot-window"},
            "incremental": {"partial_sql": "SELECT count(*) AS n FROM input", "merge_sql": "SELECT sum(n) AS n FROM input"},
            "sql": "SELECT n FROM input"
        }
    });
    eventually("configure incremental window", || async {
        http.put(format!("{ingress}/v1/pipelines/window"))
            .bearer_auth(ADMIN)
            .json(&window_config)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    let worker = start_worker("compute", addrs[2])?;
    deliver(
        &h2,
        &ingress,
        "window",
        "open-window",
        NDJSON,
        "identity",
        b"{\"value\":1}\n".to_vec(),
    )
    .await?;
    let window_before = eventually("incremental window checkpoint is committed", || async {
        let state = status(&http, &ingress, "window").await?;
        Ok((state.compute_cursor == 1 && state.open_windows == 1).then_some(state))
    })
    .await?;
    drop(worker);
    let window_object = objects(&store, "aggregate/window/")
        .await?
        .pop()
        .context("missing committed window object")?;
    let window_bytes = store.read(&window_object).await?.to_vec();

    let bulk_config = bulk_pipeline(&sink_url)?;
    http.put(format!("{ingress}/v1/pipelines/bulk"))
        .bearer_auth(ADMIN)
        .json(&bulk_config)
        .send()
        .await?
        .error_for_status()?;
    let receipts = stream::iter(0..BATCHES / GROUP)
        .map(|group| {
            let (client, store) = (&client, &store);
            async move { upload_group(client, store, group).await }
        })
        .buffer_unordered(12)
        .try_collect::<Vec<_>>()
        .await?;
    let first = receipts
        .iter()
        .flatten()
        .find(|(value, _)| *value == 0)
        .map(|(_, receipt)| receipt)
        .context("missing original receipt")?;
    let mut sequences: Vec<_> = receipts
        .iter()
        .flatten()
        .map(|(_, receipt)| receipt.seq_end)
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=BATCHES as u64).collect::<Vec<_>>());
    let before = status(&http, &ingress, "bulk").await?;
    assert_eq!(
        (
            before.high_watermark,
            before.raw_cursor,
            before.compute_cursor
        ),
        (BATCHES as u64, 0, 0)
    );
    assert!(before.wal_backlog_bytes > 0);

    // Give the automatic snapshot builder a quiet interval after crossing 2,048 logs.
    sleep(Duration::from_secs(3)).await;
    drop(control_process);
    let (snapshot_index, snapshot_bytes) = persisted_snapshot(&raft_db)?;
    ensure!(
        snapshot_index >= 2047,
        "snapshot log index {snapshot_index} did not cover the backlog"
    );
    let mut running = None;
    for sample in 1..=3 {
        drop(running.take());
        let restart = Instant::now();
        let control = start_control()?;
        let after = eventually(
            "restore a control-plane snapshot before workers start",
            || async { Ok(Some(status(&http, &ingress, "bulk").await?)) },
        )
        .await?;
        let recovery = restart.elapsed();
        let rss = std::fs::read_to_string(format!("/proc/{}/status", control.0.id()))?;
        let peak = rss
            .lines()
            .find(|line| line.starts_with("VmHWM:"))
            .context("missing peak RSS")?;
        eprintln!(
            "snapshot workload: sample {sample}, {BATCHES} batches, Raft index {snapshot_index}, {snapshot_bytes} snapshot bytes, recovery {recovery:?}, {peak}"
        );
        assert_eq!(
            (after.high_watermark, after.raw_cursor, after.compute_cursor),
            (
                before.high_watermark,
                before.raw_cursor,
                before.compute_cursor
            )
        );
        assert_eq!(
            (
                after.raw_lag_bytes,
                after.compute_lag_bytes,
                after.wal_backlog_bytes
            ),
            (
                before.raw_lag_bytes,
                before.compute_lag_bytes,
                before.wal_backlog_bytes
            )
        );
        running = Some(control);
    }
    let _control = running.context("missing restored control process")?;
    let window_after = eventually("window metadata after restart", || async {
        Ok(Some(status(&http, &ingress, "window").await?))
    })
    .await?;
    assert_eq!(
        (
            window_after.compute_cursor,
            window_after.open_windows,
            window_after.next_fire_ts
        ),
        (
            window_before.compute_cursor,
            window_before.open_windows,
            window_before.next_fire_ts
        )
    );
    assert_eq!(store.read(&window_object).await?.to_vec(), window_bytes);
    let replay = eventually("repeat original idempotency key after restart", || async {
        let receipt = h2
            .post(format!("{ingress}/v1/streams/bulk/ingest"))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .header("x-idempotency-key", "snapshot-0")
            .body(row(0))
            .send()
            .await?
            .error_for_status()?
            .json::<Receipt>()
            .await?;
        Ok(Some(receipt))
    })
    .await?;
    assert_eq!(&replay, first);
    let after_replay = eventually("bulk metadata after idempotent replay", || async {
        Ok(Some(status(&http, &ingress, "bulk").await?))
    })
    .await?;
    assert_eq!(after_replay.high_watermark, BATCHES as u64);

    let drain_started = Instant::now();
    let _compute = start_worker("compute", addrs[2])?;
    let _raw = start_worker("raw", addrs[3])?;
    let retry_reads = tokio::time::timeout(Duration::from_secs(120), async {
        let mut retry_reads = 0;
        loop {
            match status(&http, &ingress, "bulk").await {
                Ok(state)
                    if state.raw_cursor == BATCHES as u64
                        && state.compute_cursor == BATCHES as u64 =>
                {
                    ensure!(
                        state.raw_lag_bytes == 0 && state.compute_lag_bytes == 0,
                        "nonzero lag after recovery"
                    );
                    break;
                }
                Ok(_) => {}
                Err(error)
                    if error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                        error.status() == Some(StatusCode::SERVICE_UNAVAILABLE)
                            || error.is_timeout()
                    }) =>
                {
                    retry_reads += 1;
                }
                Err(error) => return Err(error),
            }
            sleep(Duration::from_millis(200)).await;
        }
        Ok(retry_reads)
    })
    .await
    .context("backlog failed to drain after restore")??;
    verify_bulk_outputs(&store, &sink, BATCHES).await?;
    eventually("recovering consumers release all bulk WAL", || async {
        Ok(objects(&store, "wal/").await?.is_empty().then_some(()))
    })
    .await?;
    eprintln!(
        "snapshot workload: verified both output sets and WAL GC in {:?}, retried {retry_reads} status reads during drain",
        drain_started.elapsed()
    );
    sink_task.abort();
    Ok(())
}

pub(super) fn bulk_pipeline(sink_url: &str) -> Result<serde_json::Value> {
    let mut fields = vec![Field::new("value", DataType::Int64, false)];
    fields.extend((0..63).map(|column| {
        Field::new(format!("attribute_{column}"), DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                "description".to_owned(),
                "measured column".repeat(6),
            )]),
        )
    }));
    Ok(serde_json::json!({
        "shards": 32, "parallelism": 24,
        "raw": {"type": "http", "url": sink_url},
        "compute": {
            "schema": serde_json::to_value(Schema::new(fields))?,
            "sink": {"type": "object", "prefix": "snapshot-bulk"},
            "sql": "SELECT value FROM input"
        }
    }))
}

pub(super) async fn verify_bulk_outputs(
    store: &Operator,
    sink: &RawSink,
    batches: usize,
) -> Result<()> {
    let parse = |data: &[u8]| -> Result<usize> {
        let value: serde_json::Value = serde_json::from_slice(data)?;
        Ok(value["value"].as_u64().context("missing output value")? as usize)
    };
    let mut raw_values = sink
        .messages
        .lock()
        .unwrap()
        .values()
        .map(|body| parse(body))
        .collect::<Result<Vec<_>>>()?;
    let mut computed = stream::iter(objects(store, "sink/snapshot-bulk/bulk/").await?)
        .map(|key| async move { parse(&store.read(&key).await?.to_vec()) })
        .buffer_unordered(24)
        .try_collect::<Vec<_>>()
        .await?;
    raw_values.sort_unstable();
    computed.sort_unstable();
    let expected: Vec<_> = (0..batches).collect();
    assert_eq!(raw_values, expected);
    assert_eq!(computed, expected);
    Ok(())
}

pub(super) fn row(value: usize) -> String {
    format!("{{\"value\":{value}}}\n")
}

fn persisted_snapshot(path: &Path) -> Result<(u64, u64)> {
    let db = redb::Database::open(path)?;
    let read = db.begin_read()?;
    let table = read.open_table(redb::TableDefinition::<&str, &[u8]>::new("raft_meta"))?;
    let meta = table
        .get("snapshot_meta")?
        .context("automatic Raft snapshot not found")?;
    let meta: serde_json::Value = serde_json::from_slice(meta.value())?;
    let index = meta["last_log_id"]["index"]
        .as_u64()
        .context("missing Raft snapshot index")?;
    let size = if let Some(length) = table.get("snapshot_length")? {
        u64::from_le_bytes(length.value().try_into()?)
    } else {
        table
            .get("snapshot_data")?
            .context("missing legacy snapshot")?
            .value()
            .len() as u64
    };
    Ok((index, size))
}

pub(super) async fn upload_group(
    client: &control_plane::Client,
    store: &Operator,
    group: usize,
) -> Result<Vec<(usize, Receipt)>> {
    let mut writer = Writer::new();
    let mut parts = Vec::with_capacity(GROUP);
    for value in group * GROUP..(group + 1) * GROUP {
        let id = Uuid::now_v7().to_string();
        let shard = (value % 32) as u16;
        let data = row(value);
        let frame = writer.push(
            BatchHeader {
                stream: "bulk".to_owned(),
                batch_id: id.clone(),
                shard,
                records: 1,
                created_ms: control_plane::now_ms(),
                content_type: NDJSON.to_owned(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
            },
            data.as_bytes(),
        )?;
        let mut hash = Sha256::new();
        for field in [NDJSON, "", ""] {
            hash.update((field.len() as u64).to_le_bytes());
            hash.update(field);
        }
        hash.update(data.as_bytes());
        parts.push(control_plane::Part {
            stream: "bulk".to_owned(),
            revision: 1,
            shard,
            batch_id: id,
            idem: Some(format!("snapshot-{value}")),
            digest: hash.finalize().into(),
            records: 1,
            content_type: NDJSON.to_owned(),
            schema_version: None,
            event_time_ms: None,
            source: None,
            partition: None,
            relay: None,
            frame,
        });
    }
    let object = format!("wal/{}", Uuid::now_v7());
    use control_plane::{Command as ControlCommand, Reply};
    let reserve = ControlCommand::Prepare {
        object: object.clone(),
        now: 0,
    };
    let reply = eventually("reserve fixture WAL on the surviving quorum", || async {
        Ok(Some(client.write(reserve.clone()).await?))
    })
    .await?;
    ensure!(
        matches!(reply, Reply::Unit(Ok(()))),
        "WAL reservation failed: {reply:?}"
    );
    store
        .write_with(&object, writer.finish()?)
        .if_not_exists(true)
        .await?;
    // A lost Raft response can follow a durable commit. Reuse the original
    // object and parts so the fixture gets the original sequence receipts.
    let commit = ControlCommand::Commit {
        object,
        parts,
        now: 0,
        limits: Default::default(),
    };
    let reply = eventually("commit fixture WAL on the surviving quorum", || async {
        Ok(Some(client.write(commit.clone()).await?))
    })
    .await?;
    let Reply::Commit(Ok(receipts)) = reply else {
        anyhow::bail!("WAL commit failed: {reply:?}");
    };
    receipts
        .into_iter()
        .enumerate()
        .map(|(offset, result)| {
            Ok((
                group * GROUP + offset,
                result.map_err(|problem| anyhow::anyhow!("part rejected: {problem:?}"))?,
            ))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an S3-compatible test bucket"]
async fn terminal_storage_failure_exits_control_for_its_supervisor() -> Result<()> {
    use control_plane::{Command as ControlCommand, Reply};

    let storage = S3::from_env()?;
    let dir = tempfile::tempdir()?;
    let active = dir.path().join("control");
    let saved = dir.path().join("saved");
    std::fs::create_dir(&active)?;
    let addr = ReservePort::bind("127.0.0.1:0")?.local_addr()?;
    let endpoint = format!("http://{addr}");
    let members = format!("1={endpoint}");
    let db = active.join("raft.redb");
    let start = || -> Result<Process> {
        Ok(Process(
            Process::command("control", addr, &storage, &members, Some((1, &db)))
                .env("RUSTFLUX_RAFT_SNAPSHOT_LOGS", "256")
                .spawn()?,
        ))
    };
    let mut node = start()?;
    let http = Client::builder().timeout(Duration::from_secs(2)).build()?;
    let leader_ready = || async {
        Ok(http
            .get(format!("{endpoint}/_metrics"))
            .bearer_auth(INTERNAL)
            .send()
            .await?
            .status()
            .is_success()
            .then_some(()))
    };
    eventually(
        "elect control before removing its snapshot directory",
        leader_ready,
    )
    .await?;
    let client =
        control_plane::Client::new(http.clone(), vec![endpoint.clone()], INTERNAL.to_owned());
    // The open redb handle stays valid, but creating a new snapshot now fails even as root.
    std::fs::rename(&active, &saved)?;
    std::fs::write(&active, b"not a directory")?;
    for i in 0..300 {
        let result = client
            .write(ControlCommand::Prepare {
                object: format!("wal/probe-{i}"),
                now: 0,
            })
            .await;
        if !matches!(result, Ok(Reply::Unit(Ok(())))) {
            break;
        }
    }
    let exit = eventually("supervisor observes terminal storage failure", || {
        std::future::ready(node.0.try_wait().map_err(Into::into))
    })
    .await?;
    ensure!(!exit.success(), "fatal Raft error must exit unsuccessfully");
    std::fs::remove_file(&active)?;
    std::fs::rename(&saved, &active)?;
    let _replacement = start()?;
    eventually("replacement elects using the recovered disk", leader_ready).await
}
