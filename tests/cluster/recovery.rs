use control_plane::{
    ComputeFailure, ComputeTarget, Incremental, IsolatedInput, Isolation, PipelineView,
};
use serde_json::{Value, json};

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn repairs_and_isolates_failed_compute_without_losing_accepted_input() -> Result<()> {
    let storage = S3::from_env()?;
    let store = storage.operator()?;
    let disk = tempfile::tempdir()?;
    let reserved = (0..6)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = reserved
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(reserved);
    let nodes = &addrs[..3];
    let members = nodes
        .iter()
        .enumerate()
        .map(|(i, addr)| format!("{}=http://{addr}", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let start = |i: usize| {
        Process::start(
            "control",
            nodes[i],
            &storage,
            &members,
            Some((i + 1, &disk.path().join(format!("{i}.redb")))),
        )
    };
    let mut cluster = [Some(start(0)?), Some(start(1)?), Some(start(2)?)];
    let _ingest = Process::start("ingest", addrs[3], &storage, &members, None)?;
    let start_raw = || Process::start("raw", addrs[4], &storage, &members, None);
    let raw = start_raw()?;
    let _compute = Process::start("compute", addrs[5], &storage, &members, None)?;
    let ingress = format!("http://{}", addrs[3]);
    let http = Client::builder().timeout(Duration::from_secs(6)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;
    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Utf8,
        false,
    )]))?;
    let mut pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 64 * 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: control_plane::default_state_bytes(),
        raw: Some(Sink::Object {
            prefix: "recovery-raw".to_owned(),
        }),
        compute: Some(Compute {
            schema,
            sink: Sink::Object {
                prefix: "recovery-compute".to_owned(),
            },
            sql: "SELECT CAST(value AS BIGINT) AS value FROM input".to_owned(),
            stages: vec![],
            window_ms: None,
            event_time: false,
            global_window: false,
            inputs: Default::default(),
            incremental: None,
        }),
    };
    let configure = |stream: &str| {
        http.put(format!("{ingress}/v1/pipelines/{stream}"))
            .bearer_auth(ADMIN)
    };
    eventually("configure recovery pipeline", || async {
        configure("batch")
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    let send = |name: &'static str, value: &'static str| {
        deliver(
            &h2,
            &ingress,
            name,
            value,
            NDJSON,
            "identity",
            json!({ "value": value }).to_string().into_bytes(),
        )
    };
    let bad = send("batch", "repair-me").await?;
    let good = send("batch", "20").await?;
    let failure = failed(&http, &ingress, "batch", "repair-me").await?;
    assert_eq!(failure.target, ComputeTarget::Batch(bad.seq_start));
    let status_before = eventually(
        "raw stays independent of a failed compute batch",
        || async {
            let state = status(&http, &ingress, "batch").await?;
            Ok((state.raw_cursor == good.seq_end).then_some(state))
        },
    )
    .await?;
    assert_eq!(
        (status_before.compute_cursor, status_before.high_watermark),
        (0, good.seq_end)
    );
    assert_eq!(status_before.state, "blocked");

    let action = |stream: &str, id: u64| {
        http.post(format!(
            "{ingress}/v1/streams/{stream}/compute-failures/0/{id}"
        ))
        .bearer_auth(ADMIN)
    };
    let unauthorized = http
        .post(format!(
            "{ingress}/v1/streams/batch/compute-failures/0/{}",
            failure.id
        ))
        .bearer_auth(INGEST)
        .json(&json!({"action":"isolate"}))
        .send()
        .await?;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        action("batch", failure.id)
            .json(&json!({"action":"retry", "revision":2}))
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    pipeline.compute.as_mut().unwrap().sql =
        "SELECT CASE WHEN value = 'repair-me' THEN -1 ELSE CAST(value AS BIGINT) END AS value FROM input".to_owned();
    let repaired = configure("batch")
        .json(&pipeline)
        .send()
        .await?
        .error_for_status()?
        .json::<PipelineView>()
        .await?;
    for _ in 0..2 {
        assert_eq!(
            action("batch", failure.id)
                .json(&json!({"action":"retry", "revision":repaired.revision}))
                .send()
                .await?
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    drained(&http, &ingress, "batch", good.seq_end).await?;
    assert_eq!(send("batch", "repair-me").await?, bad);

    drop(raw);
    let isolated = send("batch", "isolate-me").await?;
    let tail = send("batch", "30").await?;
    let failure = failed(&http, &ingress, "batch", "isolate-me").await?;
    assert_eq!(failure.target, ComputeTarget::Batch(isolated.seq_start));
    let old_leader = leader(&http, nodes).await?.0;
    drop(cluster[old_leader].take());
    let recovered = failed(&http, &ingress, "batch", "isolate-me").await?;
    assert_eq!(recovered.id, failure.id);
    assert_eq!(
        status(&http, &ingress, "batch").await?.compute_cursor,
        good.seq_end
    );
    for _ in 0..2 {
        assert_eq!(
            action("batch", failure.id)
                .json(&json!({"action":"isolate"}))
                .send()
                .await?
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    eventually(
        "isolated compute can finish while raw workers are offline",
        || async {
            let state = status(&http, &ingress, "batch").await?;
            assert_eq!(state.raw_cursor, good.seq_end);
            Ok((state.compute_cursor == tail.seq_end).then_some(()))
        },
    )
    .await?;
    let _raw = start_raw()?;
    let after = drained(&http, &ingress, "batch", tail.seq_end).await?;
    assert_eq!(after.isolated_compute_count, 1);
    let isolation = |stream: &str, id: u64| {
        http.get(format!("{ingress}/v1/streams/{stream}/quarantine/{id}"))
            .bearer_auth(ADMIN)
    };
    let saved = isolation("batch", failure.id)
        .send()
        .await?
        .error_for_status()?
        .json::<Isolation>()
        .await?;
    let IsolatedInput::Batch { data } = saved.input else {
        anyhow::bail!("wrong isolated input")
    };
    assert_eq!(data.receipt, isolated);
    assert_eq!(value_from_frame(&store, &data).await?, json!("isolate-me"));
    assert_eq!(send("batch", "isolate-me").await?, isolated);
    assert_eq!(
        results(&store, "recovery-raw", "batch").await?,
        vec![
            json!("20"),
            json!("30"),
            json!("isolate-me"),
            json!("repair-me"),
        ]
    );
    assert_eq!(
        results(&store, "recovery-compute", "batch").await?,
        vec![json!(-1), json!(20), json!(30)]
    );
    eventually("collect live WAL after isolation", || async {
        let wal = objects(&store, "wal/").await?;
        Ok((wal == [data.object.clone()]).then_some(()))
    })
    .await?;

    let compute = pipeline.compute.as_mut().unwrap();
    compute.window_ms = Some(1_000);
    compute.sql = "SELECT CAST(value AS BIGINT) AS value FROM input".to_owned();
    configure("window")
        .json(&pipeline)
        .send()
        .await?
        .error_for_status()?;
    let bad_window = send("window", "window-input").await?;
    let window = failed(&http, &ingress, "window", "window-input").await?;
    assert!(matches!(window.target, ComputeTarget::Window(_)));
    assert_eq!(
        action("window", window.id)
            .json(&json!({"action":"isolate"}))
            .send()
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    let next = send("window", "42").await?;
    drained(&http, &ingress, "window", next.seq_end).await?;
    let archived = isolation("window", window.id)
        .send()
        .await?
        .error_for_status()?
        .json::<Isolation>()
        .await?;
    let IsolatedInput::Window { window: archived } = archived.input else {
        anyhow::bail!("wrong isolated window")
    };
    assert_eq!(archived.batches[0].receipt, bad_window);
    assert_eq!(
        value_from_frame(&store, &archived.batches[0]).await?,
        json!("window-input")
    );
    eventually("next window emits on the same shard", || async {
        Ok((results(&store, "recovery-compute", "window").await? == [json!(42)]).then_some(()))
    })
    .await?;

    let compute = pipeline.compute.as_mut().unwrap();
    compute.window_ms = Some(5_000);
    compute.sql = "SELECT n AS value FROM input".to_owned();
    compute.incremental = Some(Incremental {
        partial_sql: "SELECT SUM(CAST(value AS BIGINT)) AS n FROM input".to_owned(),
        merge_sql: "SELECT SUM(n) AS n FROM input".to_owned(),
    });
    configure("incremental")
        .json(&pipeline)
        .send()
        .await?
        .error_for_status()?;
    let remainder = control_plane::now_ms() % 5_000;
    if remainder > 1_000 {
        sleep(Duration::from_millis(5_000 - remainder + 20)).await;
    }
    let first = send("incremental", "5").await?;
    drained(&http, &ingress, "incremental", first.seq_end).await?;
    let second = send("incremental", "bad-increment").await?;
    let increment = failed(&http, &ingress, "incremental", "bad-increment").await?;
    assert_eq!(increment.target, ComputeTarget::Batch(second.seq_start));
    pipeline.compute.as_mut().unwrap().incremental.as_mut().unwrap().partial_sql =
        "SELECT SUM(CASE WHEN value = 'bad-increment' THEN 7 ELSE CAST(value AS BIGINT) END) AS n FROM input".to_owned();
    let current = configure("incremental")
        .json(&pipeline)
        .send()
        .await?
        .error_for_status()?
        .json::<PipelineView>()
        .await?;
    assert_eq!(
        action("incremental", increment.id)
            .json(&json!({"action":"retry", "revision":current.revision}))
            .send()
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    drained(&http, &ingress, "incremental", second.seq_end).await?;
    eventually(
        "incremental retry merges the retained generation once",
        || async {
            Ok(
                (results(&store, "recovery-compute", "incremental").await? == [json!(12)])
                    .then_some(()),
            )
        },
    )
    .await?;

    drop(cluster);
    let _cluster = [start(0)?, start(1)?, start(2)?];
    assert_eq!(
        drained(&http, &ingress, "batch", tail.seq_end)
            .await?
            .isolated_compute_count,
        1
    );
    assert_eq!(
        drained(&http, &ingress, "window", next.seq_end)
            .await?
            .isolated_compute_count,
        1
    );
    assert_eq!(value_from_frame(&store, &data).await?, json!("isolate-me"));
    assert_eq!(
        value_from_frame(&store, &archived.batches[0]).await?,
        json!("window-input")
    );
    assert_eq!(send("batch", "isolate-me").await?, isolated);
    Ok(())
}

async fn failed(
    http: &Client,
    ingress: &str,
    stream: &str,
    reason: &str,
) -> Result<ComputeFailure> {
    eventually("observe durable compute failure", || async {
        let state = status(http, ingress, stream).await?;
        Ok(state.compute_failures.into_iter().find(|failure| {
            failure.report.requires_action && failure.report.reason.contains(reason)
        }))
    })
    .await
}

async fn drained(http: &Client, ingress: &str, stream: &str, high: u64) -> Result<Status> {
    eventually(
        "raw and compute cursors align at the committed watermark",
        || async {
            let state = status(http, ingress, stream).await?;
            Ok((state.high_watermark == high
                && state.raw_cursor == high
                && state.compute_cursor == high
                && state.compute_failures.is_empty()
                && state.wal_backlog_bytes == 0)
                .then_some(state))
        },
    )
    .await
}

async fn value_from_frame(store: &Operator, data: &control_plane::Data) -> Result<Value> {
    let end = data.frame.offset + data.frame.length;
    let bytes = store
        .read_with(&data.object)
        .range(data.frame.offset..end)
        .await?;
    let payload = wal_format::decode(&data.frame, &bytes.to_vec())?;
    let row: Value = serde_json::from_slice(&payload)?;
    Ok(row["value"].clone())
}

async fn results(store: &Operator, prefix: &str, stream: &str) -> Result<Vec<Value>> {
    let mut values = Vec::new();
    for key in objects(store, &format!("sink/{prefix}/{stream}/")).await? {
        let row: Value = serde_json::from_slice(&store.read(&key).await?.to_vec())?;
        values.push(row["value"].clone());
    }
    values.sort_by_key(Value::to_string);
    Ok(values)
}
