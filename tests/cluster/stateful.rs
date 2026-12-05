use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn stateful_windows_resume_s3_checkpoints_and_join_named_inputs() -> Result<()> {
    let s3 = S3::from_env()?;
    let op = s3.operator()?;
    let ports = (0..5)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let control_urls = format!("http://{}", addrs[0]);
    let control_process = Process::start("control", addrs[0], &s3, &control_urls)?;
    let _ingest = Process::start("ingest", addrs[1], &s3, &control_urls)?;
    let compute = Process::start("compute", addrs[2], &s3, &control_urls)?;
    let http = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;
    let ingress = format!("http://{}", addrs[1]);
    eventually("single-node control ready", || async {
        Ok(Some(leader(&http, &addrs[..1]).await?))
    })
    .await?;

    let metric_schema = serde_json::to_value(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))?;
    let label_schema = serde_json::to_value(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("team", DataType::Utf8, false),
    ]))?;
    let window_ms = 12_000;
    let incremental = serde_json::json!({
        "shards": 8, "parallelism": 1, "autoscale": true, "raw": null,
        "compute": {
            "sink": {"type": "object", "prefix": "aggregates"},
            "window_ms": window_ms, "schema": metric_schema,
            "stages": [{"name": "positive", "sql": "SELECT * FROM input WHERE value > 0"}],
            "incremental": {
                "partial_sql": "SELECT id, count(*) AS events, sum(value) AS total FROM positive GROUP BY id",
                "merge_sql": "SELECT id, sum(events) AS events, sum(total) AS total FROM input GROUP BY id"
            },
            "sql": "SELECT id, events, total FROM input"
        }
    });
    let join = serde_json::json!({
        "shards": 8, "parallelism": 2, "raw": null,
        "compute": {
            "sink": {"type": "object", "prefix": "joined"},
            "window_ms": window_ms, "schema": metric_schema, "inputs": {"labels": label_schema},
            "stages": [
                {"name": "totals", "sql": "SELECT id, sum(value) AS total FROM input GROUP BY id"},
                {"name": "assigned", "sql": "SELECT labels.team, totals.total FROM totals JOIN labels ON totals.id = labels.id"}
            ],
            "sql": "SELECT * FROM assigned"
        }
    });
    for (name, config) in [("aggregate", incremental), ("join", join.clone())] {
        let url = format!("{ingress}/v1/pipelines/{name}");
        eventually("configure stateful pipeline", || async {
            let response = http
                .put(&url)
                .bearer_auth(ADMIN)
                .json(&config)
                .send()
                .await?;
            if response.status() == StatusCode::SERVICE_UNAVAILABLE {
                return Ok(None);
            }
            ensure!(
                response.status().is_success(),
                "pipeline rejected: {}",
                response.text().await?
            );
            Ok(Some(()))
        })
        .await?;
    }
    for (stream, input) in [("metrics-source", "input"), ("labels-source", "labels")] {
        let mut source = serde_json::json!({
            "shards": 2, "parallelism": 2, "compute": null,
            "raw": {"type": "stream", "stream": "join", "input": "unregistered"}
        });
        let url = format!("{ingress}/v1/pipelines/{stream}");
        assert_eq!(
            http.put(&url)
                .bearer_auth(ADMIN)
                .json(&source)
                .send()
                .await?
                .status(),
            StatusCode::CONFLICT
        );
        source["raw"]["input"] = serde_json::Value::String(input.to_owned());
        http.put(&url)
            .bearer_auth(ADMIN)
            .json(&source)
            .send()
            .await?
            .error_for_status()?;
    }
    let mut incompatible = join;
    incompatible["compute"]["inputs"]["labels"]["fields"][1]["nullable"] = true.into();
    let changed = http
        .put(format!("{ingress}/v1/pipelines/join"))
        .bearer_auth(ADMIN)
        .json(&incompatible)
        .send()
        .await?;
    assert_eq!(changed.status(), StatusCode::CONFLICT);
    let malformed = h2
        .post(format!("{ingress}/v1/streams/labels-source/ingest"))
        .bearer_auth(INGEST)
        .header("content-type", NDJSON)
        .header("x-partition-key", "service-a")
        .body(r#"{"id":"a","value":5}"#)
        .send()
        .await?;
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);

    let remaining = window_ms - control_plane::now_ms() % window_ms;
    if remaining < 9_500 {
        sleep(Duration::from_millis(remaining + 50)).await;
    }
    let first = br#"{"id":"a","value":2}
{"id":"a","value":3}
{"id":"a","value":-1}
"#;
    let second = br#"{"id":"a","value":7}"#.to_vec();
    deliver(
        &h2,
        &ingress,
        "aggregate",
        "first",
        NDJSON,
        "identity",
        first.to_vec(),
    )
    .await?;
    let first_state = eventually("durable incremental cursor", || async {
        let state = status(&http, &ingress, "aggregate").await?;
        Ok((state.compute_cursor == 3 && state.open_windows == 1).then_some(state))
    })
    .await?;
    let mut recorded = objects(&op, "aggregate/aggregate/").await?;
    assert_eq!(recorded.len(), 1);
    let first_object = recorded.pop().unwrap();
    let first_value = op.read(&first_object).await?;
    assert!(objects(&op, "checkpoint/").await?.is_empty());
    drop(compute);
    deliver(
        &h2,
        &ingress,
        "aggregate",
        "second",
        NDJSON,
        "identity",
        second.clone(),
    )
    .await?;
    let control = control_plane::Client::new(
        http.clone(),
        vec![format!("http://{}", addrs[0])],
        INTERNAL.to_owned(),
    );
    let claim = |token: &str| control_plane::Command::Claim {
        lane: control_plane::Lane::Compute,
        token: token.to_owned(),
        now: 0,
        renewable: true,
        batch: false,
    };
    let control_plane::Reply::Work(work) = control.write(claim("held-batch")).await? else {
        anyhow::bail!("expected work response");
    };
    let held = work.context("second batch should be claimable")?;
    http.post(format!("{ingress}/v1/pipelines/aggregate/rescale"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({"parallelism":4}))
        .send()
        .await?
        .error_for_status()?;
    let draining = status(&http, &ingress, "aggregate").await?;
    assert_eq!(draining.state, "rescaling");
    assert_eq!(draining.compute_parallelism, 1);
    assert_eq!(draining.parallelism, 4);
    assert!(matches!(
        control.write(claim("idle-slot")).await?,
        control_plane::Reply::Work(work) if work.is_none()
    ));
    assert!(matches!(
        control
            .write(control_plane::Command::Complete {
                work: (&held).into(),
                now: 0,
                success: false,
                checkpoint: None,
                state_limit: None,
                failure: None,
            })
            .await?,
        control_plane::Reply::Unit(Ok(()))
    ));
    let rescaled = eventually(
        "barrier activates after the last compute lease reports",
        || async {
            let state = status(&http, &ingress, "aggregate").await?;
            Ok((state.compute_parallelism == 4).then_some(state))
        },
    )
    .await?;
    assert!(rescaled.rescale_epoch > held.lease_id);
    assert_eq!(rescaled.compute_cursor, first_state.compute_cursor);
    let mut replacement = Process::start("warm", addrs[3], &s3, &control_urls)?;
    eventually("replacement registered its warm slots", || async {
        let (_, demand) = leader(&http, &addrs[..1]).await?;
        Ok(demand
            .lines()
            .any(|line| line == "rustflux_warm_slots 2")
            .then_some(()))
    })
    .await?;
    let continued = eventually(
        "replacement reads previous state and commits next generation",
        || async {
            let state = status(&http, &ingress, "aggregate").await?;
            Ok((state.compute_cursor == 4).then_some(state))
        },
    )
    .await?;
    assert_eq!(continued.next_fire_ts, first_state.next_fire_ts);

    let label = r#"{"id":"a","team":"green"}"#;
    let label_url = format!("{ingress}/v1/streams/join/ingest");
    let response = h2
        .post(&label_url)
        .bearer_auth(INGEST)
        .header("content-type", NDJSON)
        .header("x-input-source", "missing")
        .header("x-partition-key", "service-a")
        .body(label)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let denied = h2
        .post(format!("{ingress}/_ingest/join"))
        .bearer_auth(INGEST)
        .header("content-type", NDJSON)
        .body(label)
        .send()
        .await?;
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    deliver(
        &h2,
        &ingress,
        "metrics-source",
        "metrics",
        NDJSON,
        "identity",
        second,
    )
    .await?;
    deliver(
        &h2,
        &ingress,
        "labels-source",
        "labels",
        NDJSON,
        "identity",
        label.as_bytes().to_vec(),
    )
    .await?;
    assert_eq!(
        status(&http, &ingress, "metrics-source").await?.raw_cursor,
        0
    );
    assert_eq!(
        status(&http, &ingress, "labels-source").await?.raw_cursor,
        0
    );
    assert_eq!(status(&http, &ingress, "join").await?.high_watermark, 0);
    assert!(!objects(&op, "wal/").await?.is_empty());
    http.put(format!("{ingress}/v1/pipelines/labels-source"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({
            "shards":2,"parallelism":2,
            "raw":{"type":"object","prefix":"labels-migrated"}
        }))
        .send()
        .await?
        .error_for_status()?;
    let frozen_route = http
        .put(format!("{ingress}/v1/pipelines/join"))
        .bearer_auth(ADMIN)
        .json(&incompatible)
        .send()
        .await?;
    assert_eq!(frozen_route.status(), StatusCode::CONFLICT);
    let _raw = Process(
        Process::command("raw", addrs[4], &s3, &control_urls)
            .env("RUSTFLUX_INGEST_URL", &ingress)
            .spawn()?,
    );
    eventually(
        "source cursors advance after durable target acceptance",
        || async {
            let metrics = status(&http, &ingress, "metrics-source").await?;
            let labels = status(&http, &ingress, "labels-source").await?;
            let joined = status(&http, &ingress, "join").await?;
            Ok(
                (metrics.raw_cursor == 1 && labels.raw_cursor == 1 && joined.compute_cursor == 2)
                    .then_some(()),
            )
        },
    )
    .await?;

    s3.pg.execute(
        "DO $$ BEGIN
           IF (SELECT count(*) FROM rustflux_catalog_v1 WHERE kind=1 AND owner='join'
               AND field LIKE 'd:%' AND dedup_until < 18446744073709551615) <> 2 THEN
             RAISE EXCEPTION 'expected both relay receipts to have finite retention after acknowledgement';
           END IF;
         END $$",
    )?;
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(replacement.0.id().to_string())
            .status()?
            .success()
    );
    assert!(replacement.0.wait()?.success());
    let before_wake = status(&http, &ingress, "aggregate").await?;
    assert_eq!(before_wake.last_window_wake_ts, None);
    let (_, demand) = leader(&http, &addrs[..1]).await?;
    assert!(demand.lines().any(|line| line == "rustflux_warm_slots 0"));
    drop(control_process);
    let _control = Process::start("control", addrs[0], &s3, &control_urls)?;
    let awakened = eventually(
        "control replays timers and wakes the stream with zero compute workers",
        || async {
            let state = status(&http, &ingress, "aggregate").await?;
            Ok(state.last_window_wake_ts.is_some().then_some(state))
        },
    )
    .await?;
    assert!(awakened.last_window_wake_ts >= continued.next_fire_ts);
    assert_eq!(awakened.compute_target_slots, 1);
    assert_eq!(awakened.rescale_epoch, rescaled.rescale_epoch);
    let checkpoint = eventually(
        "published manifest captures the open incremental window",
        || async {
            let state = status(&http, &ingress, "aggregate").await?;
            Ok(state.checkpoint.filter(|manifest| {
                manifest.compute_cursor == 4 && manifest.next_fire_ts == continued.next_fire_ts
            }))
        },
    )
    .await?;
    let cut: control_plane::Manifest =
        control_plane::Manifest::decode(&op.read(&checkpoint.object).await?.to_vec())?;
    let window = cut
        .shards
        .values()
        .flat_map(|shard| shard.windows.values())
        .next()
        .context("manifest has no incremental window")?;
    let aggregate = window
        .aggregate
        .as_ref()
        .context("window has no state reference")?;
    assert_eq!(window.records, 4);
    assert_eq!(op.read(&aggregate.object).await?.len(), aggregate.bytes);
    let (_, demand) = leader(&http, &addrs[..1]).await?;
    assert!(
        demand
            .lines()
            .filter_map(|line| line.strip_prefix("rustflux_worker_demand{lane=\"compute\"} "))
            .any(|value| value.parse::<usize>().is_ok_and(|slots| slots > 0))
    );
    assert!(objects(&op, "sink/aggregates/aggregate/").await?.is_empty());
    let _compute = Process::start("compute", addrs[2], &s3, &control_urls)?;
    for (prefix, expected) in [
        (
            "sink/aggregates/aggregate/",
            serde_json::json!({"id":"a","events":3,"total":12}),
        ),
        (
            "sink/joined/join/",
            serde_json::json!({"team":"green","total":7}),
        ),
    ] {
        let key = eventually("stateful window output", || async {
            Ok(objects(&op, prefix).await?.pop())
        })
        .await?;
        let actual: serde_json::Value = serde_json::from_slice(&op.read(&key).await?.to_vec())?;
        assert_eq!(actual, expected);
    }
    eventually("WAL and window checkpoints are collected", || async {
        let empty = objects(&op, "wal/").await?.is_empty()
            && objects(&op, "checkpoint/").await?.is_empty()
            && objects(&op, "aggregate/").await?.is_empty();
        Ok(empty.then_some(()))
    })
    .await?;
    eventually("control acknowledges checkpoint deletion", || async {
        let reply = control
            .write(control_plane::Command::Collect { now: 0 })
            .await?;
        Ok(matches!(reply, control_plane::Reply::Garbage(keys) if keys.is_empty()).then_some(()))
    })
    .await?;
    op.write(&first_object, first_value).await?;
    eventually(
        "sweeper removes a retired object recreated by a late write",
        || async { Ok(objects(&op, "aggregate/").await?.is_empty().then_some(())) },
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn regrouped_window_inputs_preserve_staged_frames_and_per_batch_sql() -> Result<()> {
    use control_plane::{Command, Lane, Reply, Task, checkpoint_key};
    let s3 = S3::from_env()?;
    let store = s3.operator()?;
    let ports = (0..3)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let control_url = format!("http://{}", addrs[0]);
    let _node = Process::start("control", addrs[0], &s3, &control_url)?;
    let _ingest = Process::start("ingest", addrs[1], &s3, &control_url)?;
    let http = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let ingress = format!("http://{}", addrs[1]);
    let control =
        control_plane::Client::new(http.clone(), vec![control_url.clone()], INTERNAL.to_owned());
    let schema = serde_json::to_value(Schema::new(vec![Field::new("v", DataType::Int64, false)]))?;
    for name in ["staged", "folded"] {
        let mut cfg = serde_json::json!({"shards":1,"parallelism":1,"raw":null,"compute":{
            "schema":schema,"sink":{"type":"object","prefix":"results"},"window_ms":1000,
            "event_time":true,"sql":"SELECT SUM(v) AS result FROM input"
        }});
        if name == "folded" {
            cfg["compute"]["incremental"] = serde_json::json!({
                "partial_sql":"SELECT MAX(v) AS v FROM input",
                "merge_sql":"SELECT SUM(v) AS v FROM input"
            });
        }
        eventually("configure event-time window", || async {
            http.put(format!("{ingress}/v1/pipelines/{name}"))
                .bearer_auth(ADMIN)
                .json(&cfg)
                .send()
                .await?
                .error_for_status()?;
            Ok(Some(()))
        })
        .await?;
        for (i, body) in ["{\"v\":1}\n{\"v\":4}\n", "{\"v\":8}\n{\"v\":2}\n"]
            .into_iter()
            .enumerate()
        {
            let receipt: Receipt = http
                .post(format!("{ingress}/v1/streams/{name}/ingest"))
                .bearer_auth(INGEST)
                .header("content-type", NDJSON)
                .header("x-event-time-ms", "100")
                .header("x-idempotency-key", format!("input-{i}"))
                .body(body)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if name == "staged" && i == 0 {
                // A worker wrote the first checkpoint and disappeared before its control acknowledgement.
                let Reply::Work(work) = control
                    .write(Command::Claim {
                        lane: Lane::Compute,
                        token: "lost".into(),
                        now: 0,
                        renewable: true,
                        batch: true,
                    })
                    .await?
                else {
                    anyhow::bail!("no claim")
                };
                let work = work.context("no staging work")?;
                let Task::Compute { data, .. } = work.task else {
                    anyhow::bail!("expected compute input")
                };
                assert_eq!(data.receipt, receipt);
                let bytes = store
                    .read_with(&data.object)
                    .range(data.frame.offset..data.frame.offset + data.frame.length)
                    .await?;
                store
                    .write(&checkpoint_key(&receipt.batch_id), bytes)
                    .await?;
            }
        }
        http.post(format!("{ingress}/v1/streams/{name}/watermark"))
            .bearer_auth(ADMIN)
            .json(&serde_json::json!({"event_time_ms":1000}))
            .send()
            .await?
            .error_for_status()?;
    }
    let _worker = Process::start("compute", addrs[2], &s3, &control_url)?;
    for (name, result) in [("folded", 12), ("staged", 15)] {
        let key = eventually("window output after lease regrouping", || async {
            Ok(objects(&store, &format!("sink/results/{name}/"))
                .await?
                .pop())
        })
        .await?;
        let actual: serde_json::Value =
            serde_json::from_slice(&store.read(&key).await?.to_bytes())?;
        assert_eq!(actual, serde_json::json!({"result":result}), "{name}");
        assert_eq!(status(&http, &ingress, name).await?.compute_cursor, 4);
    }
    Ok(())
}
