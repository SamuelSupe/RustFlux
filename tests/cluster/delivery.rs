use std::sync::atomic::AtomicUsize;

use control_plane::{ComputeTarget, DeliveryFailure, DeliveryPhase, compute_id, window_id};
use serde_json::{Value, json};

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn reroutes_retired_sinks_preserving_receipts_and_output_bytes() -> Result<()> {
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
    let _raw = Process::start("raw", addrs[4], &storage, &members, None)?;
    let _compute = Process::start("compute", addrs[5], &storage, &members, None)?;
    let ingress = format!("http://{}", addrs[3]);
    let http = Client::builder().timeout(Duration::from_secs(6)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;

    let retired = Arc::new(RawSink::default());
    retired.ack_blocked.store(true, Ordering::Relaxed);
    let new = Arc::new(RawSink::default());
    new.hold_response.store(true, Ordering::Relaxed);
    let future = Arc::new(RawSink::default());
    let attempts = Arc::new(AtomicUsize::new(0));
    let receiver = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", receiver.local_addr()?);
    let old_handler = {
        let retired = retired.clone();
        let attempts = attempts.clone();
        move |headers: HeaderMap, body: Bytes| async move {
            attempts.fetch_add(1, Ordering::Relaxed);
            match raw_sink(State(retired), headers, body).await {
                StatusCode::SERVICE_UNAVAILABLE => StatusCode::GONE,
                other => other,
            }
        }
    };
    let sink = Router::new()
        .route("/old", post(old_handler))
        .route("/new", post(raw_sink))
        .route(
            "/future",
            post({
                let future = future.clone();
                move |headers, body| raw_sink(State(future), headers, body)
            }),
        )
        .with_state(new.clone());
    let _server = tokio::spawn(async move { axum::serve(receiver, sink).await });

    let old_sink = Sink::Http {
        url: format!("{endpoint}/old"),
    };
    let new_sink = Sink::Http {
        url: format!("{endpoint}/new"),
    };
    let object = Sink::Object {
        prefix: "results".into(),
    };
    let mut pipeline = Pipeline {
        shards: 1,
        parallelism: 1,
        autoscale: false,
        idle_suspend_ms: None,
        max_backlog_bytes: 64 * 1024 * 1024,
        window_budget: Default::default(),
        max_state_bytes: control_plane::default_state_bytes(),
        raw: Some(old_sink.clone()),
        compute: Some(Compute {
            schema: serde_json::to_value(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]))?,
            sink: object.clone(),
            sql: "SELECT value, RANDOM() AS sample FROM input".into(),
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
    let send = |stream: &'static str, key: &'static str, body: &'static str| {
        deliver(
            &h2,
            &ingress,
            stream,
            key,
            NDJSON,
            "identity",
            body.as_bytes().to_vec(),
        )
    };
    eventually("configure delivery pipeline", || async {
        configure("raw")
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    let payload = "{\"value\":1}\n{\"value\":2}\n";
    let first = send("raw", "first", payload).await?;
    let second = send("raw", "second", "{\"value\":3}\n").await?;
    let failure = delivery_failure(&http, &ingress, "raw").await?;
    assert_eq!(failure.target, ComputeTarget::Batch(first.seq_start));
    assert_eq!(failure.lane, control_plane::Lane::Raw);
    assert!(!failure.reason.contains(&endpoint));
    retired.hold_response.store(true, Ordering::Relaxed);
    let previous_attempts = attempts.load(Ordering::Relaxed);
    pipeline.raw = Some(Sink::Http {
        url: format!("{endpoint}/future"),
    });
    configure("raw")
        .json(&pipeline)
        .send()
        .await?
        .error_for_status()?;
    let tail = send("raw", "tail", "{\"value\":4}\n").await?;
    let blocked = eventually(
        "old route still blocks while compute and retry proceed",
        || async {
            let state = status(&http, &ingress, "raw").await?;
            Ok((state.compute_cursor == tail.seq_end
                && attempts.load(Ordering::Relaxed) > previous_attempts)
                .then_some(state))
        },
    )
    .await?;
    assert_eq!(
        (blocked.raw_cursor, blocked.high_watermark),
        (0, tail.seq_end)
    );
    assert!(new.messages.lock().unwrap().is_empty());
    assert!(future.messages.lock().unwrap().is_empty());

    let raw_reroute = format!(
        "{ingress}/v1/streams/raw/delivery-failures/raw/0/{}/reroute",
        failure.id
    );
    let action = || http.post(&raw_reroute).bearer_auth(ADMIN);
    let mut request = json!({
        "scope": {"type": "batches", "seq_start": first.seq_start, "seq_end": tail.seq_end},
        "sink": new_sink,
        "accept_duplicate_risk": true
    });
    assert_eq!(
        http.post(&raw_reroute)
            .bearer_auth(INGEST)
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    request["accept_duplicate_risk"] = json!(false);
    assert_eq!(
        action().json(&request).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    request["accept_duplicate_risk"] = json!(true);
    request["scope"]["seq_end"] = json!(first.seq_start);
    assert_eq!(
        action().json(&request).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    request["scope"]["seq_end"] = json!(tail.seq_end);
    let conflict = action().json(&request).send().await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert!(conflict.text().await?.contains("in flight"));
    retired.hold_response.store(false, Ordering::Relaxed);
    let result = eventually("reroute after the old attempt finishes", || async {
        let response = action().json(&request).send().await?;
        if response.status() == StatusCode::CONFLICT {
            return Ok(None);
        }
        Ok(Some(response.error_for_status()?.json::<Value>().await?))
    })
    .await?;
    assert_eq!(result, json!({"rerouted": 2}));
    let raw_id = format!("raw-{}", first.batch_id);
    eventually("new destination receives the old batch first", || async {
        let messages = new.messages.lock().unwrap();
        Ok((messages.get(&raw_id).map(Bytes::as_ref) == Some(payload.as_bytes())).then_some(()))
    })
    .await?;
    assert_eq!(new.messages.lock().unwrap().len(), 1);
    let old_leader = leader(&http, nodes).await?.0;
    drop(cluster[old_leader].take());
    let before_ack = eventually(
        "reroute survives leader loss while delivery is unacknowledged",
        || async {
            let value = action()
                .json(&request)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert_eq!(value, result);
            Ok(Some(status(&http, &ingress, "raw").await?))
        },
    )
    .await?;
    assert_eq!(
        (before_ack.raw_cursor, before_ack.compute_cursor),
        (0, tail.seq_end)
    );
    new.hold_response.store(false, Ordering::Relaxed);
    let after = eventually("raw clears both accepted deliveries", || async {
        let state = status(&http, &ingress, "raw").await?;
        Ok((state.raw_cursor == tail.seq_end).then_some(state))
    })
    .await?;
    assert_eq!(
        (after.high_watermark, after.compute_cursor),
        (tail.seq_end, tail.seq_end)
    );
    assert!(after.delivery_failures.is_empty());
    assert_eq!(send("raw", "first", payload).await?, first);
    assert_eq!(send("raw", "second", "{\"value\":3}\n").await?, second);
    assert_eq!(send("raw", "tail", "{\"value\":4}\n").await?, tail);
    assert_eq!(
        new.messages.lock().unwrap()[&format!("raw-{}", second.batch_id)],
        "{\"value\":3}\n"
    );
    assert_eq!(
        future.messages.lock().unwrap()[&format!("raw-{}", tail.batch_id)],
        "{\"value\":4}\n"
    );
    assert_eq!(new.messages.lock().unwrap().len(), 2);
    assert_eq!(future.messages.lock().unwrap().len(), 1);
    assert_eq!(retired.messages.lock().unwrap()[&raw_id], payload);

    pipeline.raw = None;
    for stream in ["compute-batch", "compute-window"] {
        let plan = pipeline.compute.as_mut().unwrap();
        plan.sink = old_sink.clone();
        plan.window_ms = (stream == "compute-window").then_some(100);
        configure(stream)
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        let receipt = send(stream, "compute-key", payload).await?;
        let failure = delivery_failure(&http, &ingress, stream).await?;
        assert_eq!(failure.lane, control_plane::Lane::Compute);
        let (id, scope) = match &failure.target {
            ComputeTarget::Batch(start) => {
                assert_eq!((*start, stream), (receipt.seq_start, "compute-batch"));
                (
                    compute_id(&receipt.batch_id),
                    json!({
                        "type": "batches", "seq_start": start, "seq_end": receipt.seq_end
                    }),
                )
            }
            ComputeTarget::Window(key) => {
                assert_eq!(stream, "compute-window");
                (
                    window_id(stream, 0, key),
                    json!({"type": "window", "key": key}),
                )
            }
        };
        let original = retired.messages.lock().unwrap()[&id].clone();
        let action = || {
            http.post(format!(
                "{ingress}/v1/streams/{stream}/delivery-failures/compute/0/{}/reroute",
                failure.id
            ))
            .bearer_auth(ADMIN)
        };
        let count = eventually("reroute compute output", || async {
            let response = action()
                .json(&json!({
                    "scope": scope, "sink": object, "accept_duplicate_risk": true
                }))
                .send()
                .await?;
            if response.status() == StatusCode::CONFLICT {
                return Ok(None);
            }
            Ok(Some(response.error_for_status()?.json::<Value>().await?))
        })
        .await?;
        assert_eq!(count, json!({"rerouted": 1}));
        eventually(
            "confirm rerouted compute output and release outbox",
            || async {
                let state = status(&http, &ingress, stream).await?;
                Ok((state.compute_cursor == receipt.seq_end
                    && state.raw_cursor == receipt.seq_end
                    && state.open_windows == 0
                    && state.compute_failures.is_empty()
                    && state.delivery_failures.is_empty()
                    && !store.exists(&format!("outbox/{id}")).await?)
                    .then_some(()))
            },
        )
        .await?;
        let key = format!("sink/results/{stream}/0/{id}");
        assert_eq!(store.read(&key).await?.to_bytes(), original);
        assert_eq!(send(stream, "compute-key", payload).await?, receipt);
    }
    Ok(())
}

async fn delivery_failure(http: &Client, ingress: &str, stream: &str) -> Result<DeliveryFailure> {
    eventually("delivery failure appears in status", || async {
        let state = status(http, ingress, stream).await?;
        Ok(state.delivery_failures.into_iter().find(|failure| {
            failure.reroutable
                && failure.delivery.phase == DeliveryPhase::Sending
                && failure.delivery.http_status == Some(410)
        }))
    })
    .await
}
