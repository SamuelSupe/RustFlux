use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn checkpoint_budget_can_be_raised_for_an_already_accepted_window() -> Result<()> {
    let s3 = S3::from_env()?;
    let op = s3.operator()?;
    let disks = tempfile::tempdir()?;
    let addresses = (0..4)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let [control_addr, ingest_addr, compute_addr, raw_addr]: [SocketAddr; 4] = addresses
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?
        .try_into()
        .expect("four addresses");
    drop(addresses);
    let members = format!("1=http://{control_addr}");
    let start_control = || {
        Process::start(
            "control",
            control_addr,
            &s3,
            &members,
            Some((1, &disks.path().join("control.redb"))),
        )
    };
    let control = start_control()?;
    let _ingest = Process::start("ingest", ingest_addr, &s3, &members, None)?;
    let _compute = Process::start("compute", compute_addr, &s3, &members, None)?;
    let _raw = Process::start("raw", raw_addr, &s3, &members, None)?;
    let ingress = format!("http://{ingest_addr}");
    let http = Client::builder().timeout(Duration::from_secs(4)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;

    let name = "cardinality";
    let config_url = format!("{ingress}/v1/pipelines/{name}");
    let window_ms = 12_000;
    let schema = serde_json::to_value(Schema::new(vec![Field::new("id", DataType::Utf8, false)]))?;
    let mut config = serde_json::json!({
        "shards": 1, "parallelism": 1, "max_state_bytes": control_plane::MIN_STATE_BYTES,
        "raw": {"type":"object","prefix":"raw"},
        "compute": {
            "sink": {"type":"object","prefix":"counts"},
            "schema": schema, "window_ms": window_ms,
            "incremental": {
                "partial_sql": "SELECT id, count(*) AS events FROM input GROUP BY id",
                "merge_sql": "SELECT id, sum(events) AS events FROM input GROUP BY id"
            },
            "sql": "SELECT count(*) AS groups, sum(events) AS events FROM input"
        }
    });
    eventually("configure limited checkpoint budget", || async {
        http.put(&config_url)
            .bearer_auth(ADMIN)
            .json(&config)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;

    let remaining = window_ms - control_plane::now_ms() % window_ms;
    if remaining < 8_000 {
        sleep(Duration::from_millis(remaining + 60)).await;
    }
    deliver(
        &h2,
        &ingress,
        name,
        "first",
        NDJSON,
        "identity",
        b"{\"id\":\"prior\"}\n".to_vec(),
    )
    .await?;
    let before = eventually("base generation committed", || async {
        let state = status(&http, &ingress, name).await?;
        Ok((state.compute_cursor == 1 && state.open_windows == 1).then_some(state))
    })
    .await?;

    let mut payload = Vec::new();
    for index in 0..18_000 {
        serde_json::to_writer(
            &mut payload,
            &serde_json::json!({"id":format!("{index:05}{}", "x".repeat(70))}),
        )?;
        payload.push(b'\n');
    }
    serde_json::to_writer(
        &mut payload,
        &serde_json::json!({"id":"x".repeat(1_200_000)}),
    )?;
    payload.push(b'\n');
    let accepted = deliver(&h2, &ingress, name, "large", NDJSON, "identity", payload).await?;
    assert_eq!(accepted.record_count, 18_001);
    let blocked = eventually(
        "budget failure is recorded and raw output advances",
        || async {
            let state = status(&http, &ingress, name).await?;
            Ok(
                (!state.compute_blocked.is_empty() && state.raw_cursor == accepted.seq_end)
                    .then_some(state),
            )
        },
    )
    .await?;
    assert_eq!(blocked.state, "blocked");
    assert_eq!(blocked.compute_cursor, before.compute_cursor);
    assert_eq!(blocked.compute_target_slots, 0);
    assert_eq!(blocked.next_fire_ts, before.next_fire_ts);
    assert_eq!(blocked.compute_blocked[0].seq_start, accepted.seq_start);
    assert!(
        blocked.compute_blocked[0].limit.observed_bytes
            > blocked.compute_blocked[0].limit.limit_bytes
    );
    assert!(blocked.wal_backlog_bytes > 0);

    drop(control);
    let _control = start_control()?;
    eventually("the block and WAL survive control restart", || async {
        let state = status(&http, &ingress, name).await?;
        Ok((state.compute_blocked.len() == 1 && state.compute_cursor == 1).then_some(()))
    })
    .await?;

    config["max_state_bytes"] = control_plane::default_state_bytes().into();
    let changed: control_plane::PipelineView = http
        .put(&config_url)
        .bearer_auth(ADMIN)
        .json(&config)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(changed.revision, before.revision);
    let recovered = eventually(
        "raising the budget publishes the same window's next generation",
        || async {
            let state = status(&http, &ingress, name).await?;
            Ok(
                (state.compute_cursor == accepted.seq_end && state.compute_blocked.is_empty())
                    .then_some(state),
            )
        },
    )
    .await?;
    assert_eq!(
        recovered.max_state_bytes,
        control_plane::default_state_bytes()
    );
    let generations = objects(&op, "aggregate/cardinality/").await?;
    let large = futures::future::try_join_all(generations.iter().map(|key| op.stat(key)))
        .await?
        .iter()
        .any(|meta| meta.content_length() > control_plane::MIN_STATE_BYTES as u64);
    assert!(
        large,
        "the resumed generation should use multiple IPC chunks"
    );

    let result = eventually("resumed window publishes the full aggregate", || async {
        Ok(objects(&op, "sink/counts/cardinality/").await?.pop())
    })
    .await?;
    let json: serde_json::Value = serde_json::from_slice(&op.read(&result).await?.to_vec())?;
    assert_eq!(json, serde_json::json!({"groups":18_002,"events":18_002}));
    eventually(
        "checkpoint and WAL are reclaimed after recovery",
        || async {
            Ok((objects(&op, "aggregate/").await?.is_empty()
                && objects(&op, "wal/").await?.is_empty())
            .then_some(()))
        },
    )
    .await?;
    Ok(())
}
