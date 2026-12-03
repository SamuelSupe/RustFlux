use super::*;
use control_plane::ComputeTarget;
use serde_json::{Value, json};
use std::sync::atomic::AtomicUsize;

/// Keep accepted bytes across worker restarts. Hold the second response so the
/// first delivery is externally visible before Raft confirms the prefix.
#[derive(Default)]
struct Receiver {
    outputs: Mutex<BTreeMap<String, Bytes>>,
    first_attempts: AtomicUsize,
    mode: AtomicUsize,
}

async fn receive(
    State(receiver): State<Arc<Receiver>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let seq = headers["x-seq-start"].to_str().unwrap();
    let id = headers["idempotency-key"].to_str().unwrap().to_owned();
    {
        let mut seen = receiver.outputs.lock().unwrap();
        if let Some(prior) = seen.get(&id) {
            if prior != &body {
                return StatusCode::CONFLICT;
            }
        } else {
            seen.insert(id, body);
        }
    }
    if seq == "1" {
        receiver.first_attempts.fetch_add(1, Ordering::SeqCst);
    }
    if seq == "2" {
        while receiver.mode.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(20)).await;
        }
        if receiver.mode.load(Ordering::SeqCst) == 1 {
            return StatusCode::GONE;
        }
    }
    StatusCode::NO_CONTENT
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an S3-compatible test bucket"]
async fn killed_worker_replays_unconfirmed_prefix_and_only_advances_to_first_failure() -> Result<()>
{
    let storage = S3::from_env()?;
    let disk = tempfile::tempdir()?;
    let reserved = (0..6)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = reserved
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(reserved);
    let members = addrs[..3]
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{}=http://{a}", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let _cluster = (0..3)
        .map(|i| {
            Process::start(
                "control",
                addrs[i],
                &storage,
                &members,
                Some((i + 1, &disk.path().join(format!("{i}.redb")))),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let _ingest = Process::start("ingest", addrs[3], &storage, &members, None)?;
    let _raw = Process::start("raw", addrs[4], &storage, &members, None)?;
    let start_compute = || Process::start("compute", addrs[5], &storage, &members, None);
    let ingress = format!("http://{}", addrs[3]);
    let http = Client::builder().timeout(Duration::from_secs(8)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let sink = format!("http://{}/", listener.local_addr()?);
    let receiver = Arc::new(Receiver::default());
    let router = Router::new()
        .route("/", post(receive))
        .with_state(receiver.clone());
    let _server = tokio::spawn(async move { axum::serve(listener, router).await });
    let schema = serde_json::to_value(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))?;
    let pipeline = json!({"shards":1, "parallelism":1, "raw":{"type":"object","prefix":"raw"},
        "compute":{"schema":schema,"stages":[{"name":"stage_input","sql":"SELECT value FROM input"}],
        "sql":"SELECT value, RANDOM() AS sample FROM stage_input","sink":{"type":"http","url":sink}}});
    eventually("configure prefix test", || async {
        http.put(format!("{ingress}/v1/pipelines/seq"))
            .bearer_auth(ADMIN)
            .json(&pipeline)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;
    let mut receipts = Vec::new();
    for value in 1..=4 {
        receipts.push(
            deliver(
                &h2,
                &ingress,
                "seq",
                &value.to_string(),
                NDJSON,
                "identity",
                json!({"value":value}).to_string().into_bytes(),
            )
            .await?,
        );
    }
    let worker = start_compute()?;
    eventually(
        "worker reached second delivery before confirming its lease",
        || async {
            let state = status(&http, &ingress, "seq").await?;
            Ok((receiver.outputs.lock().unwrap().len() == 2
                && state.raw_cursor == 4
                && state.compute_cursor == 0)
                .then_some(()))
        },
    )
    .await?;
    drop(worker);
    receiver.mode.store(1, Ordering::SeqCst);
    let _replacement = start_compute()?;
    eventually(
        "replacement committed only the first successful batch",
        || async {
            let state = status(&http, &ingress, "seq").await?;
            Ok((state.compute_cursor == 1
                && state.delivery_failures.iter().any(|f| {
                    f.target == ComputeTarget::Batch(2) && f.delivery.http_status == Some(410)
                }))
            .then_some(()))
        },
    )
    .await?;
    assert_eq!(receiver.first_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(receiver.outputs.lock().unwrap().len(), 2);
    receiver.mode.store(2, Ordering::SeqCst);
    eventually("all deliveries and cursors caught up", || async {
        let state = status(&http, &ingress, "seq").await?;
        Ok((state.compute_cursor == 4
            && state.raw_cursor == 4
            && state.pending_batches == 0
            && state.delivery_failures.is_empty())
        .then_some(()))
    })
    .await?;
    for (i, receipt) in receipts.iter().enumerate() {
        let value = i + 1;
        let id = control_plane::compute_id(&receipt.batch_id);
        let row: Value = serde_json::from_slice(&receiver.outputs.lock().unwrap()[&id])?;
        assert_eq!(row["value"], value);
        let replay = deliver(
            &h2,
            &ingress,
            "seq",
            &value.to_string(),
            NDJSON,
            "identity",
            json!({"value":value}).to_string().into_bytes(),
        )
        .await?;
        assert_eq!(&replay, receipt);
    }
    Ok(())
}
