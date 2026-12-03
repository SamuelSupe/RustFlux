#[path = "raft_link.rs"]
mod raft_link;

use futures::{StreamExt, TryStreamExt, stream};

use super::{
    snapshot::{GROUP, bulk_pipeline, row, upload_group, verify_bulk_outputs},
    *,
};
use raft_link::Links;

const BACKLOG: usize = 12_288;
const TOTAL: usize = BACKLOG + GROUP;
const RAW_PREFIX: usize = 32;
const COMPUTED_PREFIX: usize = 64;
const NETWORK_OUTAGE: Duration = Duration::from_secs(2);

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires an S3-compatible test bucket"]
async fn catches_up_after_interrupting_a_large_raft_snapshot() -> Result<()> {
    let storage = S3::from_env()?;
    let store = storage.operator()?;
    let disk = tempfile::tempdir()?;
    let ports = (0..6)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addresses = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    let nodes = &addresses[..3];
    let links = Links::bind(nodes, &format!("snapshot-{}", TOTAL - 1)).await?;
    drop(ports);
    let members = links
        .addrs
        .iter()
        .enumerate()
        .map(|(i, addr)| format!("{}=http://{addr}", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let urls: Vec<_> = nodes.iter().map(|addr| format!("http://{addr}")).collect();
    let control_urls = urls.join(",");
    let start = |role, addr, control| {
        Ok::<_, anyhow::Error>(Process(
            Process::command(role, addr, &storage, &members, control)
                .env("RUSTFLUX_CONTROL_URLS", &control_urls)
                .env("RUSTFLUX_WORKER_SLOTS", "12")
                .spawn()?,
        ))
    };
    let paths: Vec<_> = (0..3)
        .map(|i| disk.path().join(format!("node-{i}.redb")))
        .collect();
    let start_node = |i: usize| start("control", nodes[i], Some((i + 1, paths[i].as_path())));
    let mut cluster = [
        Some(start_node(0)?),
        Some(start_node(1)?),
        Some(start_node(2)?),
    ];
    let _ingest = start("ingest", addresses[3], None)?;
    let ingress = format!("http://{}", addresses[3]);
    let http = Client::builder().timeout(Duration::from_secs(4)).build()?;
    let h2 = Client::builder()
        .timeout(Duration::from_secs(8))
        .http2_prior_knowledge()
        .build()?;
    let client = control_plane::Client::new(http.clone(), urls.clone(), INTERNAL.to_owned());
    let target =
        control_plane::Client::new(http.clone(), vec![urls[2].clone()], INTERNAL.to_owned());
    let sink = Arc::new(RawSink::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let sink_url = format!("http://{}/raw", listener.local_addr()?);
    let app = Router::new()
        .route("/raw", post(raw_sink))
        .with_state(sink.clone());
    let sink_task = tokio::spawn(async move { axum::serve(listener, app).await });
    let config = bulk_pipeline(&sink_url)?;
    eventually("configure a three-node snapshot workload", || async {
        http.put(format!("{ingress}/v1/pipelines/bulk"))
            .bearer_auth(ADMIN)
            .json(&config)
            .send()
            .await?
            .error_for_status()?;
        Ok(Some(()))
    })
    .await?;

    let mut seeded = Vec::new();
    let raw = start("raw", addresses[5], None)?;
    for group in 0..RAW_PREFIX / GROUP {
        seeded.extend(upload_group(&client, &store, group).await?);
    }
    eventually("deliver the initial raw prefix", || async {
        let state = status(&http, &ingress, "bulk").await?;
        Ok((state.raw_cursor == RAW_PREFIX as u64 && state.compute_cursor == 0).then_some(()))
    })
    .await?;
    drop(raw);

    let compute = start("compute", addresses[4], None)?;
    for group in RAW_PREFIX / GROUP..COMPUTED_PREFIX / GROUP {
        seeded.extend(upload_group(&client, &store, group).await?);
    }
    eventually(
        "advance the compute cursor while the raw cursor stays fixed",
        || async {
            let state = status(&http, &ingress, "bulk").await?;
            Ok((state.compute_cursor == COMPUTED_PREFIX as u64
                && state.raw_cursor == RAW_PREFIX as u64)
                .then_some(()))
        },
    )
    .await?;
    drop(compute);
    eventually("third node participates before falling behind", || async {
        Ok((links.trace().follower_commit >= COMPUTED_PREFIX as u64).then_some(()))
    })
    .await?;
    let original = seeded
        .iter()
        .find(|(row, _)| *row == 0)
        .map(|(_, receipt)| receipt)
        .context("missing snapshot receipt")?;
    drop(cluster[2].take());
    eventually("two nodes retain quorum", || async {
        Ok(Some(leader(&http, &nodes[..2]).await?))
    })
    .await?;

    let backlogged = stream::iter(COMPUTED_PREFIX / GROUP..BACKLOG / GROUP)
        .map(|group| {
            let (client, store) = (&client, &store);
            async move { upload_group(client, store, group).await }
        })
        .buffer_unordered(12)
        .try_collect::<Vec<_>>()
        .await?;
    // The remaining majority reaches its automatic snapshot threshold with both output pools stopped.
    sleep(Duration::from_secs(3)).await;
    let tail = upload_group(&client, &store, BACKLOG / GROUP).await?;
    let tail_index = eventually(
        "observe the last group commit on the healthy quorum",
        || async { Ok(links.trace().tail_index) },
    )
    .await?;
    let mut sequences: Vec<_> = seeded
        .iter()
        .chain(backlogged.iter().flatten())
        .chain(tail.iter())
        .map(|(_, receipt)| receipt.seq_end)
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=TOTAL as u64).collect::<Vec<_>>());
    let before = status(&http, &ingress, "bulk").await?;
    assert_eq!(
        (
            before.high_watermark,
            before.raw_cursor,
            before.compute_cursor
        ),
        (TOTAL as u64, RAW_PREFIX as u64, COMPUTED_PREFIX as u64)
    );
    assert!(before.raw_lag_bytes > before.compute_lag_bytes && before.compute_lag_bytes > 0);

    links.arm();
    let restored = start_node(2)?;
    let pid = restored.0.id();
    cluster[2] = Some(restored);
    let cut = eventually(
        "interrupt a snapshot after the follower accepted earlier chunks",
        || async { Ok(links.trace().cut) },
    )
    .await?;
    assert!(cut.index < tail_index);
    let peak_at_cut = peak_rss(pid)?;
    sleep((cut.at + NETWORK_OUTAGE).saturating_duration_since(Instant::now())).await;
    links.reconnect();
    let transfer = eventually(
        "follower installs a complete snapshot and acknowledges the committed tail",
        || async {
            let trace = links.trace();
            Ok(trace.caught_up.is_some().then_some(trace))
        },
    )
    .await
    .with_context(|| format!("last observed Raft transfer: {:?}", links.trace()))?;
    let restored_at = transfer
        .recovered_at
        .context("missing link recovery time")?;
    let installed = transfer
        .installed
        .context("missing snapshot acknowledgement")?;
    let caught_up = transfer
        .caught_up
        .context("missing committed-tail acknowledgement")?;
    let (resumed_offset, resumed_at) = transfer
        .resumed
        .context("missing first accepted offset on reconnect")?;
    let recovery_peak = peak_rss(pid)?;
    assert!(
        transfer.slow_chunk_acked,
        "slow snapshot chunk was not acknowledged"
    );
    ensure!(
        installed.bytes >= 8 * 1024 * 1024,
        "snapshot fixture is too small: {} bytes",
        installed.bytes
    );
    assert!(installed.index < tail_index);
    assert!(restored_at <= resumed_at && resumed_at <= installed.at && installed.at <= caught_up);
    eprintln!(
        "Raft snapshot transfer: {} bytes at index {}, cut at byte {}, outage {:?}, first accepted offset {} at {:?} after reconnect, snapshot installed {:?} after reconnect, committed tail {} acknowledged {:?} after reconnect, receiver peak {} KiB at cut and {} KiB after catch-up",
        installed.bytes,
        installed.index,
        cut.offset,
        restored_at.duration_since(cut.at),
        resumed_offset,
        resumed_at.duration_since(restored_at),
        installed.at.duration_since(restored_at),
        tail_index,
        caught_up.duration_since(restored_at),
        peak_at_cut,
        recovery_peak,
    );

    let (leader_index, _) = eventually("identify leader after recovery", || async {
        Ok(Some(leader(&http, nodes).await?))
    })
    .await?;
    if leader_index != 2 {
        links.let_recovered_node_stand_for_election();
        drop(cluster[leader_index].take());
    }
    let election_started = Instant::now();
    let after = eventually("query the recovered node as the elected leader", || async {
        let control_plane::ResponseBody::Status(state) = target
            .request(control_plane::Request::Status("bulk".to_owned()))
            .await?
        else {
            anyhow::bail!("unexpected control status reply");
        };
        Ok(*state)
    })
    .await?;
    eprintln!(
        "recovered node serves linearizable status as leader after {:?}",
        election_started.elapsed()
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
    for (value, recorded) in
        std::iter::once((0, original)).chain(tail.iter().map(|(value, receipt)| (*value, receipt)))
    {
        let replay = h2
            .post(format!("{ingress}/v1/streams/bulk/ingest"))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .header("x-idempotency-key", format!("snapshot-{value}"))
            .body(row(value))
            .send()
            .await?
            .error_for_status()?
            .json::<Receipt>()
            .await?;
        assert_eq!(&replay, recorded);
    }
    assert_eq!(
        status(&http, &ingress, "bulk").await?.high_watermark,
        TOTAL as u64
    );

    let _raw = start("raw", addresses[5], None)?;
    let _compute = start("compute", addresses[4], None)?;
    let drained_at = Instant::now();
    tokio::time::timeout(Duration::from_secs(240), async {
        loop {
            if let Ok(state) = status(&http, &ingress, "bulk").await
                && state.raw_cursor == TOTAL as u64
                && state.compute_cursor == TOTAL as u64
            {
                ensure!(
                    state.high_watermark == TOTAL as u64
                        && state.raw_lag_bytes == 0
                        && state.compute_lag_bytes == 0,
                    "wrong cursors or lag after replay"
                );
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("recovered leader did not drain the backlog")??;
    verify_bulk_outputs(&store, &sink, TOTAL).await?;
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            if objects(&store, "wal/").await?.is_empty() {
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .context("old WAL was not collected")??;
    eprintln!(
        "recovered leader verified {TOTAL} values per lane and WAL GC in {:?}",
        drained_at.elapsed()
    );
    sink_task.abort();
    Ok(())
}

fn peak_rss(pid: u32) -> Result<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|line| line.split_whitespace().next())
        .context("missing receiver peak RSS")?;
    Ok(peak.parse()?)
}
