use super::*;
use reqwest::Url;

pub(super) struct Databases {
    admin: Url,
    names: Vec<String>,
}

impl Databases {
    pub(super) fn new() -> Result<Self> {
        let mut dbs = Self {
            admin: Url::parse(&std::env::var("RUSTFLUX_TEST_PG_URL")?)?,
            names: Vec::new(),
        };
        for _ in 0..2 {
            let name = format!("rf_test_{}", Uuid::now_v7().simple());
            let status = dbs.psql(&format!("CREATE DATABASE {name}"))?;
            ensure!(status.success(), "cannot create isolated test database");
            dbs.names.push(name);
        }
        Ok(dbs)
    }

    fn psql(&self, sql: &str) -> std::io::Result<std::process::ExitStatus> {
        self.command(self.admin.clone()).args(["-c", sql]).status()
    }

    fn command(&self, mut url: Url) -> Command {
        let mut cmd = Command::new("psql");
        if let Some(secret) = url.password() {
            cmd.env(
                "PGPASSWORD",
                percent_encoding::percent_decode_str(secret)
                    .decode_utf8_lossy()
                    .as_ref(),
            );
            url.set_password(None).expect("postgres URL");
        }
        cmd.arg("-d")
            .arg(url.as_str())
            .args(["-XqAt", "-v", "ON_ERROR_STOP=1"]);
        cmd
    }

    pub(super) fn execute(&self, sql: &str) -> Result<()> {
        let status = self
            .command(Url::parse(&self.url(false))?)
            .args(["-c", sql])
            .status()?;
        ensure!(status.success(), "catalog fixture failed");
        Ok(())
    }

    pub(super) fn hold_lock(&self, statement: &str) -> Result<Process> {
        use std::io::{BufRead, BufReader, Write};
        let mut child = Process(
            self.command(Url::parse(&self.url(false))?)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let stdin = child.0.stdin.as_mut().unwrap();
        writeln!(stdin, "BEGIN; {statement};")?;
        writeln!(stdin, r"\echo LOCKED")?;
        stdin.flush()?;
        let stdout = BufReader::new(child.0.stdout.take().unwrap());
        for line in stdout.lines() {
            if line? == "LOCKED" {
                return Ok(child);
            }
        }
        anyhow::bail!("failed to take the stream lock")
    }

    pub(super) fn url(&self, fresh: bool) -> String {
        let mut url = self.admin.clone();
        url.set_path(&self.names[usize::from(fresh)]);
        url.into()
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn watermark_update_does_not_wait_for_another_stream_commit() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Problem, Reply, Request, ResponseBody};
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    let pipeline = serde_json::from_value(serde_json::json!({
        "shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"}
    }))?;
    assert!(matches!(
        control.request(Request::Write(Cmd::Configure {
            stream: "event".into(), pipeline: Box::new(pipeline), now: None, check_pending_routes: true
        })).await?,
        ResponseBody::Write(Reply::Pipeline(reply)) if reply.is_ok()
    ));
    let gate = dbs.hold_lock("SELECT pg_advisory_xact_lock_shared(76439912021001); SELECT pg_advisory_xact_lock(764399, hashtext('other'))")?;
    let watermark = |event_time_ms| {
        control.request(Request::Write(Cmd::AdvanceWatermark {
            stream: "event".into(),
            event_time_ms,
            now: 0,
        }))
    };
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), watermark(10)).await??,
        ResponseBody::Write(Reply::Unit(Ok(())))
    ));
    drop(gate);
    assert!(matches!(
        watermark(9).await?,
        ResponseBody::Write(Reply::Unit(Err(Problem::Conflict)))
    ));
    Ok(())
}

impl Drop for Databases {
    fn drop(&mut self) {
        for name in &self.names {
            let _ = self.psql(&format!("DROP DATABASE {name} WITH (FORCE)"));
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL and an S3-compatible test bucket"]
async fn all_mode_keeps_the_existing_postgres_catalog() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Reply, Request, ResponseBody};

    let s3 = S3::from_env()?;
    let pg_url = s3.pg.url(false);
    let control = Control::open_postgres(&pg_url).await?;
    let pipeline = serde_json::from_value(serde_json::json!({
        "shards": 1, "parallelism": 1, "raw": {"type": "object", "prefix": "raw"}
    }))?;
    assert!(matches!(
        control.request(Request::Write(Cmd::Configure {
            stream: "existing".into(), pipeline: Box::new(pipeline), now: None,
            check_pending_routes: true,
        })).await?,
        ResponseBody::Write(Reply::Pipeline(result)) if result.is_ok()
    ));

    let addr = ReservePort::bind("127.0.0.1:0")?.local_addr()?;
    let ingress = format!("http://{addr}");
    let meta = tempfile::tempdir()?;
    let _all = Process(
        Process::command("all", addr, &s3, &ingress)
            .env("RUSTFLUX_POSTGRES_URL", pg_url)
            .env("RUSTFLUX_META_DIR", meta.path())
            .spawn()?,
    );
    let http = Client::builder().timeout(Duration::from_secs(2)).build()?;
    eventually(
        "serve the existing PostgreSQL pipeline from all mode",
        || async { Ok(Some(status(&http, &ingress, "existing").await?)) },
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires PostgreSQL and an S3-compatible test bucket"]
async fn stalled_stream_commit_keeps_other_stream_writable() -> Result<()> {
    let s3 = S3::from_env()?;
    let store = s3.operator()?;
    let ports = (0..4)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addrs = ports
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(ports);
    let control_urls = format!("http://{},http://{}", addrs[0], addrs[1]);
    let _first = Process::start("control", addrs[0], &s3, &control_urls)?;
    let _second = Process::start("control", addrs[1], &s3, &control_urls)?;
    let _ingest1 = Process::start("ingest", addrs[2], &s3, &format!("http://{}", addrs[0]))?;
    let _ingest2 = Process::start("ingest", addrs[3], &s3, &format!("http://{}", addrs[1]))?;
    let http = Client::builder()
        .http2_prior_knowledge()
        .timeout(Duration::from_secs(10))
        .build()?;
    let ingress = format!("http://{}", addrs[2]);
    let other = format!("http://{}", addrs[3]);
    for name in ["held", "free"] {
        eventually("configure stream",|| async {
            let res=http.put(format!("{ingress}/v1/pipelines/{name}")).bearer_auth(ADMIN)
                .json(&serde_json::json!({"shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"}})).send().await?;
            Ok(res.status().is_success().then_some(()))
        }).await?;
    }
    let lock = s3
        .pg
        .hold_lock("SELECT pg_advisory_xact_lock(764399,hashtext('held'))")?;
    let body = b"{\"v\":1}".to_vec();
    let pending = tokio::spawn({
        let (client, ingress, bytes) = (http.clone(), ingress.clone(), body.clone());
        async move { deliver(&client, &ingress, "held", "id", NDJSON, "identity", bytes).await }
    });
    eventually("WAL uploaded before metadata commit", || async {
        Ok((!objects(&store, "wal/").await?.is_empty()).then_some(()))
    })
    .await?;
    let free = deliver(
        &http,
        &other,
        "free",
        "id",
        NDJSON,
        "identity",
        body.clone(),
    )
    .await?;
    assert_eq!((free.seq_start, free.seq_end), (1, 1));
    assert_eq!(status(&http, &other, "held").await?.high_watermark, 0);
    assert!(!pending.is_finished());
    drop(lock);
    let held = pending.await??;
    assert_eq!((held.seq_start, held.seq_end), (1, 1));
    assert_eq!(
        deliver(&http, &other, "held", "id", NDJSON, "identity", body).await?,
        held
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires PostgreSQL and an S3-compatible test bucket"]
async fn keyless_ingress_rechecks_a_cached_schema_rejected_by_another_revision() -> Result<()> {
    let s3 = S3::from_env()?;
    let addresses = (0..3)
        .map(|_| ReservePort::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let ports = addresses
        .iter()
        .map(ReservePort::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(addresses);
    let control = format!("http://{}", ports[0]);
    let _control = Process::start("control", ports[0], &s3, &control)?;
    let _config_ingress = Process::start("ingest", ports[1], &s3, &control)?;
    let _cached_ingress = Process::start("ingest", ports[2], &s3, &control)?;
    let http = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let configure = |kind| {
        http.put(format!("http://{}/v1/pipelines/revised", ports[1]))
            .bearer_auth(ADMIN)
            .json(&serde_json::json!({
                "shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"},
                "compute":{"sink":{"type":"object","prefix":"computed"},
                    "schema":Schema::new(vec![Field::new("v",kind,false)]),"sql":"SELECT v FROM input"}
            }))
    };
    eventually("initial pipeline is online", || async {
        Ok(configure(DataType::Int64)
            .send()
            .await?
            .status()
            .is_success()
            .then_some(()))
    })
    .await?;
    let send = |body: &'static str| {
        http.post(format!("http://{}/v1/streams/revised/ingest", ports[2]))
            .bearer_auth(INGEST)
            .header("content-type", NDJSON)
            .body(body)
    };
    eventually("second ingress online", || async {
        let response = http
            .get(format!("http://{}/healthz", ports[2]))
            .send()
            .await?;
        Ok(response.status().is_success().then_some(()))
    })
    .await?;
    let first: Receipt = send(r#"{"v":1}"#)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(first.seq_end, 1);
    configure(DataType::Utf8).send().await?.error_for_status()?;
    let second: Receipt = send(r#"{"v":"new"}"#)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(second.seq_start, 2);
    assert_eq!(
        send(r#"{"v":1}"#).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    let state = status(&http, &format!("http://{}", ports[1]), "revised").await?;
    assert_eq!(
        (state.high_watermark, state.raw_cursor, state.compute_cursor),
        (2, 0, 0)
    );
    Ok(())
}

fn raw_part(name: &str, offset: u64) -> control_plane::Part {
    control_plane::Part {
        stream: name.into(),
        revision: 1,
        shard: 0,
        batch_id: name.into(),
        idem: Some(name.into()),
        digest: [0; 32],
        records: 1,
        content_type: NDJSON.into(),
        schema_version: None,
        source: None,
        partition: None,
        event_time_ms: None,
        relay: None,
        frame: wal_format::Frame {
            offset,
            length: 1,
            original_len: 1,
            sha256: [0; 32],
        },
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn shared_wal_outlives_the_first_stream_and_group_receipts_outlive_gc() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Lane, Problem, Reply};
    let dbs = Databases::new()?;
    let backend = Control::open_postgres(&dbs.url(false)).await?;
    let local = "http://local".to_owned();
    let mut client =
        control_plane::Client::new(Client::new(), vec![local.clone()], INTERNAL.into());
    client.use_local(local, backend);
    let object = format!("wal/{}", Uuid::now_v7());
    let mut parts = Vec::new();
    for (i, name) in ["left", "right"].into_iter().enumerate() {
        let pipeline = serde_json::from_value(serde_json::json!({
            "shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"}
        }))?;
        let reply = client
            .write(Cmd::Configure {
                stream: name.into(),
                pipeline: Box::new(pipeline),
                now: None,
                check_pending_routes: true,
            })
            .await?;
        assert!(matches!(reply, Reply::Pipeline(v) if v.is_ok()));
        let mut part = raw_part(name, 8 + i as u64);
        part.idem = Some("same-key".into());
        part.digest = [i as u8; 32];
        parts.push(part);
    }
    let reply = client
        .write(Cmd::Prepare {
            object: object.clone(),
            now: 0,
        })
        .await?;
    assert!(matches!(reply, Reply::Unit(Ok(()))));
    let commit = Cmd::Commit {
        object: object.clone(),
        parts: parts.clone(),
        now: 0,
        limits: Default::default(),
    };
    let Reply::Commit(Ok(receipts)) = client.write(commit.clone()).await? else {
        anyhow::bail!("group commit failed")
    };
    assert_eq!(receipts.len(), 2);
    for (i, name) in ["left", "right"].into_iter().enumerate() {
        assert_eq!(receipts[i].as_ref().unwrap().stream_id, name);
        let unrelated = dbs.hold_lock(
            "SELECT pg_advisory_xact_lock(764399, hashtext('unrelated'));
             SELECT pg_advisory_xact_lock_shared(76439912021001)",
        )?;
        let claim = Cmd::Claim {
            lane: Lane::Raw,
            token: "worker".into(),
            now: 0,
            renewable: true,
            batch: true,
        };
        let Reply::Work(first) =
            tokio::time::timeout(Duration::from_secs(3), client.write(claim.clone())).await??
        else {
            anyhow::bail!("expected work")
        };
        let work = first.context("missing lease")?;
        assert_eq!(work.stream, name);
        let mut stale = control_plane::WorkId::from(&work);
        stale.lease_id += 1;
        assert!(matches!(
            client
                .write(Cmd::Renew {
                    work: stale,
                    now: 0
                })
                .await?,
            Reply::Unit(Err(Problem::Expired))
        ));
        assert!(matches!(
            client
                .write(Cmd::Renew {
                    work: (&work).into(),
                    now: u64::MAX
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        let Reply::Work(replay) = client.write(claim).await? else {
            anyhow::bail!("expected lease replay")
        };
        assert_eq!(
            replay.context("missing lease replay")?.lease_id,
            work.lease_id
        );
        let done = Cmd::Complete {
            work: (&work).into(),
            now: 0,
            success: true,
            checkpoint: None,
            state_limit: None,
            failure: None,
        };
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(3), client.write(done.clone())).await??,
            Reply::Unit(Ok(()))
        ));
        assert!(matches!(
            client.write(done).await?,
            Reply::Unit(Err(Problem::Expired))
        ));
        drop(unrelated);
        let Reply::Garbage(keys) = client.write(Cmd::Collect { now: 0 }).await? else {
            anyhow::bail!("expected GC candidates")
        };
        if i == 0 {
            assert!(keys.is_empty());
        } else {
            assert_eq!(keys, vec![object.clone()]);
        }
    }
    // The same retired WAL may still be pinned by two independent quarantine records.
    for (i, name) in ["left", "right"].iter().enumerate() {
        let input = serde_json::json!({"failure":{"id":1,"shard":0,"target":{"Batch":1},"failed_at":1,"reason":"bad row","requires_action":true},
            "isolated_at":1,"input":{"type":"batch","data":{"object":object,"frame":raw_part(name,8).frame,
            "content_type":NDJSON,"schema_version":null,"receipt":receipts[i].as_ref().unwrap()}}});
        dbs.execute(&format!("INSERT INTO rustflux_catalog_v1(kind,owner,field,body) VALUES(1,'{name}','i:1',convert_to('{input}','UTF8'))"))?;
    }
    // The previous page ended at the pinned WAL. Its lower neighbor is free after wraparound.
    let unpinned = format!("wal/{}", Uuid::nil());
    dbs.execute(&format!(
        "INSERT INTO rustflux_catalog_v1(kind,owner,field,body)
         VALUES(2,'{unpinned}','object',convert_to(json_build_object('garbage',true)::text,'UTF8'))"
    ))?;
    assert!(
        matches!(client.write(Cmd::Collect {now:0}).await?, Reply::Garbage(keys) if keys==[unpinned.clone()])
    );
    assert!(matches!(
        client
            .write(Cmd::Deleted {
                objects: vec![unpinned]
            })
            .await?,
        Reply::Unit(Ok(()))
    ));
    for name in ["left", "right"] {
        assert!(
            matches!(client.write(Cmd::Collect {now:0}).await?, Reply::Garbage(keys) if keys.is_empty())
        );
        assert!(
            matches!(client.request(control_plane::Request::CheckpointOrphans(vec![object.clone()])).await?,
            control_plane::ResponseBody::CheckpointOrphans(keys) if keys.is_empty())
        );
        dbs.execute(&format!(
            "DELETE FROM rustflux_catalog_v1 WHERE kind=1 AND owner='{name}' AND field='i:1'"
        ))?;
    }
    assert!(
        matches!(client.write(Cmd::Collect {now:0}).await?, Reply::Garbage(keys) if keys==[object.clone()])
    );
    assert!(matches!(
        client
            .write(Cmd::Deleted {
                objects: vec![object]
            })
            .await?,
        Reply::Unit(Ok(()))
    ));
    let Reply::Commit(Ok(replayed)) = client.write(commit).await? else {
        anyhow::bail!("lost receipt after GC")
    };
    assert_eq!(replayed, receipts);
    // A retry in a different WAL must find both stream-specific receipts,
    // without relying on the original object's group receipt.
    let retry = format!("wal/{}", Uuid::now_v7());
    assert!(matches!(
        client
            .write(Cmd::Prepare {
                object: retry.clone(),
                now: 0
            })
            .await?,
        Reply::Unit(Ok(()))
    ));
    let Reply::Commit(Ok(repacked)) = client
        .write(Cmd::Commit {
            object: retry,
            parts,
            now: 0,
            limits: Default::default(),
        })
        .await?
    else {
        anyhow::bail!("retry in a new WAL failed")
    };
    assert_eq!(repacked, receipts);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn source_ack_refreshes_a_suspended_relay_destination() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Lane, RelayOrigin, Reply, relay_key};
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    let local = "http://local".to_owned();
    let mut client =
        control_plane::Client::new(Client::new(), vec![local.clone()], INTERNAL.into());
    client.use_local(local, control.clone());
    let target = serde_json::json!({
        "shards":1,"parallelism":1,"idle_suspend_ms":1,
        "compute":{"schema":{"fields":[]},"sink":{"type":"object","prefix":"out"},
                   "sql":"SELECT count(*) FROM input","window_ms":86400000}
    });
    let source = serde_json::json!({
        "shards":1,"parallelism":1,"raw":{"type":"stream","stream":"target","input":"input"}
    });
    for (name, config) in [("target", target), ("source", source)] {
        let reply = client
            .write(Cmd::Configure {
                stream: name.into(),
                pipeline: serde_json::from_value(config)?,
                now: Some(0),
                check_pending_routes: true,
            })
            .await?;
        assert!(matches!(reply, Reply::Pipeline(p) if p.is_ok()));
    }
    let mut source = raw_part("source", 8);
    source.partition = Some("k".into());
    let key = relay_key(&source.batch_id);
    let mut target = raw_part("target", 8);
    target.partition = source.partition.clone();
    target.idem = Some(key.clone());
    target.relay = Some(RelayOrigin {
        stream: source.stream.clone(),
        shard: 0,
        seq_start: 1,
        batch_id: source.batch_id.clone(),
    });
    for part in [source, target] {
        let object = format!("wal/{}", Uuid::now_v7());
        let prepare = Cmd::Prepare {
            object: object.clone(),
            now: 0,
        };
        assert!(matches!(client.write(prepare).await?, Reply::Unit(Ok(()))));
        let commit = Cmd::Commit {
            object,
            parts: vec![part],
            now: 0,
            limits: Default::default(),
        };
        assert!(matches!(client.write(commit).await?, Reply::Commit(Ok(r)) if r[0].is_ok()));
    }
    let finish = async |lane| -> Result<()> {
        let claim = Cmd::Claim {
            lane,
            token: "worker".into(),
            now: 0,
            renewable: true,
            batch: true,
        };
        let Reply::Work(work) = client.write(claim).await? else {
            anyhow::bail!("expected work")
        };
        let work = work.context("missing lease")?;
        let done = Cmd::Complete {
            work: (&work).into(),
            now: 0,
            success: true,
            checkpoint: None,
            state_limit: None,
            failure: None,
        };
        assert!(matches!(client.write(done).await?, Reply::Unit(Ok(()))));
        Ok(())
    };
    finish(Lane::Compute).await?;
    client.write(Cmd::Reconcile { now: 0 }).await?;
    sleep(Duration::from_millis(3)).await;
    client.write(Cmd::Reconcile { now: 0 }).await?;
    control.checkpoint_barrier().await?;
    let cut = control
        .pending_manifest("target")
        .await?
        .context("missing final cut")?;
    assert_eq!(cut.recovery.as_ref().unwrap().dedup[&key].until, u64::MAX);
    let publish = Cmd::PublishManifest {
        stream: "target".into(),
        epoch: cut.epoch,
        sha256: [1; 32],
    };
    assert!(matches!(client.write(publish).await?, Reply::Unit(Ok(()))));

    finish(Lane::Raw).await?;
    control.checkpoint_barrier().await?;
    let next = control
        .pending_manifest("target")
        .await?
        .context("stale relay receipt")?;
    assert!(next.epoch > cut.epoch);
    let until = next.recovery.as_ref().unwrap().dedup[&key].until;
    assert!((next.captured_at..u64::MAX).contains(&until));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn batch_projection_preserves_queue_tails_after_index_backfill() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Lane, Reply, Request, ResponseBody, Task};
    let dbs = Databases::new()?;
    let mut control = Control::open_postgres(&dbs.url(false)).await?;
    let local = "http://local".to_owned();
    let mut client =
        control_plane::Client::new(Client::new(), vec![local.clone()], INTERNAL.into());
    client.use_local(local.clone(), control.clone());
    let mut commits = Vec::new();
    let bytes = |n: u64| n * (n + 1) / 2;
    for (revision, start, end, sql) in [(1, 1, 40, "SELECT 11"), (2, 41, 65, "SELECT 23")] {
        let pipeline = serde_json::from_value(serde_json::json!({
            "shards":2,"parallelism":2,"raw":{"type":"object","prefix":"raw"},
            "compute":{"schema":{"fields":[]},"sink":{"type":"object","prefix":"out"},"sql":sql}
        }))?;
        assert!(matches!(client.write(Cmd::Configure {
                stream:"deep".into(), pipeline:Box::new(pipeline), now:None, check_pending_routes:true
            }).await?, Reply::Pipeline(p) if p.as_ref().as_ref().is_ok_and(|p| p.revision==revision)));
        let object = format!("wal/{}", Uuid::now_v7());
        assert!(matches!(
            client
                .write(Cmd::Prepare {
                    object: object.clone(),
                    now: 0
                })
                .await?,
            Reply::Unit(Ok(()))
        ));
        let parts = (start..=end)
            .map(|i| {
                let mut part = raw_part("deep", i);
                part.shard = ((i - 1) % 2) as u16;
                part.revision = revision;
                part.frame.offset = bytes(i - 1);
                part.frame.length = i;
                part.frame.original_len = i;
                part.idem = Some(i.to_string());
                part.batch_id = i.to_string();
                part
            })
            .collect();
        let command = Cmd::Commit {
            object,
            parts,
            now: 0,
            limits: Default::default(),
        };
        let Reply::Commit(Ok(receipts)) = client.write(command.clone()).await? else {
            anyhow::bail!("group commit failed")
        };
        assert_eq!(receipts.len(), (end - start + 1) as usize);
        assert!(receipts.iter().all(|receipt| receipt.is_ok()));
        commits.push((command, receipts));
        if revision == 1 {
            // A pre-summary writer rewrote the stream header while batches were pending.
            dbs.execute(
                "UPDATE rustflux_catalog_v1 SET body=substring(body for 10) ||
                  convert_to(((convert_from(substring(body from 11),'UTF8')::jsonb - 'pg_queues')::text),'UTF8')
                 WHERE kind=1 AND owner='deep' AND field='0'",
            )?;
        }
        let ResponseBody::Overview(view) = client.request(Request::Overview).await? else {
            anyhow::bail!("expected overview")
        };
        let state = &view.streams[0];
        assert_eq!(state.pending_batches as u64, end);
        assert_eq!(
            (state.compute_lag_bytes, state.raw_lag_bytes),
            (bytes(end), bytes(end))
        );
        assert_eq!((view.demand.compute, view.demand.raw), (2, 2));
    }

    // The pre-migration catalog already contains pending rows, leases can be granted after restart.
    dbs.execute(
        "DROP TRIGGER rustflux_index_batch ON rustflux_catalog_v1;
        DROP FUNCTION rustflux_index_batch(); DROP INDEX rustflux_stream_summary_idx;
        ALTER TABLE rustflux_catalog_v1 DROP COLUMN batch_raw, DROP COLUMN batch_compute,
            DROP COLUMN batch_shard, DROP COLUMN batch_sequence",
    )?;
    control = Control::open_postgres(&dbs.url(false)).await?;
    client.use_local(local, control.clone());
    control.checkpoint_barrier().await?;
    let manifest = control
        .pending_manifest("deep")
        .await?
        .context("missing checkpoint")?;
    let mut pending: Vec<_> = manifest
        .shards
        .values()
        .flat_map(|s| &s.pending_inputs)
        .collect();
    pending.sort_by_key(|p| p.data.receipt.seq_start);
    assert_eq!(pending.len(), 65);
    for (i, item) in pending.iter().enumerate() {
        assert_eq!(item.data.receipt.seq_start, i as u64 + 1);
        assert_eq!(
            item.compute.sql,
            if i < 40 { "SELECT 11" } else { "SELECT 23" }
        );
    }
    for lane in [Lane::Compute, Lane::Raw] {
        let mut remaining: std::collections::BTreeSet<u64> = (1..=65).collect();
        loop {
            let claim = Cmd::Claim {
                lane,
                token: "drain".into(),
                now: 0,
                renewable: false,
                batch: true,
            };
            let Reply::Work(work) = client.write(claim.clone()).await? else {
                anyhow::bail!("expected work reply")
            };
            let Some(work) = *work else { break };
            let Reply::Work(replay) = client.write(claim).await? else {
                anyhow::bail!("expected replayed lease")
            };
            let replay = replay.context("missing replayed lease")?;
            assert_eq!(work.lease_id, replay.lease_id);
            assert!(
                work.following
                    .iter()
                    .map(|b| b.receipt.seq_start)
                    .eq(replay.following.iter().map(|b| b.receipt.seq_start))
            );
            if remaining.len() == 65 {
                assert_eq!(work.following.len(), 15);
            }
            let data = match &work.task {
                Task::Compute {
                    data,
                    config,
                    window: false,
                    ..
                } => {
                    assert_eq!(
                        config.sql,
                        if data.receipt.seq_start <= 40 {
                            "SELECT 11"
                        } else {
                            "SELECT 23"
                        }
                    );
                    data
                }
                Task::Raw { data, .. } => data,
                _ => anyhow::bail!("unexpected task"),
            };
            for batch in std::iter::once(data).chain(&work.following) {
                let seq = batch.receipt.seq_start;
                assert_eq!(
                    remaining
                        .iter()
                        .find(|&&i| (i - 1) % 2 == u64::from(work.shard)),
                    Some(&seq)
                );
                assert!(remaining.remove(&seq));
                if lane == Lane::Compute {
                    assert_eq!(
                        seq <= 40,
                        data.receipt.seq_start <= 40,
                        "a lease crossed a frozen compute plan"
                    );
                }
            }
            let done = if work.following.is_empty() {
                Cmd::Complete {
                    work: (&work).into(),
                    now: 0,
                    success: true,
                    checkpoint: None,
                    state_limit: None,
                    failure: None,
                }
            } else {
                Cmd::CompletePrefix {
                    work: (&work).into(),
                    delivered: work.following.len() + 1,
                    now: 0,
                    failure: None,
                    checkpoint: None,
                    state_limit: None,
                    staged_object: None,
                    staged_offsets: Vec::new(),
                }
            };
            assert!(matches!(client.write(done).await?, Reply::Unit(Ok(()))));
            let ResponseBody::Status(state) =
                client.request(Request::Status("deep".into())).await?
            else {
                anyhow::bail!("expected status")
            };
            let state = state.context("missing stream status")?;
            let cursor = remaining.first().map_or(65, |&n| n - 1);
            let lag = remaining.iter().sum::<u64>();
            let (raw, compute, pending, raw_bytes, compute_bytes) = match lane {
                Lane::Raw => (cursor, 65, remaining.len(), lag, 0),
                Lane::Compute => (0, cursor, 65, bytes(65), lag),
            };
            assert_eq!((state.raw_cursor, state.compute_cursor), (raw, compute));
            assert_eq!(state.pending_batches, pending);
            assert_eq!(state.raw_lag_bytes, raw_bytes);
            assert_eq!(state.compute_lag_bytes, compute_bytes);
            assert_eq!(state.wal_backlog_bytes, state.raw_lag_bytes);
        }
        assert!(remaining.is_empty());
        let ResponseBody::Status(state) = client.request(Request::Status("deep".into())).await?
        else {
            anyhow::bail!("expected status")
        };
        let state = state.context("missing stream status")?;
        assert_eq!((state.high_watermark, state.compute_cursor), (65, 65));
        assert_eq!(state.raw_cursor, if lane == Lane::Raw { 65 } else { 0 });
    }
    for (command, receipts) in commits {
        assert!(
            matches!(client.write(command).await?, Reply::Commit(Ok(replay)) if replay==receipts)
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn scoped_requests_respect_time_recorded_by_other_entities() -> Result<()> {
    use control_plane::{
        Command as Cmd, Control, Problem, Reply, Request, ResponseBody, UPLOAD_MS,
    };
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    let prepare = |key: &str| {
        Request::Write(Cmd::Prepare {
            object: key.to_owned(),
            now: 0,
        })
    };
    for key in ["wal/old", "wal/other"] {
        assert!(matches!(
            control.request(prepare(key)).await?,
            ResponseBody::Write(Reply::Unit(Ok(())))
        ));
    }
    // Model a promoted primary whose wall clock trails an unrelated durable write.
    dbs.execute(&format!(
        "UPDATE rustflux_catalog_v1 SET body=convert_to(
        ((extract(epoch from clock_timestamp())*1000)::bigint + {UPLOAD_MS} + 1)::text, 'UTF8')
        WHERE kind=2 AND owner='wal/other' AND field='time'"
    ))?;
    assert!(matches!(
        control.request(prepare("wal/old")).await?,
        ResponseBody::Write(Reply::Unit(Err(Problem::Expired)))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn expired_lease_cannot_be_renewed_after_the_clock_moves_back() -> Result<()> {
    use control_plane::{Command as Cmd, Control, LEASE_MS, Lane, Problem, Reply};
    let dbs = Databases::new()?;
    let backend = Control::open_postgres(&dbs.url(false)).await?;
    let local = "http://local".to_owned();
    let mut client =
        control_plane::Client::new(Client::new(), vec![local.clone()], INTERNAL.into());
    client.use_local(local, backend);

    let pipeline = serde_json::from_value(serde_json::json!({
        "shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"}
    }))?;
    assert!(matches!(
        client
            .write(Cmd::Configure {
                stream: "logs".into(),
                pipeline: Box::new(pipeline),
                now: None,
                check_pending_routes: true,
            })
            .await?,
        Reply::Pipeline(result) if result.is_ok()
    ));
    let object = format!("wal/{}", Uuid::now_v7());
    assert!(matches!(
        client
            .write(Cmd::Prepare {
                object: object.clone(),
                now: 0
            })
            .await?,
        Reply::Unit(Ok(()))
    ));
    assert!(matches!(
        client
            .write(Cmd::Commit {
                object,
                parts: vec![raw_part("logs", 8)],
                now: 0,
                limits: Default::default(),
            })
            .await?,
        Reply::Commit(Ok(_))
    ));
    let Reply::Work(work) = client
        .write(Cmd::Claim {
            lane: Lane::Raw,
            token: "worker".into(),
            now: 0,
            renewable: true,
            batch: true,
        })
        .await?
    else {
        anyhow::bail!("expected a raw lease response");
    };
    let work = work.context("expected a live raw lease")?;

    // Another entity supplies a future time floor, then its row is collected.
    dbs.execute(&format!(
        "INSERT INTO rustflux_catalog_v1(kind,owner,field,body) VALUES
        (2,'wal/clock','time',convert_to(
        ((extract(epoch from clock_timestamp())*1000)::bigint + {LEASE_MS} + 60000)::text,'UTF8'))"
    ))?;
    let renew = Cmd::Renew {
        work: (&work).into(),
        now: 0,
    };
    assert!(matches!(
        client.write(renew.clone()).await?,
        Reply::Unit(Err(Problem::Expired))
    ));
    dbs.execute("DELETE FROM rustflux_catalog_v1 WHERE kind=2 AND owner='wal/clock'")?;
    assert!(matches!(
        client.write(renew).await?,
        Reply::Unit(Err(Problem::Expired))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn orphan_scan_keeps_staged_manifest_and_pending_upload() -> Result<()> {
    use control_plane::{
        Command as Cmd, Control, Reply, Request, ResponseBody, RestoreSource, manifest_key,
    };
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    let wal = format!("wal/{}", Uuid::now_v7());
    let orphan = format!("wal/{}", Uuid::now_v7());
    let staged = manifest_key("recovering", 1);
    let obsolete = manifest_key("recovering", 2);
    assert!(matches!(
        control
            .request(Request::Write(Cmd::Prepare {
                object: wal.clone(),
                now: 0
            }))
            .await?,
        ResponseBody::Write(Reply::Unit(Ok(())))
    ));
    let source = RestoreSource {
        stream: "recovering".into(),
        epoch: 1,
        bytes: 32,
        sha256: [0; 32],
    };
    assert!(matches!(
        control
            .request(Request::Write(Cmd::BeginRestore { source }))
            .await?,
        ResponseBody::Write(Reply::RestoreOffset(Ok(0)))
    ));
    // A previous writer can update a restore without supplying its derived references.
    dbs.execute("UPDATE rustflux_catalog_v1 SET body=body WHERE kind=0 AND field='restore'")?;
    assert!(
        matches!(control.request(Request::CheckpointOrphans(vec![staged.clone(),orphan.clone()])).await?,
        ResponseBody::CheckpointOrphans(keys) if keys.is_empty())
    );
    control.collect_page().await?;
    let ResponseBody::CheckpointOrphans(found) = control
        .request(Request::CheckpointOrphans(vec![
            staged,
            orphan.clone(),
            wal,
            obsolete.clone(),
        ]))
        .await?
    else {
        anyhow::bail!("expected orphan list")
    };
    assert_eq!(found, [orphan, obsolete]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn grouped_commit_crossing_receipt_limit_preserves_live_keys() -> Result<()> {
    use control_plane::{
        Admission, Command as Cmd, Control, Problem, Reply, Request, ResponseBody,
    };
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    let pipeline = serde_json::from_value(serde_json::json!({
        "shards":1,"parallelism":1,"raw":{"type":"object","prefix":"raw"}
    }))?;
    assert!(matches!(control.request(Request::Write(Cmd::Configure {
        stream:"hot".into(), pipeline:Box::new(pipeline), now:None, check_pending_routes:true
    })).await?, ResponseBody::Write(Reply::Pipeline(p)) if p.is_ok()));
    let commit = async |object: &str, keys: &[&str]| -> Result<_> {
        assert!(matches!(
            control
                .request(Request::Write(Cmd::Prepare {
                    object: object.into(),
                    now: 0
                }))
                .await?,
            ResponseBody::Write(Reply::Unit(Ok(())))
        ));
        let parts = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let mut part = raw_part("hot", 8 + i as u64);
                part.idem = Some((*k).into());
                part.batch_id = (*k).into();
                part
            })
            .collect();
        let ResponseBody::Write(Reply::Commit(Ok(items))) = control
            .request(Request::Write(Cmd::Commit {
                object: object.into(),
                parts,
                now: 0,
                limits: Default::default(),
            }))
            .await?
        else {
            anyhow::bail!("group commit failed")
        };
        Ok(items)
    };
    let escaped = commit("wal/escaped", &["x\0y"]).await?;
    assert_eq!(escaped[0].as_ref().unwrap().batch_id, "x\0y");
    let seed = commit("wal/seed", &["seed"]).await?;
    // Populate the durable catalog from one genuine receipt without 262,141 HTTP calls.
    dbs.execute(
        r#"INSERT INTO rustflux_catalog_v1 SELECT 1,'hot','d:'||to_json('old-'||i)::text,body
        FROM rustflux_catalog_v1 CROSS JOIN generate_series(1,262141) i
        WHERE kind=1 AND owner='hot' AND field='d:"seed"'"#,
    )?;
    let result = commit("wal/group", &["seed", "last", "overflow"]).await?;
    assert_eq!(result[0], seed[0]);
    assert_eq!(result[1].as_ref().unwrap().seq_end, 3);
    assert_eq!(result[2], Err(Problem::Full));
    let admit = async |k: &str| {
        control
            .request(Request::Admit {
                stream: "hot".into(),
                key: Some(k.into()),
                digest: [0; 32],
            })
            .await
    };
    assert!(
        matches!(admit("old-1").await?, ResponseBody::Admit(Ok(Admission::Duplicate(r))) if seed[0].as_ref() == Ok(&r))
    );
    assert!(matches!(
        admit("overflow").await?,
        ResponseBody::Admit(Err(Problem::Full))
    ));
    // A pre-upgrade presence marker must make the same admission decision.
    dbs.execute(
        "UPDATE rustflux_catalog_v1 SET body=convert_to('true','UTF8')
        WHERE kind=1 AND owner='hot' AND field='h:quota'",
    )?;
    assert!(matches!(
        admit("overflow").await?,
        ResponseBody::Admit(Err(Problem::Full))
    ));
    // Two expired entries, including a key reused in the group; a pinned relay stays replayable.
    dbs.execute(r#"UPDATE rustflux_catalog_v1 SET body=convert_to(jsonb_set(convert_from(body,'UTF8')::jsonb,
        '{until}', CASE WHEN field='d:"old-3"' THEN '18446744073709551615'::jsonb ELSE '1'::jsonb END)::text,'UTF8')
        WHERE kind=1 AND owner='hot' AND field IN ('d:"old-1"','d:"old-2"','d:"old-3"')"#)?;
    let next = commit("wal/reclaim", &["old-1", "fresh", "extra", "old-3"]).await?;
    assert_eq!(next[0].as_ref().unwrap().seq_end, 4);
    assert_eq!(next[1].as_ref().unwrap().seq_end, 5);
    assert_eq!(next[2], Err(Problem::Full));
    assert_eq!(next[3], seed[0]);

    dbs.execute(r#"UPDATE rustflux_catalog_v1 SET body=convert_to(jsonb_set(convert_from(body,'UTF8')::jsonb,
        '{until}','1')::text,'UTF8') WHERE kind=1 AND owner='hot' AND field IN
        (SELECT 'd:'||to_json('old-'||n)::text FROM generate_series(4,1503) n)"#)?;
    assert!(control.collect_page().await?.1);
    assert!(!control.collect_page().await?.1);
    assert!(matches!(
        admit("fresh").await?,
        ResponseBody::Admit(Ok(Admission::Duplicate(_)))
    ));
    assert!(matches!(
        admit("old-3").await?,
        ResponseBody::Admit(Ok(Admission::Duplicate(_)))
    ));
    assert!(matches!(
        admit("old-4").await?,
        ResponseBody::Admit(Ok(Admission::Pipeline(_)))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn group_receipt_overflow_keeps_newer_replies_and_wal_references() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Problem, Reply, Request, ResponseBody};
    let dbs = Databases::new()?;
    let control = Control::open_postgres(&dbs.url(false)).await?;
    dbs.execute("INSERT INTO rustflux_catalog_v1(kind,owner,field,body)
        SELECT 2,'wal/group-'||n,'object',convert_to(jsonb_build_object(
            'references',1,'garbage',false,'upload',null,'receipt',jsonb_build_array(
             (extract(epoch from statement_timestamp())*1000)::bigint+600000+n,'[]'::jsonb))::text,'UTF8')
        FROM generate_series(1,16385) n")?;
    assert_eq!(control.collect_page().await?, (vec![], false));
    let replay = async |n| {
        control
            .request(Request::Write(Cmd::Commit {
                object: format!("wal/group-{n}"),
                parts: vec![],
                now: 0,
                limits: Default::default(),
            }))
            .await
    };
    assert!(matches!(
        replay(1).await?,
        ResponseBody::Write(Reply::Commit(Err(Problem::Expired)))
    ));
    assert!(matches!(replay(2).await?,ResponseBody::Write(Reply::Commit(Ok(r))) if r.is_empty()));
    assert!(matches!(
        control
            .request(Request::Write(Cmd::Prepare {
                object: "wal/group-1".into(),
                now: 0
            }))
            .await?,
        ResponseBody::Write(Reply::Unit(Err(Problem::Conflict)))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL and an S3-compatible test bucket"]
async fn conflicting_object_retires_pending_epoch_and_publishes_next() -> Result<()> {
    use control_plane::{
        Command as Cmd, Control, Manifest, Reply, Request, ResponseBody, manifest_key,
    };
    use sha2::{Digest, Sha256};

    let s3 = S3::from_env()?;
    let store = s3.operator()?;
    let control = Control::open_postgres(&s3.pg.url(false)).await?;
    let pipeline = serde_json::from_value(serde_json::json!({
        "shards":1, "parallelism":1,
        "compute":{"sink":{"type":"object","prefix":"results"},"schema":{"fields":[]}, "sql":"SELECT 1 AS v"}
    }))?;
    let reply = control
        .request(Request::Write(Cmd::Configure {
            stream: "logs".into(),
            now: None,
            check_pending_routes: true,
            pipeline: Box::new(pipeline),
        }))
        .await?;
    assert!(matches!(reply, ResponseBody::Write(Reply::Pipeline(view)) if view.is_ok()));
    control.checkpoint_barrier().await?;
    let first = control
        .pending_manifest("logs")
        .await?
        .context("no pending checkpoint")?;
    let bad = manifest_key("logs", first.epoch);
    store.write(&bad, vec![b'x'; first.encode()?.len()]).await?;

    let addr = ReservePort::bind("127.0.0.1:0")?.local_addr()?;
    let _publisher = Process::start("control", addr, &s3, &format!("http://{addr}"))?;
    let cut = eventually(
        "publish a replacement and remove the conflicting object",
        || async {
            let ResponseBody::Status(state) =
                control.request(Request::Status("logs".into())).await?
            else {
                anyhow::bail!("unexpected status response");
            };
            Ok(if store.exists(&bad).await? {
                None
            } else {
                state
                    .and_then(|s| s.checkpoint)
                    .filter(|c| c.epoch > first.epoch)
            })
        },
    )
    .await?;
    let bytes = store.read(&cut.object).await?.to_vec();
    assert_eq!(cut.sha256, <[u8; 32]>::from(Sha256::digest(&bytes)));
    assert_eq!(Manifest::decode(&bytes)?.epoch, cut.epoch);
    Ok(())
}
