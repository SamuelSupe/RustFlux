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

    fn hold_stream(&self) -> Result<Process> {
        use std::io::{BufRead, BufReader, Write};
        let mut child = Process(
            self.command(Url::parse(&self.url(false))?)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let stdin = child.0.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "BEGIN; SELECT pg_advisory_xact_lock(764399,hashtext('held'));"
        )?;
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

impl Drop for Databases {
    fn drop(&mut self) {
        for name in &self.names {
            let _ = self.psql(&format!("DROP DATABASE {name} WITH (FORCE)"));
        }
    }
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
    let members = format!("1=http://{},2=http://{}", addrs[0], addrs[1]);
    let _first = Process::start(
        "control",
        addrs[0],
        &s3,
        &members,
        Some((1, Path::new("primary"))),
    )?;
    let _second = Process::start(
        "control",
        addrs[1],
        &s3,
        &members,
        Some((2, Path::new("second"))),
    )?;
    let _ingest1 = Process::start(
        "ingest",
        addrs[2],
        &s3,
        &format!("1=http://{}", addrs[0]),
        None,
    )?;
    let _ingest2 = Process::start(
        "ingest",
        addrs[3],
        &s3,
        &format!("1=http://{}", addrs[1]),
        None,
    )?;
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
    let lock = s3.pg.hold_stream()?;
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

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn shared_wal_outlives_the_first_stream_and_group_receipts_outlive_gc() -> Result<()> {
    use control_plane::{Command as Cmd, Control, Lane, Part, Problem, Reply};
    let dbs = Databases::new()?;
    let backend = Control::open_postgres(&dbs.url(false)).await?;
    let local = "http://local".to_owned();
    let mut client =
        control_plane::Client::new(Client::new(), vec![local.clone()], INTERNAL.into());
    client.use_local(local, backend);
    let object = "wal/shared".to_owned();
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
        parts.push(Part {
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
                offset: 8 + i as u64,
                length: 1,
                original_len: 1,
                sha256: [0; 32],
            },
        });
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
        parts,
        now: 0,
        limits: Default::default(),
    };
    let Reply::Commit(Ok(receipts)) = client.write(commit.clone()).await? else {
        anyhow::bail!("group commit failed")
    };
    assert_eq!(receipts.len(), 2);
    for (i, name) in ["left", "right"].into_iter().enumerate() {
        assert_eq!(receipts[i].as_ref().unwrap().stream_id, name);
        let claim = Cmd::Claim {
            lane: Lane::Raw,
            token: "worker".into(),
            now: 0,
            renewable: false,
            batch: true,
        };
        let Reply::Work(first) = client.write(claim.clone()).await? else {
            anyhow::bail!("expected work")
        };
        let work = first.context("missing lease")?;
        assert_eq!(work.stream, name);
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
            client.write(done.clone()).await?,
            Reply::Unit(Ok(()))
        ));
        assert!(matches!(
            client.write(done).await?,
            Reply::Unit(Err(Problem::Expired))
        ));
        let Reply::Garbage(keys) = client.write(Cmd::Collect { now: 0 }).await? else {
            anyhow::bail!("expected GC candidates")
        };
        if i == 0 {
            assert!(keys.is_empty());
        } else {
            assert_eq!(keys, vec![object.clone()]);
        }
    }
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
    Ok(())
}
