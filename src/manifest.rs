use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use control_plane::{Client, Command, Control, Manifest, Problem, Reply, manifest_key};
use futures::{StreamExt, TryStreamExt, stream};
use opendal::Operator;
use sha2::{Digest, Sha256};
use tokio::{sync::watch, time};

pub async fn run(
    control: Control,
    client: Client,
    store: Operator,
    mut stop: watch::Receiver<bool>,
) {
    let mut interval = time::interval(Duration::from_millis(500));
    interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    while !*stop.borrow() {
        tokio::select! {
            _ = stop.changed() => break,
            _ = interval.tick() => {}
        }
        if control.is_leader() {
            tokio::select! {
                _ = stop.changed() => break,
                () = reconcile(&control, &client, &store) => {}
            }
        }
    }
}

async fn reconcile(control: &Control, client: &Client, store: &Operator) {
    match time::timeout(Duration::from_secs(2), control.checkpoint_barrier()).await {
        Ok(Ok(())) => {}
        result => tracing::debug!(?result, "checkpoint barrier will retry"),
    }
    let names = match control.pending_manifest_streams().await {
        Ok(names) => names,
        Err(error) => {
            tracing::warn!(%error, "cannot read pending manifests");
            return;
        }
    };
    stream::iter(names)
        .for_each_concurrent(8, |name| async move {
            let manifest = match control.pending_manifest(&name).await {
                Ok(value) => value,
                Err(error) => {
                    tracing::warn!(stream = %name, %error, "cannot read pending manifest");
                    return;
                }
            };
            if let Some(manifest) = manifest
                && let Err(error) = publish(client, store, manifest).await
            {
                tracing::warn!(stream = %name, %error, "checkpoint manifest will retry");
            }
        })
        .await;
}

async fn publish(client: &Client, store: &Operator, manifest: Arc<Manifest>) -> Result<()> {
    let stream = manifest.stream_id.clone();
    let epoch = manifest.epoch;
    let key = manifest_key(&stream, epoch);
    let (body, sha256) = tokio::task::spawn_blocking(move || {
        let body = manifest.encode()?;
        let sha256: [u8; 32] = Sha256::digest(&body).into();
        Ok::<_, anyhow::Error>((body, sha256))
    })
    .await??;
    let length = body.len();
    if !crate::storage::put_if_absent(store, &key, body, "application/json").await?
        && !time::timeout(
            Duration::from_secs(5),
            matches_object(store, &key, length, sha256),
        )
        .await??
    {
        match client
            .write(Command::RejectManifest { stream, epoch })
            .await?
        {
            Reply::Unit(Ok(())) => {
                tracing::warn!(%key, "discarded conflicting unpublished manifest")
            }
            Reply::Unit(Err(Problem::Expired)) => {}
            reply => bail!("manifest rejection failed: {reply:?}"),
        }
        return Ok(());
    }
    match client
        .write(Command::PublishManifest {
            stream,
            epoch,
            sha256,
        })
        .await?
    {
        Reply::Unit(Ok(())) => Ok(()),
        reply => bail!("manifest publication rejected: {reply:?}"),
    }
}

async fn matches_object(
    store: &Operator,
    key: &str,
    mut bytes: usize,
    sha256: [u8; 32],
) -> Result<bool> {
    let mut input = store.reader(key).await?.into_stream(..).await?;
    let mut hash = Sha256::new();
    while let Some(chunk) = input.try_next().await? {
        let Some(remaining) = bytes.checked_sub(chunk.len()) else {
            return Ok(false);
        };
        bytes = remaining;
        for data in chunk {
            hash.update(data);
        }
    }
    let digest: [u8; 32] = hash.finalize().into();
    Ok(bytes == 0 && digest == sha256)
}

#[cfg(all(test, feature = "raft"))]
mod tests {
    use super::*;
    use control_plane::{Compute, Pipeline, Request, ResponseBody, Sink, default_state_bytes};
    use std::collections::BTreeMap;
    use tokio::time::sleep;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conflicting_object_retires_pending_epoch_and_publishes_next() -> Result<()> {
        let disk = tempfile::tempdir()?;
        let http = reqwest::Client::new();
        let url = "http://127.0.0.1:1".to_owned();
        let control = Control::open(
            &disk.path().join("node.redb"),
            1,
            "test".to_owned(),
            http.clone(),
        )
        .await?;
        control
            .bootstrap(BTreeMap::from([(1, url.clone())]))
            .await?;
        time::timeout(Duration::from_secs(5), async {
            while !control.is_leader() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let mut client = Client::new(http, vec![url.clone()], "test".to_owned());
        client.use_local(url, control.clone());
        let reply = client
            .write(Command::Configure {
                stream: "logs".to_owned(),
                now: None,
                check_pending_routes: false,
                pipeline: Box::new(Pipeline {
                    shards: 1,
                    parallelism: 1,
                    autoscale: false,
                    idle_suspend_ms: None,
                    max_backlog_bytes: 1024,
                    window_budget: Default::default(),
                    max_state_bytes: default_state_bytes(),
                    raw: None,
                    compute: Some(Compute {
                        sink: Sink::Object {
                            prefix: "results".to_owned(),
                        },
                        sql: "SELECT * FROM input".to_owned(),
                        schema: serde_json::Value::Null,
                        window_ms: None,
                        event_time: false,
                        global_window: false,
                        stages: Vec::new(),
                        inputs: Default::default(),
                        incremental: None,
                    }),
                }),
            })
            .await?;
        assert!(matches!(reply, Reply::Pipeline(result) if result.is_ok()));
        let store = Operator::new(opendal::services::Memory::default())?.finish();
        control.checkpoint_barrier().await?;
        let first = control.pending_manifest("logs").await?.unwrap();
        let wrong = vec![b'x'; first.encode()?.len()];
        let bad = manifest_key("logs", first.epoch);
        store.write(&bad, wrong).await?;
        publish(&client, &store, first.clone()).await?;
        assert!(control.pending_manifest("logs").await?.is_none());
        control.checkpoint_barrier().await?;
        let next = control.pending_manifest("logs").await?.unwrap();
        assert!(next.epoch > first.epoch);
        publish(&client, &store, next.clone()).await?;
        let response = client.request(Request::Status("logs".to_owned())).await?;
        let ResponseBody::Status(status) = response else {
            bail!("unexpected status response");
        };
        let checkpoint = status.unwrap().checkpoint.unwrap();
        assert_eq!(checkpoint.epoch, next.epoch);
        let published: Manifest =
            Manifest::decode(&store.read(&checkpoint.object).await?.to_vec())?;
        assert_eq!(published.epoch, next.epoch);
        assert!(matches!(
            client.write(Command::Collect { now: 0 }).await?,
            Reply::Garbage(keys) if keys == [bad]
        ));
        control.close().await?;
        Ok(())
    }
}
