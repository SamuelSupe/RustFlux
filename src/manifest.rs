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
            Duration::from_secs(15),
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
