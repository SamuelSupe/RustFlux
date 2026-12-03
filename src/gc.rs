use std::time::Duration;

use anyhow::{Result, bail};
use control_plane::{
    AGGREGATE_OBJECTS, CHECKPOINT_SWEEP_LIMIT, Client, Command, Control, GC_BATCH_LIMIT,
    MANIFEST_OBJECTS, OUTBOX_OBJECTS, Request, ResponseBody, WAL_OBJECTS,
    WINDOW_CHECKPOINT_OBJECTS,
};
use futures::{StreamExt, TryStreamExt, stream};
use opendal::{ErrorKind, Lister, Operator};
use tokio::{sync::watch, time::timeout};

pub async fn run(
    control: Control,
    client: Client,
    store: Operator,
    mut stop: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while !*stop.borrow() {
        tokio::select! {
            _ = stop.changed() => break,
            _ = interval.tick() => {}
        }
        while control.is_leader() && !*stop.borrow() {
            let more = tokio::select! {
                _ = stop.changed() => return,
                more = collect(&control, &client, &store) => more,
            };
            if !more {
                break;
            }
        }
    }
}

async fn collect(_control: &Control, client: &Client, store: &Operator) -> bool {
    #[cfg(not(feature = "raft"))]
    let page = _control.collect_page().await;
    #[cfg(feature = "raft")]
    let page = client
        .write(Command::Collect { now: 0 })
        .await
        .and_then(|r| match r {
            control_plane::Reply::Garbage(keys) => Ok((keys, false)),
            _ => anyhow::bail!("unexpected GC reply"),
        });
    match page {
        Ok((keys, more)) => {
            let fetched = keys.len();
            let objects = delete(store, keys).await;
            let deleted = objects.len();
            if !objects.is_empty()
                && let Err(error) = client.write(Command::Deleted { objects }).await
            {
                tracing::warn!(%error, "could not commit object deletion");
                return false;
            }
            more || (fetched >= GC_BATCH_LIMIT && deleted == fetched)
        }
        Err(error) => {
            tracing::debug!(%error, "object collection unavailable");
            false
        }
    }
}

pub async fn sweep(
    control: Control,
    client: Client,
    store: Operator,
    mut stop: watch::Receiver<bool>,
) {
    let mut cursors = [
        AGGREGATE_OBJECTS,
        MANIFEST_OBJECTS,
        WAL_OBJECTS,
        WINDOW_CHECKPOINT_OBJECTS,
        OUTBOX_OBJECTS,
    ]
    .map(|prefix| (prefix, None));
    let mut interval = tokio::time::interval(Duration::from_secs(10));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while !*stop.borrow() {
        tokio::select! {
            _ = stop.changed() => break,
            _ = interval.tick() => {}
        }
        for (prefix, cursor) in &mut cursors {
            if control.is_leader() {
                let result = tokio::select! {
                    _ = stop.changed() => return,
                    result = sweep_page(&client, &store, prefix, cursor) => result,
                };
                if let Err(error) = result {
                    *cursor = None;
                    tracing::warn!(%error, %prefix, "object reconciliation will retry");
                }
            } else {
                *cursor = None;
            }
        }
    }
}

async fn sweep_page(
    control: &Client,
    store: &Operator,
    prefix: &str,
    cursor: &mut Option<Lister>,
) -> Result<()> {
    let keys = timeout(
        Duration::from_secs(10),
        checkpoint_page(store, prefix, cursor),
    )
    .await??;
    if !keys.is_empty() {
        let ResponseBody::CheckpointOrphans(orphans) =
            control.request(Request::CheckpointOrphans(keys)).await?
        else {
            bail!("unexpected checkpoint reconciliation reply");
        };
        delete(store, orphans).await;
    }
    Ok(())
}

async fn checkpoint_page(
    store: &Operator,
    prefix: &str,
    cursor: &mut Option<Lister>,
) -> Result<Vec<String>> {
    let lister = match cursor {
        Some(lister) => lister,
        None => cursor.insert(
            store
                .lister_with(prefix)
                .recursive(true)
                .limit(CHECKPOINT_SWEEP_LIMIT)
                .await?,
        ),
    };
    let keys: Vec<_> = lister
        .by_ref()
        .try_filter(|entry| std::future::ready(entry.metadata().is_file()))
        .take(CHECKPOINT_SWEEP_LIMIT)
        .map_ok(|entry| entry.path().to_owned())
        .try_collect()
        .await?;
    if keys.len() < CHECKPOINT_SWEEP_LIMIT {
        *cursor = None;
    }
    Ok(keys)
}

async fn delete(store: &Operator, keys: Vec<String>) -> Vec<String> {
    if keys.is_empty() {
        return keys;
    }
    if keys.len() > 1
        && matches!(
            timeout(Duration::from_secs(15), store.delete_iter(keys.clone())).await,
            Ok(Ok(()))
        )
    {
        return keys;
    }
    stream::iter(keys)
        .map(|key| async move {
            match timeout(Duration::from_secs(10), store.delete(&key)).await {
                Ok(Ok(())) => Some(key),
                Ok(Err(error)) if error.kind() == ErrorKind::NotFound => Some(key),
                result => {
                    tracing::warn!(?result, %key, "object deletion will retry");
                    None
                }
            }
        })
        .buffer_unordered(16)
        .filter_map(std::future::ready)
        .collect()
        .await
}
