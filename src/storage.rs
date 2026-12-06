use std::env;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use control_plane::Data;
use opendal::{Buffer, ErrorKind, Operator, services};
use tokio::time::timeout;

pub fn from_env(allow_memory: bool) -> Result<Operator> {
    if env::var("RUSTFLUX_STORAGE").as_deref() == Ok("memory") {
        ensure!(
            allow_memory,
            "memory object storage is only allowed in single-node 'all' mode"
        );
        return Ok(Operator::new(services::Memory::default())?.finish());
    }

    let bucket = env::var("RUSTFLUX_S3_BUCKET").context("RUSTFLUX_S3_BUCKET is required")?;
    let root = env::var("RUSTFLUX_S3_ROOT").unwrap_or_else(|_| "rustflux".to_owned());
    ensure!(
        !root.trim_matches('/').is_empty(),
        "S3 root must identify a dedicated namespace"
    );
    let region = env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_owned());
    let mut builder = services::S3::default()
        .bucket(&bucket)
        .root(&root)
        .region(&region);
    if let Ok(endpoint) = env::var("RUSTFLUX_S3_ENDPOINT") {
        builder = builder.endpoint(&endpoint);
    }
    if let Ok(key) = env::var("AWS_ACCESS_KEY_ID") {
        builder = builder.access_key_id(&key);
    }
    if let Ok(secret) = env::var("AWS_SECRET_ACCESS_KEY") {
        builder = builder.secret_access_key(&secret);
    }
    if let Ok(token) = env::var("AWS_SESSION_TOKEN") {
        builder = builder.session_token(&token);
    }
    let operator = Operator::new(builder)?.finish();
    ensure!(
        operator.info().full_capability().write_with_if_not_exists,
        "S3 conditional PUT is required"
    );
    Ok(operator)
}

pub async fn put_once(
    op: &Operator,
    key: &str,
    payload: impl Into<Buffer>,
    content_type: &str,
) -> Result<()> {
    put_if_absent(op, key, payload, content_type).await?;
    Ok(())
}

pub(crate) async fn put_if_absent(
    op: &Operator,
    key: &str,
    payload: impl Into<Buffer>,
    content_type: &str,
) -> Result<bool> {
    // The key is unique to a logical delivery; an existing object is a prior successful attempt.
    let result = timeout(
        Duration::from_secs(15),
        op.write_with(key, payload)
            .content_type(content_type)
            .if_not_exists(true),
    )
    .await?;
    match result {
        Ok(_) => Ok(true),
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
            ) =>
        {
            Ok(false)
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn read_frame(op: &Operator, data: &Data) -> Result<bytes::Bytes> {
    let end = data
        .frame
        .offset
        .checked_add(data.frame.length)
        .context("invalid WAL range")?;
    let bytes = timeout(
        Duration::from_secs(15),
        op.read_with(&data.object).range(data.frame.offset..end),
    )
    .await
    .context("WAL frame read timed out")??;
    ensure!(
        bytes.len() as u64 == data.frame.length,
        "incomplete WAL frame"
    );
    Ok(bytes.to_bytes())
}

/// Fetch the contiguous prefix only. On read failure the caller retries individual frames,
/// so an unreadable later frame cannot prevent an earlier successful delivery.
pub async fn adjacent_frames(
    op: &Operator,
    first: &Data,
    following: &[Data],
) -> std::collections::VecDeque<bytes::Bytes> {
    let mut frames = std::collections::VecDeque::new();
    let start = first.frame.offset;
    let mut end = start;
    let mut lengths = Vec::new();
    for data in std::iter::once(first).chain(following) {
        if data.object != first.object || data.frame.offset != end {
            break;
        }
        let Some(next) = end.checked_add(data.frame.length) else {
            break;
        };
        if next - start > 2 * 1024 * 1024 {
            break;
        }
        lengths.push(data.frame.length as usize);
        end = next;
    }
    if lengths.len() > 1
        && let Ok(Ok(buffer)) = timeout(
            Duration::from_secs(2),
            op.read_with(&first.object).range(start..end),
        )
        .await
        && buffer.len() as u64 == end - start
    {
        let mut bytes = buffer.to_bytes();
        for length in lengths {
            frames.push_back(bytes.split_to(length));
        }
    }
    frames
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use control_plane::Receipt;
    use wal_format::{Frame, NDJSON};

    #[tokio::test]
    async fn range_prefetch_slices_only_contiguous_frames_and_recovers_from_a_short_object()
    -> Result<()> {
        let store = Operator::new(services::Memory::default())?.finish();
        store.write("wal", "ABCDEF").await?;
        let frame = |offset, length| Data {
            object: "wal".into(),
            frame: Frame {
                offset,
                length,
                ..Default::default()
            },
            content_type: NDJSON.into(),
            schema_version: None,
            event_time_ms: None,
            source: None,
            partition: None,
            receipt: Receipt {
                stream_id: "s".into(),
                batch_id: "b".into(),
                seq_start: 1,
                seq_end: 1,
                record_count: 1,
            },
        };
        let first = frame(1, 2);
        let result = adjacent_frames(&store, &first, &[frame(3, 1), frame(5, 1)]).await;
        assert_eq!(
            result.into_iter().collect::<Vec<_>>(),
            [Bytes::from_static(b"BC"), Bytes::from_static(b"D")]
        );
        assert!(
            adjacent_frames(&store, &first, &[frame(3, 5)])
                .await
                .is_empty()
        );
        assert_eq!(read_frame(&store, &first).await?, Bytes::from_static(b"BC"));
        Ok(())
    }
}
