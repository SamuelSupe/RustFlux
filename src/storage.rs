use std::env;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use control_plane::Data;
use futures::{StreamExt, TryStreamExt, stream};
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

fn adjacent_prefix<'a>(first: &Data, following: &'a [Data]) -> &'a [Data] {
    let start = first.frame.offset;
    let Some(mut end) = start.checked_add(first.frame.length) else {
        return &[];
    };
    let mut count = 0;
    for data in following {
        if data.object != first.object || data.frame.offset != end {
            break;
        }
        let Some(next) = end.checked_add(data.frame.length) else {
            break;
        };
        if next - start > 2 * 1024 * 1024 {
            break;
        }
        count += 1;
        end = next;
    }
    &following[..count]
}

async fn prefetch(
    op: &Operator,
    first: &Data,
    prefix: &[Data],
) -> std::collections::VecDeque<bytes::Bytes> {
    let mut frames = std::collections::VecDeque::new();
    let Some(last) = prefix.last() else {
        return frames;
    };
    let start = first.frame.offset;
    let end = last.frame.offset + last.frame.length;
    if let Ok(Ok(buffer)) = timeout(
        Duration::from_secs(2),
        op.read_with(&first.object).range(start..end),
    )
    .await
        && buffer.len() as u64 == end - start
    {
        let mut bytes = buffer.to_bytes();
        for data in std::iter::once(first).chain(prefix) {
            frames.push_back(bytes.split_to(data.frame.length as usize));
        }
    }
    frames
}

/// Delivery can acknowledge a prefix even if a later frame cannot be read.
pub async fn adjacent_frames(
    op: &Operator,
    first: &Data,
    following: &[Data],
) -> std::collections::VecDeque<bytes::Bytes> {
    prefetch(op, first, adjacent_prefix(first, following)).await
}

/// A single computation needs every input. Overlap independent ranges while
/// retaining the order used to pair frames with their checksums and schemas.
pub async fn read_frames(op: &Operator, mut data: &[Data]) -> Result<Vec<bytes::Bytes>> {
    let ranges = std::iter::from_fn(move || {
        let (first, following) = data.split_first()?;
        let prefix = adjacent_prefix(first, following);
        data = &following[prefix.len()..];
        Some(async move {
            let frames = prefetch(op, first, prefix).await;
            if !frames.is_empty() {
                return Ok(Vec::from(frames));
            }
            let mut frames = Vec::with_capacity(1 + prefix.len());
            for frame in std::iter::once(first).chain(prefix) {
                frames.push(read_frame(op, frame).await?);
            }
            Ok::<_, anyhow::Error>(frames)
        })
    });
    stream::iter(ranges).buffered(8).try_concat().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use control_plane::Receipt;
    use wal_format::{Frame, NDJSON};

    fn frame(offset: u64, length: u64) -> Data {
        Data {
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
        }
    }

    #[tokio::test]
    async fn range_prefetch_slices_only_contiguous_frames_and_recovers_from_a_short_object()
    -> Result<()> {
        let store = Operator::new(services::Memory::default())?.finish();
        store.write("wal", "ABCDEF").await?;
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
        assert!(read_frames(&store, &[first, frame(3, 5)]).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn window_reads_overlap_independent_ranges_and_keep_input_order() -> Result<()> {
        use axum::{
            Router,
            http::{HeaderMap, StatusCode},
            routing::get,
        };
        use std::sync::Arc;
        use tokio::sync::Notify;

        let second = Arc::new(Notify::new());
        let notify = second.clone();
        let app = Router::new()
            .route(
                "/test/wal",
                get(move |headers: HeaderMap| async move {
                    assert_eq!(headers["range"], "bytes=1-3");
                    second.notified().await;
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [("content-range", "bytes 1-3/6")],
                        "BCD",
                    )
                }),
            )
            .route(
                "/test/other",
                get(move || async move {
                    notify.notify_one();
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [("content-range", "bytes 0-0/1")],
                        "Z",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let store = Operator::new(
            services::S3::default()
                .endpoint(&endpoint)
                .bucket("test")
                .region("us-east-1")
                .access_key_id("local")
                .secret_access_key("local"),
        )?
        .finish();
        let last = Data {
            object: "other".into(),
            ..frame(0, 1)
        };
        let data = [frame(1, 2), frame(3, 1), last];
        let result = timeout(Duration::from_secs(5), read_frames(&store, &data)).await;
        server.abort();
        assert_eq!(
            result??,
            [Bytes::from("BC"), Bytes::from("D"), Bytes::from("Z")]
        );
        Ok(())
    }
}
