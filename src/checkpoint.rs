use std::io::{self, Write};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;
use control_plane::{AggregateCheckpoint, MAX_STATE_BYTES, StateLimit, StatePhase};
use datafusion::arrow::{
    buffer::Buffer as ArrowBuffer,
    ipc::{reader::StreamDecoder, writer::StreamWriter},
    record_batch::RecordBatch,
};
use futures::TryStreamExt;
use opendal::{Buffer, Operator};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

const CHUNK_BYTES: usize = 1024 * 1024;

pub struct Encoder(StreamWriter<Chunks>);

impl Encoder {
    pub fn new(schema: SchemaRef, budget: usize) -> Result<Self> {
        let output = Chunks {
            budget,
            written: 0,
            chunks: Vec::new(),
            current: Vec::new(),
        };
        Ok(Self(
            StreamWriter::try_new(output, &schema).map_err(encode_error)?,
        ))
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.0.write(batch).map_err(encode_error)
    }

    pub fn finish(self) -> Result<Buffer> {
        let mut output = self.0.into_inner().map_err(encode_error)?;
        output.flush_chunk();
        Ok(Buffer::from(output.chunks))
    }
}

pub struct SizeCheck(StreamWriter<CountingOutput>);

impl SizeCheck {
    pub fn new(schema: &SchemaRef, budget: usize) -> Result<Self> {
        let output = CountingOutput { budget, written: 0 };
        Ok(Self(
            StreamWriter::try_new(output, schema).map_err(encode_error)?,
        ))
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.0.write(batch).map_err(encode_error)
    }

    pub fn finish(mut self) -> Result<()> {
        self.0.finish().map_err(encode_error)
    }
}

struct CountingOutput {
    budget: usize,
    written: usize,
}

impl Write for CountingOutput {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let size = self.written.saturating_add(data.len());
        if size > self.budget {
            return Err(io::Error::other(StateLimit {
                phase: StatePhase::Encode,
                limit_bytes: self.budget,
                observed_bytes: size,
            }));
        }
        self.written = size;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_error(error: ArrowError) -> anyhow::Error {
    if let ArrowError::IoError(_, io) = &error
        && let Some(limit) = io
            .get_ref()
            .and_then(|source| source.downcast_ref::<StateLimit>())
    {
        return limit.clone().into();
    }
    error.into()
}

struct Chunks {
    budget: usize,
    written: usize,
    chunks: Vec<Bytes>,
    current: Vec<u8>,
}

impl Chunks {
    fn flush_chunk(&mut self) {
        if !self.current.is_empty() {
            self.chunks
                .push(Bytes::from(std::mem::take(&mut self.current)));
        }
    }
}

impl Write for Chunks {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let size = self.written.saturating_add(data.len());
        if size > self.budget {
            return Err(io::Error::other(StateLimit {
                phase: StatePhase::Encode,
                limit_bytes: self.budget,
                observed_bytes: size,
            }));
        }
        let count = data.len().min(CHUNK_BYTES - self.current.len());
        self.current.extend_from_slice(&data[..count]);
        self.written += count;
        if self.current.len() == CHUNK_BYTES {
            self.flush_chunk();
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub async fn write(op: &Operator, object: String, payload: Buffer) -> Result<AggregateCheckpoint> {
    let bytes = payload.len();
    ensure!(
        (1..=MAX_STATE_BYTES).contains(&bytes),
        "invalid aggregate checkpoint length"
    );
    let sha256 = if bytes >= 64 * 1024 {
        let to_hash = payload.clone();
        tokio::task::spawn_blocking(move || hash_buffer(to_hash)).await?
    } else {
        hash_buffer(payload.clone())
    };
    let checkpoint = AggregateCheckpoint {
        object,
        bytes,
        sha256,
    };
    if !crate::storage::put_if_absent(op, &checkpoint.object, payload, wal_format::ARROW).await? {
        verified_chunks(op, &checkpoint).await?;
    }
    Ok(checkpoint)
}

fn hash_buffer(payload: Buffer) -> [u8; 32] {
    let mut hash = Sha256::new();
    for chunk in payload {
        hash.update(chunk);
    }
    hash.finalize().into()
}

pub async fn read(
    op: &Operator,
    checkpoint: &AggregateCheckpoint,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let chunks = verified_chunks(op, checkpoint).await?;
    if checkpoint.bytes >= 64 * 1024 {
        tokio::task::spawn_blocking(move || decode(chunks)).await?
    } else {
        decode(chunks)
    }
}

pub fn decode(chunks: impl IntoIterator<Item = Bytes>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    for chunk in chunks {
        let mut chunk = ArrowBuffer::from(chunk);
        while !chunk.is_empty() {
            if let Some(batch) = decoder.decode(&mut chunk)? {
                batches.push(batch);
            }
        }
    }
    decoder.finish()?;
    Ok((
        decoder
            .schema()
            .context("missing aggregate checkpoint schema")?,
        batches,
    ))
}

async fn verified_chunks(op: &Operator, checkpoint: &AggregateCheckpoint) -> Result<Vec<Bytes>> {
    ensure!(
        (1..=MAX_STATE_BYTES).contains(&checkpoint.bytes),
        "invalid aggregate checkpoint length"
    );
    timeout(Duration::from_secs(20), async {
        let mut source = op
            .reader(&checkpoint.object)
            .await?
            .into_stream(..)
            .await
            .context("open committed aggregate checkpoint")?;
        let mut hash = Sha256::new();
        let mut bytes = 0;
        let mut chunks = Vec::new();
        while let Some(data) = source
            .try_next()
            .await
            .context("read committed aggregate checkpoint")?
        {
            bytes += data.len();
            ensure!(
                bytes <= checkpoint.bytes,
                "aggregate checkpoint length mismatch"
            );
            for chunk in data {
                hash.update(&chunk);
                chunks.push(chunk);
            }
        }
        let digest: [u8; 32] = hash.finalize().into();
        ensure!(
            bytes == checkpoint.bytes && digest == checkpoint.sha256,
            "aggregate checkpoint checksum mismatch"
        );
        Ok(chunks)
    })
    .await
    .context("reading committed aggregate checkpoint timed out")?
}
