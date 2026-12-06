use std::cell::RefCell;
use std::io::{Cursor, Read};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const ARROW: &str = "application/vnd.apache.arrow.stream";
pub const NDJSON: &str = "application/x-ndjson";
pub const PROTOBUF: &str = "application/x-protobuf";

const MAGIC: &[u8; 8] = b"RFLXWAL1";

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Frame {
    pub offset: u64,
    pub length: u64,
    pub original_len: u64,
    pub sha256: [u8; 32],
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BatchHeader {
    pub stream: String,
    pub batch_id: String,
    pub shard: u16,
    pub records: u64,
    pub created_ms: u64,
    pub content_type: String,
    pub schema_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_time_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct IndexEntry {
    #[serde(flatten)]
    pub batch: BatchHeader,
    pub frame: Frame,
}

pub struct Writer {
    data: Vec<u8>,
    index: Vec<IndexEntry>,
    compressor: Option<zstd::bulk::Compressor<'static>>,
    scratch: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self::with_capacity(0, 0)
    }

    pub fn with_capacity(data_bytes: usize, batches: usize) -> Self {
        let mut data = Vec::with_capacity(MAGIC.len().saturating_add(data_bytes));
        data.extend_from_slice(MAGIC);
        Self {
            data,
            index: Vec::with_capacity(batches),
            compressor: zstd::bulk::Compressor::new(1).ok(),
            scratch: Vec::new(),
        }
    }

    pub fn push(&mut self, batch: BatchHeader, payload: &[u8]) -> Result<Frame> {
        let sha256: [u8; 32] = Sha256::digest(payload).into();
        self.push_with_sha256(batch, payload, sha256)
    }

    pub fn push_with_sha256(
        &mut self,
        batch: BatchHeader,
        payload: &[u8],
        sha256: [u8; 32],
    ) -> Result<Frame> {
        let offset = self.data.len();
        if let Some(compressor) = &mut self.compressor {
            let bound = zstd::zstd_safe::compress_bound(payload.len());
            if self.scratch.len() < bound {
                self.scratch.resize(bound, 0);
            }
            let written = compressor.compress_to_buffer(payload, &mut self.scratch[..bound])?;
            self.data.extend_from_slice(&self.scratch[..written]);
        } else {
            zstd::stream::copy_encode(payload, &mut self.data, 1)?;
        }
        let frame = Frame {
            offset: offset as u64,
            length: (self.data.len() - offset) as u64,
            original_len: payload.len() as u64,
            sha256,
        };
        self.index.push(IndexEntry {
            batch,
            frame: frame.clone(),
        });
        Ok(frame)
    }

    pub fn finish(mut self) -> Result<Vec<u8>> {
        let footer = serde_json::to_vec(&self.index)?;
        self.data.extend_from_slice(&footer);
        self.data
            .extend_from_slice(&(footer.len() as u64).to_le_bytes());
        self.data.extend_from_slice(MAGIC);
        Ok(self.data)
    }
}

impl Default for Writer {
    fn default() -> Self {
        Self::new()
    }
}

pub fn footer(data: &[u8]) -> Result<Vec<IndexEntry>> {
    ensure!(
        data.len() >= 24 && data.starts_with(MAGIC) && data.ends_with(MAGIC),
        "invalid WAL magic"
    );
    let end = data.len() - 16;
    let length = u64::from_le_bytes(data[end..end + 8].try_into()?);
    let start = end
        .checked_sub(usize::try_from(length)?)
        .filter(|start| *start >= 8)
        .ok_or_else(|| anyhow::anyhow!("invalid WAL footer length"))?;
    let entries: Vec<IndexEntry> = serde_json::from_slice(&data[start..end])?;
    let mut offset = 8;
    for entry in &entries {
        ensure!(
            entry.frame.offset == offset && entry.frame.length > 0,
            "invalid WAL frame"
        );
        offset = offset
            .checked_add(entry.frame.length)
            .ok_or_else(|| anyhow::anyhow!("invalid WAL range"))?;
    }
    ensure!(offset == start as u64, "invalid WAL data length");
    Ok(entries)
}

thread_local! {
    static TLS_DECOMPRESSOR: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
    static TLS_COMPRESSOR: RefCell<Option<ZstdCompressor>> = const { RefCell::new(None) };
}

fn bulk_decompress_with_limit(compressed: &[u8], max_bytes: usize) -> Option<Result<Vec<u8>>> {
    let size = match zstd::zstd_safe::get_frame_content_size(compressed) {
        Ok(Some(size)) => size,
        _ => return None,
    };
    if size > max_bytes as u64 {
        return Some(Err(anyhow::anyhow!("compressed payload exceeds limit")));
    }
    let size = size as usize;
    // Guard against a crafted header claiming a huge frame from tiny input bytes.
    if size > compressed.len().saturating_mul(64).max(256 * 1024) {
        return None;
    }
    Some(TLS_DECOMPRESSOR.with(|slot| {
        let mut borrow = slot.borrow_mut();
        let dec = match borrow.as_mut() {
            Some(dec) => dec,
            None => {
                let mut created = zstd::bulk::Decompressor::new()?;
                created.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(24))?;
                borrow.insert(created)
            }
        };
        let mut out = Vec::with_capacity(size);
        dec.decompress_to_buffer(compressed, &mut out)?;
        ensure!(out.len() <= max_bytes, "compressed payload exceeds limit");
        Ok(out)
    }))
}

pub fn decode(frame: &Frame, compressed: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        compressed.len() as u64 == frame.length,
        "WAL range length mismatch"
    );
    ensure!(
        frame.original_len <= MAX_PAYLOAD_BYTES as u64,
        "invalid WAL payload length"
    );
    let payload =
        if let Some(res) = bulk_decompress_with_limit(compressed, frame.original_len as usize) {
            res?
        } else {
            let mut decoder = zstd::stream::read::Decoder::new(Cursor::new(compressed))?;
            decoder.window_log_max(24)?;
            // Cap upfront allocation using the compressed size so corrupt headers cannot force 16 MiB allocs.
            let prealloc = compressed
                .len()
                .saturating_mul(4)
                .min(frame.original_len as usize);
            let mut payload = Vec::with_capacity(prealloc);
            decoder
                .take(frame.original_len + 1)
                .read_to_end(&mut payload)?;
            payload
        };
    ensure!(
        payload.len() as u64 == frame.original_len,
        "WAL payload length mismatch"
    );
    let checksum: [u8; 32] = Sha256::digest(&payload).into();
    ensure!(checksum == frame.sha256, "WAL checksum mismatch");
    Ok(payload)
}

pub struct ZstdCompressor {
    inner: zstd::bulk::Compressor<'static>,
    scratch: Vec<u8>,
}

impl ZstdCompressor {
    pub fn new(level: i32) -> Result<Self> {
        Ok(Self {
            inner: zstd::bulk::Compressor::new(level)?,
            scratch: Vec::new(),
        })
    }

    pub fn compress(&mut self, data: &[u8]) -> Result<&[u8]> {
        let bound = zstd::zstd_safe::compress_bound(data.len());
        if self.scratch.len() < bound {
            self.scratch.resize(bound, 0);
        }
        let written = self.inner.compress_to_buffer(data, &mut self.scratch)?;
        Ok(&self.scratch[..written])
    }
}

pub fn zstd_compress(data: &[u8], level: i32) -> Result<Vec<u8>> {
    if level == 1 {
        return TLS_COMPRESSOR.with(|slot| {
            let mut borrow = slot.borrow_mut();
            let comp = match borrow.as_mut() {
                Some(comp) => comp,
                None => borrow.insert(ZstdCompressor::new(1)?),
            };
            Ok(comp.compress(data)?.to_vec())
        });
    }
    Ok(zstd::bulk::compress(data, level)?)
}

pub fn zstd_decompress(data: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    if let Some(res) = bulk_decompress_with_limit(data, max_bytes) {
        return res;
    }
    let mut decoder = zstd::stream::read::Decoder::new(Cursor::new(data))?;
    decoder.window_log_max(24)?;
    let prealloc = data.len().saturating_mul(4).min(max_bytes).min(1024 * 1024);
    let mut out = Vec::with_capacity(prealloc);
    decoder.take((max_bytes + 1) as u64).read_to_end(&mut out)?;
    ensure!(out.len() <= max_bytes, "compressed payload exceeds limit");
    Ok(out)
}

pub fn zstd_write_stream<W: std::io::Write>(
    writer: W,
    level: i32,
    write_fn: impl FnOnce(&mut dyn std::io::Write) -> Result<()>,
) -> Result<W> {
    let mut encoder = zstd::stream::write::Encoder::new(writer, level)?;
    write_fn(&mut encoder)?;
    Ok(encoder.finish()?)
}

pub fn zstd_read_stream<R: Read, T>(
    reader: R,
    read_fn: impl FnOnce(&mut dyn Read) -> Result<T>,
) -> Result<T> {
    let mut decoder = zstd::stream::read::Decoder::new(reader)?;
    decoder.window_log_max(24)?;
    read_fn(&mut decoder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footer_indexes_independently_decodable_ranges() -> Result<()> {
        let mut writer = Writer::new();
        let payloads = [b"first".as_slice(), b"second".as_slice()];
        for (shard, payload) in payloads.iter().enumerate() {
            writer.push(
                BatchHeader {
                    stream: format!("stream-{shard}"),
                    batch_id: shard.to_string(),
                    shard: shard as u16,
                    records: 1,
                    created_ms: 1,
                    content_type: NDJSON.to_owned(),
                    schema_version: None,
                    event_time_ms: (shard == 0).then_some(123),
                    source: None,
                    partition: None,
                },
                payload,
            )?;
        }
        let data = writer.finish()?;
        assert_eq!(footer(&data)?[0].batch.event_time_ms, Some(123));
        assert_eq!(footer(&data)?[1].batch.event_time_ms, None);
        for (entry, expected) in footer(&data)?.iter().zip(payloads) {
            let frame = &entry.frame;
            let range = &data[frame.offset as usize..(frame.offset + frame.length) as usize];
            assert_eq!(decode(frame, range)?, expected);
            let mut corrupted = frame.clone();
            corrupted.sha256 = [0; 32];
            assert!(decode(&corrupted, range).is_err());
        }
        assert!(footer(&data[..data.len() - 1]).is_err());
        Ok(())
    }

    #[test]
    fn writer_reuses_compressor_across_varied_payload_sizes() -> Result<()> {
        let small = b"{\"ok\":true}\n".to_vec();
        let medium = vec![b'a'; 16 * 1024];
        let large: Vec<u8> = (0..128 * 1024).map(|i| (i % 251) as u8).collect();
        let payloads = [small.as_slice(), medium.as_slice(), large.as_slice()];
        let mut writer = Writer::with_capacity(64 * 1024, payloads.len());
        for (idx, payload) in payloads.iter().enumerate() {
            writer.push(
                BatchHeader {
                    stream: "s".to_owned(),
                    batch_id: idx.to_string(),
                    shard: 0,
                    records: 1,
                    created_ms: idx as u64,
                    content_type: NDJSON.to_owned(),
                    schema_version: None,
                    event_time_ms: None,
                    source: None,
                    partition: None,
                },
                payload,
            )?;
        }
        let data = writer.finish()?;
        let entries = footer(&data)?;
        assert_eq!(entries.len(), payloads.len());
        for (entry, expected) in entries.iter().zip(payloads) {
            let start = entry.frame.offset as usize;
            let end = start + entry.frame.length as usize;
            assert_eq!(decode(&entry.frame, &data[start..end])?, expected);
        }
        Ok(())
    }

    #[test]
    #[ignore = "benchmark"]
    fn bench_wal_frame_decode() -> Result<()> {
        let payload = br#"{"ts":1733450000,"level":"info","service":"payments","region":"us-east-1","latency_ms":14.2,"tags":["prod","v2"],"meta":{"req_id":"abc-123","retry":0}}"#.repeat(6);
        let mut writer = Writer::new();
        let frame = writer.push(
            BatchHeader {
                stream: "logs".into(),
                batch_id: "b-1".into(),
                shard: 0,
                records: 6,
                created_ms: 1,
                content_type: NDJSON.into(),
                schema_version: None,
                event_time_ms: None,
                source: None,
                partition: None,
            },
            &payload,
        )?;
        let data = writer.finish()?;
        let range = &data[frame.offset as usize..(frame.offset + frame.length) as usize];
        let iters = 20_000usize;
        let start = std::time::Instant::now();
        let mut total = 0usize;
        for _ in 0..iters {
            total += decode(&frame, range)?.len();
        }
        let elapsed = start.elapsed();
        eprintln!(
            "BENCH wal_frame_decode: {} frames in {:.2?} ({:.0} frames/s, total={})",
            iters,
            elapsed,
            iters as f64 / elapsed.as_secs_f64(),
            total
        );
        Ok(())
    }
}
