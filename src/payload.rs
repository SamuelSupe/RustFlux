use std::io::{Cursor, Read};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_schema::{Schema, SchemaRef};
use datafusion::arrow::{
    ipc::{MessageHeader, reader::StreamReader, root_as_message},
    json::ReaderBuilder,
    record_batch::RecordBatch,
};
use wal_format::{ARROW, MAX_PAYLOAD_BYTES, NDJSON, PROTOBUF};

pub const MAX_RECORDS: usize = 100_000;

pub fn schema(value: &serde_json::Value) -> Result<SchemaRef> {
    Ok(Arc::new(
        serde_json::from_value::<Schema>(value.clone()).context("invalid Arrow schema")?,
    ))
}

pub fn decompress(payload: &[u8], encoding: &str) -> Result<Option<Vec<u8>>> {
    let read: Box<dyn Read + '_> = match encoding {
        "" | "identity" => return Ok(None),
        "zstd" => {
            let mut decoder = zstd::stream::read::Decoder::new(payload)?;
            decoder.window_log_max(24)?;
            Box::new(decoder)
        }
        "lz4" => Box::new(lz4_flex::frame::FrameDecoder::new(payload)),
        _ => bail!("unsupported content encoding"),
    };
    let mut decoded = Vec::with_capacity(payload.len().saturating_mul(2).min(1024 * 1024));
    read.take((MAX_PAYLOAD_BYTES + 1) as u64)
        .read_to_end(&mut decoded)?;
    Ok(Some(decoded))
}

pub fn count(payload: &[u8], kind: &str, schema: Option<SchemaRef>) -> Result<u64> {
    let records = if kind == ARROW || schema.is_some() {
        let mut records = 0;
        visit_batches(payload, kind, schema, |batch| records += batch.num_rows())?;
        records
    } else if kind == NDJSON {
        count_json(
            payload
                .split(|&byte| byte == b'\n')
                .filter(|row| !row.iter().all(u8::is_ascii_whitespace)),
        )?
    } else {
        count_json(protobuf_rows(payload)?.into_iter())?
    };
    ensure!(
        (1..=MAX_RECORDS).contains(&records),
        "payload must contain 1 to {MAX_RECORDS} records"
    );
    Ok(records as u64)
}

pub fn batches(payload: &[u8], kind: &str, schema: Option<SchemaRef>) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    visit_batches(payload, kind, schema, |batch| batches.push(batch))?;
    Ok(batches)
}

fn visit_batches(
    payload: &[u8],
    kind: &str,
    schema: Option<SchemaRef>,
    mut visit: impl FnMut(RecordBatch),
) -> Result<()> {
    if kind == ARROW {
        check_ipc(payload)?;
        let reader = StreamReader::try_new(Cursor::new(payload), None)?;
        if let Some(schema) = schema {
            ensure!(
                reader.schema().as_ref() == schema.as_ref(),
                "Arrow schema differs from pipeline schema"
            );
        }
        for batch in reader {
            visit(batch?);
        }
        return Ok(());
    }
    let schema = schema.context("a schema is required for JSON computation")?;
    let mut rows = 0;
    match kind {
        NDJSON => {
            for batch in ReaderBuilder::new(schema)
                .with_batch_size(4096)
                .with_strict_mode(true)
                .build(payload)?
            {
                let batch = batch?;
                rows += batch.num_rows();
                ensure!(rows <= MAX_RECORDS, "record limit exceeded");
                visit(batch);
            }
        }
        PROTOBUF => {
            let mut decoder = ReaderBuilder::new(schema)
                .with_batch_size(4096)
                .with_strict_mode(true)
                .build_decoder()?;
            let mut feed = |mut slice: &[u8]| -> Result<()> {
                while !slice.is_empty() {
                    let consumed = decoder.decode(slice)?;
                    slice = &slice[consumed..];
                    if consumed == 0 {
                        if let Some(batch) = decoder.flush()? {
                            rows += batch.num_rows();
                            ensure!(rows <= MAX_RECORDS, "record limit exceeded");
                            visit(batch);
                        } else {
                            bail!("invalid Protobuf JSON record");
                        }
                    }
                }
                Ok(())
            };
            for row in protobuf_rows(payload)? {
                ensure!(
                    !row.iter().all(u8::is_ascii_whitespace),
                    "empty Protobuf record"
                );
                feed(row)?;
                feed(b"\n")?;
            }
            if let Some(batch) = decoder.flush()? {
                rows += batch.num_rows();
                ensure!(rows <= MAX_RECORDS, "record limit exceeded");
                visit(batch);
            }
        }
        _ => bail!("unsupported content type"),
    }
    Ok(())
}

fn count_json<'a>(rows: impl Iterator<Item = &'a [u8]>) -> Result<usize> {
    let mut count = 0;
    for row in rows {
        let _: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(row)?;
        count += 1;
        ensure!(count <= MAX_RECORDS, "record limit exceeded");
    }
    Ok(count)
}

fn protobuf_rows(mut payload: &[u8]) -> Result<Vec<&[u8]>> {
    let mut rows = Vec::new();
    while !payload.is_empty() {
        ensure!(
            prost::encoding::decode_varint(&mut payload)? == 10,
            "expected repeated records field"
        );
        let length = usize::try_from(prost::encoding::decode_varint(&mut payload)?)?;
        ensure!(
            length > 0 && length <= payload.len(),
            "invalid Protobuf record length"
        );
        let (row, rest) = payload.split_at(length);
        rows.push(row);
        ensure!(rows.len() <= MAX_RECORDS, "record limit exceeded");
        payload = rest;
    }
    Ok(rows)
}

fn check_ipc(mut buffer: &[u8]) -> Result<()> {
    let mut rows = 0;
    while !buffer.is_empty() {
        let mut len = read_ipc_length(&mut buffer)?;
        if len == u32::MAX {
            len = read_ipc_length(&mut buffer)?;
        }
        if len == 0 {
            ensure!(buffer.is_empty(), "trailing bytes after Arrow end marker");
            break;
        }
        let (meta, rest) = buffer
            .split_at_checked(len as usize)
            .context("truncated Arrow metadata")?;
        let message = root_as_message(meta)
            .map_err(|err| anyhow::anyhow!("invalid Arrow metadata: {err}"))?;
        let size = usize::try_from(message.bodyLength())?;
        let (_, rest) = rest
            .split_at_checked(size)
            .context("truncated Arrow message body")?;
        buffer = rest;
        match message.header_type() {
            MessageHeader::Schema => {}
            MessageHeader::RecordBatch => {
                let batch = message
                    .header_as_record_batch()
                    .context("missing Arrow batch")?;
                ensure!(
                    batch.compression().is_none(),
                    "use HTTP Content-Encoding for Arrow compression"
                );
                let batch_rows = usize::try_from(batch.length())?;
                ensure!(batch_rows <= MAX_RECORDS - rows, "record limit exceeded");
                rows += batch_rows;
            }
            MessageHeader::DictionaryBatch => {
                let batch = message
                    .header_as_dictionary_batch()
                    .and_then(|dictionary| dictionary.data())
                    .context("missing Arrow dictionary batch")?;
                ensure!(
                    batch.compression().is_none(),
                    "use HTTP Content-Encoding for Arrow compression"
                );
                ensure!(
                    usize::try_from(batch.length())? <= MAX_RECORDS,
                    "dictionary limit exceeded"
                );
            }
            _ => bail!("unsupported Arrow message"),
        }
    }
    Ok(())
}

fn read_ipc_length(buffer: &mut &[u8]) -> Result<u32> {
    let (header, rest) = buffer
        .split_at_checked(4)
        .context("truncated Arrow frame")?;
    *buffer = rest;
    Ok(u32::from_le_bytes(header.try_into()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};

    #[test]
    fn typed_validation_checks_rows_after_releasing_the_first_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut payload = b"{\"value\":1}\n".repeat(4_096);
        assert_eq!(
            count(&payload, NDJSON, Some(schema.clone())).unwrap(),
            4_096
        );
        payload.extend_from_slice(b"{\"value\":\"bad\"}\n");
        assert!(count(&payload, NDJSON, Some(schema)).is_err());
    }

    #[test]
    fn protobuf_streaming_decoder_handles_multiple_batches_without_reencoding() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let row = br#"{"value":7}"#;
        let mut payload = Vec::new();
        for _ in 0..4_200 {
            payload.push(10);
            payload.push(row.len() as u8);
            payload.extend_from_slice(row);
        }
        assert_eq!(
            count(&payload, PROTOBUF, Some(schema.clone())).unwrap(),
            4_200
        );
        let decoded = batches(&payload, PROTOBUF, Some(schema)).unwrap();
        assert_eq!(
            decoded.iter().map(RecordBatch::num_rows).sum::<usize>(),
            4_200
        );
    }

    #[test]
    fn raw_json_validation_accepts_nested_objects_and_rejects_non_objects() {
        let valid = br#"{"a":1,"b":[true,null,{"c":"ok"}]}
{"empty":{}}
"#;
        assert_eq!(count(valid, NDJSON, None).unwrap(), 2);
        for invalid in [
            b"[1,2,3]\n".as_slice(),
            b"\"scalar\"\n",
            b"123\n",
            b"{\"unterminated\":1\n",
            b"{\"a\":1}{\"b\":2}\n",
            b"{\"nested\":[{\"bad\":\"\xff\"}]}\n",
            br#"{"nested":["\ud800"]}"#,
            br#"{"number":1e400}"#,
        ] {
            assert!(count(invalid, NDJSON, None).is_err(), "{invalid:?}");
        }
    }
}
