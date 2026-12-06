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
    let decoder: Box<dyn Read + '_> = match encoding {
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
    decoder
        .take((MAX_PAYLOAD_BYTES + 1) as u64)
        .read_to_end(&mut decoded)?;
    Ok(Some(decoded))
}

pub fn count(payload: &[u8], kind: &str, schema: Option<SchemaRef>) -> Result<u64> {
    let records = if kind == ARROW || schema.is_some() {
        let mut records = 0;
        visit_batches(payload, kind, schema, |batch| records += batch.num_rows())?;
        records
    } else if kind == NDJSON {
        // Validate UTF-8 across the full NDJSON payload once using SIMD std::str::from_utf8,
        // then scan every JSON object in a single pass with zero heap allocations.
        let _ = std::str::from_utf8(payload)?;
        count_ndjson_utf8(payload)?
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

const MAX_JSON_DEPTH: usize = 128;

/// Lookup table marking bytes that terminate the fast inner loop of `parse_string`:
/// control bytes `< 0x20`, `"` (0x22), and `\` (0x5c).
const STRING_STOP: [u8; 256] = {
    let mut t = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        t[i] = 1;
        i += 1;
    }
    t[b'"' as usize] = 1;
    t[b'\\' as usize] = 1;
    t
};

struct JsonScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
    allow_newlines: bool,
}

impl<'a> JsonScanner<'a> {
    #[inline]
    fn skip_ws(&mut self) {
        let bytes = self.bytes;
        let mut pos = self.pos;
        if self.allow_newlines {
            while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r' | b'\n') {
                pos += 1;
            }
        } else {
            while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r') {
                pos += 1;
            }
        }
        self.pos = pos;
    }

    #[inline]
    fn skip_row_separators(&mut self) {
        let bytes = self.bytes;
        let mut pos = self.pos;
        while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r' | b'\n') {
            pos += 1;
        }
        self.pos = pos;
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_object(&mut self, depth: usize) -> Result<()> {
        ensure!(depth <= MAX_JSON_DEPTH, "JSON nesting depth exceeded");
        self.skip_ws();
        ensure!(self.peek() == Some(b'{'), "expected JSON object");
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            self.parse_string()?;
            self.skip_ws();
            ensure!(self.peek() == Some(b':'), "expected ':' in JSON object");
            self.pos += 1;
            self.parse_value(depth + 1)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => bail!("expected ',' or '}}' in JSON object"),
            }
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<()> {
        ensure!(depth <= MAX_JSON_DEPTH, "JSON nesting depth exceeded");
        self.pos += 1; // '['
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.parse_value(depth + 1)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => bail!("expected ',' or ']' in JSON array"),
            }
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<()> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => self.parse_object(depth),
            Some(b'[') => self.parse_array(depth),
            Some(b'"') => self.parse_string(),
            Some(b't') => self.expect_literal(b"true"),
            Some(b'f') => self.expect_literal(b"false"),
            Some(b'n') => self.expect_literal(b"null"),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => bail!("invalid JSON value"),
        }
    }

    #[inline]
    fn expect_literal(&mut self, lit: &[u8]) -> Result<()> {
        ensure!(
            self.bytes[self.pos..].starts_with(lit),
            "invalid JSON literal"
        );
        self.pos += lit.len();
        Ok(())
    }

    #[inline]
    fn parse_string(&mut self) -> Result<()> {
        ensure!(self.peek() == Some(b'"'), "expected JSON string");
        self.pos += 1;
        let bytes = self.bytes;
        let len = bytes.len();
        loop {
            let mut pos = self.pos;
            while pos < len && STRING_STOP[bytes[pos] as usize] == 0 {
                pos += 1;
            }
            if pos >= len {
                bail!("unterminated JSON string");
            }
            let b = bytes[pos];
            if b == b'"' {
                self.pos = pos + 1;
                return Ok(());
            }
            if b == b'\\' {
                self.pos = pos + 1;
                let esc = *bytes.get(self.pos).context("unterminated escape")?;
                self.pos += 1;
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            ensure!(
                                bytes[self.pos..].starts_with(b"\\u"),
                                "unpaired high surrogate in JSON string"
                            );
                            self.pos += 2;
                            let low = self.parse_hex4()?;
                            ensure!(
                                (0xDC00..=0xDFFF).contains(&low),
                                "invalid low surrogate in JSON string"
                            );
                        } else {
                            ensure!(
                                !(0xDC00..=0xDFFF).contains(&code),
                                "unpaired low surrogate in JSON string"
                            );
                        }
                    }
                    _ => bail!("invalid JSON escape"),
                }
            } else {
                bail!("unescaped control character in JSON string");
            }
        }
    }

    #[inline]
    fn parse_hex4(&mut self) -> Result<u16> {
        ensure!(self.pos + 4 <= self.bytes.len(), "truncated \\u escape");
        let mut val = 0u16;
        for &b in &self.bytes[self.pos..self.pos + 4] {
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => bail!("invalid hex digit in \\u escape"),
            };
            val = (val << 4) | digit;
        }
        self.pos += 4;
        Ok(val)
    }

    #[inline]
    fn parse_number(&mut self) -> Result<()> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => bail!("invalid JSON number"),
        }
        let mut has_exp = false;
        if self.peek() == Some(b'.') {
            self.pos += 1;
            ensure!(
                self.peek().is_some_and(|b| b.is_ascii_digit()),
                "expected fraction digits in JSON number"
            );
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            has_exp = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            ensure!(
                self.peek().is_some_and(|b| b.is_ascii_digit()),
                "expected exponent digits in JSON number"
            );
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        // Fast path: non-exponent numbers <= 18 chars cannot overflow IEEE-754 f64.
        if has_exp || (self.pos - start) > 18 {
            let text = std::str::from_utf8(&self.bytes[start..self.pos])?;
            let val: f64 = text.parse().map_err(|_| anyhow::anyhow!("invalid float"))?;
            ensure!(val.is_finite(), "JSON number out of range");
        }
        Ok(())
    }
}

fn validate_json_object_utf8(row: &[u8]) -> Result<()> {
    let mut scanner = JsonScanner {
        bytes: row,
        pos: 0,
        allow_newlines: true,
    };
    scanner.parse_object(0)?;
    scanner.skip_ws();
    ensure!(scanner.pos == row.len(), "trailing characters in JSON row");
    Ok(())
}

fn count_ndjson_utf8(payload: &[u8]) -> Result<usize> {
    let mut scanner = JsonScanner {
        bytes: payload,
        pos: 0,
        allow_newlines: false,
    };
    let mut count = 0;
    loop {
        scanner.skip_row_separators();
        if scanner.pos >= payload.len() {
            break;
        }
        scanner.parse_object(0)?;
        scanner.skip_ws();
        match scanner.peek() {
            None => {}
            Some(b'\n') => scanner.pos += 1,
            Some(_) => bail!("trailing characters in NDJSON row"),
        }
        count += 1;
        ensure!(count <= MAX_RECORDS, "record limit exceeded");
    }
    Ok(count)
}

fn count_json<'a>(rows: impl Iterator<Item = &'a [u8]>) -> Result<usize> {
    let mut count = 0;
    for row in rows {
        let _ = std::str::from_utf8(row)?;
        validate_json_object_utf8(row)?;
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

    #[test]
    #[ignore = "benchmark"]
    fn bench_raw_ndjson_validation() {
        let line = br#"{"ts":1733450000,"level":"info","service":"checkout","host":"node-42","latency_ms":12.5,"ok":true,"tags":["a","b","c"],"meta":{"trace":"9f86d081","user":{"id":12345,"tier":"pro"}}}"#;
        let mut batch = Vec::with_capacity((line.len() + 1) * 1000);
        for _ in 0..1000 {
            batch.extend_from_slice(line);
            batch.push(b'\n');
        }
        let rounds = 50usize;
        let start = std::time::Instant::now();
        let mut rows = 0u64;
        for _ in 0..rounds {
            rows += count(&batch, NDJSON, None).unwrap();
        }
        let elapsed = start.elapsed();
        eprintln!(
            "BENCH raw_ndjson_validation: {} rows in {:.2?} ({:.0} rows/s)",
            rows,
            elapsed,
            rows as f64 / elapsed.as_secs_f64()
        );
    }
}
