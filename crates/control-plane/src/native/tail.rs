use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::Arc;

use super::protocol::{EntryPayload, LogEntry};

const MAX_ENTRIES: usize = 4096;
const MAX_BYTES: usize = 64 * 1024 * 1024;

// The WAL stores just the command or membership. Allow for the JSON wrapper,
// two decimal u64s and a separator when replicating an entry.
pub(super) fn replication_bytes(payload_bytes: u32) -> usize {
    payload_bytes as usize + 128
}

#[derive(Clone, Debug, Default)]
pub(super) struct LogTail {
    entries: VecDeque<(Arc<LogEntry>, usize)>,
    bytes: usize,
}

impl LogTail {
    // The leader can start replication before the WAL thread has encoded
    // this entry. Measure it once, without allocating a second payload.
    pub(super) fn push(&mut self, entry: &Arc<LogEntry>) {
        let mut size = Size(0);
        let result = match &entry.payload {
            EntryPayload::Noop => Ok(()),
            EntryPayload::Command(cmd) => serde_json::to_writer(&mut size, cmd),
            EntryPayload::ConfChange(cc) => serde_json::to_writer(&mut size, cc),
        };
        let len = result
            .ok()
            .and_then(|_| u32::try_from(size.0).ok())
            .unwrap_or(MAX_BYTES as u32);
        self.push_encoded(Arc::clone(entry), len);
    }

    pub(super) fn push_encoded(&mut self, entry: Arc<LogEntry>, payload_bytes: u32) {
        let bytes = replication_bytes(payload_bytes);
        while self.entries.len() >= MAX_ENTRIES || self.bytes + bytes > MAX_BYTES {
            let Some((_, evicted)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= evicted;
        }
        self.entries.push_back((entry, bytes));
        self.bytes += bytes;
    }

    pub(super) fn truncate_from(&mut self, index: u64) {
        while self.entries.back().is_some_and(|(e, _)| e.index >= index) {
            self.bytes -= self.entries.pop_back().unwrap().1;
        }
    }

    pub(super) fn prune_before(&mut self, index: u64) {
        while self.entries.front().is_some_and(|(e, _)| e.index < index) {
            self.bytes -= self.entries.pop_front().unwrap().1;
        }
    }

    pub(super) fn read(
        &self,
        start: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Option<Vec<Arc<LogEntry>>> {
        let skip = start.checked_sub(self.entries.front()?.0.index)? as usize;
        let mut out = Vec::new();
        let mut bytes = 0;
        for (entry, size) in self.entries.iter().skip(skip).take(limit) {
            // One legal entry may exceed the target. Never stall that cursor.
            if !out.is_empty() && bytes + size > max_bytes {
                break;
            }
            bytes += size;
            out.push(Arc::clone(entry));
        }
        Some(out)
    }
}

struct Size(usize);

impl Write for Size {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
