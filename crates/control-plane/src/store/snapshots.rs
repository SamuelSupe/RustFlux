use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use openraft::{BasicNode, SnapshotMeta};
use redb::{
    AccessGuard, ReadOnlyTable, ReadTransaction, ReadableTable, ReadableTableMetadata,
    TableDefinition,
};

use super::{META, Store, StoreResult, disk};

pub(super) const CHUNKS: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_snapshot_chunks");
const LENGTH: &str = "snapshot_length";
const SNAPSHOT_FILE: &str = "snapshot_file";
const CHUNK_BYTES: usize = 256 * 1024;

type Bytes = AccessGuard<'static, &'static [u8]>;
type Meta = SnapshotMeta<u64, BasicNode>;

pub(super) enum SnapshotInput {
    External(File),
    Legacy { bytes: Bytes, offset: usize },
    Chunked(ChunkReader),
}

pub(super) struct ChunkReader {
    table: ReadOnlyTable<u64, &'static [u8]>,
    current: Option<Bytes>,
    index: u64,
    offset: usize,
    remaining: u64,
}

impl Read for SnapshotInput {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::External(file) => file.read(output),
            Self::Legacy { bytes, offset } => {
                let count = (&bytes.value()[*offset..]).read(output)?;
                *offset += count;
                Ok(count)
            }
            Self::Chunked(reader) => reader.read(output),
        }
    }
}

impl Read for ChunkReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.remaining == 0 {
            return Ok(0);
        }
        if self
            .current
            .as_ref()
            .is_none_or(|chunk| chunk.value().len() == self.offset)
        {
            let chunk = self
                .table
                .get(self.index)
                .map_err(io::Error::other)?
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "missing snapshot chunk")
                })?;
            let expected = self.remaining.min(CHUNK_BYTES as u64) as usize;
            if chunk.value().len() != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid snapshot chunk length",
                ));
            }
            self.current = Some(chunk);
            self.offset = 0;
            self.index += 1;
        }
        let chunk = self
            .current
            .as_ref()
            .expect("loaded snapshot chunk")
            .value();
        let count = (&chunk[self.offset..]).read(output)?;
        self.offset += count;
        self.remaining -= count as u64;
        Ok(count)
    }
}

pub(super) fn active_snapshot_file(txn: &ReadTransaction) -> Result<Option<String>> {
    let metadata = txn.open_table(META)?;
    metadata
        .get(SNAPSHOT_FILE)?
        .map(|value| Ok(std::str::from_utf8(value.value())?.to_owned()))
        .transpose()
}

pub(super) fn cleanup_orphan_snapshots(dir: &Path, prefix: &str, active: Option<&str>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with(prefix) && active != Some(name) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

pub(super) fn read_snapshot(
    txn: &ReadTransaction,
    snapshot_dir: &Path,
) -> Result<Option<(Meta, SnapshotInput)>> {
    let metadata = txn.open_table(META)?;
    let input = if let Some(length) = metadata.get(LENGTH)? {
        let length = u64::from_le_bytes(length.value().try_into()?);
        if let Some(name) = metadata.get(SNAPSHOT_FILE)? {
            let name = std::str::from_utf8(name.value())?;
            let path = snapshot_dir.join(name);
            let file = File::open(&path)
                .with_context(|| format!("missing external snapshot file {}", path.display()))?;
            ensure!(
                file.metadata()?.len() == length,
                "invalid external snapshot length"
            );
            SnapshotInput::External(file)
        } else {
            let table = txn.open_table(CHUNKS)?;
            ensure!(
                table.len()? == length.div_ceil(CHUNK_BYTES as u64),
                "invalid snapshot chunk count"
            );
            SnapshotInput::Chunked(ChunkReader {
                table,
                current: None,
                index: 0,
                offset: 0,
                remaining: length,
            })
        }
    } else if let Some(bytes) = metadata.get("snapshot_data")? {
        SnapshotInput::Legacy { bytes, offset: 0 }
    } else {
        return Ok(None);
    };
    let meta = metadata
        .get("snapshot_meta")?
        .context("missing snapshot metadata")?;
    Ok(Some((serde_json::from_slice(meta.value())?, input)))
}

impl Store {
    pub(super) fn save_snapshot(&self, meta: &Meta, file: &mut File) -> StoreResult<()> {
        disk(|| {
            let length = file.seek(SeekFrom::End(0))?;
            file.rewind()?;
            // Stage and fsync the snapshot payload outside redb's single global write
            // transaction so append_to_log and save_vote are never stalled by snapshot I/O.
            let file_name = self.snapshot_file_name(&meta.snapshot_id);
            let target_path = self.snapshot_dir.join(&file_name);
            let mut staged = tempfile::NamedTempFile::new_in(self.snapshot_dir.as_ref())?;
            std::io::copy(file, staged.as_file_mut())?;
            staged.as_file().sync_all()?;
            staged.persist(&target_path).map_err(|err| err.error)?;
            File::open(self.snapshot_dir.as_ref())?.sync_all()?;

            let txn = self.db.begin_write()?;
            let previous = {
                let mut chunks = txn.open_table(CHUNKS)?;
                if chunks.len()? > 0 {
                    chunks.retain_in(0u64.., |_, _| false)?;
                }
                let mut table = txn.open_table(META)?;
                let previous = table
                    .get(SNAPSHOT_FILE)?
                    .and_then(|value| std::str::from_utf8(value.value()).ok().map(str::to_owned));
                table.insert("snapshot_meta", serde_json::to_vec(meta)?.as_slice())?;
                table.insert(LENGTH, length.to_le_bytes().as_slice())?;
                table.insert(SNAPSHOT_FILE, file_name.as_bytes())?;
                table.remove("snapshot_data")?;
                previous
            };
            let persisted = self.piggyback_committed(&txn)?;
            txn.commit()?;
            if let Some(committed) = persisted {
                self.mark_committed_persisted(committed);
            }
            if let Some(previous) = previous
                && previous != file_name
            {
                let _opening = self.snapshot_open.lock().expect("snapshot open lock");
                let _ = fs::remove_file(self.snapshot_dir.join(previous));
            }
            file.rewind()?;
            Ok(())
        })
    }
}
