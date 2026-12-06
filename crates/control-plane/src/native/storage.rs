use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};

use super::protocol::{ClusterMeta, HardState, LogEntry, NodeId, SnapshotMeta};
use crate::state::Catalog;

const HARD_STATE_MAGIC: &[u8; 4] = b"RFHS";
const WAL_MAGIC: &[u8; 4] = b"RFWL";
const SNAP_MAGIC: &[u8; 4] = b"RFSN";
const WAL_HEADER_LEN: usize = 56;
const SNAP_HEADER_LEN: usize = 20;
const SNAP_TRAILER_LEN: usize = 36;
const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_WAL_ENTRY_BYTES: usize = 32 * 1024 * 1024;
const TAIL_CACHE_CAPACITY: usize = 4096;
const SNAPSHOT_RETAIN_COUNT: usize = 2;
pub(super) const COMPACT_RETAIN_TAIL: u64 = 2048;

const ENCODING_RAW: u8 = 0;
const ENCODING_ZSTD: u8 = 1;

#[derive(Clone, Copy, Debug)]
struct EntryLoc {
    term: u64,
    seg_first_index: u64,
    offset: u64,
    payload_len: u32,
}

struct ActiveSegment {
    first_index: u64,
    file: File,
    len: u64,
}

struct IncomingSnapshot {
    meta: SnapshotMeta,
    path: PathBuf,
    file: File,
    written: u64,
    hasher: Sha256,
}

pub(super) struct LocalStore {
    root: PathBuf,
    wal_dir: PathBuf,
    snap_dir: PathBuf,
    _lock: File,
    segment_bytes: u64,
    hard_state: HardState,
    snapshot: Option<SnapshotMeta>,
    /// Log entries present in local WAL segments, keyed by `log_index`.
    locations: BTreeMap<u64, EntryLoc>,
    /// In-memory cache of the most recent log entries to serve steady-state reads without disk seeks.
    tail_cache: VecDeque<Arc<LogEntry>>,
    active_seg: Option<ActiveSegment>,
    append_rollback_failed: bool,
    incoming_snap: Option<IncomingSnapshot>,
    compressor: wal_format::ZstdCompressor,
    encode_buf: Vec<u8>,
    batch_buf: Vec<u8>,
    locs_buf: Vec<(u64, u64, u64, u32)>,
}

impl LocalStore {
    pub(super) fn open(root: &Path, node_id: NodeId, cluster_id: &str) -> Result<Self> {
        Self::open_with_segment_bytes(root, node_id, cluster_id, DEFAULT_SEGMENT_BYTES)
    }

    pub(super) fn open_with_segment_bytes(
        root: &Path,
        node_id: NodeId,
        cluster_id: &str,
        segment_bytes: u64,
    ) -> Result<Self> {
        let wal_dir = root.join("wal");
        let snap_dir = root.join("snapshots");
        fs::create_dir_all(&wal_dir).context("create WAL directory")?;
        fs::create_dir_all(&snap_dir).context("create snapshots directory")?;

        let lock_path = root.join("meta.lock");
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .context("open metadata lock file")?;
        lock.try_lock().with_context(|| {
            format!(
                "metadata directory {} is already locked by another process",
                root.display()
            )
        })?;

        cleanup_stale_temps(root, &snap_dir);
        verify_or_init_cluster_meta(root, node_id, cluster_id)?;
        let hard_state = read_hard_state(root)?;
        let snapshot = find_latest_valid_snapshot(&snap_dir)?;

        let mut store = Self {
            root: root.to_path_buf(),
            wal_dir,
            snap_dir,
            _lock: lock,
            segment_bytes: segment_bytes.max(4096),
            hard_state,
            snapshot,
            locations: BTreeMap::new(),
            tail_cache: VecDeque::with_capacity(TAIL_CACHE_CAPACITY),
            active_seg: None,
            append_rollback_failed: false,
            incoming_snap: None,
            compressor: wal_format::ZstdCompressor::new(1)?,
            encode_buf: Vec::with_capacity(4096),
            batch_buf: Vec::with_capacity(64 * 1024),
            locs_buf: Vec::with_capacity(256),
        };
        store.recover_wal()?;
        Ok(store)
    }

    pub(super) fn hard_state(&self) -> HardState {
        self.hard_state.clone()
    }

    pub(super) fn save_hard_state(&mut self, state: HardState) -> Result<()> {
        if self.hard_state == state {
            return Ok(());
        }
        write_hard_state(&self.root, &state)?;
        self.hard_state = state;
        Ok(())
    }

    pub(super) fn snapshot_meta(&self) -> Option<SnapshotMeta> {
        self.snapshot.clone()
    }

    pub(super) fn snapshot_index(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(0, |meta| meta.last_included_index)
    }

    pub(super) fn snapshot_term(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(0, |meta| meta.last_included_term)
    }

    pub(super) fn last_index(&self) -> u64 {
        self.locations
            .last_key_value()
            .map_or(self.snapshot_index(), |(&idx, _)| idx)
    }

    pub(super) fn last_term(&self) -> u64 {
        self.locations
            .last_key_value()
            .map_or(self.snapshot_term(), |(_, loc)| loc.term)
    }

    pub(super) fn first_wal_index(&self) -> Option<u64> {
        self.locations.first_key_value().map(|(&idx, _)| idx)
    }

    pub(super) fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if let Some(meta) = &self.snapshot
            && index == meta.last_included_index
        {
            return Some(meta.last_included_term);
        }
        self.locations.get(&index).map(|loc| loc.term)
    }

    /// Find the first log index in local WAL whose term equals `target_term` at or before `at_index`.
    pub(super) fn first_index_of_term(&self, target_term: u64, at_index: u64) -> u64 {
        let mut first = at_index;
        for (&idx, loc) in self.locations.range(..=at_index).rev() {
            if loc.term == target_term {
                first = idx;
            } else {
                break;
            }
        }
        if self.snapshot_term() == target_term && self.snapshot_index() > 0 {
            first = first.min(self.snapshot_index());
        }
        first
    }

    pub(super) fn append_entries(&mut self, entries: &[Arc<LogEntry>]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        ensure!(
            !self.append_rollback_failed,
            "WAL append rollback failed; restart required"
        );
        let expected_start = self.last_index() + 1;
        ensure!(
            entries[0].index == expected_start,
            "non-contiguous WAL append: expected {}, got {}",
            expected_start,
            entries[0].index
        );
        for pair in entries.windows(2) {
            ensure!(
                pair[1].index == pair[0].index + 1,
                "non-contiguous batch entry {} after {}",
                pair[1].index,
                pair[0].index
            );
        }

        // Pre-encode all frames into reusable scratch buffers before mutating the active segment
        // file so serialization errors leave on-disk state untouched with zero per-entry Vec allocs.
        self.batch_buf.clear();
        self.locs_buf.clear();
        for entry in entries {
            let rel_offset = self.batch_buf.len() as u64;
            self.encode_buf.clear();
            serde_json::to_writer(&mut self.encode_buf, &entry.payload)?;
            ensure!(
                self.encode_buf.len() < MAX_WAL_ENTRY_BYTES,
                "WAL entry exceeds size limit"
            );
            let (tag, body_slice): (u8, &[u8]) = if self.encode_buf.len() > 512 {
                let compressed = self.compressor.compress(&self.encode_buf)?;
                if compressed.len() < self.encode_buf.len() {
                    (ENCODING_ZSTD, compressed)
                } else {
                    (ENCODING_RAW, &self.encode_buf)
                }
            } else {
                (ENCODING_RAW, &self.encode_buf)
            };
            let payload_len = u32::try_from(1 + body_slice.len()).context("WAL frame too large")?;
            let checksum =
                frame_checksum_tagged(entry.index, entry.term, payload_len, tag, body_slice);
            self.batch_buf.extend_from_slice(WAL_MAGIC);
            self.batch_buf.extend_from_slice(&payload_len.to_le_bytes());
            self.batch_buf.extend_from_slice(&entry.index.to_le_bytes());
            self.batch_buf.extend_from_slice(&entry.term.to_le_bytes());
            self.batch_buf.extend_from_slice(&checksum);
            self.batch_buf.push(tag);
            self.batch_buf.extend_from_slice(body_slice);
            self.locs_buf
                .push((entry.index, entry.term, rel_offset, payload_len));
        }
        let total_bytes = self.batch_buf.len() as u64;

        let need_rotate = match &self.active_seg {
            None => true,
            Some(seg) => seg.len > 0 && seg.len + total_bytes > self.segment_bytes,
        };
        if need_rotate {
            self.open_new_segment(entries[0].index)?;
        }

        let seg = self.active_seg.as_mut().expect("active WAL segment");
        let seg_first = seg.first_index;
        let start_offset = seg.len;
        if let Err(error) = seg
            .file
            .write_all(&self.batch_buf)
            .and_then(|()| seg.file.sync_data())
        {
            // A failed append can move the cursor and leave a partial suffix behind.
            let rollback = seg
                .file
                .set_len(start_offset)
                .and_then(|()| seg.file.seek(SeekFrom::Start(start_offset)))
                .and_then(|_| seg.file.sync_data());
            if let Err(rollback) = rollback {
                self.append_rollback_failed = true;
                return Err(anyhow::anyhow!(
                    "WAL append failed: {error}; rollback failed: {rollback}"
                ));
            }
            return Err(error.into());
        }
        seg.len = start_offset + total_bytes;

        for &(idx, term, rel_offset, payload_len) in &self.locs_buf {
            self.locations.insert(
                idx,
                EntryLoc {
                    term,
                    seg_first_index: seg_first,
                    offset: start_offset + rel_offset,
                    payload_len,
                },
            );
        }
        for entry in entries {
            if self.tail_cache.len() == TAIL_CACHE_CAPACITY {
                self.tail_cache.pop_front();
            }
            self.tail_cache.push_back(Arc::clone(entry));
        }
        // Shrink scratch buffers only if an unusually huge batch grew them past 16 MiB.
        if self.batch_buf.capacity() > 16 * 1024 * 1024 {
            self.batch_buf = Vec::with_capacity(64 * 1024);
        }
        if self.encode_buf.capacity() > 4 * 1024 * 1024 {
            self.encode_buf = Vec::with_capacity(4096);
        }
        Ok(())
    }

    /// Truncate uncommitted log entries starting at `from_index` (inclusive) upon leader conflict.
    pub(super) fn truncate_from(&mut self, from_index: u64) -> Result<()> {
        if from_index > self.last_index() {
            return Ok(());
        }
        ensure!(
            from_index > self.snapshot_index(),
            "cannot truncate into committed snapshot index {}",
            self.snapshot_index()
        );
        let Some(&first_drop) = self.locations.get(&from_index) else {
            return Ok(());
        };

        self.active_seg = None;
        let mut remove_segs = Vec::new();
        for seg_first in list_segments(&self.wal_dir)? {
            if seg_first > first_drop.seg_first_index
                || (seg_first == first_drop.seg_first_index && first_drop.offset == 0)
            {
                remove_segs.push(seg_first);
            }
        }
        for seg_first in remove_segs {
            let path = segment_path(&self.wal_dir, seg_first);
            if path.exists() {
                fs::remove_file(&path)?;
            }
        }
        if first_drop.offset > 0 {
            let path = segment_path(&self.wal_dir, first_drop.seg_first_index);
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            file.set_len(first_drop.offset)?;
            file.sync_all()?;
            file.seek(SeekFrom::End(0))?;
            self.active_seg = Some(ActiveSegment {
                first_index: first_drop.seg_first_index,
                file,
                len: first_drop.offset,
            });
        }
        sync_dir(&self.wal_dir)?;

        self.locations.split_off(&from_index);
        while self
            .tail_cache
            .back()
            .is_some_and(|entry| entry.index >= from_index)
        {
            self.tail_cache.pop_back();
        }
        Ok(())
    }

    /// Fast RAM-only slice from the in-memory tail cache; returns `None` if disk I/O is needed.
    pub(super) fn read_cached_entries(
        &self,
        start_index: u64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Option<Vec<Arc<LogEntry>>> {
        if max_entries == 0 || start_index > self.last_index() {
            return Some(Vec::new());
        }
        let first_cached = self.tail_cache.front()?;
        if start_index < first_cached.index {
            return None;
        }
        let skip = (start_index - first_cached.index) as usize;
        let mut out = Vec::new();
        let mut approx_bytes = 0usize;
        for entry in self.tail_cache.iter().skip(skip).take(max_entries) {
            let est = self
                .locations
                .get(&entry.index)
                .map_or(256, |loc| loc.payload_len as usize);
            if !out.is_empty() && approx_bytes + est > max_bytes {
                break;
            }
            approx_bytes += est;
            out.push(Arc::clone(entry));
        }
        Some(out)
    }

    /// Read contiguous entries starting at `start_index` up to `max_entries` and `max_bytes`.
    pub(super) fn read_entries(
        &self,
        start_index: u64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Vec<Arc<LogEntry>>> {
        if let Some(cached) = self.read_cached_entries(start_index, max_entries, max_bytes) {
            return Ok(cached);
        }

        let mut out = Vec::new();
        let mut approx_bytes = 0usize;
        let mut opened: Option<(u64, File)> = None;
        for (&idx, loc) in self.locations.range(start_index..) {
            if out.len() >= max_entries {
                break;
            }
            if !out.is_empty() && approx_bytes + loc.payload_len as usize > max_bytes {
                break;
            }
            let file = match &mut opened {
                Some((seg_id, file)) if *seg_id == loc.seg_first_index => file,
                slot => {
                    let path = segment_path(&self.wal_dir, loc.seg_first_index);
                    let file = File::open(&path)
                        .with_context(|| format!("open WAL segment {}", path.display()))?;
                    &mut slot.insert((loc.seg_first_index, file)).1
                }
            };
            file.seek(SeekFrom::Start(loc.offset))?;
            let entry = read_single_frame(file)?
                .with_context(|| format!("missing WAL entry at index {idx}"))?;
            ensure!(
                entry.index == idx && entry.term == loc.term,
                "WAL index metadata mismatch at {idx}"
            );
            approx_bytes += loc.payload_len as usize;
            out.push(Arc::new(entry));
        }
        Ok(out)
    }

    pub(super) fn snapshot_terms_and_tail(&self) -> (u64, Vec<u64>, VecDeque<Arc<LogEntry>>) {
        let base = self
            .locations
            .first_key_value()
            .map_or(self.snapshot_index() + 1, |(&k, _)| k);
        let terms: Vec<u64> = self.locations.values().map(|loc| loc.term).collect();
        (base, terms, self.tail_cache.clone())
    }

    pub(super) fn load_snapshot_catalog(&self) -> Result<Option<(SnapshotMeta, Catalog)>> {
        let Some(meta) = self.snapshot.clone() else {
            return Ok(None);
        };
        let path = snapshot_path(
            &self.snap_dir,
            meta.last_included_index,
            meta.last_included_term,
        );
        let catalog = read_snapshot_file(&path, &meta)?;
        Ok(Some((meta, catalog)))
    }

    pub(super) fn snap_dir(&self) -> PathBuf {
        self.snap_dir.clone()
    }

    pub(super) fn commit_local_snapshot(
        &mut self,
        meta: SnapshotMeta,
        retain_tail: u64,
    ) -> Result<()> {
        let last_index = meta.last_included_index;
        if self
            .snapshot
            .as_ref()
            .is_some_and(|existing| existing.last_included_index >= last_index)
        {
            return Ok(());
        }
        // Close the current WAL segment at snapshot boundaries so subsequent appends roll into
        // a new segment and earlier compacted segments can always be reclaimed regardless of size.
        if self.active_seg.as_ref().is_some_and(|seg| seg.len > 0) {
            self.active_seg = None;
        }
        self.snapshot = Some(meta);
        self.prune_after_snapshot(last_index, retain_tail)?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn write_snapshot(
        &mut self,
        last_index: u64,
        last_term: u64,
        catalog: &Catalog,
    ) -> Result<SnapshotMeta> {
        let staged = encode_snapshot_to_tmp(&self.snap_dir, last_index, last_term, catalog)?;
        let meta = finalize_snapshot(staged)?;
        self.commit_local_snapshot(meta.clone(), COMPACT_RETAIN_TAIL)?;
        Ok(meta)
    }

    #[cfg(test)]
    pub(super) fn read_snapshot_chunk(
        &self,
        meta: &SnapshotMeta,
        offset: u64,
        max_len: usize,
    ) -> Result<(Vec<u8>, bool)> {
        read_snapshot_chunk_file(&self.snap_dir, meta, offset, max_len)
    }

    /// Receive a streamed snapshot chunk from the leader. Returns `Some(Catalog)` once complete
    /// and verified.
    pub(super) fn receive_snapshot_chunk(
        &mut self,
        meta: SnapshotMeta,
        offset: u64,
        data: &[u8],
        done: bool,
    ) -> Result<Option<Catalog>> {
        if offset == 0 {
            let tmp = self.snap_dir.join("incoming.snap.tmp");
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            self.incoming_snap = Some(IncomingSnapshot {
                meta: meta.clone(),
                path: tmp,
                file,
                written: 0,
                hasher: Sha256::new(),
            });
        }
        let incoming = self
            .incoming_snap
            .as_mut()
            .context("snapshot chunk received without initial offset 0")?;
        ensure!(
            incoming.meta == meta && incoming.written == offset,
            "out-of-order or mismatched snapshot chunk"
        );
        incoming.file.write_all(data)?;
        incoming.hasher.update(data);
        incoming.written += data.len() as u64;
        ensure!(
            incoming.written <= incoming.meta.size,
            "incoming snapshot exceeds declared size"
        );
        if !done {
            return Ok(None);
        }

        let incoming = self.incoming_snap.take().expect("incoming snapshot");
        ensure!(
            incoming.written == incoming.meta.size,
            "incoming snapshot truncated"
        );
        let digest: [u8; 32] = incoming.hasher.finalize().into();
        ensure!(
            digest == incoming.meta.sha256,
            "incoming snapshot SHA-256 mismatch"
        );
        incoming.file.sync_all()?;
        drop(incoming.file);

        let final_path = snapshot_path(
            &self.snap_dir,
            incoming.meta.last_included_index,
            incoming.meta.last_included_term,
        );
        let catalog = read_snapshot_file(&incoming.path, &incoming.meta)?;
        fs::rename(&incoming.path, &final_path)?;
        sync_dir(&self.snap_dir)?;

        // Drop all local WAL segments superseded by the installed snapshot.
        self.active_seg = None;
        self.locations.clear();
        self.tail_cache.clear();
        for seg_first in list_segments(&self.wal_dir)? {
            let path = segment_path(&self.wal_dir, seg_first);
            let _ = fs::remove_file(path);
        }
        sync_dir(&self.wal_dir)?;
        self.snapshot = Some(incoming.meta.clone());
        prune_old_snapshots(&self.snap_dir, SNAPSHOT_RETAIN_COUNT)?;
        Ok(Some(catalog))
    }

    fn prune_after_snapshot(&mut self, snapshot_index: u64, retain_tail: u64) -> Result<()> {
        prune_old_snapshots(&self.snap_dir, SNAPSHOT_RETAIN_COUNT)?;
        let keep_from = snapshot_index.saturating_sub(retain_tail);
        if keep_from == 0 {
            return Ok(());
        }
        let segments = list_segments(&self.wal_dir)?;
        if segments.len() <= 1 {
            return Ok(());
        }
        let active_first = self.active_seg.as_ref().map(|s| s.first_index);
        for pair in segments.windows(2) {
            let seg_first = pair[0];
            let next_first = pair[1];
            // A segment is safe to delete once every entry in it is strictly below `keep_from`.
            if next_first <= keep_from && Some(seg_first) != active_first {
                let path = segment_path(&self.wal_dir, seg_first);
                if path.exists() {
                    fs::remove_file(&path)?;
                }
                self.locations = self.locations.split_off(&next_first);
                while self
                    .tail_cache
                    .front()
                    .is_some_and(|entry| entry.index < next_first)
                {
                    self.tail_cache.pop_front();
                }
            }
        }
        sync_dir(&self.wal_dir)?;
        Ok(())
    }

    fn open_new_segment(&mut self, first_index: u64) -> Result<()> {
        let path = segment_path(&self.wal_dir, first_index);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        sync_dir(&self.wal_dir)?;
        self.active_seg = Some(ActiveSegment {
            first_index,
            file,
            len: 0,
        });
        Ok(())
    }

    fn recover_wal(&mut self) -> Result<()> {
        let segments = list_segments(&self.wal_dir)?;
        let last_seg = segments.last().copied();
        let snap_index = self.snapshot_index();
        let mut expected_live: Option<u64> = None;
        let mut removed_any = false;

        for seg_first in segments {
            let is_last = Some(seg_first) == last_seg;
            let path = segment_path(&self.wal_dir, seg_first);
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            let file_len = file.metadata()?.len();
            let mut offset = 0u64;
            let mut seg_expected: Option<u64> = None;
            let mut seg_last_index: Option<u64> = None;
            let mut truncated = false;

            {
                let mut reader = BufReader::with_capacity(64 * 1024, &file);
                while offset < file_len {
                    match read_single_frame_with_len(&mut reader) {
                        Ok(Some((entry, payload_len, frame_bytes))) => {
                            if let Some(expected) = seg_expected {
                                ensure!(
                                    entry.index == expected,
                                    "WAL gap or overlap in {}: expected {}, got {}",
                                    path.display(),
                                    expected,
                                    entry.index
                                );
                            }
                            seg_expected = Some(entry.index + 1);
                            seg_last_index = Some(entry.index);
                            if entry.index > snap_index {
                                if let Some(expected) = expected_live {
                                    ensure!(
                                        entry.index == expected,
                                        "WAL gap across segments in {}: expected {}, got {}",
                                        path.display(),
                                        expected,
                                        entry.index
                                    );
                                } else {
                                    ensure!(
                                        entry.index == snap_index + 1,
                                        "WAL gap after snapshot in {}: snapshot={}, first live entry={}",
                                        path.display(),
                                        snap_index,
                                        entry.index
                                    );
                                }
                                expected_live = Some(entry.index + 1);
                                self.locations.insert(
                                    entry.index,
                                    EntryLoc {
                                        term: entry.term,
                                        seg_first_index: seg_first,
                                        offset,
                                        payload_len,
                                    },
                                );
                                if self.tail_cache.len() == TAIL_CACHE_CAPACITY {
                                    self.tail_cache.pop_front();
                                }
                                self.tail_cache.push_back(Arc::new(entry));
                            }
                            offset += frame_bytes;
                        }
                        Ok(None) => break,
                        Err(err) if is_last => {
                            // A power loss or SIGKILL can leave a torn frame at the active tail.
                            tracing::warn!(
                                path = %path.display(),
                                valid_offset = offset,
                                file_len,
                                %err,
                                "truncating torn WAL tail frame during recovery"
                            );
                            truncated = true;
                            break;
                        }
                        Err(err) => {
                            return Err(err).with_context(|| {
                                format!("corrupted historical WAL segment {}", path.display())
                            });
                        }
                    }
                }
            }

            if truncated {
                file.set_len(offset)?;
                file.sync_all()?;
            }

            // Drop empty segments or segments fully superseded by a durable snapshot (for example
            // if a crash occurred after renaming an installed snapshot before removing old WALs).
            if seg_last_index.is_none_or(|last| last <= snap_index) {
                drop(file);
                let _ = fs::remove_file(&path);
                removed_any = true;
                continue;
            }

            if is_last {
                file.seek(SeekFrom::Start(offset))?;
                self.active_seg = Some(ActiveSegment {
                    first_index: seg_first,
                    file,
                    len: offset,
                });
            }
        }

        if removed_any {
            sync_dir(&self.wal_dir)?;
        }
        Ok(())
    }
}

/// Lock-free snapshot chunk reader so streaming snapshots to lagging followers never blocks
/// `LocalStore` WAL appends on the active leader.
pub(super) fn read_snapshot_chunk_file(
    snap_dir: &Path,
    meta: &SnapshotMeta,
    offset: u64,
    max_len: usize,
) -> Result<(Vec<u8>, bool)> {
    let path = snapshot_path(snap_dir, meta.last_included_index, meta.last_included_term);
    let mut file = File::open(&path)?;
    let len = file.metadata()?.len();
    ensure!(len == meta.size, "snapshot file size mismatch");
    ensure!(offset <= len, "snapshot chunk offset out of bounds");
    file.seek(SeekFrom::Start(offset))?;
    let to_read = (len - offset).min(max_len as u64) as usize;
    let mut buf = vec![0u8; to_read];
    file.read_exact(&mut buf)?;
    let done = offset + to_read as u64 >= len;
    Ok((buf, done))
}

fn cleanup_stale_temps(root: &Path, snap_dir: &Path) {
    for name in ["hard_state.tmp", "cluster.json.tmp"] {
        let path = root.join(name);
        if path.exists() {
            let _ = fs::remove_file(path);
        }
    }
    if let Ok(entries) = fs::read_dir(snap_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_str().is_some_and(|s| s.ends_with(".tmp")) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

fn verify_or_init_cluster_meta(root: &Path, node_id: NodeId, cluster_id: &str) -> Result<()> {
    let path = root.join("cluster.json");
    if path.exists() {
        let bytes = fs::read(&path)?;
        let existing: ClusterMeta = serde_json::from_slice(&bytes)?;
        ensure!(
            existing.cluster_id == cluster_id && existing.node_id == node_id,
            "metadata directory belongs to node {} of cluster {}, not node {} of cluster {}",
            existing.node_id,
            existing.cluster_id,
            node_id,
            cluster_id
        );
        return Ok(());
    }
    let meta = ClusterMeta {
        cluster_id: cluster_id.to_owned(),
        node_id,
    };
    let tmp = root.join("cluster.json.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(&meta)?)?;
    file.sync_all()?;
    fs::rename(&tmp, &path)?;
    sync_dir(root)?;
    Ok(())
}

fn read_hard_state(root: &Path) -> Result<HardState> {
    let path = root.join("hard_state.bin");
    if !path.exists() {
        return Ok(HardState::default());
    }
    let bytes = fs::read(&path)?;
    ensure!(
        bytes.len() == 56 && &bytes[..4] == HARD_STATE_MAGIC,
        "invalid hard_state.bin"
    );
    let digest: [u8; 32] = Sha256::digest(&bytes[..24]).into();
    ensure!(digest == bytes[24..56], "hard_state.bin checksum mismatch");
    let current_term = u64::from_le_bytes(bytes[4..12].try_into()?);
    let voted_for = match bytes[12] {
        0 => None,
        1 => Some(u64::from_le_bytes(bytes[13..21].try_into()?)),
        _ => bail!("invalid voted_for tag in hard_state.bin"),
    };
    Ok(HardState {
        current_term,
        voted_for,
    })
}

fn write_hard_state(root: &Path, state: &HardState) -> Result<()> {
    let mut buf = [0u8; 56];
    buf[..4].copy_from_slice(HARD_STATE_MAGIC);
    buf[4..12].copy_from_slice(&state.current_term.to_le_bytes());
    if let Some(vote) = state.voted_for {
        buf[12] = 1;
        buf[13..21].copy_from_slice(&vote.to_le_bytes());
    }
    let digest: [u8; 32] = Sha256::digest(&buf[..24]).into();
    buf[24..56].copy_from_slice(&digest);

    let tmp = root.join("hard_state.tmp");
    let final_path = root.join("hard_state.bin");
    let mut file = File::create(&tmp)?;
    file.write_all(&buf)?;
    file.sync_all()?;
    fs::rename(&tmp, &final_path)?;
    sync_dir(root)?;
    Ok(())
}

fn decode_entry_payload(bytes: &[u8]) -> Result<super::protocol::EntryPayload> {
    let (&tag, rest) = bytes.split_first().context("empty WAL entry payload")?;
    match tag {
        ENCODING_RAW => Ok(serde_json::from_slice(rest)?),
        ENCODING_ZSTD => {
            let decoded = wal_format::zstd_decompress(rest, MAX_WAL_ENTRY_BYTES)?;
            Ok(serde_json::from_slice(&decoded)?)
        }
        _ => bail!("unknown WAL entry encoding tag {tag}"),
    }
}

fn frame_checksum_tagged(index: u64, term: u64, len: u32, tag: u8, body: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(WAL_MAGIC);
    hasher.update(len.to_le_bytes());
    hasher.update(index.to_le_bytes());
    hasher.update(term.to_le_bytes());
    hasher.update([tag]);
    hasher.update(body);
    hasher.finalize().into()
}

fn frame_checksum(index: u64, term: u64, len: u32, payload: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(WAL_MAGIC);
    hasher.update(len.to_le_bytes());
    hasher.update(index.to_le_bytes());
    hasher.update(term.to_le_bytes());
    hasher.update(payload);
    hasher.finalize().into()
}

fn read_single_frame<R: Read>(reader: &mut R) -> Result<Option<LogEntry>> {
    Ok(read_single_frame_with_len(reader)?.map(|(entry, _, _)| entry))
}

fn read_single_frame_with_len<R: Read>(reader: &mut R) -> Result<Option<(LogEntry, u32, u64)>> {
    let mut header = [0u8; WAL_HEADER_LEN];
    let n = read_full_or_eof(reader, &mut header)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(n == WAL_HEADER_LEN, "truncated WAL frame header");
    ensure!(&header[..4] == WAL_MAGIC, "invalid WAL frame magic");
    let len = u32::from_le_bytes(header[4..8].try_into()?);
    ensure!(
        (len as usize) <= MAX_WAL_ENTRY_BYTES,
        "WAL frame length exceeds limit"
    );
    let index = u64::from_le_bytes(header[8..16].try_into()?);
    let term = u64::from_le_bytes(header[16..24].try_into()?);
    let expected_sum: [u8; 32] = header[24..56].try_into()?;

    let mut payload = vec![0u8; len as usize];
    reader
        .read_exact(&mut payload)
        .context("truncated WAL frame payload")?;
    let actual_sum = frame_checksum(index, term, len, &payload);
    ensure!(actual_sum == expected_sum, "WAL frame checksum mismatch");
    let entry_payload = decode_entry_payload(&payload)?;
    Ok(Some((
        LogEntry {
            index,
            term,
            payload: entry_payload,
        },
        len,
        (WAL_HEADER_LEN + len as usize) as u64,
    )))
}

fn read_full_or_eof<R: Read>(reader: &mut R, mut buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0;
    while !buf.is_empty() {
        match reader.read(buf) {
            Ok(0) => break,
            Ok(n) => {
                total += n;
                buf = &mut buf[n..];
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(total)
}

fn segment_path(wal_dir: &Path, first_index: u64) -> PathBuf {
    wal_dir.join(format!("{first_index:020}.seg"))
}

fn list_segments(wal_dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(stem) = name.strip_suffix(".seg")
            && let Ok(id) = stem.parse::<u64>()
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn snapshot_path(snap_dir: &Path, last_index: u64, last_term: u64) -> PathBuf {
    snap_dir.join(format!("{last_index:020}-{last_term:012}.snap"))
}

fn list_snapshots(snap_dir: &Path) -> Result<Vec<(u64, u64, PathBuf)>> {
    let mut list = Vec::new();
    for entry in fs::read_dir(snap_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(stem) = name.strip_suffix(".snap")
            && let Some((idx, term)) = stem.split_once('-')
            && let (Ok(idx), Ok(term)) = (idx.parse::<u64>(), term.parse::<u64>())
        {
            list.push((idx, term, entry.path()));
        }
    }
    list.sort_by_key(|(idx, term, _)| (*idx, *term));
    Ok(list)
}

fn find_latest_valid_snapshot(snap_dir: &Path) -> Result<Option<SnapshotMeta>> {
    let list = list_snapshots(snap_dir)?;
    for (idx, term, path) in list.into_iter().rev() {
        match verify_snapshot_file(&path, idx, term) {
            Ok(meta) => return Ok(Some(meta)),
            Err(err) => {
                tracing::warn!(path = %path.display(), %err, "ignoring invalid snapshot file");
            }
        }
    }
    Ok(None)
}

fn prune_old_snapshots(snap_dir: &Path, keep: usize) -> Result<()> {
    let list = list_snapshots(snap_dir)?;
    if list.len() <= keep {
        return Ok(());
    }
    for (_, _, path) in &list[..list.len() - keep] {
        let _ = fs::remove_file(path);
    }
    sync_dir(snap_dir)?;
    Ok(())
}

struct HashingWriter<W> {
    inner: W,
    hasher: Sha256,
    written: u64,
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub(super) struct StagedSnapshot {
    snap_dir: PathBuf,
    tmp_path: PathBuf,
    final_path: PathBuf,
    file: File,
    meta: SnapshotMeta,
}

/// Phase 1 (called under a read lock on `AppliedState`): stream-encode header + zstd catalog
/// + trailer into a temporary file so `(last_index, last_term, catalog)` are strictly consistent.
pub(super) fn encode_snapshot_to_tmp(
    snap_dir: &Path,
    last_index: u64,
    last_term: u64,
    catalog: &Catalog,
) -> Result<StagedSnapshot> {
    let tmp_path = snap_dir.join(format!("{last_index:020}-{last_term:012}.snap.tmp"));
    let final_path = snapshot_path(snap_dir, last_index, last_term);
    let file = File::create(&tmp_path)?;
    let mut writer = HashingWriter {
        inner: BufWriter::with_capacity(64 * 1024, file),
        hasher: Sha256::new(),
        written: 0,
    };
    writer.write_all(SNAP_MAGIC)?;
    writer.write_all(&last_index.to_le_bytes())?;
    writer.write_all(&last_term.to_le_bytes())?;
    let mut writer =
        wal_format::zstd_write_stream(writer, 3, |out| crate::snapshot_codec::write(out, catalog))?;
    let body_digest: [u8; 32] = writer.hasher.clone().finalize().into();
    writer.write_all(&body_digest)?;
    writer.write_all(SNAP_MAGIC)?;
    writer.flush()?;
    let total_size = writer.written;
    let file_sha256: [u8; 32] = writer.hasher.finalize().into();
    let file = writer.inner.into_inner()?;
    Ok(StagedSnapshot {
        snap_dir: snap_dir.to_path_buf(),
        tmp_path,
        final_path,
        file,
        meta: SnapshotMeta {
            last_included_index: last_index,
            last_included_term: last_term,
            size: total_size,
            sha256: file_sha256,
        },
    })
}

/// Phase 2 (called with zero locks held): fsync and atomically publish the snapshot file.
pub(super) fn finalize_snapshot(staged: StagedSnapshot) -> Result<SnapshotMeta> {
    staged.file.sync_all()?;
    drop(staged.file);
    fs::rename(&staged.tmp_path, &staged.final_path)?;
    sync_dir(&staged.snap_dir)?;
    Ok(staged.meta)
}

fn verify_snapshot_file(
    path: &Path,
    expected_idx: u64,
    expected_term: u64,
) -> Result<SnapshotMeta> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    ensure!(
        size >= (SNAP_HEADER_LEN + SNAP_TRAILER_LEN) as u64,
        "snapshot file too small"
    );
    let mut header = [0u8; SNAP_HEADER_LEN];
    file.read_exact(&mut header)?;
    ensure!(&header[..4] == SNAP_MAGIC, "invalid snapshot header magic");
    let idx = u64::from_le_bytes(header[4..12].try_into()?);
    let term = u64::from_le_bytes(header[12..20].try_into()?);
    ensure!(
        idx == expected_idx && term == expected_term,
        "snapshot header disagrees with filename"
    );

    let mut body_hasher = Sha256::new();
    let mut file_hasher = Sha256::new();
    body_hasher.update(header);
    file_hasher.update(header);

    let body_len = size - (SNAP_HEADER_LEN + SNAP_TRAILER_LEN) as u64;
    let mut remaining = body_len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let take = (remaining as usize).min(buf.len());
        file.read_exact(&mut buf[..take])?;
        body_hasher.update(&buf[..take]);
        file_hasher.update(&buf[..take]);
        remaining -= take as u64;
    }
    let mut trailer = [0u8; SNAP_TRAILER_LEN];
    file.read_exact(&mut trailer)?;
    ensure!(
        &trailer[32..36] == SNAP_MAGIC,
        "invalid snapshot trailer magic"
    );
    let actual_body_digest: [u8; 32] = body_hasher.finalize().into();
    ensure!(
        actual_body_digest == trailer[..32],
        "snapshot body checksum mismatch"
    );
    file_hasher.update(trailer);
    let sha256: [u8; 32] = file_hasher.finalize().into();
    Ok(SnapshotMeta {
        last_included_index: idx,
        last_included_term: term,
        size,
        sha256,
    })
}

fn read_snapshot_file(path: &Path, meta: &SnapshotMeta) -> Result<Catalog> {
    let verified = verify_snapshot_file(path, meta.last_included_index, meta.last_included_term)?;
    ensure!(verified == *meta, "snapshot metadata mismatch");
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(SNAP_HEADER_LEN as u64))?;
    let body_len = meta.size - (SNAP_HEADER_LEN + SNAP_TRAILER_LEN) as u64;
    let limited = BufReader::with_capacity(64 * 1024, file.take(body_len));
    let mut catalog: Catalog =
        wal_format::zstd_read_stream(limited, |reader| crate::snapshot_codec::read_reader(reader))?;
    catalog.rebuild_indexes();
    Ok(catalog)
}

fn sync_dir(path: &Path) -> Result<()> {
    if let Ok(dir) = File::open(path) {
        let _ = dir.sync_all();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::protocol::EntryPayload;
    use crate::{Command, Pipeline, Sink};

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rf_native_{name}_{}", uuid::Uuid::now_v7()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn wal_recovers_torn_tail_truncates_conflicts_and_locks_directory() -> Result<()> {
        let dir = temp_dir("wal");
        {
            let mut store = LocalStore::open_with_segment_bytes(&dir, 1, "cluster-a", 4096)?;
            // Second concurrent handle on the same directory must be rejected by OS file lock.
            assert!(LocalStore::open(&dir, 1, "cluster-a").is_err());

            store.save_hard_state(HardState {
                current_term: 3,
                voted_for: Some(2),
            })?;
            let entries: Vec<Arc<LogEntry>> = (1..=6)
                .map(|i| {
                    Arc::new(LogEntry {
                        index: i,
                        term: if i <= 3 { 1 } else { 2 },
                        payload: EntryPayload::Command(Box::new(Command::Prepare {
                            object: format!("wal/obj-{i}-{}", "x".repeat(120)),
                            now: i * 10,
                        })),
                    })
                })
                .collect();
            store.append_entries(&entries)?;
            assert_eq!(store.last_index(), 6);
            assert_eq!(store.last_term(), 2);
            assert_eq!(store.first_index_of_term(2, 6), 4);

            // Truncate conflicting suffix and overwrite with higher term.
            store.truncate_from(5)?;
            assert_eq!(store.last_index(), 4);
            store.append_entries(&[Arc::new(LogEntry {
                index: 5,
                term: 3,
                payload: EntryPayload::Noop,
            })])?;
            assert_eq!(store.last_term(), 3);
        }

        // Simulate a crash leaving garbage partial bytes at the tail of the latest segment.
        let segs = list_segments(&dir.join("wal"))?;
        let last_seg = segment_path(&dir.join("wal"), *segs.last().unwrap());
        {
            let mut file = OpenOptions::new().append(true).open(&last_seg)?;
            file.write_all(b"RFWL\x99\x00\x00\x00broken_partial_tail")?;
            file.sync_all()?;
        }

        let store = LocalStore::open_with_segment_bytes(&dir, 1, "cluster-a", 4096)?;
        assert_eq!(
            store.hard_state(),
            HardState {
                current_term: 3,
                voted_for: Some(2)
            }
        );
        assert_eq!(store.last_index(), 5);
        assert_eq!(store.last_term(), 3);
        let read_back = store.read_entries(1, 10, 1024 * 1024)?;
        assert_eq!(read_back.len(), 5);
        assert_eq!(read_back[4].term, 3);
        // Cluster mismatch on existing directory must fail loudly.
        drop(store);
        assert!(LocalStore::open(&dir, 2, "cluster-a").is_err());
        assert!(LocalStore::open(&dir, 1, "cluster-b").is_err());
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn streaming_snapshot_roundtrips_and_transfers_in_chunks() -> Result<()> {
        let dir_a = temp_dir("snap_a");
        let dir_b = temp_dir("snap_b");
        let mut store_a = LocalStore::open(&dir_a, 1, "cluster-snap")?;
        let mut catalog = Catalog::default();
        catalog.apply(
            Command::Configure {
                stream: "events".into(),
                pipeline: Box::new(Pipeline {
                    shards: 4,
                    parallelism: 2,
                    autoscale: false,
                    idle_suspend_ms: None,
                    max_backlog_bytes: 1024 * 1024,
                    window_budget: Default::default(),
                    max_state_bytes: crate::default_state_bytes(),
                    raw: Some(Sink::Object {
                        prefix: "raw".into(),
                    }),
                    compute: None,
                }),
                now: Some(100),
                check_pending_routes: true,
            },
            1,
        );
        let meta = store_a.write_snapshot(10, 2, &catalog)?;
        assert_eq!(meta.last_included_index, 10);
        assert_eq!(meta.last_included_term, 2);

        let mut store_b = LocalStore::open(&dir_b, 2, "cluster-snap")?;
        let mut offset = 0u64;
        let restored = loop {
            let (chunk, done) = store_a.read_snapshot_chunk(&meta, offset, 128)?;
            let next_offset = offset + chunk.len() as u64;
            let installed = store_b.receive_snapshot_chunk(meta.clone(), offset, &chunk, done)?;
            offset = next_offset;
            if done {
                break installed.expect("installed snapshot catalog");
            }
        };
        assert!(restored.has_stream("events"));
        assert_eq!(store_b.snapshot_index(), 10);
        assert_eq!(store_b.snapshot_term(), 2);

        let _ = fs::remove_dir_all(&dir_a);
        let _ = fs::remove_dir_all(&dir_b);
        Ok(())
    }

    #[test]
    fn recover_cleans_obsolete_pre_snapshot_wal_and_orphan_temps() -> Result<()> {
        let dir = temp_dir("crash_snap_wal");
        {
            let mut store = LocalStore::open(&dir, 1, "cluster-crash")?;
            let entries: Vec<Arc<LogEntry>> = (1..=5)
                .map(|i| {
                    Arc::new(LogEntry {
                        index: i,
                        term: 1,
                        payload: EntryPayload::Noop,
                    })
                })
                .collect();
            store.append_entries(&entries)?;
            // Simulate a crash after renaming a newer installed snapshot (index 20) BEFORE old
            // WAL segment 1..5 was deleted, plus leftover .tmp files from prior interrupted writes.
            let staged = encode_snapshot_to_tmp(&store.snap_dir(), 20, 3, &Catalog::default())?;
            finalize_snapshot(staged)?;
            fs::write(dir.join("hard_state.tmp"), b"partial")?;
            fs::write(dir.join("cluster.json.tmp"), b"partial")?;
            fs::write(dir.join("snapshots").join("orphan.snap.tmp"), b"partial")?;
        }

        {
            let mut store = LocalStore::open(&dir, 1, "cluster-crash")?;
            assert!(!dir.join("hard_state.tmp").exists());
            assert!(!dir.join("cluster.json.tmp").exists());
            assert!(!dir.join("snapshots").join("orphan.snap.tmp").exists());
            assert!(list_segments(&dir.join("wal"))?.is_empty());
            assert_eq!(store.snapshot_index(), 20);
            assert_eq!(store.last_index(), 20);

            store.append_entries(&[Arc::new(LogEntry {
                index: 21,
                term: 3,
                payload: EntryPayload::Noop,
            })])?;
            assert_eq!(store.last_index(), 21);
        }

        // Confirm subsequent restart recovers index 21 cleanly with no WAL gap error.
        let reopened = LocalStore::open(&dir, 1, "cluster-crash")?;
        assert_eq!(reopened.snapshot_index(), 20);
        assert_eq!(reopened.last_index(), 21);
        let tail = reopened.read_entries(21, 10, 1024 * 1024)?;
        assert_eq!(tail.len(), 1);
        assert_eq!((tail[0].index, tail[0].term), (21, 3));

        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}
