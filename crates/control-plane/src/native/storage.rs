use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::protocol::{
    ClusterMeta, EntryPayload, FORMAT_VERSION, HardState, LogEntry, Membership, NodeId,
    SnapshotMeta, TermRuns,
};
use super::tail::{LogTail, replication_bytes};
use crate::state::Catalog;

const HS_MAGIC: &[u8; 4] = b"RFH2";
const HS_LEN: usize = 68;
const SEG_MAGIC: &[u8; 4] = b"RFW2";
const SEG_HDR_LEN: u64 = 16;
const FRAME_MAGIC: &[u8; 4] = b"RFE2";
const FRAME_HDR_LEN: usize = 32;
const SNAP_MAGIC: &[u8; 4] = b"RFS2";
const SNAP_HDR_LEN: usize = 28;
const SNAP_TRL_LEN: usize = 36;
const MAX_MEM_JSON: usize = 4 * 1024 * 1024;
const DEFAULT_SEG_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ENTRY_BYTES: usize = 32 * 1024 * 1024;
const SNAP_KEEP: usize = 2;
pub(super) const COMPACT_RETAIN_TAIL: u64 = 2048;

#[inline]
fn u32_le(b: &[u8]) -> u32 {
    u32::from_le_bytes(b.try_into().unwrap())
}
#[inline]
fn u64_le(b: &[u8]) -> u64 {
    u64::from_le_bytes(b.try_into().unwrap())
}
fn open_rw(p: &Path, create: bool, trunc: bool) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(trunc)
        .open(p)
}
fn remove_if_exists(p: &Path) -> io::Result<()> {
    match fs::remove_file(p) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[derive(Clone, Copy)]
struct EntryLoc {
    term: u64,
    seg_first: u64,
    offset: u64,
    payload_bytes: u32,
}
struct IncomingSnap {
    meta: SnapshotMeta,
    path: PathBuf,
    file: File,
    written: u64,
    hasher: Sha256,
}
pub(super) type EncodedSnapRam = (u64, u64, Membership, Vec<u8>);
pub(super) type ChunkOutcome = (bool, u64, Option<(SnapshotMeta, Box<Catalog>)>);

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoreInspection {
    pub format_version: u32,
    pub cluster_id: Option<String>,
    pub node_id: Option<NodeId>,
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub commit_hint: u64,
    pub snapshot: Option<SnapshotMeta>,
    pub membership: Option<Membership>,
    pub wal_segments: usize,
    pub first_wal_index: Option<u64>,
    pub last_index: u64,
    pub last_term: u64,
    pub wal_disk_bytes: u64,
    pub snapshot_disk_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VerifyReport {
    pub cluster_id: String,
    pub node_id: NodeId,
    pub snapshots_verified: usize,
    pub wal_segments_verified: usize,
    pub wal_entries_verified: u64,
    pub last_index: u64,
    pub last_term: u64,
}

pub(super) struct LocalStore {
    root: PathBuf,
    wal_dir: PathBuf,
    pub(super) snap_dir: PathBuf,
    _lock: File,
    node_id: NodeId,
    cluster_meta: Option<ClusterMeta>,
    segment_bytes: u64,
    pub(super) hard_state: HardState,
    commit_hint: u64,
    pub(super) snapshot: Option<SnapshotMeta>,
    loc_base: u64,
    locations: VecDeque<EntryLoc>,
    term_runs: TermRuns,
    pub(super) wal_conf_changes: Vec<(u64, Membership)>,
    tail_cache: LogTail,
    active_seg: Option<(u64, File, u64)>,
    rollback_failed: bool,
    incoming_snap: Option<IncomingSnap>,
    compressor: wal_format::ZstdCompressor,
    encode_buf: Vec<u8>,
    batch_buf: Vec<u8>,
    locs_buf: Vec<(u64, u64, u64, u32)>,
    wal_bytes: u64,
    snap_bytes: u64,
}

impl LocalStore {
    pub(super) fn open(
        root: &Path,
        node_id: NodeId,
        expected_cid: Option<&str>,
        join: bool,
    ) -> Result<Self> {
        Self::open_with_segment_bytes(root, node_id, expected_cid, join, DEFAULT_SEG_BYTES)
    }

    pub(super) fn open_with_segment_bytes(
        root: &Path,
        node_id: NodeId,
        expected_cid: Option<&str>,
        join: bool,
        segment_bytes: u64,
    ) -> Result<Self> {
        let (wal_dir, snap_dir) = (root.join("wal"), root.join("snapshots"));
        fs::create_dir_all(&wal_dir)?;
        fs::create_dir_all(&snap_dir)?;
        let lock = open_rw(&root.join("meta.lock"), true, false)?;
        lock.try_lock()
            .with_context(|| format!("metadata dir {} is locked", root.display()))?;
        cleanup_stale_temps(root, &snap_dir);
        let cluster_meta = verify_or_init_cluster_meta(root, node_id, expected_cid, join)?;
        let (hard_state, commit_hint) = read_hard_state(root)?;
        let (snapshot, latest_snapshot_index) = find_latest_valid_snapshot(&snap_dir)?;

        let mut store = Self {
            root: root.to_path_buf(),
            wal_dir,
            snap_dir,
            _lock: lock,
            node_id,
            cluster_meta,
            segment_bytes: segment_bytes.max(4096),
            hard_state,
            commit_hint,
            snapshot,
            loc_base: 0,
            locations: VecDeque::new(),
            term_runs: TermRuns::default(),
            wal_conf_changes: Vec::new(),
            tail_cache: LogTail::default(),
            active_seg: None,
            rollback_failed: false,
            incoming_snap: None,
            compressor: wal_format::ZstdCompressor::new(1)?,
            encode_buf: Vec::with_capacity(4096),
            batch_buf: Vec::with_capacity(64 * 1024),
            locs_buf: Vec::with_capacity(256),
            wal_bytes: 0,
            snap_bytes: 0,
        };
        // An older snapshot is usable only if the remaining WAL bridges the entire gap.
        store.recover_wal(commit_hint.max(latest_snapshot_index))?;
        // CE-26: ensure persisted hard_state term is never behind recovered WAL/snapshot term.
        let min_term = store.last_term();
        if min_term > store.hard_state.current_term {
            store.save_hard_state(
                HardState {
                    current_term: min_term,
                    voted_for: None,
                },
                store.commit_hint,
            )?;
        }
        store.refresh_disk_usage();
        Ok(store)
    }

    pub(super) fn cluster_id(&self) -> Option<&str> {
        self.cluster_meta.as_ref().map(|m| m.cluster_id.as_str())
    }
    pub(super) fn snapshot_index(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_index)
    }
    pub(super) fn snapshot_term(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |m| m.last_included_term)
    }
    pub(super) fn first_wal_index(&self) -> Option<u64> {
        (!self.locations.is_empty()).then_some(self.loc_base)
    }
    pub(super) fn disk_usage(&self) -> (u64, u64) {
        (self.wal_bytes, self.snap_bytes)
    }
    pub(super) fn snapshot_terms_and_tail(&self) -> (TermRuns, LogTail) {
        (self.term_runs.clone(), self.tail_cache.clone())
    }
    pub(super) fn last_index(&self) -> u64 {
        if self.locations.is_empty() {
            self.snapshot_index()
        } else {
            self.loc_base + self.locations.len() as u64 - 1
        }
    }
    pub(super) fn last_term(&self) -> u64 {
        self.locations
            .back()
            .map_or(self.snapshot_term(), |l| l.term)
    }
    #[inline]
    fn get_loc(&self, index: u64) -> Option<EntryLoc> {
        (!self.locations.is_empty() && index >= self.loc_base)
            .then(|| {
                self.locations
                    .get((index - self.loc_base) as usize)
                    .copied()
            })
            .flatten()
    }
    #[inline]
    pub(super) fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if self
            .snapshot
            .as_ref()
            .is_some_and(|m| m.last_included_index == index)
        {
            return Some(self.snapshot_term());
        }
        self.get_loc(index).map(|l| l.term)
    }
    #[inline]
    pub(super) fn first_index_of_term(&self, target: u64, at: u64) -> u64 {
        self.term_runs
            .first_index_of_term(target, at, self.snapshot_index(), self.snapshot_term())
    }

    pub(super) fn adopt_cluster_id(&mut self, cid: &str) -> Result<()> {
        if let Some(ex) = &self.cluster_meta {
            ensure!(
                ex.cluster_id == cid,
                "cluster ID mismatch: {} != {cid}",
                ex.cluster_id
            );
            return Ok(());
        }
        let meta = ClusterMeta {
            format_version: FORMAT_VERSION,
            cluster_id: cid.to_owned(),
            node_id: self.node_id,
        };
        atomic_write(
            &self.root,
            "cluster.json",
            "cluster.json.tmp",
            &serde_json::to_vec(&meta)?,
        )?;
        self.cluster_meta = Some(meta);
        Ok(())
    }

    /// Persist Raft HardState while enforcing Election Safety monotonicity (Invariant I1).
    pub(super) fn save_hard_state(&mut self, state: HardState, commit_hint: u64) -> Result<()> {
        ensure!(
            state.current_term >= self.hard_state.current_term,
            "hard_state term regression"
        );
        let vote_ok = state.current_term > self.hard_state.current_term
            || self.hard_state.voted_for.is_none()
            || self.hard_state.voted_for == state.voted_for;
        ensure!(
            vote_ok,
            "double vote rejected in term {}",
            state.current_term
        );
        let next_hint = self.commit_hint.max(commit_hint);
        if self.hard_state == state {
            self.commit_hint = next_hint;
            return Ok(());
        }
        write_hard_state(&self.root, &state, next_hint)?;
        self.hard_state = state;
        self.commit_hint = next_hint;
        Ok(())
    }

    pub(super) fn append_entries(&mut self, entries: &[Arc<LogEntry>]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        ensure!(
            !self.rollback_failed,
            "WAL rollback failed; restart required"
        );
        ensure!(
            entries[0].index == self.last_index() + 1,
            "non-contiguous WAL append"
        );
        ensure!(
            entries.windows(2).all(|w| w[1].index == w[0].index + 1),
            "non-contiguous WAL batch"
        );
        ensure!(
            entries[0].term >= self.last_term()
                && entries.windows(2).all(|w| w[1].term >= w[0].term),
            "non-monotonic WAL term"
        );

        self.batch_buf.clear();
        self.locs_buf.clear();
        for e in entries {
            let rel = self.batch_buf.len() as u64;
            let (kind, enc, body): (u8, u8, &[u8]) = match &e.payload {
                EntryPayload::Noop => (0, 0, &[]),
                EntryPayload::Command(cmd) => {
                    self.encode_buf.clear();
                    serde_json::to_writer(&mut self.encode_buf, cmd)?;
                    ensure!(
                        self.encode_buf.len() < MAX_ENTRY_BYTES,
                        "WAL entry too large"
                    );
                    if self.encode_buf.len() > 512 {
                        let z = self.compressor.compress(&self.encode_buf)?;
                        if z.len() < self.encode_buf.len() {
                            (1, 1, z)
                        } else {
                            (1, 0, &self.encode_buf)
                        }
                    } else {
                        (1, 0, &self.encode_buf)
                    }
                }
                EntryPayload::ConfChange(cc) => {
                    self.encode_buf.clear();
                    serde_json::to_writer(&mut self.encode_buf, cc)?;
                    ensure!(
                        self.encode_buf.len() < MAX_ENTRY_BYTES,
                        "WAL conf-change too large"
                    );
                    (2, 0, &self.encode_buf)
                }
            };
            let len = u32::try_from(body.len()).context("WAL frame too large")?;
            let mut h = [0u8; FRAME_HDR_LEN];
            h[..4].copy_from_slice(FRAME_MAGIC);
            (h[8], h[9]) = (enc, kind);
            h[12..16].copy_from_slice(&len.to_le_bytes());
            h[16..24].copy_from_slice(&e.index.to_le_bytes());
            h[24..32].copy_from_slice(&e.term.to_le_bytes());
            let crc = frame_crc(&h[8..32], body);
            h[4..8].copy_from_slice(&crc.to_le_bytes());
            self.batch_buf.extend_from_slice(&h);
            self.batch_buf.extend_from_slice(body);
            let payload_bytes = if enc == 1 {
                self.encode_buf.len() as u32
            } else {
                len
            };
            self.locs_buf.push((e.index, e.term, rel, payload_bytes));
        }

        let total = self.batch_buf.len() as u64;
        if self
            .active_seg
            .as_ref()
            .is_none_or(|s| s.2 > SEG_HDR_LEN && s.2 + total > self.segment_bytes)
        {
            self.open_new_segment(entries[0].index)?;
        }
        let seg = self.active_seg.as_mut().unwrap();
        let (seg_first, start_off) = (seg.0, seg.2);
        if let Err(err) = seg
            .1
            .write_all(&self.batch_buf)
            .and_then(|()| seg.1.sync_data())
        {
            let rb = seg
                .1
                .set_len(start_off)
                .and_then(|()| seg.1.seek(SeekFrom::Start(start_off)))
                .and_then(|_| seg.1.sync_data());
            if let Err(r) = rb {
                self.rollback_failed = true;
                bail!("WAL append failed: {err}; rollback failed: {r}");
            }
            return Err(err.into());
        }
        seg.2 = start_off + total;
        self.wal_bytes = self.wal_bytes.saturating_add(total);

        if self.locations.is_empty() {
            self.loc_base = entries[0].index;
        }
        for (&(idx, term, rel, payload_bytes), e) in self.locs_buf.iter().zip(entries) {
            self.locations.push_back(EntryLoc {
                term,
                seg_first,
                offset: start_off + rel,
                payload_bytes,
            });
            self.term_runs.push(idx, term);
            if let EntryPayload::ConfChange(cc) = &e.payload {
                self.wal_conf_changes.push((e.index, cc.clone()));
            }
            self.tail_cache.push_encoded(Arc::clone(e), payload_bytes);
        }
        if self.batch_buf.capacity() > 16 * 1024 * 1024 {
            self.batch_buf = Vec::with_capacity(64 * 1024);
        }
        if self.encode_buf.capacity() > 4 * 1024 * 1024 {
            self.encode_buf = Vec::with_capacity(4096);
        }
        Ok(())
    }

    pub(super) fn truncate_from(&mut self, from_index: u64) -> Result<()> {
        if from_index > self.last_index() {
            return Ok(());
        }
        ensure!(
            from_index > self.snapshot_index(),
            "cannot truncate into committed snapshot"
        );
        let Some(drop0) = self.get_loc(from_index) else {
            return Ok(());
        };
        self.active_seg = None;
        for sf in list_segments(&self.wal_dir)? {
            if sf > drop0.seg_first || (sf == drop0.seg_first && drop0.offset <= SEG_HDR_LEN) {
                remove_if_exists(&segment_path(&self.wal_dir, sf))?;
            }
        }
        if drop0.offset > SEG_HDR_LEN {
            let mut file = open_rw(&segment_path(&self.wal_dir, drop0.seg_first), false, false)?;
            file.set_len(drop0.offset)?;
            file.sync_all()?;
            file.seek(SeekFrom::End(0))?;
            self.active_seg = Some((drop0.seg_first, file, drop0.offset));
        }
        sync_dir(&self.wal_dir)?;
        self.locations
            .truncate((from_index - self.loc_base) as usize);
        self.term_runs.truncate_from(from_index);
        self.wal_conf_changes.retain(|(i, _)| *i < from_index);
        self.tail_cache.truncate_from(from_index);
        self.refresh_disk_usage();
        Ok(())
    }

    pub(super) fn read_entries(
        &self,
        start: u64,
        max_e: usize,
        max_b: usize,
    ) -> Result<Vec<Arc<LogEntry>>> {
        if max_e == 0 || start > self.last_index() {
            return Ok(Vec::new());
        }
        if let Some(out) = self.tail_cache.read(start, max_e, max_b) {
            return Ok(out);
        }
        if self.locations.is_empty() {
            return Ok(Vec::new());
        }
        ensure!(
            start >= self.loc_base,
            "WAL index {start} compacted (first={})",
            self.loc_base
        );
        let off = (start - self.loc_base) as usize;
        let (mut out, mut bytes, mut opened, mut buf) = (
            Vec::new(),
            0usize,
            None::<(u64, BufReader<File>)>,
            Vec::with_capacity(4096),
        );
        for (i, &loc) in self.locations.iter().skip(off).enumerate() {
            let size = replication_bytes(loc.payload_bytes);
            if out.len() >= max_e || (!out.is_empty() && bytes + size > max_b) {
                break;
            }
            let idx = self.loc_base + (off + i) as u64;
            // Consecutive entries in the same segment are adjacent frames.
            // Seek once per segment and keep any bytes read ahead.
            let reader = match &mut opened {
                Some((id, reader)) if *id == loc.seg_first => reader,
                slot => {
                    let mut file = File::open(segment_path(&self.wal_dir, loc.seg_first))?;
                    file.seek(SeekFrom::Start(loc.offset))?;
                    &mut slot
                        .insert((loc.seg_first, BufReader::with_capacity(64 * 1024, file)))
                        .1
                }
            };
            let (e, _, _) = read_frame(reader, &mut buf)?
                .with_context(|| format!("missing WAL entry {idx}"))?;
            ensure!(
                e.index == idx && e.term == loc.term,
                "WAL metadata mismatch at {idx}"
            );
            bytes += size;
            out.push(Arc::new(e));
        }
        Ok(out)
    }

    pub(super) fn replay_wal(
        &self,
        from_exclusive: u64,
        mut f: impl FnMut(&LogEntry),
    ) -> Result<(u64, u64)> {
        let (last, mut cur, mut last_idx, mut last_term) =
            (self.last_index(), from_exclusive + 1, from_exclusive, 0);
        while cur <= last {
            let es = self.read_entries(cur, 512, 16 * 1024 * 1024)?;
            if es.is_empty() {
                break;
            }
            for e in &es {
                f(e);
                last_idx = e.index;
                last_term = e.term;
            }
            cur = last_idx + 1;
        }
        Ok((last_idx, last_term))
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
        let verified = verify_snapshot(
            &path,
            meta.last_included_index,
            meta.last_included_term,
            Some(&meta),
            true,
        )?;
        ensure!(verified == meta, "snapshot metadata mismatch");
        Ok(Some((
            meta.clone(),
            decode_verified_snapshot_catalog(&path, &meta)?,
        )))
    }

    pub(super) fn commit_local_snapshot(
        &mut self,
        meta: SnapshotMeta,
        retain_tail: u64,
    ) -> Result<()> {
        let idx = meta.last_included_index;
        if self
            .snapshot
            .as_ref()
            .is_some_and(|e| e.last_included_index >= idx)
        {
            return Ok(());
        }
        if self.active_seg.as_ref().is_some_and(|s| s.2 > SEG_HDR_LEN) {
            self.active_seg = None;
        }
        self.snapshot = Some(meta);
        self.prune_after_snapshot(idx, retain_tail)?;
        self.refresh_disk_usage();
        Ok(())
    }

    pub(super) fn receive_snapshot_chunk(
        &mut self,
        meta: SnapshotMeta,
        offset: u64,
        data: &[u8],
        done: bool,
    ) -> Result<ChunkOutcome> {
        ensure!(
            meta.last_included_index > self.snapshot_index(),
            "snapshot index regression"
        );
        if offset == 0 {
            let path = self.snap_dir.join("incoming.snap.tmp");
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&path)?;
            self.incoming_snap = Some(IncomingSnap {
                meta: meta.clone(),
                path,
                file,
                written: 0,
                hasher: Sha256::new(),
            });
        }
        let Some(inc) = self.incoming_snap.as_mut() else {
            return Ok((false, 0, None));
        };
        if inc.meta != meta {
            return Ok((false, 0, None));
        }
        if inc.written != offset {
            return Ok((false, inc.written, None));
        }
        if inc
            .written
            .checked_add(data.len() as u64)
            .is_none_or(|n| n > inc.meta.size)
        {
            let stale = self.incoming_snap.take().unwrap();
            drop(stale.file);
            let _ = fs::remove_file(&stale.path);
            bail!("incoming snapshot exceeds declared size");
        }
        if let Err(err) = inc.file.write_all(data) {
            let stale = self.incoming_snap.take().unwrap();
            drop(stale.file);
            let _ = fs::remove_file(&stale.path);
            return Err(err.into());
        }
        inc.hasher.update(data);
        inc.written += data.len() as u64;
        if !done {
            return Ok((true, inc.written, None));
        }

        let inc = self.incoming_snap.take().unwrap();
        // CE-22: Decode & verify Catalog BEFORE renaming snapshot or clearing WAL so any
        // corrupt payload leaves on-disk WAL and prior snapshot 100% untouched.
        let cat = match (|| -> Result<Catalog> {
            ensure!(inc.written == inc.meta.size, "incoming snapshot truncated");
            let digest: [u8; 32] = inc.hasher.finalize().into();
            ensure!(
                digest == inc.meta.sha256,
                "incoming snapshot SHA-256 mismatch"
            );
            inc.file.sync_all()?;
            drop(inc.file);
            verify_snapshot(
                &inc.path,
                inc.meta.last_included_index,
                inc.meta.last_included_term,
                Some(&inc.meta),
                false,
            )?;
            decode_verified_snapshot_catalog(&inc.path, &inc.meta)
        })() {
            Ok(cat) => cat,
            Err(err) => {
                let _ = fs::remove_file(&inc.path);
                return Err(err);
            }
        };

        let final_path = snapshot_path(
            &self.snap_dir,
            inc.meta.last_included_index,
            inc.meta.last_included_term,
        );
        fs::rename(&inc.path, &final_path)?;
        sync_dir(&self.snap_dir)?;
        self.snapshot = Some(inc.meta.clone());
        self.clear_all_wal()?;
        prune_old_snapshots(&self.snap_dir, SNAP_KEEP)?;
        self.refresh_disk_usage();
        Ok((true, inc.meta.size, Some((inc.meta, Box::new(cat)))))
    }

    fn clear_all_wal(&mut self) -> Result<()> {
        self.active_seg = None;
        self.locations.clear();
        self.loc_base = 0;
        self.term_runs.clear();
        self.wal_conf_changes.clear();
        self.tail_cache = LogTail::default();
        for seg in list_segments(&self.wal_dir)? {
            remove_if_exists(&segment_path(&self.wal_dir, seg))?;
        }
        sync_dir(&self.wal_dir)
    }

    fn prune_after_snapshot(&mut self, snap_idx: u64, retain_tail: u64) -> Result<()> {
        prune_old_snapshots(&self.snap_dir, SNAP_KEEP)?;
        let keep_from = snap_idx.saturating_sub(retain_tail);
        let segs = list_segments(&self.wal_dir)?;
        if keep_from == 0 || segs.len() <= 1 {
            return Ok(());
        }
        let active_first = self.active_seg.as_ref().map(|s| s.0);
        for w in segs.windows(2) {
            let (seg_first, next_first) = (w[0], w[1]);
            // Invariant I13 (CE-14): reclaim any sealed segment whose highest entry <= keep_from.
            if next_first <= keep_from.saturating_add(1) && Some(seg_first) != active_first {
                let _ = fs::remove_file(segment_path(&self.wal_dir, seg_first));
                if !self.locations.is_empty() && next_first > self.loc_base {
                    let drop_n = (next_first - self.loc_base).min(self.locations.len() as u64);
                    self.locations.drain(..drop_n as usize);
                    self.loc_base = next_first;
                }
                self.term_runs.prune_before(next_first);
                self.wal_conf_changes.retain(|(i, _)| *i >= next_first);
                self.tail_cache.prune_before(next_first);
            }
        }
        sync_dir(&self.wal_dir)
    }

    fn open_new_segment(&mut self, first_index: u64) -> Result<()> {
        let mut file = open_rw(&segment_path(&self.wal_dir, first_index), true, true)?;
        file.write_all(&segment_header(first_index))?;
        file.sync_data()?;
        sync_dir(&self.wal_dir)?;
        self.wal_bytes = self.wal_bytes.saturating_add(SEG_HDR_LEN);
        self.active_seg = Some((first_index, file, SEG_HDR_LEN));
        Ok(())
    }

    fn recover_wal(&mut self, committed_floor: u64) -> Result<()> {
        let segs = list_segments(&self.wal_dir)?;
        let (last_seg, snap_idx) = (segs.last().copied(), self.snapshot_index());
        let mut expected_live = None;
        let mut obsolete = Vec::new();
        let mut buf = Vec::with_capacity(4096);
        for seg_first in segs {
            let (is_last, path) = (
                Some(seg_first) == last_seg,
                segment_path(&self.wal_dir, seg_first),
            );
            let mut file = open_rw(&path, false, false)?;
            let flen = file.metadata()?.len();
            if flen < SEG_HDR_LEN {
                let mut bytes = [0; SEG_HDR_LEN as usize];
                let prefix = &mut bytes[..flen as usize];
                file.read_exact(prefix)?;
                ensure!(
                    is_last && segment_header(seg_first).starts_with(prefix),
                    "corrupted WAL segment header {}",
                    path.display()
                );
                obsolete.push(path);
                continue;
            }
            read_seg_header(&mut file, seg_first, &path)?;
            let (mut off, mut seg_exp, mut seg_last, mut trunc) =
                (SEG_HDR_LEN, Some(seg_first), None, false);
            {
                let mut r = BufReader::with_capacity(64 * 1024, &file);
                while off < flen {
                    match read_frame(&mut r, &mut buf) {
                        Ok(Some((e, payload_bytes, fb))) => {
                            validate_continuity(
                                &path,
                                snap_idx,
                                &mut seg_exp,
                                &mut expected_live,
                                e.index,
                            )?;
                            seg_last = Some(e.index);
                            if e.index > snap_idx {
                                if self.locations.is_empty() {
                                    self.loc_base = e.index;
                                }
                                self.locations.push_back(EntryLoc {
                                    term: e.term,
                                    seg_first,
                                    offset: off,
                                    payload_bytes,
                                });
                                self.term_runs.push(e.index, e.term);
                                if let EntryPayload::ConfChange(cc) = &e.payload {
                                    self.wal_conf_changes.push((e.index, cc.clone()));
                                }
                                self.tail_cache.push_encoded(Arc::new(e), payload_bytes);
                            }
                            off += fb;
                        }
                        Ok(None) => bail!("unexpected EOF in WAL {} at {off}", path.display()),
                        Err(err) if is_last && err.is::<IncompleteFrame>() => {
                            trunc = true;
                            break;
                        }
                        Err(err) => {
                            return Err(err).with_context(|| {
                                format!("reading WAL {} at {off}", path.display())
                            });
                        }
                    }
                }
            }
            if trunc {
                check_recovery_floor(self.last_index(), committed_floor)?;
                file.set_len(off)?;
                file.sync_all()?;
            }
            if seg_last.is_none_or(|l| l <= snap_idx) {
                obsolete.push(path);
                continue;
            }
            if is_last {
                file.seek(SeekFrom::Start(off))?;
                self.active_seg = Some((seg_first, file, off));
            }
        }
        check_recovery_floor(self.last_index(), committed_floor)?;
        if !obsolete.is_empty() {
            for path in obsolete {
                remove_if_exists(&path)?;
            }
            sync_dir(&self.wal_dir)?;
        }
        Ok(())
    }

    fn refresh_disk_usage(&mut self) {
        self.wal_bytes = dir_files_bytes(&self.wal_dir, ".seg");
        self.snap_bytes = dir_files_bytes(&self.snap_dir, ".snap");
    }
}

fn check_recovery_floor(last: u64, committed: u64) -> Result<()> {
    ensure!(
        last >= committed,
        "native metadata ends at index {last}, below committed index {committed}"
    );
    Ok(())
}

fn scan_wal_dir(
    wal_dir: &Path,
    snap_idx: u64,
    strict: bool,
    mut on_entry: impl FnMut(&LogEntry),
) -> Result<(usize, u64)> {
    if !wal_dir.exists() {
        return Ok((0, 0));
    }
    let (mut segs_n, mut entries_n, mut exp_live, mut buf) =
        (0usize, 0u64, None, Vec::with_capacity(4096));
    for sf in list_segments(wal_dir)? {
        let path = segment_path(wal_dir, sf);
        let mut f = File::open(&path)?;
        if let Err(e) = read_seg_header(&mut f, sf, &path) {
            if strict {
                return Err(e);
            }
            continue;
        }
        let (mut r, mut seg_exp) = (BufReader::with_capacity(64 * 1024, f), Some(sf));
        loop {
            match read_frame(&mut r, &mut buf) {
                Ok(Some((e, _, _))) => {
                    if strict {
                        validate_continuity(&path, snap_idx, &mut seg_exp, &mut exp_live, e.index)?;
                    }
                    entries_n += 1;
                    on_entry(&e);
                }
                Ok(None) => break,
                Err(err) if strict => return Err(err),
                Err(_) => break,
            }
        }
        segs_n += 1;
    }
    Ok((segs_n, entries_n))
}

pub fn inspect_dir(root: &Path) -> Result<StoreInspection> {
    let (wal_dir, snap_dir, cp) = (
        root.join("wal"),
        root.join("snapshots"),
        root.join("cluster.json"),
    );
    let cluster = cp.exists().then(|| read_cluster_meta(&cp)).transpose()?;
    let (hs, commit_hint) = read_hard_state(root)?;
    let snapshot = snap_dir
        .exists()
        .then(|| find_latest_valid_snapshot(&snap_dir).map(|(meta, _)| meta))
        .transpose()?
        .flatten();
    let si = snapshot.as_ref().map_or(0, |s| s.last_included_index);
    let mut mem = snapshot.as_ref().map(|s| s.membership.clone());
    let (mut fw, mut li, mut lt) = (
        None,
        si,
        snapshot.as_ref().map_or(0, |s| s.last_included_term),
    );
    let (wal_segments, _) = scan_wal_dir(&wal_dir, si, false, |e| {
        if e.index > si {
            fw.get_or_insert(e.index);
            (li, lt) = (e.index, e.term);
            if let EntryPayload::ConfChange(m) = &e.payload {
                mem = Some(m.clone());
            }
        }
    })?;
    Ok(StoreInspection {
        format_version: cluster
            .as_ref()
            .map_or(FORMAT_VERSION, |m| m.format_version),
        cluster_id: cluster.as_ref().map(|m| m.cluster_id.clone()),
        node_id: cluster.as_ref().map(|m| m.node_id),
        current_term: hs.current_term,
        voted_for: hs.voted_for,
        commit_hint,
        snapshot,
        membership: mem,
        wal_segments,
        first_wal_index: fw,
        last_index: li,
        last_term: lt,
        wal_disk_bytes: dir_files_bytes(&wal_dir, ".seg"),
        snapshot_disk_bytes: dir_files_bytes(&snap_dir, ".snap"),
    })
}

pub fn verify_dir(root: &Path) -> Result<VerifyReport> {
    let (wal_dir, snap_dir, cp) = (
        root.join("wal"),
        root.join("snapshots"),
        root.join("cluster.json"),
    );
    ensure!(cp.exists(), "missing cluster.json in {}", root.display());
    let cluster = read_cluster_meta(&cp)?;
    let (_, commit_hint) = read_hard_state(root)?;
    let (mut snaps_n, mut latest) = (0usize, None::<SnapshotMeta>);
    if snap_dir.exists() {
        for (idx, term, path) in list_snapshots(&snap_dir)? {
            let meta = verify_snapshot(&path, idx, term, None, true)?;
            let _ = decode_verified_snapshot_catalog(&path, &meta)?;
            snaps_n += 1;
            latest = Some(meta);
        }
    }
    let si = latest.as_ref().map_or(0, |s| s.last_included_index);
    let (mut li, mut lt) = (si, latest.as_ref().map_or(0, |s| s.last_included_term));
    let (wal_segments_verified, wal_entries_verified) = scan_wal_dir(&wal_dir, si, true, |e| {
        if e.index > si {
            (li, lt) = (e.index, e.term);
        }
    })?;
    check_recovery_floor(li, commit_hint)?;
    Ok(VerifyReport {
        cluster_id: cluster.cluster_id,
        node_id: cluster.node_id,
        snapshots_verified: snaps_n,
        wal_segments_verified,
        wal_entries_verified,
        last_index: li,
        last_term: lt,
    })
}

pub fn force_new_cluster(root: &Path, node_id: NodeId, url: &str) -> Result<SnapshotMeta> {
    ensure!(
        node_id > 0 && !url.is_empty(),
        "node_id must be > 0 and url non-empty"
    );
    let mut store = LocalStore::open(root, node_id, None, false)?;
    let (mut cat, idx, term) = match store.load_snapshot_catalog()? {
        Some((m, c)) => (c, m.last_included_index, m.last_included_term),
        None => (Catalog::default(), 0, 0),
    };
    let (li, lt) = store.replay_wal(idx, |e| {
        if let EntryPayload::Command(cmd) = &e.payload {
            cat.apply((**cmd).clone(), e.index);
        }
    })?;
    let (new_idx, new_term) = (li + 1, store.hard_state.current_term.max(term.max(lt)) + 1);
    let mem = Membership {
        config_index: new_idx,
        voters: BTreeMap::from([(node_id, url.to_owned())]),
        learners: BTreeMap::new(),
    };
    let meta = write_and_finalize_snapshot(
        &store.snap_dir,
        encode_catalog_to_ram(new_idx, new_term, mem, &cat)?,
    )?;
    store.save_hard_state(
        HardState {
            current_term: new_term,
            voted_for: None,
        },
        new_idx,
    )?;
    store.clear_all_wal()?;
    prune_old_snapshots(&store.snap_dir, 1)?;
    Ok(meta)
}

pub(super) fn read_snapshot_chunk_file(
    snap_dir: &Path,
    meta: &SnapshotMeta,
    off: u64,
    max_len: usize,
) -> Result<(Vec<u8>, bool)> {
    let mut file = File::open(snapshot_path(
        snap_dir,
        meta.last_included_index,
        meta.last_included_term,
    ))?;
    let len = file.metadata()?.len();
    ensure!(
        len == meta.size && off <= len,
        "snapshot size/offset mismatch"
    );
    file.seek(SeekFrom::Start(off))?;
    let mut buf = vec![0u8; (len - off).min(max_len as u64) as usize];
    file.read_exact(&mut buf)?;
    let done = off + buf.len() as u64 >= len;
    Ok((buf, done))
}

pub(super) fn encode_catalog_to_ram(
    idx: u64,
    term: u64,
    mem: Membership,
    cat: &Catalog,
) -> Result<EncodedSnapRam> {
    let mut bytes = Vec::with_capacity(64 * 1024);
    crate::snapshot_codec::write(&mut bytes, cat)?;
    Ok((idx, term, mem, bytes))
}

pub(super) fn write_and_finalize_snapshot(
    snap_dir: &Path,
    (idx, term, membership, cat_bytes): EncodedSnapRam,
) -> Result<SnapshotMeta> {
    let mem_json = serde_json::to_vec(&membership)?;
    ensure!(
        mem_json.len() <= MAX_MEM_JSON,
        "membership JSON exceeds limit"
    );
    let tmp = snap_dir.join(format!("{idx:020}-{term:012}.snap.tmp"));
    let write_res = (|| -> Result<(u64, [u8; 32])> {
        let mut w = HashingWriter {
            inner: BufWriter::with_capacity(64 * 1024, File::create(&tmp)?),
            hasher: Sha256::new(),
            written: 0,
        };
        w.write_all(SNAP_MAGIC)?;
        w.write_all(&FORMAT_VERSION.to_le_bytes())?;
        w.write_all(&idx.to_le_bytes())?;
        w.write_all(&term.to_le_bytes())?;
        w.write_all(&(mem_json.len() as u32).to_le_bytes())?;
        w.write_all(&mem_json)?;
        let mut w = wal_format::zstd_write_stream(w, 1, |out| {
            out.write_all(&cat_bytes)?;
            Ok(())
        })?;
        let body_digest: [u8; 32] = w.hasher.clone().finalize().into();
        w.write_all(&body_digest)?;
        w.write_all(SNAP_MAGIC)?;
        w.flush()?;
        let out = (w.written, w.hasher.finalize().into());
        w.inner.into_inner()?.sync_all()?;
        fs::rename(&tmp, snapshot_path(snap_dir, idx, term))?;
        sync_dir(snap_dir)?;
        Ok(out)
    })();
    let (size, sha256) = match write_res {
        Ok(v) => v,
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
    };
    Ok(SnapshotMeta {
        last_included_index: idx,
        last_included_term: term,
        size,
        sha256,
        membership,
    })
}

pub(super) fn decode_verified_snapshot_catalog(
    path: &Path,
    meta: &SnapshotMeta,
) -> Result<Catalog> {
    let mut file = File::open(path)?;
    let mut fixed = [0u8; SNAP_HDR_LEN];
    file.read_exact(&mut fixed)?;
    ensure!(&fixed[..4] == SNAP_MAGIC, "invalid snapshot magic");
    let mlen = u32_le(&fixed[24..28]) as usize;
    ensure!(mlen <= MAX_MEM_JSON, "invalid snapshot membership len");
    let body_start = SNAP_HDR_LEN as u64 + mlen as u64;
    ensure!(
        meta.size >= body_start + SNAP_TRL_LEN as u64,
        "snapshot file too small"
    );
    file.seek(SeekFrom::Start(body_start))?;
    let lim = BufReader::with_capacity(
        64 * 1024,
        file.take(meta.size - body_start - SNAP_TRL_LEN as u64),
    );
    let mut cat: Catalog =
        wal_format::zstd_read_stream(lim, |r| crate::snapshot_codec::read_reader(r))?;
    cat.rebuild_indexes();
    Ok(cat)
}

fn segment_header(first_index: u64) -> [u8; SEG_HDR_LEN as usize] {
    let mut h = [0; SEG_HDR_LEN as usize];
    h[..4].copy_from_slice(SEG_MAGIC);
    h[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    h[8..16].copy_from_slice(&first_index.to_le_bytes());
    h
}

fn read_seg_header(file: &mut File, seg_first: u64, path: &Path) -> Result<()> {
    let mut h = [0u8; SEG_HDR_LEN as usize];
    file.read_exact(&mut h)
        .with_context(|| format!("truncated WAL header {}", path.display()))?;
    ensure!(
        h == segment_header(seg_first),
        "invalid WAL v2 header in {}",
        path.display()
    );
    Ok(())
}

fn validate_continuity(
    path: &Path,
    snap_idx: u64,
    seg_exp: &mut Option<u64>,
    live_exp: &mut Option<u64>,
    index: u64,
) -> Result<()> {
    if let Some(e) = *seg_exp {
        ensure!(index == e, "WAL gap in {}: {e} != {index}", path.display());
    }
    let next = index.checked_add(1).context("WAL index overflow")?;
    *seg_exp = Some(next);
    if index > snap_idx {
        let e = live_exp.unwrap_or(snap_idx + 1);
        ensure!(
            index == e,
            "WAL live gap in {}: {e} != {index}",
            path.display()
        );
        *live_exp = Some(next);
    }
    Ok(())
}

fn atomic_write(dir: &Path, name: &str, tmp_name: &str, bytes: &[u8]) -> Result<()> {
    let tmp = dir.join(tmp_name);
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, dir.join(name))?;
    sync_dir(dir)
}

fn dir_files_bytes(dir: &Path, suffix: &str) -> u64 {
    fs::read_dir(dir)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(suffix)))
        .filter_map(|e| e.metadata().ok().map(|m| m.len()))
        .sum()
}

fn cleanup_stale_temps(root: &Path, snap_dir: &Path) {
    for n in ["hard_state.tmp", "cluster.json.tmp"] {
        let _ = fs::remove_file(root.join(n));
    }
    if let Ok(es) = fs::read_dir(snap_dir) {
        for e in es.flatten() {
            if e.file_name().to_str().is_some_and(|s| s.ends_with(".tmp")) {
                let _ = fs::remove_file(e.path());
            }
        }
    }
}

fn read_cluster_meta(path: &Path) -> Result<ClusterMeta> {
    let v: serde_json::Value = serde_json::from_slice(&fs::read(path)?)?;
    let ver = v
        .get("format_version")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1);
    ensure!(
        ver == u64::from(FORMAT_VERSION),
        "incompatible native metadata format v{ver} (expected v{FORMAT_VERSION})"
    );
    Ok(serde_json::from_value(v)?)
}

fn verify_or_init_cluster_meta(
    root: &Path,
    node_id: NodeId,
    expected_cid: Option<&str>,
    join: bool,
) -> Result<Option<ClusterMeta>> {
    let path = root.join("cluster.json");
    if path.exists() {
        let ex = read_cluster_meta(&path)?;
        ensure!(
            ex.node_id == node_id,
            "metadata dir belongs to node {}, not {node_id}",
            ex.node_id
        );
        if let Some(cid) = expected_cid {
            ensure!(
                ex.cluster_id == cid,
                "cluster mismatch: {} != {cid}",
                ex.cluster_id
            );
        }
        return Ok(Some(ex));
    }
    if join && expected_cid.is_none() {
        return Ok(None);
    }
    let meta = ClusterMeta {
        format_version: FORMAT_VERSION,
        cluster_id: expected_cid.context("cluster_id required")?.to_owned(),
        node_id,
    };
    atomic_write(
        root,
        "cluster.json",
        "cluster.json.tmp",
        &serde_json::to_vec(&meta)?,
    )?;
    Ok(Some(meta))
}

fn read_hard_state(root: &Path) -> Result<(HardState, u64)> {
    let path = root.join("hard_state.bin");
    if !path.exists() {
        return Ok((HardState::default(), 0));
    }
    let b = fs::read(&path)?;
    ensure!(
        b.len() == HS_LEN && &b[..4] == HS_MAGIC && u32_le(&b[4..8]) == FORMAT_VERSION,
        "invalid RFH2 hard_state.bin"
    );
    ensure!(
        Sha256::digest(&b[..36])[..] == b[36..68],
        "hard_state.bin checksum mismatch"
    );
    let voted_for = match b[32] {
        0 => None,
        1 => Some(u64_le(&b[16..24])),
        _ => bail!("invalid voted_for tag"),
    };
    Ok((
        HardState {
            current_term: u64_le(&b[8..16]),
            voted_for,
        },
        u64_le(&b[24..32]),
    ))
}

fn write_hard_state(root: &Path, state: &HardState, commit_hint: u64) -> Result<()> {
    let mut b = [0u8; HS_LEN];
    b[..4].copy_from_slice(HS_MAGIC);
    b[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    b[8..16].copy_from_slice(&state.current_term.to_le_bytes());
    if let Some(v) = state.voted_for {
        b[16..24].copy_from_slice(&v.to_le_bytes());
        b[32] = 1;
    }
    b[24..32].copy_from_slice(&commit_hint.to_le_bytes());
    let d = Sha256::digest(&b[..36]);
    b[36..68].copy_from_slice(&d);
    atomic_write(root, "hard_state.bin", "hard_state.tmp", &b)
}

fn frame_crc(hdr_tail: &[u8], body: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(hdr_tail), body)
}

// Only physical EOF inside a frame permits tail repair. Errors from the filesystem,
// checksum, decompressor or deserializer must leave the segment intact.
#[derive(Debug)]
struct IncompleteFrame;

impl std::fmt::Display for IncompleteFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("truncated WAL frame")
    }
}

impl std::error::Error for IncompleteFrame {}

// A damaged length can make a middle frame look like an interrupted final
// write. Check for a checksummed successor before allowing any truncation.
fn contains_wal_frame(bytes: &[u8]) -> bool {
    bytes.windows(FRAME_HDR_LEN).enumerate().any(|(at, h)| {
        if !h.starts_with(FRAME_MAGIC) {
            return false;
        }
        let len = u32_le(&h[12..16]) as usize;
        bytes[at + FRAME_HDR_LEN..]
            .get(..len)
            .is_some_and(|body| frame_crc(&h[8..32], body) == u32_le(&h[4..8]))
    })
}

fn read_frame<R: Read>(r: &mut R, buf: &mut Vec<u8>) -> Result<Option<(LogEntry, u32, u64)>> {
    let mut h = [0u8; FRAME_HDR_LEN];
    let n = read_full_or_eof(r, &mut h)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(
        h[..n.min(4)] == FRAME_MAGIC[..n.min(4)],
        "invalid WAL frame magic"
    );
    ensure!(n == FRAME_HDR_LEN, IncompleteFrame);
    let len = u32_le(&h[12..16]);
    ensure!((len as usize) <= MAX_ENTRY_BYTES, "WAL frame too large");
    ensure!(h[10..12] == [0, 0], "invalid WAL frame flags");
    ensure!(h[9] != 0 || (len == 0 && h[8] == 0), "invalid Noop");
    buf.resize(len as usize, 0);
    let n = read_full_or_eof(r, buf)?;
    if n < buf.len() {
        ensure!(h[8] <= 1 && h[9] <= 2, "invalid WAL frame header");
        // A complete final payload can also look short if just its length
        // was damaged. Its checksum still matches the actual byte count.
        h[12..16].copy_from_slice(&(n as u32).to_le_bytes());
        ensure!(
            frame_crc(&h[8..32], &buf[..n]) != u32_le(&h[4..8]),
            "damaged WAL frame length"
        );
        ensure!(
            !contains_wal_frame(&buf[..n]),
            "WAL length overlaps a valid frame"
        );
        return Err(IncompleteFrame.into());
    }
    ensure!(
        frame_crc(&h[8..32], buf) == u32_le(&h[4..8]),
        "WAL CRC32C mismatch"
    );
    let (payload, payload_bytes) = if h[9] == 0 {
        (EntryPayload::Noop, 0)
    } else {
        let dec;
        let sl = match h[8] {
            0 => buf.as_slice(),
            1 => {
                dec = wal_format::zstd_decompress(buf, MAX_ENTRY_BYTES)?;
                &dec
            }
            e => bail!("unknown WAL encoding {e}"),
        };
        let payload = match h[9] {
            1 => EntryPayload::Command(Box::new(serde_json::from_slice(sl)?)),
            2 => EntryPayload::ConfChange(serde_json::from_slice(sl)?),
            k => bail!("unknown WAL kind {k}"),
        };
        (payload, sl.len() as u32)
    };
    Ok(Some((
        LogEntry {
            index: u64_le(&h[16..24]),
            term: u64_le(&h[24..32]),
            payload,
        },
        payload_bytes,
        (FRAME_HDR_LEN + len as usize) as u64,
    )))
}

fn read_full_or_eof<R: Read>(r: &mut R, mut buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0;
    while !buf.is_empty() {
        match r.read(buf) {
            Ok(0) => break,
            Ok(n) => {
                total += n;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

fn segment_path(d: &Path, first: u64) -> PathBuf {
    d.join(format!("{first:020}.seg"))
}
fn snapshot_path(d: &Path, idx: u64, term: u64) -> PathBuf {
    d.join(format!("{idx:020}-{term:012}.snap"))
}

fn list_segments(wal_dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let name = entry?.file_name();
        if let Some(id) = name.to_str().and_then(|s| s.strip_suffix(".seg")) {
            ids.push(id.parse().context("invalid WAL segment filename")?);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn list_snapshots(snap_dir: &Path) -> Result<Vec<(u64, u64, PathBuf)>> {
    let mut list = Vec::new();
    for entry in fs::read_dir(snap_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(stem) = name.to_str().and_then(|s| s.strip_suffix(".snap")) {
            let (i, t) = stem.split_once('-').context("invalid snapshot filename")?;
            list.push((i.parse()?, t.parse()?, entry.path()));
        }
    }
    list.sort_by_key(|(i, t, _)| (*i, *t));
    Ok(list)
}

fn find_latest_valid_snapshot(snap_dir: &Path) -> Result<(Option<SnapshotMeta>, u64)> {
    let snapshots = list_snapshots(snap_dir)?;
    let latest = snapshots.last().map_or(0, |s| s.0);
    for (idx, term, path) in snapshots.into_iter().rev() {
        match verify_snapshot(&path, idx, term, None, true) {
            Ok(meta) => return Ok((Some(meta), latest)),
            Err(err) => tracing::warn!(path = %path.display(), %err, "ignoring invalid snapshot"),
        }
    }
    Ok((None, latest))
}

fn prune_old_snapshots(snap_dir: &Path, keep: usize) -> Result<()> {
    let list = list_snapshots(snap_dir)?;
    if list.len() <= keep {
        return Ok(());
    }
    for (_, _, p) in &list[..list.len() - keep] {
        let _ = fs::remove_file(p);
    }
    sync_dir(snap_dir)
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

fn verify_snapshot(
    path: &Path,
    idx: u64,
    term: u64,
    exp: Option<&SnapshotMeta>,
    full_hash: bool,
) -> Result<SnapshotMeta> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    ensure!(
        size >= (SNAP_HDR_LEN + SNAP_TRL_LEN) as u64,
        "snapshot too small"
    );
    if let Some(e) = exp {
        ensure!(size == e.size, "snapshot size mismatch");
    }
    let mut fx = [0u8; SNAP_HDR_LEN];
    file.read_exact(&mut fx)?;
    ensure!(
        &fx[..4] == SNAP_MAGIC && u32_le(&fx[4..8]) == FORMAT_VERSION,
        "invalid RFS2 header"
    );
    ensure!(
        u64_le(&fx[8..16]) == idx && u64_le(&fx[16..24]) == term,
        "snapshot index/term mismatch"
    );
    let mlen = u32_le(&fx[24..28]) as usize;
    ensure!(
        mlen <= MAX_MEM_JSON && (SNAP_HDR_LEN + mlen + SNAP_TRL_LEN) as u64 <= size,
        "invalid snapshot membership len"
    );
    let mut mbytes = vec![0u8; mlen];
    file.read_exact(&mut mbytes)?;
    let membership: Membership = serde_json::from_slice(&mbytes)?;
    ensure!(
        !membership.voters.is_empty(),
        "snapshot membership has no voters"
    );
    if let Some(e) = exp {
        ensure!(membership == e.membership, "snapshot membership mismatch");
    }
    if !full_hash {
        file.seek(SeekFrom::End(-4))?;
        let mut m = [0u8; 4];
        file.read_exact(&mut m)?;
        ensure!(&m == SNAP_MAGIC, "invalid snapshot trailer magic");
        return Ok(exp.cloned().unwrap_or_default());
    }
    let mut fh = Sha256::new();
    for c in [&fx[..], &mbytes[..]] {
        fh.update(c);
    }
    let mut rem = size - (SNAP_HDR_LEN + mlen + SNAP_TRL_LEN) as u64;
    let mut buf = [0u8; 64 * 1024];
    while rem > 0 {
        let take = (rem as usize).min(buf.len());
        file.read_exact(&mut buf[..take])?;
        fh.update(&buf[..take]);
        rem -= take as u64;
    }
    let mut trl = [0u8; SNAP_TRL_LEN];
    file.read_exact(&mut trl)?;
    ensure!(
        &trl[32..36] == SNAP_MAGIC && fh.clone().finalize()[..] == trl[..32],
        "snapshot body/trailer mismatch"
    );
    fh.update(trl);
    Ok(SnapshotMeta {
        last_included_index: idx,
        last_included_term: term,
        size,
        sha256: fh.finalize().into(),
        membership,
    })
}

fn sync_dir(path: &Path) -> Result<()> {
    let dir = File::open(path)?;
    if let Err(e) = dir.sync_all()
        && !matches!(
            e.kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        )
    {
        return Err(e.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Pipeline, Sink};

    fn tdir(n: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rf_v2_{n}_{}", uuid::Uuid::now_v7()));
        fs::create_dir_all(&d).unwrap();
        d
    }
    fn cfg(stream: &str) -> Command {
        Command::Configure {
            stream: stream.into(),
            now: Some(100),
            check_pending_routes: true,
            pipeline: Box::new(Pipeline {
                shards: 2,
                parallelism: 1,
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
        }
    }
    fn mem3() -> Membership {
        Membership::from_voters(
            (1..=3)
                .map(|i| (i, format!("http://127.0.0.1:900{i}")))
                .collect(),
        )
    }
    fn ent(index: u64, term: u64, payload: EntryPayload) -> Arc<LogEntry> {
        Arc::new(LogEntry {
            index,
            term,
            payload,
        })
    }
    fn hs(current_term: u64, voted_for: Option<NodeId>) -> HardState {
        HardState {
            current_term,
            voted_for,
        }
    }

    #[test]
    fn wal_v2_recovers_torn_tail_truncates_conflicts_and_tracks_conf_changes() -> Result<()> {
        let dir = tdir("wal");
        {
            let mut s =
                LocalStore::open_with_segment_bytes(&dir, 1, Some("cluster-a"), false, 4096)?;
            assert!(LocalStore::open(&dir, 1, Some("cluster-a"), false).is_err());
            s.save_hard_state(hs(3, Some(2)), 4)?;
            let m2 = mem3().apply_change(
                2,
                &crate::ConfChange::AddLearner {
                    node_id: 4,
                    url: "http://127.0.0.1:9004".into(),
                },
            )?;
            let m5 = m2.apply_change(5, &crate::ConfChange::PromoteVoter { node_id: 4 })?;
            let es = vec![
                ent(1, 1, EntryPayload::Noop),
                ent(2, 1, EntryPayload::ConfChange(m2)),
                ent(
                    3,
                    1,
                    EntryPayload::Command(Box::new(Command::Prepare {
                        object: format!("wal/3-{}", "x".repeat(600)),
                        now: 30,
                    })),
                ),
                ent(
                    4,
                    2,
                    EntryPayload::Command(Box::new(Command::Prepare {
                        object: "wal/4".into(),
                        now: 40,
                    })),
                ),
                ent(5, 2, EntryPayload::ConfChange(m5)),
            ];
            s.append_entries(&es)?;
            assert_eq!(
                (s.last_index(), s.last_term(), s.wal_conf_changes.len()),
                (5, 2, 2)
            );
            s.truncate_from(5)?;
            assert_eq!((s.last_index(), s.wal_conf_changes.len()), (4, 1));
            s.append_entries(&[ent(5, 3, EntryPayload::Noop)])?;
        }
        let last_seg = segment_path(
            &dir.join("wal"),
            *list_segments(&dir.join("wal"))?.last().unwrap(),
        );
        OpenOptions::new()
            .append(true)
            .open(&last_seg)?
            .write_all(b"RFE2\x99\x00broken_tail")?;

        let s = LocalStore::open_with_segment_bytes(&dir, 1, Some("cluster-a"), false, 4096)?;
        assert_eq!(
            (
                s.hard_state.clone(),
                s.last_index(),
                s.last_term(),
                s.wal_conf_changes.len()
            ),
            (hs(3, Some(2)), 5, 3, 1)
        );
        assert_eq!(s.read_entries(1, 10, 1024 * 1024)?[4].term, 3);
        drop(s);
        let next = segment_path(&dir.join("wal"), 6);
        fs::write(&next, b"bad")?;
        assert!(LocalStore::open(&dir, 1, Some("cluster-a"), false).is_err());
        assert_eq!(fs::read(&next)?, b"bad");
        fs::write(&next, b"RFW")?;
        assert_eq!(
            LocalStore::open(&dir, 1, Some("cluster-a"), false)?.last_index(),
            5
        );
        let r = verify_dir(&dir)?;
        assert_eq!((r.wal_entries_verified, r.last_index), (5, 5));
        assert!(LocalStore::open(&dir, 2, Some("cluster-a"), false).is_err());
        assert!(LocalStore::open(&dir, 1, Some("cluster-b"), false).is_err());
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn catch_up_limits_uncompressed_entries_in_memory_and_after_restart() -> Result<()> {
        use super::super::core::{MAX_APPEND_BYTES, MAX_APPEND_ENTRIES, MemLog};
        use crate::{RESTORE_CHUNK_BYTES, RestoreSource};

        let dir = tdir("catchup_bytes");
        let mut store = LocalStore::open(&dir, 1, Some("cluster"), false)?;
        let source = RestoreSource {
            stream: "events".into(),
            epoch: 1,
            sha256: [0; 32],
            bytes: 80 * RESTORE_CHUNK_BYTES as u64,
        };
        let entries: Vec<_> = (0..80)
            .map(|i| {
                ent(
                    i + 1,
                    1,
                    EntryPayload::Command(Box::new(Command::AppendRestore {
                        source: source.clone(),
                        offset: i * RESTORE_CHUNK_BYTES as u64,
                        chunk: "a".repeat(RESTORE_CHUNK_BYTES),
                    })),
                )
            })
            .collect();
        let mut mirror = MemLog::default();
        mirror.append(&entries);
        store.append_entries(&entries)?;
        let check = |batch: Vec<Arc<LogEntry>>| {
            assert_eq!(batch[0].index, 1);
            assert!(serde_json::to_vec(&batch).unwrap().len() <= MAX_APPEND_BYTES);
            batch.last().unwrap().index
        };
        let last = check(
            mirror
                .read_cached(1, MAX_APPEND_ENTRIES, MAX_APPEND_BYTES)
                .unwrap(),
        );
        assert_eq!(
            check(store.read_entries(1, MAX_APPEND_ENTRIES, MAX_APPEND_BYTES)?),
            last
        );
        assert_eq!(
            store.read_entries(last + 1, MAX_APPEND_ENTRIES, 1)?[0].index,
            last + 1
        );
        // Evict the restore chunks from the tail, then rebuild the disk index.
        let padding: Vec<_> = (81..=4200).map(|i| ent(i, 1, EntryPayload::Noop)).collect();
        store.append_entries(&padding)?;
        drop(store);
        let reopened = LocalStore::open(&dir, 1, Some("cluster"), false)?;
        assert_eq!(
            check(reopened.read_entries(1, MAX_APPEND_ENTRIES, MAX_APPEND_BYTES)?),
            last
        );
        drop(reopened);
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn recovery_preserves_a_corrupt_frame_and_the_valid_suffix() -> Result<()> {
        let dir = tdir("corrupt_wal");
        let segment = segment_path(&dir.join("wal"), 1);
        {
            let mut s = LocalStore::open(&dir, 1, Some("cid"), false)?;
            s.append_entries(&[
                ent(1, 1, EntryPayload::Noop),
                ent(2, 1, EntryPayload::Command(Box::new(cfg("events")))),
                ent(3, 1, EntryPayload::Command(Box::new(cfg("audit")))),
            ])?;
        }
        let original = fs::read(&segment)?;
        let second = SEG_HDR_LEN as usize + FRAME_HDR_LEN;
        let third = second + FRAME_HDR_LEN + u32_le(&original[second + 12..second + 16]) as usize;
        let mut bad_crc = original.clone();
        bad_crc[second + FRAME_HDR_LEN] ^= 1;
        let mut bad_length = original.clone();
        bad_length[second + 12..second + 16].copy_from_slice(&4096_u32.to_le_bytes());
        let mut bad_last = original;
        bad_last[third + 12..third + 16].copy_from_slice(&4096_u32.to_le_bytes());
        for damaged in [bad_crc, bad_length, bad_last] {
            fs::write(&segment, &damaged)?;
            assert!(verify_dir(&dir).is_err());
            assert!(LocalStore::open(&dir, 1, Some("cid"), false).is_err());
            assert_eq!(fs::read(&segment)?, damaged);
        }
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn torn_payload_is_repaired_only_above_the_committed_floor() -> Result<()> {
        let dir = tdir("torn_payload");
        let segment = segment_path(&dir.join("wal"), 1);
        {
            let mut s = LocalStore::open(&dir, 1, Some("cid"), false)?;
            s.append_entries(&[
                ent(1, 1, EntryPayload::Noop),
                ent(2, 1, EntryPayload::Command(Box::new(cfg("events")))),
            ])?;
            s.save_hard_state(hs(2, None), 2)?;
        }
        let mut bytes = fs::read(&segment)?;
        bytes.pop();
        fs::write(&segment, &bytes)?;
        assert!(LocalStore::open(&dir, 1, Some("cid"), false).is_err());
        assert_eq!(fs::read(&segment)?, bytes);
        write_hard_state(&dir, &hs(2, None), 1)?;
        let mut s = LocalStore::open(&dir, 1, Some("cid"), false)?;
        assert_eq!(s.last_index(), 1);
        s.append_entries(&[ent(2, 2, EntryPayload::Noop)])?;
        drop(s);
        assert_eq!(verify_dir(&dir)?.last_index, 2);
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn damaged_snapshot_requires_a_complete_wal_bridge() -> Result<()> {
        let dir = tdir("snapshot_gap");
        {
            let mut s = LocalStore::open(&dir, 1, Some("cid"), false)?;
            let mut catalog = Catalog::default();
            for i in 1..=2 {
                let cmd = cfg(&format!("stream{i}"));
                s.append_entries(&[ent(i, 1, EntryPayload::Command(Box::new(cmd.clone())))])?;
                catalog.apply(cmd, i);
                let meta = write_and_finalize_snapshot(
                    &s.snap_dir,
                    encode_catalog_to_ram(i, 1, mem3(), &catalog)?,
                )?;
                s.commit_local_snapshot(meta, 0)?;
            }
            fs::write(snapshot_path(&s.snap_dir, 2, 1), b"corrupt snapshot")?;
        }
        let s = LocalStore::open(&dir, 1, Some("cid"), false)?;
        assert_eq!((s.snapshot_index(), s.last_index()), (1, 2));
        drop(s);
        fs::remove_file(segment_path(&dir.join("wal"), 2))?;
        assert!(LocalStore::open(&dir, 1, Some("cid"), false).is_err());
        fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn snapshot_v2_resumes_chunk_transfer_and_embeds_membership() -> Result<()> {
        let (da, db) = (tdir("snap_a"), tdir("snap_b"));
        let mut sa = LocalStore::open(&da, 1, Some("cluster-snap"), false)?;
        let mut cat = Catalog::default();
        cat.apply(cfg("events"), 1);
        let m = mem3();
        let meta = write_and_finalize_snapshot(
            &sa.snap_dir,
            encode_catalog_to_ram(10, 2, m.clone(), &cat)?,
        )?;
        sa.commit_local_snapshot(meta.clone(), COMPACT_RETAIN_TAIL)?;

        let mut sb = LocalStore::open(&db, 2, None, true)?;
        assert!(sb.cluster_id().is_none());
        sb.adopt_cluster_id("cluster-snap")?;
        let (mut off, mut injected) = (0u64, false);
        let installed_cat = loop {
            let (chunk, done) = read_snapshot_chunk_file(&sa.snap_dir, &meta, off, 96)?;
            if !injected && off > 0 {
                injected = true;
                let (ok, no, _) =
                    sb.receive_snapshot_chunk(meta.clone(), off + 96, &chunk, done)?;
                assert!(!ok && no == off);
            }
            let (ok, no, comp) = sb.receive_snapshot_chunk(meta.clone(), off, &chunk, done)?;
            assert!(ok);
            off = no;
            if let Some((im, cat)) = comp {
                assert_eq!(im, meta);
                break cat;
            }
        };
        assert!(installed_cat.has_stream("events"));
        assert_eq!(
            (
                sb.snapshot_index(),
                sb.snapshot.as_ref().unwrap().membership.clone()
            ),
            (10, m)
        );
        let _ = fs::remove_dir_all(&da);
        let _ = fs::remove_dir_all(&db);
        Ok(())
    }

    #[test]
    fn rejects_legacy_v1_cluster_json_and_supports_force_new_cluster() -> Result<()> {
        let leg = tdir("legacy");
        fs::write(
            leg.join("cluster.json"),
            br#"{"cluster_id":"old","node_id":1}"#,
        )?;
        assert!(
            LocalStore::open(&leg, 1, Some("old"), false)
                .err()
                .unwrap()
                .to_string()
                .contains("format v1")
        );
        let _ = fs::remove_dir_all(&leg);

        let dr = tdir("force_dr");
        {
            let mut s = LocalStore::open(&dr, 2, Some("cluster-dr"), false)?;
            s.append_entries(&[ent(1, 1, EntryPayload::Command(Box::new(cfg("critical"))))])?;
        }
        let meta = force_new_cluster(&dr, 2, "http://127.0.0.1:9992")?;
        assert_eq!(
            (
                meta.last_included_index,
                meta.membership.voters.get(&2).map(String::as_str)
            ),
            (2, Some("http://127.0.0.1:9992"))
        );
        assert_eq!(
            (inspect_dir(&dr)?.wal_segments, inspect_dir(&dr)?.last_index),
            (0, 2)
        );
        let re = LocalStore::open(&dr, 2, Some("cluster-dr"), false)?;
        assert!(
            re.load_snapshot_catalog()?
                .unwrap()
                .1
                .has_stream("critical")
        );
        drop(re);
        let _ = fs::remove_dir_all(&dr);
        Ok(())
    }

    /// Property B14 (I1, I9, I13, CE-14, CE-15): TermRuns differential model, HardState & snapshot monotonicity, exact prune.
    #[test]
    fn prop_b14_storage_term_runs_o1_index_hard_state_and_prune() -> Result<()> {
        let mut rng = 0x51a7_9e37_u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _ in 0..30 {
            let si = next() % 10;
            let st = if si > 0 { 1 + next() % 3 } else { 0 };
            let (mut runs, mut m, mut ct, mut ni) = (
                TermRuns::default(),
                BTreeMap::<u64, u64>::new(),
                st.max(1),
                si + 1,
            );
            for _ in 0..120 {
                match next() % 5 {
                    0..=2 => {
                        if next() % 4 == 0 {
                            ct += 1;
                        }
                        for _ in 0..(1 + next() % 6) {
                            runs.push(ni, ct);
                            m.insert(ni, ct);
                            ni += 1;
                        }
                    }
                    3 if !m.is_empty() => {
                        let (&lo, &hi) = (m.keys().next().unwrap(), m.keys().next_back().unwrap());
                        let cut = lo + next() % (hi - lo + 1);
                        runs.truncate_from(cut);
                        m.split_off(&cut);
                        ni = m.keys().next_back().copied().unwrap_or(si) + 1;
                        ct = m.values().next_back().copied().unwrap_or(st).max(1);
                    }
                    _ if !m.is_empty() => {
                        let (&lo, &hi) = (m.keys().next().unwrap(), m.keys().next_back().unwrap());
                        let keep = lo + next() % (hi - lo + 2);
                        runs.prune_before(keep);
                        m.retain(|&k, _| k >= keep);
                        if m.is_empty() {
                            ni = si + 1;
                        }
                    }
                    _ => {}
                }
                let el = m.keys().next_back().copied().unwrap_or(si);
                assert_eq!(
                    (runs.last_index(si), runs.first_index()),
                    (el, m.keys().next().copied())
                );
                for p in 0..=(el + 2) {
                    let exp = if p == 0 {
                        Some(0)
                    } else if si > 0 && p == si {
                        Some(st)
                    } else {
                        m.get(&p).copied()
                    };
                    assert_eq!(runs.term_at(p, si, st), exp);
                }
                for t in 1..=(ct + 1) {
                    let exp_l = m
                        .iter()
                        .rev()
                        .find(|&(_, &mt)| mt == t)
                        .map(|(&k, _)| k)
                        .or_else(|| (st == t && si > 0).then_some(si));
                    assert_eq!(runs.last_index_of_term(t, si, st), exp_l);
                    let at = el.saturating_sub(next() % 5);
                    let mut exp_f = at;
                    for (&k, &mt) in m.range(..=at).rev() {
                        if mt == t {
                            exp_f = k;
                        } else {
                            break;
                        }
                    }
                    if st == t && si > 0 {
                        exp_f = exp_f.min(si);
                    }
                    assert_eq!(runs.first_index_of_term(t, at, si, st), exp_f);
                }
            }
        }
        let dir = tdir("prop_store");
        let mut s = LocalStore::open_with_segment_bytes(&dir, 1, Some("cid"), false, 4096)?;
        s.save_hard_state(hs(5, Some(2)), 0)?;
        assert!(s.save_hard_state(hs(4, None), 0).is_err());
        assert!(s.save_hard_state(hs(5, Some(3)), 0).is_err());
        s.save_hard_state(hs(5, Some(2)), 10)?;
        s.save_hard_state(hs(6, Some(3)), 10)?;
        let pad = "p".repeat(120);
        for i in 1..=200u64 {
            s.append_entries(&[ent(
                i,
                6,
                EntryPayload::Command(Box::new(Command::Prepare {
                    object: format!("wal/{i}-{pad}"),
                    now: i,
                })),
            )])?;
        }
        let segs = list_segments(&dir.join("wal"))?;
        assert!(segs.len() >= 2);
        let meta = write_and_finalize_snapshot(
            &s.snap_dir,
            encode_catalog_to_ram(segs[1] - 1, 6, mem3(), &Catalog::default())?,
        )?;
        s.commit_local_snapshot(meta.clone(), 0)?;
        assert!(
            !list_segments(&dir.join("wal"))?.contains(&segs[0])
                && s.first_wal_index() == Some(segs[1])
        );
        // A6: Reading a compacted index (< loc_base) must error, never silently skip to loc_base.
        assert!(s.read_entries(1, 10, 1024 * 1024).is_err());
        // A6: Oversized snapshot chunk must fail and clear incoming_snap cleanly.
        let mut big = meta.clone();
        big.last_included_index += 5;
        big.size = 16;
        assert!(
            s.receive_snapshot_chunk(big.clone(), 0, &[0u8; 32], false)
                .is_err()
        );
        assert!(s.incoming_snap.is_none());
        // CE-22: Corrupt Zstd catalog body with matching outer SHA-256 MUST fail atomically
        // without deleting existing WAL or altering prior snapshot_index.
        let (pre_last, pre_snap) = (s.last_index(), s.snapshot_index());
        let corrupt_idx = pre_last + 10;
        let mem_json = serde_json::to_vec(&mem3())?;
        let mut raw = Vec::new();
        raw.extend_from_slice(SNAP_MAGIC);
        raw.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        raw.extend_from_slice(&corrupt_idx.to_le_bytes());
        raw.extend_from_slice(&7u64.to_le_bytes());
        raw.extend_from_slice(&(mem_json.len() as u32).to_le_bytes());
        raw.extend_from_slice(&mem_json);
        raw.extend_from_slice(b"not-valid-zstd-catalog-bytes");
        let bd: [u8; 32] = Sha256::digest(&raw).into();
        raw.extend_from_slice(&bd);
        raw.extend_from_slice(SNAP_MAGIC);
        let corrupt_meta = SnapshotMeta {
            last_included_index: corrupt_idx,
            last_included_term: 7,
            size: raw.len() as u64,
            sha256: Sha256::digest(&raw).into(),
            membership: mem3(),
        };
        assert!(
            s.receive_snapshot_chunk(corrupt_meta, 0, &raw, true)
                .is_err()
        );
        assert_eq!((s.last_index(), s.snapshot_index()), (pre_last, pre_snap));
        // R5-3: WAL must reject non-monotonic term regression.
        assert!(
            s.append_entries(&[ent(pre_last + 1, 5, EntryPayload::Noop)])
                .is_err()
        );
        // CE-26: Recovery auto-heals hard_state.current_term if WAL has a higher term.
        let hs_dir = tdir("ce26_hs_heal");
        {
            let mut sh = LocalStore::open(&hs_dir, 1, Some("ce26"), false)?;
            sh.append_entries(&[ent(1, 9, EntryPayload::Noop)])?;
            assert_eq!(sh.hard_state.current_term, 0);
        }
        let sh2 = LocalStore::open(&hs_dir, 1, Some("ce26"), false)?;
        assert_eq!(sh2.hard_state.current_term, 9);
        drop(sh2);
        let _ = fs::remove_dir_all(&hs_dir);
        assert!(s.receive_snapshot_chunk(meta, 0, &[], false).is_err());
        drop(s);
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}
