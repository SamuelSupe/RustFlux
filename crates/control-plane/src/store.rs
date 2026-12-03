#![allow(
    clippy::result_large_err,
    reason = "OpenRaft defines the storage error type"
)]

use std::ffi::OsString;
use std::fmt::Debug;
use std::fs::File;
use std::io::{BufWriter, Seek};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Result, ensure};
use openraft::storage::{LogState, RaftLogReader, RaftSnapshotBuilder, RaftStorage};
use openraft::{
    BasicNode, Entry, EntryPayload, LogId, Snapshot, SnapshotMeta, StorageError, StorageIOError,
    StoredMembership, Vote,
};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::{Config, Reply, snapshot_codec, state::Catalog};

mod snapshots;

use snapshots::{CHUNKS, SnapshotInput, cleanup_orphan_snapshots, read_snapshot};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
const LOGS: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log");

type StoreResult<T> = Result<T, StorageError<u64>>;

#[derive(Default)]
struct CommittedState {
    current: Option<LogId<u64>>,
    persisted: Option<LogId<u64>>,
}

#[derive(Default, Serialize, Deserialize)]
struct Machine {
    last: Option<LogId<u64>>,
    membership: StoredMembership<u64, BasicNode>,
    catalog: Catalog,
}

#[derive(Clone)]
pub(crate) struct Store {
    db: Arc<Database>,
    machine: Arc<RwLock<Machine>>,
    committed: Arc<StdMutex<CommittedState>>,
    snapshot_write: Arc<Mutex<()>>,
    snapshot_open: Arc<StdMutex<()>>,
    snapshot_dir: Arc<PathBuf>,
    snapshot_prefix: Arc<String>,
}

impl Store {
    pub(crate) fn open(path: &Path, id: u64) -> Result<Self> {
        let db = Database::create(path)?;
        let txn = db.begin_write()?;
        {
            let mut table = txn.open_table(META)?;
            let stored = table.get("node_id")?.map(|value| value.value().to_vec());
            if let Some(stored) = stored {
                ensure!(
                    stored == id.to_le_bytes(),
                    "Raft database belongs to another node"
                );
            } else {
                table.insert("node_id", id.to_le_bytes().as_slice())?;
            }
        }
        txn.open_table(LOGS)?;
        txn.open_table(CHUNKS)?;
        txn.commit()?;
        let snapshot_dir = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .to_owned();
        let mut prefix = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "control.redb".to_owned());
        prefix.push_str(".snap.");
        let committed = Self::read::<Option<LogId<u64>>>(&db, "committed")?.flatten();
        let (mut machine, active_snapshot) = {
            let txn = db.begin_read()?;
            let active = snapshots::active_snapshot_file(&txn)?;
            let machine = match read_snapshot(&txn, &snapshot_dir)? {
                Some((meta, input)) => Self::decode_snapshot(input, &meta)?,
                None => Machine::default(),
            };
            (machine, active)
        };
        cleanup_orphan_snapshots(&snapshot_dir, &prefix, active_snapshot.as_deref());
        machine.catalog.rebuild_indexes();
        Ok(Self {
            db: Arc::new(db),
            machine: Arc::new(RwLock::new(machine)),
            committed: Arc::new(StdMutex::new(CommittedState {
                current: committed,
                persisted: committed,
            })),
            snapshot_write: Arc::new(Mutex::new(())),
            snapshot_open: Arc::new(StdMutex::new(())),
            snapshot_dir: Arc::new(snapshot_dir),
            snapshot_prefix: Arc::new(prefix),
        })
    }

    pub(crate) fn flush_committed(&self) -> Result<()> {
        let pending = self.pending_committed();
        if pending.is_none() {
            return Ok(());
        }
        let target = pending.unwrap();
        tokio::task::block_in_place(|| {
            let txn = self.db.begin_write()?;
            txn.open_table(META)?
                .insert("committed", serde_json::to_vec(&target)?.as_slice())?;
            txn.commit()?;
            Ok::<_, anyhow::Error>(())
        })?;
        self.mark_committed_persisted(target);
        Ok(())
    }

    fn pending_committed(&self) -> Option<Option<LogId<u64>>> {
        let state = self.committed.lock().expect("committed lock");
        (state.current != state.persisted).then_some(state.current)
    }

    fn piggyback_committed(&self, txn: &WriteTransaction) -> Result<Option<Option<LogId<u64>>>> {
        let Some(target) = self.pending_committed() else {
            return Ok(None);
        };
        txn.open_table(META)?
            .insert("committed", serde_json::to_vec(&target)?.as_slice())?;
        Ok(Some(target))
    }

    fn mark_committed_persisted(&self, persisted: Option<LogId<u64>>) {
        let mut state = self.committed.lock().expect("committed lock");
        state.persisted = persisted;
    }

    fn snapshot_file_name(&self, snapshot_id: &str) -> String {
        let sanitized: String = snapshot_id
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                    ch
                } else {
                    '_'
                }
            })
            .collect();
        let mut name = OsString::from(self.snapshot_prefix.as_str());
        name.push(sanitized);
        name.to_string_lossy().into_owned()
    }

    pub(crate) async fn view<T>(&self, read: impl FnOnce(&Catalog) -> T) -> T {
        read(&self.machine.read().await.catalog)
    }

    fn read<T: DeserializeOwned>(db: &Database, key: &str) -> Result<Option<T>> {
        let txn = db.begin_read()?;
        let table = txn.open_table(META)?;
        table
            .get(key)?
            .map(|value| Ok(serde_json::from_slice(value.value())?))
            .transpose()
    }

    fn save<T: Serialize>(&self, key: &str, value: &T) -> StoreResult<()> {
        disk(|| {
            let txn = self.db.begin_write()?;
            txn.open_table(META)?
                .insert(key, serde_json::to_vec(value)?.as_slice())?;
            txn.commit()?;
            Ok(())
        })
    }

    fn snapshot_file(&self) -> Result<File> {
        Ok(tempfile::tempfile_in(self.snapshot_dir.as_ref())?)
    }

    fn decode_snapshot(
        input: impl std::io::Read,
        meta: &SnapshotMeta<u64, BasicNode>,
    ) -> Result<Machine> {
        let machine: Machine = snapshot_codec::read(input)?;
        ensure!(
            machine.last == meta.last_log_id && machine.membership == meta.last_membership,
            "snapshot data differs from its Raft metadata"
        );
        Ok(machine)
    }
}

fn disk<T>(operation: impl FnOnce() -> Result<T>) -> StoreResult<T> {
    // redb commits synchronously; keep its fsync off Tokio's async scheduling lanes.
    tokio::task::block_in_place(operation).map_err(|err| {
        StorageIOError::new(
            openraft::ErrorSubject::Store,
            openraft::ErrorVerb::Write,
            openraft::AnyError::error(err.to_string()),
        )
        .into()
    })
}

impl RaftLogReader<Config> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: R,
    ) -> StoreResult<Vec<Entry<Config>>> {
        disk(|| {
            let txn = self.db.begin_read()?;
            let table = txn.open_table(LOGS)?;
            table
                .range(range)?
                .map(|entry| Ok(serde_json::from_slice(entry?.1.value())?))
                .collect()
        })
    }
}

impl RaftSnapshotBuilder<Config> for Store {
    async fn build_snapshot(&mut self) -> StoreResult<Snapshot<Config>> {
        let _snapshot = self.snapshot_write.lock().await;
        let state = self.machine.read().await;
        let meta = SnapshotMeta {
            last_log_id: state.last,
            last_membership: state.membership.clone(),
            snapshot_id: Uuid::now_v7().to_string(),
        };
        let mut data = disk(|| {
            let mut file = self.snapshot_file()?;
            snapshot_codec::write(BufWriter::with_capacity(256 * 1024, &mut file), &*state)?;
            Ok(file)
        })?;
        // Persistence can overlap applying newer logs. Snapshot writes stay ordered.
        drop(state);
        self.save_snapshot(&meta, &mut data)?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(data)),
        })
    }
}

impl RaftStorage<Config> for Store {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn save_vote(&mut self, vote: &Vote<u64>) -> StoreResult<()> {
        self.save("vote", vote)
    }

    async fn read_vote(&mut self) -> StoreResult<Option<Vote<u64>>> {
        disk(|| Self::read(&self.db, "vote"))
    }

    async fn save_committed(&mut self, committed: Option<LogId<u64>>) -> StoreResult<()> {
        // Committed log ID is reconstructible by Raft; keep it in memory and piggyback
        // persistence onto existing redb write transactions to cut fsyncs in half.
        self.committed.lock().expect("committed lock").current = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> StoreResult<Option<LogId<u64>>> {
        Ok(self.committed.lock().expect("committed lock").current)
    }

    async fn get_log_state(&mut self) -> StoreResult<LogState<Config>> {
        disk(|| {
            let txn = self.db.begin_read()?;
            let logs = txn.open_table(LOGS)?;
            let metadata = txn.open_table(META)?;
            let last_purged_log_id = metadata
                .get("purged")?
                .map(|v| serde_json::from_slice(v.value()))
                .transpose()?;
            let last_log_id = logs
                .last()?
                .map(|(_, v)| serde_json::from_slice::<Entry<Config>>(v.value()))
                .transpose()?
                .map(|entry| entry.log_id)
                .or(last_purged_log_id);
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn append_to_log<I: IntoIterator<Item = Entry<Config>> + Send>(
        &mut self,
        entries: I,
    ) -> StoreResult<()> {
        disk(|| {
            let txn = self.db.begin_write()?;
            {
                let mut logs = txn.open_table(LOGS)?;
                for entry in entries {
                    logs.insert(entry.log_id.index, serde_json::to_vec(&entry)?.as_slice())?;
                }
            }
            let persisted = self.piggyback_committed(&txn)?;
            txn.commit()?;
            if let Some(committed) = persisted {
                self.mark_committed_persisted(committed);
            }
            Ok(())
        })
    }

    async fn delete_conflict_logs_since(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        disk(|| {
            let txn = self.db.begin_write()?;
            txn.open_table(LOGS)?
                .retain_in(log_id.index.., |_, _| false)?;
            txn.commit()?;
            Ok(())
        })
    }

    async fn purge_logs_upto(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        disk(|| {
            let txn = self.db.begin_write()?;
            txn.open_table(LOGS)?
                .retain_in(..=log_id.index, |_, _| false)?;
            txn.open_table(META)?
                .insert("purged", serde_json::to_vec(&log_id)?.as_slice())?;
            let persisted = self.piggyback_committed(&txn)?;
            txn.commit()?;
            if let Some(committed) = persisted {
                self.mark_committed_persisted(committed);
            }
            Ok(())
        })
    }

    async fn last_applied_state(
        &mut self,
    ) -> StoreResult<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>)> {
        let state = self.machine.read().await;
        Ok((state.last, state.membership.clone()))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<Config>],
    ) -> StoreResult<Vec<Reply>> {
        let mut state = self.machine.write().await;
        let mut replies = Vec::with_capacity(entries.len());
        for entry in entries {
            state.last = Some(entry.log_id);
            let reply = match &entry.payload {
                EntryPayload::Normal(command) => {
                    state.catalog.apply(command.clone(), entry.log_id.index)
                }
                EntryPayload::Membership(membership) => {
                    state.membership =
                        StoredMembership::new(Some(entry.log_id), membership.clone());
                    Reply::Unit(Ok(()))
                }
                EntryPayload::Blank => Reply::Unit(Ok(())),
            };
            replies.push(reply);
        }
        Ok(replies)
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> StoreResult<Box<tokio::fs::File>> {
        disk(|| Ok(Box::new(tokio::fs::File::from_std(self.snapshot_file()?))))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<tokio::fs::File>,
    ) -> StoreResult<()> {
        let _snapshot = self.snapshot_write.lock().await;
        let mut state = self.machine.write().await;
        let mut data = snapshot.into_std().await;
        let machine = disk(|| {
            data.rewind()?;
            let mut machine = Self::decode_snapshot(&mut data, meta)?;
            machine.catalog.rebuild_indexes();
            Ok(machine)
        })?;
        self.save_snapshot(meta, &mut data)?;
        *state = machine;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> StoreResult<Option<Snapshot<Config>>> {
        disk(|| {
            let snapshot = {
                // Pin the name until File::open has acquired an inode; the handle survives unlink.
                let _opening = self.snapshot_open.lock().expect("snapshot open lock");
                let txn = self.db.begin_read()?;
                read_snapshot(&txn, self.snapshot_dir.as_ref())?
            };
            let Some((meta, input)) = snapshot else {
                return Ok(None);
            };
            let file = match input {
                SnapshotInput::External(mut file) => {
                    file.rewind()?;
                    file
                }
                mut input => {
                    let mut file = self.snapshot_file()?;
                    std::io::copy(&mut input, &mut file)?;
                    file.rewind()?;
                    file
                }
            };
            Ok(Some(Snapshot {
                meta,
                snapshot: Box::new(tokio::fs::File::from_std(file)),
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::Suite;

    #[test]
    fn passes_openraft_storage_contract() -> Result<()> {
        let directory = tempfile::tempdir()?;
        Suite::test_all(|| async {
            let path = directory.path().join(Uuid::now_v7().to_string());
            Store::open(&path, 1).expect("open test store")
        })?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn installing_readers_can_open_snapshots_during_rotation() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let mut store = Store::open(&directory.path().join("raft.redb"), 1)?;
        store.build_snapshot().await?;
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let mut reader = store.clone();
            let done = finished.clone();
            readers.spawn(async move {
                loop {
                    let snap = reader.get_current_snapshot().await?.unwrap();
                    let file = snap.snapshot.into_std().await;
                    Store::decode_snapshot(file, &snap.meta)?;
                    if done.load(std::sync::atomic::Ordering::Acquire) {
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::task::yield_now().await;
                }
            });
        }
        for _ in 0..48 {
            store.build_snapshot().await?;
        }
        finished.store(true, std::sync::atomic::Ordering::Release);
        while let Some(result) = readers.join_next().await {
            result??;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopens_legacy_snapshot_and_migrates_on_next_snapshot() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("control.redb");
        let store = Store::open(&path, 1)?;
        let meta = SnapshotMeta::<u64, BasicNode> {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: "legacy".to_owned(),
        };
        {
            let txn = store.db.begin_write()?;
            {
                let mut metadata = txn.open_table(META)?;
                metadata.insert("snapshot_meta", serde_json::to_vec(&meta)?.as_slice())?;
                metadata.insert(
                    "snapshot_data",
                    serde_json::to_vec(&Machine::default())?.as_slice(),
                )?;
            }
            txn.commit()?;
        }
        drop(store);
        let mut store = Store::open(&path, 1)?;
        assert_eq!(
            store
                .get_current_snapshot()
                .await?
                .unwrap()
                .meta
                .snapshot_id,
            "legacy"
        );
        let snapshot = store.build_snapshot().await?;
        {
            let txn = store.db.begin_read()?;
            let table = txn.open_table(META)?;
            assert!(table.get("snapshot_data")?.is_none());
            assert!(table.get("snapshot_length")?.is_some());
        }
        drop(store);
        let mut restored = Store::open(&path, 1)?;
        assert_eq!(
            restored.get_current_snapshot().await?.unwrap().meta,
            snapshot.meta
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_snapshot_keeps_chunks_empty_and_piggybacks_committed() -> Result<()> {
        use openraft::LeaderId;
        use redb::ReadableTableMetadata;

        let directory = tempfile::tempdir()?;
        let path = directory.path().join("control.redb");
        let mut store = Store::open(&path, 1)?;
        let committed = Some(LogId::new(LeaderId::new(1, 1), 7));
        store.save_committed(committed).await?;
        assert_eq!(store.read_committed().await?, committed);
        // Not written to redb yet before piggyback/flush.
        assert_eq!(
            Store::read::<Option<LogId<u64>>>(&store.db, "committed")?.flatten(),
            None
        );

        let first = store.build_snapshot().await?;
        // Snapshot persisted externally, CHUNKS stayed empty, and committed piggybacked.
        {
            let txn = store.db.begin_read()?;
            let chunks = txn.open_table(CHUNKS)?;
            assert_eq!(chunks.len()?, 0);
            let meta = txn.open_table(META)?;
            let name = std::str::from_utf8(meta.get("snapshot_file")?.unwrap().value())?.to_owned();
            assert!(directory.path().join(&name).exists());
        }
        assert_eq!(
            Store::read::<Option<LogId<u64>>>(&store.db, "committed")?.flatten(),
            committed
        );

        // Next snapshot replaces the external file and cleans up the old one.
        let second = store.build_snapshot().await?;
        assert_ne!(first.meta.snapshot_id, second.meta.snapshot_id);
        let snap_files: Vec<_> = std::fs::read_dir(directory.path())?
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("control.redb.snap.")
            })
            .collect();
        assert_eq!(snap_files.len(), 1);

        let newer = Some(LogId::new(LeaderId::new(1, 1), 9));
        store.save_committed(newer).await?;
        store.flush_committed()?;
        drop(store);

        let mut reopened = Store::open(&path, 1)?;
        assert_eq!(reopened.read_committed().await?, newer);
        assert_eq!(
            reopened.get_current_snapshot().await?.unwrap().meta,
            second.meta
        );
        Ok(())
    }
}
