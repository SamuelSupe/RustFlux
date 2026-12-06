use std::collections::BTreeSet;

use super::{Catalog, Stream};

const EXPIRE_LIMIT: usize = 32_768;
pub(crate) const MAX_COMMIT_RECEIPTS: usize = 16_384;
pub(crate) const MAX_STREAM_DEDUP_ENTRIES: usize = 262_144;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Expiry {
    Upload(String),
    Receipt(String),
    Dedup { stream: String, key: String },
}

#[derive(Default)]
pub(super) struct Expirations(BTreeSet<(u64, Expiry)>);

impl Expirations {
    pub(super) fn schedule(&mut self, deadline: u64, item: Expiry) {
        if deadline != u64::MAX {
            self.0.insert((deadline, item));
        }
    }

    pub(super) fn reschedule(&mut self, previous: u64, deadline: u64, item: Expiry) {
        if previous != u64::MAX {
            self.cancel(previous, item.clone());
        }
        self.schedule(deadline, item);
    }

    pub(super) fn cancel(&mut self, deadline: u64, item: Expiry) {
        self.0.remove(&(deadline, item));
    }

    pub(super) fn due(&self, now: u64) -> bool {
        self.0.first().is_some_and(|(deadline, _)| *deadline <= now)
    }
}

impl Stream {
    pub(super) fn receipt_count(&self) -> usize {
        self.dedup.len() + self.omitted_receipts
    }

    pub(super) fn schedule_dedup_expiry(&mut self, previous: u64, deadline: u64, key: String) {
        if previous != u64::MAX {
            self.dedup_expirations.remove(&(previous, key.clone()));
        }
        if deadline != u64::MAX {
            self.dedup_expirations.insert((deadline, key));
        }
    }

    // At capacity, this many finite receipts must have expired before a new key fits.
    // A stream containing only pinned receipts may have no such deadline.
    pub(super) fn dedup_slot_deadline(&self) -> Option<u64> {
        let offset = self.receipt_count().checked_sub(MAX_STREAM_DEDUP_ENTRIES)?;
        self.dedup_expirations.iter().nth(offset).map(|(at, _)| *at)
    }

    pub(super) fn dedup_full(&self, key: &str, now: u64) -> bool {
        self.receipt_count() >= MAX_STREAM_DEDUP_ENTRIES
            && !self.dedup.contains_key(key)
            && self.dedup_slot_deadline().is_none_or(|at| at > now)
    }

    pub(super) fn enforce_dedup_cap(
        &mut self,
        stream_name: &str,
        expirations: &mut Expirations,
        evict_through: u64,
    ) {
        while self.receipt_count() > MAX_STREAM_DEDUP_ENTRIES
            && self
                .dedup_expirations
                .first()
                .is_some_and(|(deadline, _)| *deadline <= evict_through)
        {
            let (deadline, key) = self
                .dedup_expirations
                .pop_first()
                .expect("evictable receipt");
            self.dedup.remove(&key);
            expirations.cancel(
                deadline,
                Expiry::Dedup {
                    stream: stream_name.to_owned(),
                    key,
                },
            );
        }
    }
}

impl Catalog {
    pub(crate) fn has_due_expirations(&self, now: u64) -> bool {
        self.expirations.due(now.max(self.clock))
    }

    pub(crate) fn needs_collect(&self, now: u64) -> bool {
        let now = now.max(self.clock);
        self.expirations.due(now)
            || self.garbage.len() > self.manifest_pins.len() + self.isolated_objects.len()
            || self.garbage.iter().any(|key| !self.object_pinned(key))
    }

    pub(crate) fn enforce_receipt_cap(&mut self) {
        while self.receipts.len() > MAX_COMMIT_RECEIPTS {
            let Some((deadline, object)) = self.receipt_expirations.pop_first() else {
                break;
            };
            self.receipts.remove(&object);
            self.expirations.cancel(deadline, Expiry::Receipt(object));
        }
    }

    pub(super) fn expire(&mut self, now: u64) {
        for _ in 0..EXPIRE_LIMIT {
            if !self.expirations.due(now) {
                break;
            }
            let (deadline, item) = self.expirations.0.pop_first().expect("due expiration");
            match item {
                Expiry::Upload(object) => {
                    self.uploads.remove(&object);
                    self.garbage.insert(object);
                }
                Expiry::Receipt(object) => {
                    self.receipt_expirations.remove(&(deadline, object.clone()));
                    self.receipts.remove(&object);
                }
                Expiry::Dedup { stream, key } => {
                    if let Some(stream) = self.streams.get_mut(&stream) {
                        stream.dedup_expirations.remove(&(deadline, key.clone()));
                        stream.dedup.remove(&key);
                    }
                }
            }
        }
    }

    pub(super) fn rebuild_expirations(&mut self) {
        self.expirations = Expirations::default();
        self.receipt_expirations.clear();
        for (object, &until) in &self.uploads {
            self.expirations
                .schedule(until, Expiry::Upload(object.clone()));
        }
        for (object, (until, _)) in &self.receipts {
            self.expirations
                .schedule(*until, Expiry::Receipt(object.clone()));
            if *until != u64::MAX {
                self.receipt_expirations.insert((*until, object.clone()));
            }
        }
        for (name, stream) in &mut self.streams {
            stream.dedup_expirations.clear();
            for (key, entry) in stream
                .dedup
                .iter()
                .filter(|(_, entry)| entry.until != u64::MAX)
            {
                self.expirations.schedule(
                    entry.until,
                    Expiry::Dedup {
                        stream: name.clone(),
                        key: key.clone(),
                    },
                );
                stream.dedup_expirations.insert((entry.until, key.clone()));
            }
        }
    }
}
