use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Outcome, Problem};

const HEARTBEAT_TTL_MS: u64 = 15_000;
const HISTORY_MS: u64 = 300_000;
const BUCKET_MS: u64 = 5_000;
const LOOKAHEAD_MS: u64 = 16_000;

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct WarmPool {
    workers: BTreeMap<String, (u64, u16)>,
    wakes: BTreeMap<u64, u64>,
}

impl WarmPool {
    pub(crate) fn report(&mut self, worker: String, slots: u16, now: u64) -> Outcome<()> {
        if worker.is_empty() || worker.len() > 128 || slots > 64 {
            return Err(Problem::Invalid);
        }
        self.workers.retain(|_, (until, _)| *until > now);
        if slots == 0 {
            self.workers.remove(&worker);
        } else {
            self.workers.insert(worker, (now + HEARTBEAT_TTL_MS, slots));
        }
        Ok(())
    }

    pub(crate) fn wake(&mut self, count: u64, now: u64) {
        if count == 0 {
            return;
        }
        let bucket = now / BUCKET_MS * BUCKET_MS;
        let oldest = bucket.saturating_sub(HISTORY_MS - BUCKET_MS);
        self.wakes.retain(|start, _| *start >= oldest);
        let wakes = self.wakes.entry(bucket).or_default();
        *wakes = wakes.saturating_add(count);
    }

    #[cfg(not(feature = "raft"))]
    pub(crate) fn pending_wakes(self) -> BTreeMap<u64, u64> {
        self.wakes
    }

    pub(crate) fn capacity(&self, now: u64) -> (usize, usize) {
        let slots = self
            .workers
            .values()
            .filter(|(until, _)| *until > now)
            .map(|(_, slots)| usize::from(*slots))
            .sum();
        let oldest = (now / BUCKET_MS * BUCKET_MS).saturating_sub(HISTORY_MS - BUCKET_MS);
        let wakes = self
            .wakes
            .range(oldest..)
            .map(|(_, count)| count)
            .copied()
            .fold(0u64, u64::saturating_add);
        let target = wakes
            .saturating_mul(LOOKAHEAD_MS)
            .div_ceil(HISTORY_MS)
            .clamp(1, 16) as usize;
        (slots, target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_and_wake_pressure_change_capacity() {
        let mut pool = WarmPool::default();
        assert_eq!(pool.capacity(0), (0, 1));
        pool.report("a".to_owned(), 2, 0).unwrap();
        pool.wake(60, 5_000);
        assert_eq!(pool.capacity(5_000), (2, 4));
        pool.report("b".to_owned(), 1, 10_000).unwrap();
        assert_eq!(pool.capacity(10_000), (3, 4));
        assert_eq!(pool.capacity(15_000), (1, 4));
        pool.report("b".to_owned(), 0, 15_001).unwrap();
        assert_eq!(pool.capacity(15_001), (0, 4));
        assert_eq!(pool.capacity(305_000), (0, 1));
    }
}
