use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::Lane;

const WINDOW_MS: u64 = 30_000;
const BUCKET_MS: u64 = 5_000;

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Rates(BTreeMap<u64, [Sample; 2]>);

#[derive(Default, Deserialize, Serialize)]
struct Sample {
    ingress: u64,
    consumed: u64,
    busy_ms: u64,
    batches: u64,
}

impl Rates {
    fn sample(&mut self, lane: Lane, now: u64) -> &mut Sample {
        let bucket = floor(now);
        self.0.retain(|start, _| *start >= oldest(now));
        &mut self.0.entry(bucket).or_default()[lane.index()]
    }

    pub(crate) fn ingest(&mut self, lane: Lane, now: u64, bytes: u64) {
        let sample = self.sample(lane, now);
        sample.ingress = sample.ingress.saturating_add(bytes);
    }

    pub(crate) fn complete(&mut self, lane: Lane, now: u64, bytes: u64, elapsed: u64) {
        let sample = self.sample(lane, now);
        sample.consumed = sample.consumed.saturating_add(bytes);
        sample.busy_ms = sample.busy_ms.saturating_add(elapsed.max(1));
        sample.batches += 1;
    }

    pub(crate) fn target(&self, lane: Lane, now: u64, backlog: u64, ready: usize) -> usize {
        if ready <= 1 {
            return ready;
        }
        let mut total = Sample::default();
        for sample in self
            .0
            .range(oldest(now)..)
            .map(|(_, pair)| &pair[lane.index()])
        {
            total.ingress = total.ingress.saturating_add(sample.ingress);
            total.consumed = total.consumed.saturating_add(sample.consumed);
            total.busy_ms = total.busy_ms.saturating_add(sample.busy_ms);
            total.batches = total.batches.saturating_add(sample.batches);
        }
        if total.batches < 3 || total.consumed == 0 {
            return ready;
        }
        // Each slot must keep up with incoming traffic and clear its share of the backlog within the horizon.
        let needed = ((u128::from(total.ingress) + u128::from(backlog))
            * u128::from(total.busy_ms))
        .div_ceil(u128::from(WINDOW_MS) * u128::from(total.consumed));
        needed.clamp(1, ready as u128) as usize
    }
}

fn floor(now: u64) -> u64 {
    now / BUCKET_MS * BUCKET_MS
}

fn oldest(now: u64) -> u64 {
    floor(now).saturating_sub(WINDOW_MS - BUCKET_MS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catchup_is_lane_specific_and_bounded_by_ready_shards() {
        let mut rates = Rates::default();
        let now = 40_000;
        for _ in 0..3 {
            rates.complete(Lane::Raw, now, 1_000, 1_000);
        }
        rates.ingest(Lane::Raw, now, 30_000);
        assert_eq!(rates.target(Lane::Raw, now, 60_000, 8), 3);
        assert_eq!(rates.target(Lane::Raw, now, 60_000, 2), 2);
        assert_eq!(rates.target(Lane::Raw, now, 3_000, 8), 2);
        assert_eq!(rates.target(Lane::Compute, now, 60_000, 8), 8);
        assert_eq!(rates.target(Lane::Raw, now + 30_000, 60_000, 8), 8);
        assert_eq!(rates.target(Lane::Raw, now, 0, 0), 0);
    }
}
