use std::collections::{HashMap, hash_map::Entry};

use super::{Catalog, Lease, Shard};
use crate::Lane;

#[derive(Default)]
pub(super) struct LeaseTokens([HashMap<String, Location>; 2]);

struct Location {
    stream: String,
    shard: u16,
    id: u64,
}

impl LeaseTokens {
    pub(super) fn insert(&mut self, lane: Lane, stream: &str, shard: u16, lease: &Lease) {
        let make = || Location {
            stream: stream.to_owned(),
            shard,
            id: lease.id,
        };
        match self.0[lane.index()].entry(lease.token.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(make());
            }
            Entry::Occupied(mut entry) if entry.get().id < lease.id => {
                entry.insert(make());
            }
            Entry::Occupied(_) => {}
        }
    }

    pub(super) fn remove(&mut self, lane: Lane, lease: &Lease) {
        let tokens = &mut self.0[lane.index()];
        if tokens
            .get(&lease.token)
            .is_some_and(|known| known.id == lease.id)
        {
            tokens.remove(&lease.token);
        }
    }
}

impl Catalog {
    pub(super) fn rebuild_lease_tokens(&mut self) {
        self.lease_tokens = LeaseTokens::default();
        for (stream, record) in &self.streams {
            for (&id, shard) in &record.shards {
                for lane in [Lane::Raw, Lane::Compute] {
                    if let Some(lease) = &shard.progress(lane).lease {
                        self.lease_tokens.insert(lane, stream, id, lease);
                    }
                }
            }
        }
    }

    pub(super) fn existing_lease(
        &self,
        lane: Lane,
        token: &str,
        now: u64,
    ) -> Option<(&str, u16, &Shard, &Lease)> {
        let location = self.lease_tokens.0[lane.index()].get(token)?;
        let shard = self
            .streams
            .get(&location.stream)?
            .shards
            .get(&location.shard)?;
        let lease = shard
            .progress(lane)
            .lease
            .as_ref()
            .filter(|lease| lease.id == location.id && lease.until > now)?;
        Some((&location.stream, location.shard, shard, lease))
    }
}
