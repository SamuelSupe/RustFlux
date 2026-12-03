use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use super::{Catalog, window_input};
use crate::{Outcome, Pipeline, Problem, Sink};

#[derive(Default)]
pub(super) struct PendingRoutes(BTreeMap<(String, String), usize>);

impl PendingRoutes {
    pub(super) fn insert(&mut self, stream: &str, input: &str) {
        *self
            .0
            .entry((stream.to_owned(), input.to_owned()))
            .or_default() += 1;
    }

    pub(super) fn remove(&mut self, stream: &str, input: &str) {
        let Entry::Occupied(mut entry) = self.0.entry((stream.to_owned(), input.to_owned())) else {
            debug_assert!(false, "released a route with no pending batch");
            return;
        };
        if *entry.get() == 1 {
            entry.remove();
        } else {
            *entry.get_mut() -= 1;
        }
    }

    fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .keys()
            .map(|(stream, input)| (stream.as_str(), input.as_str()))
    }
}

impl Catalog {
    pub(super) fn rebuild_pending_routes(&mut self) {
        for stream in self.streams.values_mut() {
            stream.pending_routes = PendingRoutes::default();
            for batch in stream
                .shards
                .values()
                .flat_map(|shard| shard.batches.values())
            {
                if let Some((target, input)) = batch.raw.as_ref().and_then(Sink::stream_input) {
                    stream.pending_routes.insert(target, input);
                }
            }
        }
    }

    pub(super) fn validate_routes(
        &self,
        stream: &str,
        pipeline: &Pipeline,
        check_pending_routes: bool,
    ) -> Outcome<()> {
        if pipeline
            .compute
            .as_ref()
            .is_some_and(|compute| compute.sink.stream_input().is_some())
        {
            return Err(Problem::InvalidRoute);
        }
        if let Some((target, input)) = pipeline.raw.as_ref().and_then(Sink::stream_input) {
            let target_pipeline = &self
                .streams
                .get(target)
                .ok_or(Problem::InvalidRoute)?
                .config
                .pipeline;
            let schema = window_input(target_pipeline, input).ok_or(Problem::InvalidRoute)?;
            if target_pipeline
                .compute
                .as_ref()
                .is_some_and(|compute| compute.event_time)
                || pipeline.compute.as_ref().is_some_and(|compute| {
                    &compute.schema != schema
                        || compute.inputs.values().any(|source| source != schema)
                })
                || self.route_reaches(target, stream, check_pending_routes)
            {
                return Err(Problem::InvalidRoute);
            }
        }
        let current = self.streams.get(stream);
        let invalidated = |(target, input): (&str, &str)| {
            if target != stream {
                return false;
            }
            let old = current.and_then(|stream| window_input(&stream.config.pipeline, input));
            let new = window_input(pipeline, input);
            new.is_none()
                || old != new
                || pipeline
                    .compute
                    .as_ref()
                    .is_some_and(|compute| compute.event_time)
        };
        if self.streams.values().any(|source| {
            source
                .config
                .pipeline
                .raw
                .as_ref()
                .and_then(Sink::stream_input)
                .is_some_and(invalidated)
                || source.pending_routes.iter().any(invalidated)
        }) {
            return Err(Problem::InvalidRoute);
        }
        Ok(())
    }

    fn route_reaches(&self, from: &str, destination: &str, check_pending_routes: bool) -> bool {
        let mut visited = BTreeSet::new();
        let mut next = vec![from];
        while let Some(name) = next.pop() {
            if name == destination {
                return true;
            }
            if !visited.insert(name) {
                // Old commands only followed a single chain of configured routes.
                if !check_pending_routes {
                    return true;
                }
                continue;
            }
            let Some(stream) = self.streams.get(name) else {
                continue;
            };
            if let Some((target, _)) = stream
                .config
                .pipeline
                .raw
                .as_ref()
                .and_then(Sink::stream_input)
            {
                next.push(target);
            }
            if check_pending_routes {
                next.extend(stream.pending_routes.iter().map(|(target, _)| target));
            }
        }
        false
    }
}
