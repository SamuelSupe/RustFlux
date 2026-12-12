use super::*;
use std::fmt::Write;

#[derive(Default)]
pub(super) struct WindowTotals {
    pub(super) count: usize,
    pub(super) input_bytes: u64,
}

impl Catalog {
    pub(crate) fn write_window_metrics(&self, body: &mut String, now: u64) {
        body.push_str(concat!(
            "# TYPE rustflux_open_windows gauge\n",
            "# TYPE rustflux_window_input_bytes gauge\n",
            "# TYPE rustflux_windows_waiting_for_watermark gauge\n",
            "# TYPE rustflux_window_watermark_wait_seconds gauge\n",
            "# TYPE rustflux_window_budget_utilization gauge\n",
            "# TYPE rustflux_window_budget_rejected_batches_total counter\n",
        ));
        for (name, stream) in &self.streams {
            if stream.window_totals.count == 0
                && !stream
                    .config
                    .pipeline
                    .compute
                    .as_ref()
                    .is_some_and(|compute| compute.window_ms.is_some())
            {
                continue;
            }
            let usage = stream.window_usage(now.max(self.clock));
            let budget = stream.config.pipeline.window_budget;
            let utilization = (stream.window_totals.count as f64 / budget.max_open_windows as f64)
                .max(usage.input_bytes as f64 / budget.max_input_bytes as f64);
            let label = format!("{{stream={name:?}}}");
            let _ = writeln!(
                body,
                "rustflux_open_windows{label} {}",
                stream.window_totals.count
            );
            let _ = writeln!(
                body,
                "rustflux_window_input_bytes{label} {}",
                usage.input_bytes
            );
            let _ = writeln!(
                body,
                "rustflux_windows_waiting_for_watermark{label} {}",
                usage.waiting_for_watermark
            );
            let _ = writeln!(
                body,
                "rustflux_window_watermark_wait_seconds{label} {}",
                usage.oldest_watermark_wait_ms as f64 / 1000.0
            );
            let _ = writeln!(
                body,
                "rustflux_window_budget_utilization{label} {utilization}"
            );
            let _ = writeln!(
                body,
                "rustflux_window_budget_rejected_batches_total{label} {}",
                usage.rejected_batches
            );
        }
    }

    pub(super) fn advance_watermark(
        &mut self,
        name: &str,
        watermark: u64,
        now: u64,
        epoch: u64,
    ) -> Outcome<()> {
        let now = self.record_time(now);
        let stream = self.streams.get_mut(name).ok_or(Problem::NotFound)?;
        if stream
            .event_watermark_ms
            .is_some_and(|current| watermark < current)
        {
            return Err(Problem::Conflict);
        }
        if stream.event_watermark_ms == Some(watermark) {
            return Ok(());
        }
        stream.event_watermark_ms = Some(watermark);
        let mut wakes = false;
        for shard in stream.shards.values_mut() {
            while shard
                .waiting_events
                .first()
                .is_some_and(|(end, _)| *end <= watermark)
            {
                let (_, key) = shard.waiting_events.pop_first().expect("due event window");
                shard
                    .windows
                    .get_mut(&key)
                    .expect("staged window")
                    .timer_fired = true;
                shard.ready_windows.insert(key);
                wakes = true;
            }
        }
        stream.checkpoints.dirty = true;
        if wakes {
            stream.last_window_wake_ts = Some(now);
            stream.wake_job(WakeSource::Window, now, epoch);
            self.sync_stream_activity(name);
            self.warm.wake(1, now);
        } else {
            stream.invalidate_final_checkpoint();
        }
        Ok(())
    }
}

impl Stream {
    pub(super) fn rebuild_window_totals(&mut self) {
        self.window_totals = WindowTotals::default();
        for shard in self.shards.values() {
            self.window_totals.count += shard.windows.len();
            self.window_totals.input_bytes += shard
                .windows
                .values()
                .map(|window| window.bytes)
                .sum::<u64>();
        }
    }

    pub(super) fn window_usage(&self, now: u64) -> WindowUsage {
        let mut usage = WindowUsage {
            input_bytes: self.window_totals.input_bytes,
            rejected_batches: self.window_rejections,
            ..WindowUsage::default()
        };
        for window in self
            .shards
            .values()
            .flat_map(|shard| shard.windows.values())
        {
            if window.compute.event_time
                && self
                    .event_watermark_ms
                    .is_none_or(|frontier| frontier < window.end_ms)
            {
                usage.waiting_for_watermark += 1;
                if let Some(opened) = window.opened_at {
                    usage.oldest_watermark_wait_ms = usage
                        .oldest_watermark_wait_ms
                        .max(now.saturating_sub(opened));
                }
            }
        }
        usage
    }

    pub(super) fn finish_window_input(
        &mut self,
        (stream, shard_id, key): (&str, u16, &str),
        mut data: Data,
        completion: Completion,
        garbage: &mut BTreeSet<String>,
        timers: &mut WindowTimers,
    ) -> bool {
        let shard = self.shards.get_mut(&shard_id).expect("window owner");
        let window = shard.windows.get_mut(key).expect("reserved window");
        match completion {
            Completion::Delivered(Some(update)) => {
                let old_bytes = window.bytes;
                window.pending_records = window
                    .pending_records
                    .saturating_sub(data.receipt.record_count);
                window.pending_bytes = window.pending_bytes.saturating_sub(data.frame.original_len);
                if let Some(previous) = window.aggregate.replace(update.next) {
                    garbage.insert(previous.object);
                }
                let state_bytes = window
                    .aggregate
                    .as_ref()
                    .map_or(0, |state| state.bytes as u64);
                window.bytes = state_bytes.saturating_add(window.pending_bytes);
                self.window_totals.input_bytes = self
                    .window_totals
                    .input_bytes
                    .saturating_sub(old_bytes)
                    .saturating_add(window.bytes);
            }
            Completion::Delivered(None) => {
                window.pending_records = window
                    .pending_records
                    .saturating_sub(data.receipt.record_count);
                window.pending_bytes = window.pending_bytes.saturating_sub(data.frame.original_len);
                data.object = checkpoint_key(&data.receipt.batch_id);
                data.frame.offset = 0;
                window.batches.push(data);
            }
            Completion::Staged { object, offset } => {
                window.pending_records = window
                    .pending_records
                    .saturating_sub(data.receipt.record_count);
                window.pending_bytes = window.pending_bytes.saturating_sub(data.frame.original_len);
                data.object = object;
                data.frame.offset = offset;
                window.batches.push(data);
            }
            Completion::Folded => {
                window.pending_records = window
                    .pending_records
                    .saturating_sub(data.receipt.record_count);
                window.pending_bytes = window.pending_bytes.saturating_sub(data.frame.original_len);
            }
            Completion::Isolated => {
                let old_bytes = window.bytes;
                window.records = window.records.saturating_sub(data.receipt.record_count);
                window.pending_records = window
                    .pending_records
                    .saturating_sub(data.receipt.record_count);
                window.pending_bytes = window.pending_bytes.saturating_sub(data.frame.original_len);
                if window.compute.incremental.is_some() {
                    let state_bytes = window
                        .aggregate
                        .as_ref()
                        .map_or(0, |state| state.bytes as u64);
                    window.bytes = state_bytes.saturating_add(window.pending_bytes);
                } else {
                    window.bytes = window.bytes.saturating_sub(data.frame.original_len);
                }
                self.window_totals.input_bytes = self
                    .window_totals
                    .input_bytes
                    .saturating_sub(old_bytes)
                    .saturating_add(window.bytes);
            }
        }
        window.pending -= 1;
        if window.records == 0 {
            return true;
        }
        if window.pending == 0 {
            // The watermark may have advanced while the final input was being staged.
            window.timer_fired |= window.compute.event_time
                && self
                    .event_watermark_ms
                    .is_some_and(|time| time >= window.end_ms);
            if window.timer_fired {
                shard.ready_windows.insert(key.to_owned());
            } else if window.compute.event_time {
                shard.waiting_events.insert((window.end_ms, key.to_owned()));
            } else {
                timers.insert((window.end_ms, stream.to_owned(), shard_id, key.to_owned()));
            }
        }
        false
    }
}

impl Shard {
    pub(super) fn next_wall_window(&self) -> Option<&Window> {
        self.windows
            .values()
            .find(|window| !window.compute.event_time)
    }
}
