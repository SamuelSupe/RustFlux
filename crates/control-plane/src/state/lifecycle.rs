use super::{JobPhase, JobSchedule, JobWake, Lane, Stream, WakeSource};

impl JobPhase {
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle { .. } => "idle",
            Self::Draining { .. } => "draining",
            Self::Suspended { .. } => "suspended",
            Self::Waking => "waking",
        }
    }
}

impl Stream {
    pub(super) fn epoch(&self, log_index: u64) -> u64 {
        self.epoch_floor + log_index
    }
    pub(super) fn configure_job(&mut self, enabled: bool) {
        if enabled {
            self.job.get_or_insert_with(JobSchedule::default);
        } else {
            self.job = None;
        }
    }

    fn idle_eligible(&self, now: u64) -> bool {
        self.rescaling_from.is_none()
            && self.shards.values().all(|shard| {
                shard.batches.is_empty()
                    && shard.omitted_batches == 0
                    && !shard.raw.leased(now)
                    && !shard.compute.leased(now)
                    && shard.ready_windows.is_empty()
            })
    }

    pub(super) fn job_transition(&self, now: u64) -> Option<JobPhase> {
        let period = self.config.pipeline.idle_suspend_ms?;
        let job = self.job.as_ref()?;
        match job.phase {
            JobPhase::Active | JobPhase::Waking if self.idle_eligible(now) => {
                Some(JobPhase::Idle { since: now })
            }
            JobPhase::Idle { since }
                if now.saturating_sub(since) >= period && self.idle_eligible(now) =>
            {
                Some(JobPhase::Draining {
                    checkpoint_epoch: None,
                })
            }
            _ => None,
        }
    }

    pub(super) fn wake_job(&mut self, source: WakeSource, now: u64, epoch: u64) {
        let epoch = self.epoch(epoch);
        if let Some(job) = &mut self.job
            && matches!(
                job.phase,
                JobPhase::Idle { .. } | JobPhase::Draining { .. } | JobPhase::Suspended { .. }
            )
        {
            // An older, already captured manifest may still publish after this wake.
            job.phase = JobPhase::Waking;
            job.last_wake = Some(JobWake {
                source,
                epoch,
                at: now,
            });
        }
    }

    pub(super) fn job_accepts_claims(&self) -> bool {
        self.job.as_ref().is_none_or(|job| {
            !matches!(
                job.phase,
                JobPhase::Draining { .. } | JobPhase::Suspended { .. }
            )
        })
    }

    pub(super) fn keep_idle_slot(&self, lane: Lane, now: u64) -> usize {
        let idle = self.job.as_ref().is_some_and(|job| match job.phase {
            JobPhase::Idle { .. } | JobPhase::Draining { .. } => true,
            JobPhase::Active => self.idle_eligible(now),
            JobPhase::Waking | JobPhase::Suspended { .. } => false,
        });
        let enabled = match lane {
            Lane::Raw => self.config.pipeline.raw.is_some(),
            Lane::Compute => self.config.pipeline.compute.is_some(),
        };
        usize::from(idle && enabled)
    }

    pub(super) fn needs_final_checkpoint(&self) -> bool {
        self.job.as_ref().is_some_and(|job| {
            matches!(
                job.phase,
                JobPhase::Draining {
                    checkpoint_epoch: None
                }
            )
        })
    }

    // A metadata-only change does not wake a worker, but an older cut can no
    // longer certify suspension. Let its upload finish before taking a new cut.
    pub(super) fn invalidate_final_checkpoint(&mut self) -> bool {
        if let Some(job) = &mut self.job
            && matches!(
                job.phase,
                JobPhase::Suspended { .. }
                    | JobPhase::Draining {
                        checkpoint_epoch: Some(_)
                    }
            )
        {
            job.phase = JobPhase::Draining {
                checkpoint_epoch: None,
            };
            return true;
        }
        false
    }

    pub(super) fn capture_final_checkpoint(&mut self, epoch: u64) {
        if let Some(job) = &mut self.job
            && let JobPhase::Draining { checkpoint_epoch } = &mut job.phase
        {
            *checkpoint_epoch = Some(epoch);
        }
    }

    pub(super) fn finish_final_checkpoint(&mut self, epoch: u64, published: bool) {
        if let Some(job) = &mut self.job
            && matches!(job.phase, JobPhase::Draining { checkpoint_epoch: Some(pending) } if pending == epoch)
        {
            job.phase = if published {
                JobPhase::Suspended {
                    checkpoint_epoch: epoch,
                }
            } else {
                JobPhase::Draining {
                    checkpoint_epoch: None,
                }
            };
        }
    }
}
