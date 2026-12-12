// Only rows actually loaded into the partial catalog can be deleted by the delta writer.
use super::{
    Command, ComputeRecovery, Lane, Reply,
    batches::{self, BatchRead},
    pool::StmtCache,
    query_database_time, transaction,
};
use crate::state::{
    Catalog,
    pg_rows::{OBJECT, Rows},
};
use anyhow::{Result, ensure};
use std::collections::BTreeSet;
use tokio_postgres::{Statement, Transaction};

const SQL_OWNERS: &str = "SELECT owner FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field=$1 ORDER BY owner";

const SQL_CHECKPOINT_READY: &str = "SELECT EXISTS(SELECT FROM rustflux_catalog_v1
     WHERE kind=1 AND field LIKE 'h:%' AND field='h:checkpoint'
     AND CASE WHEN body=convert_to('true','UTF8') THEN true
              ELSE convert_from(body,'UTF8')::numeric <= $1::text::numeric END)";

const SQL_CONFIGURE_LOAD: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1
     WHERE (kind=0 AND ((owner='' AND field IN ('clock','warm','gc'))
        OR (owner=$1 AND field='restore')))
     OR (kind=1 AND field NOT LIKE 'd:%'
        AND (field IN ('0','plans') OR field LIKE 'b:%'
        OR (owner=$1 AND field<>'h:quota')))";

const SQL_LOAD_BOUNDED: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
     (kind=0 AND owner='' AND field IN ('clock','warm','gc')) OR
     (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%' AND field<>'h:quota')";

const SQL_LOAD_FULL: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
     (kind=0 AND owner='' AND field IN ('clock','warm','gc')) OR
     (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field<>'h:quota')";

const SQL_INCLUDE_OBJECTS: &str =
    "SELECT owner,field,body FROM rustflux_catalog_v1 WHERE kind=2 AND owner=ANY($1)";

pub(super) struct Projected {
    pub old: Rows,
    pub catalog: Catalog,
    pub relay: Option<(String, String)>,
}

pub(super) enum Projection<'a> {
    Claim(Lane, &'a str),
    Reconcile,
    Barrier,
    Configure(&'a str),
    Manifest(&'a str),
    Stream(&'a str),
    Completion(&'a crate::WorkId, bool),
    Deleted(&'a [String]),
    Warm,
}

impl<'a> Projection<'a> {
    pub(super) fn for_command(command: &'a Command) -> Option<Self> {
        Some(match command {
            Command::Claim { lane, token, .. } => Self::Claim(*lane, token),
            Command::Reconcile { .. } => Self::Reconcile,
            Command::CheckpointBarrier { .. } => Self::Barrier,
            Command::Complete { work, success, .. } => Self::Completion(work, *success),
            Command::CompletePrefix { work, .. } => Self::Completion(work, false),
            Command::Configure { stream, .. } => Self::Configure(stream),
            Command::PublishManifest { stream, .. } | Command::RejectManifest { stream, .. } => {
                Self::Manifest(stream)
            }
            Command::Rescale { stream, .. }
            | Command::RerouteDelivery { stream, .. }
            | Command::RecoverCompute {
                stream,
                recovery: ComputeRecovery::Retry { .. },
                ..
            } => Self::Stream(stream),
            Command::Warm { .. } => Self::Warm,
            Command::Deleted { objects } => Self::Deleted(objects),
            _ => return None,
        })
    }

    pub(super) fn batch_read(&self) -> Option<BatchRead> {
        match self {
            Self::Claim(lane, _) => Some(BatchRead::Claim(*lane)),
            Self::Completion(work, _) => Some(BatchRead::Completion(work.lane, work.shard)),
            Self::Barrier => Some(BatchRead::Checkpoint),
            Self::Reconcile | Self::Manifest(_) => Some(BatchRead::Heads),
            _ => None,
        }
    }

    pub(super) fn idle_check(&self) -> Option<(&'static str, Reply)> {
        Some(match self {
            Self::Claim(lane, _) => (
                match lane {
                    Lane::Raw => "h:raw",
                    Lane::Compute => "h:compute",
                },
                Reply::Work(Box::new(None)),
            ),
            Self::Reconcile => ("h:timer", Reply::Unit(Ok(()))),
            Self::Barrier => ("h:checkpoint", Reply::Unit(Ok(()))),
            _ => return None,
        })
    }

    pub(super) async fn owners(
        tx: &Transaction<'_>,
        stmts: &mut StmtCache,
        hint: &str,
    ) -> Result<Vec<String>> {
        let stmt = stmts.prepare(tx, SQL_OWNERS).await?;
        Ok(tx
            .query(&stmt, &[&hint])
            .await?
            .into_iter()
            .map(|r| r.get(0))
            .collect())
    }

    pub(super) async fn checkpoint_ready(
        tx: &Transaction<'_>,
        stmts: &mut StmtCache,
        now: u64,
    ) -> Result<bool> {
        // Older writers used true as the hint. Their stream headers still decide readiness.
        let stmt = stmts.prepare(tx, SQL_CHECKPOINT_READY).await?;
        Ok(tx.query_one(&stmt, &[&now.to_string()]).await?.get(0))
    }

    pub(super) async fn load(
        &self,
        tx: &Transaction<'_>,
        stmts: &mut StmtCache,
        time_stmt: &Statement,
        locked_owners: Option<Vec<String>>,
        scoped: bool,
    ) -> Result<Option<(u64, Projected)>> {
        if let Self::Configure(stream) = self {
            // Validate both configured and frozen routes, including batches accepted under old plans.
            let load_stmt = stmts.prepare(tx, SQL_CONFIGURE_LOAD).await?;
            let (now, raw_rows) = tokio::try_join!(query_database_time(tx, time_stmt), async {
                Ok::<_, anyhow::Error>(tx.query(&load_stmt, &[stream]).await?)
            },)?;
            let old = transaction::rows(raw_rows);
            let catalog = Catalog::pg_unpack(&old)?;
            return Ok(Some((
                now,
                Projected {
                    old,
                    catalog,
                    relay: None,
                },
            )));
        }
        let batch_read = self.batch_read();
        let sql = if batch_read.is_some() {
            SQL_LOAD_BOUNDED
        } else {
            SQL_LOAD_FULL
        };
        let (now, mut old) = if let Some(owners) = locked_owners {
            let load_stmt = stmts.prepare(tx, sql).await?;
            let (now, raw_rows) = tokio::try_join!(query_database_time(tx, time_stmt), async {
                Ok::<_, anyhow::Error>(tx.query(&load_stmt, &[&owners]).await?)
            },)?;
            (now, transaction::rows(raw_rows))
        } else if let Some((field, _)) = self.idle_check() {
            let owners_stmt = stmts.prepare(tx, SQL_OWNERS).await?;
            let (now, owner_rows) = tokio::try_join!(query_database_time(tx, time_stmt), async {
                Ok::<_, anyhow::Error>(tx.query(&owners_stmt, &[&field]).await?)
            },)?;
            let owners: Vec<String> = owner_rows.into_iter().map(|r| r.get(0)).collect();
            let load_stmt = stmts.prepare(tx, sql).await?;
            let old = transaction::rows(tx.query(&load_stmt, &[&owners]).await?);
            (now, old)
        } else {
            let owners = match self {
                Self::Completion(work, _) => vec![work.stream.clone()],
                Self::Manifest(name) | Self::Stream(name) => vec![(*name).to_owned()],
                _ => vec![],
            };
            let load_stmt = stmts.prepare(tx, sql).await?;
            let (now, raw_rows) = tokio::try_join!(query_database_time(tx, time_stmt), async {
                Ok::<_, anyhow::Error>(tx.query(&load_stmt, &[&owners]).await?)
            },)?;
            (now, transaction::rows(raw_rows))
        };
        let mut shard_count = 0;
        let mut catalog = if matches!(self, Self::Barrier) {
            let mut headers = Catalog::pg_unpack(&old)?;
            let due = headers.pg_due_checkpoints(now.max(headers.pg_clock()));
            headers.pg_retain_streams(&mut old, &due);
            if due.is_empty() {
                headers
            } else {
                BatchRead::Checkpoint.load(tx, stmts, &mut old).await?;
                Catalog::pg_unpack(&old)?
            }
        } else {
            if let Some(read) = batch_read {
                shard_count = read.load(tx, stmts, &mut old).await?;
            }
            Catalog::pg_unpack(&old)?
        };
        if let Self::Claim(lane, token) = self
            && shard_count > 1
        {
            let observed_clock = catalog.pg_clock();
            let at = now.max(observed_clock);
            if !catalog.pg_claim_timer_streams(*lane, at).is_empty() {
                // Firing timers can wake multiple streams and change the winner.
                // The state machine must see them all at the actual grant epoch.
                BatchRead::DueTimers.load(tx, stmts, &mut old).await?;
                catalog = Catalog::pg_unpack(&old)?;
            } else if let Some((name, shard)) = catalog.pg_claim_shard(*lane, token, at) {
                let chosen = name.to_owned();
                catalog.pg_retain_streams(&mut old, &BTreeSet::from([chosen.clone()]));
                batches::load_lease(tx, stmts, &mut old, *lane, &chosen, shard).await?;
                catalog = Catalog::pg_unpack(&old)?;
                catalog.pg_advance_clock(observed_clock);
            }
        }
        if matches!(self, Self::Barrier) {
            let final_cuts = catalog.pg_final_cuts(now.max(catalog.pg_clock()));
            if !final_cuts.is_empty() {
                old.extend(transaction::rows(tx.query(
                    "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=ANY($1)
                     AND (field LIKE 'd:%' OR field='h:quota')", &[&final_cuts]).await?));
                catalog = Catalog::pg_unpack(&old)?;
            }
        }
        let mut relay = None;
        if let Self::Deleted(objects) = self {
            include_objects(tx, stmts, objects, &mut old, &mut catalog).await?;
        } else if let Self::Completion(work, release_relay) = self {
            let (objects, target) = catalog.pg_completion_dependencies(
                work,
                now.max(catalog.pg_clock()),
                *release_relay,
            );
            relay = target;
            let objects = Vec::from_iter(objects);
            if scoped
                && (relay.is_some() || !transaction::try_lock_objects(tx, stmts, &objects).await?)
            {
                return Ok(None);
            }
            let loaded = include_objects(tx, stmts, &objects, &mut old, &mut catalog).await?;
            ensure!(
                loaded == objects.len(),
                "missing WAL reference for leased batch"
            );
        }
        Ok(Some((
            now,
            Projected {
                old,
                catalog,
                relay,
            },
        )))
    }
}

// The WAL reference count and the group-commit receipt share one row. When an
// operation adds a garbage marker, keep every previously committed field in it.
pub(super) async fn include_objects(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    names: &[String],
    old: &mut Rows,
    catalog: &mut Catalog,
) -> Result<usize> {
    if names.is_empty() {
        return Ok(0);
    }
    let stmt = stmts.prepare(tx, SQL_INCLUDE_OBJECTS).await?;
    let rows = tx.query(&stmt, &[&names]).await?;
    let mut count = 0;
    for row in rows {
        let name: String = row.get(0);
        let field: String = row.get(1);
        let body: Vec<u8> = row.get(2);
        if field == "object" {
            catalog.pg_include_object(&name, &body)?;
            count += 1;
        } else if field == "time" {
            catalog.pg_observe_clock(&body)?;
        } else {
            anyhow::bail!("unknown PostgreSQL object field {field}");
        }
        old.insert((OBJECT, name, field), body);
    }
    Ok(count)
}
