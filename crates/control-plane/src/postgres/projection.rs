// Only rows actually loaded into the partial catalog can be deleted by the delta writer.
use super::{
    Command, ComputeRecovery, Lane, Reply,
    batches::{self, BatchRead},
    transaction,
};
use crate::state::{
    Catalog,
    pg_rows::{OBJECT, Rows},
};
use anyhow::{Result, ensure};
use tokio_postgres::Transaction;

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
            Self::Claim(Lane::Raw, _) => Some(BatchRead::Heads),
            Self::Claim(Lane::Compute, _) => Some(BatchRead::ComputeClaim),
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

    pub(super) async fn owners(tx: &Transaction<'_>, hint: &str) -> Result<Vec<String>> {
        Ok(tx.query(
            "SELECT owner FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field=$1 ORDER BY owner",
            &[&hint],
        ).await?.into_iter().map(|r| r.get(0)).collect())
    }

    pub(super) async fn checkpoint_ready(tx: &Transaction<'_>, now: u64) -> Result<bool> {
        // Older writers used true as the hint. Their stream headers still decide readiness.
        Ok(tx
            .query_one(
                "SELECT EXISTS(SELECT FROM rustflux_catalog_v1
             WHERE kind=1 AND field LIKE 'h:%' AND field='h:checkpoint'
             AND CASE WHEN body=convert_to('true','UTF8') THEN true
                      ELSE convert_from(body,'UTF8')::numeric <= $1::text::numeric END)",
                &[&now.to_string()],
            )
            .await?
            .get(0))
    }

    pub(super) async fn load(
        &self,
        tx: &Transaction<'_>,
        now: u64,
        locked_owners: Option<Vec<String>>,
        scoped: bool,
    ) -> Result<Option<Projected>> {
        if let Self::Configure(stream) = self {
            // Validate both configured and frozen routes, including batches accepted under old plans.
            let old = transaction::rows(
                tx.query(
                    "SELECT kind,owner,field,body FROM rustflux_catalog_v1
                 WHERE (kind=0 AND ((owner='' AND field IN ('clock','warm','gc'))
                    OR (owner=$1 AND field='restore')))
                 OR (kind=1 AND field NOT LIKE 'd:%'
                    AND (field IN ('0','plans') OR field LIKE 'b:%'
                    OR (owner=$1 AND field<>'h:quota')))",
                    &[stream],
                )
                .await?,
            );
            let catalog = Catalog::pg_unpack(&old)?;
            return Ok(Some(Projected {
                old,
                catalog,
                relay: None,
            }));
        }
        let owners = if let Some(owners) = locked_owners {
            owners
        } else if let Some((field, _)) = self.idle_check() {
            Self::owners(tx, field).await?
        } else if let Self::Completion(work, _) = self {
            vec![work.stream.clone()]
        } else if let Self::Manifest(name) | Self::Stream(name) = self {
            vec![(*name).to_owned()]
        } else {
            vec![]
        };
        let batch_read = self.batch_read();
        let query = if batch_read.is_some() {
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
             (kind=0 AND owner='' AND field IN ('clock','warm','gc')) OR
             (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%' AND field<>'h:quota')"
        } else {
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
             (kind=0 AND owner='' AND field IN ('clock','warm','gc')) OR
             (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field<>'h:quota')"
        };
        let mut old = transaction::rows(tx.query(query, &[&owners]).await?);
        let mut catalog = if matches!(self, Self::Barrier) {
            let mut headers = Catalog::pg_unpack(&old)?;
            let due = headers.pg_due_checkpoints(now.max(headers.pg_clock()));
            headers.pg_retain_streams(&mut old, &due);
            if due.is_empty() {
                headers
            } else {
                BatchRead::Checkpoint.load(tx, &mut old).await?;
                Catalog::pg_unpack(&old)?
            }
        } else {
            if let Some(read) = batch_read {
                read.load(tx, &mut old).await?;
            }
            Catalog::pg_unpack(&old)?
        };
        if let Self::Claim(Lane::Raw, token) = self
            && let Some((name, shard)) =
                catalog.pg_raw_claim_shard(token, now.max(catalog.pg_clock()))
        {
            batches::load_raw_lease(tx, &mut old, name, shard).await?;
            catalog = Catalog::pg_unpack(&old)?;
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
            include_objects(tx, objects, &mut old, &mut catalog).await?;
        } else if let Self::Completion(work, release_relay) = self {
            let (objects, target) = catalog.pg_completion_dependencies(
                work,
                now.max(catalog.pg_clock()),
                *release_relay,
            );
            relay = target;
            let objects = Vec::from_iter(objects);
            if scoped && (relay.is_some() || !transaction::try_lock_objects(tx, &objects).await?) {
                return Ok(None);
            }
            let loaded = include_objects(tx, &objects, &mut old, &mut catalog).await?;
            ensure!(
                loaded == objects.len(),
                "missing WAL reference for leased batch"
            );
        }
        Ok(Some(Projected {
            old,
            catalog,
            relay,
        }))
    }
}

// The WAL reference count and the group-commit receipt share one row. When an
// operation adds a garbage marker, keep every previously committed field in it.
pub(super) async fn include_objects(
    tx: &Transaction<'_>,
    names: &[String],
    old: &mut Rows,
    catalog: &mut Catalog,
) -> Result<usize> {
    if names.is_empty() {
        return Ok(0);
    }
    let rows = tx
        .query(
            "SELECT owner,field,body FROM rustflux_catalog_v1 WHERE kind=2 AND owner=ANY($1)",
            &[&names],
        )
        .await?;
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
