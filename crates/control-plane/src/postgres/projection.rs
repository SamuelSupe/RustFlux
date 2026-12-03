// Exclusive worker transactions can use a partial catalog while retaining the global
// scheduling order. Only rows actually loaded can be deleted by the delta writer.
use super::{Command, Lane, Reply, transaction};
use crate::state::{
    Catalog,
    pg_rows::{OBJECT, Rows},
};
use anyhow::{Result, ensure};
use tokio_postgres::Transaction;

pub(super) enum Projection<'a> {
    Claim(Lane),
    Reconcile,
    Barrier,
    Manifest(&'a str),
    Completion(&'a crate::WorkId),
    Deleted(&'a [String]),
    Warm,
}

impl<'a> Projection<'a> {
    pub(super) fn for_command(command: &'a Command) -> Option<Self> {
        Some(match command {
            Command::Claim { lane, .. } => Self::Claim(*lane),
            Command::Reconcile { .. } => Self::Reconcile,
            Command::CheckpointBarrier { .. } => Self::Barrier,
            Command::Complete { work, .. } | Command::CompletePrefix { work, .. } => {
                Self::Completion(work)
            }
            Command::PublishManifest { stream, .. } | Command::RejectManifest { stream, .. } => {
                Self::Manifest(stream)
            }
            Command::Warm { .. } => Self::Warm,
            Command::Deleted { objects } => Self::Deleted(objects),
            _ => return None,
        })
    }

    pub(super) fn idle_check(&self) -> Option<(&'static str, Reply)> {
        Some(match self {
            Self::Claim(lane) => (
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

    pub(super) async fn load(&self, tx: &Transaction<'_>, now: u64) -> Result<(Rows, Catalog)> {
        let owners = if let Some((field, _)) = self.idle_check() {
            tx.query("SELECT owner FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field=$1", &[&field])
                .await?.into_iter().map(|r| r.get(0)).collect::<Vec<String>>()
        } else if let Self::Completion(work) = self {
            vec![work.stream.clone()]
        } else if let Self::Manifest(name) = self {
            vec![(*name).to_owned()]
        } else {
            vec![]
        };
        let mut old = transaction::rows(
            tx.query(
                "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
             (kind=0 AND owner='' AND field IN ('clock','warm','gc')) OR
             (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field<>'h:quota')",
                &[&owners],
            )
            .await?,
        );
        let mut catalog = Catalog::pg_unpack(&old)?;
        if matches!(self, Self::Barrier) {
            let final_cuts = catalog.pg_final_cuts(now.max(catalog.pg_clock()));
            if !final_cuts.is_empty() {
                old.extend(transaction::rows(tx.query(
                    "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=ANY($1)
                     AND (field LIKE 'd:%' OR field='h:quota')", &[&final_cuts]).await?));
                catalog = Catalog::pg_unpack(&old)?;
            }
        }
        if let Self::Deleted(objects) = self {
            include_objects(tx, objects, &mut old, &mut catalog).await?;
        } else if let Self::Completion(work) = self {
            let (objects, destinations) = catalog.pg_completion_dependencies(work);
            if !destinations.is_empty() {
                let destinations = Vec::from_iter(destinations);
                old.extend(transaction::rows(tx.query(
                    "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=ANY($1)",
                    &[&destinations],
                ).await?));
                catalog = Catalog::pg_unpack(&old)?;
            }
            let objects = Vec::from_iter(objects);
            let loaded = include_objects(tx, &objects, &mut old, &mut catalog).await?;
            ensure!(
                loaded == objects.len(),
                "missing WAL reference for leased batch"
            );
        }
        Ok((old, catalog))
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
