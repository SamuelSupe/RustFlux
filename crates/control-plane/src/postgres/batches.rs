use crate::{
    Lane, Part,
    state::pg_rows::{BATCH_HEAD, Rows, batch_shards},
};
use anyhow::Result;
use tokio_postgres::Transaction;

use super::transaction::rows;

#[derive(Clone, Copy)]
pub(super) enum BatchRead {
    Heads,
    ComputeClaim,
    Completion(Lane, u16),
    Checkpoint,
}

impl BatchRead {
    pub(super) async fn load(self, tx: &Transaction<'_>, data: &mut Rows) -> Result<()> {
        let (owners, shards): (Vec<_>, Vec<_>) = batch_shards(data)?.into_iter().unzip();
        if owners.is_empty() {
            return Ok(());
        }
        // Completion keeps one successor for the lane's cursor and scheduling hints.
        let (raw, compute, shard) = match self {
            Self::Heads => (1, Some(1), None),
            Self::ComputeClaim => (1, Some(BATCH_HEAD - 1), None),
            Self::Completion(Lane::Raw, shard) => (BATCH_HEAD, Some(1), Some(i32::from(shard))),
            Self::Completion(Lane::Compute, shard) => (1, Some(BATCH_HEAD), Some(i32::from(shard))),
            Self::Checkpoint => (1, None, None),
        };
        let head = tx
            .query(
                "WITH shards AS (SELECT * FROM unnest($1::text[],$2::integer[]) s(owner,id))
             SELECT c.kind,c.owner,c.field,c.body FROM shards s CROSS JOIN LATERAL (
                 SELECT kind,owner,field,body FROM rustflux_catalog_v1
                 WHERE kind=1 AND owner=s.owner AND batch_shard=s.id AND batch_raw
                 ORDER BY batch_sequence LIMIT CASE WHEN $5::integer IS NULL OR s.id=$5 THEN $3::bigint ELSE 1 END
             ) c
             UNION ALL
             SELECT c.kind,c.owner,c.field,c.body FROM shards s CROSS JOIN LATERAL (
                 SELECT kind,owner,field,body FROM rustflux_catalog_v1
                 WHERE kind=1 AND owner=s.owner AND batch_shard=s.id AND batch_compute
                 ORDER BY batch_sequence LIMIT CASE WHEN $5::integer IS NULL OR s.id=$5 THEN $4::bigint ELSE 1 END
             ) c",
                &[&owners, &shards, &raw, &compute, &shard],
            )
            .await?;
        data.extend(rows(head));
        Ok(())
    }
}

pub(super) async fn load_raw_lease(
    tx: &Transaction<'_>,
    data: &mut Rows,
    stream: &str,
    shard: u16,
) -> Result<()> {
    data.extend(rows(
        tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1
         WHERE kind=1 AND owner=$1 AND batch_shard=$2 AND batch_raw
         ORDER BY batch_sequence LIMIT $3",
            &[&stream, &i32::from(shard), &(BATCH_HEAD - 1)],
        )
        .await?,
    ));
    Ok(())
}

pub(super) async fn load_relays(
    tx: &Transaction<'_>,
    data: &mut Rows,
    parts: &[Part],
) -> Result<()> {
    let (owners, fields): (Vec<_>, Vec<_>) = parts
        .iter()
        .filter_map(|part| {
            let relay = part.relay.as_ref()?;
            Some((
                &relay.stream,
                format!("b:{}:{}", relay.shard, relay.seq_start),
            ))
        })
        .unzip();
    if !owners.is_empty() {
        data.extend(rows(tx.query(
            "SELECT c.kind,c.owner,c.field,c.body FROM unnest($1::text[],$2::text[]) r(owner,field)
             JOIN rustflux_catalog_v1 c ON c.kind=1 AND c.owner=r.owner AND c.field=r.field",
            &[&owners,&fields],
        ).await?));
    }
    Ok(())
}
