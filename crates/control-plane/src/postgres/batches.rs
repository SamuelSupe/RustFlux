use crate::{
    Lane, Part,
    state::pg_rows::{BATCH_HEAD, Rows, batch_shards},
};
use anyhow::Result;
use tokio_postgres::{Statement, Transaction};

use super::{
    pool::StmtCache,
    transaction::{SQL_STREAM_FIELDS_BY_KEY, rows},
};

const SQL_LOAD_BATCH_HEADS: &str =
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
     ) c";

const SQL_LOAD_RAW_LEASE: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1
     WHERE kind=1 AND owner=$1 AND batch_shard=$2 AND batch_raw
     ORDER BY batch_sequence LIMIT $3";

const SQL_LOAD_COMPUTE_LEASE: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1
     WHERE kind=1 AND owner=$1 AND batch_shard=$2 AND batch_compute
     ORDER BY batch_sequence LIMIT $3";

#[derive(Clone, Copy)]
pub(super) enum BatchRead {
    Heads,
    Claim(Lane),
    DueTimers,
    Completion(Lane, u16),
    Checkpoint,
}

impl BatchRead {
    pub(super) async fn load(
        self,
        tx: &Transaction<'_>,
        stmts: &mut StmtCache,
        data: &mut Rows,
    ) -> Result<usize> {
        let (owners, shards): (Vec<_>, Vec<_>) = batch_shards(data)?.into_iter().unzip();
        if owners.is_empty() {
            return Ok(0);
        }
        // Completion keeps one successor for the lane's cursor and scheduling hints.
        let (raw, compute, shard) = match self {
            Self::Claim(_) if owners.len() > 1 => (1, Some(1), None),
            Self::Heads => (1, Some(1), None),
            Self::Claim(Lane::Raw) => (BATCH_HEAD - 1, Some(1), None),
            Self::Claim(Lane::Compute) | Self::DueTimers => (1, Some(BATCH_HEAD - 1), None),
            Self::Completion(Lane::Raw, shard) => (BATCH_HEAD, Some(1), Some(i32::from(shard))),
            Self::Completion(Lane::Compute, shard) => (1, Some(BATCH_HEAD), Some(i32::from(shard))),
            Self::Checkpoint => (1, None, None),
        };
        let stmt = stmts.prepare(tx, SQL_LOAD_BATCH_HEADS).await?;
        let head = tx
            .query(&stmt, &[&owners, &shards, &raw, &compute, &shard])
            .await?;
        data.extend(rows(head));
        Ok(shards.len())
    }
}

pub(super) async fn load_lease(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    data: &mut Rows,
    lane: Lane,
    stream: &str,
    shard: u16,
) -> Result<()> {
    let sql = match lane {
        Lane::Raw => SQL_LOAD_RAW_LEASE,
        Lane::Compute => SQL_LOAD_COMPUTE_LEASE,
    };
    let stmt = stmts.prepare(tx, sql).await?;
    data.extend(rows(
        tx.query(&stmt, &[&stream, &i32::from(shard), &(BATCH_HEAD - 1)])
            .await?,
    ));
    Ok(())
}

pub(super) struct RelayQuery<'a> {
    stmt: Statement,
    owners: Vec<&'a str>,
    fields: Vec<String>,
}

pub(super) async fn prepare_relays<'a>(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    parts: &'a [Part],
) -> Result<Option<RelayQuery<'a>>> {
    let (owners, fields): (Vec<_>, Vec<_>) = parts
        .iter()
        .filter_map(|part| {
            let relay = part.relay.as_ref()?;
            Some((
                relay.stream.as_str(),
                format!("b:{}:{}", relay.shard, relay.seq_start),
            ))
        })
        .unzip();
    if owners.is_empty() {
        return Ok(None);
    }
    let stmt = stmts.prepare(tx, SQL_STREAM_FIELDS_BY_KEY).await?;
    Ok(Some(RelayQuery {
        stmt,
        owners,
        fields,
    }))
}

pub(super) async fn query_relays(
    tx: &Transaction<'_>,
    query: Option<&RelayQuery<'_>>,
) -> Result<Rows> {
    let Some(query) = query else {
        return Ok(Rows::new());
    };
    Ok(rows(
        tx.query(&query.stmt, &[&query.owners, &query.fields])
            .await?,
    ))
}
