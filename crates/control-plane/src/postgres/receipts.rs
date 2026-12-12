use super::{
    pool::StmtCache,
    transaction::{SQL_STREAM_FIELDS_BY_KEY, rows},
};
use crate::{
    CheckpointReceipt, DEDUP_MS, Part, relay_key,
    state::pg_rows::{MAX_STREAM_DEDUP_ENTRIES as CAP, Rows, invalidate_final_header},
};
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::{Statement, Transaction};

const SQL_COMMIT_FRONTIER: &str = "SELECT c.owner, c.entries, r.field, r.body
     FROM unnest($1::text[], $2::bigint[]) k(owner, incoming)
     JOIN rustflux_receipt_counts c USING (owner)
     LEFT JOIN LATERAL (
         SELECT field, body FROM rustflux_catalog_v1
         WHERE owner=c.owner AND dedup_until IS NOT NULL
         ORDER BY dedup_until, field LIMIT greatest(c.entries - $3 + k.incoming + 1, 0)
     ) r ON true WHERE c.entries + k.incoming >= $3";

const SQL_ADMISSION: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
    (kind=1 AND owner=$1 AND field=ANY($2)) OR (kind=0 AND owner='' AND field='clock')";

const SQL_ADMISSION_FULL: &str =
    "SELECT EXISTS(SELECT FROM rustflux_receipt_counts c WHERE owner=$1 AND entries >= $2
    AND NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE owner=$1 AND dedup_until <= $3::text::numeric
        AND dedup_until < 18446744073709551615 ORDER BY dedup_until,field OFFSET (c.entries-$2) LIMIT 1))";

fn field(key: &str) -> Result<String> {
    Ok(format!("d:{}", serde_json::to_string(key)?))
}

// The source completion and the destination receipt update use the same transaction.
// Access the receipt by primary key, independently of the destination's backlog.
pub(super) async fn release_relay(
    tx: &Transaction<'_>,
    destination: &str,
    key: &str,
    now: u64,
) -> Result<()> {
    let field = field(key)?;
    let Some(row) = tx
        .query_opt(
            "SELECT r.body, h.body FROM rustflux_catalog_v1 r
             JOIN rustflux_catalog_v1 h ON h.kind=1 AND h.owner=r.owner AND h.field='0'
             WHERE r.kind=1 AND r.owner=$1 AND r.field=$2",
            &[&destination, &field],
        )
        .await?
    else {
        return Ok(());
    };
    let mut receipt: CheckpointReceipt = serde_json::from_slice(row.get(0))?;
    receipt.until = now + DEDUP_MS;
    // A destination can already be suspended by the time the source confirms
    // delivery. Its old final cut still contains a non-expiring receipt.
    if let Some(header) = invalidate_final_header(row.get(1))? {
        tx.execute(
            "WITH header AS (
                UPDATE rustflux_catalog_v1 SET body=$2 WHERE kind=1 AND owner=$1 AND field='0'
             )
             INSERT INTO rustflux_catalog_v1(kind,owner,field,body) VALUES (1,$1,'h:checkpoint',convert_to('0','UTF8'))
             ON CONFLICT (kind,owner,field) DO UPDATE SET body=EXCLUDED.body",
            &[&destination, &header],
        ).await?;
    }
    tx.execute(
        "UPDATE rustflux_catalog_v1 SET body=$1 WHERE kind=1 AND owner=$2 AND field=$3",
        &[&serde_json::to_vec(&receipt)?, &destination, &field],
    )
    .await?;
    Ok(())
}

pub(super) struct CommitReceiptsQuery<'a> {
    dedup_stmt: Statement,
    frontier_stmt: Statement,
    key_owners: Vec<&'a str>,
    key_fields: Vec<String>,
    add_owners: Vec<&'a str>,
    add_incoming: Vec<i64>,
}

// Entity locks cover both the count and the selected keys until the delta is durable.
pub(super) async fn prepare_for_commit<'a>(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    parts: &'a [Part],
) -> Result<Option<CommitReceiptsQuery<'a>>> {
    let mut keys = BTreeSet::new();
    let mut additions = BTreeMap::new();
    for part in parts {
        if let Some(key) = &part.idem {
            keys.insert((part.stream.as_str(), field(key)?));
            *additions.entry(part.stream.as_str()).or_insert(0i64) += 1;
        }
        if let Some(relay) = &part.relay {
            keys.insert((part.stream.as_str(), field(&relay_key(&relay.batch_id))?));
        }
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let (key_owners, key_fields): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
    let (add_owners, add_incoming): (Vec<_>, Vec<_>) = additions.into_iter().unzip();
    let dedup_stmt = stmts.prepare(tx, SQL_STREAM_FIELDS_BY_KEY).await?;
    let frontier_stmt = stmts.prepare(tx, SQL_COMMIT_FRONTIER).await?;
    Ok(Some(CommitReceiptsQuery {
        dedup_stmt,
        frontier_stmt,
        key_owners,
        key_fields,
        add_owners,
        add_incoming,
    }))
}

pub(super) async fn query_for_commit(
    tx: &Transaction<'_>,
    query: Option<&CommitReceiptsQuery<'_>>,
) -> Result<(Rows, Vec<(String, usize)>)> {
    let Some(query) = query else {
        return Ok((Rows::new(), vec![]));
    };
    // One extra deadline preserves the quota hint after every potential replacement.
    let (dedup_rows, frontier) = tokio::try_join!(
        async {
            Ok::<_, anyhow::Error>(
                tx.query(&query.dedup_stmt, &[&query.key_owners, &query.key_fields])
                    .await?,
            )
        },
        async {
            Ok::<_, anyhow::Error>(
                tx.query(
                    &query.frontier_stmt,
                    &[&query.add_owners, &query.add_incoming, &(CAP as i64)],
                )
                .await?,
            )
        },
    )?;
    let mut data = rows(dedup_rows);
    let mut counts = BTreeMap::new();
    for row in frontier {
        let owner: String = row.get(0);
        let count: i64 = row.get(1);
        counts.insert(owner.clone(), usize::try_from(count)?);
        if let Some(field) = row.get::<_, Option<String>>(2) {
            data.insert((crate::state::pg_rows::STREAM, owner, field), row.get(3));
        }
    }
    Ok((data, counts.into_iter().collect()))
}

pub(super) async fn prepare_admission(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
) -> Result<Statement> {
    stmts.prepare(tx, SQL_ADMISSION).await
}

pub(super) async fn query_admission(
    tx: &Transaction<'_>,
    stmt: &Statement,
    name: &str,
    key: Option<&str>,
) -> Result<Rows> {
    let mut fields = vec!["0".to_owned(), "time".into()];
    if let Some(key) = key {
        fields.push(field(key)?);
    }
    Ok(rows(tx.query(stmt, &[&name, &fields]).await?))
}

pub(super) async fn full(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    rows: &Rows,
    name: &str,
    key: Option<&str>,
    now: u64,
) -> Result<bool> {
    let Some(key) = key else { return Ok(false) };
    if rows.contains_key(&(1, name.to_owned(), field(key)?)) {
        return Ok(false);
    }
    let stmt = stmts.prepare(tx, SQL_ADMISSION_FULL).await?;
    Ok(tx
        .query_one(&stmt, &[&name, &(CAP as i64), &now.to_string()])
        .await?
        .get(0))
}
