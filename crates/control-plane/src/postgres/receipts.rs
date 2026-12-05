use super::transaction::rows;
use crate::{
    CheckpointReceipt, DEDUP_MS, Part, relay_key,
    state::pg_rows::{MAX_STREAM_DEDUP_ENTRIES as CAP, Rows},
};
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::Transaction;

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
            "SELECT body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=$1 AND field=$2",
            &[&destination, &field],
        )
        .await?
    else {
        return Ok(());
    };
    let mut receipt: CheckpointReceipt = serde_json::from_slice(row.get(0))?;
    receipt.until = now + DEDUP_MS;
    tx.execute(
        "UPDATE rustflux_catalog_v1 SET body=$1 WHERE kind=1 AND owner=$2 AND field=$3",
        &[&serde_json::to_vec(&receipt)?, &destination, &field],
    )
    .await?;
    Ok(())
}

// Entity locks cover both the count and the selected keys until the delta is durable.
pub(super) async fn for_commit(
    tx: &Transaction<'_>,
    data: &mut Rows,
    parts: &[Part],
) -> Result<Vec<(String, usize)>> {
    let mut keys = BTreeSet::new();
    let mut additions = BTreeMap::new();
    for part in parts {
        if let Some(key) = &part.idem {
            keys.insert((&part.stream, field(key)?));
            *additions.entry(&part.stream).or_insert(0i64) += 1;
        }
        if let Some(relay) = &part.relay {
            keys.insert((&part.stream, field(&relay_key(&relay.batch_id))?));
        }
    }
    if keys.is_empty() {
        return Ok(vec![]);
    }
    let (owners, fields): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
    data.extend(rows(
        tx.query(
            "SELECT kind,owner,field,body FROM unnest($1::text[],$2::text[]) k(n,f)
        JOIN rustflux_catalog_v1 ON kind=1 AND owner=k.n AND field=k.f",
            &[&owners, &fields],
        )
        .await?,
    ));
    let (owners, incoming): (Vec<_>, Vec<_>) = additions.into_iter().unzip();
    let mut counts = BTreeMap::new();
    // One extra deadline preserves the quota hint after every potential replacement.
    let frontier = tx
        .query(
            "SELECT c.owner, c.entries, r.field, r.body
         FROM unnest($1::text[], $2::bigint[]) k(owner, incoming)
         JOIN rustflux_receipt_counts c USING (owner)
         LEFT JOIN LATERAL (
             SELECT field, body FROM rustflux_catalog_v1
             WHERE owner=c.owner AND dedup_until IS NOT NULL
             ORDER BY dedup_until, field LIMIT greatest(c.entries - $3 + k.incoming + 1, 0)
         ) r ON true WHERE c.entries + k.incoming >= $3",
            &[&owners, &incoming, &(CAP as i64)],
        )
        .await?;
    for row in frontier {
        let owner: String = row.get(0);
        let count: i64 = row.get(1);
        counts.insert(owner.clone(), usize::try_from(count)?);
        if let Some(field) = row.get::<_, Option<String>>(2) {
            data.insert((crate::state::pg_rows::STREAM, owner, field), row.get(3));
        }
    }
    Ok(counts.into_iter().collect())
}

pub(super) async fn admission(tx: &Transaction<'_>, name: &str, key: Option<&str>) -> Result<Rows> {
    let mut fields = vec!["0".to_owned(), "time".into()];
    if let Some(key) = key {
        fields.push(field(key)?);
    }
    Ok(rows(
        tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
        (kind=1 AND owner=$1 AND field=ANY($2)) OR (kind=0 AND owner='' AND field='clock')",
            &[&name, &fields],
        )
        .await?,
    ))
}

pub(super) async fn full(
    tx: &Transaction<'_>,
    rows: &Rows,
    name: &str,
    key: Option<&str>,
    now: u64,
) -> Result<bool> {
    let Some(key) = key else { return Ok(false) };
    if rows.contains_key(&(1, name.to_owned(), field(key)?)) {
        return Ok(false);
    }
    Ok(tx.query_one(
        "SELECT EXISTS(SELECT FROM rustflux_receipt_counts c WHERE owner=$1 AND entries >= $2
        AND NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE owner=$1 AND dedup_until <= $3::text::numeric
            AND dedup_until < 18446744073709551615 ORDER BY dedup_until,field OFFSET (c.entries-$2) LIMIT 1))",
        &[&name, &(CAP as i64), &now.to_string()],
    ).await?.get(0))
}
