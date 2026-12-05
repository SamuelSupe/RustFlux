use super::{pool::StmtCache, references};
use crate::{
    GC_BATCH_LIMIT,
    state::pg_rows::{self, MAX_COMMIT_RECEIPTS},
};
use anyhow::Result;
use tokio_postgres::Transaction;

const PAGE: i64 = 1024;

const SQL_EXPIRE_DEDUP: &str = "WITH due AS MATERIALIZED (SELECT owner,field FROM rustflux_catalog_v1
    WHERE dedup_until <= $1::text::numeric AND dedup_until < 18446744073709551615
    ORDER BY dedup_until,owner,field LIMIT $2)
    DELETE FROM rustflux_catalog_v1 c USING due WHERE c.kind=1 AND c.owner=due.owner AND c.field=due.field";

const SQL_EXPIRE_OBJECTS: &str = "WITH excess AS (
        SELECT least($2, greatest(coalesce(sum(entries),0)::bigint - $3, 0)) AS n
        FROM rustflux_group_counts
    ), trim AS (
        SELECT owner FROM rustflux_catalog_v1 WHERE group_until < 18446744073709551615
            ORDER BY group_until,owner LIMIT (SELECT n FROM excess)
    ), due AS (
        (SELECT owner,false AS trimmed FROM rustflux_catalog_v1 WHERE upload_until <= $1::text::numeric AND upload_until < 18446744073709551615
            ORDER BY upload_until,owner LIMIT $2) UNION ALL
        (SELECT owner,false FROM rustflux_catalog_v1 WHERE group_until <= $1::text::numeric
            AND group_until < 18446744073709551615 ORDER BY group_until,owner LIMIT $2) UNION ALL SELECT owner,true FROM trim
    )
    SELECT due.owner,(SELECT body FROM rustflux_catalog_v1 c WHERE c.kind=2 AND c.owner=due.owner AND c.field='object'),
        bool_or(trimmed) FROM due GROUP BY due.owner";

const SQL_DELETE_EXPIRED_OBJECTS: &str =
    "DELETE FROM rustflux_catalog_v1 WHERE kind=2 AND owner=ANY($1)";

const SQL_UPDATE_EXPIRED_OBJECTS: &str =
    "UPDATE rustflux_catalog_v1 c SET body=u.body FROM unnest($1::text[],$2::bytea[]) u(owner,body)
    WHERE c.kind=2 AND c.owner=u.owner AND c.field='object'";

const SQL_GC_CURSOR: &str =
    "SELECT body FROM rustflux_catalog_v1 WHERE kind=0 AND owner='' AND field='gc'";

const SQL_GC_SCAN: &str = "WITH ahead AS MATERIALIZED (
        SELECT owner FROM rustflux_catalog_v1 WHERE garbage AND owner>$1 ORDER BY owner LIMIT $2
    ), wrap AS (SELECT owner FROM rustflux_catalog_v1 WHERE garbage AND owner<=$1
        ORDER BY owner LIMIT ($2-(SELECT count(*) FROM ahead))
    ), page AS MATERIALIZED (
        SELECT owner,part,encode(sha256(convert_to(owner,'UTF8')),'hex') AS fingerprint
        FROM (SELECT owner,0 part FROM ahead UNION ALL SELECT owner,1 FROM wrap) keys
    ), pinned AS (
        SELECT DISTINCT p.pin FROM rustflux_catalog_v1 c
        CROSS JOIN LATERAL unnest(c.gc_pins) p(pin)
        JOIN page ON page.fingerprint=p.pin
        WHERE c.gc_pins IS NOT NULL AND c.gc_pins && ARRAY(SELECT fingerprint FROM page)
    )
    SELECT page.owner,pinned.pin IS NULL FROM page
    LEFT JOIN pinned ON pinned.pin=page.fingerprint ORDER BY page.part,page.owner";

const SQL_GC_SAVE_CURSOR: &str =
    "INSERT INTO rustflux_catalog_v1(kind,owner,field,body) VALUES (0,'','clock',$1),(0,'','gc',$2)
    ON CONFLICT(kind,owner,field) DO UPDATE SET body=EXCLUDED.body";

pub(super) async fn page(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    now: u64,
) -> Result<(Vec<String>, bool)> {
    let deadline = now.to_string();
    let expire_stmt = stmts.prepare(tx, SQL_EXPIRE_DEDUP).await?;
    let objects_stmt = stmts.prepare(tx, SQL_EXPIRE_OBJECTS).await?;
    let (expired, objects) = tokio::try_join!(
        async { Ok::<_, anyhow::Error>(tx.execute(&expire_stmt, &[&deadline, &PAGE]).await?) },
        async {
            Ok::<_, anyhow::Error>(
                tx.query(
                    &objects_stmt,
                    &[&deadline, &PAGE, &(MAX_COMMIT_RECEIPTS as i64)],
                )
                .await?,
            )
        },
    )?;
    let mut remove = Vec::<&str>::new();
    let mut owners = Vec::<&str>::new();
    let mut bodies = Vec::new();
    for row in &objects {
        let name = row.get(0);
        if let Some(body) = pg_rows::expire_object(row.get(1), now, row.get(2))? {
            owners.push(name);
            bodies.push(body);
        } else {
            remove.push(name);
        }
    }
    if !remove.is_empty() {
        let stmt = stmts.prepare(tx, SQL_DELETE_EXPIRED_OBJECTS).await?;
        tx.execute(&stmt, &[&remove]).await?;
    }
    if !owners.is_empty() {
        let stmt = stmts.prepare(tx, SQL_UPDATE_EXPIRED_OBJECTS).await?;
        tx.execute(&stmt, &[&owners, &bodies]).await?;
    }
    let repairing = references::refresh(tx, None).await?;
    let cursor_stmt = stmts.prepare(tx, SQL_GC_CURSOR).await?;
    let cursor = tx
        .query_opt(&cursor_stmt, &[])
        .await?
        .map(|r| serde_json::from_slice::<Option<String>>(r.get(0)))
        .transpose()?
        .flatten();
    let mut keys = Vec::new();
    let mut last = None;
    if !repairing {
        let limit = GC_BATCH_LIMIT as i64;
        // Advance over pinned entries as well, so a pinned prefix cannot starve later objects.
        // Check a page together so the GIN scan visits its pending list only once.
        let start = cursor.as_deref().unwrap_or("");
        let scan_stmt = stmts.prepare(tx, SQL_GC_SCAN).await?;
        let rows = tx.query(&scan_stmt, &[&start, &limit]).await?;
        for r in rows {
            let name: String = r.get(0);
            if r.get::<_, bool>(1) {
                keys.push(name.clone());
            }
            last = Some(name);
        }
    }
    if expired > 0 || !objects.is_empty() || last != cursor || !keys.is_empty() {
        let save_stmt = stmts.prepare(tx, SQL_GC_SAVE_CURSOR).await?;
        tx.execute(
            &save_stmt,
            &[&serde_json::to_vec(&now)?, &serde_json::to_vec(&last)?],
        )
        .await?;
    }
    Ok((
        keys,
        repairing || expired >= PAGE as u64 || objects.len() >= PAGE as usize,
    ))
}
