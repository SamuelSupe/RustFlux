use crate::{
    Command, Outcome, Problem, WorkId,
    state::{
        Catalog,
        pg_rows::{GLOBAL, PackedRows, Rows, STREAM, renew_header},
    },
    warm_pool::WarmPool,
};
use anyhow::Result;
use std::collections::BTreeSet;
use tokio_postgres::{Row, Statement, Transaction};

use super::pool::StmtCache;

const SQL_TRY_LOCK_OBJECTS: &str = "SELECT bool_and(pg_try_advisory_xact_lock(764399, id))
     FROM (SELECT DISTINCT hashtext(k) AS id FROM unnest($1::text[]) k ORDER BY id) keys";

// Lock per-entity keys in sorted hash order first, then take the shared global gate in one round-trip.
const SQL_LOCK_SCOPED: &str = "WITH entity_locks AS MATERIALIZED (
        SELECT pg_advisory_xact_lock(764399, id)
        FROM (SELECT DISTINCT hashtext(k) AS id FROM unnest($1::text[] || $2::text[]) k ORDER BY id) keys
     )
     SELECT pg_advisory_xact_lock_shared(76439912021001)
     FROM (SELECT count(*) FROM entity_locks) _";

const SQL_LOCK_EXCLUSIVE: &str = "SELECT pg_advisory_xact_lock(76439912021001)";

const SQL_READ_STREAM: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
     (kind=1 AND owner=$1 AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%')
     OR (kind=0 AND owner='' AND field='clock')";

const SQL_READ_ISOLATION: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1
     WHERE kind=1 AND owner=$1 AND (field='0' OR field=$2)";

const SQL_READ_ISOLATIONS: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1
     WHERE kind=1 AND owner=$1 AND field NOT LIKE 'd:%' AND (field='0' OR field LIKE 'i:%')";

const SQL_READ_MANIFEST: &str =
    "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=$1 AND field='0'";

const SQL_READ_METRICS: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
     kind=0 OR (kind=1 AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%')";

const SQL_READ_LEGACY_BATCHES: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
     kind=1 AND owner=ANY($1) AND field LIKE 'b:%'";

// The primary key guarantees at most one match. Keep the lookup correlated
// even before ANALYZE, when a hash join can scan every stream row per commit.
pub(super) const SQL_STREAM_FIELDS_BY_KEY: &str =
    "SELECT c.kind,c.owner,c.field,c.body FROM unnest($1::text[],$2::text[]) k(n,f)
     CROSS JOIN LATERAL (
         SELECT kind,owner,field,body FROM rustflux_catalog_v1
         WHERE kind=1 AND owner=k.n AND field=k.f LIMIT 1
     ) c";

const SQL_WRITE_ALL: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind < 3";

const SQL_WRITE_SCOPED_BOUNDED: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
    (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field NOT LIKE 'b:%' AND field<>'h:quota')
    OR (kind=2 AND owner=ANY($2)) OR (kind=0 AND owner='' AND field='clock')";

const SQL_WRITE_SCOPED_FULL: &str = "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
    (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field<>'h:quota')
    OR (kind=2 AND owner=ANY($2)) OR (kind=0 AND owner='' AND field='clock')";

const SQL_RENEW_SELECT: &str =
    "SELECT body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=$1 AND field='0'";

// Even a rejected renewal advances the stream clock floor. A primary with a
// lagging wall clock must not revive a lease already observed to be expired.
const SQL_RENEW_UPDATE: &str = "WITH header AS (
        UPDATE rustflux_catalog_v1 SET body=$2 WHERE kind=1 AND owner=$1 AND field='0' AND $2::bytea IS NOT NULL
    )
    INSERT INTO rustflux_catalog_v1(kind,owner,field,body) VALUES (1,$1,'time',$3)
    ON CONFLICT (kind,owner,field) DO UPDATE SET body=EXCLUDED.body";

const SQL_DELETE_CHUNK: &str =
    "DELETE FROM rustflux_catalog_v1 r USING unnest($1::int2[],$2::text[],$3::text[]) d(k,n,f)
    WHERE (r.kind,r.owner,r.field)=(d.k,d.n,d.f)";

const SQL_UPSERT_CHUNK: &str =
    "INSERT INTO rustflux_catalog_v1(kind,owner,field,body,refs_dirty,gc_pins,live_refs)
    SELECT d.k, d.n, d.f, d.b, d.rd,
           CASE WHEN d.p IS NULL THEN NULL ELSE ARRAY(SELECT json_array_elements_text(d.p::json)) END,
           CASE WHEN d.l IS NULL THEN NULL ELSE ARRAY(SELECT json_array_elements_text(d.l::json)) END
    FROM unnest($1::int2[],$2::text[],$3::text[],$4::bytea[],$5::bool[],$6::text[],$7::text[])
         d(k,n,f,b,rd,p,l)
    ON CONFLICT (kind,owner,field) DO UPDATE SET
        body=EXCLUDED.body,
        refs_dirty=EXCLUDED.refs_dirty,
        gc_pins=EXCLUDED.gc_pins,
        live_refs=EXCLUDED.live_refs";

pub(super) struct Scope {
    streams: Vec<String>,
    objects: Vec<String>,
}

impl Scope {
    pub(super) fn stream(name: &str) -> Self {
        Self::streams(vec![name.to_owned()])
    }

    pub(super) fn streams(streams: Vec<String>) -> Self {
        Self {
            streams,
            objects: Vec::new(),
        }
    }

    pub(super) fn for_write(command: &Command) -> Option<Self> {
        match command {
            Command::Prepare { object, .. } => Some(Self {
                streams: vec![],
                objects: vec![object.clone()],
            }),
            Command::Commit { object, parts, .. } => {
                let streams = parts
                    .iter()
                    .flat_map(|p| {
                        std::iter::once(&p.stream).chain(p.relay.iter().map(|r| &r.stream))
                    })
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                Some(Self {
                    streams,
                    objects: vec![object.clone()],
                })
            }
            Command::Renew { work, .. }
            | Command::Complete { work, .. }
            | Command::CompletePrefix { work, .. } => Some(Self::stream(&work.stream)),
            Command::AdvanceWatermark { stream, .. } => Some(Self::stream(stream)),
            _ => None,
        }
    }
}

pub(super) async fn try_lock_objects(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    names: &[String],
) -> Result<bool> {
    if names.is_empty() {
        return Ok(true);
    }
    // Completion discovers objects after locking the stream. Never wait in reverse order.
    let stmt = stmts.prepare(tx, SQL_TRY_LOCK_OBJECTS).await?;
    Ok(tx.query_one(&stmt, &[&names]).await?.get(0))
}

// A shared gate permits unrelated ingest transactions. Cross-stream operations such as
// completing a relay, GC and checkpoint barriers take the exclusive side of the same gate.
pub(super) async fn lock(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    scope: Option<&Scope>,
) -> Result<()> {
    if let Some(scope) = scope {
        let stmt = stmts.prepare(tx, SQL_LOCK_SCOPED).await?;
        tx.query_one(&stmt, &[&scope.streams, &scope.objects])
            .await?;
    } else {
        let stmt = stmts.prepare(tx, SQL_LOCK_EXCLUSIVE).await?;
        tx.query_one(&stmt, &[]).await?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum ReadScope<'a> {
    Stream(&'a str),
    Pipeline(&'a str),
    Isolations(&'a str),
    Isolation(&'a str, u64),
    Manifest(&'a str),
    Metrics,
}

pub(super) async fn prepare_read_rows(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    scope: ReadScope<'_>,
) -> Result<Statement> {
    let sql = match scope {
        ReadScope::Stream(_) => SQL_READ_STREAM,
        ReadScope::Pipeline(_) | ReadScope::Manifest(_) => SQL_READ_MANIFEST,
        ReadScope::Isolations(_) => SQL_READ_ISOLATIONS,
        ReadScope::Isolation(_, _) => SQL_READ_ISOLATION,
        ReadScope::Metrics => SQL_READ_METRICS,
    };
    stmts.prepare(tx, sql).await
}

pub(super) async fn query_read_rows(
    tx: &Transaction<'_>,
    stmt: &Statement,
    scope: ReadScope<'_>,
) -> Result<Rows> {
    let data = match scope {
        ReadScope::Stream(name)
        | ReadScope::Pipeline(name)
        | ReadScope::Isolations(name)
        | ReadScope::Manifest(name) => tx.query(stmt, &[&name]).await?,
        ReadScope::Isolation(name, failure_id) => {
            tx.query(stmt, &[&name, &format!("i:{failure_id}")]).await?
        }
        ReadScope::Metrics => tx.query(stmt, &[]).await?,
    };
    Ok(rows(data))
}

pub(super) async fn load_legacy_batches(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    owners: &[&str],
    data: &mut Rows,
) -> Result<()> {
    let stmt = stmts.prepare(tx, SQL_READ_LEGACY_BATCHES).await?;
    data.extend(rows(tx.query(&stmt, &[&owners]).await?));
    Ok(())
}

pub(super) async fn prepare_write_rows(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    scope: Option<&Scope>,
    bounded_batches: bool,
) -> Result<Statement> {
    let sql = if scope.is_none() {
        SQL_WRITE_ALL
    } else if bounded_batches {
        SQL_WRITE_SCOPED_BOUNDED
    } else {
        SQL_WRITE_SCOPED_FULL
    };
    stmts.prepare(tx, sql).await
}

pub(super) async fn query_write_rows(
    tx: &Transaction<'_>,
    stmt: &Statement,
    scope: Option<&Scope>,
) -> Result<Rows> {
    let data = match scope {
        Some(scope) => tx.query(stmt, &[&scope.streams, &scope.objects]).await?,
        None => tx.query(stmt, &[]).await?,
    };
    Ok(rows(data))
}

pub(super) fn rows(data: Vec<Row>) -> Rows {
    data.into_iter()
        .map(|r| ((r.get(0), r.get(1), r.get(2)), r.get(3)))
        .collect()
}

pub(super) async fn prepare_renew_select(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
) -> Result<Statement> {
    stmts.prepare(tx, SQL_RENEW_SELECT).await
}

pub(super) async fn finish_renew(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    row: Option<Row>,
    work: &WorkId,
    now: u64,
) -> Result<Outcome<()>> {
    let Some(row) = row else {
        return Ok(Err(Problem::Expired));
    };
    let result = renew_header(row.get(0), work, now)?;
    let updated_header = result.as_ref().ok();
    let time_bytes = serde_json::to_vec(&now)?;
    let update = stmts.prepare(tx, SQL_RENEW_UPDATE).await?;
    tx.execute(&update, &[&work.stream, &updated_header, &time_bytes])
        .await?;
    Ok(result.map(|_| ()))
}

pub(super) async fn save(
    tx: &Transaction<'_>,
    stmts: &mut StmtCache,
    old: &Rows,
    mut packed: PackedRows,
    scoped: bool,
) -> Result<()> {
    let mut deletes = Vec::new();
    for key in old.keys() {
        if !(scoped && key.0 == GLOBAL || packed.rows.contains_key(key)) {
            deletes.push(key);
        }
    }
    if !deletes.is_empty() {
        let delete_stmt = stmts.prepare(tx, SQL_DELETE_CHUNK).await?;
        for chunk in deletes.chunks(512) {
            let kinds: Vec<_> = chunk.iter().map(|k| k.0).collect();
            let owners: Vec<_> = chunk.iter().map(|k| &k.1).collect();
            let fields: Vec<_> = chunk.iter().map(|k| &k.2).collect();
            tx.execute(&delete_stmt, &[&kinds, &owners, &fields])
                .await?;
        }
    }
    let updates: Vec<_> = packed
        .rows
        .iter()
        .filter(|(k, v)| old.get(*k) != Some(*v))
        .collect();
    // Changing or deleting a stream's `plans` row fires `rustflux_plans_write/delete`, which marks
    // untouched batch/window rows dirty; only those owners need a follow-up `references::refresh`.
    let plan_owners: BTreeSet<_> = deletes
        .iter()
        .copied()
        .chain(updates.iter().map(|(k, _)| *k))
        .filter(|(kind, _, field)| *kind == STREAM && field == "plans")
        .map(|(_, owner, _)| owner.clone())
        .collect();
    if !updates.is_empty() {
        let upsert_stmt = stmts.prepare(tx, SQL_UPSERT_CHUNK).await?;
        for chunk in updates.chunks(512) {
            let mut kinds = Vec::with_capacity(chunk.len());
            let mut owners = Vec::with_capacity(chunk.len());
            let mut fields = Vec::with_capacity(chunk.len());
            let mut bodies = Vec::with_capacity(chunk.len());
            let mut dirty = Vec::with_capacity(chunk.len());
            let mut pins = Vec::with_capacity(chunk.len());
            let mut live = Vec::with_capacity(chunk.len());
            for (k, v) in chunk {
                kinds.push(k.0);
                owners.push(k.1.as_str());
                fields.push(k.2.as_str());
                bodies.push(v.as_slice());
                if let Some((protected, active)) = packed.refs.remove(*k) {
                    dirty.push(Some(false));
                    pins.push(super::references::opt_fingerprints(protected)?);
                    live.push(super::references::opt_fingerprints(active)?);
                } else {
                    dirty.push(None);
                    pins.push(None);
                    live.push(None);
                }
            }
            tx.execute(
                &upsert_stmt,
                &[&kinds, &owners, &fields, &bodies, &dirty, &pins, &live],
            )
            .await?;
        }
    }
    if !plan_owners.is_empty() {
        let owners = Vec::from_iter(plan_owners);
        while super::references::refresh(tx, Some(&owners)).await? {}
    }
    Ok(())
}

pub(super) async fn merge_wakes(tx: &Transaction<'_>, catalog: &mut Catalog) -> Result<()> {
    let additions = catalog.pg_take_warm().pending_wakes();
    if additions.is_empty() {
        return Ok(());
    }
    let row = tx
        .query_one(
            "SELECT body FROM rustflux_catalog_v1 WHERE kind=0 AND owner='' AND field='warm' FOR UPDATE",
            &[],
        )
        .await?;
    let mut warm: WarmPool = serde_json::from_slice(row.get(0))?;
    for (at, count) in additions {
        warm.wake(count, at);
    }
    tx.execute(
        "UPDATE rustflux_catalog_v1 SET body=$1 WHERE kind=0 AND owner='' AND field='warm'",
        &[&serde_json::to_vec(&warm)?],
    )
    .await?;
    Ok(())
}

pub(super) async fn restore_chunks(
    tx: &Transaction<'_>,
    rows: &mut Rows,
    name: &str,
) -> Result<()> {
    for row in tx
        .query(
            "SELECT field,body FROM rustflux_catalog_v1 WHERE kind=3 AND owner=$1",
            &[&name],
        )
        .await?
    {
        rows.insert(
            (
                crate::state::pg_rows::RESTORE_CHUNK,
                name.to_owned(),
                row.get(0),
            ),
            row.get(1),
        );
    }
    Ok(())
}
