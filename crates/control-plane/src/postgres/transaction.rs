use crate::{
    Command,
    state::{
        Catalog,
        pg_rows::{GLOBAL, Rows},
    },
    warm_pool::WarmPool,
};
use anyhow::Result;
use std::collections::BTreeSet;
use tokio_postgres::{Row, Transaction};

pub(super) struct Scope {
    streams: Vec<String>,
    objects: Vec<String>,
}

impl Scope {
    pub(super) fn stream(name: &str) -> Self {
        Self {
            streams: vec![name.to_owned()],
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
            Command::Renew { work, .. } => Some(Self::stream(&work.stream)),
            _ => None,
        }
    }
}

// A shared gate permits unrelated ingest transactions. Cross-stream operations such as
// completing a relay, GC and checkpoint barriers take the exclusive side of the same gate.
pub(super) async fn lock(tx: &Transaction<'_>, scope: Option<&Scope>) -> Result<()> {
    if let Some(scope) = scope {
        // Lock by sorted hash (also for missing rows). Hash collisions only serialize extra work.
        tx.query("SELECT pg_advisory_xact_lock(764399, id) FROM \
            (SELECT DISTINCT hashtext(k) AS id FROM unnest($1::text[] || $2::text[]) k ORDER BY id) keys",
            &[&scope.streams, &scope.objects]).await?;
        tx.query_one("SELECT pg_advisory_xact_lock_shared(76439912021001)", &[])
            .await?;
    } else {
        tx.query_one("SELECT pg_advisory_xact_lock(76439912021001)", &[])
            .await?;
    }
    Ok(())
}

pub(super) enum ReadScope<'a> {
    Stream(&'a str),
    Manifest(&'a str),
    Metrics,
}

pub(super) async fn read_rows(tx: &Transaction<'_>, scope: ReadScope<'_>) -> Result<Rows> {
    let data = match scope {
        ReadScope::Stream(name) => tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
             (kind=1 AND owner=$1 AND field NOT LIKE 'd:%') OR (kind=0 AND owner='' AND field='clock')",
            &[&name]).await?,
        ReadScope::Manifest(name) => tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=$1 AND field='0'",
            &[&name]).await?,
        ReadScope::Metrics => tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
             kind=0 OR (kind=1 AND field NOT LIKE 'd:%')",
            &[]).await?,
    };
    Ok(rows(data))
}

pub(super) async fn write_rows(tx: &Transaction<'_>, scope: Option<&Scope>) -> Result<Rows> {
    let Some(scope) = scope else {
        return Ok(rows(
            tx.query(
                "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE kind < 3",
                &[],
            )
            .await?,
        ));
    };
    let data = rows(
        tx.query(
            "SELECT kind,owner,field,body FROM rustflux_catalog_v1 WHERE
        (kind=1 AND owner=ANY($1) AND field NOT LIKE 'd:%' AND field<>'h:quota')
        OR (kind=2 AND owner=ANY($2)) OR (kind=0 AND owner='' AND field='clock')",
            &[&scope.streams, &scope.objects],
        )
        .await?,
    );
    Ok(data)
}

pub(super) fn rows(data: Vec<Row>) -> Rows {
    data.into_iter()
        .map(|r| ((r.get(0), r.get(1), r.get(2)), r.get(3)))
        .collect()
}

pub(super) async fn save(tx: &Transaction<'_>, old: &Rows, new: Rows, scoped: bool) -> Result<()> {
    let mut deletes = Vec::new();
    for key in old.keys() {
        if !(scoped && key.0 == GLOBAL || new.contains_key(key)) {
            deletes.push(key);
        }
    }
    for chunk in deletes.chunks(512) {
        let kinds: Vec<_> = chunk.iter().map(|k| k.0).collect();
        let owners: Vec<_> = chunk.iter().map(|k| &k.1).collect();
        let fields: Vec<_> = chunk.iter().map(|k| &k.2).collect();
        tx.execute("DELETE FROM rustflux_catalog_v1 r USING unnest($1::int2[],$2::text[],$3::text[]) d(k,n,f)
            WHERE (r.kind,r.owner,r.field)=(d.k,d.n,d.f)", &[&kinds, &owners, &fields]).await?;
    }
    let updates: Vec<_> = new
        .iter()
        .filter(|(k, v)| old.get(*k) != Some(*v))
        .collect();
    let changed_sources: BTreeSet<_> = deletes
        .iter()
        .copied()
        .chain(updates.iter().map(|(k, _)| *k))
        .filter(|(kind, _, field)| {
            *kind == crate::state::pg_rows::STREAM || (*kind == GLOBAL && field == "restore")
        })
        .map(|(_, owner, _)| owner.clone())
        .collect();
    for chunk in updates.chunks(512) {
        let kinds: Vec<_> = chunk.iter().map(|(k, _)| k.0).collect();
        let owners: Vec<_> = chunk.iter().map(|(k, _)| &k.1).collect();
        let fields: Vec<_> = chunk.iter().map(|(k, _)| &k.2).collect();
        let bodies: Vec<_> = chunk.iter().map(|(_, v)| v.as_slice()).collect();
        tx.execute("INSERT INTO rustflux_catalog_v1 SELECT * FROM unnest($1::int2[],$2::text[],$3::text[],$4::bytea[])
            ON CONFLICT (kind,owner,field) DO UPDATE SET body=EXCLUDED.body", &[&kinds,&owners,&fields,&bodies]).await?;
    }
    if !changed_sources.is_empty() {
        let owners = Vec::from_iter(changed_sources);
        while super::references::refresh(tx, Some(&owners)).await? {}
    }
    Ok(())
}

pub(super) async fn merge_wakes(tx: &Transaction<'_>, catalog: &mut Catalog) -> Result<()> {
    let additions = catalog.pg_take_warm().pending_wakes();
    if additions.is_empty() {
        return Ok(());
    }
    let row = tx.query_one("SELECT body FROM rustflux_catalog_v1 WHERE kind=0 AND owner='' AND field='warm' FOR UPDATE",&[]).await?;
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
