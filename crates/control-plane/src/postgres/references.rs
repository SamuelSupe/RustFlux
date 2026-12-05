use crate::state::{
    Catalog,
    pg_rows::{self, Plans},
};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio_postgres::Transaction;

// Fixed-size keys also represent object names containing characters PostgreSQL text cannot store.
pub(super) fn fingerprints(keys: Vec<String>) -> Result<String> {
    let hashes: Vec<_> = keys
        .iter()
        .map(|key| format!("{:x}", Sha256::digest(key.as_bytes())))
        .collect();
    Ok(serde_json::to_string(&hashes)?)
}

pub(super) fn opt_fingerprints(keys: Vec<String>) -> Result<Option<String>> {
    if keys.is_empty() {
        return Ok(None);
    }
    Ok(Some(fingerprints(keys)?))
}

// A body change invalidates both reverse indexes, including writes from older servers.
// New writers populate affected rows inline before commit. GC also repairs legacy writes.
pub(super) async fn refresh(tx: &Transaction<'_>, owners: Option<&[String]>) -> Result<bool> {
    let sources = match owners {
        Some(owners) => {
            tx.query(
                "SELECT kind,owner,field,body FROM rustflux_catalog_v1
            WHERE refs_dirty AND owner=ANY($1) ORDER BY owner,kind,field LIMIT 64",
                &[&owners],
            )
            .await?
        }
        None => {
            tx.query(
                "SELECT kind,owner,field,body FROM rustflux_catalog_v1
            WHERE refs_dirty ORDER BY owner,kind,field LIMIT 64",
                &[],
            )
            .await?
        }
    };
    if sources.is_empty() {
        return Ok(false);
    }
    let names: Vec<&str> = sources
        .iter()
        .filter(|r| matches!(r.get::<_, &str>(2).as_bytes().first(), Some(b'b' | b'w')))
        .map(|r| r.get(1))
        .collect();
    let mut plans = BTreeMap::<String, Plans>::new();
    if !names.is_empty() {
        for r in tx.query("SELECT owner,body FROM rustflux_catalog_v1 WHERE kind=1 AND owner=ANY($1) AND field='plans'", &[&names]).await? {
            plans.insert(r.get(0), serde_json::from_slice(r.get(1))?);
        }
    }
    let mut kinds = Vec::<i16>::with_capacity(sources.len());
    let mut owners = Vec::<&str>::with_capacity(sources.len());
    let mut fields = Vec::<&str>::with_capacity(sources.len());
    let mut pins = Vec::with_capacity(sources.len());
    let mut live = Vec::with_capacity(sources.len());
    for r in &sources {
        let name: &str = r.get(1);
        let field: &str = r.get(2);
        let (protected, active) =
            pg_rows::object_refs(name, field, r.get(3), plans.get(name).cloned())?;
        kinds.push(r.get(0));
        owners.push(name);
        fields.push(field);
        pins.push(opt_fingerprints(protected)?);
        live.push(opt_fingerprints(active)?);
    }
    tx.execute(
        "UPDATE rustflux_catalog_v1 c SET refs_dirty=false,
        gc_pins=CASE WHEN d.p IS NULL THEN NULL ELSE ARRAY(SELECT json_array_elements_text(d.p::json)) END,
        live_refs=CASE WHEN d.l IS NULL THEN NULL ELSE ARRAY(SELECT json_array_elements_text(d.l::json)) END
        FROM unnest($1::int2[],$2::text[],$3::text[],$4::text[],$5::text[]) d(k,n,f,p,l)
        WHERE (c.kind,c.owner,c.field)=(d.k,d.n,d.f)",
        &[&kinds, &owners, &fields, &pins, &live],
    )
    .await?;
    Ok(sources.len() == 64)
}

pub(super) async fn orphans(tx: &Transaction<'_>, objects: Vec<String>) -> Result<Vec<String>> {
    // Apply the same managed-prefix and generated-name checks as the catalog.
    let mut eligible = Catalog::default().checkpoint_orphans(objects);
    eligible.retain(|key| !key.contains('\0'));
    Ok(tx.query(
        "SELECT k FROM unnest($1::text[]) WITH ORDINALITY inputs(k,i)
        WHERE NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE refs_dirty)
        AND NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE gc_pins IS NOT NULL AND gc_pins @> ARRAY[encode(sha256(convert_to(k,'UTF8')),'hex')])
        AND NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE live_refs IS NOT NULL AND live_refs @> ARRAY[encode(sha256(convert_to(k,'UTF8')),'hex')])
        AND NOT EXISTS(SELECT FROM rustflux_catalog_v1 WHERE kind=2 AND owner=k AND field='object' AND wal_live AND starts_with(k,'wal/'))
        ORDER BY i",
        &[&eligible],
    ).await?.into_iter().map(|row| row.get(0)).collect())
}
