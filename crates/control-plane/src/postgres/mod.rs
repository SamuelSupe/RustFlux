mod collect;
mod pool;
mod projection;
mod receipts;
mod references;
mod transaction;

use super::*;
use crate::state::Catalog;
use anyhow::ensure;
use pool::Pool;
use std::sync::atomic::AtomicBool;
use tokio_postgres::{IsolationLevel, Transaction};
use transaction::{ReadScope, Scope};

#[derive(Clone)]
pub struct Control {
    pool: Arc<Pool>,
    maintenance: Arc<AtomicBool>,
    standalone: bool,
}

impl Control {
    pub async fn open_postgres(url: &str) -> Result<Self> {
        let control = Self {
            pool: Arc::new(Pool::new(url)?),
            maintenance: Arc::new(AtomicBool::new(false)),
            standalone: std::env::var("RUSTFLUX_PG_ALLOW_STANDALONE").as_deref() == Ok("1"),
        };
        let mut client = control.pool.get().await?;
        let tx = client.transaction().await?;
        transaction::lock(&tx, None).await?;
        control.durability(&tx).await?;
        tx.batch_execute(include_str!("schema.sql")).await?;
        let indexed: bool = tx
            .query_one(
                "SELECT to_regclass('rustflux_group_counts') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if !indexed {
            tx.batch_execute(include_str!("maintenance.sql")).await?;
        }
        while references::refresh(&tx, None).await? {}
        tx.commit().await?;
        client.release();

        Ok(control)
    }

    async fn durability(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute("SET LOCAL synchronous_commit = on")
            .await?;
        let row=tx.query_one("SELECT current_setting('fsync')='on', current_setting('synchronous_standby_names') <> '', NOT pg_is_in_recovery()", &[]).await?;
        ensure!(
            row.get::<_, bool>(0) && row.get::<_, bool>(2),
            "PostgreSQL requires a writable primary with fsync enabled"
        );
        ensure!(
            self.standalone || row.get::<_, bool>(1),
            "PostgreSQL requires synchronous standbys; single-node development requires RUSTFLUX_PG_ALLOW_STANDALONE=1"
        );
        Ok(())
    }

    pub async fn ready(&self) -> Result<()> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        self.durability(&tx).await?;
        tx.commit().await?;
        client.release();
        Ok(())
    }

    pub async fn collect_page(&self) -> Result<(Vec<String>, bool)> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        self.durability(&tx).await?;
        transaction::lock(&tx, None).await?;
        let page = collect::page(&tx, database_time(&tx).await?).await?;
        tx.commit().await?;
        client.release();
        Ok(page)
    }

    async fn write(&self, mut command: Command) -> Result<Reply> {
        if matches!(command, Command::Collect { .. }) {
            return Ok(Reply::Garbage(self.collect_page().await?.0));
        }
        let scope = Scope::for_write(&command);
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        self.durability(&tx).await?;
        let projection = projection::Projection::for_command(&command);
        if let Some((field, reply)) = projection.as_ref().and_then(|p| p.idle_check()) {
            let possible: bool = tx.query_one("SELECT EXISTS(SELECT 1 FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field=$1)", &[&field]).await?.get(0);
            if !possible {
                tx.commit().await?;
                client.release();
                return Ok(reply);
            }
        }
        transaction::lock(&tx, scope.as_ref()).await?;
        let now = database_time(&tx).await?;
        let projected = projection.is_some();
        let (mut old, mut catalog) = if let Some(projection) = projection {
            projection.load(&tx, now).await?
        } else {
            let mut old = transaction::write_rows(&tx, scope.as_ref()).await?;
            let counts = if let Command::Commit { parts, .. } = &command {
                receipts::for_commit(&tx, &mut old, parts).await?
            } else {
                vec![]
            };
            let mut catalog = Catalog::pg_unpack(&old)?;
            for (name, count) in counts {
                catalog.pg_receipt_count(&name, count)?;
            }
            (old, catalog)
        };
        let chunks = match &command {
            Command::FinishRestore { source }
                if catalog.pg_restore_offset(&source.stream) == Some(source.bytes) =>
            {
                Some(&source.stream)
            }
            Command::AppendRestore { source, offset, .. }
                if catalog
                    .pg_restore_offset(&source.stream)
                    .is_some_and(|end| *offset < end) =>
            {
                Some(&source.stream)
            }
            _ => None,
        };
        if let Some(name) = chunks {
            transaction::restore_chunks(&tx, &mut old, name).await?;
            catalog = Catalog::pg_unpack(&old)?;
        }
        let now = now.max(catalog.pg_clock());
        stamp(&mut command, now);
        let empty = match &command {
            Command::Claim { lane, token, .. } if !catalog.can_claim(*lane, token, now) => {
                Some(Reply::Work(Box::new(None)))
            }
            Command::Reconcile { .. } if !catalog.needs_reconcile(now) => Some(Reply::Unit(Ok(()))),
            Command::CheckpointBarrier { .. } if !catalog.checkpoint_due(now) => {
                Some(Reply::Unit(Ok(())))
            }
            _ => None,
        };
        if let Some(reply) = empty {
            tx.commit().await?;
            client.release();
            return Ok(reply);
        }
        let epoch: i64 = tx
            .query_one("SELECT nextval('rustflux_epoch')", &[])
            .await?
            .get(0);
        let reply = catalog.apply(command, u64::try_from(epoch)?);
        if scope.is_some() {
            transaction::merge_wakes(&tx, &mut catalog).await?;
        } else if projected {
            let garbage = catalog.pg_new_garbage(&old);
            projection::include_objects(&tx, &garbage, &mut old, &mut catalog).await?;
        } else {
            catalog.enforce_receipt_cap();
        }
        let rows = catalog.pg_pack(scope.is_none())?;
        transaction::save(&tx, &old, rows, scope.is_some()).await?;
        tx.commit().await?;
        client.release();
        Ok(reply)
    }

    async fn read<T>(
        &self,
        scope: ReadScope<'_>,
        read: impl FnOnce(&Catalog, u64) -> T,
    ) -> Result<T> {
        let mut client = self.pool.get().await?;
        let tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let now = database_time(&tx).await?;
        let rows = transaction::read_rows(&tx, scope).await?;
        let catalog = Catalog::pg_unpack(&rows)?;
        let result = read(&catalog, now.max(catalog.pg_clock()));
        tx.commit().await?;
        client.release();
        Ok(result)
    }

    async fn admit(
        &self,
        stream: &str,
        key: Option<&str>,
        digest: [u8; 32],
    ) -> Result<ResponseBody> {
        let mut client = self.pool.get().await?;
        let tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let now = database_time(&tx).await?;
        let mut rows = receipts::admission(&tx, stream, key).await?;
        let mut catalog = Catalog::pg_unpack(&rows)?;
        if let Some(target) = catalog.route_target(stream) {
            rows.extend(receipts::admission(&tx, target, None).await?);
            catalog = Catalog::pg_unpack(&rows)?;
        }
        let result = if receipts::full(&tx, &rows, stream, key, now.max(catalog.pg_clock())).await?
        {
            Err(Problem::Full)
        } else {
            catalog.admit(stream, key, digest, now)
        };
        tx.commit().await?;
        client.release();
        Ok(ResponseBody::Admit(result))
    }

    pub async fn request(&self, request: Request) -> Result<ResponseBody> {
        match request {
            Request::Write(cmd) => Ok(ResponseBody::Write(self.write(cmd).await?)),
            Request::Status(name) => {
                self.read(ReadScope::Stream(&name), |c, now| {
                    ResponseBody::Status(Box::new(c.status(&name, now)))
                })
                .await
            }
            Request::Isolation { stream, failure_id } => {
                self.read(ReadScope::Stream(&stream), |c, _| {
                    ResponseBody::Isolation(Box::new(c.isolation(&stream, failure_id).cloned()))
                })
                .await
            }
            Request::Admit {
                stream,
                key,
                digest,
            } => self.admit(&stream, key.as_deref(), digest).await,
            Request::CheckpointOrphans(objects) => {
                let mut client = self.pool.get().await?;
                let tx = client
                    .build_transaction()
                    .isolation_level(IsolationLevel::RepeatableRead)
                    .read_only(true)
                    .start()
                    .await?;
                database_time(&tx).await?;
                let keys = references::orphans(&tx, objects).await?;
                tx.commit().await?;
                client.release();
                Ok(ResponseBody::CheckpointOrphans(keys))
            }
        }
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/_control", post(super::request))
            .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
            .with_state(self.clone())
    }
    pub fn metrics_router(&self) -> Router {
        Router::new()
            .route("/_metrics", get(metrics))
            .with_state(self.clone())
    }
    pub fn is_leader(&self) -> bool {
        self.maintenance.load(Ordering::Acquire)
    }

    pub async fn reconcile(self, mut stop: watch::Receiver<bool>) {
        let mut interval = time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        while !*stop.borrow() {
            let mut stop_session = stop.clone();
            let result = tokio::select! {
                _ = stop.changed() => break,
                res = self.maintenance_session(&mut stop_session, &mut interval) => res,
            };
            self.maintenance.store(false, Ordering::Release);
            if let Err(e) = result {
                tracing::debug!(%e, "maintenance session will retry");
            }
            tokio::select! { _ = stop.changed() => break, _ = time::sleep(Duration::from_millis(500)) => {} }
        }
        self.maintenance.store(false, Ordering::Release);
    }

    async fn maintenance_session(
        &self,
        stop: &mut watch::Receiver<bool>,
        interval: &mut time::Interval,
    ) -> Result<()> {
        let conn = self.pool.get().await?;
        // Never return a session-level lock to the connection pool, including on cancellation.
        let elected: bool = conn
            .query_one("SELECT pg_try_advisory_lock(76439912021002)", &[])
            .await?
            .get(0);
        if !elected {
            conn.release();
            return Ok(());
        }
        self.maintenance.store(true, Ordering::Release);
        while !*stop.borrow() {
            tokio::select! { _ = stop.changed() => break, _ = interval.tick() => {} }
            let primary: bool = time::timeout(
                Duration::from_secs(2),
                conn.query_one("SELECT NOT pg_is_in_recovery()", &[]),
            )
            .await??
            .get(0);
            ensure!(primary, "maintenance connection is on a standby");
            self.write(Command::Reconcile { now: 0 }).await?;
        }
        Ok(())
    }

    pub async fn checkpoint_barrier(&self) -> Result<()> {
        self.write(Command::CheckpointBarrier {
            now: 0,
            compact: true,
        })
        .await?;
        Ok(())
    }

    pub async fn pending_manifest_streams(&self) -> Result<Vec<String>> {
        let client = self.pool.get().await?;
        let rows=client.query("SELECT owner FROM rustflux_catalog_v1 WHERE kind=1 AND field='h:manifest' ORDER BY owner", &[]).await?;
        client.release();
        Ok(rows.into_iter().map(|row| row.get(0)).collect())
    }
    pub async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        self.read(ReadScope::Manifest(stream), |c, _| {
            c.pending_manifest(stream).cloned()
        })
        .await
    }
}

async fn database_time(tx: &Transaction<'_>) -> Result<u64> {
    // An unrelated scoped commit may be ahead of wall time after a clock rollback.
    let row = tx
        .query_one(
            "SELECT (EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint, NOT pg_is_in_recovery(),
                (SELECT body FROM rustflux_catalog_v1 WHERE field='time'
                    AND kind IN (1,2) ORDER BY length(body) DESC, body DESC LIMIT 1),
                 (SELECT body FROM rustflux_catalog_v1 WHERE kind=0 AND owner='' AND field='clock')",
            &[],
        )
        .await?;
    ensure!(
        row.get::<_, bool>(1),
        "control requires the PostgreSQL primary"
    );
    let floor = row
        .get::<_, Option<&[u8]>>(2)
        .map(serde_json::from_slice::<u64>)
        .transpose()?
        .unwrap_or(0);
    let global = row
        .get::<_, Option<&[u8]>>(3)
        .map(serde_json::from_slice::<u64>)
        .transpose()?
        .unwrap_or(0);
    Ok(u64::try_from(row.get::<_, i64>(0))?.max(floor).max(global))
}

async fn metrics(State(control): State<Control>) -> Response {
    let read = control.read(ReadScope::Metrics, |catalog, now| {
        let demand = catalog.demand(now);
        let mut body = format!(
            concat!(
                "# TYPE rustflux_worker_demand gauge\n",
                "rustflux_worker_demand{{lane=\"raw\"}} {}\nrustflux_worker_demand{{lane=\"compute\"}} {}\n",
                "# TYPE rustflux_warm_slots gauge\nrustflux_warm_slots {}\n",
                "# TYPE rustflux_warm_pool_target gauge\nrustflux_warm_pool_target {}\n",
                "# TYPE rustflux_maintenance_leader gauge\nrustflux_maintenance_leader {}\n",
            ),
            demand.raw, demand.compute, demand.warm_slots, demand.warm_target, u8::from(control.is_leader()),
        );
        catalog.write_window_metrics(&mut body, now);
        body
    });
    let result = time::timeout(Duration::from_secs(2), read).await;
    match result {
        Ok(Ok(body)) => {
            ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
        }
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
