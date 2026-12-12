mod batches;
mod collect;
mod pool;
mod projection;
mod receipts;
mod references;
mod transaction;

use super::*;
use crate::state::Catalog;
use anyhow::{Context, ensure};
use batches::BatchRead;
use pool::{Pool, StmtCache};
use std::sync::atomic::AtomicBool;
use tokio_postgres::{IsolationLevel, Statement, Transaction, error::SqlState};
use transaction::{ReadScope, Scope};

const SQL_DURABILITY: &str = "SELECT set_config('synchronous_commit', 'on', true),
    set_config('rustflux.inline_refs', 'on', true),
    current_setting('fsync')='on',
    current_setting('synchronous_standby_names') <> '',
    NOT pg_is_in_recovery()";

const SQL_DATABASE_TIME: &str =
    "SELECT (EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint, NOT pg_is_in_recovery(),
        (SELECT body FROM rustflux_catalog_v1 WHERE field='time'
            AND kind IN (1,2) ORDER BY length(body) DESC, body DESC LIMIT 1),
        (SELECT body FROM rustflux_catalog_v1 WHERE kind=0 AND owner='' AND field='clock')";

const SQL_NEXT_EPOCH: &str = "SELECT nextval('rustflux_epoch')";

const SQL_IDLE_HINT: &str = "SELECT EXISTS(SELECT 1 FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field=$1)";

const SQL_PENDING_MANIFESTS: &str =
    "SELECT owner FROM rustflux_catalog_v1 WHERE kind=1 AND field='h:manifest' ORDER BY owner";

const SQL_MAINTENANCE_POLL: &str = "SELECT NOT pg_is_in_recovery(),
    EXISTS(SELECT 1 FROM rustflux_catalog_v1 WHERE kind=1 AND field LIKE 'h:%' AND field='h:timer')";

const SQL_UPGRADE_INDEX_BODY_FN: &str = r#"
CREATE OR REPLACE FUNCTION rustflux_index_body() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE doc json;
BEGIN
    IF (NEW.kind=1 AND NEW.field LIKE 'd:%') OR (NEW.kind=2 AND NEW.field='object') THEN
        doc := replace(convert_from(NEW.body,'UTF8'), chr(92)||'u0000', chr(92)||'ufffd')::json;
    END IF;
    IF NEW.kind=1 AND NEW.field LIKE 'd:%' THEN
        NEW.dedup_until := (doc->>'until')::numeric;
    ELSIF NEW.kind=2 AND NEW.field='object' THEN
        NEW.upload_until := (doc->>'upload')::numeric;
        NEW.group_until := (doc->'receipt'->>0)::numeric;
        NEW.garbage := (doc->>'garbage')::boolean;
        NEW.wal_live := NEW.upload_until IS NOT NULL OR doc->>'references' IS NOT NULL;
    ELSIF (NEW.kind=1 AND (NEW.field='0' OR NEW.field LIKE 'i:%'
            OR NEW.field LIKE 'b:%' OR NEW.field LIKE 'w:%')) OR (NEW.kind=0 AND NEW.field='restore') THEN
        IF current_setting('rustflux.inline_refs', true) IS DISTINCT FROM 'on' THEN
            NEW.refs_dirty := true;
        END IF;
    END IF;
    RETURN NEW;
END $$;
"#;

const MAX_PG_RETRIES: usize = 2;

fn needs_epoch(command: &Command) -> bool {
    matches!(
        command,
        Command::Configure { .. }
            | Command::Rescale { .. }
            | Command::AdvanceWatermark { .. }
            | Command::Commit { .. }
            | Command::Claim { .. }
            | Command::Reconcile { .. }
            | Command::CheckpointBarrier { .. }
    )
}

fn is_retryable_pg_error(err: &anyhow::Error, reused_before_commit: bool) -> bool {
    if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
        if let Some(code) = pg.code() {
            return matches!(
                *code,
                SqlState::T_R_DEADLOCK_DETECTED | SqlState::T_R_SERIALIZATION_FAILURE
            );
        }
        return reused_before_commit && pg.is_closed();
    }
    false
}

#[derive(Clone)]
pub(crate) struct PgControl {
    pool: Arc<Pool>,
    maintenance: Arc<AtomicBool>,
    standalone: bool,
}

impl PgControl {
    pub(crate) async fn open_postgres(url: &str) -> Result<Self> {
        let control = Self {
            pool: Arc::new(Pool::new(url)?),
            maintenance: Arc::new(AtomicBool::new(false)),
            standalone: std::env::var("RUSTFLUX_PG_ALLOW_STANDALONE").as_deref() == Ok("1"),
        };
        let mut conn = control.pool.get().await?;
        let (client, stmts) = conn.split_mut();
        let tx = client.transaction().await?;
        transaction::lock(&tx, stmts, None).await?;
        control.durability(&tx, stmts).await?;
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
        } else {
            tx.batch_execute(SQL_UPGRADE_INDEX_BODY_FN).await?;
        }
        let indexed: bool = tx
            .query_one(
                "SELECT to_regclass('rustflux_batch_compute_idx') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if !indexed {
            tx.batch_execute(include_str!("batches.sql")).await?;
        }
        while references::refresh(&tx, None).await? {}
        tx.commit().await?;
        conn.release();

        Ok(control)
    }

    async fn durability(&self, tx: &Transaction<'_>, stmts: &mut StmtCache) -> Result<()> {
        let stmt = stmts.prepare(tx, SQL_DURABILITY).await?;
        let row = tx.query_one(&stmt, &[]).await?;
        ensure!(
            row.get::<_, bool>(2) && row.get::<_, bool>(4),
            "PostgreSQL requires a writable primary with fsync enabled"
        );
        ensure!(
            self.standalone || row.get::<_, bool>(3),
            "PostgreSQL requires synchronous standbys; single-node development requires RUSTFLUX_PG_ALLOW_STANDALONE=1"
        );
        Ok(())
    }

    pub(crate) async fn ready(&self) -> Result<()> {
        for attempt in 0..=MAX_PG_RETRIES {
            let mut conn = self.pool.get().await?;
            let reused = conn.is_reused();
            let result: Result<()> = async {
                let (client, stmts) = conn.split_mut();
                let tx = client.transaction().await?;
                self.durability(&tx, stmts).await?;
                tx.commit().await?;
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    conn.release();
                    return Ok(());
                }
                Err(err) if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, reused) => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }

    pub(crate) async fn collect_page(&self) -> Result<(Vec<String>, bool)> {
        for attempt in 0..=MAX_PG_RETRIES {
            let mut conn = self.pool.get().await?;
            let reused = conn.is_reused();
            let mut committing = false;
            let result: Result<(Vec<String>, bool)> = async {
                let (client, stmts) = conn.split_mut();
                let tx = client.transaction().await?;
                self.durability(&tx, stmts).await?;
                transaction::lock(&tx, stmts, None).await?;
                let now = database_time(&tx, stmts).await?;
                let page = collect::page(&tx, stmts, now).await?;
                committing = true;
                tx.commit().await?;
                Ok(page)
            }
            .await;
            match result {
                Ok(page) => {
                    conn.release();
                    return Ok(page);
                }
                Err(err)
                    if attempt < MAX_PG_RETRIES
                        && is_retryable_pg_error(&err, reused && !committing) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }

    async fn write(&self, command: Command) -> Result<Reply> {
        if matches!(command, Command::Collect { .. }) {
            return Ok(Reply::Garbage(self.collect_page().await?.0));
        }
        let worker = matches!(
            command,
            Command::Claim { .. } | Command::Complete { .. } | Command::CompletePrefix { .. }
        );
        if worker && let Some(reply) = self.write_with_retry(command.clone(), false).await? {
            return Ok(reply);
        }
        self.write_with_retry(command, worker)
            .await?
            .context("exclusive control transaction requested a retry")
    }

    async fn write_with_retry(&self, command: Command, exclusive: bool) -> Result<Option<Reply>> {
        for attempt in 0..=MAX_PG_RETRIES {
            let (result, can_retry_io) = self.write_attempt(command.clone(), exclusive).await;
            match result {
                Ok(reply) => return Ok(reply),
                Err(err)
                    if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, can_retry_io) =>
                {
                    tracing::debug!(%err, attempt, "retrying transient PostgreSQL write error");
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }

    async fn write_attempt(
        &self,
        mut command: Command,
        exclusive: bool,
    ) -> (Result<Option<Reply>>, bool) {
        let mut conn = match self.pool.get().await {
            Ok(conn) => conn,
            Err(err) => return (Err(err), false),
        };
        let reused = conn.is_reused();
        let mut committing = false;
        let result: Result<Option<Reply>> = async {
            let (client, stmts) = conn.split_mut();
            let tx = client.transaction().await?;
            self.durability(&tx, stmts).await?;
            let projection = projection::Projection::for_command(&command);
            let claim = !exclusive && matches!(command, Command::Claim { .. });
            let mut scope = (!exclusive).then(|| Scope::for_write(&command)).flatten();
            let mut locked_owners = None;
            let idle = projection.as_ref().and_then(|p| p.idle_check());
            if claim {
                let (field, reply) = idle.as_ref().expect("claim hint");
                let mut owners = projection::Projection::owners(&tx, stmts, field).await?;
                if owners.is_empty() {
                    tx.commit().await?;
                    return Ok(Some(reply.clone()));
                }
                owners.sort_unstable();
                scope = Some(Scope::streams(owners.clone()));
                locked_owners = Some((field, owners));
            } else if let Some((field, reply)) = idle {
                let possible: bool = if matches!(projection, Some(projection::Projection::Barrier))
                {
                    let now = database_time(&tx, stmts).await?;
                    projection::Projection::checkpoint_ready(&tx, stmts, now).await?
                } else {
                    let stmt = stmts.prepare(&tx, SQL_IDLE_HINT).await?;
                    tx.query_one(&stmt, &[&field]).await?.get(0)
                };
                if !possible {
                    tx.commit().await?;
                    return Ok(Some(reply));
                }
            }
            transaction::lock(&tx, stmts, scope.as_ref()).await?;
            let owners = if let Some((field, locked)) = locked_owners {
                let owners = projection::Projection::owners(&tx, stmts, field).await?;
                // A new owner can have a lease for this token. Validate the full candidate
                // set under lock before granting or replaying, or retry under the global gate.
                if owners
                    .iter()
                    .any(|name| locked.binary_search(name).is_err())
                {
                    tx.rollback().await?;
                    return Ok(None);
                }
                Some(owners)
            } else {
                None
            };
            let time_stmt = stmts.prepare(&tx, SQL_DATABASE_TIME).await?;
            if let Command::Renew { work, .. } = &command {
                let select_stmt = transaction::prepare_renew_select(&tx, stmts).await?;
                let (now, row) = tokio::try_join!(query_database_time(&tx, &time_stmt), async {
                    Ok::<_, anyhow::Error>(tx.query_opt(&select_stmt, &[&work.stream]).await?)
                },)?;
                let result = transaction::finish_renew(&tx, stmts, row, work, now).await?;
                committing = true;
                tx.commit().await?;
                return Ok(Some(Reply::Unit(result)));
            }
            let projected = projection.is_some();
            let batch_read = projection
                .as_ref()
                .and_then(projection::Projection::batch_read)
                .or_else(|| {
                    matches!(
                        &command,
                        Command::Commit { .. } | Command::AdvanceWatermark { .. }
                    )
                    .then_some(BatchRead::Heads)
                });
            let mut prefetched_epoch: Option<u64> = None;
            let (
                now,
                projection::Projected {
                    mut old,
                    mut catalog,
                    relay,
                },
            ) = if let Some(projection) = projection {
                let Some(loaded) = projection
                    .load(&tx, stmts, &time_stmt, owners, scope.is_some())
                    .await?
                else {
                    tx.rollback().await?;
                    return Ok(None);
                };
                loaded
            } else {
                let write_stmt = transaction::prepare_write_rows(
                    &tx,
                    stmts,
                    scope.as_ref(),
                    batch_read.is_some(),
                )
                .await?;
                let (relays_q, receipts_q) = if let Command::Commit { parts, .. } = &command {
                    (
                        batches::prepare_relays(&tx, stmts, parts).await?,
                        receipts::prepare_for_commit(&tx, stmts, parts).await?,
                    )
                } else {
                    (None, None)
                };
                let epoch_stmt = if needs_epoch(&command) {
                    Some(stmts.prepare(&tx, SQL_NEXT_EPOCH).await?)
                } else {
                    None
                };
                let (now, mut old, relay_rows, (receipt_rows, counts), epoch) = tokio::try_join!(
                    query_database_time(&tx, &time_stmt),
                    transaction::query_write_rows(&tx, &write_stmt, scope.as_ref()),
                    batches::query_relays(&tx, relays_q.as_ref()),
                    receipts::query_for_commit(&tx, receipts_q.as_ref()),
                    async {
                        match &epoch_stmt {
                            Some(stmt) => {
                                let value: i64 = tx.query_one(stmt, &[]).await?.get(0);
                                Ok::<_, anyhow::Error>(Some(u64::try_from(value)?))
                            }
                            None => Ok(None),
                        }
                    },
                )?;
                prefetched_epoch = epoch;
                old.extend(relay_rows);
                old.extend(receipt_rows);
                if let Some(read) = batch_read {
                    read.load(&tx, stmts, &mut old).await?;
                }
                let mut catalog = Catalog::pg_unpack(&old)?;
                for (name, count) in counts {
                    catalog.pg_receipt_count(&name, count)?;
                }
                (
                    now,
                    projection::Projected {
                        old,
                        catalog,
                        relay: None,
                    },
                )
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
                Command::Reconcile { .. } if !catalog.needs_reconcile(now) => {
                    Some(Reply::Unit(Ok(())))
                }
                Command::CheckpointBarrier { .. } if !catalog.checkpoint_due(now) => {
                    Some(Reply::Unit(Ok(())))
                }
                _ => None,
            };
            if let Some(reply) = empty {
                tx.commit().await?;
                return Ok(Some(reply));
            }
            let epoch = if let Some(epoch) = prefetched_epoch {
                epoch
            } else if needs_epoch(&command) {
                let epoch_stmt = stmts.prepare(&tx, SQL_NEXT_EPOCH).await?;
                let value: i64 = tx.query_one(&epoch_stmt, &[]).await?.get(0);
                u64::try_from(value)?
            } else {
                0
            };
            let mut modified = match &command {
                Command::Claim { lane, .. } => Some(catalog.pg_claim_timer_streams(*lane, now)),
                Command::Configure { stream, .. } => Some([stream.clone()].into()),
                _ => None,
            };
            if projected && scope.is_some() {
                // Only new wakes can be merged into the shared pool after applying a scoped command.
                catalog.pg_take_warm();
            }
            catalog.pg_prepare_queues(batch_read.is_some())?;
            let reply = catalog.apply(command, epoch);
            if let Some(modified) = &mut modified {
                if let Reply::Work(work) = &reply
                    && let Some(work) = work.as_ref()
                {
                    modified.insert(work.stream.clone());
                }
                catalog.pg_retain_streams(&mut old, modified);
            }
            if let Some((destination, key)) = relay
                && matches!(reply, Reply::Unit(Ok(())))
            {
                receipts::release_relay(&tx, &destination, &key, now).await?;
            }
            if projected {
                let garbage = catalog.pg_new_garbage(&old);
                if scope.is_some() && !transaction::try_lock_objects(&tx, stmts, &garbage).await? {
                    tx.rollback().await?;
                    return Ok(None);
                }
                projection::include_objects(&tx, stmts, &garbage, &mut old, &mut catalog).await?;
            } else if scope.is_none() {
                catalog.enforce_receipt_cap();
            }
            if scope.is_some() {
                transaction::merge_wakes(&tx, &mut catalog).await?;
            }
            let packed = catalog.pg_pack(scope.is_none(), batch_read.map(|_| &mut old))?;
            transaction::save(&tx, stmts, &old, packed, scope.is_some()).await?;
            committing = true;
            tx.commit().await?;
            Ok(Some(reply))
        }
        .await;
        if result.is_ok() {
            conn.release();
        }
        (result, reused && !committing)
    }

    async fn read<T>(&self, scope: ReadScope<'_>, read: impl Fn(&Catalog, u64) -> T) -> Result<T> {
        for attempt in 0..=MAX_PG_RETRIES {
            let mut conn = self.pool.get().await?;
            let reused = conn.is_reused();
            let result: Result<T> = async {
                let (client, stmts) = conn.split_mut();
                let tx = client
                    .build_transaction()
                    .isolation_level(IsolationLevel::RepeatableRead)
                    .read_only(true)
                    .start()
                    .await?;
                let time_stmt = stmts.prepare(&tx, SQL_DATABASE_TIME).await?;
                let rows_stmt = transaction::prepare_read_rows(&tx, stmts, scope).await?;
                let (now, mut rows) = tokio::try_join!(
                    query_database_time(&tx, &time_stmt),
                    transaction::query_read_rows(&tx, &rows_stmt, scope),
                )?;
                let mut catalog = Catalog::pg_unpack(&rows)?;
                if matches!(scope, ReadScope::Stream(_) | ReadScope::Metrics) {
                    let legacy = catalog.pg_legacy_queues();
                    if !legacy.is_empty() {
                        transaction::load_legacy_batches(&tx, stmts, &legacy, &mut rows).await?;
                        catalog = Catalog::pg_unpack(&rows)?;
                    }
                    catalog.pg_load_queue_summaries()?;
                }
                let value = read(&catalog, now.max(catalog.pg_clock()));
                tx.commit().await?;
                Ok(value)
            }
            .await;
            match result {
                Ok(value) => {
                    conn.release();
                    return Ok(value);
                }
                Err(err) if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, reused) => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }

    async fn admit(
        &self,
        stream: &str,
        key: Option<&str>,
        digest: [u8; 32],
    ) -> Result<ResponseBody> {
        for attempt in 0..=MAX_PG_RETRIES {
            let mut conn = self.pool.get().await?;
            let reused = conn.is_reused();
            let result: Result<ResponseBody> = async {
                let (client, stmts) = conn.split_mut();
                let tx = client
                    .build_transaction()
                    .isolation_level(IsolationLevel::RepeatableRead)
                    .read_only(true)
                    .start()
                    .await?;
                let time_stmt = stmts.prepare(&tx, SQL_DATABASE_TIME).await?;
                let admit_stmt = receipts::prepare_admission(&tx, stmts).await?;
                let (now, mut rows) = tokio::try_join!(
                    query_database_time(&tx, &time_stmt),
                    receipts::query_admission(&tx, &admit_stmt, stream, key),
                )?;
                let mut catalog = Catalog::pg_unpack(&rows)?;
                if let Some(target) = catalog.route_target(stream) {
                    rows.extend(receipts::query_admission(&tx, &admit_stmt, target, None).await?);
                    catalog = Catalog::pg_unpack(&rows)?;
                }
                let result = if catalog.has_stream(stream)
                    && receipts::full(&tx, stmts, &rows, stream, key, now.max(catalog.pg_clock()))
                        .await?
                {
                    Err(Problem::Full)
                } else {
                    catalog.admit(stream, key, digest, now)
                };
                tx.commit().await?;
                Ok(ResponseBody::Admit(result))
            }
            .await;
            match result {
                Ok(body) => {
                    conn.release();
                    return Ok(body);
                }
                Err(err) if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, reused) => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }

    pub(crate) async fn request(&self, request: Request) -> Result<ResponseBody> {
        match request {
            Request::Write(cmd) => Ok(ResponseBody::Write(self.write(cmd).await?)),
            Request::Overview => {
                self.read(ReadScope::Metrics, |c, now| {
                    ResponseBody::Overview(crate::SharedOverview(std::sync::Arc::new(
                        ClusterOverview {
                            backend: MetadataBackend::Postgres,
                            clock_ms: now,
                            demand: c.demand(now),
                            streams: c.all_statuses(now),
                            native: None,
                        },
                    )))
                })
                .await
            }
            Request::Pipeline(name) => {
                self.read(ReadScope::Pipeline(&name), |c, _| {
                    ResponseBody::Pipeline(Box::new(c.pipeline(&name).cloned()))
                })
                .await
            }
            Request::Status(name) => {
                self.read(ReadScope::Stream(&name), |c, now| {
                    ResponseBody::Status(Box::new(c.status(&name, now)))
                })
                .await
            }
            Request::Isolations(stream) => {
                self.read(ReadScope::Isolations(&stream), |c, _| {
                    ResponseBody::Isolations(c.isolations(&stream))
                })
                .await
            }
            Request::Isolation { stream, failure_id } => {
                self.read(ReadScope::Isolation(&stream, failure_id), |c, _| {
                    ResponseBody::Isolation(Box::new(c.isolation(&stream, failure_id).cloned()))
                })
                .await
            }
            Request::Admit {
                stream,
                key,
                digest,
            } => self.admit(&stream, key.as_deref(), digest).await,
            Request::ClusterStatus => Ok(ResponseBody::ClusterStatus(SharedClusterStatus(
                Arc::new(ClusterStatusView {
                    backend: MetadataBackend::Postgres,
                    clock_ms: now_ms(),
                    native: None,
                }),
            ))),
            Request::TransferLeader { .. } => {
                Ok(ResponseBody::TransferLeader(Err(ClusterOpError {
                    status: 501,
                    message: "leadership transfer requires the native metadata backend".to_owned(),
                })))
            }
            Request::TriggerSnapshot => Ok(ResponseBody::TriggerSnapshot(Err(ClusterOpError {
                status: 501,
                message: "manual snapshot compaction requires the native metadata backend"
                    .to_owned(),
            }))),
            Request::MembershipChange(_) => {
                Ok(ResponseBody::MembershipChange(Err(ClusterOpError {
                    status: 501,
                    message: "dynamic cluster membership requires the native metadata backend"
                        .to_owned(),
                })))
            }
            Request::CheckpointOrphans(objects) => {
                for attempt in 0..=MAX_PG_RETRIES {
                    let mut conn = self.pool.get().await?;
                    let reused = conn.is_reused();
                    let result: Result<Vec<String>> = async {
                        let (client, stmts) = conn.split_mut();
                        let tx = client
                            .build_transaction()
                            .isolation_level(IsolationLevel::RepeatableRead)
                            .read_only(true)
                            .start()
                            .await?;
                        let time_stmt = stmts.prepare(&tx, SQL_DATABASE_TIME).await?;
                        let (_, keys) = tokio::try_join!(
                            query_database_time(&tx, &time_stmt),
                            references::orphans(&tx, objects.clone()),
                        )?;
                        tx.commit().await?;
                        Ok(keys)
                    }
                    .await;
                    match result {
                        Ok(keys) => {
                            conn.release();
                            return Ok(ResponseBody::CheckpointOrphans(keys));
                        }
                        Err(err)
                            if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, reused) =>
                        {
                            continue;
                        }
                        Err(err) => return Err(err),
                    }
                }
                unreachable!("retry loop returns")
            }
        }
    }

    pub(crate) fn metrics_router(&self) -> Router {
        Router::new()
            .route("/_metrics", get(metrics))
            .with_state(self.clone())
    }
    pub(crate) fn is_leader(&self) -> bool {
        self.maintenance.load(Ordering::Acquire)
    }

    pub(crate) async fn reconcile(self, mut stop: watch::Receiver<bool>) {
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
        let mut conn = self.pool.get().await?;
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
            let row = time::timeout(Duration::from_secs(2), async {
                let (client, stmts) = conn.split_mut();
                let stmt = stmts.prepare_client(client, SQL_MAINTENANCE_POLL).await?;
                Ok::<_, anyhow::Error>(client.query_one(&stmt, &[]).await?)
            })
            .await??;
            let primary: bool = row.get(0);
            let has_timers: bool = row.get(1);
            ensure!(primary, "maintenance connection is on a standby");
            if has_timers {
                self.write(Command::Reconcile { now: 0 }).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn checkpoint_barrier(&self) -> Result<()> {
        self.write(Command::CheckpointBarrier {
            now: 0,
            compact: true,
        })
        .await?;
        Ok(())
    }

    pub(crate) async fn pending_manifest_streams(&self) -> Result<Vec<String>> {
        for attempt in 0..=MAX_PG_RETRIES {
            let mut conn = self.pool.get().await?;
            let reused = conn.is_reused();
            let result: Result<Vec<String>> = async {
                let (client, stmts) = conn.split_mut();
                let stmt = stmts.prepare_client(client, SQL_PENDING_MANIFESTS).await?;
                let rows = client.query(&stmt, &[]).await?;
                Ok(rows.into_iter().map(|row| row.get(0)).collect())
            }
            .await;
            match result {
                Ok(streams) => {
                    conn.release();
                    return Ok(streams);
                }
                Err(err) if attempt < MAX_PG_RETRIES && is_retryable_pg_error(&err, reused) => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop returns")
    }
    pub(crate) async fn pending_manifest(&self, stream: &str) -> Result<Option<Arc<Manifest>>> {
        self.read(ReadScope::Manifest(stream), |c, _| {
            c.pending_manifest(stream).cloned()
        })
        .await
    }
}

async fn database_time(tx: &Transaction<'_>, stmts: &mut StmtCache) -> Result<u64> {
    let stmt = stmts.prepare(tx, SQL_DATABASE_TIME).await?;
    query_database_time(tx, &stmt).await
}

pub(super) async fn query_database_time(tx: &Transaction<'_>, stmt: &Statement) -> Result<u64> {
    // An unrelated scoped commit may be ahead of wall time after a clock rollback.
    let row = tx.query_one(stmt, &[]).await?;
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

async fn metrics(State(control): State<PgControl>) -> Response {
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
