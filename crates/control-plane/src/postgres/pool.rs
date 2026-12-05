use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;
use tokio_postgres::{Client, Config, Statement, Transaction, config::TargetSessionAttrs};
use tokio_postgres_rustls::MakeRustlsConnect;

const DEFAULT_MAX_CONNS: usize = 32;
const POOL_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_IDLE_AGE: Duration = Duration::from_secs(300);

pub(super) struct StmtCache {
    entries: HashMap<&'static str, Statement>,
}

impl StmtCache {
    fn new() -> Self {
        Self {
            entries: HashMap::with_capacity(32),
        }
    }

    pub(super) async fn prepare(
        &mut self,
        tx: &Transaction<'_>,
        sql: &'static str,
    ) -> Result<Statement> {
        if let Some(stmt) = self.entries.get(sql) {
            return Ok(stmt.clone());
        }
        let stmt = tx.prepare(sql).await?;
        self.entries.insert(sql, stmt.clone());
        Ok(stmt)
    }

    pub(super) async fn prepare_client(
        &mut self,
        client: &Client,
        sql: &'static str,
    ) -> Result<Statement> {
        if let Some(stmt) = self.entries.get(sql) {
            return Ok(stmt.clone());
        }
        let stmt = client.prepare(sql).await?;
        self.entries.insert(sql, stmt.clone());
        Ok(stmt)
    }
}

pub(super) struct Pool {
    config: Config,
    tls: MakeRustlsConnect,
    slots: Semaphore,
    idle: Mutex<Vec<Session>>,
}

impl Pool {
    pub(super) fn new(url: &str) -> Result<Self> {
        let mut config: Config = url.parse()?;
        config
            .target_session_attrs(TargetSessionAttrs::ReadWrite)
            .connect_timeout(Duration::from_secs(3))
            .keepalives(true)
            .keepalives_idle(Duration::from_secs(30));
        let mut roots = rustls::RootCertStore::empty();
        let native = rustls_native_certs::load_native_certs();
        roots.add_parsable_certificates(native.certs);
        ensure!(
            !roots.is_empty() || config.get_ssl_mode() == tokio_postgres::config::SslMode::Disable,
            "PostgreSQL TLS requires trusted CA certificates"
        );
        let tls = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let max_conns = std::env::var("RUSTFLUX_PG_MAX_CONNS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&n| (4..=128).contains(&n))
            .unwrap_or(DEFAULT_MAX_CONNS);
        Ok(Self {
            config,
            tls: MakeRustlsConnect::new(tls),
            slots: Semaphore::new(max_conns),
            idle: Mutex::default(),
        })
    }

    pub(super) async fn get(&self) -> Result<Connection<'_>> {
        let permit = timeout(POOL_ACQUIRE_TIMEOUT, self.slots.acquire())
            .await
            .context("timed out waiting for PostgreSQL connection slot")??;
        let now = Instant::now();
        let cached = {
            let mut idle = self.idle.lock().expect("postgres pool mutex");
            let mut chosen = None;
            while let Some(session) = idle.pop() {
                if !session.client.is_closed()
                    && now.duration_since(session.last_used) < MAX_IDLE_AGE
                {
                    chosen = Some(session);
                    break;
                }
            }
            chosen
        };
        let (session, reused) = match cached {
            Some(session) => (session, true),
            None => {
                let (client, connection) = self.config.connect(self.tls.clone()).await?;
                let driver = tokio::spawn(async move {
                    if let Err(error) = connection.await {
                        tracing::debug!(%error, "PostgreSQL connection closed");
                    }
                });
                (
                    Session {
                        client,
                        driver,
                        stmts: StmtCache::new(),
                        last_used: now,
                    },
                    false,
                )
            }
        };
        Ok(Connection {
            session: Some(session),
            pool: self,
            reused,
            _permit: permit,
        })
    }
}

struct Session {
    client: Client,
    driver: tokio::task::JoinHandle<()>,
    stmts: StmtCache,
    last_used: Instant,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub(super) struct Connection<'a> {
    session: Option<Session>,
    pool: &'a Pool,
    reused: bool,
    _permit: SemaphorePermit<'a>,
}

impl Connection<'_> {
    pub(super) fn is_reused(&self) -> bool {
        self.reused
    }

    pub(super) fn split_mut(&mut self) -> (&mut Client, &mut StmtCache) {
        let session = self.session.as_mut().expect("checked out connection");
        (&mut session.client, &mut session.stmts)
    }

    // Cancellation or an ambiguous COMMIT must close the socket, not lend a busy session to another request.
    pub(super) fn release(mut self) {
        let mut session = self.session.take().expect("checked out connection");
        if !session.client.is_closed() {
            session.last_used = Instant::now();
            self.pool
                .idle
                .lock()
                .expect("postgres pool mutex")
                .push(session);
        }
    }
}
impl Deref for Connection<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.session.as_ref().unwrap().client
    }
}
impl DerefMut for Connection<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.session.as_mut().unwrap().client
    }
}
