use std::ops::{Deref, DerefMut};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Result, ensure};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_postgres::{Client, Config, config::TargetSessionAttrs};
use tokio_postgres_rustls::MakeRustlsConnect;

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
            .connect_timeout(Duration::from_secs(3));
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
        Ok(Self {
            config,
            tls: MakeRustlsConnect::new(tls),
            slots: Semaphore::new(16),
            idle: Mutex::default(),
        })
    }

    pub(super) async fn get(&self) -> Result<Connection<'_>> {
        let permit = self.slots.acquire().await?;
        let cached = {
            let mut idle = self.idle.lock().expect("postgres pool mutex");
            std::iter::from_fn(|| idle.pop()).find(|s| !s.client.is_closed())
        };
        let client = match cached {
            Some(client) => client,
            None => {
                let (client, connection) = self.config.connect(self.tls.clone()).await?;
                let driver = tokio::spawn(async move {
                    if let Err(error) = connection.await {
                        tracing::debug!(%error, "PostgreSQL connection closed");
                    }
                });
                Session { client, driver }
            }
        };
        Ok(Connection {
            session: Some(client),
            pool: self,
            _permit: permit,
        })
    }
}

struct Session {
    client: Client,
    driver: tokio::task::JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub(super) struct Connection<'a> {
    session: Option<Session>,
    pool: &'a Pool,
    _permit: SemaphorePermit<'a>,
}

impl Connection<'_> {
    // Cancellation or an ambiguous COMMIT must close the socket, not lend a busy session to another request.
    pub(super) fn release(mut self) {
        let session = self.session.take().expect("checked out connection");
        if !session.client.is_closed() {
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
