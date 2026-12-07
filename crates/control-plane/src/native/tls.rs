use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

/// Optional TLS / mTLS configuration for internal control-plane and Raft peer traffic.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InternalTlsConfig {
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub ca_path: Option<PathBuf>,
    pub require_client_cert: bool,
}

impl InternalTlsConfig {
    pub fn is_server_enabled(&self) -> bool {
        self.cert_path.is_some() || self.key_path.is_some()
    }
    pub fn is_client_enabled(&self) -> bool {
        self.ca_path.is_some() || self.cert_path.is_some() || self.key_path.is_some()
    }

    pub fn build_server_config(&self) -> Result<ServerConfig> {
        let certs = load_certs(self.cert_path.as_deref().context("TLS cert required")?)?;
        let key = load_key(self.key_path.as_deref().context("TLS key required")?)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .context("server TLS versions")?;
        // Invariant I17: only enforce client cert auth when `require_client_cert` is true.
        let mut cfg = if self.require_client_cert {
            let ca = self.ca_path.as_deref().context("CA required for mTLS")?;
            let v =
                WebPkiClientVerifier::builder_with_provider(Arc::new(load_roots(ca)?), provider)
                    .build()
                    .context("mTLS verifier")?;
            builder
                .with_client_cert_verifier(v)
                .with_single_cert(certs, key)?
        } else {
            builder.with_no_client_auth().with_single_cert(certs, key)?
        };
        cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(cfg)
    }

    pub fn build_client_config(&self) -> Result<ClientConfig> {
        let roots = match &self.ca_path {
            Some(ca) => load_roots(ca)?,
            None => {
                let mut s = RootCertStore::empty();
                for c in rustls_native_certs::load_native_certs().certs {
                    let _ = s.add(c);
                }
                s
            }
        };
        let b =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .context("client TLS versions")?
                .with_root_certificates(Arc::new(roots));
        let mut cfg = match (&self.cert_path, &self.key_path) {
            (Some(c), Some(k)) => b.with_client_auth_cert(load_certs(c)?, load_key(k)?)?,
            (None, None) => b.with_no_client_auth(),
            _ => anyhow::bail!("RUSTFLUX_INTERNAL_TLS_CERT and KEY must be set together"),
        };
        cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(cfg)
    }
}

fn load_certs(p: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(p)
        .with_context(|| format!("open {}", p.display()))?
        .collect::<std::result::Result<_, _>>()?;
    ensure!(!certs.is_empty(), "no PEM certs in {}", p.display());
    Ok(certs)
}

fn load_key(p: &Path) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(p).with_context(|| format!("load key {}", p.display()))
}

fn load_roots(p: &Path) -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    for c in load_certs(p)? {
        store.add(c)?;
    }
    Ok(store)
}
