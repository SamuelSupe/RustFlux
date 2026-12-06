mod api;
mod checkpoint;
mod compute;
mod console;
mod dql;
mod gc;
mod ingest;
mod manifest;
mod payload;
mod spot;
mod ssrf;
mod storage;
mod worker;

use std::collections::BTreeMap;
use std::env;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    http::{HeaderValue, StatusCode},
    middleware,
    response::Redirect,
    routing::get,
};
use control_plane::{Client, Control, DEFAULT_SNAPSHOT_LOGS, Lane, NativeOptions};
use tokio::{net::TcpListener, sync::watch, task::JoinSet};
use tracing_subscriber::EnvFilter;

use crate::api::{Api, Auth};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    All,
    Control,
    Ingest,
    Raw,
    Compute,
    Warm,
    Console,
}

impl Role {
    fn from_arg() -> Result<Self> {
        match env::args().nth(1).as_deref().unwrap_or("all") {
            "all" => Ok(Self::All),
            "control" => Ok(Self::Control),
            "ingest" => Ok(Self::Ingest),
            "raw" => Ok(Self::Raw),
            "compute" => Ok(Self::Compute),
            "warm" => Ok(Self::Warm),
            "console" => Ok(Self::Console),
            _ => bail!("usage: rustflux [all|control|ingest|raw|compute|warm|console]"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rustflux=info")),
        )
        .init();
    let role = Role::from_arg()?;
    let uses_control = matches!(role, Role::All | Role::Control);
    let public_api = matches!(role, Role::All | Role::Ingest);
    let bind: SocketAddr = env::var("RUSTFLUX_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    let listener = TcpListener::bind(bind).await?;
    let local = format!("http://127.0.0.1:{}", listener.local_addr()?.port());
    let meta_peers = parse_peers()?;
    let urls = match env::var("RUSTFLUX_CONTROL_URLS") {
        Ok(urls) => urls.split(',').map(endpoint).collect::<Result<Vec<_>>>()?,
        Err(_) if !meta_peers.is_empty() => meta_peers.values().cloned().collect(),
        Err(_) if uses_control => vec![local.clone()],
        Err(_) => bail!("data-plane roles require RUSTFLUX_CONTROL_URLS or RUSTFLUX_META_PEERS"),
    };
    let internal = secret("RUSTFLUX_INTERNAL_TOKEN")?;
    let ingest_url = match env::var("RUSTFLUX_INGEST_URL") {
        Ok(url) => Some(endpoint(&url)?),
        Err(_) if role == Role::All => Some(local.clone()),
        Err(_) => None,
    };
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_millis(800))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(32)
        .tcp_keepalive(Duration::from_secs(30))
        .tcp_nodelay(true)
        .build()?;
    let sink_http = ssrf::sink_client()?;
    let mut blocked_urls = urls.clone();
    blocked_urls.push(local.clone());
    blocked_urls.extend(meta_peers.values().cloned());
    let blocked_authorities = std::sync::Arc::new(ssrf::authorities(&blocked_urls));
    let mut client = Client::new(http.clone(), urls, internal.clone());
    let store = if role == Role::Console {
        if env::var_os("RUSTFLUX_S3_BUCKET").is_some() {
            Some(storage::from_env(false)?)
        } else {
            None
        }
    } else {
        Some(storage::from_env(role == Role::All)?)
    };
    let temporary_meta = (env::var("RUSTFLUX_STORAGE").as_deref() == Ok("memory"))
        .then(|| tempfile::Builder::new().prefix("rustflux-meta-").tempdir())
        .transpose()?;
    let restore_mode = env::var("RUSTFLUX_RESTORE_MODE").as_deref() == Ok("1");
    let runtime = compute::runtime()?;
    let cors = console::CorsAllowlist::from_env();
    let mount_console = match role {
        Role::Console => true,
        Role::All => env::var("RUSTFLUX_CONSOLE").as_deref() != Ok("0"),
        Role::Ingest => env::var("RUSTFLUX_CONSOLE").as_deref() == Ok("1"),
        _ => false,
    };

    let mut router = Router::new().route("/healthz", get(|| async { StatusCode::NO_CONTENT }));
    let mut control = None;
    if uses_control {
        let (node, local_control_url) = open_control(
            role,
            &local,
            &meta_peers,
            &internal,
            temporary_meta.as_ref().map(|dir| dir.path()),
        )
        .await?;
        client.use_local(local_control_url, node.clone());
        router = router.merge(node.router().route_layer(middleware::from_fn_with_state(
            Auth::new(&internal),
            api::authorize,
        )));
        let metrics_token = if env::var_os("RUSTFLUX_METRICS_TOKEN").is_some() {
            secret("RUSTFLUX_METRICS_TOKEN")?
        } else {
            internal.clone()
        };
        router = router.merge(
            node.metrics_router()
                .route_layer(middleware::from_fn_with_state(
                    Auth::new(&metrics_token),
                    api::authorize,
                )),
        );
        {
            let probe = node.clone();
            router = router.route(
                "/readyz",
                get(move || {
                    let probe = probe.clone();
                    async move {
                        if matches!(
                            tokio::time::timeout(Duration::from_secs(2), probe.ready()).await,
                            Ok(Ok(()))
                        ) {
                            StatusCode::NO_CONTENT
                        } else {
                            StatusCode::SERVICE_UNAVAILABLE
                        }
                    }
                }),
            );
        }
        control = Some(node);
    }

    let mut batcher = None;
    if public_api {
        let token = secret("RUSTFLUX_TOKEN")?;
        let admin = secret("RUSTFLUX_ADMIN_TOKEN")?;
        ensure!(
            token != admin && token != internal && admin != internal,
            "ingest, admin and internal tokens must differ"
        );
        let api_store = store
            .clone()
            .context("object storage is required for ingest")?;
        let (ingest, writer) = ingest::Ingest::channel(client.clone(), api_store.clone());
        router = router.merge(api::router(
            Api {
                control: client.clone(),
                runtime: runtime.clone(),
                ingest: Some(ingest),
                store: Some(api_store),
                restore_mode,
                blocked_authorities,
                inbox_reads: std::sync::Arc::new(tokio::sync::Semaphore::new(16)),
                overview_cache: std::sync::Arc::new(std::sync::RwLock::new(None)),
            },
            Auth::new(&token),
            Auth::new(&admin),
            Auth::new(&internal),
            cors,
        ));
        batcher = Some(tokio::spawn(writer.run()));
    } else if role == Role::Console {
        let admin = secret("RUSTFLUX_ADMIN_TOKEN")?;
        ensure!(admin != internal, "admin and internal tokens must differ");
        router = router
            .route("/", get(|| async { Redirect::temporary("/console/") }))
            .merge(api::management_router(
                Api {
                    control: client.clone(),
                    runtime: runtime.clone(),
                    ingest: None,
                    store: store.clone(),
                    restore_mode,
                    blocked_authorities,
                    inbox_reads: std::sync::Arc::new(tokio::sync::Semaphore::new(16)),
                    overview_cache: std::sync::Arc::new(std::sync::RwLock::new(None)),
                },
                Auth::new(&admin),
                cors,
            ));
    }
    if mount_console {
        router = router.merge(console::router());
    }

    let (stop, watch) = watch::channel(false);
    let mut jobs = JoinSet::new();
    if let Some(node) = &control {
        let control_store = store
            .clone()
            .context("object storage is required for control")?;
        jobs.spawn(node.clone().reconcile(watch.clone()));
        jobs.spawn(manifest::run(
            node.clone(),
            client.clone(),
            control_store.clone(),
            watch.clone(),
        ));
        jobs.spawn(gc::run(
            node.clone(),
            client.clone(),
            control_store.clone(),
            watch.clone(),
        ));
        if !restore_mode {
            jobs.spawn(gc::sweep(
                node.clone(),
                client.clone(),
                control_store,
                watch.clone(),
            ));
        }
    }
    let has_workers = matches!(role, Role::All | Role::Raw | Role::Compute | Role::Warm);
    if has_workers {
        let worker = worker::Worker {
            control: client,
            store: store.context("object storage is required for workers")?,
            http,
            sink_http,
            runtime,
            ingest_url,
            internal_token: internal,
        };
        for (lane, enabled, slots) in [
            (Lane::Raw, matches!(role, Role::All | Role::Raw), 8),
            (
                Lane::Compute,
                matches!(role, Role::All | Role::Compute | Role::Warm),
                if role == Role::Warm { 1 } else { 4 },
            ),
        ] {
            if enabled {
                let slots = env::var("RUSTFLUX_WORKER_SLOTS")
                    .ok()
                    .map(|slots| slots.parse::<usize>())
                    .transpose()?
                    .unwrap_or(slots);
                ensure!(
                    (1..=64).contains(&slots),
                    "worker slots must be between 1 and 64"
                );
                if role == Role::Warm {
                    jobs.spawn(worker::warm_heartbeat(
                        worker.control.clone(),
                        slots as u16,
                        watch.clone(),
                    ));
                }
                for _ in 0..slots {
                    let worker = worker.clone();
                    let watch = watch.clone();
                    jobs.spawn(async move {
                        worker.run(lane, watch).await;
                    });
                }
            }
        }
    }

    let monitor_spot = !uses_control && env::var("RUSTFLUX_AWS_SPOT_NOTICE").as_deref() == Ok("1");
    let drain = stop.clone();
    tracing::info!(addr = %listener.local_addr()?, "RustFlux listening");
    let server = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = shutdown() => {}
                _ = spot::wait(), if monitor_spot => {}
            }
            let _ = drain.send(true);
        })
        .into_future();
    let result = server.await;
    let _ = stop.send(true);
    if let Some(writer) = batcher {
        writer.await?;
    }
    while let Some(job) = jobs.join_next().await {
        job?;
    }
    Ok(result?)
}

fn parse_peers() -> Result<BTreeMap<u64, String>> {
    let Ok(raw) = env::var("RUSTFLUX_META_PEERS") else {
        return Ok(BTreeMap::new());
    };
    let mut peers = BTreeMap::new();
    let mut urls = std::collections::BTreeSet::new();
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (id_str, url_str) = entry
            .split_once('=')
            .context("RUSTFLUX_META_PEERS entries must have format <id>=<url>")?;
        let id: u64 = id_str
            .trim()
            .parse()
            .context("invalid node ID in RUSTFLUX_META_PEERS")?;
        ensure!(id > 0, "native metadata node IDs must be positive");
        let url = endpoint(url_str)?;
        ensure!(
            urls.insert(url.clone()),
            "duplicate URL in RUSTFLUX_META_PEERS: {url}"
        );
        ensure!(
            peers.insert(id, url).is_none(),
            "duplicate node ID {id} in RUSTFLUX_META_PEERS"
        );
    }
    ensure!(!peers.is_empty(), "RUSTFLUX_META_PEERS cannot be empty");
    Ok(peers)
}

async fn open_control(
    role: Role,
    local: &str,
    meta_peers: &BTreeMap<u64, String>,
    internal_token: &str,
    temporary_meta: Option<&Path>,
) -> Result<(Control, String)> {
    let backend = env::var("RUSTFLUX_META_BACKEND")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase());
    let pg_url = env::var("RUSTFLUX_POSTGRES_URL").ok();
    let single_native = env::var("RUSTFLUX_META_SINGLE_NODE").as_deref() == Ok("1");
    let has_native_cfg = !meta_peers.is_empty() || single_native;

    let use_native = match backend.as_deref() {
        Some("native") => true,
        Some("postgres") => false,
        Some(other) => {
            bail!("unsupported RUSTFLUX_META_BACKEND '{other}' (expected 'postgres' or 'native')")
        }
        None => match (pg_url.is_some(), has_native_cfg) {
            (true, false) => false,
            (false, true) => true,
            (true, true) => bail!(
                "both PostgreSQL and native metadata settings are present; set RUSTFLUX_META_BACKEND explicitly"
            ),
            (false, false) if role == Role::All => true,
            (false, false) => bail!(
                "control requires RUSTFLUX_POSTGRES_URL, or RUSTFLUX_META_PEERS / RUSTFLUX_META_SINGLE_NODE=1 for native mode"
            ),
        },
    };

    if !use_native {
        ensure!(
            temporary_meta.is_none(),
            "PostgreSQL requires persistent S3-compatible object storage"
        );
        let url = pg_url.context("PostgreSQL backend requires RUSTFLUX_POSTGRES_URL")?;
        let node = Control::open_postgres(&url).await?;
        return Ok((node, local.to_owned()));
    }

    ensure!(
        role != Role::All || meta_peers.is_empty(),
        "native 'all' mode is single-node; run the 'control' role for replicated metadata"
    );
    ensure!(
        role == Role::All || single_native || meta_peers.len() > 1,
        "standalone native control requires RUSTFLUX_META_SINGLE_NODE=1"
    );
    let data_dir = temporary_meta.map(Path::to_path_buf).unwrap_or_else(|| {
        env::var_os("RUSTFLUX_META_DIR")
            .map_or_else(|| PathBuf::from(".rustflux/meta"), PathBuf::from)
    });
    let snapshot_logs = env::var("RUSTFLUX_META_SNAPSHOT_LOGS")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()
        .context("invalid RUSTFLUX_META_SNAPSHOT_LOGS")?
        .unwrap_or(DEFAULT_SNAPSHOT_LOGS);
    let (node_id, peers, self_url) = if meta_peers.is_empty() {
        (
            1u64,
            BTreeMap::from([(1, local.to_owned())]),
            local.to_owned(),
        )
    } else {
        let id = env::var("RUSTFLUX_META_NODE_ID")
            .context("multi-replica native mode requires RUSTFLUX_META_NODE_ID")?
            .parse::<u64>()
            .context("invalid RUSTFLUX_META_NODE_ID")?;
        let self_url = meta_peers.get(&id).cloned().with_context(|| {
            format!("RUSTFLUX_META_NODE_ID {id} is absent from RUSTFLUX_META_PEERS")
        })?;
        (id, meta_peers.clone(), self_url)
    };
    let node = Control::open_native(NativeOptions {
        node_id,
        peers,
        data_dir,
        internal_token: internal_token.to_owned(),
        snapshot_logs,
    })
    .await?;
    Ok((node, self_url))
}

fn secret(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("{name} is required"))?;
    ensure!(
        value.len() >= 16
            && value.len() <= 256
            && HeaderValue::from_str(&value).is_ok()
            && !value.bytes().any(|byte| byte.is_ascii_whitespace()),
        "{name} must be a 16–256 byte token"
    );
    Ok(value)
}

fn endpoint(raw: &str) -> Result<String> {
    let url = reqwest::Url::parse(raw.trim())?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid control endpoint"
    );
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

async fn shutdown() {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut term) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}
