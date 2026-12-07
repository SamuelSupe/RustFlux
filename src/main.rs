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
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    http::{HeaderValue, StatusCode},
    middleware,
    response::Redirect,
    routing::get,
};
use control_plane::{
    Client, Control, DEFAULT_SNAPSHOT_LOGS, InternalTlsConfig, Lane, NativeOptions,
};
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
            _ => bail!("usage: rustflux [all|control|ingest|raw|compute|warm|console|meta]"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    if env::args().nth(1).as_deref() == Some("meta") {
        return run_meta_cli();
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rustflux=info")),
        )
        .init();
    let role = Role::from_arg()?;
    let uses_control = matches!(role, Role::All | Role::Control);
    let public_api = matches!(role, Role::All | Role::Ingest);
    let internal_tls = internal_tls_from_env()?;
    let bind: SocketAddr = env::var("RUSTFLUX_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    let listener = TcpListener::bind(bind).await?;
    let local_scheme = if role == Role::Control
        && internal_tls
            .as_ref()
            .is_some_and(InternalTlsConfig::is_server_enabled)
    {
        "https"
    } else {
        "http"
    };
    let local = format!(
        "{local_scheme}://127.0.0.1:{}",
        listener.local_addr()?.port()
    );
    let meta_peers = parse_peers()?;
    let urls = match env::var("RUSTFLUX_CONTROL_URLS") {
        Ok(urls) => urls.split(',').map(endpoint).collect::<Result<Vec<_>>>()?,
        Err(_) if !meta_peers.is_empty() => meta_peers.values().cloned().collect(),
        Err(_) if uses_control => vec![local.clone()],
        Err(_) => bail!("data-plane roles require RUSTFLUX_CONTROL_URLS or RUSTFLUX_META_PEERS"),
    };
    let internal = secret("RUSTFLUX_INTERNAL_TOKEN")?;
    let internal_prev = optional_secret("RUSTFLUX_INTERNAL_TOKEN_PREVIOUS")?;
    let ingest_url = match env::var("RUSTFLUX_INGEST_URL") {
        Ok(url) => Some(endpoint(&url)?),
        Err(_) if role == Role::All => Some(local.clone()),
        Err(_) => None,
    };
    let mut http_builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_millis(800))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(32)
        .tcp_keepalive(Duration::from_secs(30))
        .tcp_nodelay(true);
    if let Some(tls) = internal_tls.as_ref()
        && tls.is_client_enabled()
    {
        http_builder = http_builder.use_preconfigured_tls(tls.build_client_config()?);
    }
    let http = http_builder.build()?;
    let sink_http = ssrf::sink_client()?;
    let mut blocked_urls = urls.clone();
    blocked_urls.push(local.clone());
    blocked_urls.extend(meta_peers.values().cloned());
    let blocked_authorities = Arc::new(ssrf::authorities(&blocked_urls));
    let mut client = Client::new(http.clone(), urls, internal.clone())
        .with_previous_token(internal_prev.clone());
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

    let internal_auth = Auth::with_previous(&internal, internal_prev.as_deref());
    let mut router = Router::new().route("/healthz", get(|| async { StatusCode::NO_CONTENT }));
    let mut control = None;
    if uses_control {
        let (node, local_control_url) = open_control(
            role,
            &local,
            &meta_peers,
            &internal,
            internal_prev.as_deref(),
            temporary_meta.as_ref().map(|dir| dir.path()),
            internal_tls.clone(),
        )
        .await?;
        client.use_local(local_control_url, node.clone());
        router = router.merge(node.router().route_layer(middleware::from_fn_with_state(
            internal_auth.clone(),
            api::authorize,
        )));
        let metrics_auth = if env::var_os("RUSTFLUX_METRICS_TOKEN").is_some() {
            Auth::new(&secret("RUSTFLUX_METRICS_TOKEN")?)
        } else {
            internal_auth.clone()
        };
        router = router.merge(
            node.metrics_router()
                .route_layer(middleware::from_fn_with_state(metrics_auth, api::authorize)),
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
        let admin_prev = optional_secret("RUSTFLUX_ADMIN_TOKEN_PREVIOUS")?;
        ensure!(
            distinct_role_tokens(
                Some(&token),
                &admin,
                admin_prev.as_deref(),
                &internal,
                internal_prev.as_deref()
            ),
            "ingest, admin and internal tokens must differ, including previous tokens"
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
                inbox_reads: Arc::new(tokio::sync::Semaphore::new(16)),
                overview_cache: Arc::new(std::sync::RwLock::new(None)),
            },
            Auth::new(&token),
            Auth::with_previous(&admin, admin_prev.as_deref()),
            internal_auth,
            cors,
        ));
        batcher = Some(tokio::spawn(writer.run()));
    } else if role == Role::Console {
        let admin = secret("RUSTFLUX_ADMIN_TOKEN")?;
        let admin_prev = optional_secret("RUSTFLUX_ADMIN_TOKEN_PREVIOUS")?;
        ensure!(
            distinct_role_tokens(
                None,
                &admin,
                admin_prev.as_deref(),
                &internal,
                internal_prev.as_deref()
            ),
            "admin and internal tokens must differ, including previous tokens"
        );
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
                    inbox_reads: Arc::new(tokio::sync::Semaphore::new(16)),
                    overview_cache: Arc::new(std::sync::RwLock::new(None)),
                },
                Auth::with_previous(&admin, admin_prev.as_deref()),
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
            internal_token_previous: internal_prev,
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
    let shutdown_control = control.clone();
    let shutdown_fut = async move {
        tokio::select! {
            _ = shutdown() => {}
            _ = spot::wait(), if monitor_spot => {}
        }
        // Gracefully transfer Raft leadership via TimeoutNow while internal RPCs are still open.
        if let Some(node) = &shutdown_control {
            node.prepare_shutdown().await;
        }
        let _ = drain.send(true);
    };

    let server_tls = if role == Role::Control
        && let Some(tls) = internal_tls.as_ref()
        && tls.is_server_enabled()
    {
        Some(tls.build_server_config()?)
    } else {
        None
    };

    tracing::info!(
        addr = %listener.local_addr()?,
        tls = server_tls.is_some(),
        "RustFlux listening"
    );
    let result = if let Some(tls_cfg) = server_tls {
        serve_tls(listener, router, tls_cfg, Box::pin(shutdown_fut)).await
    } else {
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_fut)
            .into_future()
            .await
            .map_err(anyhow::Error::from)
    };
    let _ = stop.send(true);
    if let Some(writer) = batcher {
        writer.await?;
    }
    while let Some(job) = jobs.join_next().await {
        job?;
    }
    if let Some(node) = &control {
        node.shutdown().await;
    }
    result
}

async fn serve_tls(
    listener: TcpListener,
    router: Router,
    tls_cfg: rustls::ServerConfig,
    mut shutdown: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
) -> Result<()> {
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));
    let (conn_stop_tx, conn_stop_rx) = watch::channel(false);
    let mut conns = JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(err) if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::Interrupted
                    ) => continue,
                    Err(err) => {
                        tracing::warn!(%err, "TLS accept error; backing off briefly");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let router = router.clone();
                let mut stop_rx = conn_stop_rx.clone();
                conns.spawn(async move {
                    let tls_stream = tokio::select! {
                        _ = stop_rx.changed() => return,
                        res = tokio::time::timeout(
                            Duration::from_secs(10),
                            acceptor.accept(stream),
                        ) => match res {
                            Ok(Ok(s)) => s,
                            _ => return,
                        }
                    };
                    let io = hyper_util::rt::TokioIo::new(tls_stream);
                    let svc = hyper::service::service_fn(
                        move |req: hyper::Request<hyper::body::Incoming>| {
                            let router = router.clone();
                            async move {
                                use tower::ServiceExt;
                                let req = req.map(axum::body::Body::new);
                                router.oneshot(req).await
                            }
                        },
                    );
                    let builder = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    );
                    let conn = builder.serve_connection(io, svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = conn.as_mut() => {}
                        _ = stop_rx.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    }
    let _ = conn_stop_tx.send(true);
    let drain = async { while conns.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(Duration::from_secs(5), drain).await;
    Ok(())
}

fn run_meta_cli() -> Result<()> {
    let args: Vec<String> = env::args().skip(2).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        bail!(
            "usage: rustflux meta <inspect|verify|force-new-cluster> --dir <path> [--node-id <id> --url <url>]"
        );
    };
    let flag = |name: &str| -> Option<String> {
        args.windows(2)
            .find(|pair| pair[0] == name)
            .map(|pair| pair[1].clone())
    };
    let dir = PathBuf::from(
        flag("--dir")
            .or_else(|| env::var("RUSTFLUX_META_DIR").ok())
            .context("--dir <path> or RUSTFLUX_META_DIR is required")?,
    );
    match cmd {
        "inspect" => {
            let report = control_plane::inspect_dir(&dir)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        "verify" => {
            let report = control_plane::verify_dir(&dir)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        "force-new-cluster" => {
            let node_id: u64 = flag("--node-id")
                .context("--node-id <id> is required for force-new-cluster")?
                .parse()
                .context("invalid --node-id")?;
            let raw_url = flag("--url").context("--url <url> is required for force-new-cluster")?;
            let url = endpoint(&raw_url)?;
            let meta = control_plane::force_new_cluster(&dir, node_id, &url)?;
            println!("{}", serde_json::to_string_pretty(&meta)?);
            Ok(())
        }
        other => bail!(
            "unknown meta subcommand '{other}' (expected inspect, verify, or force-new-cluster)"
        ),
    }
}

fn internal_tls_from_env() -> Result<Option<InternalTlsConfig>> {
    let opt_path = |k| env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from);
    let cert_path = opt_path("RUSTFLUX_INTERNAL_TLS_CERT");
    let key_path = opt_path("RUSTFLUX_INTERNAL_TLS_KEY");
    let ca_path = opt_path("RUSTFLUX_INTERNAL_TLS_CA");
    let require_client_cert =
        env::var("RUSTFLUX_INTERNAL_TLS_REQUIRE_CLIENT_CERT").as_deref() == Ok("1");
    if cert_path.is_none() && key_path.is_none() && ca_path.is_none() && !require_client_cert {
        return Ok(None);
    }
    ensure!(
        cert_path.is_some() == key_path.is_some(),
        "RUSTFLUX_INTERNAL_TLS_CERT and RUSTFLUX_INTERNAL_TLS_KEY must be set together"
    );
    ensure!(
        !require_client_cert || (cert_path.is_some() && ca_path.is_some()),
        "RUSTFLUX_INTERNAL_TLS_REQUIRE_CLIENT_CERT=1 requires CERT, KEY, and CA"
    );
    Ok(Some(InternalTlsConfig {
        cert_path,
        key_path,
        ca_path,
        require_client_cert,
    }))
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
    internal_previous: Option<&str>,
    temporary_meta: Option<&Path>,
    tls: Option<InternalTlsConfig>,
) -> Result<(Control, String)> {
    let backend = env::var("RUSTFLUX_META_BACKEND")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase());
    let pg_url = env::var("RUSTFLUX_POSTGRES_URL").ok();
    let single_native = env::var("RUSTFLUX_META_SINGLE_NODE").as_deref() == Ok("1");
    let join_mode = env::var("RUSTFLUX_META_JOIN").as_deref() == Ok("1");
    let follower_reads = env::var("RUSTFLUX_META_FOLLOWER_READS").as_deref() == Ok("1");
    let cluster_id = env::var("RUSTFLUX_META_CLUSTER_ID")
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty());
    let has_native_cfg = !meta_peers.is_empty() || single_native || join_mode;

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
                "control requires RUSTFLUX_POSTGRES_URL, or RUSTFLUX_META_PEERS / RUSTFLUX_META_SINGLE_NODE=1 / RUSTFLUX_META_JOIN=1 for native mode"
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
        role != Role::All || (meta_peers.is_empty() && !join_mode),
        "native 'all' mode is single-node; run the 'control' role for replicated metadata"
    );
    ensure!(
        role == Role::All || single_native || join_mode || meta_peers.len() > 1,
        "standalone native control requires RUSTFLUX_META_SINGLE_NODE=1"
    );
    let data_dir = temporary_meta.map(Path::to_path_buf).unwrap_or_else(|| {
        env::var_os("RUSTFLUX_META_DIR")
            .filter(|v| !v.is_empty())
            .map_or_else(|| PathBuf::from(".rustflux/meta"), PathBuf::from)
    });
    let snapshot_logs = env::var("RUSTFLUX_META_SNAPSHOT_LOGS")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()
        .context("invalid RUSTFLUX_META_SNAPSHOT_LOGS")?
        .unwrap_or(DEFAULT_SNAPSHOT_LOGS);
    let advertise_url = env::var("RUSTFLUX_META_ADVERTISE_URL")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(|v| endpoint(&v))
        .transpose()?;

    let (node_id, peers, self_url) = if join_mode {
        let id = env::var("RUSTFLUX_META_NODE_ID")
            .context("RUSTFLUX_META_JOIN=1 requires RUSTFLUX_META_NODE_ID")?
            .parse::<u64>()
            .context("invalid RUSTFLUX_META_NODE_ID")?;
        let self_url = advertise_url
            .or_else(|| meta_peers.get(&id).cloned())
            .unwrap_or_else(|| local.to_owned());
        (id, BTreeMap::new(), self_url)
    } else if meta_peers.is_empty() {
        let self_url = advertise_url.unwrap_or_else(|| local.to_owned());
        (1u64, BTreeMap::from([(1, self_url.clone())]), self_url)
    } else {
        let id = env::var("RUSTFLUX_META_NODE_ID")
            .context("multi-replica native mode requires RUSTFLUX_META_NODE_ID")?
            .parse::<u64>()
            .context("invalid RUSTFLUX_META_NODE_ID")?;
        let self_url = advertise_url
            .or_else(|| meta_peers.get(&id).cloned())
            .with_context(|| {
                format!("RUSTFLUX_META_NODE_ID {id} is absent from RUSTFLUX_META_PEERS")
            })?;
        (id, meta_peers.clone(), self_url)
    };
    let node = Control::open_native(NativeOptions {
        node_id,
        self_url: self_url.clone(),
        peers,
        cluster_id,
        join_mode,
        follower_reads,
        data_dir,
        internal_token: internal_token.to_owned(),
        internal_token_previous: internal_previous.map(str::to_owned),
        snapshot_logs,
        tls,
    })
    .await?;
    Ok((node, self_url))
}

fn secret(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("{name} is required"))?;
    validate_secret(name, &value)?;
    Ok(value)
}

fn optional_secret(name: &str) -> Result<Option<String>> {
    let Ok(value) = env::var(name) else {
        return Ok(None);
    };
    if value.is_empty() {
        return Ok(None);
    }
    validate_secret(name, &value)?;
    Ok(Some(value))
}

fn distinct_role_tokens(
    ingest: Option<&str>,
    admin: &str,
    admin_previous: Option<&str>,
    internal: &str,
    internal_previous: Option<&str>,
) -> bool {
    let internal_tokens = [Some(internal), internal_previous];
    ![ingest, Some(admin), admin_previous]
        .into_iter()
        .flatten()
        .any(|token| internal_tokens.contains(&Some(token)))
        && ingest.is_none_or(|token| token != admin && Some(token) != admin_previous)
}

fn validate_secret(name: &str, value: &str) -> Result<()> {
    ensure!(
        value.len() >= 16
            && value.len() <= 256
            && HeaderValue::from_str(value).is_ok()
            && !value.bytes().any(|byte| byte.is_ascii_whitespace()),
        "{name} must be a 16–256 byte token"
    );
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use control_plane::{Command, Pipeline, Reply, Request, Sink};

    fn generate_test_mtls_certs(dir: &Path) -> Result<InternalTlsConfig> {
        let ca_key = dir.join("ca.key");
        let ca_cert = dir.join("ca.crt");
        let node_key = dir.join("node.key");
        let node_csr = dir.join("node.csr");
        let node_cert = dir.join("node.crt");
        let ext = dir.join("ext.cnf");
        std::fs::write(
            &ext,
            "subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n",
        )?;

        let run = |args: &[&str]| -> Result<()> {
            let status = std::process::Command::new("openssl")
                .args(args)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .context("invoke openssl")?;
            ensure!(status.success(), "openssl command failed: {args:?}");
            Ok(())
        };

        run(&[
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_cert.to_str().unwrap(),
            "-days",
            "2",
            "-subj",
            "/CN=RustFluxTestCA",
        ])?;
        run(&[
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            node_key.to_str().unwrap(),
            "-out",
            node_csr.to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ])?;
        run(&[
            "x509",
            "-req",
            "-in",
            node_csr.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            node_cert.to_str().unwrap(),
            "-days",
            "2",
            "-extfile",
            ext.to_str().unwrap(),
        ])?;

        Ok(InternalTlsConfig {
            cert_path: Some(node_cert),
            key_path: Some(node_key),
            ca_path: Some(ca_cert),
            require_client_cert: true,
        })
    }

    #[tokio::test]
    async fn mtls_three_node_cluster_replicates_rejects_unauth_tls_and_verifies_on_disk()
    -> Result<()> {
        let cert_dir = tempfile::tempdir()?;
        let tls = generate_test_mtls_certs(cert_dir.path())?;
        let token = "mtls-internal-token-123456";

        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await?);
        }
        let mut peers = BTreeMap::new();
        for (i, l) in listeners.iter().enumerate() {
            peers.insert((i + 1) as u64, format!("https://{}", l.local_addr()?));
        }

        let mut dirs = Vec::new();
        let mut nodes = Vec::new();
        let mut servers = Vec::new();
        let mut stops = Vec::new();

        for (i, listener) in listeners.into_iter().enumerate() {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir()?;
            let self_url = peers[&id].clone();
            let control = Control::open_native(NativeOptions {
                node_id: id,
                self_url,
                peers: peers.clone(),
                cluster_id: Some("mtls-test-cluster".into()),
                join_mode: false,
                follower_reads: false,
                data_dir: dir.path().to_path_buf(),
                internal_token: token.into(),
                internal_token_previous: None,
                snapshot_logs: DEFAULT_SNAPSHOT_LOGS,
                tls: Some(tls.clone()),
            })
            .await?;
            let router = control.router().route_layer(middleware::from_fn_with_state(
                Auth::new(token),
                api::authorize,
            ));
            let server_tls = tls.build_server_config()?;
            let (tx, mut rx) = watch::channel(false);
            let srv = tokio::spawn(async move {
                let _ = serve_tls(
                    listener,
                    router,
                    server_tls,
                    Box::pin(async move {
                        let _ = rx.changed().await;
                    }),
                )
                .await;
            });
            dirs.push(dir);
            nodes.push(control);
            servers.push(srv);
            stops.push(tx);
        }

        // Wait for mTLS 3-node cluster to elect a leader over https://!
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let leader_idx = loop {
            if let Some(pos) = nodes.iter().position(Control::is_leader) {
                break pos;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "mTLS cluster failed to elect leader"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        // 1. A client WITHOUT the mTLS client certificate must fail TLS handshake!
        let no_mtls_tls = InternalTlsConfig {
            cert_path: None,
            key_path: None,
            ca_path: tls.ca_path.clone(),
            require_client_cert: false,
        };
        let bad_http = reqwest::Client::builder()
            .use_preconfigured_tls(no_mtls_tls.build_client_config()?)
            .build()?;
        let leader_url = peers[&((leader_idx + 1) as u64)].clone();
        let unauth_res = bad_http
            .post(format!("{leader_url}/_control"))
            .bearer_auth(token)
            .json(&Request::ClusterStatus)
            .send()
            .await;
        assert!(
            unauth_res.is_err(),
            "client without mTLS certificate must be rejected at TLS handshake"
        );

        // 2. Authenticated mTLS client commits writes over HTTPS across all 3 peers.
        let mtls_http = reqwest::Client::builder()
            .use_preconfigured_tls(tls.build_client_config()?)
            .build()?;
        let client = Client::new(mtls_http, peers.values().cloned().collect(), token.into());
        let reply = client
            .write(Command::Configure {
                stream: "mtls_stream".into(),
                pipeline: Box::new(Pipeline {
                    shards: 1,
                    parallelism: 1,
                    autoscale: false,
                    idle_suspend_ms: None,
                    max_backlog_bytes: 1024 * 1024,
                    window_budget: Default::default(),
                    max_state_bytes: control_plane::default_state_bytes(),
                    raw: Some(Sink::Object {
                        prefix: "raw".into(),
                    }),
                    compute: None,
                }),
                now: None,
                check_pending_routes: true,
            })
            .await?;
        assert!(matches!(reply, Reply::Pipeline(v) if v.is_ok()));

        // 3. Graceful prepare_shutdown transfers leadership via TimeoutNow over mTLS!
        nodes[leader_idx].prepare_shutdown().await;
        let _ = stops[leader_idx].send(true);
        nodes[leader_idx].shutdown().await;

        // Shut down remaining nodes and verify on-disk integrity via offline inspect/verify APIs.
        for i in 0..3 {
            let _ = stops[i].send(true);
            nodes[i].shutdown().await;
        }
        for srv in servers {
            let _ = srv.await;
        }
        for (i, dir) in dirs.iter().enumerate() {
            let insp = control_plane::inspect_dir(dir.path())?;
            assert_eq!(insp.cluster_id.as_deref(), Some("mtls-test-cluster"));
            assert_eq!(insp.node_id, Some((i + 1) as u64));
            let verify = control_plane::verify_dir(dir.path())?;
            assert!(verify.wal_entries_verified >= 1);
        }
        Ok(())
    }

    /// Property B17 (CE-10 / Invariant I17): `ca_path` with `require_client_cert = false` must
    /// configure one-way TLS (accepting clients without client cert), whereas `true` enforces mTLS.
    #[tokio::test]
    async fn prop_b17_tls_require_client_cert_flag_respected() -> Result<()> {
        let cert_dir = tempfile::tempdir()?;
        let mtls = generate_test_mtls_certs(cert_dir.path())?;
        let one_way_server = InternalTlsConfig {
            cert_path: mtls.cert_path.clone(),
            key_path: mtls.key_path.clone(),
            ca_path: mtls.ca_path.clone(),
            require_client_cert: false,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("https://{}", listener.local_addr()?);
        let (tx, mut rx) = watch::channel(false);
        let router = Router::new().route("/ping", get(|| async { StatusCode::NO_CONTENT }));
        let server_cfg = one_way_server.build_server_config()?;
        let srv = tokio::spawn(async move {
            let _ = serve_tls(
                listener,
                router,
                server_cfg,
                Box::pin(async move {
                    let _ = rx.changed().await;
                }),
            )
            .await;
        });

        // Client trusts CA but presents NO client certificate -> MUST succeed when require_client_cert=false!
        let client_no_cert = InternalTlsConfig {
            cert_path: None,
            key_path: None,
            ca_path: mtls.ca_path.clone(),
            require_client_cert: false,
        };
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(client_no_cert.build_client_config()?)
            .build()?;
        let resp = http.get(format!("{url}/ping")).send().await?;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        let _ = tx.send(true);
        let _ = srv.await;
        Ok(())
    }
}
