mod api;
mod checkpoint;
mod compute;
mod gc;
mod ingest;
mod manifest;
mod payload;
mod spot;
mod ssrf;
mod storage;
mod worker;

#[cfg(feature = "raft")]
use std::collections::BTreeMap;
use std::env;
use std::net::SocketAddr;
#[cfg(feature = "raft")]
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    http::{HeaderValue, StatusCode},
    middleware,
    routing::get,
};
use control_plane::{Client, Control, Lane};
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
            _ => bail!("usage: rustflux [all|control|ingest|raw|compute|warm]"),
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
    #[cfg(feature = "raft")]
    let (urls, id, members) = {
        let id = env::var("RUSTFLUX_RAFT_ID")
            .unwrap_or_else(|_| "1".into())
            .parse::<u64>()?;
        ensure!(id > 0, "Raft node IDs must be positive");
        let members = raft_members(id, &local)?;
        ensure!(
            uses_control
                || env::var_os("RUSTFLUX_CONTROL_URLS").is_some()
                || env::var_os("RUSTFLUX_RAFT_MEMBERS").is_some(),
            "data-plane roles require RUSTFLUX_CONTROL_URLS or RUSTFLUX_RAFT_MEMBERS"
        );
        let urls = match env::var("RUSTFLUX_CONTROL_URLS") {
            Ok(urls) => urls.split(',').map(endpoint).collect::<Result<Vec<_>>>()?,
            Err(_) => members.values().cloned().collect(),
        };
        (urls, id, members)
    };
    #[cfg(not(feature = "raft"))]
    let urls = match env::var("RUSTFLUX_CONTROL_URLS") {
        Ok(urls) => urls.split(',').map(endpoint).collect::<Result<Vec<_>>>()?,
        Err(_) if uses_control => vec![local.clone()],
        Err(_) => bail!("data-plane roles require RUSTFLUX_CONTROL_URLS"),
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
        .build()?;
    let sink_http = ssrf::sink_client()?;
    let mut blocked_urls = urls.clone();
    #[cfg(not(feature = "raft"))]
    blocked_urls.push(local.clone());
    #[cfg(feature = "raft")]
    blocked_urls.extend(members.values().cloned());
    let blocked_authorities = std::sync::Arc::new(ssrf::authorities(&blocked_urls));
    let mut client = Client::new(http.clone(), urls, internal.clone());
    let store = storage::from_env()?;
    let restore_mode = env::var("RUSTFLUX_RESTORE_MODE").as_deref() == Ok("1");
    if env::var("RUSTFLUX_STORAGE").as_deref() == Ok("memory") {
        #[cfg(feature = "raft")]
        ensure!(
            role == Role::All && members.len() == 1,
            "memory mode requires single-node all role"
        );
        #[cfg(not(feature = "raft"))]
        bail!("the PostgreSQL backend requires persistent S3-compatible object storage");
    }
    let runtime = compute::runtime()?;

    let mut router = Router::new().route("/healthz", get(|| async { StatusCode::NO_CONTENT }));
    let mut control = None;
    if uses_control {
        #[cfg(feature = "raft")]
        let node = {
            ensure!(
                members.contains_key(&id),
                "local ID is absent from Raft membership"
            );
            let path = PathBuf::from(
                env::var("RUSTFLUX_RAFT_DB").unwrap_or_else(|_| ".rustflux/control.redb".into()),
            );
            if let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            let node = Control::open(&path, id, internal.clone(), http.clone()).await?;
            client.use_local(members[&id].clone(), node.clone());
            if env::var("RUSTFLUX_RAFT_BOOTSTRAP").as_deref() == Ok("1")
                || (role == Role::All && env::var("RUSTFLUX_RAFT_MEMBERS").is_err())
            {
                node.bootstrap(members).await?;
            }
            node
        };
        #[cfg(not(feature = "raft"))]
        let node = {
            let url = env::var("RUSTFLUX_POSTGRES_URL")
                .context("control requires RUSTFLUX_POSTGRES_URL")?;
            let node = Control::open_postgres(&url).await?;
            client.use_local(local.clone(), node.clone());
            node
        };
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
        #[cfg(not(feature = "raft"))]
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
        let (ingest, writer) = ingest::Ingest::channel(client.clone(), store.clone());
        router = router.merge(api::router(
            Api {
                control: client.clone(),
                runtime: runtime.clone(),
                ingest: Some(ingest),
                store: store.clone(),
                restore_mode,
                blocked_authorities,
                inbox_reads: std::sync::Arc::new(tokio::sync::Semaphore::new(16)),
            },
            Auth::new(&token),
            Auth::new(&admin),
            Auth::new(&internal),
        ));
        batcher = Some(tokio::spawn(writer.run()));
    }

    let (stop, watch) = watch::channel(false);
    let mut jobs = JoinSet::new();
    if let Some(node) = &control {
        jobs.spawn(node.clone().reconcile(watch.clone()));
        jobs.spawn(manifest::run(
            node.clone(),
            client.clone(),
            store.clone(),
            watch.clone(),
        ));
        jobs.spawn(gc::run(
            node.clone(),
            client.clone(),
            store.clone(),
            watch.clone(),
        ));
        if !restore_mode {
            jobs.spawn(gc::sweep(
                node.clone(),
                client.clone(),
                store.clone(),
                watch.clone(),
            ));
        }
    }
    let worker = worker::Worker {
        control: client,
        store,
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
    #[cfg(feature = "raft")]
    let result = if let Some(node) = &control {
        tokio::select! {
            result = server => result,
            failure = node.wait_for_failure() => {
                let _ = stop.send(true);
                if let Err(error) = node.close().await {
                    tracing::warn!(%error, "could not flush terminated Raft node");
                }
                return Err(failure.context("local Raft node stopped"));
            }
        }
    } else {
        server.await
    };
    #[cfg(not(feature = "raft"))]
    let result = server.await;
    let _ = stop.send(true);
    if let Some(writer) = batcher {
        writer.await?;
    }
    while let Some(job) = jobs.join_next().await {
        job?;
    }
    #[cfg(feature = "raft")]
    if let Some(control) = control {
        control.close().await?;
    }
    Ok(result?)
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

#[cfg(feature = "raft")]
fn raft_members(id: u64, local: &str) -> Result<BTreeMap<u64, String>> {
    let Ok(raw) = env::var("RUSTFLUX_RAFT_MEMBERS") else {
        return Ok(BTreeMap::from([(id, local.to_owned())]));
    };
    let mut members = BTreeMap::new();
    for pair in raw.split(',') {
        let (node, url) = pair
            .split_once('=')
            .context("Raft membership must use id=url pairs")?;
        let node: u64 = node.trim().parse()?;
        let url = endpoint(url)?;
        ensure!(
            node > 0
                && !members.values().any(|candidate| candidate == &url)
                && members.insert(node, url).is_none(),
            "duplicate or invalid Raft member"
        );
    }
    Ok(members)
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
