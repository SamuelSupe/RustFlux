use std::sync::{Arc, Mutex};

use anyhow::Result;
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, OriginalUri, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

use super::{Client, Duration, Instant, SocketAddr};

const FALLING_BEHIND: u64 = 3;
const INTERRUPT_OFFSET: u64 = 2 * 1024 * 1024;
const SLOW_OFFSET: u64 = INTERRUPT_OFFSET + 1024 * 1024;

#[derive(Clone, Debug)]
pub(super) struct Cut {
    pub offset: u64,
    pub index: u64,
    pub at: Instant,
}

#[derive(Clone, Debug)]
pub(super) struct Installed {
    pub index: u64,
    pub bytes: u64,
    pub at: Instant,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Transfer {
    armed: bool,
    last_chunk: Option<(String, u64)>,
    restrict_election: bool,
    pub follower_commit: u64,
    pub cut: Option<Cut>,
    pub recovered_at: Option<Instant>,
    pub resumed: Option<(u64, Instant)>,
    pub slow_chunk_acked: bool,
    pub installed: Option<Installed>,
    pub tail_index: Option<u64>,
    pub caught_up: Option<Instant>,
}

pub(super) struct Links {
    pub addrs: Vec<SocketAddr>,
    trace: Arc<Mutex<Transfer>>,
    closed: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Links {
    pub async fn bind(targets: &[SocketAddr], tail_key: &str) -> Result<Self> {
        let (closed, _) = watch::channel(false);
        let trace = Arc::new(Mutex::new(Transfer::default()));
        let client = Client::builder().timeout(Duration::from_secs(4)).build()?;
        let tail_key: Arc<str> = Arc::from(tail_key);
        let mut addrs = Vec::new();
        let mut tasks = Vec::new();
        for (index, address) in targets.iter().enumerate() {
            let id = index as u64 + 1;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let proxy_addr = listener.local_addr()?;
            let app = Router::new()
                .route("/_raft/{*rpc}", post(forward))
                .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
                .with_state(Forwarder {
                    id,
                    address: *address,
                    client: client.clone(),
                    trace: trace.clone(),
                    closed: closed.clone(),
                    tail_key: tail_key.clone(),
                });
            tasks.push(tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            }));
            if id == FALLING_BEHIND {
                let gate = TcpListener::bind("127.0.0.1:0").await?;
                addrs.push(gate.local_addr()?);
                tasks.push(tokio::spawn(tcp_gate(gate, proxy_addr, closed.clone())));
            } else {
                addrs.push(proxy_addr);
            }
        }
        Ok(Self {
            addrs,
            trace,
            closed,
            tasks,
        })
    }

    pub fn trace(&self) -> Transfer {
        self.trace.lock().unwrap().clone()
    }

    pub fn arm(&self) {
        self.trace.lock().unwrap().armed = true;
    }

    pub fn reconnect(&self) {
        self.trace.lock().unwrap().recovered_at = Some(Instant::now());
        self.closed.send_replace(false);
    }

    pub fn let_recovered_node_stand_for_election(&self) {
        self.trace.lock().unwrap().restrict_election = true;
    }
}

impl Drop for Links {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn tcp_gate(listener: TcpListener, proxy: SocketAddr, closed: watch::Sender<bool>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((mut inbound, _)) = accepted else { break };
                let mut gate = closed.subscribe();
                if *gate.borrow() { continue; }
                connections.spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(proxy).await else { return; };
                    tokio::select! {
                        biased;
                        _ = gate.changed() => {}
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    }
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

#[derive(Clone)]
struct Forwarder {
    id: u64,
    address: SocketAddr,
    client: Client,
    trace: Arc<Mutex<Transfer>>,
    closed: watch::Sender<bool>,
    tail_key: Arc<str>,
}

#[derive(Deserialize, PartialEq, Eq)]
struct Vote {
    leader_id: Leader,
}

#[derive(Deserialize, PartialEq, Eq)]
struct Leader {
    term: u64,
    node_id: u64,
}

#[derive(Deserialize)]
struct LogIndex {
    index: u64,
}

#[derive(Deserialize)]
struct Snapshot {
    snapshot_id: String,
    last_log_id: Option<LogIndex>,
}

#[derive(Deserialize)]
struct Entry {
    log_id: LogIndex,
    payload: serde_json::Value,
}

#[derive(Deserialize)]
struct Message {
    vote: Vote,
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    done: bool,
    #[serde(default)]
    data: Vec<u8>,
    meta: Option<Snapshot>,
    prev_log_id: Option<LogIndex>,
    leader_commit: Option<LogIndex>,
    #[serde(default)]
    entries: Vec<Entry>,
}

async fn forward(
    State(relay): State<Forwarder>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(message) = serde_json::from_slice::<Message>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let route = uri.path();
    let source = message.vote.leader_id.node_id;
    if (*relay.closed.borrow() && (source == FALLING_BEHIND || relay.id == FALLING_BEHIND))
        || (route == "/_raft/vote"
            && source != FALLING_BEHIND
            && relay.trace.lock().unwrap().restrict_election)
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if relay.id == FALLING_BEHIND
        && let Some(meta) = &message.meta
    {
        let cut = {
            let mut trace = relay.trace.lock().unwrap();
            if trace.armed
                && trace.cut.is_none()
                && !message.done
                && message.offset >= INTERRUPT_OFFSET
                && trace.last_chunk.as_ref().is_some_and(|(snapshot, offset)| {
                    snapshot == &meta.snapshot_id && *offset == message.offset
                })
                && let Some(index) = &meta.last_log_id
            {
                trace.cut = Some(Cut {
                    offset: message.offset,
                    index: index.index,
                    at: Instant::now(),
                });
                relay.closed.send_replace(true);
                true
            } else {
                false
            }
        };
        if cut {
            // Closing the gate cancels the actual TCP streams without acknowledging this chunk.
            let _ = relay.closed.subscribe().wait_for(|closed| !*closed).await;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if message.offset == SLOW_OFFSET && relay.trace.lock().unwrap().recovered_at.is_some() {
            // Delay every retry of this offset so restarting the stream cannot bypass the stall.
            tokio::time::sleep(Duration::from_millis(350)).await;
        }
    }
    let mut request = relay
        .client
        .post(format!("http://{}{route}", relay.address))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body);
    if message.meta.is_some() {
        // Let the actual Raft sender enforce the deadline during snapshot installation.
        request = request.timeout(Duration::from_secs(15));
    }
    if let Some(auth) = headers.get(header::AUTHORIZATION) {
        request = request.header(header::AUTHORIZATION, auth.clone());
    }
    let Ok(response) = request.send().await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let code = response.status();
    let Ok(bytes) = response.bytes().await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    if code.is_success()
        && let Ok(response) = serde_json::from_slice::<serde_json::Value>(&bytes)
    {
        observe(&relay, message, response);
    }
    (
        code,
        [(header::CONTENT_TYPE, "application/json")],
        Body::from(bytes),
    )
        .into_response()
}

fn observe(relay: &Forwarder, message: Message, response: serde_json::Value) {
    let mut trace = relay.trace.lock().unwrap();
    if let Some(meta) = message.meta {
        if relay.id != FALLING_BEHIND
            || serde_json::from_value::<Vote>(response["Ok"]["vote"].clone())
                .ok()
                .as_ref()
                != Some(&message.vote)
        {
            return;
        }
        let end = message.offset + message.data.len() as u64;
        trace.last_chunk = Some((meta.snapshot_id, end));
        if trace.recovered_at.is_some() {
            let now = Instant::now();
            trace.slow_chunk_acked |= message.offset == SLOW_OFFSET;
            trace.resumed.get_or_insert((message.offset, now));
            if message.done
                && let Some(index) = meta.last_log_id
            {
                trace.installed.get_or_insert(Installed {
                    index: index.index,
                    bytes: end,
                    at: now,
                });
            }
        }
    } else if response["Ok"] == "Success" {
        if let Some(tail) = message.entries.iter().find(|entry| {
            entry.payload["Normal"]["Commit"]["parts"]
                .as_array()
                .is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["idem"] == relay.tail_key.as_ref())
                })
        }) {
            trace.tail_index = Some(tail.log_id.index);
        }
        if relay.id == FALLING_BEHIND
            && let Some(commit) = message.leader_commit
            && let Some(matched) = message.entries.last().map_or_else(
                || message.prev_log_id.map(|entry| entry.index),
                |entry| Some(entry.log_id.index),
            )
        {
            trace.follower_commit = trace.follower_commit.max(commit.index.min(matched));
            if trace.installed.is_some()
                && trace
                    .tail_index
                    .is_some_and(|tail| trace.follower_commit >= tail)
            {
                trace.caught_up.get_or_insert_with(Instant::now);
            }
        }
    }
}
