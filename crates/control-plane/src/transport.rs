use std::time::Duration;

use openraft::BasicNode;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::Config;

type RpcError<E = openraft::error::Infallible> = RPCError<u64, BasicNode, RaftError<u64, E>>;

#[derive(Clone)]
pub(crate) struct Network {
    pub client: reqwest::Client,
    pub token: String,
}

pub(crate) struct Peer {
    network: Network,
    id: u64,
    node: BasicNode,
}

impl RaftNetworkFactory<Config> for Network {
    type Network = Peer;

    async fn new_client(&mut self, id: u64, node: &BasicNode) -> Peer {
        Peer {
            network: self.clone(),
            id,
            node: node.clone(),
        }
    }
}

impl Peer {
    async fn send<T, R, E>(&self, path: &str, data: &T, timeout: Duration) -> Result<R, RpcError<E>>
    where
        T: Serialize,
        R: DeserializeOwned,
        E: DeserializeOwned + std::error::Error,
    {
        let response = self
            .network
            .client
            .post(format!("{}/_raft/{path}", self.node.addr))
            .bearer_auth(&self.network.token)
            .timeout(timeout)
            .json(data)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|err| RPCError::Unreachable(Unreachable::new(&err)))?;
        let reply: Result<R, RaftError<u64, E>> = response
            .json()
            .await
            .map_err(|err| RPCError::Network(NetworkError::new(&err)))?;
        reply.map_err(|err| RPCError::RemoteError(RemoteError::new(self.id, err)))
    }
}

impl RaftNetwork<Config> for Peer {
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<Config>,
        options: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError> {
        self.send("append", &req, options.hard_ttl()).await
    }

    async fn vote(
        &mut self,
        req: VoteRequest<u64>,
        options: RPCOption,
    ) -> Result<VoteResponse<u64>, RpcError> {
        self.send("vote", &req, options.hard_ttl()).await
    }

    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<Config>,
        options: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RpcError<InstallSnapshotError>> {
        self.send("snapshot", &req, options.hard_ttl()).await
    }
}
