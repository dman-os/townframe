//! In-process link between two [`ServingNode`]s for multi-hive tests in downstream crates.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::long_poll::RuntimeTimer;
use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::in_process::InProcessClient;
use big_automata::sync::rpc::in_process::InProcessServer;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::replay::CloseSession;
use big_automata_rpc_core::replay::PageSession;
use big_automata_rpc_core::replay::SessionError;
use big_automata_rpc_core::replay::SessionPage;
use big_automata_rpc_core::replay::SessionUpdated;
use big_automata_rpc_core::replay::UpdateSession;
use big_automata_rpc_core::sync_rpc::bucket::BucketsError;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsResponse;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsResponse;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesError;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesResponse;
use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;
use subduction_core::transport::Transport;

use super::Connection;
use super::PeerRpc;
use super::ServingNode;

static NEXT_CHANNEL_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
struct MemTransport {
    id: u64,
    tx: async_channel::Sender<Vec<u8>>,
    rx: async_channel::Receiver<Vec<u8>>,
}

impl PartialEq for MemTransport {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

#[derive(Debug, thiserror::Error)]
#[error("in-memory transport closed")]
struct MemClosed;

impl MemTransport {
    fn pair() -> (Self, Self) {
        let base = NEXT_CHANNEL_ID.fetch_add(2, Ordering::Relaxed);
        let (a_tx, b_rx) = async_channel::unbounded();
        let (b_tx, a_rx) = async_channel::unbounded();
        (
            Self {
                id: base,
                tx: a_tx,
                rx: a_rx,
            },
            Self {
                id: base + 1,
                tx: b_tx,
                rx: b_rx,
            },
        )
    }
}

impl Transport<Sendable> for MemTransport {
    type SendError = MemClosed;
    type RecvError = MemClosed;
    type DisconnectionError = std::convert::Infallible;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), MemClosed>> {
        let payload = bytes.to_vec();
        async move { self.tx.send(payload).await.map_err(|_| MemClosed) }.boxed()
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, MemClosed>> {
        async move { self.rx.recv().await.map_err(|_| MemClosed) }.boxed()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), std::convert::Infallible>> {
        async move {
            self.tx.close();
            self.rx.close();
            Ok(())
        }
        .boxed()
    }
}

struct InProcessPeerRpc<D: SqliteDb>(
    InProcessClient<big_automata_sqlite::SqlitePartStore<D>, RuntimeTimer>,
);

impl<D: SqliteDb> InProcessPeerRpc<D> {
    fn to(served: &ServingNode<D>, reader: Identifier) -> Self {
        Self(InProcessClient::new(
            Arc::new(InProcessServer::new(served.part_store(), RuntimeTimer)),
            PeerKey::new(&reader.to_bytes()),
            served.clock(),
        ))
    }
}

impl<D: SqliteDb> PeerRpc for InProcessPeerRpc<D> {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>> {
        self.0.part_summaries(req).boxed()
    }

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        self.0.update_replay_session(req).boxed()
    }

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        self.0.page_replay_session(req).boxed()
    }

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        self.0.close_replay_session(req).boxed()
    }

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        self.0.get_changed_buckets(req).boxed()
    }

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        self.0.leaf_buckets(req).boxed()
    }
}

/// Introduce and link two [`ServingNode`]s over an in-process transport and part-store RPC,
/// returning `(dialer_conn, acceptor_conn)`.
pub async fn connect_in_memory<D: SqliteDb>(
    dialer: &ServingNode<D>,
    acceptor: &ServingNode<D>,
) -> (Connection, Connection) {
    let dialer_id = Identifier::from(dialer.individual());
    let acceptor_id = Identifier::from(acceptor.individual());

    dialer
        .hive()
        .receive_keyhive_contact_card(dialer.individual(), acceptor.contact_card())
        .await
        .expect("dialer takes acceptor's contact card");
    acceptor
        .hive()
        .receive_keyhive_contact_card(acceptor.individual(), dialer.contact_card())
        .await
        .expect("acceptor takes dialer's contact card");

    dialer.hive().index_group_parts(&[acceptor_id]).await;
    acceptor.hive().index_group_parts(&[dialer_id]).await;
    dialer.hive().group_parts_ready().await;
    acceptor.hive().group_parts_ready().await;

    let (ours, theirs) = MemTransport::pair();
    let admission = acceptor.admit().expect("acceptor admits in-memory peer");
    let (dialed, accepted) = futures::future::join(
        dialer.connect(ours, InProcessPeerRpc::to(acceptor, dialer_id), acceptor_id),
        acceptor.accept(admission, theirs, InProcessPeerRpc::to(dialer, acceptor_id)),
    )
    .await;
    (
        dialed.expect("in-memory dial succeeds"),
        accepted.expect("in-memory accept succeeds"),
    )
}
