//! A node's real responders, called in process: the [`BigSyncRpcClient`] a `PeerDriver` runs
//! against in tests and benches, with no transport between them.
//!
//! [`InProcessServer`] is the serving half of one node: its part store, the [`RpcResponder`]
//! (summaries and buckets) and the [`ReplayServer`] (replay sessions), which is what
//! `big_automata_rpc` binds onto a connection. [`InProcessClient`] is one driver's connection
//! to it, asking as one `reader` principal. Both are the same code a networked node runs, so a
//! test through them exercises the real responders; what they leave out is only the codec and
//! the socket. A client reaches its server through a `reach` function, which is where a test
//! injects what a network does: a node that is down, or a call that fails in transit.

use std::sync::Arc;
use std::sync::Mutex;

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

use super::BigSyncRpcClient;
use super::BigSyncRpcResult;
use super::responder::RpcResponder;
use crate::kit::Clock;
use crate::long_poll::Timer;
use crate::part_store::PartStoreHost;
use crate::replay::responder::Responder;
use crate::replay::server::ReplayServer;

/// One node's serving half over `store`, which holds the namespaces it serves. A replay
/// [`Responder`] and an [`RpcResponder`] are built for each call from the serving handle of the
/// namespace the request names and the timer, as `big_automata_rpc` does per request.
pub struct InProcessServer<S, T> {
    store: S,
    timer: T,
    /// The replay server's sessions: the sans-IO machine, shared by every client call that reaches
    /// this server (many drivers' calls arrive on their own tasks, as a real server's requests
    /// do), so it is reached through `&self`. Each call locks it for one machine step with no
    /// await inside (`update`, `resolve_round`), so a `std` mutex; a production server
    /// (`big_automata_rpc`) keeps the same machine per connection instead. This is the
    /// in-process stand-in for tests and benches.
    server: Mutex<ReplayServer>,
}

impl<S, T> InProcessServer<S, T>
where
    S: PartStoreHost,
{
    /// Serve `store`, with `timer` for the replay responder's long-poll holds.
    pub fn new(store: S, timer: T) -> Self {
        Self {
            store,
            timer,
            server: Mutex::default(),
        }
    }
}

type Reach<S, T> = Arc<dyn Fn() -> BigSyncRpcResult<Arc<InProcessServer<S, T>>> + Send + Sync>;

/// A driver's connection to an [`InProcessServer`], asking as `reader`. Clones share the
/// server and the reach.
pub struct InProcessClient<S, T> {
    reach: Reach<S, T>,
    reader: PeerKey,
    clock: Clock,
}

impl<S, T> Clone for InProcessClient<S, T> {
    fn clone(&self) -> Self {
        Self {
            reach: Arc::clone(&self.reach),
            reader: self.reader.clone(),
            clock: Arc::clone(&self.clock),
        }
    }
}

impl<S, T> InProcessClient<S, T> {
    /// A connection to `server` that never fails. `clock` is the replay server's notion of now.
    pub fn new(server: Arc<InProcessServer<S, T>>, reader: PeerKey, clock: Clock) -> Self
    where
        S: Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        Self::through(move || Ok(Arc::clone(&server)), reader, clock)
    }

    /// A connection that asks `reach` for the server on every call, so the call can fail as a
    /// transport failure (`Err`) or reach another server than the last one (a restarted node).
    pub fn through(
        reach: impl Fn() -> BigSyncRpcResult<Arc<InProcessServer<S, T>>> + Send + Sync + 'static,
        reader: PeerKey,
        clock: Clock,
    ) -> Self {
        Self {
            reach: Arc::new(reach),
            reader,
            clock,
        }
    }
}

impl<S, T> BigSyncRpcClient for InProcessClient<S, T>
where
    S: PartStoreHost,
    T: Timer + Clone,
{
    async fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>> {
        let server = (self.reach)()?;
        Ok(RpcResponder::new(server.store.serve(&req.namespace))
            .part_summaries(&self.reader, req)
            .await
            .expect("store"))
    }

    async fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BigSyncRpcResult<Result<SessionUpdated, SessionError>> {
        let server = (self.reach)()?;
        let mut responder =
            Responder::new(server.store.serve(&req.namespace), server.timer.clone());
        let admits = responder
            .admission(&self.reader, &req)
            .await
            .expect("store");
        Ok(server.server.lock().expect("server lock").update(
            &self.reader,
            &req,
            (self.clock)(),
            admits,
        ))
    }

    async fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BigSyncRpcResult<Result<SessionPage, SessionError>> {
        let server = (self.reach)()?;
        let mut responder =
            Responder::new(server.store.serve(&req.namespace), server.timer.clone());
        Ok(responder
            .page(&self.reader, |round| {
                server.server.lock().expect("server lock").resolve_round(
                    &self.reader,
                    &req,
                    (self.clock)(),
                    round,
                )
            })
            .await
            .expect("store")
            .cloned())
    }

    async fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BigSyncRpcResult<Result<(), SessionError>> {
        let server = (self.reach)()?;
        server
            .server
            .lock()
            .expect("server lock")
            .close(&self.reader, &req);
        Ok(Ok(()))
    }

    async fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>> {
        let server = (self.reach)()?;
        Ok(RpcResponder::new(server.store.serve(&req.namespace))
            .changed_buckets(&self.reader, req)
            .await
            .expect("store"))
    }

    async fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>> {
        let server = (self.reach)()?;
        Ok(RpcResponder::new(server.store.serve(&req.namespace))
            .leaf_buckets(&self.reader, req)
            .await
            .expect("store"))
    }
}
