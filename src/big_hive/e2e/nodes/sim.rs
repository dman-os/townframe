//! The deterministic simulation of two hives: the existing e2e fixture ([`Node`], [`Pair`]) run
//! on a [`sim_rs`] world. Time is virtual (a paused single-thread runtime), every draw of
//! entropy is a seeded stream, SQLite runs inline on the polling thread, the two hives talk over
//! a simulated link that carries the subduction byte stream and the content RPC both, and
//! everything the drivers feed their machines is recorded as a semantic trace. Two runs of one
//! seed must record one trace ([`assert_replays`](sim_rs::assert_replays)).
//!
//! The pieces that are not generic (they name hive types) live here; the world, the link, the
//! clocks and the recorder are `sim_rs`'s.
//!
//! # What the trace holds
//!
//! The Hub's, the Documents' and the keyhive driver's inputs, commands and outcomes
//! ([`Observer`]), and what a [`BigDocHandle`](crate::BigDocHandle) told its caller. It holds no
//! wire bytes (nonces and request ids from inside subduction are not seeded) and no instant that
//! is not relative to the world's start.

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use sim_rs::Link;
use sim_rs::Pipe;
use sim_rs::Recorder;
use sim_rs::World;
use sim_rs::link::Cut;
use sim_rs::link::Latency;
use sqlite_rs::Execution;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;
use subduction_core::transport::Transport;

use big_automata::replay::wire::CloseSession;
use big_automata::replay::wire::PageSession;
use big_automata::replay::wire::SessionError;
use big_automata::replay::wire::SessionPage;
use big_automata::replay::wire::SessionUpdated;
use big_automata::replay::wire::UpdateSession;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::RpcError;
use big_automata::sync::rpc::bucket::BucketsError;
use big_automata::sync::rpc::bucket::GetChangedBucketsRequest;
use big_automata::sync::rpc::bucket::GetChangedBucketsResponse;
use big_automata::sync::rpc::bucket::LeafBucketsRequest;
use big_automata::sync::rpc::bucket::LeafBucketsResponse;
use big_automata::sync::rpc::summary::PartSummariesError;
use big_automata::sync::rpc::summary::PartSummariesRequest;
use big_automata::sync::rpc::summary::PartSummariesResponse;

use super::super::hub_keyhive::Env;
use super::super::hub_keyhive::TestEmbedder;
use super::super::rounds::Pair;
use super::Client;
use super::Node;
use super::introduce;
use super::link_through;
use super::until;
use crate::Observe;
use crate::Observer;
use crate::PeerRpc;
use crate::WallClock;

/// What one node says into the world's trace.
struct Tap {
    recorder: Recorder,
    node: Arc<str>,
}

impl Observe for Tap {
    fn observe(&self, site: &'static str, event: &dyn Debug) {
        self.recorder.record(&self.node, site, event);
    }
}

/// The embedder of simulated node `name`: virtual time, the node's wall clock (the world's plus
/// the node's fixed skew), entropy that is a seeded stream per node, SQLite on the polling
/// thread over a temp file, and the world's trace as its observer.
pub(super) async fn embedder(world: &World, name: &str) -> Arc<TestEmbedder> {
    let node: Arc<str> = name.into();
    let streams = world.streams.fork(name);
    let clock = world.clock;
    let skew = world.skew(name);
    let draws = Arc::new(AtomicU64::new(0));
    let rngs = streams.fork("rng");
    // `Inline`: no worker threads, so nothing wakes the runtime from outside and a statement's
    // completion is not a race against the schedule
    let sqlite = SqliteRuntime::new(RuntimeConfig {
        execution: Execution::Inline,
        ..RuntimeConfig::default()
    });
    TestEmbedder::on(
        sqlite.ephemeral(&[]).expect("an ephemeral database"),
        Env {
            clock: Arc::new(move || clock.now()),
            wall: WallClock::new(move || clock.wall(skew)),
            // one stream per draw, numbered, so the draws of one node are a function of how many
            // came before and of nothing a neighbour did
            rng: Box::new({
                let (recorder, node) = (world.trace.clone(), Arc::clone(&node));
                move || {
                    let draw = draws.fetch_add(1, Ordering::Relaxed);
                    recorder.record(&node, "rng.draw", &draw);
                    rngs.fork(draw.to_le_bytes()).rng()
                }
            }),
            observer: Observer::new(Tap {
                recorder: world.trace.clone(),
                node,
            }),
        },
    )
    .await
}

/// A [`Pipe`] as the byte transport of a connection.
#[derive(Clone, PartialEq)]
pub(super) struct SimTransport(Pipe);

impl Transport<Sendable> for SimTransport {
    type SendError = Cut;
    type RecvError = Cut;
    type DisconnectionError = std::convert::Infallible;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), Cut>> {
        let sent = self.0.send(bytes);
        async move { sent }.boxed()
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, Cut>> {
        self.0.recv().boxed()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), std::convert::Infallible>> {
        self.0.close();
        async { Ok(()) }.boxed()
    }
}

/// The content RPC of one direction of a connection, carried over the same [`Link`] as its
/// transport: a cut link fails a call the way a dead connection does.
pub(super) struct SimRpc {
    inner: Client,
    link: Link,
}

impl SimRpc {
    /// A call across the link; a cut is the transport error of the call.
    async fn cross<T>(
        &self,
        call: impl Future<Output = BigSyncRpcResult<T>>,
    ) -> BigSyncRpcResult<T> {
        self.link
            .cross(call)
            .await
            .map_err(|cut| RpcError::TransportError(cut.to_string()))?
    }
}

impl PeerRpc for SimRpc {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>> {
        self.cross(self.inner.part_summaries(req)).boxed()
    }

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        self.cross(self.inner.update_replay_session(req)).boxed()
    }

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        self.cross(self.inner.page_replay_session(req)).boxed()
    }

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        self.cross(self.inner.close_replay_session(req)).boxed()
    }

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        self.cross(self.inner.get_changed_buckets(req)).boxed()
    }

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        self.cross(self.inner.leaf_buckets(req)).boxed()
    }
}

impl Pair {
    /// Two simulated nodes (`a` and `b`), each on its own embedder of `world`, that know each
    /// other's introductions.
    pub(super) async fn open_sim(world: &World) -> Self {
        let config = Node::config();
        let a = Node::open_on(embedder(world, "a").await, 1, config.clone()).await;
        let b = Node::open_on(embedder(world, "b").await, 2, config).await;
        introduce(&a, &b).await;
        Self { a, b }
    }

    /// `a` dials `b` over `link`: its byte stream and both directions of the content RPC.
    pub(super) async fn connect_over(&self, link: &Link) {
        let (ours, theirs) = link.pipe();
        link_through(
            &self.a,
            &self.b,
            SimTransport(ours),
            SimTransport(theirs),
            |client| SimRpc {
                inner: client,
                link: link.clone(),
            },
        )
        .await;
    }
}

/// A link with the latency of a nearby host: the zero-fault network of the first scenario.
pub(super) fn quiet_link(world: &World) -> Link {
    Link::new(
        world.streams.fork("link"),
        Latency {
            base: std::time::Duration::from_millis(2),
            jitter: std::time::Duration::from_millis(3),
        },
    )
}

/// `rounds`'s first scenario, on the simulated network: a grant on one hive is learned by its
/// peer with no round asked for.
async fn a_grant_is_learned(world: World) {
    let pair = Pair::open_sim(&world).await;
    let link = quiet_link(&world);
    pair.connect_over(&link).await;
    pair.a_grants_b_and_b_learns_it().await;
    pair.close().await;
}

/// The same scenario with the link cut and healed once: both hives end the session, connect
/// again, and keep learning.
async fn a_lost_connection_is_made_again(world: World) {
    let pair = Pair::open_sim(&world).await;
    let link = quiet_link(&world);
    pair.connect_over(&link).await;
    pair.a_grants_b_and_b_learns_it().await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.node().has_session(b) && pair.b.node().has_session(a));

    link.cut();
    until("both hives end the session", async || {
        !pair.a.node().has_session(b) && !pair.b.node().has_session(a)
    })
    .await;
    link.heal();

    pair.connect_over(&link).await;
    pair.a_grants_b_and_b_learns_it().await;
    pair.close().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A hive opens on a simulated embedder in a simulated world, and the world's clocks and
    /// streams are what it reads.
    #[test]
    fn a_hive_opens_in_a_simulated_world() {
        sim_rs::run(1, |world| async move {
            let embedder = embedder(&world, "a").await;
            let first = crate::Embedder::rng(&*embedder);
            let second = crate::Embedder::rng(&*embedder);
            assert_ne!(first, second, "each draw is a stream of its own");
            assert_eq!(
                subduction_ephemeral::clock::Clock::now(&crate::Embedder::wall(&*embedder))
                    .as_secs(),
                world.clock.wall(world.skew("a")),
                "the node's wall clock is the world's plus its skew"
            );
            let node = Node::open_on(embedder, 1, Node::config()).await;
            node.shutdown().await;
        });
    }

    #[test]
    fn a_grant_is_learned_on_the_simulated_network() {
        sim_rs::run(7, a_grant_is_learned);
    }

    #[test]
    fn a_lost_connection_is_made_again_on_the_simulated_network() {
        sim_rs::run(7, a_lost_connection_is_made_again);
    }

    /// Two runs of a seed, in one process, are one run: each seed's trace is compared with a
    /// second run's, and every seed must have its own trace (a trace the seed does not move
    /// would pass this trivially).
    #[test]
    fn long_test_a_hundred_seeds_each_replay_the_grant() {
        sweep(a_grant_is_learned);
    }

    /// The same over a link that is cut and made again.
    #[test]
    fn long_test_a_hundred_seeds_each_replay_a_lost_connection() {
        sweep(a_lost_connection_is_made_again);
    }

    /// 100 seeds, two runs each. Its time is real time: the runs' virtual time is free (the
    /// paused clock jumps), so it is SQLite and the machines' work that a run costs.
    fn sweep<F: Future<Output = ()>>(scenario: impl Fn(World) -> F) {
        let began = std::time::Instant::now();
        let hashes: std::collections::HashSet<_> = (0..100)
            .map(|seed| sim_rs::assert_replays(seed, &scenario))
            .collect();
        eprintln!("200 runs in {:?}", began.elapsed());
        assert!(hashes.len() > 50, "seeds make different runs");
    }
}
