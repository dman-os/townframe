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
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyline::power::Power;
use sim_rs::FaultPlan;
use sim_rs::Hostility;
use sim_rs::Pipe;
use sim_rs::Recorder;
use sim_rs::SimNet;
use sim_rs::World;
use sim_rs::link::Cut;
use sim_rs::link::Latency;
use sim_rs::net::Route;
use sim_rs::net::RunningPlan;
use sqlite_rs::Execution;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;
use subduction_core::transport::Transport;

use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::RpcError;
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

use super::super::hub_keyhive::Db;
use super::super::hub_keyhive::Env;
use super::super::hub_keyhive::TestEmbedder;
use super::super::rounds::Pair;
use super::Client;
use super::Host;
use super::Node;
use super::Peer;
use super::introduce;
use super::try_link_through;
use super::until;
use crate::Config;
use crate::Connection;
use crate::Observe;
use crate::Observer;
use crate::PeerRpc;
use crate::WallClock;
use crate::facade::NetError;

mod crash;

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

thread_local! {
    /// Real time every SQLite statement of this thread's simulation takes: a determinism check slows
    /// the machine down and compares traces ([`with_statement_delay`]).
    static STATEMENT_DELAY: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

/// Run `body` with every statement of the simulations it starts on this thread taking `delay` of
/// real time. Nothing in a simulation may depend on it: its virtual time and its trace are
/// functions of the seed.
pub(in crate::e2e) fn with_statement_delay<T>(delay: Duration, body: impl FnOnce() -> T) -> T {
    let before = STATEMENT_DELAY.with(|cell| cell.replace(delay));
    let out = body();
    STATEMENT_DELAY.with(|cell| cell.set(before));
    out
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
    let first_asker = Arc::new(std::sync::OnceLock::<u64>::new());
    let rngs = streams.fork("rng");
    // `Inline`: no worker threads, so nothing wakes the runtime from outside and a statement's
    // completion is not a race against the schedule
    let sqlite = SqliteRuntime::new(RuntimeConfig {
        execution: Execution::Inline,
        statement_delay: STATEMENT_DELAY.with(std::cell::Cell::get),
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
                let first_asker = Arc::clone(&first_asker);
                let (recorder, node) = (world.trace.clone(), Arc::clone(&node));
                move || {
                    let draw = draws.fetch_add(1, Ordering::Relaxed);
                    recorder.record(&node, "rng.draw", &draw);
                    // which task asked, counted from the first one this node saw ask: two runs whose
                    // draws go to different consumers (the same numbers, a different order) differ here
                    // at the draw and not at a ciphertext thousands of events later
                    if let Some(task) = tokio::task::try_id() {
                        let task: u64 = task.to_string().parse().expect("a task id is a number");
                        let base = *first_asker.get_or_init(|| task);
                        recorder.record(&node, "rng.asker", &(task as i64 - base as i64));
                    }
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
pub(in crate::e2e) struct SimTransport(Pipe);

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

/// The content RPC of one direction of a connection, carried over the same link as its
/// transport: a cut link fails a call the way a dead connection does, a down direction stalls it
/// and a duplicating link hands the far side a request twice.
pub(in crate::e2e) struct SimRpc {
    inner: Client,
    route: Route,
    /// The caller's database: once its process has died it makes no call.
    caller: Db,
}

impl SimRpc {
    /// A call across the link; a cut is the transport error of the call. `call` makes the
    /// request's future once per delivery.
    async fn cross<T, F: Future<Output = BigSyncRpcResult<T>>>(
        &self,
        call: impl Fn() -> F,
    ) -> BigSyncRpcResult<T> {
        if self.caller.crashed() {
            futures::future::pending::<()>().await;
        }
        self.route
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
        self.cross(move || self.inner.part_summaries(req.clone()))
            .boxed()
    }

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        self.cross(move || self.inner.update_replay_session(req.clone()))
            .boxed()
    }

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        self.cross(move || self.inner.page_replay_session(req.clone()))
            .boxed()
    }

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        self.cross(move || self.inner.close_replay_session(req.clone()))
            .boxed()
    }

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        self.cross(move || self.inner.get_changed_buckets(req.clone()))
            .boxed()
    }

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        self.cross(move || self.inner.leaf_buckets(req.clone()))
            .boxed()
    }
}

/// Text no ciphertext contains by chance: what a document says that an observer of the wire
/// must never see ([`Sim::observe`]).
pub(in crate::e2e) const PLAINTEXT_MARKER: &str = "sim-plaintext-marker";

/// The world a simulated scenario builds its hives in: the seeded network (one link per pair of
/// nodes, shared by the byte stream and the content RPC between them), the fault plan that
/// perturbs it, and the observers on the wire.
pub(in crate::e2e) struct Sim {
    pub(in crate::e2e) world: World,
    net: SimNet,
    hostility: Hostility,
    plan: Option<RunningPlan>,
    /// Nodes whose links are watched for plaintext: see [`observe`](Self::observe).
    observers: std::collections::BTreeSet<Arc<str>>,
    leaks: Arc<Mutex<Vec<String>>>,
}

impl Sim {
    /// The latency of a nearby host: what a calm network costs.
    fn calm() -> Latency {
        Latency {
            base: Duration::from_millis(2),
            jitter: Duration::from_millis(3),
        }
    }

    /// A network as rough as the seed says ([`Hostility::of`]).
    pub(in crate::e2e) fn new(world: World) -> Self {
        let hostility = Hostility::of(&world.streams);
        Self::with(world, hostility)
    }

    /// A network of a chosen hostility (a scenario that is not about faults picks
    /// [`Hostility::Calm`]).
    pub(in crate::e2e) fn with(world: World, hostility: Hostility) -> Self {
        let net = SimNet::new(
            world.streams.fork("net"),
            world.trace.clone(),
            hostility.profile(Self::calm().into()),
        );
        Self {
            world,
            net,
            hostility,
            plan: None,
            observers: std::collections::BTreeSet::new(),
            leaks: Arc::default(),
        }
    }

    pub(in crate::e2e) fn hostility(&self) -> Hostility {
        self.hostility
    }

    pub(in crate::e2e) fn net(&self) -> &SimNet {
        &self.net
    }

    /// The faults of the run: drawn from the seed for every pair of `nodes`, over `horizon` of
    /// virtual time, and applied from now on.
    pub(in crate::e2e) fn start_faults(&mut self, nodes: &[Arc<str>], horizon: Duration) {
        let plan = FaultPlan::draw(
            &self.world.streams,
            nodes,
            horizon,
            Duration::from_secs(1),
            self.hostility,
        );
        self.plan = Some(self.net.run(plan));
    }

    /// Hive `index` of this world (named `n{index}`) with the individuals of `seeds`. Its keyhive
    /// instances close after a short idle, so that an individual that is not acted as is closed
    /// and opened again many times in a run.
    pub(in crate::e2e) async fn host(&self, index: usize, seeds: &[u8]) -> Host {
        let config = Config {
            keyhive: crate::keyhive_driver::Config {
                idle: Duration::from_millis(250),
                ..crate::keyhive_driver::Config::default()
            },
            ..Node::config()
        };
        Host::open_on(
            embedder(&self.world, &Self::name(index)).await,
            seeds,
            config,
        )
        .await
    }

    pub(in crate::e2e) fn name(index: usize) -> Arc<str> {
        format!("n{index}").into()
    }

    /// Watch every link of `node` for [`PLAINTEXT_MARKER`]: a relay is the party that must see
    /// ciphertext only, so a marker on a frame it carries or receives is a leak ([`leaks`](Self::leaks)).
    pub(in crate::e2e) fn observe(&mut self, node: Arc<str>) {
        self.observers.insert(node);
    }

    /// What the observers saw that they must not have.
    pub(in crate::e2e) fn leaks(&self) -> Vec<String> {
        self.leaks.lock().expect("the leaks lock").clone()
    }

    /// `dialer` (called `from`) dials `acceptor` (called `to`) over their link: a byte stream and
    /// both directions of the content RPC. Fails when the network fails the handshake.
    pub(in crate::e2e) async fn connect(
        &self,
        (from, dialer): (&str, &impl Peer),
        (to, acceptor): (&str, &impl Peer),
    ) -> Result<(Pipe, Connection, Connection), NetError> {
        let route = self.net.route(from, to);
        if let Some(watched) = [from, to]
            .into_iter()
            .find(|name| self.observers.contains(*name))
        {
            let (leaks, watched) = (Arc::clone(&self.leaks), watched.to_owned());
            route
                .link
                .set_tap(sim_rs::link::Tap(Arc::new(move |dir, frame| {
                    if frame
                        .windows(PLAINTEXT_MARKER.len())
                        .any(|window| window == PLAINTEXT_MARKER.as_bytes())
                    {
                        leaks.lock().expect("the leaks lock").push(format!(
                            "a frame {dir:?} on a link of {watched} holds plaintext"
                        ));
                    }
                })));
        }
        let (ours, theirs) = route.pipe();
        let handle = ours.clone();
        // A node whose process dies sends no more frames and its links drop: the survivor learns
        // it from the network, as it would of a dead host.
        for peer in [dialer.faults(), acceptor.faults()] {
            let link = handle.clone();
            peer.on_crash(move || link.close());
        }
        let (made, accepted) = try_link_through(
            dialer,
            acceptor,
            SimTransport(ours),
            SimTransport(theirs),
            |client| SimRpc {
                inner: client,
                route: route.clone(),
                caller: dialer.faults(),
            },
            |client| SimRpc {
                inner: client,
                route: route.rev(),
                caller: acceptor.faults(),
            },
        )
        .await
        .inspect_err(|_| handle.close())?;
        Ok((handle, made, accepted))
    }
}

impl Pair {
    /// Two simulated nodes (`a` and `b`), each on its own embedder of `sim`'s world, that know
    /// each other's introductions.
    pub(super) async fn open_sim(sim: &Sim) -> Self {
        let config = Node::config();
        let a = Node::open_on(embedder(&sim.world, "a").await, 1, config.clone()).await;
        let b = Node::open_on(embedder(&sim.world, "b").await, 2, config).await;
        introduce(&a, &b).await;
        Self { a, b }
    }

    /// `a` dials `b` over their link.
    pub(super) async fn connect_over(&self, sim: &Sim) -> Pipe {
        sim.connect(("a", &self.a), ("b", &self.b))
            .await
            .expect("the handshake crosses a link with no fault in it")
            .0
    }
}

/// `rounds`'s first scenario, on the simulated network: a grant on one hive is learned by its
/// peer with no round asked for.
async fn a_grant_is_learned(world: World) {
    let sim = Sim::with(world, Hostility::Calm);
    let pair = Pair::open_sim(&sim).await;
    pair.connect_over(&sim).await;
    pair.a_grants_b_and_b_learns_it().await;
    pair.close().await;
}

/// The acceptor holds `a`'s connection in Subduction and has not yet registered its keyhive session
/// (the order `established` makes them in) when `a`'s first round arrives: the frame is answered,
/// the connection stands, and the round is learned from. Before, only a `SyncCheck` registered the
/// sender: any other frame was a dispatch error, which dropped the connection with its transport
/// up, and nothing connected it again.
async fn a_round_that_arrives_before_the_acceptors_registration_is_answered(world: World) {
    let sim = Sim::with(world, Hostility::Calm);
    let pair = Pair::open_sim(&sim).await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    let gate = super::hold_registration(subduction_core::peer::id::PeerId::new(*b.as_bytes()));
    let connecting = pair.connect_over(&sim);
    let released = async {
        // a's first round crosses the link while b's registration is held
        tokio::time::sleep(Duration::from_secs(2)).await;
        gate.notify_one();
    };
    let (_pipe, ()) = tokio::join!(connecting, released);
    pair.a_grants_b_and_b_learns_it().await;
    assert!(
        pair.a.node().has_session(b) && pair.b.node().has_session(a),
        "no connection was dropped"
    );
    pair.close().await;
}

/// The same scenario with the link cut and healed once: both hives end the session, connect
/// again, and keep learning.
async fn a_lost_connection_is_made_again(world: World) {
    let sim = Sim::with(world, Hostility::Calm);
    let pair = Pair::open_sim(&sim).await;
    pair.connect_over(&sim).await;
    pair.a_grants_b_and_b_learns_it().await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.node().has_session(b) && pair.b.node().has_session(a));

    let link = sim.net().route("a", "b").link;
    link.cut();
    until("both hives end the session", async || {
        !pair.a.node().has_session(b) && !pair.b.node().has_session(a)
    })
    .await;
    link.heal();

    pair.connect_over(&sim).await;
    pair.a_grants_b_and_b_learns_it().await;
    pair.close().await;
}

/// Two connections of one pair (the second made while the first lives), one of them closed: the
/// session stays on the other, and the other carries the rounds, so a grant made afterwards is
/// learned. `settled` waits for the first rounds of both connections to finish before the close.
/// Pinned from sim churn seed 14, where a relay never received the events of a hive whose
/// older connection to it had been retired.
async fn the_survivor_of_two_connections_carries_the_rounds(
    world: World,
    close: Option<bool>,
    settled: bool,
) {
    let sim = Sim::with(world, Hostility::Calm);
    let pair = Pair::open_sim(&sim).await;
    let first = sim
        .connect(("a", &pair.a), ("b", &pair.b))
        .await
        .expect("links");
    let second = sim
        .connect(("a", &pair.a), ("b", &pair.b))
        .await
        .expect("links");
    if let Some(newer) = close {
        if settled {
            // long enough for both connections' first rounds to finish
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let closed = if newer { second } else { first };
        pair.a.node().close_connection(&closed.1).await;
        pair.b.node().close_connection(&closed.2).await;
        closed.0.close();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.node().has_session(b) && pair.b.node().has_session(a));
    pair.a_grants_b_and_b_learns_it().await;
    pair.close().await;
}

/// The same scenario on a network of the seed's hostility with the seed's fault plan running:
/// the hives connect again whenever the network took the connection, and the grant is learned
/// once the network lets it be.
async fn a_grant_is_learned_through_faults(world: World) {
    let mut sim = Sim::new(world);
    let pair = Pair::open_sim(&sim).await;
    sim.start_faults(&["a".into(), "b".into()], Duration::from_secs(20));
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    let doc = pair.a.create_doc().await.expect("a founds a document");
    pair.a
        .grant_doc_access(doc, b, Power::Read)
        .await
        .expect("a grants b");
    let owed = pair.a.keyhive_events_for(b).await;
    let mut connected: Option<Pipe> = None;
    while !owed.is_subset(&pair.b.keyhive_events_for(b).await) {
        let alive = connected.as_ref().is_some_and(|pipe| !pipe.is_dead())
            && pair.a.node().has_session(b)
            && pair.b.node().has_session(a);
        if !alive {
            connected = sim
                .connect(("a", &pair.a), ("b", &pair.b))
                .await
                .ok()
                .map(|made| made.0);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
    fn redundant_contact_cards_do_not_start_more_rounds() {
        sim_rs::run(7, |world| async move {
            let sim = Sim::with(world, Hostility::Calm);
            let pair = Pair::open_sim(&sim).await;
            let trace = &sim.world.trace;
            let before = trace.snapshot().0.len();
            pair.connect_over(&sim).await;

            // Both initial full rounds carry cards the other side already holds.
            until("both initial Keyhive rounds are answered", async || {
                let events = trace.snapshot();
                ["a", "b"].into_iter().all(|node| {
                    events.0[before..].iter().any(|event| {
                        event.node.as_ref() == node
                            && event.site == "hub.done"
                            && event.detail.starts_with("Round {")
                            && event.detail.contains("outcome: Done(")
                    })
                })
            })
            .await;
            // A card queues its input before the reply to its sender. Fence both Hub inboxes
            // after the replies so any demand latched during the initial rounds has been flushed.
            for node in [&pair.a, &pair.b] {
                node.availability(node.me, &crate::Subject::GroupPart(node.local_peer_id()))
                    .await;
            }

            let events = trace.snapshot();
            for node in ["a", "b"] {
                let starts = events.0[before..]
                    .iter()
                    .filter(|event| {
                        event.node.as_ref() == node
                            && event.site == "hub.command"
                            && event.detail.starts_with("StartRound {")
                    })
                    .count();
                assert_eq!(starts, 1, "{node} only starts its initial Keyhive round");
            }
            pair.close().await;
        });
    }

    #[test]
    fn a_round_before_the_acceptors_registration_is_answered_on_the_simulated_network() {
        sim_rs::run(
            7,
            a_round_that_arrives_before_the_acceptors_registration_is_answered,
        );
    }

    #[test]
    fn two_live_connections_of_a_pair_carry_the_rounds() {
        sim_rs::run(7, |world| {
            the_survivor_of_two_connections_carries_the_rounds(world, None, false)
        });
    }

    /// The older connection is closed while its first round is in flight: the round rode the
    /// closed connection and nothing answers it, so the Hub stops and runs it again over the
    /// survivor (law 14), and a later grant is learned. Before, the round hung for good.
    #[test]
    fn the_survivor_of_two_connections_carries_the_rounds_older_closed_in_flight() {
        sim_rs::run(7, |world| {
            the_survivor_of_two_connections_carries_the_rounds(world, Some(false), false)
        });
    }

    /// The same with the first rounds finished before the close: the survivor carries them.
    #[test]
    fn the_survivor_of_two_connections_carries_the_rounds_older_closed_settled() {
        sim_rs::run(7, |world| {
            the_survivor_of_two_connections_carries_the_rounds(world, Some(false), true)
        });
    }

    #[test]
    fn the_survivor_of_two_connections_carries_the_rounds_newer_closed() {
        sim_rs::run(7, |world| {
            the_survivor_of_two_connections_carries_the_rounds(world, Some(true), false)
        });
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

    #[test]
    fn a_grant_is_learned_through_faults_on_the_simulated_network() {
        sim_rs::run(7, a_grant_is_learned_through_faults);
    }

    /// Faults on: duplicates, spikes, cuts, asymmetric cuts and dropped connections, drawn from
    /// each seed, and two runs of a seed are still one run.
    #[test]
    fn long_test_a_hundred_seeds_each_replay_the_grant_through_faults() {
        sweep(a_grant_is_learned_through_faults);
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
