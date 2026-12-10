//! Randomized stress of the whole hive, driven through its public surface only: test2's
//! `tier10_stress` (4 editors, 3 editors and a relay, offline transfer) as behaviour. A seeded
//! generator runs phases of document creation, writes (puts, deletes, text splices and bursts of
//! external changes through [`BigDocHandle::ingest`]), grants and revocations (direct and through
//! groups), connections made, replaced while the old one still lives, closed one at a time and
//! cut (which is also how partitions happen) and node restarts; after each phase the links are
//! reshaped, the run waits for quiet and the laws are judged from observations. Nothing in a test
//! drives a round: every wait is for a public condition.
//!
//! This is the canary, not a per-fix check: a fix is proven by a narrow test. A failure here is
//! written down by its signature and reduced to a narrow test at the lowest layer that shows it.
//!
//! # The laws judged after each quiet phase
//!
//! - **Convergence.** Every pair of nodes that may read a document (by the script's own access
//!   model) agrees on its materialized heads and on its value ([`BigDocHandle::read`]),
//!   and every one has caught up to what is stored ([`BigHive::doc_head_state`]: published frontier
//!   at the tree's revision). Equal heads imply equal values.
//! - **Tree parity.** Every node that stands on a document and is joined to a reader by a chain
//!   of nodes that stand on it holds the same sedimentree heads for it, the relay included: what
//!   the relay stores is what the editors store, whatever the layout of loose commits and
//!   fragments.
//! - **Nothing acknowledged is lost.** Each write carries a unique commit message, its token. Every
//!   reader holds the token of every write acknowledged on the document, except what the hive
//!   withholds by design (ADR 070, decision 5): a write by a node since revoked that its revoker
//!   had not seen when it revoked, and every write built on one (a held-back change stalls its
//!   descendants, honest ones included; [`model::Ledger::withheld`]). Every revoker here holds
//!   the documents it revokes (a document's owner founds its groups), so the watermark names
//!   them all; a revocation from a node that never held a document would withhold the revoked
//!   author's whole history on it, and the script never makes one.
//! - **Relays hold ciphertext only.** A relay has `Relay` standing and nothing above it; it never
//!   hydrates ([`BigHive::documents_running`] is 0 throughout, and the script never opens a
//!   document on it), yet it holds the tree of every document it was given standing on.
//! - **No reader sees anything after its revocation.** A write made after the writer's own keyhive
//!   learned of a revocation is poison for the revoked reader: the reader never holds its token
//!   (probed every few steps and at each quiet phase), and once quiet its own keyhive has learned
//!   the revocation and the hive refuses its reads. A revoked reader is never regranted, so the
//!   script's model of who has lost access is exact.
//! - **A restart loses nothing.** What a node held before it was restarted (the tokens it could
//!   read, the revision of each tree it stored) it holds after.
//! - **A crash leaves an unanswered burst whole or absent** (simulation only). A node is killed
//!   with no shutdown while a burst it is writing is in flight, at a crash point drawn from the
//!   seed ([`Cluster::crash`]). A burst answered first is acknowledged like any write; one that was
//!   not has an unknown outcome (it may have committed before the reply), is owed to no reader, and
//!   is held by each reader entirely or not at all once they are quiet ([`Ledger::unknown`]).
//! - **The script's model of access is the keyhive's.** The owner's keyhive reports the effective
//!   power of every node over every document as the model computes it.
//! - **A closed connection is only itself.** Closing one connection of a peer that holds two (the
//!   newer replaced the older while the older lived) leaves the peer's session up on both sides.
//!
//! # Hives of several individuals
//!
//! What the script names (a "node" in the journal and the laws above) is an **individual**. A hive
//! holds one to four of them ([`Host`]), each registered and served on an endpoint of its own, and
//! they share the hive's database: its trees, its Keyline and its keyhive events, with the secrets
//! each holds apart. A restart or a crash is a hive's (every individual of it); an individual alone
//! stops serving and serves again ([`Move::Serve`]), and the keyhive instance of one that is not
//! acted as idle-closes and reopens ([`Sim::host`] sets a short idle). Individuals of one hive are
//! never connected to each other. Documents and groups are shared across hives and within one:
//! two individuals of a hive hold one document through different grants (a direct grant and a
//! group, say) and are two views of one tree. The laws above hold per individual, and these are
//! added:
//!
//! - **Per-view convergence.** Every individual that may read a document converges on it, as every
//!   node did: the components of [`Cluster::components`] join the individuals of one hive that
//!   stand on a document, whatever connection brought it.
//! - **Isolation.** An individual that never had standing over a document neither reads it nor
//!   writes it, even when a sibling of its hive holds it, and what it tried to write is held by no
//!   reader ([`Cluster::intrude`], and every settle).
//! - **What a hive learns, its individuals tell** ([`Cluster::check_hive_tells_its_peers`]).
//!   Every hive that stands on a document and is joined to its owner by a chain of hives that
//!   stand on it holds, in its (one) Keyline, the power the model computes for every individual
//!   over it, revocations included, however many individuals the hives have and through which
//!   of them each link runs. Why this was missed: every model, law and conformance graph of the
//!   keyhive boundary is per keyhive instance (one individual's machine), and the convergence
//!   laws above judge documents, so nothing owned liveness *across* the individuals of a hive.
//!   A hive that learned events through one individual's connection never told them to the peer
//!   of a sibling that was that peer's only path, because a commit was queued only for the
//!   sessions of the machine that made it.
//! - **No cross-individual leakage.** No individual with no standing opens an ephemeral payload
//!   published on a document's topic ([`Cluster::whisper`]), and an individual's demand set names
//!   only what it took interest in itself ([`Cluster::probe_interest`]).
//! - **Closure.** What an endpoint lists to a remote it can also serve to that remote
//!   ([`Cluster::probe_listing`]).
//! - **Hub keys are (peer, individual) (P9).** Ending one connection (a hang-up, a retired
//!   connection, an individual that stopped serving) leaves every other live connection with its
//!   session on both ends ([`Cluster::check_sessions_stand`]), and at every quiet each live
//!   connection has its session.
//!
//! # Topologies
//!
//! Between phases the links among the nodes that must settle are reshaped to a random sparse
//! topology (a random chain plus extra edges), so a document has to cross several hops and the
//! nodes outside a chain of standing nodes are not owed it ([`Cluster::components`]). The last
//! settle of a run is over the full mesh, where every reader is owed every document.
//!
//! # Determinism
//!
//! The script (what is done, to whom, in what order, with which bytes) is drawn from a seeded
//! [`StdRng`] (`TEST_SEED`, printed at the start and with any failure) and node identities are
//! seeded, but the runtime is multi-threaded and which writes are possible at a step depends on
//! what the hive has observed by then, so two runs of one seed make similar moves, not the same:
//! a failure is replayed by its seed and its journal, not by a trace. A document's identity is
//! drawn by keyhive, and SQLite has worker threads of its own.
//!
//! There is no deadline in this file: a run that stops converging is ended by the test runner's
//! timeout, and a settle that is not quiet prints what it still waits for every few seconds. A
//! read that waits on keys that have not arrived is probed for a short while and counted as not
//! readable yet ([`Unready::Waiting`]); that is a classification, not a failure.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::time::Duration;

use automerge::ActorId;
use automerge::Automerge;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use rand08::Rng;
use rand08::SeedableRng;
use rand08::rngs::StdRng;
use rand08::seq::SliceRandom;
use tokio::time::Instant;

use super::super::hub_keyhive::Db;
use super::super::hub_keyhive::TestEmbedder;
use super::super::nodes::Acting;
use super::super::nodes::Host;
use super::super::nodes::Node;
use super::super::nodes::Seat;
use super::super::nodes::introduce;
use super::super::nodes::link_over;
use super::super::nodes::sim::PLAINTEXT_MARKER;
use super::super::nodes::sim::Sim;
use super::super::nodes::sim::with_statement_delay;
use super::super::rounds::Cuttable;
use crate::Connection;
use crate::DocEdit;
use crate::document::Rejected;
use crate::ephemeral::Filter;
use futures::FutureExt;
use sim_rs::Pipe;

mod model;

use model::Acl;
use model::AclOp;
use model::DocAcl;
use model::GroupAcl;
use model::Ledger;
use model::Unknown;

/// One connection between two nodes: the transports the script can cut, and the connection each
/// node made of them.
struct Wire {
    transport: Transports,
    /// The lower-indexed node's connection, and the higher-indexed node's.
    low: Connection,
    high: Connection,
}

/// What a wire can be cut through: the real run's pair of cuttable channels, or the simulated
/// network's connection (which it also loses by itself, to the fault plan).
enum Transports {
    Channels(Cuttable, Cuttable),
    Simulated(Pipe),
}

impl Wire {
    fn cut(&self) {
        match &self.transport {
            Transports::Channels(ours, theirs) => {
                ours.cut();
                theirs.cut();
            }
            Transports::Simulated(pipe) => pipe.close(),
        }
    }

    /// Whether the connection is over, by the script's cut or by the network.
    fn is_dead(&self) -> bool {
        match &self.transport {
            Transports::Channels(ours, theirs) => ours.is_cut() || theirs.is_cut(),
            Transports::Simulated(pipe) => pipe.is_dead(),
        }
    }
}

/// What a node's live copy of a document says: see [`observe`].
struct Obs {
    heads: Vec<automerge::ChangeHash>,
    /// The materialized value: every key of the root with every conflicting value, and the text.
    value: String,
    /// The commit message of every change the copy holds (a write's token); empty unless asked for.
    tokens: BTreeSet<String>,
    /// Every change the copy holds as `actor:seq:message`, in the order automerge lists them;
    /// empty unless asked for. A write that is lost shows here as a gap in an actor's sequence.
    chain: Vec<String>,
}

/// Why a read of a node's copy could not be made yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unready {
    NotHeld,
    Unreadable,
    Waiting,
}

/// How long a read is given before it is classed as [`Unready::Waiting`]: a document parked on
/// keys that have not arrived answers a read when they do, which may be never.
const PROBE: Duration = Duration::from_secs(5);

/// A node's copy of `doc` now, started by the read if it was not running. `Err` while the node
/// does not hold the document, may not read it, or the read waits (on keys that have not come).
async fn observe(node: &Acting, doc: DocumentId, with_tokens: bool) -> Result<Obs, Unready> {
    if node.doc_head_state(&doc).await.is_none() {
        return Err(Unready::NotHeld);
    }
    let handle = node.get_doc(&doc).await.expect("the hive is not draining");
    if !handle.is_held().await {
        return Err(Unready::NotHeld);
    }
    let read = tokio::time::timeout(
        PROBE,
        handle.read(move |doc| {
            let mut value = String::new();
            for key in doc.keys(ROOT) {
                for (found, id) in doc.get_all(ROOT, &key).expect("a read of a key") {
                    match found {
                        automerge::Value::Object(ObjType::Text) => {
                            value += &format!("{key}=text:{};", doc.text(&id).expect("a text"));
                        }
                        other => value += &format!("{key}={other:?};"),
                    }
                }
            }
            Obs {
                heads: doc.get_heads(),
                value,
                tokens: if with_tokens {
                    doc.get_changes_meta(&[])
                        .into_iter()
                        .filter_map(|meta| meta.message.map(|message| message.into_owned()))
                        .collect()
                } else {
                    BTreeSet::new()
                },
                chain: if with_tokens {
                    doc.get_changes_meta(&[])
                        .into_iter()
                        .map(|meta| {
                            format!(
                                "{}:{}:{}",
                                &meta.actor.to_string()[..8],
                                meta.seq,
                                meta.message.as_deref().unwrap_or("-")
                            )
                        })
                        .collect()
                } else {
                    Vec::new()
                },
            }
        }),
    )
    .await;
    match read {
        Err(_elapsed) => Err(Unready::Waiting),
        Ok(Ok(obs)) => Ok(obs),
        Ok(Err(Rejected::Unreadable)) => Err(Unready::Unreadable),
        Ok(Err(other)) => panic!("a read of a document: {other:?}"),
    }
}

/// Which nodes act in a phase, and whether the connections churn.
#[derive(Clone)]
struct Mask {
    actors: Vec<usize>,
    churn: bool,
}

#[derive(Debug, Clone, Copy)]
enum WriteKind {
    Put,
    Delete,
    Splice,
    Burst,
}

#[derive(Debug, Clone, Copy)]
enum Move {
    Create,
    CreateGroup,
    Acl,
    Write,
    Connect,
    Disconnect,
    /// Dial a peer that is already connected, so the new connection replaces the old one while
    /// the old one is alive.
    Redial,
    /// Close one of the two connections of a peer, the older or the newer.
    Retire,
    /// Restart a hive: every individual it holds.
    Restart,
    /// Kill a hive (no shutdown) while a burst one of its individuals was writing is in flight.
    Crash,
    /// An individual stops serving and serves again, on an endpoint of its own: its connections
    /// end and its siblings' do not.
    Serve,
    /// An individual with no standing over a document tries to read it and to write it.
    Intrude,
    /// An individual publishes on a document's topic while individuals with no standing listen.
    Whisper,
    /// An individual takes interest in a document, whoever else of its hive may or may not.
    Interest,
    Breathe,
}

/// How the links among a settling set of nodes are left before the wait for quiet.
#[derive(Debug, Clone, Copy)]
enum Shape {
    /// As the script has them (the offline test arranges its own).
    Keep,
    /// A random chain over the nodes plus random extra edges; every other link among them is
    /// dropped.
    Sparse,
    /// Every pair connected.
    Full,
}

/// How much to run: the per-PR runs finish in a few minutes, the heavy one in tens of them.
#[derive(Clone, Copy)]
struct Size {
    phases: usize,
    steps: usize,
    max_docs: usize,
}

const PER_PR: Size = Size {
    phases: 4,
    steps: 80,
    max_docs: 12,
};
const HEAVY: Size = Size {
    phases: 10,
    steps: 300,
    max_docs: 30,
};

struct Cluster {
    name: &'static str,
    seed: u64,
    rng: StdRng,
    /// The hives, each with one or more individuals. Everything the script does it does as an
    /// individual, named by its index in `seats`.
    hosts: Vec<Host>,
    /// Where each individual lives: its host, and its slot there.
    seats: Vec<(usize, usize)>,
    /// The host of the relay (every individual on it is a relay), if there is one.
    relay_host: Option<usize>,
    /// The connections the script holds up, by (low, high) individual, oldest first. A pair with
    /// two has had its connection replaced while the first lived. Individuals of one hive are
    /// never linked: they share its stores.
    links: BTreeMap<(usize, usize), Vec<Wire>>,
    group_ids: Vec<GroupId>,
    /// What individuals held when their hive was restarted, owed back at the next quiet: see
    /// `restart`.
    owed: Vec<(usize, BTreeMap<usize, BTreeSet<String>>)>,
    acl: Acl,
    ledgers: Vec<Ledger>,
    /// The documents each individual holds interest in through a handle it keeps, and every
    /// (individual, document) the script ever took interest for: what an individual's demand set
    /// may name ([`Cluster::probe_interest`]).
    interested: Vec<(usize, usize, crate::BigDocHandle<Db>)>,
    ever_interested: BTreeSet<(usize, usize)>,
    /// The commit messages of writes an individual with no standing attempted: no reader may ever
    /// hold one ([`Cluster::probe_isolation`]).
    intrusions: BTreeSet<String>,
    journal: Vec<String>,
    step: usize,
    next_token: u64,
    started: Instant,
    /// The simulated world the nodes live in, if this is a simulated run: its network is what
    /// the connections cross and what faults them.
    sim: Option<Sim>,
}

impl Cluster {
    /// A hive of `hives[i]` individuals for each `i` and, if `relay` names a count, one more at
    /// the end of that many individuals that are the relay. All are introduced to each other;
    /// none is connected.
    async fn boot(
        name: &'static str,
        default_seed: u64,
        hives: &[usize],
        relay: Option<usize>,
    ) -> Self {
        let seed = utils_rs::testing::test_seed(default_seed);
        Self::boot_in(name, seed, hives, relay, None).await
    }

    /// [`boot`](Self::boot) on `seed`, with every hive on `sim`'s world if there is one (its seed
    /// is the run's) and faults from its plan from the first step.
    async fn boot_in(
        name: &'static str,
        seed: u64,
        hives: &[usize],
        relay: Option<usize>,
        mut sim: Option<Sim>,
    ) -> Self {
        // The journal and stall report are enough in CI. Opt into the underlying trace only
        // when replaying a seed and investigating a particular subsystem.
        if std::env::var_os("DAYB_HIVE_STRESS_TRACE").is_some() {
            utils_rs::testing::setup_tracing_once();
        }
        println!("hive stress `{name}`: TEST_SEED={seed}");
        let counts: Vec<usize> = hives.iter().copied().chain(relay).collect();
        let relay_host = relay.map(|_| counts.len() - 1);
        let (mut hosts, mut seats, mut next_seed) = (Vec::new(), Vec::new(), 1u8);
        for (index, &count) in counts.iter().enumerate() {
            let seeds: Vec<u8> =
                (next_seed..next_seed + u8::try_from(count).expect("few")).collect();
            next_seed += u8::try_from(count).expect("few");
            hosts.push(match &sim {
                Some(sim) => sim.host(index, &seeds).await,
                None => Host::open_on(TestEmbedder::new().await, &seeds, Node::config()).await,
            });
            seats.extend((0..count).map(|slot| (index, slot)));
        }
        if let Some(sim) = &mut sim {
            let names: Vec<_> = (0..counts.len()).map(Sim::name).collect();
            if let Some(relay) = relay_host {
                sim.observe(Sim::name(relay));
            }
            println!(
                "hive stress `{name}`: {} hives of {counts:?} individuals, network {:?}",
                counts.len(),
                sim.hostility()
            );
            sim.start_faults(&names, Duration::from_secs(8));
        }
        let total = seats.len();
        let mut cluster = Self {
            name,
            seed,
            rng: StdRng::seed_from_u64(seed),
            hosts,
            seats,
            relay_host,
            links: BTreeMap::new(),
            acl: Acl {
                nodes: total,
                ..Acl::default()
            },
            group_ids: Vec::new(),
            owed: Vec::new(),
            ledgers: Vec::new(),
            interested: Vec::new(),
            ever_interested: BTreeSet::new(),
            intrusions: BTreeSet::new(),
            journal: Vec::new(),
            step: 0,
            next_token: 0,
            started: Instant::now(),
            sim,
        };
        cluster.acl.relays = cluster.relays().into_iter().collect();
        for node in 0..total {
            println!(
                "hive stress `{name}`: individual {node} (hive {}) is {:?}",
                cluster.seats[node].0,
                cluster.who(node).local_peer_id()
            );
        }
        for a in 0..total {
            for b in a + 1..total {
                introduce(&cluster.who(a), &cluster.who(b)).await;
            }
        }
        cluster
    }

    /// The `node`th individual, served.
    fn who(&self, node: usize) -> Seat<'_> {
        let (host, slot) = self.seats[node];
        self.hosts[host].seat(slot)
    }

    fn host_of(&self, node: usize) -> usize {
        self.seats[node].0
    }

    /// The individuals of `host`.
    fn individuals_of(&self, host: usize) -> Vec<usize> {
        (0..self.seats.len())
            .filter(|&node| self.host_of(node) == host)
            .collect()
    }

    /// Whether some individual of `node`'s hive stands over `doc` now. A read names no individual
    /// (one Document machine per document): the hive reads a document while any of its
    /// individuals stands over it, so a read is judged per hive, and a write per individual.
    fn hive_may_read(&self, doc: usize, node: usize) -> bool {
        self.individuals_of(self.host_of(node))
            .into_iter()
            .any(|seat| self.acl.may_read(doc, seat))
    }

    /// Whether some individual of `node`'s hive ever stood over `doc`.
    fn hive_ever(&self, doc: usize, node: usize) -> bool {
        self.individuals_of(self.host_of(node))
            .into_iter()
            .any(|seat| self.acl.ever.contains(&(doc, seat)))
    }

    /// What `node`'s hive must not hold of `doc`: the writes past the access of every individual
    /// of the hive that ever stood over it (the intersection of their poison), or nothing while one
    /// of them still reads.
    fn hive_poison(&self, doc: usize, node: usize) -> Option<BTreeSet<String>> {
        if self.hive_may_read(doc, node) {
            return None;
        }
        let ledger = &self.ledgers[doc];
        self.individuals_of(self.host_of(node))
            .into_iter()
            .filter(|seat| self.acl.ever.contains(&(doc, *seat)))
            .map(|seat| ledger.poison.get(&seat).cloned().unwrap_or_default())
            .reduce(|held, next| held.intersection(&next).cloned().collect())
            .filter(|poison| !poison.is_empty())
    }

    fn is_relay(&self, node: usize) -> bool {
        Some(self.host_of(node)) == self.relay_host
    }

    /// The individuals that are relays.
    fn relays(&self) -> Vec<usize> {
        self.relay_host
            .map(|host| self.individuals_of(host))
            .unwrap_or_default()
    }

    /// Whether what one of `a` and `b` learns, the other has: they are connected, or they are
    /// individuals of one hive, which shares the Keyline, the keyhive events and the trees.
    fn joined(&self, a: usize, b: usize) -> bool {
        self.host_of(a) == self.host_of(b) || self.links.contains_key(&Self::key(a, b))
    }

    /// The individuals that are not relays: the ones that act.
    fn editors(&self) -> Vec<usize> {
        (0..self.seats.len())
            .filter(|&node| !self.is_relay(node))
            .collect()
    }

    fn note(&mut self, entry: impl Display) {
        let line = format!(
            "[{:>6.1}s #{}] {entry}",
            self.started.elapsed().as_secs_f32(),
            self.step
        );
        println!("{line}");
        self.journal.push(line);
    }

    fn fail(&self, what: impl Display) -> ! {
        if let Some(sim) = &self.sim {
            sim.world.dump_trace("failed");
        }
        panic!(
            "hive stress `{}` FAILED, replay with {}={}: {what}\n--- journal ({} entries) ---\n{}",
            self.name,
            if self.sim.is_some() {
                "the sim seed"
            } else {
                "TEST_SEED"
            },
            self.seed,
            self.journal.len(),
            self.journal.join("\n")
        )
    }

    /// What can be asked of `node` about `doc` without waiting on the document, for a failure that
    /// found it behind: its tree, what its own keyhive says of it, the connections it holds and
    /// the keyhive events its linked peers would send it that it lacks.
    async fn stuck_diag(&self, node: usize, doc: usize) -> String {
        let id = self.ledgers[doc].id;
        let state = self.who(node).doc_head_state(&id).await;
        let told = self
            .who(node)
            .agent_access_on(self.id(node), Identifier::from(id))
            .await;
        let ours = self.who(node).keyhive_events_for(self.id(node)).await;
        let mut owed = Vec::new();
        let mut links = Vec::new();
        for &(a, b) in self.links.keys() {
            let other = if a == node {
                b
            } else if b == node {
                a
            } else {
                continue;
            };
            links.push(other);
            let theirs = self.who(other).keyhive_events_for(self.id(node)).await;
            owed.push((other, theirs.difference(&ours).count()));
        }
        // every held connection, both ways: what each end holds for the other that the other lacks
        let mut matrix = Vec::new();
        for &(a, b) in self.links.keys() {
            for (from, to) in [(a, b), (b, a)] {
                let held = self.who(from).keyhive_events_for(self.id(to)).await;
                let theirs = self.who(to).keyhive_events_for(self.id(to)).await;
                matrix.push(((from, to), held.difference(&theirs).count()));
            }
        }
        format!(
            "node {node} d{doc}: tree {state:?}, own view {told:?}, linked to {links:?}, keyhive events its peers hold for it that it lacks {owed:?}, running documents {}, held-for-peer-and-lacked over every connection {matrix:?}, connections {:?}",
            self.who(node).documents_running(),
            self.links
                .iter()
                .map(|(pair, wires)| (
                    pair,
                    wires.len(),
                    wires.iter().filter(|wire| wire.is_dead()).count()
                ))
                .collect::<Vec<_>>()
        )
    }

    fn key(a: usize, b: usize) -> (usize, usize) {
        (a.min(b), a.max(b))
    }

    fn id(&self, node: usize) -> Identifier {
        self.who(node).local_peer_id()
    }

    // ## Connections

    /// `dialer` dials `acceptor` over a fresh transport pair. If they are connected already the
    /// new connection replaces the old one, which lives on until it is closed or cut.
    async fn connect(&mut self, dialer: usize, acceptor: usize) {
        let (transport, made, accepted) = match &self.sim {
            Some(sim) => {
                let connected = sim
                    .connect(
                        (&Sim::name(self.host_of(dialer)), &self.who(dialer)),
                        (&Sim::name(self.host_of(acceptor)), &self.who(acceptor)),
                    )
                    .await;
                match connected {
                    Ok((pipe, made, accepted)) => (Transports::Simulated(pipe), made, accepted),
                    // a network may fail a handshake: the script has no connection to hold
                    Err(error) => {
                        self.note(format!(
                            "connect {dialer}->{acceptor} failed in the handshake: {error}"
                        ));
                        return;
                    }
                }
            }
            None => {
                let (ours, theirs) = Cuttable::pair();
                let (made, accepted) = link_over(
                    &self.who(dialer),
                    &self.who(acceptor),
                    ours.clone(),
                    theirs.clone(),
                )
                .await;
                (Transports::Channels(ours, theirs), made, accepted)
            }
        };
        let (low, high) = if dialer < acceptor {
            (made, accepted)
        } else {
            (accepted, made)
        };
        let replaced = self.links.contains_key(&Self::key(dialer, acceptor));
        self.links
            .entry(Self::key(dialer, acceptor))
            .or_default()
            .push(Wire {
                transport,
                low,
                high,
            });
        self.note(format!(
            "connect {dialer}->{acceptor}{}",
            if replaced {
                " (replacing a live one)"
            } else {
                ""
            }
        ));
    }

    /// Cut every transport of the connection `a`-`b` and wait for both hives to end its session,
    /// after which it can be made again.
    async fn hang_up(&mut self, a: usize, b: usize) {
        let wires = self
            .links
            .remove(&Self::key(a, b))
            .expect("the connection is held");
        wires.iter().for_each(Wire::cut);
        let (ida, idb) = (self.id(a), self.id(b));
        let began = Instant::now();
        while self.who(a).node().has_session(idb) || self.who(b).node().has_session(ida) {
            // A hang-up is a settle responsibility like any other wait: a session that never ends
            // must name itself here, not burn the runner's budget in silence.
            if began.elapsed() > Duration::from_secs(20) {
                self.fail(format!(
                    "the session {a}-{b} did not end after a hang-up, still after {:?}",
                    began.elapsed()
                ));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.note(format!("disconnect {a}-{b}"));
        self.check_sessions_stand(&[a, b]);
    }

    /// Hub keys are (peer, principal) (P9): a peer connected to two individuals of a hive holds two
    /// independent connections, so ending one (a hang-up, a retired connection, an individual that
    /// stopped serving) leaves every other connection that is still up with its session on both
    /// sides. `ended` names the individuals whose connection ended, which the script no longer holds.
    fn check_sessions_stand(&self, ended: &[usize]) {
        for (&(a, b), wires) in &self.links {
            if wires.iter().any(Wire::is_dead) {
                continue;
            }
            let (ida, idb) = (self.id(a), self.id(b));
            if !self.who(a).node().has_session(idb) || !self.who(b).node().has_session(ida) {
                self.fail(format!(
                    "ending a connection of {ended:?} ended the session of the live connection {a}-{b}"
                ));
            }
        }
    }

    /// Close one of the two connections of `a`-`b` (the older or the newer) at both nodes, which
    /// must leave the other as the pair's session, and then cut its transports.
    async fn retire(&mut self, a: usize, b: usize, newer: bool) {
        let (low, high) = Self::key(a, b);
        let wires = self.links.get_mut(&(low, high)).expect("the link is held");
        assert!(
            wires.len() >= 2,
            "a pair with one connection is not retired"
        );
        let wire = wires.remove(if newer { wires.len() - 1 } else { 0 });
        self.who(low).node().close_connection(&wire.low).await;
        self.who(high).node().close_connection(&wire.high).await;
        let (idl, idh) = (self.id(low), self.id(high));
        let both_up = |cluster: &Self| {
            cluster.who(low).node().has_session(idh) && cluster.who(high).node().has_session(idl)
        };
        // a connection the network took itself is no evidence about the one that was closed: the law
        // is judged only while the remaining one is alive
        let remains_alive = |links: &BTreeMap<(usize, usize), Vec<Wire>>| {
            links[&(low, high)].iter().all(|wire| !wire.is_dead())
        };
        if !both_up(self) && remains_alive(&self.links) {
            self.fail(format!(
                "closing the {} of two connections of {low}-{high} ended the session of the other",
                if newer { "newer" } else { "older" }
            ));
        }
        wire.cut();
        // the transports' end reaches the nodes a moment later, and must not take the session
        // that remains with it
        tokio::time::sleep(Duration::from_millis(25)).await;
        if !both_up(self) && remains_alive(&self.links) {
            self.fail(format!(
                "the end of the {} of two connections of {low}-{high} ended the session of the other",
                if newer { "newer" } else { "older" }
            ));
        }
        self.note(format!(
            "retire the {} connection of {low}-{high}",
            if newer { "newer" } else { "older" }
        ));
    }

    /// Leave the links among `members` as `shape` says. Links to nodes outside `members` are left
    /// as they are.
    async fn reshape(&mut self, members: &[usize], shape: Shape) {
        // a connection the network took is gone for good (a cut link does not restore it): forget
        // it, so the pair is dialed again if the shape wants it
        let dead: Vec<(usize, usize)> = self
            .links
            .iter()
            .filter(|(_, wires)| wires.iter().all(Wire::is_dead))
            .map(|(pair, _)| *pair)
            .collect();
        if self.sim.is_some() {
            for (a, b) in dead {
                self.hang_up(a, b).await;
            }
        }
        let mut want: BTreeSet<(usize, usize)> = BTreeSet::new();
        match shape {
            Shape::Keep => return,
            Shape::Full => {
                for (index, &a) in members.iter().enumerate() {
                    for &b in &members[index + 1..] {
                        if self.host_of(a) != self.host_of(b) {
                            want.insert(Self::key(a, b));
                        }
                    }
                }
            }
            Shape::Sparse => {
                // the chain and the extra edges are among hives: each edge is a connection between
                // a random individual of each, and one time in three a second one between two
                // others, so that a peer is often connected to two individuals of a hive
                let mut hives: Vec<usize> =
                    members.iter().map(|&node| self.host_of(node)).collect();
                hives.sort_unstable();
                hives.dedup();
                let mut order = hives.clone();
                order.shuffle(&mut self.rng);
                let mut edges: BTreeSet<(usize, usize)> = order
                    .windows(2)
                    .map(|pair| Self::key(pair[0], pair[1]))
                    .collect();
                for (index, &a) in hives.iter().enumerate() {
                    for &b in &hives[index + 1..] {
                        if self.rng.gen_bool(0.25) {
                            edges.insert((a, b));
                        }
                    }
                }
                for (a, b) in edges {
                    let (ours, theirs): (Vec<usize>, Vec<usize>) = (
                        members
                            .iter()
                            .copied()
                            .filter(|&node| self.host_of(node) == a)
                            .collect(),
                        members
                            .iter()
                            .copied()
                            .filter(|&node| self.host_of(node) == b)
                            .collect(),
                    );
                    for _ in 0..1 + usize::from(self.rng.gen_bool(0.33)) {
                        let (x, y) = (
                            ours[self.rng.gen_range(0..ours.len())],
                            theirs[self.rng.gen_range(0..theirs.len())],
                        );
                        want.insert(Self::key(x, y));
                    }
                }
            }
        }
        let among = |(a, b): &(usize, usize)| members.contains(a) && members.contains(b);
        let drop: Vec<_> = self
            .links
            .keys()
            .filter(|key| among(key) && !want.contains(key))
            .copied()
            .collect();
        for (a, b) in drop {
            self.hang_up(a, b).await;
        }
        for (a, b) in want {
            if !self.links.contains_key(&(a, b)) {
                self.connect(a, b).await;
            }
        }
    }

    // ## The generator

    async fn phase(&mut self, size: Size, mask: Mask) {
        let begun = Instant::now();
        for _ in 0..size.steps {
            self.step += 1;
            let mv = self.pick(&mask);
            self.do_move(mv, &mask, size).await;
            self.check_every_step().await;
        }
        self.note(format!(
            "phase of {} steps took {:?}",
            size.steps,
            begun.elapsed()
        ));
    }

    fn pick(&mut self, mask: &Mask) -> Move {
        let churn = |weight| if mask.churn { weight } else { 0 };
        let weighted: &[(u32, Move)] = &[
            (8, Move::Create),
            (2, Move::CreateGroup),
            (14, Move::Acl),
            (40, Move::Write),
            (churn(12), Move::Connect),
            (churn(8), Move::Disconnect),
            (churn(4), Move::Redial),
            (churn(4), Move::Retire),
            // about 8% of the steps of a churning phase, as the old stress restarted
            (churn(9), Move::Restart),
            (churn(6), Move::Serve),
            (6, Move::Intrude),
            (3, Move::Whisper),
            (4, Move::Interest),
            // only in the simulation, where the tasks of a node can be ended without its help
            (if self.sim.is_some() { churn(4) } else { 0 }, Move::Crash),
            (8, Move::Breathe),
        ];
        let total: u32 = weighted.iter().map(|(weight, _)| weight).sum();
        let mut roll = self.rng.gen_range(0..total);
        for (weight, mv) in weighted {
            if roll < *weight {
                return *mv;
            }
            roll -= weight;
        }
        unreachable!("the roll is below the total")
    }

    async fn do_move(&mut self, mv: Move, mask: &Mask, size: Size) {
        match mv {
            Move::Create => self.create_doc(mask, size).await,
            Move::CreateGroup => self.create_group(mask).await,
            Move::Acl => self.change_acl(mask).await,
            Move::Write => self.write(mask).await,
            Move::Connect => {
                let nodes = self.seats.len();
                let candidates: Vec<(usize, usize)> = (0..nodes)
                    .flat_map(|a| (a + 1..nodes).map(move |b| (a, b)))
                    .filter(|&(a, b)| self.host_of(a) != self.host_of(b))
                    .filter(|pair| !self.links.contains_key(pair))
                    .collect();
                if let Some(&(a, b)) =
                    candidates.get(self.rng.gen_range(0..candidates.len().max(1)))
                {
                    self.connect(a, b).await;
                }
            }
            Move::Disconnect => {
                let held: Vec<(usize, usize)> = self.links.keys().copied().collect();
                if let Some(&(a, b)) = held.get(self.rng.gen_range(0..held.len().max(1))) {
                    self.hang_up(a, b).await;
                }
            }
            Move::Redial => {
                let held: Vec<(usize, usize)> = self.links.keys().copied().collect();
                if let Some(&(a, b)) = held.get(self.rng.gen_range(0..held.len().max(1))) {
                    if self.rng.gen_bool(0.5) {
                        self.connect(a, b).await;
                    } else {
                        self.connect(b, a).await;
                    }
                }
            }
            Move::Retire => {
                let doubled: Vec<(usize, usize)> = self
                    .links
                    .iter()
                    .filter(|(_, wires)| wires.len() >= 2)
                    .map(|(pair, _)| *pair)
                    .collect();
                if let Some(&(a, b)) = doubled.get(self.rng.gen_range(0..doubled.len().max(1))) {
                    let newer = self.rng.gen_bool(0.5);
                    self.retire(a, b, newer).await;
                }
            }
            Move::Restart => {
                let host = self.rng.gen_range(0..self.hosts.len());
                self.restart(host).await;
            }
            Move::Crash => {
                let host = self.rng.gen_range(0..self.hosts.len());
                self.crash(host).await;
            }
            Move::Serve => {
                let node = self.rng.gen_range(0..self.seats.len());
                self.cycle_serving(node).await;
            }
            Move::Intrude | Move::Whisper | Move::Interest => {
                self.note(format!("{mv:?}"));
                match mv {
                    Move::Intrude => self.intrude().await,
                    Move::Whisper => self.whisper().await,
                    _ => self.take_interest().await,
                }
            }
            Move::Breathe => {
                let millis = self.rng.gen_range(1..40);
                tokio::time::sleep(Duration::from_millis(millis)).await;
            }
        }
    }

    fn actor(&mut self, mask: &Mask) -> usize {
        mask.actors[self.rng.gen_range(0..mask.actors.len())]
    }

    fn token(&mut self) -> String {
        self.next_token += 1;
        format!("w{}", self.next_token)
    }

    async fn create_group(&mut self, mask: &Mask) {
        if self.acl.groups.len() >= 2 {
            return;
        }
        let owner = self.actor(mask);
        let group = self
            .who(owner)
            .create_group_with_parents(vec![])
            .await
            .unwrap_or_else(|error| self.fail(format!("founding a group: {error:?}")));
        self.group_ids.push(group);
        self.acl.groups.push(GroupAcl {
            owner,
            members: BTreeMap::new(),
        });
        self.note(format!(
            "node {owner} founds group g{}",
            self.acl.groups.len() - 1
        ));
    }

    async fn create_doc(&mut self, mask: &Mask, size: Size) {
        if self.ledgers.len() >= size.max_docs {
            return;
        }
        let owner = self.actor(mask);
        // a document of a group the owner founded is governed by it, one time in three
        let groups: Vec<usize> = (0..self.acl.groups.len())
            .filter(|&group| self.acl.groups[group].owner == owner)
            .collect();
        let group = (!groups.is_empty() && self.rng.gen_bool(0.35))
            .then(|| groups[self.rng.gen_range(0..groups.len())]);
        let parents = group
            .map(|group| vec![Identifier::from(self.group_ids[group])])
            .unwrap_or_default();
        let id = self
            .who(owner)
            .create_doc_with_parents(parents)
            .await
            .unwrap_or_else(|error| self.fail(format!("founding a document: {error:?}")));
        let doc = self.ledgers.len();
        self.ledgers.push(Ledger {
            id,
            tokens: BTreeMap::new(),
            poison: BTreeMap::new(),
            pre: BTreeMap::new(),
            retained: BTreeMap::new(),
            unknown: Vec::new(),
        });
        self.acl.docs.push(DocAcl {
            owner,
            group,
            direct: BTreeMap::new(),
        });
        self.acl.note_ever_held();
        for relay in self.relays() {
            self.who(owner)
                .grant_doc_access(id, self.id(relay), Power::Relay)
                .await
                .unwrap_or_else(|error| self.fail(format!("standing for the relay: {error:?}")));
            self.acl.docs[doc].direct.insert(relay, Power::Relay);
        }
        self.note(format!(
            "node {owner} founds d{doc} = {id:?} (group {group:?})"
        ));
        // the first write makes the text every later splice edits
        let token = self.token();
        let handle = self.handle(owner, doc).await;
        let edit = DocEdit::plain(|tx| {
            let text = tx.put_object(ROOT, "t", ObjType::Text)?;
            tx.splice_text(&text, 0, 0, PLAINTEXT_MARKER)?;
            tx.put(ROOT, "k0", "seed")
        })
        .commit_with(CommitOptions::default().with_message(token.clone()));
        handle
            .edit(edit)
            .await
            .unwrap_or_else(|error| self.fail(format!("the founding write: {error:?}")));
        drop(handle);
        self.ledgers[doc].tokens.insert(token, owner);
    }

    async fn handle(&self, node: usize, doc: usize) -> super::super::nodes::ActingHandle {
        let id = self.ledgers[doc].id;
        let handle = self
            .who(node)
            .get_doc(&id)
            .await
            .expect("the hive is not draining");
        if !handle.is_held().await {
            self.fail(format!("node {node} d{doc}: not held by this hive"));
        }
        handle
    }

    async fn change_acl(&mut self, mask: &Mask) {
        let docs = self.acl.docs.len();
        let groups = self.acl.groups.len();
        let editors = self.editors();
        for _ in 0..8 {
            let node = editors[self.rng.gen_range(0..editors.len())];
            let power = if self.rng.gen_bool(0.5) {
                Power::Read
            } else {
                Power::Edit
            };
            let op = match self.rng.gen_range(0..10) {
                0..=3 if docs > 0 => AclOp::Grant {
                    doc: self.rng.gen_range(0..docs),
                    node,
                    power,
                },
                4..=5 if docs > 0 => AclOp::Revoke {
                    doc: self.rng.gen_range(0..docs),
                    node,
                },
                6..=7 if groups > 0 => AclOp::GroupAdd {
                    group: self.rng.gen_range(0..groups),
                    node,
                    power,
                },
                8..=9 if groups > 0 => AclOp::GroupRemove {
                    group: self.rng.gen_range(0..groups),
                    node,
                },
                _ => continue,
            };
            let owner = match op {
                AclOp::Grant { doc, .. } | AclOp::Revoke { doc, .. } => self.acl.docs[doc].owner,
                AclOp::GroupAdd { group, .. } | AclOp::GroupRemove { group, .. } => {
                    self.acl.groups[group].owner
                }
            };
            if !mask.actors.contains(&owner) || !self.acl.allows(op) {
                continue;
            }
            // a revocation carries the heads the revoker had seen of each document it affects: note
            // what the owner's copy holds of each now, the changes of the revoked node it retains
            let affected: Vec<usize> = match op {
                AclOp::Revoke { doc, .. } => vec![doc],
                AclOp::GroupRemove { group, .. } => (0..self.ledgers.len())
                    .filter(|&doc| self.acl.docs[doc].group == Some(group))
                    .collect(),
                AclOp::Grant { .. } | AclOp::GroupAdd { .. } => Vec::new(),
            };
            for doc in affected {
                let seen = observe(&self.who(owner), self.ledgers[doc].id, true)
                    .await
                    .map(|obs| obs.tokens)
                    .unwrap_or_default();
                self.ledgers[doc].retained.entry(node).or_insert(seen);
            }
            let whom = self.id(node);
            let hive = &self.who(owner);
            let done = match op {
                AclOp::Grant { doc, power, .. } => {
                    hive.grant_doc_access(self.ledgers[doc].id, whom, power)
                        .await
                }
                AclOp::Revoke { doc, .. } => {
                    hive.revoke_doc_access(self.ledgers[doc].id, whom).await
                }
                AclOp::GroupAdd { group, power, .. } => {
                    hive.add_member_to_group(whom, self.group_ids[group], power)
                        .await
                }
                AclOp::GroupRemove { group, .. } => {
                    hive.remove_member_from_group(whom, self.group_ids[group])
                        .await
                }
            };
            done.unwrap_or_else(|error| self.fail(format!("{op:?} by node {owner}: {error:?}")));
            self.acl.apply(op);
            self.note(format!("by node {owner}: {op:?}"));
            return;
        }
    }

    /// Make `carrier` hold (read) every document `reader` may read and `carrier` has no standing
    /// on, as the owner of each does, so that `reader` can be served by `carrier` alone.
    async fn make_carrier(&mut self, carrier: usize, reader: usize) {
        for doc in 0..self.ledgers.len() {
            if self.acl.may_read(doc, reader) && self.acl.effective(doc, carrier).is_none() {
                let op = AclOp::Grant {
                    doc,
                    node: carrier,
                    power: Power::Read,
                };
                if !self.acl.allows(op) {
                    continue;
                }
                let owner = self.acl.docs[doc].owner;
                self.who(owner)
                    .grant_doc_access(self.ledgers[doc].id, self.id(carrier), Power::Read)
                    .await
                    .unwrap_or_else(|error| self.fail(format!("{op:?}: {error:?}")));
                self.acl.apply(op);
                self.note(format!("by node {owner}: {op:?} (a carrier)"));
            }
        }
    }

    // ## Writes

    /// Whether `node` can write `doc` now: the tree holds the document and the live copy has caught
    /// up to it (a document parked on keys that have not arrived makes a write wait for them), and
    /// the node knows it is an editor.
    async fn writable(&self, node: usize, doc: usize) -> bool {
        if !self.acl.may_edit(doc, node) {
            return false;
        }
        let held = self
            .who(node)
            .doc_head_state(&self.ledgers[doc].id)
            .await
            .is_some_and(|state| state.tree_rev > 0 && state.automerge_heads_rev == state.tree_rev);
        let knows = self
            .who(node)
            .agent_access_on(self.id(node), Identifier::from(self.ledgers[doc].id))
            .await
            .is_some_and(Power::is_editor);
        held && knows
    }

    /// The nodes that lost `doc` and that `node` already knows lost it: what `node` writes now is
    /// encrypted past their access.
    async fn blind_readers(&self, node: usize, doc: usize) -> Vec<usize> {
        let id = self.ledgers[doc].id;
        let mut blind = Vec::new();
        for reader in 0..self.seats.len() {
            if self.acl.lost(doc, reader)
                && self
                    .who(node)
                    .agent_access_on(self.id(reader), Identifier::from(id))
                    .await
                    .is_none()
            {
                blind.push(reader);
            }
        }
        blind
    }

    /// What `node`'s copy of `doc` holds, which is the ancestry of what it writes next; `None`
    /// when the copy cannot be read now (the probe gave up). An unknown ancestry must not be
    /// recorded as an empty one: the model withholds a write when anything its writer's copy held
    /// was withheld, so an empty ancestry would let a withheld descendant look admissible and make
    /// a healthy cluster wait for a write the hive correctly withholds.
    async fn ancestry(&self, node: usize, doc: usize) -> Option<BTreeSet<String>> {
        observe(&self.who(node), self.ledgers[doc].id, true)
            .await
            .ok()
            .map(|obs| obs.tokens)
    }

    /// The writes `tokens` of `node` to `doc` were acknowledged: the readers are owed them, and
    /// the nodes in `blind` must never hold them.
    fn acknowledge(
        &mut self,
        node: usize,
        doc: usize,
        tokens: &[String],
        pre: &BTreeSet<String>,
        blind: &[usize],
    ) {
        for token in tokens {
            for &reader in blind {
                self.ledgers[doc]
                    .poison
                    .entry(reader)
                    .or_default()
                    .insert(token.clone());
            }
            self.ledgers[doc].tokens.insert(token.clone(), node);
            self.ledgers[doc].pre.insert(token.clone(), pre.clone());
        }
    }

    async fn write(&mut self, mask: &Mask) {
        let mut candidates = Vec::new();
        for &node in &mask.actors {
            for doc in 0..self.ledgers.len() {
                if self.writable(node, doc).await {
                    candidates.push((node, doc));
                }
            }
        }
        if candidates.is_empty() {
            return;
        }
        let (node, doc) = candidates[self.rng.gen_range(0..candidates.len())];
        let kind = match self.rng.gen_range(0..10) {
            0..=3 => WriteKind::Put,
            4..=5 => WriteKind::Delete,
            6..=7 => WriteKind::Splice,
            _ => WriteKind::Burst,
        };
        let blind = self.blind_readers(node, doc).await;
        let Some(pre) = self.ancestry(node, doc).await else {
            self.note(format!(
                "node {node} d{doc}: its copy could not be read, so the write is skipped"
            ));
            return;
        };
        self.note(format!("node {node} is writing d{doc} ({kind:?})"));
        let tokens = match kind {
            WriteKind::Burst => {
                let count = self.rng.gen_range(2..6);
                self.burst(node, doc, count).await
            }
            other => vec![self.single(node, doc, other).await],
        };
        self.acknowledge(node, doc, &tokens, &pre, &blind);
        self.note(format!(
            "node {node} writes d{doc} {kind:?} {tokens:?} (blind to {blind:?})"
        ));
    }

    async fn single(&mut self, node: usize, doc: usize, kind: WriteKind) -> String {
        let token = self.token();
        let key = format!("k{}", self.rng.gen_range(0..4));
        let value = format!("{token}-{}", self.rng.gen_range(0..1000));
        let (at, cut) = (
            self.rng.gen_range(0..1000usize),
            self.rng.gen_range(0..3usize),
        );
        let handle = self.handle(node, doc).await;
        let edit = DocEdit::plain(move |tx| match kind {
            WriteKind::Put => tx.put(ROOT, key, value),
            WriteKind::Delete => {
                if tx.get(ROOT, &key)?.is_some() {
                    tx.delete(ROOT, key)
                } else {
                    tx.put(ROOT, key, value)
                }
            }
            WriteKind::Splice => match tx.get(ROOT, "t")? {
                Some((automerge::Value::Object(ObjType::Text), text)) => {
                    let length = tx.length(&text);
                    let at = at % (length + 1);
                    tx.splice_text(&text, at, cut.min(length - at) as isize, &value)
                }
                _ => tx.put(ROOT, key, value),
            },
            WriteKind::Burst => unreachable!("a burst goes through ingest"),
        })
        .commit_with(CommitOptions::default().with_message(token.clone()));
        handle
            .edit(edit)
            .await
            .unwrap_or_else(|error| self.fail(format!("node {node} write to d{doc}: {error:?}")));
        token
    }

    /// `count` changes an external author makes on a copy of the node's document, handed in as one
    /// burst.
    async fn burst(&mut self, node: usize, doc: usize, count: usize) -> Vec<String> {
        let (handle, changes, tokens) = self.burst_changes(node, doc, count).await;
        handle
            .ingest(changes)
            .await
            .unwrap_or_else(|error| self.fail(format!("node {node} burst to d{doc}: {error:?}")));
        tokens
    }

    /// The burst of `burst`, built and not yet handed in: the node's handle on the document, the
    /// changes, and their tokens.
    async fn burst_changes(
        &mut self,
        node: usize,
        doc: usize,
        count: usize,
    ) -> (
        super::super::nodes::ActingHandle,
        Vec<automerge::Change>,
        Vec<String>,
    ) {
        let handle = self.handle(node, doc).await;
        let bytes = handle
            .export()
            .await
            .unwrap_or_else(|error| self.fail(format!("node {node} export of d{doc}: {error:?}")));
        let mut external = Automerge::load(&bytes).expect("the export loads");
        let base = external.get_heads();
        let actor: [u8; 16] = self.rng.r#gen();
        external.set_actor(ActorId::from(actor.as_slice()));
        let mut tokens = Vec::new();
        for _ in 0..count {
            let token = self.token();
            let key = format!("b{}", self.rng.gen_range(0..3));
            let value = format!("{token}-{}", self.rng.gen_range(0..1000));
            let message = token.clone();
            external
                .transact_with::<_, _, automerge::AutomergeError, _>(
                    |_| CommitOptions::default().with_message(message),
                    |tx| tx.put(ROOT, key, value),
                )
                .unwrap_or_else(|_| self.fail("the external author's change"));
            tokens.push(token);
        }
        let changes = external.get_changes(&base);
        (handle, changes, tokens)
    }

    // ## Restarts

    /// What an individual holds that a restart must not lose: the revision of each tree its hive
    /// stores (ciphertext, readable or not), and for an editor the tokens it can read now.
    async fn held_by(&self, node: usize) -> Held {
        let mut held = Held::default();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            if let Some(state) = self.who(node).doc_head_state(&ledger.id).await {
                held.trees.insert(doc, state.tree_rev);
                held.shapes
                    .insert(doc, (state.loose_commits, state.fragments));
            }
            if !self.is_relay(node)
                && self.acl.may_read(doc, node)
                && let Ok(obs) = observe(&self.who(node), ledger.id, true).await
            {
                held.tokens.insert(doc, obs.tokens);
            }
        }
        held
    }

    /// Stop a hive and open it again on its database, as a crash does: the transports of every
    /// individual of it are cut and its peers are not waited on, so their sessions with it end
    /// when they notice, which may be after the hive is back and connected to them again (the new
    /// connection then replaces the old).
    async fn restart(&mut self, host: usize) {
        let members = self.individuals_of(host);
        // a handle keeps its hive from stopping
        self.interested
            .retain(|(node, ..)| self.seats[*node].0 != host);
        let mut before = Vec::new();
        for &node in &members {
            before.push((node, self.held_by(node).await));
        }
        for &node in &members {
            self.cut_links_of(node);
        }
        self.note(format!(
            "restart hive {host} ({members:?}), which holds {:?}",
            before
                .iter()
                .map(|(node, held)| (node, &held.trees, &held.tokens))
                .collect::<Vec<_>>()
        ));
        self.hosts[host].restart().await;
        for (node, held) in before {
            self.reopened(node, held).await;
        }
    }

    /// An individual stops serving and serves again on an endpoint of its own, while its hive and
    /// the individuals that share it run on: its connections end, and nothing of its siblings'
    /// does (P9: the Hub's connections are keyed by (peer, individual), so a peer's connection to
    /// one individual of a hive is not its connection to another).
    async fn cycle_serving(&mut self, node: usize) {
        let (host, slot) = self.seats[node];
        self.cut_links_of(node);
        self.note(format!("individual {node} stops serving"));
        self.hosts[host].stop_serving(slot).await;
        self.check_sessions_stand(&[node]);
        let millis = self.rng.gen_range(1..40);
        tokio::time::sleep(Duration::from_millis(millis)).await;
        self.hosts[host].serve(slot).await;
        self.check_sessions_stand(&[node]);
        self.note(format!("individual {node} serves again"));
    }

    /// Kill a hive while a burst one of its individuals is writing is in flight, and open it again
    /// on its database: no shutdown, so nothing is drained and nothing is told, every task of the
    /// hive and its nodes ends where it stands ([`Host::kill`]), and the transports go with it.
    /// The crash point is the number of scheduler turns the burst has run when the hive dies (a
    /// draw from the seed, from before the burst is handed in to after it was answered).
    ///
    /// A burst that was answered before the hive died was acknowledged and is owed like any
    /// write. One that was not has an outcome nobody learned: it is in [`Ledger::unknown`], owed
    /// to no reader, and the law is that at the next quiet it is in the document entirely or not at
    /// all ([`judge_doc`](Self::judge_doc)).
    async fn crash(&mut self, host: usize) {
        let members = self.individuals_of(host);
        self.interested
            .retain(|(node, ..)| self.seats[*node].0 != host);
        let mut before = Vec::new();
        for &node in &members {
            before.push((node, self.held_by(node).await));
        }
        let mut writable = Vec::new();
        for &node in &members {
            for doc in 0..self.ledgers.len() {
                if self.writable(node, doc).await {
                    writable.push((node, doc));
                }
            }
        }
        let mut inflight = None;
        if !writable.is_empty() {
            let (node, doc) = writable[self.rng.gen_range(0..writable.len())];
            // a write past a revoked reader's access is poison for it and a revoked author's
            // changes are withheld by design, which would make a partly withheld burst look half
            // applied: the script only crashes a burst that has neither question, and only one
            // whose ancestry it knows (an unknown one would under-withhold its descendants)
            if self.blind_readers(node, doc).await.is_empty()
                && !self.acl.lost(doc, node)
                && let Some(pre) = self.ancestry(node, doc).await
            {
                let count = self.rng.gen_range(2..6);
                let (handle, changes, tokens) = self.burst_changes(node, doc, count).await;
                let task = tokio::spawn(async move { handle.ingest(changes).await.map(drop) });
                inflight = Some((node, doc, tokens, pre, task));
            }
        }
        // The crash point, in turns of the runtime's run queue ([`sim_rs::turn`]) after the burst
        // was handed in, log-uniform: how many it takes is not known, so the points are spread over
        // its orders of magnitude.
        for _ in 0..1u32 << self.rng.gen_range(0..12) {
            sim_rs::turn().await;
        }
        // the operation dies with the process: its caller is gone
        let answered = match inflight {
            Some((node, doc, tokens, pre, task)) => {
                task.abort();
                match task.await {
                    Ok(Ok(())) => Some((node, doc, tokens, pre, true)),
                    Ok(Err(error)) => self.fail(format!(
                        "node {node} burst to d{doc} before its crash: {error:?}"
                    )),
                    Err(_) => Some((node, doc, tokens, pre, false)),
                }
            }
            None => None,
        };
        for &node in &members {
            self.cut_links_of(node);
        }
        self.note(format!(
            "crash hive {host} ({members:?}), which holds {:?}; in flight: {:?}",
            before
                .iter()
                .map(|(node, held)| (node, &held.trees, &held.tokens))
                .collect::<Vec<_>>(),
            answered
                .as_ref()
                .map(|(node, doc, tokens, _, acked)| (node, doc, tokens, acked))
        ));
        self.hosts[host].kill().await;
        match answered {
            Some((node, doc, tokens, pre, true)) => {
                self.acknowledge(node, doc, &tokens, &pre, &[]);
            }
            Some((node, doc, tokens, _, false)) => self.ledgers[doc].unknown.push(Unknown {
                writer: node,
                tokens: tokens.into_iter().collect(),
            }),
            None => {}
        }
        for (node, held) in before {
            self.reopened(node, held).await;
        }
    }

    /// Cut every transport of every connection of `node`.
    fn cut_links_of(&mut self, node: usize) {
        let linked: Vec<(usize, usize)> = self
            .links
            .keys()
            .copied()
            .filter(|&(a, b)| a == node || b == node)
            .collect();
        for key in linked {
            self.links
                .remove(&key)
                .expect("the link is held")
                .iter()
                .for_each(Wire::cut);
        }
    }

    /// `node`'s hive is open again on its database: what is stored is what was stored, with no
    /// peer to ask, so no tree went back; and what it could read it owes at the next quiet.
    async fn reopened(&mut self, node: usize, before: Held) {
        for (&doc, &shape) in &before.shapes {
            let now = self.who(node).doc_head_state(&self.ledgers[doc].id).await;
            let now = now.map(|state| (state.loose_commits, state.fragments));
            if now != Some(shape) {
                self.note(format!(
                    "node {node} d{doc}: (loose commits, fragments) {shape:?} before its restart, {now:?} after"
                ));
            }
        }
        for (&doc, &rev) in &before.trees {
            let now = self.who(node).doc_head_state(&self.ledgers[doc].id).await;
            if now.is_none_or(|state| state.tree_rev < rev) {
                self.fail(format!(
                    "node {node} lost d{doc}'s tree across a restart: revision {rev} before, {now:?} after"
                ));
            }
        }
        // What it could read it reads again, but not at once: a document whose tree holds commits
        // that arrived before the keyhive events that open them is parked, and its reads wait for
        // a peer to send those events. So the tokens are owed at the next quiet.
        self.owed.push((node, before.tokens));
    }

    // ## Individuals of one hive

    /// The (individual, document) pairs where the individual has never had standing over the
    /// document, though its hive may hold it (through a sibling, or a peer that granted another).
    fn without_standing(&self) -> Vec<(usize, usize)> {
        let mut pairs = Vec::new();
        for doc in 0..self.ledgers.len() {
            for node in self.editors() {
                if !self.acl.ever.contains(&(doc, node)) {
                    pairs.push((node, doc));
                }
            }
        }
        pairs
    }

    /// Isolation: an individual with no standing over a document neither reads it nor writes it,
    /// whether or not another individual of its hive holds it, and what it tried to write is held
    /// by no reader ([`judge_doc`](Self::judge_doc)).
    async fn intrude(&mut self) {
        let mut held = Vec::new();
        for (node, doc) in self.without_standing() {
            if self
                .who(node)
                .doc_head_state(&self.ledgers[doc].id)
                .await
                .is_some()
            {
                held.push((node, doc));
            }
        }
        if held.is_empty() {
            return;
        }
        let (node, doc) = held[self.rng.gen_range(0..held.len())];
        let id = self.ledgers[doc].id;
        // a sibling's standing makes the hive read it, which is no leak: the read is refused only
        // when no individual of the hive ever stood over the document
        if !self.hive_ever(doc, node)
            && let Ok(obs) = observe(&self.who(node), id, true).await
        {
            self.fail(format!(
                "isolation: individual {node} has no standing over d{doc}, nor has its hive, and reads it ({:?})",
                obs.tokens
            ));
        }
        let token = self.token();
        self.intrusions.insert(token.clone());
        let handle = self.handle(node, doc).await;
        let edit = DocEdit::plain({
            let token = token.clone();
            move |tx| tx.put(ROOT, "intrusion", token)
        })
        .commit_with(CommitOptions::default().with_message(token));
        if handle.edit(edit).await.is_ok() {
            self.fail(format!(
                "isolation: individual {node} has no standing over d{doc} and its write was accepted"
            ));
        }
        self.note(format!("individual {node} was refused d{doc}"));
    }

    /// No cross-individual leakage of ephemeral payloads: an individual publishes on a document's
    /// topic while individuals of the cluster with no standing over it listen to the topic, and
    /// none opens what it sent.
    async fn whisper(&mut self) {
        let mut candidates = Vec::new();
        for doc in 0..self.ledgers.len() {
            for node in self.editors() {
                if self.acl.may_read(doc, node)
                    && !self.acl.lost(doc, node)
                    && self
                        .who(node)
                        .doc_head_state(&self.ledgers[doc].id)
                        .await
                        .is_some()
                {
                    candidates.push((node, doc));
                }
            }
        }
        if candidates.is_empty() {
            return;
        }
        let (publisher, doc) = candidates[self.rng.gen_range(0..candidates.len())];
        let id = self.ledgers[doc].id;
        drop(self.handle(publisher, doc).await);
        let Some(topic) = self.who(publisher).node().ephemeral().document_topic(id) else {
            return;
        };
        let mut listeners = Vec::new();
        for (node, other) in self.without_standing() {
            if other == doc && self.who(node).doc_head_state(&id).await.is_some() {
                // the individual's view of the document, so that a payload it were sent would be
                // opened with the keys of that view
                drop(self.handle(node, doc).await);
                let heard = self
                    .who(node)
                    .node()
                    .ephemeral()
                    .subscribe(Filter::new(topic))
                    .await;
                listeners.push((node, heard));
            }
        }
        let access = self
            .who(publisher)
            .agent_access_on(self.id(publisher), Identifier::from(id))
            .await;
        self.note(format!(
            "individual {publisher} (model {:?}, keyline {access:?}) publishes on d{doc}",
            self.acl.effective(doc, publisher)
        ));
        let payload = format!("whisper-{}", self.token()).into_bytes();
        // no key yet for the epoch is not a leak, and nothing is sent
        let sent = self
            .who(publisher)
            .node()
            .ephemeral()
            .publish(topic, payload.clone())
            .await
            .is_ok();
        tokio::time::sleep(Duration::from_millis(300)).await;
        for (node, heard) in &listeners {
            while let Some(Some(event)) = heard.recv().now_or_never() {
                if event.payload == payload {
                    self.fail(format!(
                        "individual {node} has no standing over d{doc} and heard what individual {publisher} published on its topic"
                    ));
                }
            }
        }
        self.note(format!(
            "individual {publisher} whispers on d{doc} (sent {sent}) to {} unstanding listeners",
            listeners.len()
        ));
    }

    /// An individual takes interest in a document through a handle it keeps (at most three are
    /// kept), whether it stands over the document or not.
    async fn take_interest(&mut self) {
        if self.interested.len() >= 3 {
            self.interested.remove(0);
        }
        if self.ledgers.is_empty() {
            return;
        }
        let doc = self.rng.gen_range(0..self.ledgers.len());
        let editors = self.editors();
        let node = editors[self.rng.gen_range(0..editors.len())];
        let id = self.ledgers[doc].id;
        if self.who(node).doc_head_state(&id).await.is_none() {
            return;
        }
        let acting = self.who(node);
        let hive: &std::sync::Arc<crate::BigHive<Db>> = &acting;
        let handle = hive
            .get_doc(&id, crate::OpenOptions::interested(acting.me))
            .await
            .expect("the hive is not draining");
        self.interested.push((node, doc, handle));
        self.ever_interested.insert((node, doc));
        self.note(format!("individual {node} takes interest in d{doc}"));
        self.probe_interest();
    }

    /// **Closure** (audit 142, F1): what an endpoint lists to a remote it can also serve to that
    /// remote. Every document the endpoint of a serving individual lists in the part of another
    /// individual (another hive: siblings are never connected) is one the serving individual
    /// itself holds `Relay` or more over, which is what its tree policy asks before it serves the
    /// fetch that follows the listing. A listing that outruns that links the individual to its
    /// siblings (the peer is shown what only a sibling holds) and leaves the peer fetching what
    /// is refused for ever.
    ///
    /// Why the models missed it: every model assumed one individual per hive, where the node is
    /// the identity and what a hive lists is what the node serves. The part store is the hive's,
    /// so the leak exists only with siblings; and no earlier law read what a peer is *shown* on an
    /// endpoint (they read documents, demand sets and payloads), nor what a stuck driver retries
    /// (a pulled document the peer already held is settled by the heads-equality shortcut).
    ///
    /// **A revocation in flight is not a leak** (audit 143b): an endpoint judges a listing when
    /// the part is read, so a read just before the serving individual's standing was revoked (the
    /// keyhive event of the removal lands asynchronously) lists a document that the next read
    /// retracts. The law therefore fails a listing only if the endpoint still lists the document
    /// *after* the individual was seen to hold no standing over it
    /// ([`listed_without_standing`](super::super::nodes::Seat::listed_without_standing)); it first
    /// read the listing and the standing as two moments and failed on the revocation between them
    /// (seed 20135: a group member removed from the group of the document, individual 1 listing it
    /// to individual 3).
    ///
    /// Why the models missed that: the checks of the simulation read a quiet hive, and the
    /// stress law ran after each step with the keyline events of the step still arriving at the
    /// siblings; with one individual a listing and its standing are one store written by one
    /// task, with several the standing moves under the probe.
    async fn probe_listing(&self) {
        for node in 0..self.seats.len() {
            if !self.who(node).serving() {
                continue;
            }
            for peer in 0..self.seats.len() {
                if self.host_of(peer) == self.host_of(node) {
                    continue;
                }
                let listed = self.who(node).listed_to(self.id(peer)).await;
                let unbacked = self
                    .who(node)
                    .listed_without_standing(self.id(peer), listed)
                    .await;
                if let Some((doc, held)) = unbacked.first() {
                    self.fail(format!(
                        "individual {node} lists {doc:?} to individual {peer} with standing {held:?} of its own"
                    ));
                }
            }
        }
    }

    /// No cross-individual leakage of interest: the demand set of an individual names only
    /// documents it took interest in itself, whatever its siblings asked for.
    fn probe_interest(&self) {
        for node in 0..self.seats.len() {
            let acting = self.who(node);
            for subject in acting.interests(acting.me).borrow().iter() {
                let crate::Subject::Document(id) = subject else {
                    continue;
                };
                let doc = self.ledgers.iter().position(|ledger| ledger.id == *id);
                if !doc.is_some_and(|doc| self.ever_interested.contains(&(node, doc))) {
                    self.fail(format!(
                        "individual {node} demands {subject:?}, which it never took interest in"
                    ));
                }
            }
        }
    }

    // ## The laws

    /// The laws that hold at every step and not only at a quiet point. In the simulation these are
    /// the continuous checkers of its safety properties (design section 3):
    ///
    /// - S2, no unauthorized read: the relay never hydrates a document; no revoked node holds what
    ///   was written past its access ([`probe_leaks`](Self::probe_leaks)).
    /// - S3, no unauthorized state accepted: the same probe, for the poison writes made after the
    ///   writer learned of a revocation.
    /// - S4, ciphertext-only observers: no frame a relay carries holds the plaintext marker.
    ///
    /// S1 (nothing acknowledged is lost) and S5 (duplicated and reordered deliveries change no final
    /// state) are judged where their subject is a final state, at each quiet point
    /// ([`judge_doc`](Self::judge_doc)), over a network that duplicates and spikes.
    async fn check_every_step(&mut self) {
        assert_eq!(
            self.relay_host
                .map_or(0, |host| self.hosts[host].hive().documents_running()),
            0,
            "the relay started a Document"
        );
        if let Some(leak) = self
            .sim
            .as_ref()
            .and_then(|sim| sim.leaks().into_iter().next())
        {
            self.fail(format!("S4: {leak}"));
        }
        if self.step.is_multiple_of(5) {
            self.probe_leaks().await;
            self.probe_interest();
            self.probe_listing().await;
        }
    }

    /// No revoked node holds what was written past its access, as far as it can still be asked.
    async fn probe_leaks(&mut self) {
        for (doc, node) in self.acl.lost_pairs() {
            if self.is_relay(node) {
                continue;
            }
            let Some(poison) = self.hive_poison(doc, node) else {
                continue;
            };
            if let Ok(obs) = observe(&self.who(node), self.ledgers[doc].id, true).await {
                let leaked: Vec<_> = obs.tokens.intersection(&poison).collect();
                if !leaked.is_empty() {
                    self.fail(format!(
                        "node {node} read d{doc} after its revocation: it holds {leaked:?}"
                    ));
                }
            }
        }
    }

    /// Leave the links among `members` as `shape` says, wait until they are quiet and judge the
    /// laws. `members` are the nodes expected to have caught up with each other: the others may
    /// be away.
    async fn settle(&mut self, members: &[usize], shape: Shape) {
        // liveness is judged with the network healed: every link up, no partition drawn until the
        // quiet is judged (spikes and duplicates stay on, convergence is meant to hold under them)
        if let Some(sim) = &self.sim {
            sim.net().quiesce();
        }
        self.reshape(members, shape).await;
        self.note(format!("settle among {members:?} ({shape:?})"));
        let began = Instant::now();
        let mut stable: Option<(String, Instant)> = None;
        let mut reported = Instant::now();
        let mut untold_since: Option<Instant> = None;
        // A settle never makes a write, so a pass that leaves every document's heads, every
        // reader's held tokens and every stored tree where they were has made no progress: the
        // cluster is stuck, not slow. This is the real transports' bound (the 60s absolute below
        // is the simulation's deterministic backstop): without it a stall is only ever the test
        // runner's kill, minutes later, with nothing said.
        let mut progressed: Option<(String, Instant)> = None;
        loop {
            self.step += 1;
            let mut pending = self.check_model_matches_keyhive().await;
            // The law is judged against its own, shorter deadline: a hive that was not told is
            // told within a few rounds, and when it is not, the run is busy retrying what the
            // untold hive cannot do, which costs wall time per virtual second. The bound holds on
            // every transport: a hive that was not told within 20s is a defect, not a slow link,
            // and on a real one the settle's own 60s bound is reached only after the test runner
            // has killed the run with nothing said (seed 1 without the sibling notification hung
            // so, 240s wall).
            let untold = self.check_hive_tells_its_peers(members).await;
            if untold.is_empty() {
                untold_since = None;
            } else if untold_since.get_or_insert_with(Instant::now).elapsed()
                > Duration::from_secs(20)
            {
                self.fail(format!(
                    "a hive was not told what it learned, still after {:?}:\n  {}",
                    untold_since.expect("set above").elapsed(),
                    untold.join("\n  ")
                ));
            }
            pending.extend(untold);
            // Hub keys are (peer, individual) (P9): a connection that is held and alive has its
            // session on both ends, whatever else the individuals of either hive do
            for (&(a, b), wires) in &self.links {
                let (ida, idb) = (self.id(a), self.id(b));
                if wires.iter().all(|wire| !wire.is_dead())
                    && !(self.who(a).node().has_session(idb) && self.who(b).node().has_session(ida))
                {
                    pending.push(format!("the connection {a}-{b} is up and has no session"));
                }
            }
            // Everything a pending can be waiting on, as far as it can be named: the pending text
            // itself (a head, a held token, a stored tree, a Keyline answer, a session — whatever
            // the message states) plus the progress numbers `judge_doc` adds below. Any change is
            // progress; a minute of identical text is a stuck cluster and not a slow one.
            let mut fingerprint = format!("{pending:?};");
            for doc in 0..self.ledgers.len() {
                self.judge_doc(doc, members, &mut pending, &mut fingerprint)
                    .await;
            }
            for (node, held) in &self.owed {
                if !members.contains(node) {
                    continue;
                }
                for (&doc, tokens) in held {
                    let id = self.ledgers[doc].id;
                    // What it could read before its restart, the model may have revoked since (a
                    // group it left while apart, a grant it lost): then nothing is owed, and
                    // waiting for its Keyline to report a power the model no longer grants would
                    // never end. A restart snapshots what the node could read, not what it may
                    // still read.
                    if !self.acl.may_read(doc, *node) {
                        continue;
                    }
                    let told = self
                        .who(*node)
                        .agent_access_on(self.id(*node), Identifier::from(id))
                        .await;
                    if !told.is_some_and(Power::is_reader) {
                        // Still a reader in the model, so its Keyline must learn that again; a
                        // check that skipped it here would discharge the obligation without ever
                        // testing it.
                        pending.push(format!(
                            "d{doc}: node {node} was owed {:?} across its restart, but its Keyline does not say it may read yet ({told:?})",
                            tokens
                        ));
                        continue;
                    }
                    // A restart rebuilds the document from the tree, which applies the verdicts the
                    // hive reached while it ran: what the hive withholds by design (a revoked
                    // author's change outside the watermark and its descendants, honest ones
                    // included) was readable before, if the revocation had not reached the node,
                    // and is not after. The same model decides it as for the acknowledged writes.
                    let withheld =
                        self.ledgers[doc].withheld(|writer| self.acl.revoked_author(doc, writer));
                    match observe(&self.who(*node), id, true).await {
                        Ok(obs)
                            if tokens.iter().all(|token| {
                                obs.tokens.contains(token) || withheld.contains(token)
                            }) => {}
                        Ok(obs) => pending.push(format!(
                            "d{doc}: node {node} lost {:?} across its restart; it holds {:?}",
                            tokens
                                .difference(&obs.tokens)
                                .filter(|token| !withheld.contains(*token))
                                .collect::<Vec<_>>(),
                            obs.chain
                        )),
                        Err(Unready::Unreadable) => pending.push(format!(
                            "d{doc}: node {node} cannot read what it read before its restart: the document is unreadable"
                        )),
                        Err(why) => {
                            let diag = self.stuck_diag(*node, doc).await;
                            pending.push(format!(
                                "d{doc}: node {node} cannot read what it read before its restart: {why:?}; {diag}"
                            ))
                        }
                    }
                }
            }
            // no progress for a minute with something still pending is a stuck cluster on every
            // transport: the fingerprint moves whenever any pending names something new, when a
            // document's heads, a reader's held tokens or a stored tree moves, and a settle makes
            // no writes of its own. This does not fail a slow settle that is still moving.
            if pending.is_empty() {
                progressed = None;
            } else {
                let unchanged = progressed
                    .as_ref()
                    .is_some_and(|(last, _)| *last == fingerprint);
                if !unchanged {
                    progressed = Some((fingerprint.clone(), Instant::now()));
                } else if let Some((_, since)) = &progressed
                    && since.elapsed() > Duration::from_secs(60)
                {
                    self.fail(format!(
                        "no progress for {:?}, still pending:\n  {}",
                        since.elapsed(),
                        pending.join("\n  ")
                    ));
                }
            }
            // virtual time is free, so a generous bound is a deterministic failure and not a hang
            if self.sim.is_some()
                && began.elapsed() > Duration::from_secs(60)
                && !pending.is_empty()
            {
                self.fail(format!(
                    "not quiet after {:?}, still pending:\n  {}",
                    began.elapsed(),
                    pending.join("\n  ")
                ));
            }
            if pending.is_empty() {
                match &stable {
                    Some((last, since)) if *last == fingerprint => {
                        if since.elapsed() >= Duration::from_millis(400) {
                            break;
                        }
                    }
                    _ => stable = Some((fingerprint, Instant::now())),
                }
            } else {
                stable = None;
                if reported.elapsed() >= Duration::from_secs(10) {
                    reported = Instant::now();
                    self.note(format!(
                        "not quiet after {:?}, still pending:\n  {}",
                        began.elapsed(),
                        pending.join("\n  ")
                    ));
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.owed.retain(|(node, _)| !members.contains(node));
        if let Some(sim) = &self.sim {
            sim.net().resume();
        }
        self.note(format!("quiet after {:?}", began.elapsed()));
    }

    /// The owner of each document says each node holds the power the model computes.
    async fn check_model_matches_keyhive(&self) -> Vec<String> {
        let mut wrong = Vec::new();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            let owner = self.acl.docs[doc].owner;
            for node in 0..self.seats.len() {
                let said = self
                    .who(owner)
                    .agent_access_on(self.id(node), Identifier::from(ledger.id))
                    .await;
                let expected = self.acl.effective(doc, node);
                if said != expected {
                    wrong.push(format!(
                        "d{doc}: the owner (node {owner}) says node {node} holds {said:?}, the model says {expected:?}"
                    ));
                }
            }
        }
        wrong
    }

    /// The law "what a hive learns, its individuals tell": for each document, every individual of
    /// `members` that stands on it and is in its owner's component (joined to the owner through
    /// individuals that stand on it, a hive's individuals joined to each other) sits in a hive
    /// whose Keyline holds the model's power of every individual over it. A hive's individuals
    /// share one Keyline, so this is the hive having learned what the owner's hive knows, which
    /// only the connections of *some* of its individuals may have carried; the others'
    /// connections have to tell their peers what arrived through them.
    async fn check_hive_tells_its_peers(&self, members: &[usize]) -> Vec<String> {
        let mut wrong = Vec::new();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            let owner = self.acl.docs[doc].owner;
            let component = self
                .components(doc, members)
                .into_iter()
                .find(|group| group.contains(&owner))
                .unwrap_or_default();
            // one asker per hive: its individuals share the one Keyline, so a second answers the same
            let askers: BTreeMap<usize, usize> = component
                .iter()
                .filter(|&&node| !self.is_relay(node))
                .map(|&node| (self.host_of(node), node))
                .collect();
            for &holder in askers.values() {
                for node in 0..self.seats.len() {
                    let said = self
                        .who(holder)
                        .agent_access_on(self.id(node), Identifier::from(ledger.id))
                        .await;
                    let expected = self.acl.effective(doc, node);
                    if said != expected {
                        wrong.push(format!(
                            "d{doc}: node {holder} (in the owner's component) says node {node} holds {said:?}, the model says {expected:?}: its hive was not told"
                        ));
                    }
                }
            }
        }
        wrong
    }

    /// Whether a revoked `node` can be told of its revocation among `members`: a live connection
    /// joins it to a node that has the owner's events, which are the owner and the nodes standing
    /// on the document that are joined to it by such connections. A node that is not a member of the document
    /// is not sent its events (keyhive sends an agent what its access reaches), so a revoked node
    /// whose only neighbours stand nowhere on the document learns nothing until the links change.
    fn told_by_owner(&self, doc: usize, node: usize, members: &[usize]) -> bool {
        let owner = self.acl.docs[doc].owner;
        let mut seen = BTreeSet::from([owner]);
        let mut frontier = vec![owner];
        while let Some(at) = frontier.pop() {
            for other in members.iter().copied() {
                if !seen.contains(&other)
                    && other != node
                    && self.acl.effective(doc, other).is_some()
                    && self.joined(at, other)
                {
                    seen.insert(other);
                    frontier.push(other);
                }
            }
        }
        seen.iter().any(|&holder| self.joined(holder, node))
    }

    /// The nodes of `members` that stand on `doc`, grouped by the live connections that join
    /// them through nodes that stand on it: ciphertext and keyhive events travel only through
    /// those. What one group holds is owed to its other members, and to no member of another.
    fn components(&self, doc: usize, members: &[usize]) -> Vec<BTreeSet<usize>> {
        let mut groups: Vec<BTreeSet<usize>> = Vec::new();
        for &start in members {
            if self.acl.effective(doc, start).is_none() || groups.iter().any(|g| g.contains(&start))
            {
                continue;
            }
            let mut seen = BTreeSet::from([start]);
            let mut frontier = vec![start];
            while let Some(at) = frontier.pop() {
                for &other in members {
                    if !seen.contains(&other)
                        && self.acl.effective(doc, other).is_some()
                        && self.joined(at, other)
                    {
                        seen.insert(other);
                        frontier.push(other);
                    }
                }
            }
            groups.push(seen);
        }
        groups
    }

    async fn judge_doc(
        &self,
        doc: usize,
        members: &[usize],
        pending: &mut Vec<String>,
        fingerprint: &mut String,
    ) {
        let ledger = &self.ledgers[doc];
        let mark = pending.len();
        let id = ledger.id;
        // Only the component of the owner is owed the document: the owner holds every grant and
        // revocation of it, and a standing node it is not joined to has nothing that tells it of
        // the latest ones (the final settle, over the full mesh, joins them all).
        let owner = self.acl.docs[doc].owner;
        let groups: Vec<_> = self
            .components(doc, members)
            .into_iter()
            .filter(|group| group.contains(&owner))
            .collect();
        let owed = |node: usize| groups.iter().any(|group| group.contains(&node));
        let mut seen: Vec<(usize, Obs)> = Vec::new();
        for &node in members {
            if self.is_relay(node) {
                continue;
            }
            if self.acl.may_read(doc, node) && owed(node) {
                match observe(&self.who(node), id, true).await {
                    Ok(obs) => {
                        let state = self.who(node).doc_head_state(&id).await.expect("held");
                        if state.automerge_heads_rev != state.tree_rev {
                            pending
                                .push(format!("d{doc}: node {node} has not caught up ({state:?})"));
                        }
                        let intruded: Vec<_> = obs.tokens.intersection(&self.intrusions).collect();
                        if !intruded.is_empty() {
                            self.fail(format!(
                                "isolation: node {node} holds d{doc} writes of an individual with no standing: {intruded:?}"
                            ));
                        }
                        seen.push((node, obs));
                    }
                    Err(why) => {
                        let diag = self.stuck_diag(node, doc).await;
                        pending.push(format!(
                            "d{doc}: reader node {node} cannot read yet: {why:?}; {diag}"
                        ));
                    }
                }
            } else if !self.acl.ever.contains(&(doc, node)) {
                // isolation: no individual of the hive ever stood over it, so the hive reads none
                // of it (a sibling's standing makes the hive read it, which is no leak)
                if !self.hive_ever(doc, node)
                    && let Ok(obs) = observe(&self.who(node), id, true).await
                {
                    self.fail(format!(
                        "isolation: node {node} never had standing over d{doc} and reads it ({:?})",
                        obs.tokens
                    ));
                }
            } else if self.acl.lost(doc, node) {
                // the revoked node learns it and is refused; while it still can read, it holds none
                // of what was written past its access
                let told = self
                    .who(node)
                    .agent_access_on(self.id(node), Identifier::from(id))
                    .await;
                if told.is_some() && self.told_by_owner(doc, node, members) {
                    let diag = self.stuck_diag(node, doc).await;
                    pending.push(format!(
                        "d{doc}: revoked node {node} has not learned it ({told:?}); {diag}"
                    ));
                }
                // while a sibling still stands the hive reads the document, which is no leak
                let poison = self.hive_poison(doc, node);
                match observe(&self.who(node), id, true).await {
                    Err(Unready::Unreadable | Unready::NotHeld | Unready::Waiting) => {}
                    Ok(_) if self.hive_may_read(doc, node) => {}
                    Ok(obs) => {
                        if told.is_none() {
                            pending.push(format!(
                                "d{doc}: revoked node {node} knows it is revoked and still reads"
                            ));
                        }
                        if let Some(poison) = &poison {
                            let leaked: Vec<_> = obs.tokens.intersection(poison).collect();
                            if !leaked.is_empty() {
                                self.fail(format!(
                                    "node {node} read d{doc} after its revocation: it holds {leaked:?}"
                                ));
                            }
                        }
                    }
                }
            }
        }
        // the readers of one component agree, and hold every write acknowledged to a writer of it
        // (minus what the hive withholds by design: see [`Ledger::withheld`])
        let withheld = ledger.withheld(|node| self.acl.revoked_author(doc, node));
        for group in &groups {
            let readers: Vec<&(usize, Obs)> = seen
                .iter()
                .filter(|(node, _)| group.contains(node))
                .collect();
            let expected: Vec<&String> = ledger
                .tokens
                .iter()
                .filter(|(token, writer)| group.contains(*writer) && !withheld.contains(*token))
                .map(|(token, _)| token)
                .collect();
            if let Some((first, reference)) = readers.first() {
                for (node, obs) in &readers {
                    if obs.heads != reference.heads {
                        pending.push(format!(
                            "d{doc}: node {node} has heads {:?}, node {first} has {:?}",
                            obs.heads, reference.heads
                        ));
                    } else if obs.value != reference.value {
                        self.fail(format!(
                            "d{doc}: nodes {first} and {node} agree on heads {:?} and differ on value:\n  {}\n  {}",
                            obs.heads, reference.value, obs.value
                        ));
                    }
                    let lacking: Vec<_> = expected
                        .iter()
                        .filter(|token| !obs.tokens.contains(**token))
                        .collect();
                    if !lacking.is_empty() {
                        let owner = self.acl.docs[doc].owner;
                        let owner_says = self
                            .who(owner)
                            .agent_access_on(self.id(*node), Identifier::from(id))
                            .await;
                        let diag = self.stuck_diag(*node, doc).await;
                        pending.push(format!(
                            "d{doc}: node {node} lacks acknowledged writes {lacking:?} ({diag}; its owner, node {owner}, says it holds {owner_says:?}; owner's tree {:?})",
                            self.who(owner).doc_head_state(&id).await
                        ));
                    }
                }
                *fingerprint += &format!("d{doc}:{:?};", reference.heads);
            }
            // held tokens per reader: a pull that is progressing moves this, and a settle that is
            // not moves nothing (see `progressed`)
            for (node, obs) in &seen {
                *fingerprint += &format!("d{doc}:{node}:{};", obs.tokens.len());
            }
            // A burst whose writer was killed before its answer is owed to no one, but it is one
            // write: with this document's readers in agreement and caught up (nothing of it pending
            // above), each holds all of its tokens or none.
            if pending.len() == mark {
                for unknown in &ledger.unknown {
                    // the hive withholds a revoked author's changes by design, which is not a
                    // burst half applied
                    if self.acl.lost(doc, unknown.writer) {
                        continue;
                    }
                    for (node, obs) in &readers {
                        let held = unknown.tokens.intersection(&obs.tokens).count();
                        if held != 0 && held != unknown.tokens.len() {
                            self.fail(format!(
                                "d{doc}: node {node} holds {held} of the {} changes of the burst node {} was writing when it was killed ({:?}): half applied",
                                unknown.tokens.len(),
                                unknown.writer,
                                unknown.tokens
                            ));
                        }
                    }
                }
            }
            // every node of a component that holds a reader holds the same tree, ciphertext
            // included: the relay's is the editors'
            if !group.iter().any(|&node| self.acl.may_read(doc, node)) {
                continue;
            }
            let mut trees = Vec::new();
            for &node in group {
                match self.who(node).tree_heads(&id).await {
                    Some(heads) => trees.push((node, heads)),
                    None => pending.push(format!("d{doc}: node {node} holds no tree yet")),
                }
            }
            if let Some((first, reference)) = trees.first() {
                for (node, heads) in &trees[1..] {
                    if heads != reference {
                        pending.push(format!(
                            "d{doc}: node {node} has tree heads {heads:?}, node {first} has {reference:?}"
                        ));
                    }
                }
                *fingerprint += &format!("tree d{doc}:{trees:?};");
            }
        }
        for relay in self.relays() {
            if !members.contains(&relay) {
                continue;
            }
            let standing = self
                .who(relay)
                .agent_access_on(self.id(relay), Identifier::from(id))
                .await;
            // learned from the owner's component, like any other standing
            if standing != Some(Power::Relay) && owed(relay) {
                pending.push(format!("d{doc}: the relay's standing is {standing:?}"));
            }
            assert_eq!(
                self.who(relay).documents_running(),
                0,
                "the relay started a Document"
            );
        }
    }

    async fn shutdown(mut self) {
        self.interested.clear();
        for host in self.hosts {
            host.shutdown().await;
        }
    }
}

/// What a node held before a restart.
#[derive(Default)]
struct Held {
    tokens: BTreeMap<usize, BTreeSet<String>>,
    trees: BTreeMap<usize, big_automata_rpc_core::Rev>,
    /// Each tree's loose commits and fragments, to see a restart (or a cover) change its shape.
    shapes: BTreeMap<usize, (usize, usize)>,
}

/// The two runs of the same shape: churn over every node for some phases, each settled over a
/// sparse topology but the last, which is settled over the full mesh.
async fn churn_run(
    name: &'static str,
    seed: u64,
    hives: &[usize],
    relay: Option<usize>,
    size: Size,
) {
    churn(Cluster::boot(name, seed, hives, relay).await, size).await;
}

/// [`churn_run`] on a cluster that is already booted (on real transports or a simulated network).
async fn churn(mut cluster: Cluster, size: Size) {
    let everyone: Vec<usize> = (0..cluster.seats.len()).collect();
    cluster.reshape(&everyone, Shape::Full).await;
    let mask = Mask {
        actors: cluster.editors(),
        churn: true,
    };
    for phase in 0..size.phases {
        cluster.note(format!("phase {phase}"));
        cluster.phase(size, mask.clone()).await;
        let last = phase + 1 == size.phases;
        cluster
            .settle(&everyone, if last { Shape::Full } else { Shape::Sparse })
            .await;
    }
    cluster.shutdown().await;
}

/// Four editors, every pair connected to begin with, then phases of everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_test_stress_four_editors_converge() {
    churn_run("four editors", 0x4ed1, &[1; 4], None, PER_PR).await;
}

/// Three editors and a relay that holds ciphertext only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_test_stress_three_editors_and_a_relay_converge() {
    churn_run("three editors and a relay", 0x3e1, &[1; 3], Some(1), PER_PR).await;
}

/// A writes while B is away, then B connects through C alone, which holds what A wrote while A is
/// gone; after that, everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_test_stress_offline_transfer_converges() {
    let size = PER_PR;
    let mut cluster = Cluster::boot("offline transfer", 0x0ff1, &[1; 4], None).await;
    let (a, b, c, d) = (0, 1, 2, 3);
    cluster.connect(a, c).await;
    cluster.connect(c, d).await;
    cluster.note("A writes while B is away");
    for _ in 0..size.phases {
        cluster
            .phase(
                size,
                Mask {
                    actors: vec![a],
                    churn: false,
                },
            )
            .await;
    }
    cluster.make_carrier(c, b).await;
    cluster.settle(&[a, c, d], Shape::Keep).await;
    cluster.note("A is gone; B connects through C");
    cluster.hang_up(a, c).await;
    cluster.connect(b, c).await;
    // A comes back to C alone and never to B, so the only way B can hold what A wrote while away
    // is through C. The owner has to be in the settle for the law to be judged at all: a component
    // without its document's owner has no expected content (`judge_doc`), so `[b, c, d]` alone
    // asserted nothing and the final full mesh would have passed even if C carried nothing.
    cluster.note("A is back, still cut from B; B has only C");
    cluster.connect(a, c).await;
    cluster.settle(&[a, b, c, d], Shape::Keep).await;
    cluster.note("everybody is back");
    let everyone = cluster.editors();
    cluster.reshape(&everyone, Shape::Full).await;
    for phase in 0..size.phases {
        let mask = Mask {
            actors: everyone.clone(),
            churn: true,
        };
        cluster.phase(size, mask).await;
        let last = phase + 1 == size.phases;
        cluster
            .settle(&everyone, if last { Shape::Full } else { Shape::Sparse })
            .await;
    }
    cluster.shutdown().await;
}

/// The heavy variant: three editors and a relay, many documents and many more steps. Several minutes
/// to tens of minutes (see `.config/nextest.toml` for its `long_af_test` budget).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_af_test_stress_heavy_three_editors_and_a_relay_converge() {
    churn_run(
        "heavy: three editors and a relay",
        0x4ea7,
        &[1; 3],
        Some(1),
        HEAVY,
    )
    .await;
}

/// The same generator inside the deterministic simulation: virtual time, a seeded network that
/// duplicates, spikes, cuts and stalls (one link per pair, shared by the byte stream and the
/// content RPC), and the continuous checkers of [`Cluster::check_every_step`].
mod sim {
    use super::*;

    /// Small enough that a seed costs seconds of real time: SQLite and the machines' work are the
    /// cost, the virtual time is free.
    const SIM: Size = Size {
        phases: 3,
        steps: 40,
        max_docs: 8,
    };

    /// One run of `seed`: three to six hives (a relay among them on every other seed), each with
    /// one to four individuals the seed draws (every one served on an endpoint of its own), a
    /// network as rough as the seed says.
    async fn scenario(seed: u64, world: sim_rs::World) {
        let shape = world.streams.fork("shape").word();
        let total = 3 + usize::try_from(shape % 4).expect("small");
        let relay = (shape >> 8).is_multiple_of(2);
        let individuals = world.streams.fork("individuals");
        let counts: Vec<usize> = (0..total)
            .map(|hive| {
                1 + usize::try_from(individuals.fork(hive.to_le_bytes()).word() % 4).expect("small")
            })
            .collect();
        let sim = Sim::new(world);
        let editors = total - usize::from(relay);
        let cluster = Cluster::boot_in(
            "sim churn",
            seed,
            &counts[..editors],
            relay.then(|| counts[editors]),
            Some(sim),
        )
        .await;
        churn(cluster, SIM).await;
    }

    fn run(seed: u64) {
        let ((), trace) = sim_rs::run(seed, |world| scenario(seed, world));
        let applied = |site| trace.0.iter().filter(|event| event.site == site).count();
        println!(
            "sim churn seed {seed}: {} faults applied, {} held back",
            applied("net.fault"),
            applied("net.skipped")
        );
    }

    /// Two runs of a seed of the whole generator (the nodes, the script, the network and its faults)
    /// are one run: the same trace of the hives' inputs, commands and outcomes. Seed 2 is a calm
    /// network and seed 4 a hostile one; each was a flake until the sources of unseeded order were
    /// fixed (a hash order in keyhive's event ingest and in sedimentree_core and subduction's maps,
    /// which `disconnect_all` and the commit DAG walks iterate), and a run that does not replay now
    /// is one of those again: dump both traces with `SIM_TRACE_DIR` and diff them.
    /// (Each seed is a test of its own, sized for the kill of its prefix: a replay is two runs.)
    #[test]
    fn long_test_seed_2_replays() {
        sim_rs::assert_replays(2, |world| scenario(2, world));
    }

    #[test]
    fn long_af_test_seed_4_replays() {
        sim_rs::assert_replays(4, |world| scenario(4, world));
    }

    /// Seed 6 was two bugs: subduction's round seeds came from the OS (two runs received commits
    /// in different orders), and, once they replayed, a node that held a document's head over a
    /// missing middle commit settled the head's advert as held and never asked for the middle
    /// (`sync::tests::an_advert_of_a_head_held_over_a_missing_middle_is_pulled`), so the run
    /// never went quiet.
    #[test]
    fn long_af_test_seed_6_replays() {
        sim_rs::assert_replays(6, |world| scenario(6, world));
    }

    /// The trace of a seed is a function of the seed and not of how long the machine takes to do
    /// anything: every SQLite statement is slowed by real milliseconds in one of two runs. Two runs
    /// back to back on one machine share its load, so a dependence on real time is invisible to
    /// [`sim_rs::assert_replays`]; this is the check that makes it visible, and fails when
    /// virtual time (idle auto-advance, a timer bound, an idle close) follows the wall.
    fn assert_slow_machine_replays(seed: u64) {
        let fast = sim_rs::run(seed, |world| scenario(seed, world)).1;
        let slow = with_statement_delay(Duration::from_millis(1), || {
            sim_rs::run(seed, |world| scenario(seed, world)).1
        });
        if let Some(divergence) = fast.first_divergence(&slow) {
            panic!("seed {seed}: a slow machine is not the same run\n{divergence}");
        }
    }

    #[test]
    fn long_af_test_seed_1_is_the_same_run_on_a_slow_machine() {
        assert_slow_machine_replays(1);
    }

    /// A seed whose hives hold several individuals each (every seed draws one to four per hive, each
    /// served on an endpoint of its own) replays: the individuals, their serving cycles and the
    /// keyhive instances that idle-close are all of the seed.
    #[test]
    fn long_test_seed_3_replays() {
        sim_rs::assert_replays(3, |world| scenario(3, world));
    }

    #[test]
    fn a_seed_of_the_generator_runs_in_the_simulation() {
        run(1);
    }

    utils_rs::table_tests!(seeds, seed, {
        run(seed);
    });

    // Keep the fixed PR corpus; CI selects the extended corpus on scheduled and full runs.
    // Each case gets its own nextest duration and failure, rather than retrying all 100 seeds.
    // Seed 14 once lost a revocation after a relay retired the older of two connections;
    // nodes::sim::tests::the_survivor_of_two_connections_carries_the_rounds_older_closed_in_flight
    // pins that bug separately.
    seeds! {
        long_test_seed_0: 0, long_test_seed_1: 1, long_test_seed_2: 2, long_test_seed_3: 3,
        long_test_seed_4: 4, long_test_seed_5: 5, long_test_seed_6: 6, long_test_seed_7: 7,
        long_test_seed_8: 8, long_test_seed_9: 9, long_test_seed_10: 10, long_test_seed_11: 11,
        long_test_seed_12: 12, long_test_seed_13: 13, long_test_seed_14: 14, long_test_seed_15: 15,
        long_test_seed_16: 16, long_test_seed_17: 17, long_test_seed_18: 18, long_test_seed_19: 19,
        long_test_seed_20: 20, long_test_seed_21: 21, long_test_seed_22: 22, long_test_seed_23: 23,
        long_test_seed_24: 24,
        long_test_extended_seed_25: 25, long_test_extended_seed_26: 26, long_test_extended_seed_27: 27,
        long_test_extended_seed_28: 28, long_test_extended_seed_29: 29, long_test_extended_seed_30: 30,
        long_test_extended_seed_31: 31, long_test_extended_seed_32: 32, long_test_extended_seed_33: 33,
        long_test_extended_seed_34: 34, long_test_extended_seed_35: 35, long_test_extended_seed_36: 36,
        long_test_extended_seed_37: 37, long_test_extended_seed_38: 38, long_test_extended_seed_39: 39,
        long_test_extended_seed_40: 40, long_test_extended_seed_41: 41, long_test_extended_seed_42: 42,
        long_test_extended_seed_43: 43, long_test_extended_seed_44: 44, long_test_extended_seed_45: 45,
        long_test_extended_seed_46: 46, long_test_extended_seed_47: 47, long_test_extended_seed_48: 48,
        long_test_extended_seed_49: 49, long_test_extended_seed_50: 50, long_test_extended_seed_51: 51,
        long_test_extended_seed_52: 52, long_test_extended_seed_53: 53, long_test_extended_seed_54: 54,
        long_test_extended_seed_55: 55, long_test_extended_seed_56: 56, long_test_extended_seed_57: 57,
        long_test_extended_seed_58: 58, long_test_extended_seed_59: 59, long_test_extended_seed_60: 60,
        long_test_extended_seed_61: 61, long_test_extended_seed_62: 62, long_test_extended_seed_63: 63,
        long_test_extended_seed_64: 64, long_test_extended_seed_65: 65, long_test_extended_seed_66: 66,
        long_test_extended_seed_67: 67, long_test_extended_seed_68: 68, long_test_extended_seed_69: 69,
        long_test_extended_seed_70: 70, long_test_extended_seed_71: 71, long_test_extended_seed_72: 72,
        long_test_extended_seed_73: 73, long_test_extended_seed_74: 74, long_test_extended_seed_75: 75,
        long_test_extended_seed_76: 76, long_test_extended_seed_77: 77, long_test_extended_seed_78: 78,
        long_test_extended_seed_79: 79, long_test_extended_seed_80: 80, long_test_extended_seed_81: 81,
        long_test_extended_seed_82: 82, long_test_extended_seed_83: 83, long_test_extended_seed_84: 84,
        long_test_extended_seed_85: 85, long_test_extended_seed_86: 86, long_test_extended_seed_87: 87,
        long_test_extended_seed_88: 88, long_test_extended_seed_89: 89, long_test_extended_seed_90: 90,
        long_test_extended_seed_91: 91, long_test_extended_seed_92: 92, long_test_extended_seed_93: 93,
        long_test_extended_seed_94: 94, long_test_extended_seed_95: 95, long_test_extended_seed_96: 96,
        long_test_extended_seed_97: 97, long_test_extended_seed_98: 98, long_test_extended_seed_99: 99,
    }
}
