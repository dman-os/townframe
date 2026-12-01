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
//!   model) agrees on its materialized heads and on its value ([`BigDocHandle::with_document_read`]),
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

use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link_over;
use super::super::nodes::sim::PLAINTEXT_MARKER;
use super::super::nodes::sim::Sim;
use super::super::nodes::sim::with_statement_delay;
use super::super::rounds::Cuttable;
use crate::Connection;
use crate::DocEdit;
use crate::DocLookup;
use crate::document::Rejected;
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
async fn observe(node: &Node, doc: DocumentId, with_tokens: bool) -> Result<Obs, Unready> {
    if node.doc_head_state(&doc).await.is_none() {
        return Err(Unready::NotHeld);
    }
    let handle = match node.get_doc(&doc).await.expect("the hive is not draining") {
        DocLookup::Missing => return Err(Unready::NotHeld),
        DocLookup::Ready(handle) => handle,
    };
    let read = tokio::time::timeout(
        PROBE,
        handle.with_document_read(move |doc| {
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
    Restart,
    /// Kill a node (no shutdown) while a burst it was writing is in flight.
    Crash,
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
    nodes: Vec<Node>,
    relay: Option<usize>,
    /// The connections the script holds up, by (low, high) node, oldest first. A pair with two has
    /// had its connection replaced while the first lived.
    links: BTreeMap<(usize, usize), Vec<Wire>>,
    group_ids: Vec<GroupId>,
    /// What nodes held when they were restarted, owed back at the next quiet: see `restart`.
    owed: Vec<(usize, BTreeMap<usize, BTreeSet<String>>)>,
    acl: Acl,
    ledgers: Vec<Ledger>,
    journal: Vec<String>,
    step: usize,
    next_token: u64,
    started: Instant,
    /// The simulated world the nodes live in, if this is a simulated run: its network is what
    /// the connections cross and what faults them.
    sim: Option<Sim>,
}

impl Cluster {
    /// `editors` nodes and, if `relay`, one more at the end that is the relay. All are introduced
    /// to each other; none is connected.
    async fn boot(name: &'static str, default_seed: u64, editors: usize, relay: bool) -> Self {
        let seed = utils_rs::testing::test_seed(default_seed);
        Self::boot_in(name, seed, editors, relay, None).await
    }

    /// [`boot`](Self::boot) on `seed`, with every node on `sim`'s world if there is one (its seed is
    /// the run's) and faults from its plan from the first step.
    async fn boot_in(
        name: &'static str,
        seed: u64,
        editors: usize,
        relay: bool,
        mut sim: Option<Sim>,
    ) -> Self {
        utils_rs::testing::setup_tracing_once();
        println!("hive stress `{name}`: TEST_SEED={seed}");
        let total = editors + usize::from(relay);
        let mut nodes = Vec::new();
        for index in 0..total {
            nodes.push(match &sim {
                Some(sim) => sim.node(index).await,
                None => Node::open(index as u8 + 1).await,
            });
        }
        if let Some(sim) = &mut sim {
            let names: Vec<_> = (0..total).map(Sim::name).collect();
            if let Some(relay) = relay.then_some(total - 1) {
                sim.observe(Sim::name(relay));
            }
            println!(
                "hive stress `{name}`: {total} hives, network {:?}",
                sim.hostility()
            );
            sim.start_faults(&names, Duration::from_secs(8));
        }
        for (index, node) in nodes.iter().enumerate() {
            println!(
                "hive stress `{name}`: node {index} is {:?}",
                node.local_peer_id()
            );
        }
        for a in 0..total {
            for b in a + 1..total {
                introduce(&nodes[a], &nodes[b]).await;
            }
        }
        Self {
            name,
            seed,
            rng: StdRng::seed_from_u64(seed),
            nodes,
            relay: relay.then_some(total - 1),
            links: BTreeMap::new(),
            acl: Acl {
                nodes: total,
                relay: relay.then_some(total - 1),
                ..Acl::default()
            },
            group_ids: Vec::new(),
            owed: Vec::new(),
            ledgers: Vec::new(),
            journal: Vec::new(),
            step: 0,
            next_token: 0,
            started: Instant::now(),
            sim,
        }
    }

    fn editors(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|node| Some(*node) != self.relay)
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
        let state = self.nodes[node].doc_head_state(&id).await;
        let told = self.nodes[node]
            .agent_access_on(self.id(node), Identifier::from(id))
            .await;
        let ours = self.nodes[node].keyhive_events_for(self.id(node)).await;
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
            let theirs = self.nodes[other].keyhive_events_for(self.id(node)).await;
            owed.push((other, theirs.difference(&ours).count()));
        }
        // every held connection, both ways: what each end holds for the other that the other lacks
        let mut matrix = Vec::new();
        for &(a, b) in self.links.keys() {
            for (from, to) in [(a, b), (b, a)] {
                let held = self.nodes[from].keyhive_events_for(self.id(to)).await;
                let theirs = self.nodes[to].keyhive_events_for(self.id(to)).await;
                matrix.push(((from, to), held.difference(&theirs).count()));
            }
        }
        format!(
            "node {node} d{doc}: tree {state:?}, own view {told:?}, linked to {links:?}, keyhive events its peers hold for it that it lacks {owed:?}, running documents {}, held-for-peer-and-lacked over every connection {matrix:?}, connections {:?}",
            self.nodes[node].documents_running(),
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
        self.nodes[node].local_peer_id()
    }

    // ## Connections

    /// `dialer` dials `acceptor` over a fresh transport pair. If they are connected already the
    /// new connection replaces the old one, which lives on until it is closed or cut.
    async fn connect(&mut self, dialer: usize, acceptor: usize) {
        let (transport, made, accepted) = match &self.sim {
            Some(sim) => {
                let connected = sim
                    .connect(
                        (&Sim::name(dialer), &self.nodes[dialer]),
                        (&Sim::name(acceptor), &self.nodes[acceptor]),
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
                    &self.nodes[dialer],
                    &self.nodes[acceptor],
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
        while self.nodes[a].node().has_session(idb) || self.nodes[b].node().has_session(ida) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.note(format!("disconnect {a}-{b}"));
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
        self.nodes[low].node().close_connection(&wire.low).await;
        self.nodes[high].node().close_connection(&wire.high).await;
        let (idl, idh) = (self.id(low), self.id(high));
        let both_up = |nodes: &[Node]| {
            nodes[low].node().has_session(idh) && nodes[high].node().has_session(idl)
        };
        // a connection the network took itself is no evidence about the one that was closed: the law
        // is judged only while the remaining one is alive
        let remains_alive = |links: &BTreeMap<(usize, usize), Vec<Wire>>| {
            links[&(low, high)].iter().all(|wire| !wire.is_dead())
        };
        if !both_up(&self.nodes) && remains_alive(&self.links) {
            self.fail(format!(
                "closing the {} of two connections of {low}-{high} ended the session of the other",
                if newer { "newer" } else { "older" }
            ));
        }
        wire.cut();
        // the transports' end reaches the nodes a moment later, and must not take the session
        // that remains with it
        tokio::time::sleep(Duration::from_millis(25)).await;
        if !both_up(&self.nodes) && remains_alive(&self.links) {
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
                        want.insert(Self::key(a, b));
                    }
                }
            }
            Shape::Sparse => {
                let mut order = members.to_vec();
                order.shuffle(&mut self.rng);
                for pair in order.windows(2) {
                    want.insert(Self::key(pair[0], pair[1]));
                }
                for (index, &a) in members.iter().enumerate() {
                    for &b in &members[index + 1..] {
                        if self.rng.gen_bool(0.25) {
                            want.insert(Self::key(a, b));
                        }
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
                let nodes = self.nodes.len();
                let candidates: Vec<(usize, usize)> = (0..nodes)
                    .flat_map(|a| (a + 1..nodes).map(move |b| (a, b)))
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
                let node = self.rng.gen_range(0..self.nodes.len());
                self.restart(node).await;
            }
            Move::Crash => {
                let node = self.rng.gen_range(0..self.nodes.len());
                self.crash(node).await;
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
        let group = self.nodes[owner]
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
        let id = self.nodes[owner]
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
        self.acl.note_readers();
        if let Some(relay) = self.relay {
            self.nodes[owner]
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

    async fn handle(&self, node: usize, doc: usize) -> crate::BigDocHandle<sqlite_rs::Database> {
        let id = self.ledgers[doc].id;
        self.nodes[node]
            .get_doc(&id)
            .await
            .expect("the hive is not draining")
            .into_ready(id)
            .unwrap_or_else(|error| self.fail(format!("node {node} d{doc}: {error}")))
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
                let seen = observe(&self.nodes[owner], self.ledgers[doc].id, true)
                    .await
                    .map(|obs| obs.tokens)
                    .unwrap_or_default();
                self.ledgers[doc].retained.entry(node).or_insert(seen);
            }
            let whom = self.id(node);
            let hive = &self.nodes[owner];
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
                self.nodes[owner]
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
        let held = self.nodes[node]
            .doc_head_state(&self.ledgers[doc].id)
            .await
            .is_some_and(|state| state.tree_rev > 0 && state.frontier_rev == state.tree_rev);
        let knows = self.nodes[node]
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
        for reader in 0..self.nodes.len() {
            if self.acl.lost(doc, reader)
                && self.nodes[node]
                    .agent_access_on(self.id(reader), Identifier::from(id))
                    .await
                    .is_none()
            {
                blind.push(reader);
            }
        }
        blind
    }

    /// What `node`'s copy of `doc` holds, which is the ancestry of what it writes next. A copy that
    /// cannot be read now (the probe gave up) is taken to hold nothing, which only ever makes the
    /// model expect more, never less.
    async fn ancestry(&self, node: usize, doc: usize) -> BTreeSet<String> {
        observe(&self.nodes[node], self.ledgers[doc].id, true)
            .await
            .map(|obs| obs.tokens)
            .unwrap_or_default()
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
        self.note(format!("node {node} is writing d{doc} ({kind:?})"));
        let pre = self.ancestry(node, doc).await;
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
        crate::BigDocHandle<sqlite_rs::Database>,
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

    /// What a node holds that a restart must not lose: the revision of each tree it stores
    /// (ciphertext, readable or not), and for an editor the tokens it can read now.
    async fn held_by(&self, node: usize) -> Held {
        let mut held = Held::default();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            if let Some(state) = self.nodes[node].doc_head_state(&ledger.id).await {
                held.trees.insert(doc, state.tree_rev);
            }
            if Some(node) != self.relay
                && self.acl.may_read(doc, node)
                && let Ok(obs) = observe(&self.nodes[node], ledger.id, true).await
            {
                held.tokens.insert(doc, obs.tokens);
            }
        }
        held
    }

    /// Stop a node and open it again on its database, as a crash does: its transports are cut and
    /// its peers are not waited on, so their sessions with it end when they notice, which may be
    /// after the node is back and connected to them again (the new connection then replaces the
    /// old).
    async fn restart(&mut self, node: usize) {
        let before = self.held_by(node).await;
        self.cut_links_of(node);
        self.note(format!(
            "restart node {node}, which holds trees {:?} and reads tokens {:?}",
            before.trees, before.tokens
        ));
        self.nodes[node].restart().await;
        self.reopened(node, before).await;
    }

    /// Kill a node while a burst it is writing is in flight, and open it again on its database: no
    /// shutdown, so nothing is drained and nothing is told, every task of the hive and its node
    /// ends where it stands ([`Node::kill`]), and the transports go with it. The crash point is the
    /// number of scheduler turns the burst has run when the node dies (a draw from the seed, from
    /// before the burst is handed in to after it was answered).
    ///
    /// A burst that was answered before the node died was acknowledged and is owed like any
    /// write. One that was not has an outcome nobody learned: it is in [`Ledger::unknown`], owed
    /// to no reader, and the law is that at the next quiet it is in the document entirely or not at
    /// all ([`judge_doc`](Self::judge_doc)).
    async fn crash(&mut self, node: usize) {
        let before = self.held_by(node).await;
        let mut writable = Vec::new();
        for doc in 0..self.ledgers.len() {
            if self.writable(node, doc).await {
                writable.push(doc);
            }
        }
        let mut inflight = None;
        if !writable.is_empty() {
            let doc = writable[self.rng.gen_range(0..writable.len())];
            // a write past a revoked reader's access is poison for it and a revoked author's
            // changes are withheld by design, which would make a partly withheld burst look half
            // applied: the script only crashes a burst that has neither question
            if self.blind_readers(node, doc).await.is_empty() && !self.acl.lost(doc, node) {
                let pre = self.ancestry(node, doc).await;
                let count = self.rng.gen_range(2..6);
                let (handle, changes, tokens) = self.burst_changes(node, doc, count).await;
                let task = tokio::spawn(async move { handle.ingest(changes).await.map(drop) });
                inflight = Some((doc, tokens, pre, task));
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
            Some((doc, tokens, pre, task)) => {
                task.abort();
                match task.await {
                    Ok(Ok(())) => Some((doc, tokens, pre, true)),
                    Ok(Err(error)) => self.fail(format!(
                        "node {node} burst to d{doc} before its crash: {error:?}"
                    )),
                    Err(_) => Some((doc, tokens, pre, false)),
                }
            }
            None => None,
        };
        self.cut_links_of(node);
        self.note(format!(
            "crash node {node}, which holds trees {:?} and reads tokens {:?}; in flight: {:?}",
            before.trees,
            before.tokens,
            answered
                .as_ref()
                .map(|(doc, tokens, _, acked)| (doc, tokens, acked))
        ));
        self.nodes[node].kill().await;
        match answered {
            Some((doc, tokens, pre, true)) => self.acknowledge(node, doc, &tokens, &pre, &[]),
            Some((doc, tokens, _, false)) => self.ledgers[doc].unknown.push(Unknown {
                writer: node,
                tokens: tokens.into_iter().collect(),
            }),
            None => {}
        }
        self.reopened(node, before).await;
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

    /// `node` is open again on its database: what is stored is what was stored, with no peer to
    /// ask, so no tree went back; and what it could read it owes at the next quiet.
    async fn reopened(&mut self, node: usize, before: Held) {
        for (&doc, &rev) in &before.trees {
            let now = self.nodes[node].doc_head_state(&self.ledgers[doc].id).await;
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
            self.relay
                .map_or(0, |relay| self.nodes[relay].documents_running()),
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
        }
    }

    /// No revoked node holds what was written past its access, as far as it can still be asked.
    async fn probe_leaks(&mut self) {
        for (doc, node) in self.acl.lost_pairs() {
            if Some(node) == self.relay {
                continue;
            }
            let Some(poison) = self.ledgers[doc].poison.get(&node) else {
                continue;
            };
            if let Ok(obs) = observe(&self.nodes[node], self.ledgers[doc].id, true).await {
                let leaked: Vec<_> = obs.tokens.intersection(poison).collect();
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
        loop {
            self.step += 1;
            let mut pending = self.check_model_matches_keyhive().await;
            let mut fingerprint = String::new();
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
                    let told = self.nodes[*node]
                        .agent_access_on(self.id(*node), Identifier::from(id))
                        .await;
                    if !told.is_some_and(Power::is_reader) {
                        continue;
                    }
                    match observe(&self.nodes[*node], id, true).await {
                        Ok(obs) if tokens.is_subset(&obs.tokens) => {}
                        Ok(obs) => pending.push(format!(
                            "d{doc}: node {node} lost {:?} across its restart",
                            tokens.difference(&obs.tokens).collect::<Vec<_>>()
                        )),
                        Err(Unready::Unreadable) => {}
                        Err(why) => {
                            let diag = self.stuck_diag(*node, doc).await;
                            pending.push(format!(
                                "d{doc}: node {node} cannot read what it read before its restart: {why:?}; {diag}"
                            ))
                        }
                    }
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
            for node in 0..self.nodes.len() {
                let said = self.nodes[owner]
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
                    && self.links.contains_key(&Self::key(at, other))
                {
                    seen.insert(other);
                    frontier.push(other);
                }
            }
        }
        seen.iter()
            .any(|&holder| self.links.contains_key(&Self::key(holder, node)))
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
                        && self.links.contains_key(&Self::key(at, other))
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
            if Some(node) == self.relay {
                continue;
            }
            if self.acl.may_read(doc, node) && owed(node) {
                match observe(&self.nodes[node], id, true).await {
                    Ok(obs) => {
                        let state = self.nodes[node].doc_head_state(&id).await.expect("held");
                        if state.frontier_rev != state.tree_rev {
                            pending
                                .push(format!("d{doc}: node {node} has not caught up ({state:?})"));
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
            } else if self.acl.lost(doc, node) {
                // the revoked node learns it and is refused; while it still can read, it holds none
                // of what was written past its access
                let told = self.nodes[node]
                    .agent_access_on(self.id(node), Identifier::from(id))
                    .await;
                if told.is_some() && self.told_by_owner(doc, node, members) {
                    let diag = self.stuck_diag(node, doc).await;
                    pending.push(format!(
                        "d{doc}: revoked node {node} has not learned it ({told:?}); {diag}"
                    ));
                }
                match observe(&self.nodes[node], id, true).await {
                    Err(Unready::Unreadable | Unready::NotHeld | Unready::Waiting) => {}
                    Ok(obs) => {
                        if told.is_none() {
                            pending.push(format!(
                                "d{doc}: revoked node {node} knows it is revoked and still reads"
                            ));
                        }
                        if let Some(poison) = ledger.poison.get(&node) {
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
        let withheld = ledger.withheld(|node| self.acl.lost(doc, node));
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
                        let owner_says = self.nodes[owner]
                            .agent_access_on(self.id(*node), Identifier::from(id))
                            .await;
                        let diag = self.stuck_diag(*node, doc).await;
                        pending.push(format!(
                            "d{doc}: node {node} lacks acknowledged writes {lacking:?} ({diag}; its owner, node {owner}, says it holds {owner_says:?}; owner's tree {:?})",
                            self.nodes[owner].doc_head_state(&id).await
                        ));
                    }
                }
                *fingerprint += &format!("d{doc}:{:?};", reference.heads);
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
                match self.nodes[node].tree_heads(&id).await {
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
                *fingerprint += &format!("tree d{doc}:{reference:?};");
            }
        }
        if let Some(relay) = self.relay
            && members.contains(&relay)
        {
            let standing = self.nodes[relay]
                .agent_access_on(self.id(relay), Identifier::from(id))
                .await;
            // learned from the owner's component, like any other standing
            if standing != Some(Power::Relay) && owed(relay) {
                pending.push(format!("d{doc}: the relay's standing is {standing:?}"));
            }
            assert_eq!(
                self.nodes[relay].documents_running(),
                0,
                "the relay started a Document"
            );
        }
    }

    async fn shutdown(self) {
        for node in self.nodes {
            node.shutdown().await;
        }
    }
}

/// What a node held before a restart.
#[derive(Default)]
struct Held {
    tokens: BTreeMap<usize, BTreeSet<String>>,
    trees: BTreeMap<usize, big_automata_rpc_core::Rev>,
}

/// The two runs of the same shape: churn over every node for some phases, each settled over a
/// sparse topology but the last, which is settled over the full mesh.
async fn churn_run(name: &'static str, seed: u64, editors: usize, relay: bool, size: Size) {
    churn(Cluster::boot(name, seed, editors, relay).await, size).await;
}

/// [`churn_run`] on a cluster that is already booted (on real transports or a simulated network).
async fn churn(mut cluster: Cluster, size: Size) {
    let everyone: Vec<usize> = (0..cluster.nodes.len()).collect();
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
    churn_run("four editors", 0x4ed1, 4, false, PER_PR).await;
}

/// Three editors and a relay that holds ciphertext only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_test_stress_three_editors_and_a_relay_converge() {
    churn_run("three editors and a relay", 0x3e1, 3, true, PER_PR).await;
}

/// A writes while B is away, then B connects through C alone, which holds what A wrote while A is
/// gone; after that, everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_test_stress_offline_transfer_converges() {
    let size = PER_PR;
    let mut cluster = Cluster::boot("offline transfer", 0x0ff1, 4, false).await;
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
    cluster.settle(&[b, c, d], Shape::Keep).await;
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
    churn_run("heavy: three editors and a relay", 0x4ea7, 3, true, HEAVY).await;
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

    /// One run of `seed`: three to six hives (a relay among them on every other seed), a network
    /// as rough as the seed says.
    async fn scenario(seed: u64, world: sim_rs::World) {
        let shape = world.streams.fork("shape").word();
        let total = 3 + usize::try_from(shape % 4).expect("small");
        let relay = (shape >> 8).is_multiple_of(2);
        let sim = Sim::new(world);
        let cluster = Cluster::boot_in(
            "sim churn",
            seed,
            total - usize::from(relay),
            relay,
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

    #[test]
    fn a_seed_of_the_generator_runs_in_the_simulation() {
        run(1);
    }

    /// The fixed corpus of the per-PR check, a test a seed so that a failure names its seed and the
    /// seeds run side by side.
    macro_rules! corpus {
        ($($name:ident: $seed:literal),*) => {
            $(
                #[test]
                fn $name() {
                    run($seed);
                }
            )*
        };
    }

    // Seed 14 once failed here (a relay that had the older of two connections retired while its
    // first round was in flight never received the owner's revocation): the Hub now runs such a
    // round again, pinned narrowly by
    // `nodes::sim::tests::the_survivor_of_two_connections_carries_the_rounds_older_closed_in_flight`.

    corpus!(
        long_test_seed_0: 0, long_test_seed_1: 1, long_test_seed_2: 2, long_test_seed_3: 3,
        long_test_seed_4: 4, long_test_seed_5: 5, long_test_seed_6: 6, long_test_seed_7: 7,
        long_test_seed_8: 8, long_test_seed_9: 9, long_test_seed_10: 10, long_test_seed_11: 11,
        long_test_seed_12: 12, long_test_seed_13: 13, long_test_seed_14: 14,
        long_test_seed_15: 15,
        long_test_seed_16: 16, long_test_seed_17: 17, long_test_seed_18: 18, long_test_seed_19: 19
    );
}
