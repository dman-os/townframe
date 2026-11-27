//! Randomized stress of the whole hive, driven through its public surface only: test2's
//! `tier10_stress` (4 editors, 3 editors and a relay, offline transfer) as behaviour. A seeded
//! generator runs phases of document creation, writes (puts, deletes, text splices and bursts of
//! external changes through [`BigDocHandle::ingest`]), grants and revocations (direct and through
//! groups), connections made and cut (which is also how partitions happen) and node restarts;
//! after each phase the links are healed, the run waits for quiet and the laws are judged from
//! observations. Nothing in a test drives a round: every wait is for a public condition.
//!
//! # The laws judged after each quiet phase
//!
//! - **Convergence.** Every pair of nodes that may read a document (by the script's own access
//!   model) agrees on its materialized heads and on its value ([`BigDocHandle::with_document_read`]),
//!   and every one has caught up to what is stored ([`BigHive::doc_head_state`]: published frontier
//!   at the tree's revision).
//! - **Nothing acknowledged is lost.** Each write carries a unique commit message, its token. Every
//!   reader holds the token of every write acknowledged on the document, except a write by a node
//!   that has since been revoked: its unsynced writes are refused by the revoker, by design.
//! - **Relays hold ciphertext only.** A relay has `Relay` standing and nothing above it; it never
//!   hydrates ([`BigHive::running_documents`] is 0 throughout, and the script never opens a
//!   document on it), yet its tree of every document it was given standing on is not empty.
//! - **No reader sees anything after its revocation.** A write made after the writer's own keyhive
//!   learned of a revocation is poison for the revoked reader: the reader never holds its token
//!   (probed every few steps and at each quiet phase), and once quiet its own keyhive has learned
//!   the revocation and the hive refuses its reads. A revoked reader is never regranted, so the
//!   script's model of who has lost access is exact.
//! - **A restart loses nothing.** What a node held before it was restarted (the tokens it could
//!   read, a relay's tree revisions) it holds after.
//! - **The script's model of access is the keyhive's.** The owner's keyhive reports the effective
//!   power of every node over every document as the model computes it.
//!
//! # Determinism
//!
//! The script (what is done, to whom, in what order, with which bytes) is a pure function of the
//! seed (`TEST_SEED`, printed at the start and with any failure): node identities are seeded, the
//! generator is a seeded [`StdRng`], and the runtime is single-threaded. What the seed does not fix:
//! a document's identity (keyhive draws a fresh signing key for it), the wall-clock timing of the
//! hive's own background tasks (rounds, retries, idle eviction) against the script, and SQLite's
//! worker threads. So two runs of one seed make the same moves but the stack may interleave
//! differently between them; a failure is reproduced by its seed, not by a trace.
//!
//! The connect step lives in [`dial`] and the hang-up in [`Cluster::hang_up`], the only places that
//! know how two nodes are put in touch.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::time::Duration;
use std::time::Instant;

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

use super::nodes::Cuttable;
use super::nodes::Node;
use super::nodes::introduce;
use super::nodes::link_over;
use crate::DocEdit;
use crate::DocLookup;
use crate::document::Rejected;

/// Put `a` and `b` in touch: the one place the stress knows how nodes connect (the handshake over
/// an in-process channel pair), so a change in how hives are served and connected is one edit.
/// The pair is returned to be cut later.
async fn dial(a: &Node, b: &Node) -> (Cuttable, Cuttable) {
    let (ours, theirs) = Cuttable::pair();
    link_over(a, b, ours.clone(), theirs.clone()).await;
    (ours, theirs)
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

/// A node's copy of `doc` now, started by the read if it was not running. `Err` while the node
/// does not hold the document, may not read it, or the read waits (on keys that have not come).
async fn observe(node: &Node, doc: DocumentId, with_tokens: bool) -> Result<Obs, Unready> {
    if bounded("observe: doc_head_state", node.doc_head_state(&doc)).await.is_none() {
        return Err(Unready::NotHeld);
    }
    let handle = match bounded("observe: get_doc", node.get_doc(&doc)).await.expect("the hive is not draining") {
        DocLookup::Missing => return Err(Unready::NotHeld),
        DocLookup::Ready(handle) => handle,
    };
    let read = tokio::time::timeout(
        Duration::from_secs(5),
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

/// A call into a hive that is bounded so that a hang names itself instead of waiting for the test
/// runner to kill the run.
async fn bounded<T>(label: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), work)
        .await
        .unwrap_or_else(|_| panic!("stuck for 20s in {label}"))
}

// # The script's model of who may do what

/// A document's access as the script made it. A document governed by a group is founded with the
/// group as a parent: its members reach it with the power they hold in the group.
#[derive(Clone)]
struct DocAcl {
    owner: usize,
    group: Option<usize>,
    /// What the owner granted directly (the relay's `Relay` standing is one).
    direct: BTreeMap<usize, Power>,
}

/// A group, whose owner founded it and is its admin.
#[derive(Clone)]
struct GroupAcl {
    owner: usize,
    members: BTreeMap<usize, Power>,
}

/// One change of access the generator can make, applied to the keyhive by the node that owns the
/// document or group.
#[derive(Debug, Clone, Copy)]
enum AclOp {
    Grant {
        doc: usize,
        node: usize,
        power: Power,
    },
    Revoke {
        doc: usize,
        node: usize,
    },
    GroupAdd {
        group: usize,
        node: usize,
        power: Power,
    },
    GroupRemove {
        group: usize,
        node: usize,
    },
}

#[derive(Clone, Default)]
struct Acl {
    nodes: usize,
    docs: Vec<DocAcl>,
    groups: Vec<GroupAcl>,
    relay: Option<usize>,
    /// Every (document, node) that ever held a reader's power. A node in this set with no power
    /// now has lost its access, and is never regranted: that keeps "after its revocation" exact.
    ever: BTreeSet<(usize, usize)>,
}

impl Acl {
    fn effective(&self, doc: usize, node: usize) -> Option<Power> {
        let doc = &self.docs[doc];
        if node == doc.owner {
            return Some(Power::Admin);
        }
        let direct = doc.direct.get(&node).copied();
        if Some(node) == self.relay {
            return direct;
        }
        let through_group = doc
            .group
            .and_then(|group| self.groups[group].members.get(&node).copied());
        [direct, through_group]
            .into_iter()
            .flatten()
            .max_by_key(|power| power.rank())
    }

    fn may_read(&self, doc: usize, node: usize) -> bool {
        self.effective(doc, node).is_some_and(Power::is_reader)
    }

    fn may_edit(&self, doc: usize, node: usize) -> bool {
        self.effective(doc, node).is_some_and(Power::is_editor)
    }

    fn lost(&self, doc: usize, node: usize) -> bool {
        self.ever.contains(&(doc, node)) && self.effective(doc, node).is_none()
    }

    fn lost_pairs(&self) -> Vec<(usize, usize)> {
        self.ever
            .iter()
            .copied()
            .filter(|&(doc, node)| self.effective(doc, node).is_none())
            .collect()
    }

    /// Whether the generator may make `op`: it must not regrant a node that lost a document, and
    /// it only revokes a node that holds the document by a direct grant alone (a node that also
    /// reaches it through a group keeps it, and what the keyhive does with such a revoke is not
    /// the stress's business).
    fn allows(&self, op: AclOp) -> bool {
        match op {
            AclOp::Grant { doc, node, .. } => {
                let d = &self.docs[doc];
                node != d.owner
                    && Some(node) != self.relay
                    && !d.direct.contains_key(&node)
                    && !self.lost(doc, node)
            }
            AclOp::Revoke { doc, node } => {
                let d = &self.docs[doc];
                d.direct.contains_key(&node)
                    && Some(node) != self.relay
                    && d.group
                        .is_none_or(|group| !self.groups[group].members.contains_key(&node))
            }
            AclOp::GroupAdd { group, node, .. } => {
                node != self.groups[group].owner
                    && Some(node) != self.relay
                    && !self.groups[group].members.contains_key(&node)
                    && self
                        .docs
                        .iter()
                        .enumerate()
                        .filter(|(_, doc)| doc.group == Some(group))
                        .all(|(index, _)| !self.lost(index, node))
            }
            AclOp::GroupRemove { group, node } => {
                self.groups[group].members.contains_key(&node) && node != self.groups[group].owner
            }
        }
    }

    fn apply(&mut self, op: AclOp) {
        match op {
            AclOp::Grant { doc, node, power } => {
                self.docs[doc].direct.insert(node, power);
            }
            AclOp::Revoke { doc, node } => {
                self.docs[doc].direct.remove(&node);
            }
            AclOp::GroupAdd {
                group,
                node,
                power,
            } => {
                self.groups[group].members.insert(node, power);
            }
            AclOp::GroupRemove { group, node } => {
                self.groups[group].members.remove(&node);
            }
        }
        self.note_readers();
    }

    fn note_readers(&mut self) {
        for doc in 0..self.docs.len() {
            for node in 0..self.nodes {
                if self.may_read(doc, node) {
                    self.ever.insert((doc, node));
                }
            }
        }
    }
}

/// What the script knows of one document beyond its access.
struct Ledger {
    id: DocumentId,
    /// The token of every acknowledged write, and the node that made it.
    tokens: BTreeMap<String, usize>,
    /// Per revoked node: the tokens of writes made after the writer's own keyhive knew of the
    /// revocation, which the revoked node must never hold.
    poison: BTreeMap<usize, BTreeSet<String>>,
}

// # The cluster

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
    Restart,
    Breathe,
}

/// How much to run: the per-PR runs finish in a few minutes, the heavy one in tens of them.
#[derive(Clone, Copy)]
struct Size {
    phases: usize,
    steps: usize,
    max_docs: usize,
}

const PER_PR: Size = Size {
    phases: 3,
    steps: 30,
    max_docs: 8,
};
const HEAVY: Size = Size {
    phases: 8,
    steps: 120,
    max_docs: 24,
};

/// The most a wait for quiet may take before it is a failure.
const SETTLE_BUDGET: Duration = Duration::from_secs(90);

struct Cluster {
    name: &'static str,
    seed: u64,
    rng: StdRng,
    nodes: Vec<Node>,
    relay: Option<usize>,
    /// The cuttable transports of the connections the script holds up, by (low, high) node.
    links: BTreeMap<(usize, usize), (Cuttable, Cuttable)>,
    group_ids: Vec<GroupId>,
    acl: Acl,
    ledgers: Vec<Ledger>,
    journal: Vec<String>,
    step: usize,
    next_token: u64,
    started: Instant,
}

impl Cluster {
    /// `editors` nodes and, if `relay`, one more at the end that is the relay. All are introduced
    /// to each other; none is connected.
    async fn boot(name: &'static str, default_seed: u64, editors: usize, relay: bool) -> Self {
        let seed = utils_rs::testing::test_seed(default_seed);
        utils_rs::testing::setup_tracing_once();
        println!("hive stress `{name}`: TEST_SEED={seed}");
        let total = editors + usize::from(relay);
        let mut nodes = Vec::new();
        for index in 0..total {
            nodes.push(Node::open(index as u8 + 1).await);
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
            ledgers: Vec::new(),
            journal: Vec::new(),
            step: 0,
            next_token: 0,
            started: Instant::now(),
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
        panic!(
            "hive stress `{}` FAILED, replay with TEST_SEED={}: {what}\n--- journal ({} entries) ---\n{}",
            self.name,
            self.seed,
            self.journal.len(),
            self.journal.join("\n")
        )
    }

    async fn within<T>(&self, what: &str, budget: Duration, work: impl Future<Output = T>) -> T {
        match tokio::time::timeout(budget, work).await {
            Ok(done) => done,
            Err(_) => self.fail(format!("stuck for {budget:?}: {what}")),
        }
    }

    fn key(a: usize, b: usize) -> (usize, usize) {
        (a.min(b), a.max(b))
    }

    fn id(&self, node: usize) -> Identifier {
        self.nodes[node].local_peer_id()
    }

    // ## Connections

    async fn connect(&mut self, a: usize, b: usize) {
        let pair = self
            .within(
                "the handshake",
                Duration::from_secs(30),
                dial(&self.nodes[a], &self.nodes[b]),
            )
            .await;
        self.links.insert(Self::key(a, b), pair);
        self.note(format!("connect {a}-{b}"));
    }

    /// Cut the transports of the connection `a`-`b` and wait for both hives to end its session,
    /// after which it can be made again.
    async fn hang_up(&mut self, a: usize, b: usize) {
        let (ours, theirs) = self
            .links
            .remove(&Self::key(a, b))
            .expect("the connection is held");
        ours.cut();
        theirs.cut();
        let (ida, idb) = (self.id(a), self.id(b));
        let (na, nb) = (&self.nodes[a], &self.nodes[b]);
        self.within("both hives end the session", Duration::from_secs(30), async {
            while na.has_session(idb) || nb.has_session(ida) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        self.note(format!("disconnect {a}-{b}"));
    }

    async fn heal(&mut self, among: &[usize]) {
        for (index, &a) in among.iter().enumerate() {
            for &b in &among[index + 1..] {
                if !self.links.contains_key(&Self::key(a, b)) {
                    self.connect(a, b).await;
                }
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
            assert_eq!(
                self.relay
                    .map_or(0, |relay| self.nodes[relay].running_documents()),
                0,
                "the relay started a Document"
            );
            if self.step.is_multiple_of(5) {
                self.probe_leaks().await;
            }
        }
        self.note(format!("phase of {} steps took {:?}", size.steps, begun.elapsed()));
    }

    fn pick(&mut self, mask: &Mask) -> Move {
        let weighted: &[(u32, Move)] = &[
            (8, Move::Create),
            (2, Move::CreateGroup),
            (14, Move::Acl),
            (40, Move::Write),
            (if mask.churn { 12 } else { 0 }, Move::Connect),
            (if mask.churn { 8 } else { 0 }, Move::Disconnect),
            (if mask.churn { 3 } else { 0 }, Move::Restart),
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
                let candidates: Vec<(usize, usize)> = (0..self.nodes.len())
                    .flat_map(|a| (a + 1..self.nodes.len()).map(move |b| (a, b)))
                    .filter(|&(a, b)| !self.links.contains_key(&(a, b)))
                    .collect();
                if let Some(&(a, b)) = candidates.get(self.rng.gen_range(0..candidates.len().max(1))) {
                    self.connect(a, b).await;
                }
            }
            Move::Disconnect => {
                let held: Vec<(usize, usize)> = self.links.keys().copied().collect();
                if let Some(&(a, b)) = held.get(self.rng.gen_range(0..held.len().max(1))) {
                    self.hang_up(a, b).await;
                }
            }
            Move::Restart => {
                let node = self.rng.gen_range(0..self.nodes.len());
                self.restart(node).await;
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
        self.note(format!("node {owner} founds group g{}", self.acl.groups.len() - 1));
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
        self.note(format!("node {owner} founds d{doc} = {id:?} (group {group:?})"));
        // the first write makes the text every later splice edits
        let token = self.token();
        let handle = self.handle(owner, doc).await;
        let edit = DocEdit::plain(|tx| {
            let text = tx.put_object(ROOT, "t", ObjType::Text)?;
            tx.splice_text(&text, 0, 0, "seed")?;
            tx.put(ROOT, "k0", "seed")
        })
        .commit_with(CommitOptions::default().with_message(token.clone()));
        self.within("the founding write", Duration::from_secs(60), handle.edit(edit))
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
            let whom = self.id(node);
            let hive = &self.nodes[owner];
            let done = match op {
                AclOp::Grant { doc, power, .. } => {
                    hive.grant_doc_access(self.ledgers[doc].id, whom, power).await
                }
                AclOp::Revoke { doc, .. } => hive.revoke_doc_access(self.ledgers[doc].id, whom).await,
                AclOp::GroupAdd { group, power, .. } => {
                    hive.add_member_to_group(whom, self.group_ids[group], power).await
                }
                AclOp::GroupRemove { group, .. } => {
                    hive.remove_member_from_group(whom, self.group_ids[group]).await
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

    async fn write(&mut self, mask: &Mask) {
        let mut candidates = Vec::new();
        for &node in &mask.actors {
            for doc in 0..self.ledgers.len() {
                if !self.acl.may_edit(doc, node) {
                    continue;
                }
                let held = bounded(&format!("node {}: doc_head_state", node), self.nodes[node].doc_head_state(&self.ledgers[doc].id)).await
                    .is_some_and(|state| state.tree_rev > 0);
                let knows = bounded(&format!("node {}: agent_access_on", node), self.nodes[node].agent_access_on(self.id(node), Identifier::from(self.ledgers[doc].id))).await
                    .is_some_and(Power::is_editor);
                if held && knows {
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
        // the nodes that lost this document and that this writer already knows lost it: what is
        // written now is encrypted past their access
        let id = self.ledgers[doc].id;
        let mut blind = Vec::new();
        for reader in 0..self.nodes.len() {
            if self.acl.lost(doc, reader)
                && bounded(&format!("node {}: agent_access_on", node), self.nodes[node].agent_access_on(self.id(reader), Identifier::from(id))).await
                    .is_none()
            {
                blind.push(reader);
            }
        }
        let tokens = match kind {
            WriteKind::Burst => {
                let count = self.rng.gen_range(2..6);
                self.burst(node, doc, count).await
            }
            other => vec![self.single(node, doc, other).await],
        };
        for token in &tokens {
            for &reader in &blind {
                self.ledgers[doc]
                    .poison
                    .entry(reader)
                    .or_default()
                    .insert(token.clone());
            }
            self.ledgers[doc].tokens.insert(token.clone(), node);
        }
        self.note(format!(
            "node {node} writes d{doc} {kind:?} {tokens:?} (blind to {blind:?})"
        ));
    }

    async fn single(&mut self, node: usize, doc: usize, kind: WriteKind) -> String {
        let token = self.token();
        let key = format!("k{}", self.rng.gen_range(0..4));
        let value = format!("{token}-{}", self.rng.gen_range(0..1000));
        let (at, cut) = (self.rng.gen_range(0..1000usize), self.rng.gen_range(0..3usize));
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
        self.within("a write", Duration::from_secs(60), handle.edit(edit))
            .await
            .unwrap_or_else(|error| self.fail(format!("node {node} write to d{doc}: {error:?}")));
        token
    }

    /// `count` changes an external author makes on a copy of the node's document, handed in as one
    /// burst.
    async fn burst(&mut self, node: usize, doc: usize, count: usize) -> Vec<String> {
        let handle = self.handle(node, doc).await;
        let bytes = self
            .within("exporting", Duration::from_secs(60), handle.export())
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
        self.within("a burst", Duration::from_secs(60), handle.ingest(changes))
            .await
            .unwrap_or_else(|error| self.fail(format!("node {node} burst to d{doc}: {error:?}")));
        tokens
    }

    // ## Restarts

    /// What a node holds that a restart must not lose: for an editor the tokens it can read, for a
    /// relay the revision of each tree.
    async fn held_by(&self, node: usize) -> Held {
        let mut held = Held::default();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            if Some(node) == self.relay {
                if let Some(state) = bounded(&format!("node {}: doc_head_state", node), self.nodes[node].doc_head_state(&ledger.id)).await {
                    held.trees.insert(doc, state.tree_rev);
                }
            } else if self.acl.may_read(doc, node)
                && let Ok(obs) = observe(&self.nodes[node], ledger.id, true).await
            {
                held.tokens.insert(doc, obs.tokens);
            }
        }
        held
    }

    async fn restart(&mut self, node: usize) {
        let before = self.held_by(node).await;
        let linked: Vec<(usize, usize)> = self
            .links
            .keys()
            .copied()
            .filter(|&(a, b)| a == node || b == node)
            .collect();
        for (a, b) in linked {
            self.hang_up(a, b).await;
        }
        self.note(format!("restart node {node}"));
        self.nodes[node].restart().await;
        let began = Instant::now();
        loop {
            let mut missing = Vec::new();
            for (&doc, &rev) in &before.trees {
                let now = bounded(&format!("node {}: doc_head_state", node), self.nodes[node].doc_head_state(&self.ledgers[doc].id)).await;
                if now.is_none_or(|state| state.tree_rev < rev) {
                    missing.push(format!("d{doc}: relay tree below revision {rev}: {now:?}"));
                }
            }
            for (&doc, tokens) in &before.tokens {
                let id = self.ledgers[doc].id;
                let still_ours = bounded(&format!("node {}: agent_access_on", node), self.nodes[node].agent_access_on(self.id(node), Identifier::from(id))).await
                    .is_some_and(Power::is_reader);
                if !still_ours {
                    continue;
                }
                match observe(&self.nodes[node], id, true).await {
                    Ok(obs) if tokens.is_subset(&obs.tokens) => {}
                    Ok(obs) => missing.push(format!(
                        "d{doc}: lost {:?}",
                        tokens.difference(&obs.tokens).collect::<Vec<_>>()
                    )),
                    Err(Unready::Unreadable) => {}
                    Err(why) => missing.push(format!("d{doc}: {why:?}")),
                }
            }
            if missing.is_empty() {
                break;
            }
            if began.elapsed() > SETTLE_BUDGET {
                self.fail(format!("node {node} lost what it held across a restart: {missing:?}"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // ## The laws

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

    /// Heal the links among `members`, wait until they are quiet and judge the laws. `members` are
    /// the nodes expected to have caught up with each other: the others may be away.
    async fn settle(&mut self, members: &[usize]) {
        self.heal(members).await;
        self.note(format!("settle among {members:?}"));
        let began = Instant::now();
        let mut stable: Option<(String, Instant)> = None;
        loop {
            self.step += 1;
            let mut pending = bounded("model vs keyhive", self.check_model_matches_keyhive()).await;
            let mut fingerprint = String::new();
            for doc in 0..self.ledgers.len() {
                self.judge_doc(doc, members, &mut pending, &mut fingerprint).await;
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
                if began.elapsed() > SETTLE_BUDGET {
                    self.fail(format!(
                        "not quiet after {SETTLE_BUDGET:?}, still pending:\n  {}",
                        pending.join("\n  ")
                    ));
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.note(format!("quiet after {:?}", began.elapsed()));
    }

    /// The owner of each document says each node holds the power the model computes.
    async fn check_model_matches_keyhive(&self) -> Vec<String> {
        let mut wrong = Vec::new();
        for (doc, ledger) in self.ledgers.iter().enumerate() {
            let owner = self.acl.docs[doc].owner;
            for node in 0..self.nodes.len() {
                let said = bounded(&format!("node {}: agent_access_on", owner), self.nodes[owner].agent_access_on(self.id(node), Identifier::from(ledger.id))).await;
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

    /// Whether `node` can be expected to hold `doc` among `members`: another reader of the
    /// document is joined to it by a chain of live connections through nodes that stand on the
    /// document (ciphertext only travels through those). A reader that is alone with the
    /// document, or whose only neighbours have no standing on it, is not owed it until the
    /// connections change.
    fn reachable(&self, doc: usize, node: usize, members: &[usize]) -> bool {
        let standing = |n: usize| members.contains(&n) && self.acl.effective(doc, n).is_some();
        let mut seen = BTreeSet::from([node]);
        let mut frontier = vec![node];
        while let Some(at) = frontier.pop() {
            for other in members.iter().copied() {
                if !seen.contains(&other)
                    && standing(other)
                    && self.links.contains_key(&Self::key(at, other))
                {
                    seen.insert(other);
                    frontier.push(other);
                }
            }
        }
        seen.iter()
            .any(|&other| other != node && self.acl.may_read(doc, other))
    }

    async fn judge_doc(
        &self,
        doc: usize,
        members: &[usize],
        pending: &mut Vec<String>,
        fingerprint: &mut String,
    ) {
        let ledger = &self.ledgers[doc];
        let id = ledger.id;
        let mut seen: Vec<(usize, Obs)> = Vec::new();
        for &node in members {
            if Some(node) == self.relay {
                continue;
            }
            if self.acl.may_read(doc, node) && self.reachable(doc, node, members) {
                match observe(&self.nodes[node], id, true).await {
                    Ok(obs) => {
                        let state = bounded(&format!("node {}: doc_head_state", node), self.nodes[node].doc_head_state(&id)).await.expect("held");
                        if state.frontier_rev != state.tree_rev {
                            pending.push(format!(
                                "d{doc}: node {node} has not caught up ({state:?})"
                            ));
                        }
                        seen.push((node, obs));
                    }
                    Err(why) => {
                        let told = bounded(&format!("node {}: agent_access_on", node), self.nodes[node].agent_access_on(self.id(node), Identifier::from(id))).await;
                        let state = bounded(&format!("node {}: doc_head_state", node), self.nodes[node].doc_head_state(&id)).await;
                        let mut owed = Vec::new();
                        let ours = bounded(&format!("node {}: keyhive_events_for", node), self.nodes[node].keyhive_events_for(self.id(node))).await;
                        for &other in members {
                            if other != node && self.links.contains_key(&Self::key(node, other)) {
                                let theirs = bounded(&format!("node {}: keyhive_events_for", other), self.nodes[other].keyhive_events_for(self.id(node))).await;
                                owed.push((other, theirs.difference(&ours).count()));
                            }
                        }
                        pending.push(format!(
                            "d{doc}: reader node {node} cannot read yet: {why:?}; own view {told:?}; tree {state:?}; keyhive events linked peers hold for it and it lacks: {owed:?}"
                        ));
                    }
                }
            } else if self.acl.lost(doc, node) {
                // the revoked node learns it and is refused; while it still can read, it holds none
                // of what was written past its access
                let told = bounded(&format!("node {}: agent_access_on", node), self.nodes[node].agent_access_on(self.id(node), Identifier::from(id))).await;
                if told.is_some() {
                    pending.push(format!("d{doc}: revoked node {node} has not learned it ({told:?})"));
                }
                match observe(&self.nodes[node], id, true).await {
                    Err(Unready::Unreadable | Unready::NotHeld) => {}
                    Err(Unready::Waiting) => {}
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
        // every reader agrees, and holds every write that was acknowledged
        let expected: Vec<&String> = ledger
            .tokens
            .iter()
            .filter(|(_, writer)| !self.acl.lost(doc, **writer))
            .map(|(token, _)| token)
            .collect();
        if let Some((first, reference)) = seen.first() {
            for (node, obs) in &seen {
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
                    pending.push(format!("d{doc}: node {node} lacks acknowledged writes {lacking:?}"));
                }
            }
            *fingerprint += &format!("d{doc}:{:?};", reference.heads);
        }
        if let Some(relay) = self.relay
            && members.contains(&relay)
        {
            let standing = bounded(&format!("node {}: agent_access_on", relay), self.nodes[relay].agent_access_on(self.id(relay), Identifier::from(id))).await;
            if standing != Some(Power::Relay) {
                pending.push(format!("d{doc}: the relay's standing is {standing:?}"));
            }
            match bounded(&format!("node {}: doc_head_state", relay), self.nodes[relay].doc_head_state(&id)).await {
                Some(state) if state.tree_rev > 0 && state.loose_commits + state.fragments > 0 => {
                    *fingerprint += &format!("relay d{doc}:{};", state.tree_rev);
                }
                other => pending.push(format!("d{doc}: the relay holds no ciphertext yet ({other:?})")),
            }
            assert_eq!(
                self.nodes[relay].running_documents(),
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
    trees: BTreeMap<usize, big_automata::rev::Rev>,
}

/// The two runs of the same shape: churn over every node for some phases, quiet after each.
async fn churn_run(name: &'static str, seed: u64, editors: usize, relay: bool, size: Size) {
    let mut cluster = Cluster::boot(name, seed, editors, relay).await;
    let everyone: Vec<usize> = (0..cluster.nodes.len()).collect();
    cluster.heal(&everyone).await;
    let mask = Mask {
        actors: cluster.editors(),
        churn: true,
    };
    for phase in 0..size.phases {
        cluster.note(format!("phase {phase}"));
        cluster.phase(size, mask.clone()).await;
        cluster.settle(&everyone).await;
    }
    cluster.shutdown().await;
}

/// Four editors, every pair connected to begin with, then phases of everything.
#[tokio::test]
async fn long_test_stress_four_editors_converge() {
    churn_run("four editors", 0x4ed1, 4, false, PER_PR).await;
}

/// Three editors and a relay that holds ciphertext only.
#[tokio::test]
async fn long_test_stress_three_editors_and_a_relay_converge() {
    churn_run("three editors and a relay", 0x3e1, 3, true, PER_PR).await;
}

/// A writes while B is away, then B connects through C alone, which holds what A wrote while A is
/// gone; after that, everything.
#[tokio::test]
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
    cluster.settle(&[a, c, d]).await;
    cluster.note("A is gone; B connects through C");
    cluster.hang_up(a, c).await;
    cluster.connect(b, c).await;
    cluster.settle(&[b, c, d]).await;
    cluster.note("everybody is back");
    let everyone = cluster.editors();
    cluster.heal(&everyone).await;
    for _ in 0..size.phases {
        let mask = Mask {
            actors: everyone.clone(),
            churn: true,
        };
        cluster.phase(size, mask).await;
        cluster.settle(&everyone).await;
    }
    cluster.shutdown().await;
}

/// The heavy variant: three editors and a relay, many documents and many more steps. Several minutes
/// to tens of minutes (see `.config/nextest.toml` for its `long_af_test` budget).
#[tokio::test]
async fn long_af_test_stress_heavy_three_editors_and_a_relay_converge() {
    churn_run("heavy: three editors and a relay", 0x4ea7, 3, true, HEAVY).await;
}
