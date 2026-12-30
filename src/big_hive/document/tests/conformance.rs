//! Full-graph conformance of [`Document`] with the Quint model `spec/document.qnt`.
//!
//! TLC enumerates the whole reachable graph of five of the model's configurations (`graphPark`:
//! parking and waking on keys, readability, an interest lease; `graphWrite`: the write flow with
//! queued writes, bursts as one batch, stale epochs and failures; `graphWriters`: the write flow
//! with two writers of one document, each under an actor of its own; `graphMixed`: a remote change
//! meeting a write; `graphCancel`: parking with the driver's reports of cancelled reads and the
//! stop request as steps of their own) and `spec/document.py` exports them as `spec/*.graph.json` (how to regenerate
//! them: `spec/README.md`). A node is the machine and its driver's and world's state, an edge is one
//! input of the machine (or one step of the environment that is no input) with its flush, and
//! carries the commands the machine emits. [`Rig`] is the driver and the world: it keeps the calls
//! the machine has out, the tree, the keys and the Hub's view, turns an abstract event into the real
//! method calls, and projects the machine to the model's node. The tests:
//!
//! * `every_edge_matches_the_model_*`: from each node, the events the rig can apply are exactly the
//!   model's, and each one emits exactly the commands and lands exactly in the node the edge says.
//!   Every node is reached by replaying a shortest path of the model's own edges against the machine,
//!   so a state the machine does not reach in the way the model says fails there.
//!
//! The rig also holds the machine to what the model leaves to the order of its commands: a batch's
//! encryption is prepared only after the previous one was settled, and a batch's changes are
//! handed over in causal order. Fragments (law 13) change no state the model has: the rig's depth
//! metric calls no hash a boundary, so no draft carries a fragment, and the rig asserts that.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use serde_json::Value;
use serde_json::json;

use super::*;

const PARK: &str = include_str!("../spec/park.graph.json");
const WRITE: &str = include_str!("../spec/write.graph.json");
const WRITERS: &str = include_str!("../spec/writers.graph.json");
const MIXED: &str = include_str!("../spec/mixed.graph.json");
const CANCEL: &str = include_str!("../spec/cancel.graph.json");

/// A read's ticket. A write's is the id of its first change (the model's ticket).
const READ: Ticket = u64::MAX;

/// What a handle's read and write return: the ids of the changes in the live document.
type Out = Vec<usize>;

/// The sizes the graph was exported with (`config` of the fixture).
#[derive(Clone, Copy)]
struct Shape {
    remotes: usize,
    nlocal: usize,
    burst: usize,
    /// The individuals that write the document: `writer(0)` to `writer(writers - 1)`.
    writers: usize,
    qcap: usize,
    stale_max: u32,
    members: u64,
    toggle_readable: bool,
    interest: bool,
    fails: bool,
    undecided: bool,
    atomic_cancel: bool,
    stop_queued: bool,
}

struct Graph {
    shape: Shape,
    /// Each node as the text `document.py` names it.
    nodes: Vec<String>,
    events: Vec<Value>,
    cmdsets: Vec<Vec<Value>>,
    /// `edges[node]` is `(event index, command set index, next node)`, by event index.
    edges: Vec<Vec<(usize, usize, usize)>>,
    /// The event indices from node 0 to each node, along a shortest path.
    paths: Vec<Vec<usize>>,
}

impl Graph {
    fn load(fixture: &str) -> Self {
        let json: Value = serde_json::from_str(fixture).unwrap();
        let config = &json["config"];
        let num = |key: &str| config[key].as_u64().unwrap();
        let flag = |key: &str| config[key].as_bool().unwrap();
        let shape = Shape {
            remotes: num("remotes") as usize,
            nlocal: num("nlocal") as usize,
            burst: num("burst") as usize,
            writers: num("writers") as usize,
            qcap: num("qcap") as usize,
            stale_max: num("stale_max") as u32,
            members: num("members"),
            toggle_readable: flag("toggle_readable"),
            interest: flag("interest"),
            fails: flag("fails"),
            undecided: flag("undecided"),
            atomic_cancel: flag("atomic_cancel"),
            stop_queued: flag("stop_queued"),
        };
        let list = |key: &str| json[key].as_array().unwrap().clone();
        let edges: Vec<Vec<(usize, usize, usize)>> = list("edges")
            .iter()
            .map(|row| {
                let flat: Vec<usize> = row
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_u64().unwrap() as usize)
                    .collect();
                flat.chunks(3).map(|c| (c[0], c[1], c[2])).collect()
            })
            .collect();
        let mut graph = Self {
            shape,
            nodes: list("nodes")
                .iter()
                .map(|node| node.as_str().unwrap().to_string())
                .collect(),
            events: list("events"),
            cmdsets: list("cmdsets")
                .iter()
                .map(|set| set.as_array().unwrap().clone())
                .collect(),
            edges,
            paths: vec![],
        };
        graph.paths = graph.shortest_paths();
        graph
    }

    fn shortest_paths(&self) -> Vec<Vec<usize>> {
        let mut paths: Vec<Option<Vec<usize>>> = vec![None; self.nodes.len()];
        paths[0] = Some(vec![]);
        let mut queue = VecDeque::from([0]);
        while let Some(node) = queue.pop_front() {
            for &(event, _, to) in &self.edges[node] {
                if paths[to].is_none() {
                    let mut path = paths[node].clone().unwrap();
                    path.push(event);
                    paths[to] = Some(path);
                    queue.push_back(to);
                }
            }
        }
        paths
            .into_iter()
            .map(|path| path.expect("every node is reachable from the initial one"))
            .collect()
    }

    /// A fresh rig, brought to `node` by its shortest path.
    fn rig_at(&self, node: usize) -> Rig {
        let mut rig = Rig::new(self.shape);
        for &event in &self.paths[node] {
            rig.apply(&self.events[event]);
        }
        rig
    }
}

/// Commands compare as sets: sorted by their canonical text, without repeats.
fn sorted(mut commands: Vec<Value>) -> Vec<Value> {
    commands.sort_by_key(|command| command.to_string());
    commands.dedup();
    commands
}

/// A set of ids as the text of the model's node: digits, or `-` for none.
fn ids_text(ids: &BTreeSet<usize>) -> String {
    if ids.is_empty() {
        "-".into()
    } else {
        ids.iter().map(|id| id.to_string()).collect()
    }
}

/// A list of ids as the text of the model's node: dot separated, or `-` for none.
fn seq_text(ids: &[usize]) -> String {
    if ids.is_empty() {
        "-".into()
    } else {
        ids.iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(".")
    }
}

/// The kind of read a call is, for the cancelled calls the driver has yet to report.
#[derive(Clone, Copy)]
enum ReadKind {
    Hydrate,
    Decrypt,
}

/// The driver, the world and the Hub around the machine.
struct Rig {
    shape: Shape,
    m: Document<Out>,
    now: Instant,
    handle: Option<Handle>,
    /// Every change made so far, by id: remote changes and an author's are made up front or on
    /// request, a write's is learned from the `PrepareEncrypt` that carries it.
    changes: BTreeMap<usize, Change>,
    /// Each change's id and dependencies by hash, to turn heads into the set of changes they hold.
    by_hash: BTreeMap<ChangeHash, (usize, Vec<ChangeHash>)>,
    /// The ids of the writes whose closures ran, in order, until their `PrepareEncrypt` is seen.
    built: Arc<Mutex<VecDeque<usize>>>,
    // The calls the machine has out, and what the driver needs to answer them.
    hydrating: Option<(CallId, BTreeSet<usize>)>,
    decrypting: Option<(CallId, BTreeSet<usize>)>,
    encrypting: Option<(CallId, Vec<usize>)>,
    committing: Option<(CallId, Vec<usize>, Plan)>,
    publishing: Option<(CallId, Vec<ChangeHash>, Rev)>,
    /// The call out for a fresh actor, and the writer it is for.
    actor_call: Option<(CallId, IndividualId)>,
    audit_call: Option<CallId>,
    /// Cancelled reads the driver has yet to report.
    cancelled: Vec<(CallId, ReadKind)>,
    next_token: u64,
    token_ids: BTreeMap<u64, Vec<usize>>,
    /// Preparations the Keyhive boundary holds that were not settled yet.
    unsettled: BTreeSet<u64>,
    next_actor: u8,
    // The world: the tree (the committed changes in order, a change's revision being its index
    // plus one), the keys, the published frontier revision, the epoch and the Hub's view of it.
    tree: Vec<Vec<usize>>,
    keys: BTreeSet<usize>,
    wfrev: Rev,
    published_heads: Vec<ChangeHash>,
    epoch: u64,
    enc_ep: u64,
    hub_keys: BTreeSet<usize>,
    hub_epoch: u64,
    rd: bool,
    next_id: usize,
    members_left: u64,
    stop_req: bool,
    stopped: bool,
}

/// The writer `by` is, by index: the model's writer.
fn writer_index(by: IndividualId) -> usize {
    (0..2)
        .find(|n| writer(*n) == by)
        .expect("the rig's writers are the only ones that write") as usize
}

/// A change an author built on a document of their own that adds the key `c{id}`.
fn author_change(id: usize, actor: u8) -> Change {
    let mut author = Automerge::new().with_actor(ActorId::from(vec![actor, id as u8]));
    let mut tx = author.transaction();
    tx.put(ROOT, format!("c{id}"), 0_i64).unwrap();
    tx.commit();
    author.get_last_local_change().unwrap().clone()
}

impl Rig {
    fn new(shape: Shape) -> Self {
        let now = Instant::now();
        let machine = Document::new(
            Config {
                // never reached: the model leaves the idle report out
                idle_ttl: Duration::from_secs(100_000_000),
                min_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(60),
                max_stale_retries: shape.stale_max,
                // no hash is a boundary: no change has a fragment (law 13 is the simulation's)
                depth: |_| Depth(0),
                plant: None,
            },
            Start {
                generation: 1,
                // each writer's base: the machine takes its writers' actors from here, one each
                actors: ActorOf::new(|by| ActorId::from(vec![0xa0, writer_index(by) as u8])),
                readable: true,
                heads: true,
                known_rev: 0,
                frontier_rev: 0,
                // the spec has no key epoch value (its `epoch_moved` is a readability and a wake
                // only), so the machine under it never has a frontier trailing the epoch
                epoch: 0,
                frontier_epoch: 0,
            },
        );
        let mut rig = Self {
            shape,
            m: machine,
            now,
            handle: None,
            changes: BTreeMap::new(),
            by_hash: BTreeMap::new(),
            built: Arc::default(),
            hydrating: None,
            decrypting: None,
            encrypting: None,
            committing: None,
            publishing: None,
            actor_call: None,
            audit_call: None,
            cancelled: vec![],
            next_token: 0,
            token_ids: BTreeMap::new(),
            unsettled: BTreeSet::new(),
            next_actor: 0,
            tree: vec![],
            keys: BTreeSet::new(),
            wfrev: 0,
            published_heads: Vec::new(),
            epoch: 0,
            enc_ep: 0,
            hub_keys: BTreeSet::new(),
            hub_epoch: 0,
            rd: true,
            next_id: shape.remotes,
            members_left: shape.members,
            stop_req: false,
            stopped: false,
        };
        for id in 0..shape.remotes {
            rig.learn(id, author_change(id, 0xb0));
        }
        rig
    }

    fn learn(&mut self, id: usize, change: Change) {
        self.by_hash
            .insert(change.hash(), (id, change.deps().to_vec()));
        self.changes.insert(id, change);
    }

    fn is_remote(&self, id: usize) -> bool {
        id < self.shape.remotes
    }

    fn keyed(&self, id: usize, snap: &BTreeSet<usize>) -> bool {
        !self.is_remote(id) || snap.contains(&id)
    }

    /// The set of changes the document with `heads` holds: the heads and their dependencies.
    fn closure(&self, heads: &[ChangeHash]) -> BTreeSet<usize> {
        let mut seen = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut todo = heads.to_vec();
        while let Some(hash) = todo.pop() {
            if seen.insert(hash) {
                let (id, deps) = &self.by_hash[&hash];
                ids.insert(*id);
                todo.extend(deps.iter().copied());
            }
        }
        ids
    }

    fn tree_has(&self, id: usize) -> bool {
        self.tree.iter().any(|revision| revision.contains(&id))
    }

    fn id_of_bytes(&self, bytes: &[u8]) -> usize {
        let change = Change::from_bytes(bytes.to_vec()).unwrap();
        self.by_hash[&change.hash()].0
    }

    /// The ids of the changes in the live document, from the keys it holds.
    fn live_ids(&self) -> BTreeSet<usize> {
        match &self.m.phase {
            Phase::Live(live) => live
                .doc
                .keys(ROOT)
                .map(|key| key.strip_prefix('c').unwrap().parse().unwrap())
                .collect(),
            _ => BTreeSet::new(),
        }
    }

    /// The machine and its driver and world, as the text of the model's node (`node` of
    /// `document.py`).
    fn project(&self) -> String {
        if self.stopped {
            return "stopped".into();
        }
        let flag = |b: bool| if b { "1" } else { "0" };
        let (ph, rm, applied_rev, missing) = match &self.m.phase {
            Phase::Cold => ('c', '-', 0, BTreeSet::new()),
            Phase::Hydrating { .. } => ('h', '-', 0, BTreeSet::new()),
            Phase::Parked { missing } => (
                'p',
                '-',
                0,
                missing.iter().map(|r| r.0[0] as usize).collect(),
            ),
            Phase::Live(live) => {
                let (rm, missing) = match &live.remote {
                    Remote::UpToDate => ('u', BTreeSet::new()),
                    Remote::Behind => ('b', BTreeSet::new()),
                    Remote::Applying { .. } => ('a', BTreeSet::new()),
                    Remote::Blocked { refs } => {
                        ('k', refs.iter().map(|r| r.0[0] as usize).collect())
                    }
                };
                ('l', rm, live.applied_rev, missing)
            }
        };
        let (fr, pub_text) = match &self.m.frontier {
            Frontier::Current => ('c', String::new()),
            Frontier::Stale => ('s', String::new()),
            Frontier::Publishing { rev, heads, .. } => {
                ('p', format!("[{rev}:{}]", ids_text(&self.closure(heads))))
            }
        };
        let writes = match &self.m.writes {
            Writes::Idle => "i".to_string(),
            Writes::Encrypting {
                ticket,
                built,
                attempts,
                ..
            } => format!("e{}", self.built_text(*ticket, built, *attempts)),
            Writes::Committing {
                ticket,
                built,
                attempts,
                ..
            } => format!("m{}", self.built_text(*ticket, built, *attempts)),
            Writes::HeldForPlan { .. } => unreachable!("the model has no plans"),
        };
        let queue = if self.m.queue.is_empty() {
            "-".to_string()
        } else {
            self.m
                .queue
                .iter()
                .map(|queued| match queued {
                    Queued::Write {
                        ticket,
                        by,
                        work: Work::Op(_),
                    } => format!("{ticket}w{ticket}@{}", writer_index(*by)),
                    Queued::Write {
                        ticket,
                        by,
                        work: Work::Changes(changes),
                    } => {
                        let ids: Vec<usize> =
                            changes.iter().map(|c| self.by_hash[&c.hash()].0).collect();
                        format!("{ticket}i{}@{}", seq_text(&ids), writer_index(*by))
                    }
                    Queued::Plan { .. } => unreachable!("the model has no plans"),
                })
                .collect::<Vec<_>>()
                .join("|")
        };
        let tree = if self.tree.is_empty() {
            "-".to_string()
        } else {
            self.tree
                .iter()
                .map(|revision| ids_text(&revision.iter().copied().collect()))
                .collect::<Vec<_>>()
                .join(".")
        };
        let (hsnap, dsnap) = (
            self.hydrating
                .as_ref()
                .map(|(_, snap)| snap.clone())
                .unwrap_or_default(),
            self.decrypting
                .as_ref()
                .map(|(_, snap)| snap.clone())
                .unwrap_or_default(),
        );
        format!(
            "{ph}{rm} A{}@{applied_rev} K{} F{}{fr}{pub_text} M{} W{writes} Q{queue} \
             r{}h{}i{} T{} S{} b{}a{}R{}V{}U{}{}{} \
             |T{} k{} w{} e{}/{} s{}/{} H{}/{} d{} n{} m{} q{}",
            ids_text(&self.live_ids()),
            self.m.known_rev,
            self.m.frontier_rev,
            ids_text(&missing),
            flag(!self.m.reads.is_empty()),
            flag(!self.m.handles.is_empty()),
            flag(self.m.interest > 0),
            ids_text(&self.closure(&self.m.told)),
            self.m.stopping.len(),
            flag(self.m.retry.until.is_some()),
            flag(self.m.awaiting_actor.is_some()),
            flag(self.m.readable),
            self.m.covered.map_or(-1, |rev| rev as i64),
            flag(self.m.audit_due),
            flag(self.m.auditing.is_some()),
            flag(matches!(&self.m.phase, Phase::Live(live) if live.rebuild)),
            tree,
            ids_text(&self.keys),
            self.wfrev,
            self.epoch,
            self.enc_ep,
            ids_text(&hsnap),
            ids_text(&dsnap),
            ids_text(&self.hub_keys),
            self.hub_epoch,
            flag(self.rd),
            self.next_id,
            self.members_left,
            flag(self.stop_req),
        )
    }

    fn built_text(&self, ticket: Ticket, built: &Built<Out>, attempts: u32) -> String {
        let ids: Vec<usize> = built
            .drafts
            .iter()
            .map(|draft| self.id_of_bytes(&draft.bytes))
            .collect();
        format!(
            "[{ticket}.{}.{}.{}.{attempts}@{}]",
            seq_text(&ids),
            built
                .frontier
                .as_ref()
                .map_or(-1, |row| row.if_prior_rev as i64),
            if built.out.is_none() { 'i' } else { 'w' },
            writer_index(built.by),
        )
    }

    /// The events the driver can apply now: the model's guards, derived here from the real
    /// machine's outstanding calls and the environment's facts.
    fn enabled(&self) -> Vec<Value> {
        let shape = self.shape;
        let mut events = vec![];
        if self.stopped {
            events.push(json!({"kind": "none"}));
            return events;
        }
        if self.handle.is_none() {
            events.push(json!({"kind": "open"}));
        } else {
            events.push(json!({"kind": "drop"}));
        }
        if shape.interest {
            if self.m.interest == 0 {
                events.push(json!({"kind": "acq"}));
            } else {
                events.push(json!({"kind": "rel"}));
            }
        }
        let budget = shape.remotes + shape.nlocal;
        for w in 0..shape.writers {
            if self.handle.is_some() && self.m.queue.len() < shape.qcap && self.next_id < budget {
                events.push(json!({"kind": "req_write", "w": w}));
            }
            for k in 1..=shape.burst {
                if self.m.queue.len() < shape.qcap && self.next_id + k <= budget {
                    events.push(json!({"kind": "req_ingest", "a": k, "w": w}));
                }
            }
        }
        if self.handle.is_some() && self.m.reads.is_empty() {
            events.push(json!({"kind": "req_read"}));
        }
        if self.m.known_rev < self.tree.len() as Rev {
            events.push(json!({"kind": "feed"}));
        }
        if self.hub_keys != self.keys || self.hub_epoch != self.epoch {
            events.push(json!({"kind": "epoch"}));
        }
        for r in 0..shape.remotes {
            if !self.tree_has(r) {
                events.push(json!({"kind": "remote_commit", "a": r}));
            }
            if !self.keys.contains(&r) {
                events.push(json!({"kind": "key", "a": r}));
            }
        }
        if self.members_left > 0 {
            events.push(json!({"kind": "member", "a": 1}));
            if shape.toggle_readable && self.rd {
                events.push(json!({"kind": "member", "a": 0}));
            }
        }
        let answers = |kind: &str, results: &[&str]| -> Vec<Value> {
            results
                .iter()
                .filter(|res| shape.fails || !(res.starts_with("fail") || **res == "denied"))
                .map(|res| json!({"kind": kind, "res": res}))
                .collect()
        };
        if matches!(self.m.phase, Phase::Hydrating { .. }) {
            events.extend(answers("hyd", &["done", "fail"]));
        }
        if matches!(&self.m.phase, Phase::Live(live) if matches!(live.remote, Remote::Applying { .. }))
        {
            events.extend(answers("dec", &["done", "fail"]));
        }
        if matches!(self.m.writes, Writes::Encrypting { .. }) {
            events.extend(answers("enc", &["done", "fail", "denied"]));
        }
        if matches!(self.m.writes, Writes::Committing { .. }) {
            if self.enc_ep == self.epoch {
                events.push(json!({"kind": "com", "res": "done"}));
            } else {
                events.push(json!({"kind": "com", "res": "stale"}));
            }
            events.extend(answers("com", &["fail"]));
            if shape.fails && shape.undecided {
                events.push(json!({"kind": "com", "res": "failLanded"}));
            }
        }
        if matches!(self.m.frontier, Frontier::Publishing { .. }) {
            events.extend(answers("pub", &["done", "fail"]));
        }
        if !self.m.stopping.is_empty() {
            events.push(json!({"kind": "cancel_report"}));
        }
        if self.m.awaiting_actor.is_some() {
            events.push(json!({"kind": "actor"}));
        }
        if self.m.auditing.is_some() {
            events.extend(answers("aud_ans", &["clean", "retracted"]));
        }
        if self.m.retry.until.is_some() {
            events.push(json!({"kind": "tick"}));
        }
        if shape.stop_queued && !self.stop_req {
            events.push(json!({"kind": "stop_req"}));
        }
        if self.stop_req || !shape.stop_queued {
            // the Hub's request reaching an empty mailbox, and one reaching a busy mailbox, which
            // the driver refuses (the latter only when the machine would have granted it)
            events.push(json!({"kind": "stop_ans", "res": "ask"}));
            if self.m.evictable() {
                events.push(json!({"kind": "stop_ans", "res": "refuse"}));
            }
        }
        events
    }

    /// An actor no earlier one of the rig is, for the writer `by`.
    fn fresh_actor(&mut self, by: IndividualId) -> ActorId {
        self.next_actor += 1;
        ActorId::from(vec![0xa1, writer_index(by) as u8, self.next_actor])
    }

    /// The changes of the tree that the keys of `snap` open, and those they do not.
    fn open_tree(
        &self,
        snap: &BTreeSet<usize>,
        skip: &BTreeSet<usize>,
    ) -> (Vec<Change>, Vec<ContentRef>) {
        let mut changes = vec![];
        let mut blocked = vec![];
        for &id in self.tree.iter().flatten() {
            if self.keyed(id, snap) {
                if !skip.contains(&id) {
                    changes.push(self.changes[&id].clone());
                }
            } else {
                blocked.push(ContentRef([id as u8; 32]));
            }
        }
        (changes, blocked)
    }

    fn materialized(&self, snap: &BTreeSet<usize>, skip: &BTreeSet<usize>) -> Materialized {
        let (changes, blocked) = self.open_tree(snap, skip);
        Materialized {
            changes,
            bundles: vec![],
            rev: self.tree.len() as Rev,
            frontier: crate::executor::Frontier {
                rev: self.wfrev,
                epoch: 0,
                heads: self.published_heads.clone(),
            },
            blocked,
            withheld: false,
        }
    }

    /// The driver answers the call the machine has out of this `kind` (`hyd`, `dec`, `enc`, `com`
    /// or `pub`) with `res`, and the world takes what the answer did.
    fn answer_call(&mut self, kind: &str, res: &str) {
        match kind {
            "aud_ans" => {
                let call = self.audit_call.take().unwrap();
                self.m.audited(call, Outcome::Done(res == "retracted"));
            }
            "hyd" => {
                let (call, snap) = self.hydrating.take().unwrap();
                let outcome = match res {
                    "done" => Outcome::Done(self.materialized(&snap, &BTreeSet::new())),
                    "fail" => Outcome::Failed,
                    other => panic!("unknown result {other}"),
                };
                self.m.hydrated(call, outcome);
            }
            "dec" => {
                let (call, snap) = self.decrypting.take().unwrap();
                let outcome = match res {
                    "done" => Outcome::Done(self.materialized(&snap, &self.live_ids())),
                    "fail" => Outcome::Failed,
                    other => panic!("unknown result {other}"),
                };
                self.m.decrypted(call, outcome);
            }
            "enc" => {
                let (call, ids) = self.encrypting.take().unwrap();
                let outcome = match res {
                    "done" => {
                        self.enc_ep = self.epoch;
                        let token = self.next_token;
                        self.next_token += 1;
                        let ciphertexts = ids.iter().map(|id| vec![*id as u8]).collect();
                        self.token_ids.insert(token, ids.clone());
                        self.unsettled.insert(token);
                        Outcome::Done(EncryptedBatch {
                            token,
                            ciphertexts,
                            epoch: self.epoch,
                            fragments: vec![None; ids.len()],
                        })
                    }
                    "fail" => Outcome::Failed,
                    "denied" => Outcome::Denied,
                    other => panic!("unknown result {other}"),
                };
                self.m.encrypted(call, outcome);
            }
            "com" => {
                let (call, ids, plan) = self.committing.take().unwrap();
                let lands = res == "done" || res == "failLanded";
                let mut landed = None;
                if lands {
                    let prior = self.tree.len() as Rev;
                    // the whole batch is one revision of the tree, or none is (law 14)
                    self.tree.push(ids);
                    let rev = self.tree.len() as Rev;
                    // the store writes the frontier row only if the tree was where it expected
                    if let Some(row) = &plan.frontier
                        && row.if_prior_rev == prior
                    {
                        self.wfrev = rev;
                        self.published_heads.clone_from(&row.heads);
                    }
                    landed = Some(Landed {
                        rev,
                        prior_rev: prior,
                    });
                }
                let outcome = match res {
                    "done" => Outcome::Done(landed.unwrap()),
                    "stale" => Outcome::Stale { doc: 0 },
                    "fail" | "failLanded" => Outcome::Failed,
                    other => panic!("unknown result {other}"),
                };
                self.m.committed(call, outcome);
            }
            "pub" => {
                let (call, heads, rev) = self.publishing.take().unwrap();
                let outcome = match res {
                    "done" => {
                        self.wfrev = rev;
                        self.published_heads = heads;
                        Outcome::Done(())
                    }
                    "fail" => Outcome::Failed,
                    other => panic!("unknown result {other}"),
                };
                self.m.published(call, outcome);
            }
            other => unreachable!("{other} is no call"),
        }
    }

    /// Apply one event: the input, then the flush. Returns the commands the machine emitted, as
    /// the model names them.
    fn apply(&mut self, event: &Value) -> Vec<Value> {
        let kind = event["kind"].as_str().unwrap();
        let res = event["res"].as_str().unwrap_or("");
        let arg = event["a"].as_u64().unwrap_or(0) as usize;
        let by = writer(event["w"].as_u64().unwrap_or(0) as u8);
        match kind {
            "none" => return vec![],
            "open" => self.handle = Some(self.m.opened()),
            "drop" => self.m.handle_dropped(self.handle.take().unwrap()),
            "acq" => self.m.interest_acquired(),
            "rel" => self.m.interest_released(),
            "req_write" => {
                let id = self.next_id;
                self.next_id += 1;
                let built = Arc::clone(&self.built);
                self.m.write(
                    id as Ticket,
                    self.handle.unwrap(),
                    by,
                    Edit::new(move |tx| {
                        built.lock().unwrap().push_back(id);
                        tx.put(ROOT, format!("c{id}"), 0_i64)?;
                        Ok(vec![id])
                    }),
                );
            }
            "req_ingest" => {
                let first = self.next_id;
                self.next_id += arg;
                let changes: Vec<Change> = (first..first + arg)
                    .map(|id| {
                        let change = author_change(id, 0xc0);
                        self.learn(id, change.clone());
                        change
                    })
                    .collect();
                self.m.ingest(first as Ticket, by, changes);
            }
            "req_read" => self.m.read(
                READ,
                self.handle.unwrap(),
                Box::new(|doc| {
                    doc.keys(ROOT)
                        .map(|key| key.strip_prefix('c').unwrap().parse().unwrap())
                        .collect::<BTreeSet<usize>>()
                        .into_iter()
                        .collect()
                }),
            ),
            "feed" => self.m.tree_changed(self.tree.len() as Rev),
            "epoch" => {
                self.hub_keys.clone_from(&self.keys);
                self.hub_epoch = self.epoch;
                self.m.epoch_moved(self.rd, 0);
            }
            "remote_commit" => {
                self.tree.push(vec![arg]);
                return vec![];
            }
            "key" => {
                self.keys.insert(arg);
                return vec![];
            }
            "member" => {
                self.epoch += 1;
                self.members_left -= 1;
                self.rd = arg == 1;
                return vec![];
            }
            "hyd" | "dec" | "enc" | "com" | "pub" | "aud_ans" => self.answer_call(kind, res),
            "cancel_report" => {
                let (call, read) = self.cancelled.remove(0);
                self.report_cancelled(call, read);
            }
            "actor" => {
                let (call, by) = self.actor_call.take().unwrap();
                let actor = self.fresh_actor(by);
                self.m.actor_assigned(call, actor);
            }
            "tick" => self.now = self.m.retry.until.unwrap(),
            "stop_req" => {
                self.stop_req = true;
                return vec![];
            }
            "stop_ans" => {
                // the driver grants a stop only if the machine is evictable and nothing waits in
                // its mailbox (`ask` is a request reaching an empty one)
                self.stop_req = false;
                return if res == "ask" && self.m.evictable() {
                    self.stopped = true;
                    vec![json!({"kind": "Stopped"})]
                } else {
                    vec![json!({"kind": "StopRefused"})]
                };
            }
            other => panic!("unknown event kind {other}"),
        }
        self.flush()
    }

    fn report_cancelled(&mut self, call: CallId, read: ReadKind) {
        match read {
            ReadKind::Hydrate => self.m.hydrated(call, Outcome::Cancelled),
            ReadKind::Decrypt => self.m.decrypted(call, Outcome::Cancelled),
        }
    }

    fn flush(&mut self) -> Vec<Value> {
        let mut out = vec![];
        self.m.flush(self.now, &mut out);
        let commands: Vec<Value> = out
            .into_iter()
            .map(|command| self.record(command))
            .collect();
        if self.shape.atomic_cancel {
            // the driver reports a cancelled call at once
            while let Some((call, read)) = self.cancelled.pop() {
                self.report_cancelled(call, read);
                let mut more = vec![];
                self.m.flush(self.now, &mut more);
                assert!(
                    more.is_empty(),
                    "a cancelled call's report starts nothing: {more:?}"
                );
            }
        }
        sorted(commands)
    }

    /// The model's name for a command, remembering the call it opens.
    fn record(&mut self, command: Command<Out>) -> Value {
        match command {
            Command::Hydrate { call } => {
                assert!(self.hydrating.is_none());
                self.hydrating = Some((call, self.keys.clone()));
                json!({"kind": "Hydrate"})
            }
            Command::Decrypt { call, heads, rev } => {
                assert!(self.decrypting.is_none());
                self.decrypting = Some((call, self.keys.clone()));
                json!({"kind": "Decrypt", "a": rev, "set": self.closure(&heads)})
            }
            Command::PrepareEncrypt { call, by, changes } => {
                let ids: Vec<usize> = changes
                    .into_iter()
                    .map(|draft| {
                        assert!(draft.fragment.is_none(), "no hash is a boundary");
                        let parsed = Change::from_bytes(draft.bytes).unwrap();
                        match self.by_hash.get(&parsed.hash()) {
                            Some((id, _)) => *id,
                            None => {
                                let id =
                                    self.built.lock().unwrap().pop_front().expect(
                                        "a write's closure ran before its change was prepared",
                                    );
                                self.learn(id, parsed);
                                id
                            }
                        }
                    })
                    .collect();
                assert!(
                    ids.windows(2).all(|pair| pair[0] < pair[1]),
                    "a batch's changes are in causal order: {ids:?}"
                );
                assert!(
                    self.unsettled.is_empty(),
                    "a batch's encryption is prepared only after the previous one was settled"
                );
                assert!(self.encrypting.is_none());
                let value = json!({"kind": "Prepare", "w": writer_index(by), "set": ids});
                self.encrypting = Some((call, ids));
                value
            }
            Command::Commit { call, plan } => {
                let ids = self.token_ids[&plan.batch.token].clone();
                assert!(self.committing.is_none());
                let value = json!({
                    "kind": "Commit",
                    "set": ids,
                    "b": plan.frontier.as_ref().map_or(-1, |row| row.if_prior_rev as i64),
                    "c": plan.if_epoch.unwrap(),
                });
                self.committing = Some((call, ids, plan));
                value
            }
            Command::SettleEncrypt { token, applied } => {
                assert!(self.unsettled.remove(&token), "a token is settled once");
                json!({"kind": "Settle", "s": if applied { "applied" } else { "dropped" }})
            }
            Command::Reply { ticket, result } => {
                if ticket == READ {
                    match result {
                        Ok(seen) => json!({"kind": "Reply", "a": -1, "s": "read", "set": seen}),
                        Err(error) => {
                            json!({"kind": "Reply", "a": -1, "s": rejected(&error), "set": []})
                        }
                    }
                } else {
                    let s = result
                        .as_ref()
                        .map_or_else(|error| rejected(error), |_| "ok");
                    json!({"kind": "Reply", "a": ticket, "s": s, "set": []})
                }
            }
            Command::Wrote { ticket, result } => {
                let s = result
                    .as_ref()
                    .map_or_else(|error| rejected(error), |_| "ok");
                json!({"kind": "Reply", "a": ticket, "s": s, "set": []})
            }
            Command::Ingested { ticket, result } => {
                let s = result
                    .as_ref()
                    .map_or_else(|error| rejected(error), |_| "ok");
                json!({"kind": "Ingested", "a": ticket, "s": s})
            }
            Command::Notify { origin, heads } => json!({
                "kind": "Notify",
                "s": match origin { Origin::Local => "local", Origin::Remote => "remote" },
                "set": self.closure(&heads),
            }),
            Command::PublishFrontier {
                call, heads, rev, ..
            } => {
                let value = json!({"kind": "Publish", "a": rev, "set": self.closure(&heads)});
                self.publishing = Some((call, heads, rev));
                value
            }
            Command::Cancel { call } => {
                let read = if self.hydrating.as_ref().is_some_and(|(c, _)| *c == call) {
                    self.hydrating = None;
                    ReadKind::Hydrate
                } else {
                    assert!(self.decrypting.as_ref().is_some_and(|(c, _)| *c == call));
                    self.decrypting = None;
                    ReadKind::Decrypt
                };
                self.cancelled.push((call, read));
                json!({"kind": "Cancel"})
            }
            Command::NewActor { call, by } => {
                self.actor_call = Some((call, by));
                json!({"kind": "NewActor", "w": writer_index(by)})
            }
            Command::Cover { call } => {
                // the model's driver answers the question in the step that asks it (no checkpoint
                // is ever due: the world has no keyhive)
                self.m.covered(call, Outcome::Done(()));
                json!({"kind": "Cover"})
            }
            Command::Audit { call } => {
                // answered by a later `aud_ans` event: the world decides what the Keyline ruled
                self.audit_call = Some(call);
                json!({"kind": "Audit"})
            }
            other @ (Command::Prepared { .. } | Command::Evictable) => {
                panic!("the model has no such command: {other:?}")
            }
        }
    }
}

/// The model's name for a refusal.
fn rejected(error: &Rejected<Out>) -> &'static str {
    match error {
        Rejected::Failed => "failed",
        Rejected::Denied => "denied",
        Rejected::Stale => "stale",
        Rejected::Unreadable => "unreadable",
        Rejected::StaleHandle => "stale_handle",
        other => panic!("the model has no such refusal: {other:?}"),
    }
}

/// Every edge of `fixture`'s graph, against the machine.
fn check_graph(fixture: &str) {
    let graph = Graph::load(fixture);
    assert_eq!(
        Rig::new(graph.shape).project(),
        graph.nodes[0],
        "the initial node"
    );
    for (node, edges) in graph.edges.iter().enumerate() {
        let rig = graph.rig_at(node);
        assert_eq!(
            rig.project(),
            graph.nodes[node],
            "path {:?} did not reach node {node}",
            graph.paths[node]
        );
        // The driver can apply exactly the events the model has edges for.
        let enabled = sorted(rig.enabled());
        let modelled = sorted(
            edges
                .iter()
                .map(|(event, ..)| graph.events[*event].clone())
                .collect(),
        );
        assert_eq!(
            enabled, modelled,
            "events enabled at node {node} {}",
            graph.nodes[node]
        );
        for &(event, cmdset, to) in edges {
            let mut rig = graph.rig_at(node);
            let emitted = rig.apply(&graph.events[event]);
            let context = format!(
                "node {node} {} --{}-->",
                graph.nodes[node], graph.events[event]
            );
            assert_eq!(
                emitted,
                sorted(graph.cmdsets[cmdset].clone()),
                "commands of {context}"
            );
            assert_eq!(rig.project(), graph.nodes[to], "next node of {context}");
        }
    }
}

#[test]
fn every_edge_matches_the_model_of_parking() {
    check_graph(PARK);
}

#[test]
fn every_edge_matches_the_model_of_writing() {
    check_graph(WRITE);
}

#[test]
fn every_edge_matches_the_model_of_two_writers_of_one_document() {
    check_graph(WRITERS);
}

#[test]
fn every_edge_matches_the_model_of_remote_content_meeting_a_write() {
    check_graph(MIXED);
}

#[test]
fn every_edge_matches_the_model_with_cancelled_reads_and_queued_stops() {
    check_graph(CANCEL);
}
