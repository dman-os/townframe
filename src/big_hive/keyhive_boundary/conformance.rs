//! Full-graph conformance of [`KeyhiveBoundary`] with the Quint model `spec/boundary.qnt`.
//!
//! TLC enumerates the whole reachable graph of three of the model's configurations (`graph`: two
//! encryptions at once, `graphDecrypt`: an encryption beside a decryption, `graphServe`: an
//! encryption beside a serve) and `spec/boundary.py`
//! exports them as `spec/boundary.graph.json` and `spec/decrypt.graph.json` and `spec/serve.graph.json` (how to regenerate
//! them: `spec/README.md`). A node is the machine and its driver's state, an edge is one input of the
//! machine (or one step of the environment that is no input) with its flush, and carries the
//! commands the machine emits. [`Rig`] is the driver: it keeps the calls the machine has out
//! and the environment's facts (the store's epochs, which plans landed), turns an abstract event
//! into the real method calls, and projects the machine to the model's node. The tests:
//!
//! * `every_edge_matches_the_model`: from each node, the events the rig can apply are exactly
//!   the model's, and each one emits exactly the commands and lands exactly in the node the
//!   edge says. Every node is reached by replaying a shortest path of the model's own edges
//!   against the machine, so a state the machine does not reach in the way the model says fails
//!   there.
//! * `a_trapped_machine_ignores_every_input`: the trapped node is one node of the model
//!   whatever the machine holds, so the check that nothing follows a trap lives here.

use std::collections::BTreeMap;
use std::collections::VecDeque;

use serde_json::Value;
use serde_json::json;

use super::*;

const ENCRYPTIONS: &str = include_str!("spec/boundary.graph.json");
const WITH_DECRYPT: &str = include_str!("spec/decrypt.graph.json");
const WITH_SERVE: &str = include_str!("spec/serve.graph.json");
const LOCKED_KINDS: &str = include_str!("spec/locked.graph.json");

/// The one session of a configuration with contact cards, open from the start.
const CARD_SESSION: SessionId = 1;

/// The payload of every decryption, so a held request is told apart from an encryption's.
const DECRYPT_PAYLOAD: u8 = 0xD0;

/// The sizes the graph was exported with (`config` of the fixture).
#[derive(Clone, Copy)]
struct Shape {
    docs: usize,
    slots: usize,
    max_locked: u64,
    decrypt: bool,
    serve: bool,
    card: bool,
    found: bool,
}

struct Graph {
    shape: Shape,
    /// Each node as the text `boundary.py` names it.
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
        let shape = Shape {
            docs: config["docs"].as_u64().unwrap() as usize,
            slots: config["slots"].as_u64().unwrap() as usize,
            max_locked: config["max_locked"].as_u64().unwrap(),
            decrypt: config["decrypt"].as_bool().unwrap(),
            serve: config
                .get("serve")
                .is_some_and(|serve| serve.as_bool().unwrap()),
            card: config
                .get("card")
                .is_some_and(|card| card.as_bool().unwrap()),
            found: config
                .get("found")
                .is_some_and(|found| found.as_bool().unwrap()),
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

fn ints(value: &Value) -> Vec<usize> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item.as_u64().unwrap() as usize)
        .collect()
}

/// Commands compare as sets: sorted by their canonical text.
fn sorted(mut commands: Vec<Value>) -> Vec<Value> {
    commands.sort_by_key(|command| command.to_string());
    commands
}

/// The driver and the environment around the machine.
struct Rig {
    shape: Shape,
    m: KeyhiveBoundary,
    now: Instant,
    /// The caller's call ids, unique, and the slot each request belongs to.
    next_call: CallId,
    slot_of_call: BTreeMap<CallId, usize>,
    /// The document each encryption slot asked about, and its token (the machine's call).
    slot_doc: Vec<usize>,
    token: Vec<Option<u64>>,
    // The calls the machine has out, by what they are about.
    hydrating: BTreeMap<usize, CallId>,
    encrypting: BTreeMap<usize, CallId>,
    decrypting: Option<CallId>,
    /// The read out is an epoch-key read (the model's decryption slot stands for either, and the
    /// replay alternates which one it asks).
    reading_key: bool,
    serving: Option<CallId>,
    /// The document the locked operation asked for founds, while it is out.
    founding: Option<u64>,
    applying: BTreeMap<usize, CallId>,
    /// The locked operation's call out, and what it is: `lock`, `begin`, `run`, `commit`,
    /// `rollback` or `reopen`.
    locked_call: Option<(&'static str, CallId)>,
    // The environment: the store's key epochs, and per encryption slot the epoch it carries,
    // whether its plan's commit landed, and whether a locked operation committed since it was
    // prepared. `left` is the locked operations still to ask for; `pend_bump` the documents
    // the one in flight moves the epoch of when it commits.
    epoch: Vec<u64>,
    ep: Vec<u64>,
    landed: Vec<bool>,
    stale: Vec<bool>,
    /// The documents whose key is not derivable, and per slot whether its encryption rotates.
    underiv: Vec<bool>,
    rot: Vec<bool>,
    left: u64,
    pend_bump: Vec<usize>,
}

impl Rig {
    fn new(shape: Shape) -> Self {
        let mut m = KeyhiveBoundary::new(Config::default());
        if shape.card {
            m.session_opened(CARD_SESSION);
        }
        Self {
            shape,
            m,
            now: Instant::now(),
            next_call: 1000,
            slot_of_call: BTreeMap::new(),
            slot_doc: vec![0; shape.slots],
            token: vec![None; shape.slots],
            hydrating: BTreeMap::new(),
            encrypting: BTreeMap::new(),
            decrypting: None,
            reading_key: false,
            serving: None,
            founding: None,
            applying: BTreeMap::new(),
            locked_call: None,
            epoch: vec![0; shape.docs],
            ep: vec![0; shape.slots],
            landed: vec![false; shape.slots],
            stale: vec![false; shape.slots],
            underiv: vec![false; shape.docs],
            rot: vec![false; shape.slots],
            left: shape.max_locked,
            pend_bump: vec![],
        }
    }

    fn phase_of(&self, slot: usize) -> (&'static str, usize, bool) {
        let held = self.m.held.iter().find(
            |request| matches!(&request.work, Work::Encrypt(changes) if changes[0][0] as usize == slot),
        );
        let token = self.token[slot].and_then(|token| self.m.tokens.get(&token));
        assert!(
            held.is_none() || token.is_none(),
            "slot {slot} is held and has a token"
        );
        if let Some(request) = held {
            return ("held", request.doc as usize, false);
        }
        match token {
            None => ("free", 0, false),
            Some(token) => (
                match token.state {
                    TokenState::Encrypting { .. } => "encrypting",
                    TokenState::Prepared { .. } => "prepared",
                    TokenState::ApplyWanted { .. } => "applyWanted",
                    TokenState::Applying { .. } => "applying",
                },
                token.doc as usize,
                token.lost,
            ),
        }
    }

    /// The machine and its driver, as the text of the model's node (`node` of `boundary.py`).
    fn project(&self) -> String {
        if self.m.is_trapped() {
            // A trap resets the model's state to one node: the machine is not looked into.
            return "trapped".into();
        }
        let docs: String = (0..self.shape.docs as u64)
            .map(|doc| match self.m.docs.get(&doc) {
                None => 'n',
                Some(Load::Loading(_)) => 'l',
                Some(Load::Loaded) => 'L',
            })
            .collect();
        let digits = |items: &mut dyn Iterator<Item = String>| items.collect::<String>();
        let evict = digits(&mut self.m.evict_wanted.iter().map(|doc| doc.to_string()));
        let enc: Vec<String> = (0..self.shape.slots)
            .map(|slot| match self.phase_of(slot) {
                ("free", ..) => "free".to_string(),
                (phase, doc, lost) => format!(
                    "{phase}@{doc}{}[e{}{}{}{}]",
                    if lost { "!" } else { "" },
                    self.ep[slot],
                    if self.landed[slot] { "L" } else { "" },
                    if self.stale[slot] { "S" } else { "" },
                    if self.rot[slot] { "R" } else { "" },
                ),
            })
            .collect();
        let held_decrypt = self.m.held.iter().find_map(|request| match &request.work {
            Work::Decrypt(_) | Work::EpochKey(_) => Some(request.doc),
            Work::Encrypt(_) => None,
        });
        assert!(
            self.m.decrypting.len() + self.m.keying.len() <= 1,
            "one decryption at a time"
        );
        let out_decrypt = self
            .m
            .decrypting
            .values()
            .chain(self.m.keying.values())
            .next()
            .map(|(_, doc)| *doc);
        let dec = match (held_decrypt, out_decrypt) {
            (None, None) => "free".to_string(),
            (Some(doc), None) => format!("held@{doc}"),
            (None, Some(doc)) => format!("out@{doc}"),
            (Some(_), Some(_)) => panic!("a decryption is held and out"),
        };
        assert!(
            self.m.serving_held.len() + self.m.serving.len() <= 1,
            "one serve at a time"
        );
        let srv = match (self.m.serving_held.is_empty(), self.m.serving.is_empty()) {
            _ if !self.shape.serve => String::new(),
            (true, true) => " srv=free".to_string(),
            (false, true) => " srv=held".to_string(),
            (true, false) => " srv=out".to_string(),
            (false, false) => panic!("a serve is held and out"),
        };
        let kinds = if self.shape.card {
            format!(
                " qc={} ac={} card={}",
                u8::from(
                    self.m
                        .queue
                        .iter()
                        .any(|queued| { matches!(queued.op, Some(LockedOp::ContactCard { .. })) })
                ),
                u8::from(
                    self.m
                        .active
                        .as_ref()
                        .is_some_and(|active| active.card.is_some())
                ),
                u8::from(self.m.has_card(CARD_SESSION)),
            )
        } else {
            String::new()
        };
        let kinds = if self.shape.found {
            let doc = |op: Option<&LockedOp>| match op {
                // the model founds one document per operation
                Some(LockedOp::Found { doc: Some(doc), .. }) => *doc as i64,
                Some(LockedOp::Batch { docs, .. }) => docs.first().map_or(-1, |doc| *doc as i64),
                _ => -1,
            };
            format!(
                "{kinds} qf={} af={}",
                self.m
                    .queue
                    .iter()
                    .map(|q| doc(q.op.as_ref()))
                    .max()
                    .unwrap_or(-1),
                self.m
                    .active
                    .as_ref()
                    .and_then(|active| active.founds.first().copied())
                    .map_or(-1, |d| d as i64),
            )
        } else {
            kinds
        };
        let act = match self.m.active.as_ref().map(|active| &active.phase) {
            None => "none",
            Some(Phase::Locking(_)) => "locking",
            Some(Phase::Beginning(_)) => "beginning",
            Some(Phase::Running(_)) => "running",
            Some(Phase::Committing(..)) => "committing",
            Some(Phase::RollingBack(_)) => "rollingBack",
            Some(Phase::Reopening(_)) => "reopening",
        };
        format!(
            "docs={docs} ev={evict} enc={} dec={dec}{srv}{kinds} q={} act={act} epoch={} und={} left={} bump={}",
            enc.join(","),
            self.m.queue.len(),
            digits(&mut self.epoch.iter().map(|epoch| epoch.to_string())),
            digits(
                &mut (0..self.shape.docs)
                    .filter(|doc| self.underiv[*doc])
                    .map(|doc| doc.to_string())
            ),
            self.left,
            digits(&mut self.pend_bump.iter().map(|doc| doc.to_string())),
        )
    }

    /// The events the driver can apply now: the model's guards, derived here from the real
    /// machine's outstanding calls and the environment's facts.
    fn enabled(&self) -> Vec<Value> {
        let mut events = vec![];
        let results = |kinds: &[&str]| kinds.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        let mut push = |event: Value| events.push(event);
        if self.m.is_trapped() {
            for slot in 0..self.shape.slots {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_enc", "slot": slot, "doc": doc}));
                }
            }
            if self.shape.decrypt {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_dec", "doc": doc}));
                }
            }
            if self.shape.serve {
                push(json!({"kind": "req_srv"}));
            }
            push(json!({"kind": "req_locked"}));
            if self.shape.card {
                push(json!({"kind": "req_card"}));
            }
            if self.shape.found {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_found", "doc": doc}));
                }
            }
            return events;
        }
        for slot in 0..self.shape.slots {
            let (phase, doc, _) = self.phase_of(slot);
            if phase == "free" {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_enc", "slot": slot, "doc": doc}));
                }
            }
            if self.encrypting.contains_key(&slot) {
                for res in results(&["done", "refused", "fail"]) {
                    push(json!({"kind": "encrypt", "slot": slot, "res": res}));
                }
            }
            if self.applying.contains_key(&slot) {
                for res in results(&["done", "refused", "fail"]) {
                    if res != "done" || !self.stale[slot] {
                        push(json!({"kind": "apply", "slot": slot, "res": res}));
                    }
                }
            }
            if phase == "prepared" {
                let writer_free = !matches!(
                    self.m.active.as_ref().map(|active| &active.phase),
                    Some(Phase::Running(_) | Phase::Committing(..) | Phase::RollingBack(_))
                );
                if !self.landed[slot] && self.epoch[doc] == self.ep[slot] && writer_free {
                    push(json!({"kind": "land", "slot": slot}));
                }
                push(json!({"kind": "settle", "slot": slot, "ok": self.landed[slot]}));
            }
        }
        if self.shape.decrypt {
            if self
                .m
                .held
                .iter()
                .all(|r| !matches!(r.work, Work::Decrypt(_) | Work::EpochKey(_)))
                && self.decrypting.is_none()
            {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_dec", "doc": doc}));
                }
            }
            if self.decrypting.is_some() {
                for res in results(&["done", "refused", "fail"]) {
                    push(json!({"kind": "decrypt", "res": res}));
                }
            }
        }
        if self.shape.serve {
            if self.m.serving_held.is_empty() && self.serving.is_none() {
                push(json!({"kind": "req_srv"}));
            }
            if self.serving.is_some() {
                for res in results(&["done", "refused", "fail"]) {
                    push(json!({"kind": "srv", "res": res}));
                }
            }
        }
        if self.left > 0 && self.m.queue.is_empty() {
            push(json!({"kind": "req_locked"}));
            if self.shape.card {
                push(json!({"kind": "req_card"}));
            }
            if self.shape.found {
                for doc in 0..self.shape.docs {
                    push(json!({"kind": "req_found", "doc": doc}));
                }
            }
        }
        for doc in self.hydrating.keys() {
            for res in results(&["done", "fail"]) {
                push(json!({"kind": "hydrate", "doc": doc, "res": res}));
            }
        }
        // The instance is replaced or closed by the driver, which does so with no keyhive call
        // of this machine out, and no locked operation of its past the wait for the lock.
        let calls_out = !self.hydrating.is_empty()
            || !self.encrypting.is_empty()
            || !self.applying.is_empty()
            || self.decrypting.is_some()
            || self.serving.is_some();
        if !calls_out && self.locked_call.is_none_or(|(kind, _)| kind == "lock") {
            push(json!({"kind": "lost"}));
        }
        if let Some((kind, _)) = self.locked_call {
            match kind {
                "lock" => push(json!({"kind": "lock"})),
                "begin" | "rollback" | "reopen" => {
                    for res in results(&["done", "fail"]) {
                        push(json!({"kind": kind, "res": res}));
                    }
                }
                "run" => {
                    for res in results(&["refused", "fail"]) {
                        push(json!({"kind": "run", "res": res}));
                    }
                    let subsets: [&[usize]; 4] = [&[], &[0], &[1], &[0, 1]];
                    for hyd in subsets {
                        for bump in subsets {
                            push(json!({"kind": "run", "res": "done", "hyd": hyd, "bump": bump}));
                        }
                    }
                }
                "commit" => {
                    for res in results(&["done", "refused", "fail"]) {
                        push(json!({"kind": "commit", "res": res}));
                    }
                }
                other => unreachable!("{other}"),
            }
        }
        for doc in 0..self.shape.docs as u64 {
            if self.m.docs.contains_key(&doc) && !self.m.evict_wanted.contains(&doc) {
                push(json!({"kind": "evict", "doc": doc}));
            }
        }
        events
    }

    fn fresh_call(&mut self) -> CallId {
        self.next_call += 1;
        self.next_call
    }

    fn ended<T>(res: &str, done: T) -> Ended<T> {
        match res {
            "done" => Ended::Done(done),
            "refused" => Ended::Refused,
            "fail" => Ended::StoreFailed,
            other => panic!("unknown result {other}"),
        }
    }

    /// Apply one event: the input, then the flush. Returns the commands the machine emitted, as
    /// the model names them.
    fn apply(&mut self, event: &Value) -> Vec<Value> {
        let kind = event["kind"].as_str().unwrap();
        let slot = event["slot"].as_u64().unwrap_or(0) as usize;
        let doc = event["doc"].as_u64().unwrap_or(0);
        let res = event["res"].as_str().unwrap_or("");
        match kind {
            "req_enc" => {
                let call = self.fresh_call();
                self.slot_of_call.insert(call, slot);
                self.slot_doc[slot] = doc as usize;
                self.m.prepare_encrypt(call, doc, vec![vec![slot as u8]]);
            }
            "req_dec" => {
                let call = self.fresh_call();
                if call.is_multiple_of(2) {
                    self.m.decrypt(call, doc, vec![DECRYPT_PAYLOAD]);
                } else {
                    self.m.epoch_key(call, doc, Some(vec![DECRYPT_PAYLOAD]));
                }
            }
            "req_srv" => {
                let call = self.fresh_call();
                self.m.serve(call, ServeRequest::TotalOps);
            }
            "srv" => {
                let call = self.serving.take().unwrap();
                self.m.served(call, Self::ended(res, Served::TotalOps(0)));
            }
            "req_found" => {
                if !self.m.is_trapped() {
                    self.left -= 1;
                }
                self.founding = Some(doc);
                self.m.locked(
                    1,
                    LockedOp::Found {
                        doc: Some(doc),
                        spec: super::Secret::default(),
                    },
                );
            }
            "req_card" => {
                if !self.m.is_trapped() {
                    self.left -= 1;
                }
                self.m.locked(
                    1,
                    LockedOp::ContactCard {
                        from: CARD_SESSION,
                        card: vec![],
                    },
                );
            }
            "req_locked" => {
                if !self.m.is_trapped() {
                    self.left -= 1;
                }
                self.m.locked(1, LockedOp::Membership(vec![]));
            }
            "hydrate" => {
                let call = self.hydrating.remove(&(doc as usize)).unwrap();
                self.m.hydrated(call, Self::ended(res, ()));
            }
            "encrypt" => {
                let call = self.encrypting.remove(&slot).unwrap();
                let epoch = self.epoch[self.slot_doc[slot]];
                self.ep[slot] = epoch;
                // Encrypting while the key is underivable rotates: the plan carries a CGKA op.
                let rotates = res == "done" && self.underiv[self.slot_doc[slot]];
                self.rot[slot] = rotates;
                let prepared = Prepared {
                    ciphertexts: vec![vec![slot as u8]],
                    events: if rotates {
                        vec![slot as u64 + 1]
                    } else {
                        vec![]
                    },
                    epoch,
                };
                self.m.encrypted(call, Self::ended(res, prepared));
            }
            "decrypt" => {
                let call = self.decrypting.take().unwrap();
                if self.reading_key {
                    self.m.epoch_keyed(call, Self::ended(res, None));
                } else {
                    self.m.decrypted(call, Self::ended(res, vec![]));
                }
            }
            "apply" => {
                let call = self.applying.remove(&slot).unwrap();
                self.m.applied(call, Self::ended(res, ()));
            }
            "lock" | "begin" | "rollback" | "reopen" | "run" | "commit" => {
                let (expected, call) = self.locked_call.take().unwrap();
                assert_eq!(expected, kind, "the locked operation's call out");
                match kind {
                    "lock" => self.m.lock_acquired(call),
                    "begin" => self.m.began(call, Self::ended(res, ())),
                    "run" => {
                        let docs = |key: &str| event.get(key).map(ints).unwrap_or_default();
                        let report = Report {
                            hydrated: docs("hyd").iter().map(|d| *d as u64).collect(),
                            events: vec![],
                            // At the floor: no refill is queued or asked for.
                            prekeys: Config::default().prekey_floor,
                        };
                        if res == "done" {
                            self.pend_bump = docs("bump");
                        }
                        self.m.ran(call, Self::ended(res, report));
                    }
                    "commit" => {
                        // A committed locked operation moves the epochs it said, and keyhive
                        // refuses to apply what was prepared before it.
                        if res == "done" {
                            for slot in 0..self.shape.slots {
                                let (phase, _, _) = self.phase_of(slot);
                                if phase == "prepared" || phase == "applyWanted" {
                                    self.stale[slot] = true;
                                }
                            }
                            for doc in std::mem::take(&mut self.pend_bump) {
                                self.underiv[doc] = true;
                                self.epoch[doc] += 1;
                            }
                        }
                        self.pend_bump.clear();
                        self.m.committed(call, Self::ended(res, ()));
                    }
                    "rollback" => self.m.rolled_back(call, Self::ended(res, ())),
                    "reopen" => self.m.reopened(call, Self::ended(res, ())),
                    _ => unreachable!(),
                }
                if kind == "run" && res != "done" {
                    self.pend_bump.clear();
                }
            }
            "land" => {
                // Not an input of the machine: the commit executor lands the plan.
                self.landed[slot] = true;
                if self.rot[slot] {
                    // A landed rotation moves the epoch and makes the key derivable.
                    let doc = self.slot_doc[slot];
                    self.epoch[doc] += 1;
                    self.underiv[doc] = false;
                }
            }
            "settle" => {
                let token = self.token[slot].unwrap();
                self.m.settle_encrypt(token, event["ok"].as_bool().unwrap());
            }
            "evict" => self.m.evict(doc),
            "lost" => self.m.instance_lost(),
            other => panic!("unknown event kind {other}"),
        }
        self.flush()
    }

    fn flush(&mut self) -> Vec<Value> {
        let mut out = vec![];
        self.m.flush(self.now, &mut out);
        let commands: Vec<Value> = out
            .into_iter()
            // the model is one individual; telling siblings is the driver's and has no edge in it
            .filter(|command| !matches!(command, Command::Told { .. }))
            .map(|command| self.record(command))
            .collect();
        if self.m.is_trapped() {
            // The model's trapped node is one node: whatever the driver held is gone.
            let mut fresh = Rig::new(self.shape);
            std::mem::swap(&mut fresh.m, &mut self.m);
            fresh.now = self.now;
            fresh.next_call = self.next_call;
            *self = fresh;
        }
        for slot in 0..self.shape.slots {
            if self.phase_of(slot).0 == "free" {
                self.ep[slot] = 0;
                self.landed[slot] = false;
                self.stale[slot] = false;
                self.rot[slot] = false;
                self.token[slot] = None;
            }
        }
        sorted(commands)
    }

    /// The model's name for a command, remembering the call it opens.
    fn record(&mut self, command: Command) -> Value {
        match command {
            Command::Hydrate { call, doc } => {
                self.hydrating.insert(doc as usize, call);
                json!({"kind": "Hydrate", "doc": doc})
            }
            Command::Encrypt { call, doc, changes } => {
                let slot = changes[0][0] as usize;
                self.encrypting.insert(slot, call);
                self.token[slot] = Some(call);
                json!({"kind": "Encrypt", "slot": slot, "doc": doc})
            }
            Command::Decrypt { call, doc, payload } => {
                assert_eq!(payload, [DECRYPT_PAYLOAD]);
                self.decrypting = Some(call);
                self.reading_key = false;
                json!({"kind": "Decrypt", "doc": doc})
            }
            Command::EpochKey { call, doc, epoch } => {
                assert_eq!(epoch, Some(vec![DECRYPT_PAYLOAD]));
                self.decrypting = Some(call);
                self.reading_key = true;
                json!({"kind": "Decrypt", "doc": doc})
            }
            Command::ApplyEncrypt { call, token } => {
                let slot = self.slot_of_token(token);
                self.applying.insert(slot, call);
                json!({"kind": "ApplyEncrypt", "slot": slot})
            }
            Command::DropEncrypt { token } => {
                let slot = self.slot_of_token(token);
                json!({"kind": "DropEncrypt", "slot": slot})
            }
            Command::Evict { doc } => json!({"kind": "Evict", "doc": doc}),
            Command::AcquireLock { call } => self.locked("lock", call, "AcquireLock"),
            Command::Begin { call, .. } => self.locked("begin", call, "Begin"),
            Command::Run { call, op, refill } => {
                assert!(op.is_some() && !refill, "a membership run, no refill");
                self.locked("run", call, "Run")
            }
            Command::Commit { call } => self.locked("commit", call, "Commit"),
            Command::Rollback { call } => self.locked("rollback", call, "Rollback"),
            Command::Reopen { call } => self.locked("reopen", call, "Reopen"),
            Command::ReleaseLock => json!({"kind": "ReleaseLock"}),
            Command::Reply { ticket, result } => {
                assert_eq!(ticket, 1);
                match (result, self.founding.take()) {
                    (Ok(()), Some(doc)) => json!({"kind": "Reply", "arg": "found", "doc": doc}),
                    (Ok(()), None) => json!({"kind": "Reply", "arg": "ok"}),
                    (Err(Refused), _) => json!({"kind": "Reply", "arg": "refused"}),
                }
            }
            Command::Encrypted { call, outcome } => {
                let slot = self.slot_of_call[&call];
                match outcome {
                    Outcome::Done(change) => {
                        assert_eq!(Some(change.token), self.token[slot]);
                        json!({"kind": "Encrypted", "slot": slot, "arg": "done", "epoch": change.epoch})
                    }
                    Outcome::Failed => json!({"kind": "Encrypted", "slot": slot, "arg": "failed"}),
                    other => panic!("an encryption never answers {other:?}"),
                }
            }
            Command::Decrypted { outcome, .. } => match outcome {
                Outcome::Done(_) => json!({"kind": "Decrypted", "arg": "done"}),
                Outcome::Failed => json!({"kind": "Decrypted", "arg": "failed"}),
                other => panic!("a decryption never answers {other:?}"),
            },
            Command::EpochKeyed { outcome, .. } => match outcome {
                Outcome::Done(_) => json!({"kind": "Decrypted", "arg": "done"}),
                Outcome::Failed => json!({"kind": "Decrypted", "arg": "failed"}),
                other => panic!("an epoch-key read never answers {other:?}"),
            },
            Command::Serve { call, request } => {
                assert_eq!(request, ServeRequest::TotalOps);
                self.serving = Some(call);
                json!({"kind": "Serve"})
            }
            Command::Served { outcome, .. } => match outcome {
                Outcome::Done(_) => json!({"kind": "Served", "arg": "done"}),
                Outcome::Failed => json!({"kind": "Served", "arg": "failed"}),
                other => panic!("a serve never answers {other:?}"),
            },
            // an epoch-key read is the model's decryption slot
            Command::Trap { during } => {
                let step = if during == Step::EpochKey {
                    Step::Decrypt
                } else {
                    during
                };
                json!({"kind": "Trap", "arg": format!("{step:?}")})
            }
            other @ (Command::Eligible { .. }
            | Command::Notify { .. }
            | Command::Told { .. }
            | Command::Cancel { .. }) => {
                panic!("the model has no peers: {other:?}")
            }
        }
    }

    fn locked(&mut self, kind: &'static str, call: CallId, name: &str) -> Value {
        assert!(self.locked_call.is_none(), "one locked call out at a time");
        self.locked_call = Some((kind, call));
        json!({ "kind": name })
    }

    fn slot_of_token(&self, token: u64) -> usize {
        self.token
            .iter()
            .position(|t| *t == Some(token))
            .expect("a token of an encryption slot")
    }
}

/// Every edge of `fixture`'s graph, against the machine.
fn check_graph(fixture: &str) {
    let graph = Graph::load(fixture);
    assert_eq!(
        graph.events.iter().any(|event| event["kind"] == "req_dec"),
        graph.shape.decrypt,
        "the graph has decryptions exactly when its configuration says so"
    );
    assert_eq!(
        graph.events.iter().any(|event| event["kind"] == "req_srv"),
        graph.shape.serve,
        "the graph has serves exactly when its configuration says so"
    );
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
fn every_edge_matches_the_model() {
    check_graph(ENCRYPTIONS);
}

#[test]
fn every_edge_matches_the_model_with_a_decryption() {
    check_graph(WITH_DECRYPT);
}

#[test]
fn every_edge_matches_the_model_with_contact_cards() {
    check_graph(LOCKED_KINDS);
}

#[test]
fn every_edge_matches_the_model_with_a_serve() {
    check_graph(WITH_SERVE);
}

#[test]
fn a_trapped_machine_ignores_every_input() {
    let shape = Shape {
        docs: 2,
        slots: 1,
        max_locked: 1,
        decrypt: false,
        serve: false,
        card: false,
        found: false,
    };
    let mut rig = Rig::new(shape);
    rig.apply(&json!({"kind": "req_enc", "slot": 0, "doc": 0}));
    let emitted = rig.apply(&json!({"kind": "hydrate", "doc": 0, "res": "fail"}));
    assert_eq!(emitted, [json!({"kind": "Trap", "arg": "Hydrate"})]);
    let m = &mut rig.m;
    assert!(m.is_trapped());
    m.prepare_encrypt(1, 0, vec![vec![]]);
    m.decrypt(2, 0, vec![]);
    m.serve(4, ServeRequest::TotalOps);
    m.locked(3, LockedOp::Membership(vec![]));
    m.evict(0);
    m.session_opened(7);
    m.session_closed(8);
    m.prekeys_remaining(0);
    m.settle_encrypt(0, true);
    m.hydrated(0, Ended::Done(()));
    m.encrypted(0, Ended::StoreFailed);
    m.decrypted(0, Ended::StoreFailed);
    m.served(0, Ended::StoreFailed);
    m.applied(0, Ended::StoreFailed);
    m.lock_acquired(0);
    m.began(0, Ended::StoreFailed);
    m.ran(0, Ended::StoreFailed);
    m.committed(0, Ended::StoreFailed);
    m.rolled_back(0, Ended::StoreFailed);
    m.reopened(0, Ended::StoreFailed);
    m.eligible(0, Ended::StoreFailed);
    let mut out = vec![];
    m.flush(Instant::now(), &mut out);
    assert!(out.is_empty(), "nothing follows a trap: {out:?}");
    assert_eq!(m.next_due(), None);
}
