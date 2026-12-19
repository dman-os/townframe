//! Full-graph conformance of [`Walk`] with the Quint model `spec/walk.qnt`.
//!
//! TLC enumerates the whole reachable graph of the model's `graphWalk` configuration (two keys,
//! four items, a window of three pages, one job at a time, two-job batches, one failure, one crash)
//! and `spec/walk.py` exports it as `spec/walk.graph.json` (how to regenerate it: `spec/README.md`).
//! A node is the machine and its driver's and world's state, an edge is one input of the machine
//! (or one step of the environment that is no input) with its flush, and carries the commands the
//! machine emits. [`Rig`] is the driver and the world: it keeps the calls the machine has out, the
//! source and the stored position, turns an abstract event into the real method calls, and
//! projects the machine to the model's node. The test, `every_edge_matches_the_model`: from each
//! node, the events the rig can apply are exactly the model's, and each one emits exactly the
//! commands and lands exactly in the node the edge says. Every node is reached by replaying a
//! shortest path of the model's own edges against the machine, so a state the machine does not
//! reach in the way the model says fails there.

use std::collections::VecDeque;

use serde_json::Value;
use serde_json::json;

use super::*;

const GRAPH: &str = include_str!("../spec/walk.graph.json");

/// The sizes the graph was exported with (`config` of the fixture).
const ITEMS: Pos = 4;
const WINDOW: usize = 3;
const FAILS: u32 = 1;
const CRASHES: u32 = 1;

/// Item 2 touches key 1, every other item key 0 (`keyOf` of the model).
fn key_of(item: Pos) -> u8 {
    u8::from(item == 2)
}

fn shape() -> Config {
    config(1, WINDOW, 1, (2, 100))
}

struct Graph {
    nodes: Vec<String>,
    events: Vec<Value>,
    cmdsets: Vec<Vec<Value>>,
    /// `edges[node]` is `(event index, command set index, next node)`.
    edges: Vec<Vec<(usize, usize, usize)>>,
    /// The event indices from node 0 to each node, along a shortest path.
    paths: Vec<Vec<usize>>,
}

impl Graph {
    fn load() -> Self {
        let json: Value = serde_json::from_str(GRAPH).expect("the fixture is JSON");
        let config = &json["config"];
        assert_eq!(config["items"], ITEMS);
        assert_eq!(config["window"], WINDOW);
        assert_eq!(config["fails"], FAILS);
        assert_eq!(config["crashes"], CRASHES);
        assert_eq!(
            (config["max_jobs"].as_u64(), config["batch"].as_u64()),
            (Some(1), Some(2))
        );
        let nodes = json["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| node.as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let edges: Vec<Vec<(usize, usize, usize)>> = json["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let flat: Vec<usize> = row
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_u64().unwrap() as usize)
                    .collect();
                flat.chunks(3).map(|e| (e[0], e[1], e[2])).collect()
            })
            .collect();
        // breadth first: the first path found to a node is a shortest one
        let mut paths: Vec<Option<Vec<usize>>> = vec![None; nodes.len()];
        paths[0] = Some(Vec::new());
        let mut queue = VecDeque::from([0]);
        while let Some(node) = queue.pop_front() {
            for &(event, _, next) in &edges[node] {
                if paths[next].is_none() {
                    let mut path = paths[node].clone().unwrap();
                    path.push(event);
                    paths[next] = Some(path);
                    queue.push_back(next);
                }
            }
        }
        Self {
            nodes,
            events: json["events"].as_array().unwrap().clone(),
            cmdsets: json["cmdsets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|set| set.as_array().unwrap().clone())
                .collect(),
            edges,
            paths: paths
                .into_iter()
                .map(|path| path.expect("every node is reachable"))
                .collect(),
        }
    }
}

/// The driver and the world around one [`Walk`].
struct Rig {
    walk: Walk<u8>,
    base: Instant,
    elapsed: Duration,
    /// Items in the source.
    n: Pos,
    stored: Pos,
    /// The read the machine has out, and whether it is waiting out a backoff.
    read: Option<(CallId, Pos)>,
    read_delayed: bool,
    /// The jobs the driver holds, by key.
    runs: BTreeMap<u8, (CallId, Pos, Pos)>,
    /// The keys whose job waits out a backoff.
    delayed: BTreeSet<u8>,
    batch: Option<WriteBatch<u8>>,
    fails_left: u32,
    crashes_left: u32,
}

impl Rig {
    fn new() -> Self {
        Self {
            walk: Walk::new(Start::At(0), shape()),
            base: Instant::now(),
            elapsed: Duration::ZERO,
            n: 0,
            stored: 0,
            read: None,
            read_delayed: false,
            runs: BTreeMap::new(),
            delayed: BTreeSet::new(),
            batch: None,
            fails_left: FAILS,
            crashes_left: CRASHES,
        }
    }

    fn now(&self) -> Instant {
        self.base + self.elapsed
    }

    /// The flush after every input: what the machine now asks of the driver, as the model's
    /// commands.
    fn flush(&mut self) -> Vec<Value> {
        self.walk.head(self.n);
        let mut commands = Vec::new();
        self.walk.flush(self.now(), &mut commands);
        let mut out = Vec::new();
        for command in commands {
            match command {
                Command::Read { call, after, .. } => {
                    assert!(self.read.is_none(), "a second read");
                    self.read = Some((call, after));
                    out.push(json!({"kind": "Read", "a": after}));
                }
                Command::Run {
                    call,
                    key,
                    from,
                    through,
                } => {
                    assert!(self.runs.insert(key, (call, from, through)).is_none());
                    out.push(json!({"kind": "Run", "a": key, "b": from, "c": through}));
                }
            }
        }
        out
    }

    /// Whether the rig can apply `event` here: what the world and the driver allow, which the
    /// model says too.
    fn enabled(&self, event: &Value) -> bool {
        let a = event["a"].as_u64();
        match event["kind"].as_str().unwrap() {
            "append" => self.n < ITEMS,
            "page" => {
                self.read.is_some()
                    && !self.read_delayed
                    && a.is_some_and(|t| t > self.walk.issued() && t <= self.n)
            }
            "read_failed" => self.read.is_some() && !self.read_delayed && self.fails_left > 0,
            "due" => self.read_delayed || !self.delayed.is_empty(),
            "job_done" => a.is_some_and(|k| self.runs.contains_key(&(k as u8))),
            "job_failed" => {
                self.fails_left > 0 && a.is_some_and(|k| self.runs.contains_key(&(k as u8)))
            }
            "next_batch" => self.batch.is_none() && !self.walk.held.is_empty(),
            "settled" | "batch_failed" => self.batch.is_some(),
            "persist" => self.walk.durable() > self.stored,
            "crash" => self.crashes_left > 0,
            other => panic!("an event the rig does not know: {other}"),
        }
    }

    /// Apply `event`, and the flush after it. The commands the machine answered with.
    fn apply(&mut self, event: &Value) -> Vec<Value> {
        let a = event["a"].as_u64().unwrap_or(0);
        match event["kind"].as_str().unwrap() {
            "append" => self.n += 1,
            "page" => {
                let (call, after) = self.read.take().expect("a read is out");
                let jobs = (after + 1..=a).map(key_of).collect();
                self.walk.page(call, Page { through: a, jobs });
            }
            "read_failed" => {
                let (call, _) = self.read.expect("a read is out");
                self.walk.read_failed(call, self.now());
                self.read_delayed = true;
                self.fails_left -= 1;
            }
            "due" => {
                // far past any backoff: whatever waited is due
                self.elapsed += Duration::from_secs(3600);
                if self.read_delayed {
                    self.read_delayed = false;
                    self.read = None;
                }
                self.delayed.clear();
            }
            "job_done" => {
                let (call, ..) = self.runs.remove(&(a as u8)).expect("a job is out");
                self.walk.job_done(
                    call,
                    Done {
                        rows: 1,
                        more: false,
                    },
                );
            }
            "job_failed" => {
                let (call, ..) = self.runs.remove(&(a as u8)).expect("a job is out");
                self.walk.job_failed(call, self.now());
                self.delayed.insert(a as u8);
                self.fails_left -= 1;
            }
            "next_batch" => {
                let batch = self.walk.next_batch().expect("a job is held");
                let keys: Vec<u8> = batch.jobs.iter().map(|job| job.key).collect();
                let reaches = batch.reaches.unwrap_or(0);
                self.batch = Some(batch);
                return vec![json!({"kind": "Batch", "b": reaches, "set": sorted(keys)})];
            }
            "settled" => {
                let batch = self.batch.take().expect("a batch is out");
                if let Some(reaches) = batch.reaches {
                    self.stored = self.stored.max(reaches);
                }
                self.walk.settled(batch);
            }
            "batch_failed" => {
                let batch = self.batch.take().expect("a batch is out");
                self.walk.batch_failed(batch);
            }
            "persist" => self.stored = self.walk.durable(),
            "crash" => {
                self.walk = Walk::new(Start::At(self.stored), shape());
                self.read = None;
                self.read_delayed = false;
                self.runs.clear();
                self.delayed.clear();
                self.batch = None;
                self.crashes_left -= 1;
            }
            other => panic!("an event the rig does not know: {other}"),
        }
        self.flush()
    }

    /// The machine and the world as the model's node text (`node` of `spec/walk.py`).
    fn node(&self) -> String {
        let ids = |xs: &BTreeSet<Pos>| {
            if xs.is_empty() {
                "-".to_owned()
            } else {
                xs.iter().map(Pos::to_string).collect()
            }
        };
        let hint = |hint: &Hint| format!("{}.{}.{}", hint.from, hint.through, ids(&hint.marks));
        let read = match (self.read, self.read_delayed) {
            (None, _) => "none",
            (Some(_), false) => "out",
            (Some(_), true) => "delayed",
        };
        // the slots the position has not passed, and the keys that owe each: the machine's own
        // watermark book, not a recomputation
        let slots = self
            .walk
            .awaiting
            .iter()
            .map(|slot| {
                let owing: BTreeSet<Pos> = [0u8, 1]
                    .into_iter()
                    .filter(|key| self.walk.marks.owes(&Mark::Job(*key), slot))
                    .map(Pos::from)
                    .collect();
                format!("{slot}={}", ids(&owing))
            })
            .collect::<Vec<_>>();
        let slots = if slots.is_empty() {
            "-".to_owned()
        } else {
            slots.join(",")
        };
        let keys = [0u8, 1]
            .into_iter()
            .map(|key| {
                let mut text = format!("{key}");
                let state = self.walk.keys.get(&key);
                match state.and_then(|state| state.stage.as_ref()) {
                    None => text.push('i'),
                    Some(Stage::Running { hint: h }) => {
                        let stage = if self.runs.contains_key(&key) {
                            debug_assert!(self.walk.out.contains(&self.runs[&key].0));
                            'o'
                        } else if self.delayed.contains(&key) {
                            'd'
                        } else {
                            'q'
                        };
                        text.push(stage);
                        text += &format!("[{}]", hint(h));
                    }
                    Some(Stage::Held { hint: h, .. }) => text += &format!("h[{}]", hint(h)),
                    Some(Stage::Writing { hint: h, .. }) => text += &format!("w[{}]", hint(h)),
                }
                if let Some(pending) = state.and_then(|state| state.pending.as_ref()) {
                    text += &format!("|{}", hint(pending));
                }
                text
            })
            .collect::<Vec<_>>()
            .join(" ");
        let seq = |keys: Vec<u8>| {
            if keys.is_empty() {
                "-".to_owned()
            } else {
                keys.iter().map(u8::to_string).collect::<Vec<_>>().join(".")
            }
        };
        let breach = self
            .batch
            .as_ref()
            .and_then(|batch| batch.reaches)
            .unwrap_or(0);
        format!(
            "i{} d{} s{} n{} b{breach} r{read} f{} c{} O{slots} K{keys} S{} W{}",
            self.walk.issued(),
            self.walk.durable(),
            self.stored,
            self.n,
            self.fails_left,
            self.crashes_left,
            seq(self.walk.startable.iter().copied().collect()),
            seq(self
                .batch
                .iter()
                .flat_map(|batch| batch.jobs.iter().map(|job| job.key))
                .collect()),
        )
    }
}

fn sorted(mut keys: Vec<u8>) -> Vec<u8> {
    keys.sort_unstable();
    keys
}

/// The commands as a canonical, sorted list, the way `walk.py` writes them.
fn canon(mut commands: Vec<Value>) -> Vec<Value> {
    commands.sort_by_key(|command| command.to_string());
    commands
}

/// The rig after replaying `path` from the start.
fn replay(graph: &Graph, path: &[usize]) -> Rig {
    let mut rig = Rig::new();
    for &event in path {
        let event = &graph.events[event];
        assert!(
            rig.enabled(event),
            "replaying {event}: the rig cannot apply it"
        );
        rig.apply(event);
    }
    rig
}

#[test]
fn every_edge_matches_the_model() {
    let graph = Graph::load();
    assert_eq!(Rig::new().node(), graph.nodes[0], "the initial node");
    let mut edges = 0;
    for node in 0..graph.nodes.len() {
        // the events the rig can apply here are exactly the model's
        let rig = replay(&graph, &graph.paths[node]);
        assert_eq!(
            rig.node(),
            graph.nodes[node],
            "reaching {node} by {:?}",
            graph.paths[node]
        );
        let model: BTreeSet<usize> = graph.edges[node].iter().map(|edge| edge.0).collect();
        let ours: BTreeSet<usize> = (0..graph.events.len())
            .filter(|event| rig.enabled(&graph.events[*event]))
            .collect();
        assert_eq!(
            ours, model,
            "events at node {}: {}",
            node, graph.nodes[node]
        );
        for &(event, cmdset, next) in &graph.edges[node] {
            let mut rig = replay(&graph, &graph.paths[node]);
            let commands = rig.apply(&graph.events[event]);
            assert_eq!(
                canon(commands),
                graph.cmdsets[cmdset],
                "commands of {} at {}",
                graph.events[event],
                graph.nodes[node]
            );
            assert_eq!(
                rig.node(),
                graph.nodes[next],
                "{} at {}",
                graph.events[event],
                graph.nodes[node]
            );
            edges += 1;
        }
    }
    assert!(edges > 5000, "the graph is whole: {edges} edges");
}
