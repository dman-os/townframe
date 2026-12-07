//! Full-graph conformance of [`CompactorMachine`] against `compactor/spec/compactor.qnt`.
//!
//! Replays every edge `(node, event) -> (actions, node')` in `compactor.graph.json` (2,000 nodes,
//! 6,939 edges) against the real Rust [`CompactorMachine`].

use std::collections::VecDeque;

use serde_json::Value;

use super::*;

const GRAPH: &str = include_str!("../spec/compactor.graph.json");

#[derive(Debug, Clone)]
struct GraphEvent {
    kind: String,
    arg: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GraphAct {
    kind: String,
    lsn: u64,
}

struct Graph {
    nodes: Vec<String>,
    events: Vec<GraphEvent>,
    actions: Vec<Vec<GraphAct>>,
    edges: Vec<Vec<(usize, usize, usize)>>,
    paths: Vec<Vec<usize>>,
}

impl Graph {
    fn load() -> Self {
        let json: Value = serde_json::from_str(GRAPH).expect("parse compactor.graph.json");
        let nodes: Vec<String> = json["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let events: Vec<GraphEvent> = json["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| GraphEvent {
                kind: v["kind"].as_str().unwrap().to_owned(),
                arg: v["arg"].as_u64().unwrap(),
            })
            .collect();
        let actions: Vec<Vec<GraphAct>> = json["actions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arr| {
                arr.as_array()
                    .unwrap()
                    .iter()
                    .map(|a| GraphAct {
                        kind: a["kind"].as_str().unwrap().to_owned(),
                        lsn: a["lsn"].as_u64().unwrap(),
                    })
                    .collect()
            })
            .collect();
        let edges: Vec<Vec<(usize, usize, usize)>> = json["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arr| {
                arr.as_array()
                    .unwrap()
                    .iter()
                    .map(|e| {
                        let t = e.as_array().unwrap();
                        (
                            t[0].as_u64().unwrap() as usize,
                            t[1].as_u64().unwrap() as usize,
                            t[2].as_u64().unwrap() as usize,
                        )
                    })
                    .collect()
            })
            .collect();

        let mut paths: Vec<Option<Vec<usize>>> = vec![None; nodes.len()];
        paths[0] = Some(Vec::new());
        let mut queue = VecDeque::from([0usize]);
        while let Some(u) = queue.pop_front() {
            let base = paths[u].clone().unwrap();
            for &(ev, _, dst) in &edges[u] {
                if paths[dst].is_none() {
                    let mut p = base.clone();
                    p.push(ev);
                    paths[dst] = Some(p);
                    queue.push_back(dst);
                }
            }
        }
        let paths = paths
            .into_iter()
            .map(|p| p.expect("every graph node reachable"))
            .collect();

        Self {
            nodes,
            events,
            actions,
            edges,
            paths,
        }
    }
}

fn cfg() -> CompactorConfig {
    CompactorConfig {
        snapshot_every_transitions: 2,
        snapshot_max_dirty_age_ms: 10,
        trim_page_size: 1,
        retry_initial_backoff_ms: 5,
        retry_max_backoff_ms: 20,
    }
}

#[derive(Clone)]
struct Harness {
    m: CompactorMachine,
    clock: u64,
    fails_left: u64,
}

impl Harness {
    fn new() -> Self {
        Self {
            m: CompactorMachine::new(cfg(), 0, 0, 0),
            clock: 1,
            fails_left: 1,
        }
    }

    fn apply(&mut self, ev: &GraphEvent) -> Vec<CompactorAction> {
        match ev.kind.as_str() {
            "append" => {
                self.m.on_durable_append(ev.arg, self.clock);
                Vec::new()
            }
            "request_flush" => {
                self.m.request_final_snapshot();
                Vec::new()
            }
            "tick" => {
                assert_eq!(self.m.next_mono_deadline_ms(), Some(ev.arg));
                self.clock = ev.arg;
                Vec::new()
            }
            "poll" => self.m.poll(self.clock),
            "upload_ok" => self
                .m
                .on_snapshot_uploaded(ev.arg, format!("snap-{}", ev.arg)),
            "upload_fail" => {
                self.m.on_snapshot_upload_failed(ev.arg, self.clock);
                self.fails_left -= 1;
                Vec::new()
            }
            "commit_ok" => self.m.on_pointer_committed(ev.arg, self.clock),
            "commit_fail" => {
                self.m.on_pointer_commit_failed(ev.arg, self.clock);
                self.fails_left -= 1;
                Vec::new()
            }
            "trim_ok" => {
                self.m.on_trim_completed(ev.arg);
                Vec::new()
            }
            "trim_fail" => {
                self.m.on_trim_failed(self.clock);
                self.fails_left -= 1;
                Vec::new()
            }
            other => panic!("unknown event {other}"),
        }
    }

    fn project(&self) -> String {
        let (phase, cut) = match self.m.snap_phase() {
            SnapPhase::Idle => ("idle", 0),
            SnapPhase::Uploading { cut_lsn } => ("uploading", *cut_lsn),
            SnapPhase::CommittingPointer { cut_lsn, .. } => ("committing", *cut_lsn),
        };
        let opt = |v: Option<u64>| v.map_or(-1i64, |x| x as i64);
        format!(
            "c{}:f{}:a{}:t{}:p{}:u{}:i{}:d{}:sb{}:tb{}:fl{}:fls{}",
            self.clock,
            self.m.frontier_lsn(),
            self.m.archived_lsn(),
            self.m.trimmed_lsn(),
            phase,
            cut,
            self.m.trim_in_flight().unwrap_or(0),
            opt(self.m.first_dirty_at_ms),
            opt(self.m.snap_backoff_until_ms),
            opt(self.m.trim_backoff_until_ms),
            u8::from(self.m.flush_requested()),
            self.fails_left,
        )
    }
}

fn project_actions(acts: &[CompactorAction]) -> Vec<GraphAct> {
    acts.iter()
        .map(|a| match a {
            CompactorAction::UploadSnapshot { cut_lsn } => GraphAct {
                kind: "UploadSnapshot".into(),
                lsn: *cut_lsn,
            },
            CompactorAction::CommitPointer { cut_lsn, .. } => GraphAct {
                kind: "CommitPointer".into(),
                lsn: *cut_lsn,
            },
            CompactorAction::GcSnapshotsOlderThan { cut_lsn } => GraphAct {
                kind: "GcSnapshotsOlderThan".into(),
                lsn: *cut_lsn,
            },
            CompactorAction::TrimLog { through_lsn, .. } => GraphAct {
                kind: "TrimLog".into(),
                lsn: *through_lsn,
            },
        })
        .collect()
}

#[test]
fn every_edge_matches_the_model() {
    let g = Graph::load();
    let mut checked_edges = 0usize;

    for (src, outgoing) in g.edges.iter().enumerate() {
        let mut base = Harness::new();
        for &ev_idx in &g.paths[src] {
            base.apply(&g.events[ev_idx]);
        }
        assert_eq!(base.project(), g.nodes[src]);

        for &(ev_idx, act_idx, dst) in outgoing {
            let mut h = base.clone();
            let ev = &g.events[ev_idx];
            let acts = h.apply(ev);
            assert_eq!(
                project_actions(&acts),
                g.actions[act_idx],
                "actions mismatch at {} on {:?}",
                g.nodes[src],
                ev
            );
            assert_eq!(
                h.project(),
                g.nodes[dst],
                "state mismatch at {} on {:?}",
                g.nodes[src],
                ev
            );
            checked_edges += 1;
        }
    }
    assert!(
        checked_edges >= 6000,
        "expected full graph edges, got {checked_edges}"
    );
}
