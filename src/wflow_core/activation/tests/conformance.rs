//! Full-graph conformance of [`ActivationMachine`] against `activation/spec/activation.qnt`.
//!
//! TLC enumerates the whole reachable graph of `graphActivation` and `activation.py` exports it
//! as `activation.graph.json`. This test replays every edge `(node, event) -> (actions, node')`
//! against the real Rust [`ActivationMachine`] and checks key isolation across all edges.

use std::collections::VecDeque;

use serde_json::Value;

use super::*;

const GRAPH: &str = include_str!("../spec/activation.graph.json");

#[derive(Debug, Clone)]
struct GraphEvent {
    kind: String,
    lease: u64,
    step: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GraphAct {
    kind: String,
    lease: u64,
    step: u64,
    streak: u32,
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
        let json: Value = serde_json::from_str(GRAPH).expect("parse activation.graph.json");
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
                lease: v["lease"].as_u64().unwrap(),
                step: v["step"].as_u64().unwrap(),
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
                        lease: a["lease"].as_u64().unwrap(),
                        step: a["step"].as_u64().unwrap(),
                        streak: a["streak"].as_u64().unwrap() as u32,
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
                        let triple = e.as_array().unwrap();
                        (
                            triple[0].as_u64().unwrap() as usize,
                            triple[1].as_u64().unwrap() as usize,
                            triple[2].as_u64().unwrap() as usize,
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
            .map(|p| p.expect("every graph node reachable from 0"))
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

fn cfg() -> ActivationConfig {
    ActivationConfig {
        unavailable_initial_backoff_ms: 100,
        unavailable_max_backoff_ms: 800,
    }
}

fn to_event(key: &str, ev: &GraphEvent) -> ActivationEvent {
    match ev.kind.as_str() {
        "grant" => ActivationEvent::Granted {
            key: key.to_owned(),
            lease: lease(ev.lease),
            target: target("w1"),
        },
        "spawn_ok" => ActivationEvent::SpawnSucceeded {
            key: key.to_owned(),
            lease: lease(ev.lease),
        },
        "spawn_rejected" => ActivationEvent::SpawnFailed {
            key: key.to_owned(),
            lease: lease(ev.lease),
            error: SpawnError::Rejected {
                message: "rej".into(),
            },
        },
        "spawn_unavail" => ActivationEvent::SpawnFailed {
            key: key.to_owned(),
            lease: lease(ev.lease),
            error: SpawnError::Unavailable {
                message: "unavail".into(),
            },
        },
        "park" => ActivationEvent::ParkedOnWait {
            key: key.to_owned(),
            lease: lease(ev.lease),
            step: ev.step,
        },
        "wait_resolved" => ActivationEvent::WaitResolved {
            key: key.to_owned(),
            lease: lease(ev.lease),
            step: ev.step,
        },
        "drain" => ActivationEvent::Drain {
            key: key.to_owned(),
            lease: lease(ev.lease),
            reason: DrainReason::Revoked,
        },
        "stopped" => ActivationEvent::SessionStopped {
            key: key.to_owned(),
            lease: lease(ev.lease),
        },
        "abort_timeout" => ActivationEvent::AbortTimeout {
            key: key.to_owned(),
            lease: lease(ev.lease),
        },
        other => panic!("unknown event kind {other}"),
    }
}

fn project_state(m: &ActivationMachine, key: &str, next_gen: u64) -> String {
    let (phase, l, step, pending) = match m.slot(key) {
        None => ("gone", 0, 0, 0),
        Some(ActivationPhase::Spawning { lease, .. }) => ("spawning", lease.generation, 0, 0),
        Some(ActivationPhase::Running { lease, .. }) => ("running", lease.generation, 0, 0),
        Some(ActivationPhase::ParkedOnWait { lease, step, .. }) => {
            ("parked", lease.generation, *step, 0)
        }
        Some(ActivationPhase::Draining { lease, pending, .. }) => (
            "draining",
            lease.generation,
            0,
            pending.as_ref().map_or(0, |(pl, _)| pl.generation),
        ),
    };
    let streak = m.unavailable_streak(key);
    format!("{phase}:l{l}:s{step}:p{pending}:k{streak}:n{next_gen}")
}

fn project_actions(m: &ActivationMachine, key: &str, acts: &[ActivationAction]) -> Vec<GraphAct> {
    acts.iter()
        .map(|a| match a {
            ActivationAction::Spawn { lease, .. } => GraphAct {
                kind: "Spawn".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::PollSession { lease, .. } => GraphAct {
                kind: "PollSession".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::ResumeSession { lease, step, .. } => GraphAct {
                kind: "ResumeSession".into(),
                lease: lease.generation,
                step: *step,
                streak: 0,
            },
            ActivationAction::DropSession { lease, .. } => GraphAct {
                kind: "DropSession".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::Abort { lease, .. } => GraphAct {
                kind: "Abort".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::ForceDrop { lease, .. } => GraphAct {
                kind: "ForceDrop".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::ArmInactivity { lease, .. } => GraphAct {
                kind: "ArmInactivity".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::ClearInactivity { .. } => GraphAct {
                kind: "ClearInactivity".into(),
                lease: 0,
                step: 0,
                streak: 0,
            },
            ActivationAction::ArmAbortTimeout { lease, .. } => GraphAct {
                kind: "ArmAbortTimeout".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::ClearAbortTimeout { .. } => GraphAct {
                kind: "ClearAbortTimeout".into(),
                lease: 0,
                step: 0,
                streak: 0,
            },
            ActivationAction::ReportHandlerUnavailable { lease, .. } => GraphAct {
                kind: "ReportHandlerUnavailable".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
            ActivationAction::RevokeAndBackoff {
                lease, backoff_ms, ..
            } => {
                let streak = m.unavailable_streak(key);
                assert_eq!(*backoff_ms, m.config().backoff_ms(streak));
                GraphAct {
                    kind: "RevokeAndBackoff".into(),
                    lease: lease.generation,
                    step: 0,
                    streak,
                }
            }
            ActivationAction::RevokeLease { lease, .. } => GraphAct {
                kind: "RevokeLease".into(),
                lease: lease.generation,
                step: 0,
                streak: 0,
            },
        })
        .collect()
}

fn replay_to_node(g: &Graph, node_idx: usize, key: &str) -> (ActivationMachine, u64) {
    let mut m = ActivationMachine::new(cfg());
    let mut next_gen = 1u64;
    for &ev_idx in &g.paths[node_idx] {
        let ev = &g.events[ev_idx];
        if ev.kind == "grant" && ev.lease >= next_gen {
            next_gen = ev.lease + 1;
        }
        m.handle(to_event(key, ev));
    }
    (m, next_gen)
}

#[test]
fn every_edge_matches_the_model() {
    let g = Graph::load();
    let mut checked_edges = 0usize;

    for (src, outgoing) in g.edges.iter().enumerate() {
        let (base_m, base_next_gen) = replay_to_node(&g, src, "k1");
        assert_eq!(project_state(&base_m, "k1", base_next_gen), g.nodes[src]);

        for &(ev_idx, act_idx, dst) in outgoing {
            let mut m = base_m.clone();
            let mut next_gen = base_next_gen;
            let ev = &g.events[ev_idx];
            if ev.kind == "grant" && ev.lease >= next_gen {
                next_gen = ev.lease + 1;
            }
            let acts = m.handle(to_event("k1", ev));
            assert_eq!(
                project_actions(&m, "k1", &acts),
                g.actions[act_idx],
                "actions mismatch at node {} on {:?}",
                g.nodes[src],
                ev
            );
            assert_eq!(
                project_state(&m, "k1", next_gen),
                g.nodes[dst],
                "state mismatch at node {} on {:?}",
                g.nodes[src],
                ev
            );
            checked_edges += 1;
        }
    }
    assert!(
        checked_edges >= 800,
        "expected full graph edges, got {checked_edges}"
    );
}

#[test]
fn keys_are_isolated_across_every_edge() {
    let g = Graph::load();
    for (src, outgoing) in g.edges.iter().enumerate() {
        let (mut base_m, _) = replay_to_node(&g, src, "k1");
        // Put a second busy key alongside k1.
        base_m.handle(ActivationEvent::Granted {
            key: "k2".into(),
            lease: lease(9),
            target: target("other"),
        });
        base_m.handle(ActivationEvent::SpawnSucceeded {
            key: "k2".into(),
            lease: lease(9),
        });
        let k2_before = base_m.slot("k2").cloned();

        for &(ev_idx, _, _) in outgoing {
            let mut m = base_m.clone();
            m.handle(to_event("k1", &g.events[ev_idx]));
            assert_eq!(m.slot("k2").cloned(), k2_before);
        }
    }
}
