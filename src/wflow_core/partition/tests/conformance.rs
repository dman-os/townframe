//! Full-graph conformance of [`PartitionMachine`] against `partition/spec/partition.qnt`.
//!
//! Replays every edge `(node, event) -> (decision, node')` in `partition.graph.json` (1,230
//! nodes, 30,224 edges) against the real Rust [`PartitionMachine`] and verifies exact decision
//! and state projection parity.

use std::collections::VecDeque;

use serde_json::Value;

use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use super::*;

const GRAPH: &str = include_str!("../spec/partition.graph.json");

#[derive(Debug, Clone)]
struct GraphEvent {
    kind: String,
    a: u64,
    b: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GraphOutcome {
    decision: String,
    detail: String,
}

struct Graph {
    nodes: Vec<String>,
    events: Vec<GraphEvent>,
    outcomes: Vec<GraphOutcome>,
    edges: Vec<Vec<(usize, usize, usize)>>,
    paths: Vec<Vec<usize>>,
}

impl Graph {
    fn load() -> Self {
        let json: Value = serde_json::from_str(GRAPH).expect("parse partition.graph.json");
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
                a: v["a"].as_u64().unwrap(),
                b: v["b"].as_u64().unwrap(),
            })
            .collect();
        let outcomes: Vec<GraphOutcome> = json["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| GraphOutcome {
                decision: v["decision"].as_str().unwrap().to_owned(),
                detail: v["detail"].as_str().unwrap().to_owned(),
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
            outcomes,
            edges,
            paths,
        }
    }
}

fn model_policy() -> InvocationRetryPolicy {
    InvocationRetryPolicy {
        initial_delay_ms: 10,
        factor: BackoffFactor::ONE,
        max_delay_ms: 10,
        max_attempts: Some(2),
        on_max_attempts: OnMaxAttempts::Pause,
    }
}

#[derive(Clone)]
struct Harness {
    m: PartitionMachine,
    clock: u64,
}

impl Harness {
    fn new() -> Self {
        Self {
            m: PartitionMachine::new(1, 1, model_policy()),
            clock: 10,
        }
    }

    fn mk_lease(&self, epoch: u64, generation: u64) -> Lease {
        let inc = self.m.job("k1").map_or(1, |j| j.incarnation);
        Lease {
            partition_incarnation: 1,
            authority_epoch: epoch,
            job_incarnation: inc,
            generation,
        }
    }

    fn apply(&mut self, ev: &GraphEvent) -> GraphOutcome {
        if ev.kind == "bump_epoch" {
            let snap = self.m.to_snapshot();
            let next_epoch = self.m.authority_epoch() + 1;
            self.m = PartitionMachine::from_snapshot(snap, next_epoch, model_policy());
            return GraphOutcome {
                decision: "Commit".into(),
                detail: "EpochBumped".into(),
            };
        }
        if ev.kind == "advance_time" {
            self.clock += 10;
            return GraphOutcome {
                decision: "Commit".into(),
                detail: "TimeAdvanced".into(),
            };
        }

        let current_steps = self.m.job("k1").map_or(0, |j| j.steps.len() as u64);
        let cmd = match ev.kind.as_str() {
            "submit" => Command::Submit {
                key: "k1".into(),
                target: WflowTarget::pinned("order", "v1"),
                args_json: "{}".into(),
                priority: 0,
                policy: None,
                retention_ms: 10,
                now_ms: self.clock,
            },
            "grant_lease" => Command::GrantLease {
                key: "k1".into(),
                now_ms: self.clock,
            },
            "record_step" => Command::RecordStep {
                key: "k1".into(),
                lease: self.mk_lease(ev.a, ev.b),
                step: current_steps,
                meta: StepMeta {
                    kind: StepKind::Run,
                    name: Some("s".into()),
                },
                outcome: StepOutcome::Value("1".into()),
                now_ms: self.clock,
            },
            "register_wait" => {
                let (meta, wait) = match ev.a {
                    0 => (
                        StepMeta {
                            kind: StepKind::Sleep,
                            name: None,
                        },
                        Wait::Timer { duration_ms: 10 },
                    ),
                    1 => (
                        StepMeta {
                            kind: StepKind::Signal,
                            name: Some("sig".into()),
                        },
                        Wait::Signal { timeout_ms: None },
                    ),
                    _ => (
                        StepMeta {
                            kind: StepKind::Promise,
                            name: Some("prom".into()),
                        },
                        Wait::Promise { timeout_ms: None },
                    ),
                };
                Command::RegisterWait {
                    key: "k1".into(),
                    lease: self.mk_lease(self.m.authority_epoch(), ev.b),
                    step: current_steps,
                    meta,
                    wait,
                    now_ms: self.clock,
                }
            }
            "fire_deadline" => Command::FireDeadline {
                key: "k1".into(),
                step: current_steps,
                now_ms: self.clock,
            },
            "send_signal" => Command::SendSignal {
                key: "k1".into(),
                signal: "sig".into(),
                message_id: "m1".into(),
                payload_json: "\"hi\"".into(),
                now_ms: self.clock,
            },
            "resolve_promise" => Command::ResolvePromise {
                key: "k1".into(),
                name: "prom".into(),
                outcome: PromiseOutcome::Resolved("42".into()),
                now_ms: self.clock,
            },
            "attempt_failed" => Command::AttemptFailed {
                key: "k1".into(),
                lease: self.mk_lease(ev.a, ev.b),
                error: "boom".into(),
                retry_after_ms: None,
                now_ms: self.clock,
            },
            "fire_retry" => Command::FireRetry {
                key: "k1".into(),
                now_ms: self.clock,
            },
            "attempt_finished" => Command::AttemptFinished {
                key: "k1".into(),
                lease: self.mk_lease(ev.a, ev.b),
                steps: current_steps,
                result: Ok("true".into()),
                now_ms: self.clock,
            },
            "handler_unavailable" => Command::HandlerUnavailable {
                key: "k1".into(),
                lease: self.mk_lease(ev.a, ev.b),
                message: "missing".into(),
                now_ms: self.clock,
            },
            "revoke_lease" => Command::RevokeLease {
                key: "k1".into(),
                lease: self.mk_lease(ev.a, ev.b),
                now_ms: self.clock,
            },
            "recover_stale" => Command::RecoverStaleLease {
                key: "k1".into(),
                now_ms: self.clock,
            },
            "cancel" => Command::Cancel {
                key: "k1".into(),
                reason: "stop".into(),
                now_ms: self.clock,
            },
            "resume" => Command::Resume {
                key: "k1".into(),
                repin: None,
                now_ms: self.clock,
            },
            "prune" => Command::Prune {
                key: "k1".into(),
                now_ms: self.clock,
            },
            other => panic!("unknown event {other}"),
        };

        match self.m.prepare(cmd) {
            Decision::Commit(tr) => {
                let name = transition_name(&tr).to_owned();
                let next_lsn = self.m.last_lsn() + 1;
                self.m.apply(next_lsn, tr);
                GraphOutcome {
                    decision: "Commit".into(),
                    detail: name,
                }
            }
            Decision::Noop(reason) => GraphOutcome {
                decision: "Noop".into(),
                detail: format!("{reason:?}"),
            },
            Decision::Reject(reason) => GraphOutcome {
                decision: "Reject".into(),
                detail: format!("{reason:?}"),
            },
        }
    }

    fn project(&self) -> String {
        let epoch = self.m.authority_epoch();
        let incarnation = self.m.next_incarnation - 1;
        if let Some(job) = self.m.job("k1") {
            let (phase, wait_kind, due) = match &job.phase {
                JobPhase::Runnable => ("runnable", "none", false),
                JobPhase::Running { .. } => ("running", "none", false),
                JobPhase::Waiting { wait, .. } => {
                    let wk = match wait.wait {
                        Wait::Timer { .. } => "timer",
                        Wait::Signal { .. } => "signal",
                        Wait::Promise { .. } => "promise",
                    };
                    let due = wait.deadline_ms.is_some_and(|d| self.clock >= d);
                    ("waiting", wk, due)
                }
                JobPhase::RetryBackoff { fire_at_ms, .. } => {
                    ("retry", "none", self.clock >= *fire_at_ms)
                }
                JobPhase::Paused { .. } => ("paused", "none", false),
                JobPhase::Cancelling { .. } => ("cancelling", "none", false),
            };
            let (le, lg) = job
                .current_lease()
                .map_or((0, 0), |l| (l.authority_epoch, l.generation));
            let sq = job.signals.get("sig").is_some_and(|q| !q.is_empty());
            let ss = job.has_seen_signal("sig", "m1");
            let pr = job.promises.contains_key("prom");
            format!(
                "e{epoch}:{phase}:i{incarnation}:le{le}:lg{lg}:g{}:st{}:r{}:w{wait_kind}:sq{}:ss{}:pr{}:d{}",
                job.last_generation,
                job.steps.len(),
                job.retry_count,
                u8::from(sq),
                u8::from(ss),
                u8::from(pr),
                u8::from(due),
            )
        } else if let Some(receipt) = self.m.receipt("k1") {
            let due = self.clock >= receipt.retained_until_ms;
            format!(
                "e{epoch}:receipt:i{incarnation}:le0:lg0:g0:st0:r0:wnone:sq0:ss0:pr0:d{}",
                u8::from(due)
            )
        } else {
            format!("e{epoch}:absent:i{incarnation}:le0:lg0:g0:st0:r0:wnone:sq0:ss0:pr0:d0")
        }
    }
}

fn transition_name(tr: &Transition) -> &'static str {
    match tr {
        Transition::Admitted { .. } => "Admitted",
        Transition::LeaseGranted { .. } => "LeaseGranted",
        Transition::StepRecorded { .. } => "StepRecorded",
        Transition::WaitRegistered { .. } => "WaitRegistered",
        Transition::WaitResolved { .. } => "WaitResolved",
        Transition::SignalQueued { .. } => "SignalQueued",
        Transition::PromiseRecorded { .. } => "PromiseRecorded",
        Transition::RetryScheduled { .. } => "RetryScheduled",
        Transition::RetryFired { .. } => "RetryFired",
        Transition::Paused { .. } => "Paused",
        Transition::Resumed { .. } => "Resumed",
        Transition::LeaseRevoked { .. } => "LeaseRevoked",
        Transition::CancelRequested { .. } => "CancelRequested",
        Transition::Settled { .. } => "Settled",
        Transition::Pruned { .. } => "Pruned",
    }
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

        for &(ev_idx, out_idx, dst) in outgoing {
            let mut h = base.clone();
            let ev = &g.events[ev_idx];
            let out = h.apply(ev);
            assert_eq!(
                out, g.outcomes[out_idx],
                "decision mismatch at {} on {:?}",
                g.nodes[src], ev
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
        checked_edges >= 30_000,
        "expected full graph edges, got {checked_edges}"
    );
}
