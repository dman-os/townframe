//! Tests for [`PartitionMachine`]: numbered law tests, naive-oracle differential proptest, and
//! TLC full-graph conformance.

use super::*;

mod conformance;
mod differential;
mod laws;

pub(super) fn commit(machine: &mut PartitionMachine, command: Command) -> Transition {
    let Decision::Commit(transition) = machine.prepare(command) else {
        panic!("expected Commit");
    };
    let next_lsn = machine.last_lsn() + 1;
    machine.apply(next_lsn, transition.clone());
    transition
}

pub(super) fn submit(machine: &mut PartitionMachine, key: &str) {
    commit(
        machine,
        Command::Submit {
            key: key.into(),
            target: WflowTarget::unpinned("order"),
            args_json: "{}".into(),
            priority: 0,
            policy: None,
            retention_ms: 1000,
            now_ms: 10,
        },
    );
}

pub(super) fn grant(machine: &mut PartitionMachine, key: &str, now_ms: u64) -> Lease {
    let Transition::LeaseGranted { lease, .. } = commit(
        machine,
        Command::GrantLease {
            key: key.into(),
            now_ms,
        },
    ) else {
        panic!("expected LeaseGranted");
    };
    lease
}
