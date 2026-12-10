//! Tests for [`ActivationMachine`]: law tests and differential proptest.

use super::*;

mod conformance;
mod differential;
mod laws;

pub(super) fn lease(generation: u64) -> Lease {
    Lease {
        partition_incarnation: 1,
        authority_epoch: 1,
        job_incarnation: 1,
        generation,
    }
}

pub(super) fn target(name: &str) -> WflowTarget {
    WflowTarget::unpinned(name)
}
