//! Tests for [`SchedulerMachine`]: law tests and naive-oracle differential proptest.

use super::*;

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
