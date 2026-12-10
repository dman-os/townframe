use crate::interlude::*;

pub mod effects;
pub mod job;
pub mod job_events;
pub mod log;
pub mod machine;
pub mod reduce;
pub mod snapshot;
pub mod state;
pub mod types;

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;

pub use job::Job;
pub use job::SignalEntry;
pub use machine::PartitionMachine;
pub use snapshot::PartitionStateSnapshot;
pub use types::ActiveWait;
pub use types::BackoffFactor;
pub use types::Command;
pub use types::Decision;
pub use types::InvocationRetryPolicy;
pub use types::JobOutcome;
pub use types::JobPhase;
pub use types::Lease;
pub use types::Lsn;
pub use types::NoopReason;
pub use types::OnMaxAttempts;
pub use types::PauseReason;
pub use types::PromiseOutcome;
pub use types::Receipt;
pub use types::RejectReason;
pub use types::Transition;
pub use types::WaitResolution;
pub use types::WflowTarget;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetryPolicy {
    Immediate,
}
