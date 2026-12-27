use serde::Deserialize;
use serde::Serialize;

pub mod effects;
pub mod job_events;
pub mod log;
pub mod reduce;
pub mod state;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetryPolicy {
    Immediate,
}
