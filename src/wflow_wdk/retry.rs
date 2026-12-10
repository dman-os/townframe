use std::time::Duration;

/// How one `run` step is retried when its closure fails with an error that is not terminal.
///
/// A step without a policy is retried by the partition's policy for the job. A policy does two
/// things that one cannot: it sets the delay for this step's failures, and when it gives up it
/// turns the failure into the step's durable [`TerminalError`](crate::TerminalError), which the
/// wflow receives from `run` and may compensate for, instead of failing the job.
///
/// The counts are the partition's: failures since the job last recorded a step
/// (including the current failure). A failing run is the step right after the last recorded one, so they
/// count that run's failures.
///
/// There is no `Default`: a policy that bounds nothing must say so with two `None`s. The
/// partition's own bound on the job's attempts applies either way.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RunRetryPolicy {
    /// The delay after the first failure.
    pub initial_delay: Duration,
    /// What the delay is multiplied by after each further failure; `1.0` keeps it fixed.
    pub factor: f32,
    /// The delay never exceeds this.
    pub max_delay: Duration,
    /// How many times the run is tried in all, the first included.
    pub max_attempts: Option<u32>,
    /// How long the run may keep failing, counted from when its first failing try began.
    pub max_duration: Option<Duration>,
}
