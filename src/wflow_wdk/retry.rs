//! A run's own retry policy, and the one function that decides with it.

use std::time::Duration;

use crate::protocol::EntryRetryInfo;

/// How one `run` step is retried when its closure fails with an error that is not terminal.
///
/// A step without a policy is retried by the partition's policy for the job. A policy does two
/// things that one cannot: it sets the delay for this step's failures, and when it gives up it
/// turns the failure into the step's durable [`TerminalError`](crate::TerminalError), which the
/// wflow receives from `run` and may compensate for, instead of failing the job.
///
/// The counts are the partition's: failures since the job last recorded a step
/// ([`EntryRetryInfo`]). A failing run is the step right after the last recorded one, so they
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

/// What a policy says after a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextRetry {
    /// Try again after this long.
    After(Duration),
    /// Stop: the failure is the step's outcome.
    GiveUp,
}

impl RunRetryPolicy {
    /// The decision after a failure. `failing` counts that failure: `retry_count` is how many
    /// tries have failed, this one included, and `retry_loop_ms` how long they have taken.
    pub fn next_retry(&self, failing: EntryRetryInfo) -> NextRetry {
        let out_of_attempts = self
            .max_attempts
            .is_some_and(|max| max <= failing.retry_count);
        let out_of_time = self
            .max_duration
            .is_some_and(|max| max.as_millis() <= u128::from(failing.retry_loop_ms));
        if out_of_attempts || out_of_time {
            return NextRetry::GiveUp;
        }
        // The first failure waits `initial_delay`, the nth `initial_delay * factor^(n-1)`. The
        // product is computed in floating point and may overflow, be negative or not a number
        // for a nonsensical factor: all of those read as the cap.
        let exponent = i32::try_from(failing.retry_count.saturating_sub(1)).unwrap_or(i32::MAX);
        let scaled = self.initial_delay.as_secs_f64() * f64::from(self.factor).powi(exponent);
        let delay = Duration::try_from_secs_f64(scaled)
            .map_or(self.max_delay, |delay| delay.min(self.max_delay));
        NextRetry::After(delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> RunRetryPolicy {
        RunRetryPolicy {
            initial_delay: Duration::from_millis(100),
            factor: 2.0,
            max_delay: Duration::from_secs(1),
            max_attempts: Some(4),
            max_duration: Some(Duration::from_secs(60)),
        }
    }

    fn failing(retry_count: u32, retry_loop_ms: u64) -> EntryRetryInfo {
        EntryRetryInfo {
            retry_count,
            retry_loop_ms,
        }
    }

    #[test]
    fn the_delay_grows_by_the_factor_up_to_the_cap() {
        let delays = (1..=3)
            .map(|failures| policy().next_retry(failing(failures, 0)))
            .collect::<Vec<_>>();
        assert_eq!(
            delays,
            [100, 200, 400].map(|ms| NextRetry::After(Duration::from_millis(ms)))
        );
        let unbounded = RunRetryPolicy {
            max_attempts: None,
            ..policy()
        };
        assert_eq!(
            unbounded.next_retry(failing(5, 0)),
            NextRetry::After(Duration::from_secs(1)),
            "100ms * 2^4 is past the cap"
        );
        assert_eq!(
            unbounded.next_retry(failing(u32::MAX, 0)),
            NextRetry::After(Duration::from_secs(1)),
            "an overflowing product reads as the cap"
        );
    }

    #[test]
    fn max_attempts_counts_the_first_try() {
        assert_eq!(
            policy().next_retry(failing(3, 0)),
            NextRetry::After(Duration::from_millis(400))
        );
        assert_eq!(policy().next_retry(failing(4, 0)), NextRetry::GiveUp);
        let once = RunRetryPolicy {
            max_attempts: Some(1),
            ..policy()
        };
        assert_eq!(once.next_retry(failing(1, 0)), NextRetry::GiveUp);
    }

    #[test]
    fn max_duration_ends_the_loop_at_its_bound() {
        assert_eq!(
            policy().next_retry(failing(1, 59_999)),
            NextRetry::After(Duration::from_millis(100))
        );
        assert_eq!(policy().next_retry(failing(1, 60_000)), NextRetry::GiveUp);
    }

    #[test]
    fn a_nonsensical_factor_reads_as_the_cap() {
        for factor in [f32::NAN, f32::INFINITY, -3.0] {
            let odd = RunRetryPolicy {
                factor,
                max_attempts: None,
                ..policy()
            };
            assert_eq!(
                odd.next_retry(failing(2, 0)),
                NextRetry::After(Duration::from_secs(1)),
                "factor {factor}"
            );
        }
    }
}
