//! The host evaluates the run policy against the partition’s failure counts.

use crate::protocol::EntryRetryInfo;
use std::time::Duration;
use wflow_wdk::RunRetryPolicy;

/// What a policy says after a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextRetry {
    /// Try again after this long.
    After(Duration),
    /// Stop: the failure is the step's outcome.
    GiveUp,
}

impl EntryRetryInfo {
    /// The decision after a failure. `failing` counts that failure: `retry_count` is how many
    /// tries have failed, this one included, and `retry_loop_ms` how long they have taken.
    pub(crate) fn next_retry(self, policy: &RunRetryPolicy) -> NextRetry {
        let out_of_attempts = policy
            .max_attempts
            .is_some_and(|max| max <= self.retry_count);
        let out_of_time = policy
            .max_duration
            .is_some_and(|max| max.as_millis() <= u128::from(self.retry_loop_ms));
        if out_of_attempts || out_of_time {
            return NextRetry::GiveUp;
        }
        // The first failure waits `initial_delay`, the nth `initial_delay * factor^(n-1)`. The
        // product is computed in floating point and may overflow, be negative or not a number
        // for a nonsensical factor: all of those read as the cap.
        let exponent = i32::try_from(self.retry_count.saturating_sub(1)).unwrap_or(i32::MAX);
        let scaled = policy.initial_delay.as_secs_f64() * f64::from(policy.factor).powi(exponent);
        let delay = Duration::try_from_secs_f64(scaled)
            .map_or(policy.max_delay, |delay| delay.min(policy.max_delay));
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
            .map(|failures| failing(failures, 0).next_retry(&policy()))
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
            failing(5, 0).next_retry(&unbounded),
            NextRetry::After(Duration::from_secs(1)),
            "100ms * 2^4 is past the cap"
        );
        assert_eq!(
            failing(u32::MAX, 0).next_retry(&unbounded),
            NextRetry::After(Duration::from_secs(1)),
            "an overflowing product reads as the cap"
        );
    }

    #[test]
    fn max_attempts_counts_the_first_try() {
        assert_eq!(
            failing(3, 0).next_retry(&policy()),
            NextRetry::After(Duration::from_millis(400))
        );
        assert_eq!(failing(4, 0).next_retry(&policy()), NextRetry::GiveUp);
        let once = RunRetryPolicy {
            max_attempts: Some(1),
            ..policy()
        };
        assert_eq!(failing(1, 0).next_retry(&once), NextRetry::GiveUp);
    }

    #[test]
    fn max_duration_ends_the_loop_at_its_bound() {
        assert_eq!(
            failing(1, 59_999).next_retry(&policy()),
            NextRetry::After(Duration::from_millis(100))
        );
        assert_eq!(failing(1, 60_000).next_retry(&policy()), NextRetry::GiveUp);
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
                failing(2, 0).next_retry(&odd),
                NextRetry::After(Duration::from_secs(1)),
                "factor {factor}"
            );
        }
    }
}
