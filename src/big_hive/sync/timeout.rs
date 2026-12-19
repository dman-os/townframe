//! The hive's subduction timer.
//!
//! Subduction wraps each call it makes to a peer in a deadline and leaves the clock to the
//! embedder (`Timeout<Sendable>`; `subduction_tokio`'s is tokio's, which has no timer in the
//! browser). [`Timer`] is the hive's: the deadline is `n0_future::time::timeout`, which is
//! tokio's natively and a `setTimeout` on `web-time` in the browser (ADR 039 section 2), so one
//! type serves both and no shared code names `tokio::time`. The futures it returns are `Send`
//! in the browser too, because `n0_future` wraps the JS timer handle once (ADR 039 decision 1).

use std::time::Duration;

use future_form::Sendable;
use futures::future::BoxFuture;
use subduction_core::timeout::TimedOut;
use subduction_core::timeout::Timeout;

/// A [`Timeout`] over `n0_future` time. Holds no state; every clone is the same timer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Timer;

impl Timeout<Sendable> for Timer {
    fn timeout<'a, T: 'a>(
        &'a self,
        dur: Duration,
        fut: BoxFuture<'a, T>,
    ) -> BoxFuture<'a, Result<T, TimedOut>> {
        Box::pin(async move {
            n0_future::time::timeout(dur, fut)
                .await
                .map_err(|_| TimedOut)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_deadline_that_passes_fires() {
        let never = Box::pin(std::future::pending::<()>());
        let result = Timer.timeout(Duration::from_millis(20), never).await;
        assert_eq!(result, Err(TimedOut));
    }

    #[tokio::test]
    async fn a_future_that_completes_first_wins() {
        let ready = Box::pin(async { 7 });
        let result = Timer.timeout(Duration::from_secs(3600), ready).await;
        assert_eq!(result, Ok(7));
    }

    #[tokio::test]
    async fn a_future_that_finishes_after_a_pause_but_before_the_deadline_wins() {
        let slow = Box::pin(async {
            n0_future::time::sleep(Duration::from_millis(20)).await;
            "done"
        });
        let result = Timer.timeout(Duration::from_secs(3600), slow).await;
        assert_eq!(result, Ok("done"));
    }
}
