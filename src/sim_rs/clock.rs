//! Virtual time. The runtime is paused, so time moves only when every task is waiting on a timer:
//! then the runtime jumps to the earliest one.

use std::time::Duration;
use std::time::Instant;

/// The world's clocks. `Copy`, and read anywhere inside the runtime [`run`](crate::run) built.
#[derive(Debug, Clone, Copy)]
pub struct VirtualClock {
    origin: tokio::time::Instant,
    wall_epoch: u64,
}

impl VirtualClock {
    /// Seconds since the Unix epoch at virtual time zero: a fixed, recent date, so a timestamp
    /// that is checked against the real world (a handshake's drift) is the same every run.
    pub const WALL_EPOCH: u64 = 1_800_000_000;

    /// A clock whose zero is now. It must be made inside the runtime.
    pub(crate) fn start() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
            wall_epoch: Self::WALL_EPOCH,
        }
    }

    /// The monotonic instant every machine of the system under test reads. It is a real
    /// `std::time::Instant` (that is what the system's clock type is), moved forward only by
    /// the paused runtime, so two runs differ in its absolute value and agree on
    /// [`elapsed_at`](Self::elapsed_at) of it.
    pub fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    /// The instant the world began at.
    pub fn origin(&self) -> Instant {
        self.origin.into_std()
    }

    /// Virtual time since the world began.
    pub fn elapsed(&self) -> Duration {
        self.origin.elapsed()
    }

    /// How long after the world began `instant` is.
    pub fn elapsed_at(&self, instant: Instant) -> Duration {
        instant.saturating_duration_since(self.origin.into_std())
    }

    /// The wall clock of a node whose clock is `skew_secs` fast (slow, if negative): seconds since
    /// the Unix epoch. The skew is fixed, with no drift.
    pub fn wall(&self, skew_secs: i64) -> u64 {
        (self.wall_epoch + self.elapsed().as_secs()).saturating_add_signed(skew_secs)
    }
}
