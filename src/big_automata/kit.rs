//! Building blocks the machines are made of and driven by: the shared driver skeleton
//! ([`calls`]), task scheduling and watermarks. Nothing here knows about parts, peers or replay.

pub mod calls;

// std's `Instant::now` panics on wasm32-unknown-unknown, which has no clock syscall. web-time's
// `Instant` is a re-export of std's on every other target and reads `performance.now()` in the
// browser, so every machine's caller-supplied `now` can come from the same type everywhere.
pub type Instant = web_time::Instant;

/// The driver's injected clock; the machine never reads time itself. Its instant is the
/// web-safe [`Instant`].
pub type Clock = std::sync::Arc<dyn Fn() -> Instant + Send + Sync>;

/// The drivers' injected entropy, as [`Clock`] is their injected time: a machine never draws
/// randomness itself, and a driver draws it here (a session id, a fingerprint seed, a minted
/// generation), so an embedder that wants a replayable run hands in a seeded stream. Clones are
/// the same source.
#[derive(Clone)]
pub struct Rng(std::sync::Arc<Fill>);

type Fill = dyn Fn(&mut [u8]) + Send + Sync;

impl Rng {
    /// A source that fills a buffer with `fill`.
    pub fn new(fill: impl Fn(&mut [u8]) + Send + Sync + 'static) -> Self {
        Self(std::sync::Arc::new(fill))
    }

    /// The operating system's entropy: what a production embedder hands in.
    pub fn os() -> Self {
        Self::new(|buf| rand::fill(buf))
    }

    pub fn fill(&self, buf: &mut [u8]) {
        (self.0)(buf);
    }

    pub fn bytes<const N: usize>(&self) -> [u8; N] {
        let mut buf = [0u8; N];
        self.fill(&mut buf);
        buf
    }

    pub fn u64(&self) -> u64 {
        u64::from_le_bytes(self.bytes())
    }

    pub fn u128(&self) -> u128 {
        u128::from_le_bytes(self.bytes())
    }
}

impl std::fmt::Debug for Rng {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Rng(..)")
    }
}

/// Keyed task scheduling with backoff and parking. Public for the machines of other crates that
/// keep one task per key (the Hub's catch-up of documents).
pub mod scheduler;
/// A walk over a stamped source: concurrent jobs, a position that moves over the settled prefix.
pub mod walk;
/// A stream cursor that only advances past settled jobs.
pub mod watermark;
