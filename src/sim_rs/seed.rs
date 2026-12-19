//! Seed streams: every consumer of randomness in a simulation draws from a stream named for it.

use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::RngCore;
use rand_chacha::rand_core::SeedableRng;

/// A stream's identity. [`fork`](Self::fork) names a child, [`rng`](Self::rng) makes the
/// generator. Two streams with the same seed and the same path of labels are the same stream, and
/// no stream's draws depend on any other's, so a node asking for one more random number does not
/// change what its neighbour draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Streams {
    key: [u8; 32],
}

impl Streams {
    /// The root stream of `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            key: blake3::derive_key("sim_rs seed streams", &seed.to_le_bytes()),
        }
    }

    /// The child stream named `label`.
    #[must_use]
    pub fn fork(&self, label: impl AsRef<[u8]>) -> Self {
        Self {
            key: blake3::keyed_hash(&self.key, label.as_ref()).into(),
        }
    }

    /// A generator over this stream, starting at its beginning each time it is made. It is
    /// ChaCha20, which is `rand_core` 0.6's `CryptoRng`, which `rand` 0.8 re-exports: keyhive's entropy takes it as it is.
    pub fn rng(&self) -> ChaCha20Rng {
        ChaCha20Rng::from_seed(self.key)
    }

    /// The first word of the stream: a seed for something that wants one number.
    pub fn word(&self) -> u64 {
        self.rng().next_u64()
    }
}
