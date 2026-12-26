//! Signed statements a membership plan may append after its ordinary grants and revocations.

use std::sync::Arc;

use futures::future::BoxFuture;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Version;
use keyline::delegation::Delegation;
use keyline::power::Power;

/// A certificate the acting individual signs. A statement can be made without standing over
/// the subject; Keyline judges what it conveys independently of the caller's interpretation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Annotation {
    /// Delegate at most ciphertext access. A previous reversal requires a fresh issuance.
    Relay {
        subject: Identifier,
        audience: Identifier,
    },
    /// Revoke exactly this existing non-root Relay delegation, retaining no content heads.
    Reverse { target: Digest<Delegation> },
}

/// The Keyline in the plan's transaction after all membership steps, before annotations.
pub trait AfterMembership: Sync {
    /// Each key's effective power over the subject, in the order given.
    fn standing<'a>(
        &'a self,
        subject: Identifier,
        keys: &'a [Identifier],
    ) -> BoxFuture<'a, Vec<Option<Power>>>;

    /// The power this delegation conveys, or none if absent or no longer live.
    fn conveys<'a>(&'a self, id: Digest<Delegation>) -> BoxFuture<'a, Option<Power>>;
}

type Decide =
    dyn for<'a> Fn(&'a dyn AfterMembership) -> BoxFuture<'a, Option<Vec<Annotation>>> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Annotations {
    pub version: Version,
    pub decide: Arc<Decide>,
}

impl std::fmt::Debug for Annotations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Annotations")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}
