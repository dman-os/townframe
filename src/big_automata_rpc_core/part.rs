//! The part store's values that cross the wire: a payload and its digest, a part's generation,
//! and the summary a peer decides its strategy on. The store that holds them, and the laws it
//! keeps, are `big_automata`'s `part_store`.

use serde::Deserialize;
use serde::Serialize;
use utils_rs::prelude::Res;
use utils_rs::prelude::Uuid;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::serde_json;
use utils_rs::prelude::uuid;

use crate::BuckLevel;
use crate::Rev;

/// An object's content.
pub type ObjPayload = serde_json::Value;

/// A payload's identity, computed once when the payload is written: the live fingerprint of a
/// bucket sums its members' digests, so a summary never rereads payloads.
///
/// A blake3 hash of the payload's RFC 8785 (JCS) canonical JSON, the same canonicalization
/// `utils_rs::hash::hash_obj` uses. Canonical, because map key order is otherwise insertion
/// order whenever any crate in the build turns on `serde_json`'s `preserve_order`, and two
/// peers holding the same payload must agree on its digest. The canonical form is streamed
/// into the hasher, never built.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PayloadDigest(pub [u8; 32]);

impl PayloadDigest {
    /// Fails for a payload JCS cannot represent: an integer outside the I-JSON safe range
    /// (beyond 2^53 - 1 in magnitude). Payloads arrive from peers, so this is input
    /// validation, and the store refuses the write rather than inventing a digest.
    pub fn of(payload: &ObjPayload) -> Res<Self> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"big-sync-payload-digest-v3\0");
        json_canon::to_writer(&mut hasher, payload)
            .wrap_err("payload has no RFC 8785 canonical form")?;
        Ok(Self(*hasher.finalize().as_bytes()))
    }
}

/// The identity of one life of a part: minted when the part comes into existence and ended by
/// `PartStoreWrite::drop_part`, and given anew to every part by
/// `PartStoreWrite::remint_generations`. A cursor is a position among the rows of one life of a
/// part; a client holding a cursor of another generation has consumed rows of a part that no longer exists, and never saw the
/// removals the drop made (a drop leaves no tombstones).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Generation(pub Uuid);

impl Generation {
    /// A generation made of 16 random bytes, as a version 4 UUID.
    pub fn from_random_bytes(bytes: [u8; 16]) -> Self {
        Self(uuid::Builder::from_random_bytes(bytes).into_uuid())
    }
}

impl std::fmt::Display for Generation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

/// A part as a principal sees it from a cursor: what a peer decides its sync strategy on. It is
/// also the wire answer of the summary call.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartSummary {
    /// The life of the part that the rows and counts below belong to. A client compares it with
    /// the generation of the cursor it holds: another life means the part was dropped and
    /// declared again, and the cursor is a position among rows that are gone.
    pub generation: Generation,
    /// The rev of the part's latest member row. The cursor strat resumes from it, and a bucket
    /// walk hands over to the cursor strat at it: the walk reads state no older than this
    /// summary, so replaying from here may repeat rows but never skips one. A change of policy
    /// does not move it: a peer must not learn when other principals' access changed.
    pub latest_cursor: Rev,
    /// The part's live members.
    pub member_count: u64,
    /// The deepest bucket level the store keeps summaries for; the asker picks its working
    /// level from this and `member_count`.
    pub deepest_bucket_level: BuckLevel,
    pub dirty: PartDirtyCount,
}

/// How far a principal is behind on a part: the part's log rows past a cursor. Membership only:
/// being granted the part or not is the policy's verdict, not a row to count.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartDirtyCount {
    /// Member rows of the part, live or removed.
    pub member_changes: u64,
}
