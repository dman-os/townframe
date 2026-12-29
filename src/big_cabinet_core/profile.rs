//! A participant's display details, and the proof that they are the participant's own.
//!
//! A profile is one document its owner alone can edit, in a drawer of its own, and other drawers
//! point at it with a [`DocTicket`](crate::doc_ticket::DocTicket) instead of copying it. Two
//! signatures by one `did:key` make a profile shown beside a drawer's member that member's:
//!
//! - the [`DidKeyAttestation`] in the profile binds the key to the profile's document, and
//! - the proof of an [`IdentityMethod::Did`] binds the same key to the member's realm proxy
//!   ([`IdentityScope`]).
//!
//! [`Profile::verify`] checks both without the network and answers a [`VerificationStatus`]. A DID
//! is never resolved: `did:key` spells its own public key.

use std::fmt;
use std::str::FromStr;

use ed25519_dalek::Signature;
use ed25519_dalek::VerifyingKey;
use serde::Deserialize;
use serde::Serialize;

use crate::DatumKey;
use crate::DatumReference;
use crate::DocId;
use crate::ReferenceDocId;
use crate::anchoring::Identity;
use crate::anchoring::IdentityMethod;
use crate::datum::DatumMember;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::invite::decode_b64url;
use crate::invite::encode_b64url;

/// `org.example.daybook.profile`: display details of one participant.
#[macros::datum(authority = "org.example.daybook", name = "profile")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Profile {
    /// A name written into the profile itself. Nothing signs it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The proof of whose profile this document is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attestation: Option<ProfileAttestation>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// How a profile proves whose it is. Open: a method this build does not know is carried, and the
/// profile reads as [`VerificationStatus::Claimed`].
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum ProfileAttestation {
    DidKey(DidKeyAttestation),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

/// The holder of a `did:key` says that a document is its profile.
///
/// The signature covers the document's address and not its contents, so an edit of the name needs no
/// new one: only the owner can edit the document, and a copy in another document is at another
/// address.
#[macros::datum(authority = Profile::ID)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DidKeyAttestation {
    pub did: String,
    /// The `profile/main` this is in, by its concrete document id and never as `self`.
    pub subject: DatumReference,
    /// The Ed25519 signature over [`attestation_message`], as unpadded base64url.
    pub signature: String,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// How far a profile shown for a realm proxy is proven to be that proxy's.
///
/// It is computed whenever a profile is read, from what is held then. A node answers it to its own
/// callers and it belongs in no datum: a stored one would be a claim that somebody else checked.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum VerificationStatus {
    /// One `did:key` signed for both the profile's document and the proxy.
    Verified,
    /// A `did:key` signed for the profile's document, and nothing says whether it is the proxy's.
    ProfileOnly,
    /// Somebody's word: nothing is signed in a way this build can check, as for a DID of another
    /// method.
    Claimed,
    /// What was presented is wrong, and reading it again changes nothing: a signature that does not
    /// hold, an identity that names another DID, a ticket that is malformed, or documents that do not
    /// belong together. It lends nobody a name.
    Invalid,
    /// A profile was presented and is not held here, so there is nothing to judge yet. It says
    /// nothing against the profile: a manager's `fetchProfile` brings it, or answers why it could
    /// not.
    Unavailable,
    /// This person showed the drawer no profile and gave no name.
    NotPresented,
}

/// What an identity proof is made for: one proxy, in the one place it is presented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityScope {
    /// A bid. An invite never tells its bidder which drawer it is for, so the proof covers the
    /// commitment to the drawer that the invite carries.
    Bid {
        target_commitment: [u8; 32],
        offered_group: GroupKey,
    },
    /// A member of a drawer whose id it knows.
    Member { drawer: DrawerId, proxy: GroupKey },
}

/// The identity a proxy claims, and where it claims it.
#[derive(Debug, Clone, Copy)]
pub struct ProxyClaim<'a> {
    pub identity: &'a Identity,
    pub scope: IdentityScope,
}

const DID_KEY: &str = "did:key:";
/// The multicodec of an Ed25519 public key, as a varint.
const ED25519_PUB: [u8; 2] = [0xed, 0x01];
/// Twice the length of an Ed25519 `did:key`. Decoding base58 takes time quadratic in its length.
const MAX_DID_KEY: usize = 112;
const ATTESTATION_DOMAIN: &[u8] = b"daybook.profile.attestation.v1";
const BID_DOMAIN: &[u8] = b"daybook.identity.did.bid.v1";
const MEMBER_DOMAIN: &[u8] = b"daybook.identity.did.v1";

/// The Ed25519 public key a `did:key` spells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DidKey([u8; 32]);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DidKeyError {
    #[error("not a did:key")]
    Method,
    #[error("the key of a did:key is multibase base58btc")]
    Encoding,
    #[error("not an Ed25519 key")]
    Multicodec,
    #[error("an Ed25519 public key is 32 bytes")]
    Length,
    #[error("not a point on the Ed25519 curve")]
    Point,
}

impl DidKey {
    pub fn new(public_key: [u8; 32]) -> Result<Self, DidKeyError> {
        VerifyingKey::from_bytes(&public_key).map_err(|_| DidKeyError::Point)?;
        Ok(Self(public_key))
    }

    pub fn public_key(&self) -> &[u8; 32] {
        &self.0
    }

    /// Whether `signature` (unpadded base64url) is this key's over `message`.
    ///
    /// The strict check refuses a key of small order, under which one signature is valid for many
    /// messages.
    fn signed(&self, message: &[u8], signature: &str) -> bool {
        // 64 bytes in base64url. Longer text is a peer's and is not worth decoding.
        if signature.len() != 86 {
            return false;
        }
        let Some(signature) = decode_b64url(signature)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
        else {
            return false;
        };
        VerifyingKey::from_bytes(&self.0)
            .expect("a DidKey is a point on the curve")
            .verify_strict(message, &signature)
            .is_ok()
    }
}

impl FromStr for DidKey {
    type Err = DidKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let encoded = value.strip_prefix(DID_KEY).ok_or(DidKeyError::Method)?;
        if value.len() > MAX_DID_KEY {
            return Err(DidKeyError::Length);
        }
        let bytes =
            utils_rs::hash::decode_base58_multibase(encoded).map_err(|_| DidKeyError::Encoding)?;
        let key = bytes
            .strip_prefix(&ED25519_PUB)
            .ok_or(DidKeyError::Multicodec)?;
        Self::new(key.try_into().map_err(|_| DidKeyError::Length)?)
    }
}

impl fmt::Display for DidKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes = [&ED25519_PUB[..], &self.0].concat();
        write!(
            formatter,
            "{DID_KEY}{}",
            utils_rs::hash::encode_base58_multibase(bytes)
        )
    }
}

/// `domain || 0 || parts[0] || 0 || parts[1] …`. No part can hold a zero byte (each is the text of
/// an id), so two different lists never make the same message.
fn message(domain: &[u8], parts: &[&str]) -> Vec<u8> {
    let mut message = domain.to_vec();
    for part in parts {
        message.push(0);
        message.extend_from_slice(part.as_bytes());
    }
    message
}

/// The `profile/main` of `doc`, the only subject an attestation in `doc` may name.
pub fn attestation_subject(doc: &DocId) -> DatumReference {
    DatumReference::new(
        ReferenceDocId::Concrete(doc.clone()),
        DatumKey::from_text(Profile::ID, "main").expect("the profile key is well formed"),
    )
}

/// The bytes `did` signs to say that `doc` is its profile:
/// `"daybook.profile.attestation.v1" 0 did 0 subject`.
pub fn attestation_message(did: &DidKey, doc: &DocId) -> Vec<u8> {
    message(
        ATTESTATION_DOMAIN,
        &[&did.to_string(), &attestation_subject(doc).to_string()],
    )
}

impl IdentityScope {
    /// Whether `identity` holds a proof made for this place.
    pub fn proven_by(&self, identity: &Identity) -> bool {
        let IdentityMethod::Did(claimed) = &identity.method else {
            return false;
        };
        let (Ok(did), Some(proof)) = (claimed.did.parse::<DidKey>(), &claimed.proof) else {
            return false;
        };
        did.signed(&self.message(&did), proof)
    }

    /// The bytes `did` signs to say that the proxy is its own. For a bid
    /// `"daybook.identity.did.bid.v1" 0 did 0 commitment 0 offered group`, with the commitment in
    /// unpadded base64url as the invite spells it; for a member
    /// `"daybook.identity.did.v1" 0 did 0 drawer 0 proxy`.
    pub fn message(&self, did: &DidKey) -> Vec<u8> {
        let did = did.to_string();
        match self {
            Self::Bid {
                target_commitment,
                offered_group,
            } => message(
                BID_DOMAIN,
                &[
                    &did,
                    &encode_b64url(target_commitment),
                    &offered_group.to_string(),
                ],
            ),
            Self::Member { drawer, proxy } => message(
                MEMBER_DOMAIN,
                &[&did, &drawer.to_string(), &proxy.to_string()],
            ),
        }
    }
}

/// Whether `did` is of the one method this build can check. A DID of another method says nothing
/// that can be found wrong here.
fn checkable(did: &str) -> bool {
    did.starts_with(DID_KEY)
}

impl DidKeyAttestation {
    /// The key that attests `doc` is its profile, if the attestation holds for `doc`.
    fn attests(&self, doc: &DocId) -> Option<DidKey> {
        if self.subject != attestation_subject(doc) {
            return None;
        }
        let did: DidKey = self.did.parse().ok()?;
        did.signed(&attestation_message(&did, doc), &self.signature)
            .then_some(did)
    }
}

impl Profile {
    /// Judge this profile, read from `doc`, as the one of `proxy`. The caller has already checked
    /// that `doc` is the document it was pointed at.
    ///
    /// A missing proof leaves the question open ([`VerificationStatus::ProfileOnly`]). A proof that
    /// does not hold, or that is for another DID, answers it
    /// ([`VerificationStatus::Invalid`]): that is what a stolen profile looks like.
    pub fn verify(&self, doc: &DocId, proxy: Option<ProxyClaim<'_>>) -> VerificationStatus {
        let Some(ProfileAttestation::DidKey(attestation)) = &self.attestation else {
            return VerificationStatus::Claimed;
        };
        if !checkable(&attestation.did) {
            return VerificationStatus::Claimed;
        }
        let Some(did) = attestation.attests(doc) else {
            return VerificationStatus::Invalid;
        };
        let Some(ProxyClaim { identity, scope }) = proxy else {
            return VerificationStatus::ProfileOnly;
        };
        let IdentityMethod::Did(claimed) = &identity.method else {
            return VerificationStatus::ProfileOnly;
        };
        if !checkable(&claimed.did) {
            return VerificationStatus::Claimed;
        }
        if claimed.did != attestation.did {
            return VerificationStatus::Invalid;
        }
        match &claimed.proof {
            None => VerificationStatus::ProfileOnly,
            Some(proof) if did.signed(&scope.message(&did), proof) => VerificationStatus::Verified,
            Some(_) => VerificationStatus::Invalid,
        }
    }
}

#[cfg(test)]
#[path = "profile_tests.rs"]
mod tests;
