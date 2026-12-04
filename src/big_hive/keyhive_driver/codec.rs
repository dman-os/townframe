//! The byte forms the driver puts in the places where the [Keyhive boundary](crate::keyhive_boundary)
//! machine carries bytes it never looks inside: the two locked operations' payloads, an
//! encryption's request and a decryption's answer; this module is how the [handle](super::Handle) writes them and the driver reads
//! them back. Both ends are this crate, so a payload that does not decode is a bug and panics.
//!
//! - **Ingest** is the keyhive events back to back, each in keyhive's own self-delimiting frame
//!   ([`StaticEvent`]'s encoding).
//! - **Membership** is a tag, the principal, the resource and then the power or the retain flag:
//!   `1 ‖ who(32) ‖ kind(1) ‖ resource(32) ‖ power(1)` for an add, and
//!   `2 ‖ who(32) ‖ kind(1) ‖ resource(32) ‖ retain(1)` for a revocation, where `kind` is `G` for
//!   a group and `D` for a document.
//! - **A founding** is a tag (`1` a document, `2` a group), a flag and the 32 bytes of the
//!   signing key its identity is reserved with (zeros for none), then the coparents and the initial members:
//!   a count (4 bytes, little endian) and that many `who(32)` for the coparents, and a count and
//!   that many `who(32) ‖ power(1)` for the members ([`Found::encode`]).
//! - **An encryption's request** is the change's bytes, the fragment's bundle if it heads one, the parents, their count and the head
//!   ([`encode_plain`]).
//! - **A decryption's answer** is the plaintext and a tag, or the tag alone for a key that has not
//!   arrived ([`encode_decrypted`]).

use keyhive_codec::traits::Encode;
use keyhive_codec::traits::StreamDecode;
use keyhive_core::cgka::EphemeralEpoch;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyline::power::Power;

mod batch;
pub(crate) use batch::Batch;
pub(crate) use batch::BatchStep;
pub use batch::GroupRef;
pub use batch::Principal;
pub use batch::Resource;

use super::Ref;
use super::hive::Decrypted;
use crate::cipher::Opened;
use crate::cipher::Plain;
use sedimentree_core::loose_commit::id::CommitId;

/// A change of who holds what over a group or a document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Membership {
    /// Give `who` the power `can` over `resource`.
    Add {
        who: Identifier,
        resource: MemberedId,
        can: Power,
    },
    /// Take `who`'s membership of `resource` away. `retain_others` re-issues what `who` granted to
    /// others, so they keep their access.
    Revoke {
        who: Identifier,
        resource: MemberedId,
        retain_others: bool,
    },
}

/// The root edges a founding signs with the subject's own key (which is then discarded): who
/// holds the new document or group from the first moment, and at what power.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Roots {
    /// The founder and each of the principals, all at `Admin`: the shape every founding had before
    /// roots were explicit (keyhive's `admin_roots`).
    Admins(Vec<Principal>),
    /// Exactly these `(audience, power)` roots. The founder is a root only if it is listed, so a
    /// subject may be founded with nobody at `Admin`, which makes its root edges irrevocable. A
    /// document founder must still be able to start the document's history (it reads the document
    /// and is a root audience, or an `Admin` of one): keyhive refuses the founding otherwise, which
    /// is a refusal of the founding ([`MembershipError::Refused`](super::MembershipError)), since
    /// peers would deny the first CGKA operation the founder signs.
    Explicit(Vec<(Principal, Power)>),
}

impl Default for Roots {
    fn default() -> Self {
        Self::Admins(Vec::new())
    }
}

impl Roots {
    /// The roots a caller names: the explicit ones if it gave any, else the founder and `parents`
    /// as admins. Naming both is a programming error.
    pub fn of(parents: Vec<Identifier>, explicit: Option<Vec<(Principal, Power)>>) -> Self {
        match explicit {
            Some(roots) => {
                assert!(
                    parents.is_empty(),
                    "a founding names its roots or its parents, not both"
                );
                Roots::Explicit(roots)
            }
            None => Roots::Admins(parents.into_iter().map(Principal::Id).collect()),
        }
    }

    /// The groups the roots name, which the same batch founds before this subject.
    pub(crate) fn refs(&self) -> impl Iterator<Item = GroupRef> + '_ {
        self.principals().filter_map(|who| match who {
            Principal::Founded(group) => Some(*group),
            Principal::Id(_) => None,
        })
    }

    fn principals(&self) -> impl Iterator<Item = &Principal> + '_ {
        let (admins, explicit) = match self {
            Roots::Admins(admins) => (Some(admins), None),
            Roots::Explicit(roots) => (None, Some(roots)),
        };
        admins
            .into_iter()
            .flatten()
            .chain(explicit.into_iter().flatten().map(|(who, _)| who))
    }

    /// The roots as keyhive takes them (`founder` is the one `Admins` adds), with each group a root names resolved to the one the
    /// batch founded at that step (`groups`, by step). A root naming a group that is not founded
    /// yet is a programming error: the batch's builder refuses it.
    pub(crate) fn resolve(
        self,
        founder: Identifier,
        groups: &std::collections::BTreeMap<usize, GroupId>,
    ) -> Vec<(Identifier, Power)> {
        let resolve = |who: Principal| match who {
            Principal::Id(id) => id,
            Principal::Founded(group) => Identifier::from(
                *groups
                    .get(&group.0)
                    .expect("a root names a group an earlier step of its batch founded"),
            ),
        };
        match self {
            Roots::Admins(admins) => std::iter::once(founder)
                .chain(admins.into_iter().map(resolve))
                .map(|who| (who, Power::Admin))
                .collect(),
            Roots::Explicit(roots) => roots
                .into_iter()
                .map(|(who, can)| (resolve(who), can))
                .collect(),
        }
    }

    /// The principals the roots name, whom a keyhive opened from the store must be told to load
    /// before they can be rooted.
    pub(crate) fn audiences(&self) -> impl Iterator<Item = Identifier> + '_ {
        self.principals().filter_map(|who| match who {
            Principal::Id(id) => Some(*id),
            Principal::Founded(_) => None,
        })
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        let count = |len: usize| {
            u32::try_from(len)
                .expect("a founding names fewer than 2^32 principals")
                .to_le_bytes()
        };
        match self {
            Roots::Admins(admins) => {
                out.push(0);
                out.extend_from_slice(&count(admins.len()));
                for who in admins {
                    who.encode_into(out);
                }
            }
            Roots::Explicit(roots) => {
                out.push(1);
                out.extend_from_slice(&count(roots.len()));
                for (who, can) in roots {
                    who.encode_into(out);
                    out.push(*can as u8);
                }
            }
        }
    }

    fn decode_from(reader: &mut Reader<'_>) -> Self {
        let tag = reader.byte();
        let count = reader.count();
        match tag {
            0 => Roots::Admins((0..count).map(|_| Principal::decode_from(reader)).collect()),
            1 => Roots::Explicit(
                (0..count)
                    .map(|_| (Principal::decode_from(reader), reader.power()))
                    .collect(),
            ),
            other => panic!("a founding payload has a roots tag, not {other}"),
        }
    }
}

/// What founding a document or a group names beside the founder: its [`Roots`], and `members`,
/// who are added afterwards, each with the power given, in the same operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Founding {
    pub roots: Roots,
    pub members: Vec<(Identifier, Power)>,
}

/// A cursor over a payload, whose both ends are this crate: what it is asked for is there, or it
/// panics.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn take(&mut self, len: usize) -> &'a [u8] {
        let part = self
            .bytes
            .get(self.at..self.at + len)
            .expect("a payload holds what it says");
        self.at += len;
        part
    }

    fn byte(&mut self) -> u8 {
        self.take(1)[0]
    }

    fn count(&mut self) -> usize {
        u32::from_le_bytes(self.take(4).try_into().expect("4 bytes")) as usize
    }

    fn identifier(&mut self) -> Identifier {
        let key: [u8; 32] = self.take(32).try_into().expect("32 bytes");
        Identifier::from_bytes(key).expect("a payload names valid principals")
    }

    fn power(&mut self) -> Power {
        Power::try_from(self.byte()).expect("a payload has valid powers")
    }

    fn finish(self) {
        assert_eq!(self.at, self.bytes.len(), "a payload has nothing after it");
    }
}
/// What a founding made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Founded {
    /// `created` is false when the document's reserved identity was already held: the founding
    /// found the one an earlier attempt committed and changed nothing (so its coparents and
    /// members are those of the first attempt).
    Document {
        id: DocumentId,
        created: bool,
    },
    Group {
        id: GroupId,
    },
}

/// What is founded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FoundKind {
    /// A document whose identity is the verifying key of `reserved` if it is given, else a fresh
    /// one.
    Document { reserved: Option<[u8; 32]> },
    /// A group whose identity is the verifying key of `reserved` if it is given, else a fresh one.
    Group { reserved: Option<[u8; 32]> },
}

impl Founding {
    pub(crate) fn encode(&self, kind: FoundKind) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(kind, &mut out);
        out
    }

    fn encode_into(&self, kind: FoundKind, out: &mut Vec<u8>) {
        let (tag, reserved) = match kind {
            FoundKind::Document { reserved } => (1, reserved),
            FoundKind::Group { reserved } => (2, reserved),
        };
        out.push(tag);
        out.push(u8::from(reserved.is_some()));
        out.extend_from_slice(&reserved.unwrap_or_default());
        self.roots.encode_into(out);
        out.extend_from_slice(
            &u32::try_from(self.members.len())
                .expect("a founding names fewer than 2^32 principals")
                .to_le_bytes(),
        );
        for (who, can) in &self.members {
            out.extend_from_slice(&who.to_bytes());
            out.push(*can as u8);
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> (FoundKind, Self) {
        let mut reader = Reader::new(bytes);
        let founding = Self::decode_from(&mut reader);
        reader.finish();
        founding
    }

    fn decode_from(reader: &mut Reader<'_>) -> (FoundKind, Self) {
        let tag = reader.byte();
        let held = reader.byte() != 0;
        let key: [u8; 32] = reader.take(32).try_into().expect("32 bytes");
        let reserved = held.then_some(key);
        let kind = match tag {
            1 => FoundKind::Document { reserved },
            2 => FoundKind::Group { reserved },
            other => panic!("a founding payload has a kind, not {other}"),
        };
        let roots = Roots::decode_from(reader);
        let count = reader.count();
        let members = (0..count)
            .map(|_| (reader.identifier(), reader.power()))
            .collect();
        (kind, Self { roots, members })
    }
}

const ADD: u8 = 1;
const REVOKE: u8 = 2;
const GROUP: u8 = b'G';
const DOCUMENT: u8 = b'D';
const LEN: usize = 1 + 32 + 1 + 32 + 1;

impl Membership {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let (tag, who, resource, last) = match *self {
            Membership::Add { who, resource, can } => (ADD, who, resource, can as u8),
            Membership::Revoke {
                who,
                resource,
                retain_others,
            } => (REVOKE, who, resource, u8::from(retain_others)),
        };
        let mut out = Vec::with_capacity(LEN);
        out.push(tag);
        out.extend_from_slice(&who.to_bytes());
        out.push(match resource {
            MemberedId::GroupId(_) => GROUP,
            MemberedId::DocumentId(_) => DOCUMENT,
        });
        out.extend_from_slice(&resource.to_bytes());
        out.push(last);
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Self {
        assert_eq!(bytes.len(), LEN, "a membership payload has a fixed length");
        let identifier = |from: usize| {
            let key: [u8; 32] = bytes[from..from + 32].try_into().expect("32 bytes");
            Identifier::from_bytes(key).expect("a membership payload names valid principals")
        };
        let who = identifier(1);
        let id = identifier(34);
        let resource = match bytes[33] {
            GROUP => MemberedId::GroupId(GroupId::from(id)),
            DOCUMENT => MemberedId::DocumentId(DocumentId::from(id)),
            other => panic!("a membership payload has a resource kind, not {other}"),
        };
        let last = bytes[LEN - 1];
        match bytes[0] {
            ADD => Membership::Add {
                who,
                resource,
                can: Power::try_from(last).expect("a membership payload has a valid power"),
            },
            REVOKE => Membership::Revoke {
                who,
                resource,
                retain_others: last != 0,
            },
            other => panic!("a membership payload has a tag, not {other}"),
        }
    }
}

pub(crate) fn encode_events(events: &[StaticEvent<Ref>]) -> Vec<u8> {
    let mut out = Vec::new();
    for event in events {
        event.encode_into(&mut out);
    }
    out
}

pub(crate) fn decode_events(mut bytes: &[u8]) -> Vec<StaticEvent<Ref>> {
    let mut events = Vec::new();
    while !bytes.is_empty() {
        let (event, rest) =
            StaticEvent::decode_next(bytes).expect("an ingest payload is keyhive event frames");
        events.push(event);
        bytes = rest;
    }
    events
}

/// An encryption's request as the machine carries it: the change's bytes, then the fragment's
/// bundle and its length (8 bytes, little endian) if the change heads one, then the parents, then
/// their count (4 bytes, little endian), then the head, then whether there is a fragment (1
/// byte). The tail is the fixed-size part, so both ends work in place on the one buffer the
/// caller already owns.
pub(crate) fn encode_plain(plain: Plain) -> Vec<u8> {
    let Plain {
        head,
        parents,
        mut bytes,
        fragment,
    } = plain;
    let fragment_len = fragment.as_ref().map_or(0, |fragment| fragment.len() + 8);
    bytes.reserve(fragment_len + parents.len() * 32 + 4 + 32 + 1);
    let has_fragment = fragment.is_some();
    if let Some(fragment) = fragment {
        bytes.extend_from_slice(&fragment);
        bytes.extend_from_slice(&(fragment.len() as u64).to_le_bytes());
    }
    for parent in &parents {
        bytes.extend_from_slice(parent.as_bytes());
    }
    bytes.extend_from_slice(
        &u32::try_from(parents.len())
            .expect("a commit has fewer than 2^32 parents")
            .to_le_bytes(),
    );
    bytes.extend_from_slice(head.as_bytes());
    bytes.push(u8::from(has_fragment));
    bytes
}

/// The request [`encode_plain`] made.
pub(crate) fn decode_plain(mut payload: Vec<u8>) -> Plain {
    let tail = |payload: &mut Vec<u8>, len: usize| -> Vec<u8> {
        let at = payload
            .len()
            .checked_sub(len)
            .expect("an encryption payload holds what its tail says");
        payload.split_off(at)
    };
    let has_fragment = tail(&mut payload, 1)[0] == 1;
    let head: Ref = tail(&mut payload, 32).try_into().expect("32 bytes");
    let count = u32::from_le_bytes(tail(&mut payload, 4).try_into().expect("4 bytes"));
    let parents = tail(&mut payload, count as usize * 32)
        .as_chunks::<32>()
        .0
        .iter()
        .map(|parent| CommitId::new(*parent))
        .collect();
    let fragment = has_fragment.then(|| {
        let len = u64::from_le_bytes(tail(&mut payload, 8).try_into().expect("8 bytes"));
        tail(&mut payload, len as usize)
    });
    Plain {
        head: CommitId::new(head),
        parents,
        bytes: payload,
        fragment,
    }
}

const NO_KEY: u8 = 0;
const PLAIN: u8 = 1;

/// A decryption's request as the machine carries it: the batch's ciphertexts, each a length (4
/// bytes, little endian) and its bytes, in order. A batch is one call so that keyhive can open
/// an item through another's envelope (see [`Hive::decrypt`](super::hive::Hive::decrypt)).
pub(crate) fn encode_batch(blobs: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    let mut out = Vec::new();
    for blob in blobs {
        out.extend_from_slice(
            &u32::try_from(blob.len())
                .expect("a ciphertext is shorter than 2^32 bytes")
                .to_le_bytes(),
        );
        out.extend_from_slice(&blob);
    }
    out
}

/// The ciphertexts [`encode_batch`] framed.
pub(crate) fn decode_batch(payload: Vec<u8>) -> Vec<Vec<u8>> {
    let mut rest = payload.as_slice();
    let mut blobs = Vec::new();
    while !rest.is_empty() {
        let (len, tail) = rest
            .split_first_chunk::<4>()
            .expect("a batch item has its length");
        let (blob, tail) = tail
            .split_at_checked(u32::from_le_bytes(*len) as usize)
            .expect("a batch item is as long as it says");
        blobs.push(blob.to_vec());
        rest = tail;
    }
    blobs
}

/// A decryption batch's answer: each item's [`encode_decrypted`], framed as [`encode_batch`] does.
pub(crate) fn encode_decrypted_batch(decrypted: Vec<Decrypted>) -> Vec<u8> {
    encode_batch(decrypted.into_iter().map(encode_decrypted))
}

pub(crate) fn decode_decrypted_batch(payload: Vec<u8>) -> Vec<Opened> {
    decode_batch(payload)
        .into_iter()
        .map(decode_decrypted)
        .collect()
}

/// What a read of a loaded document asks of keyhive, in the payload of the machine's one
/// [`Command::Decrypt`](crate::keyhive_boundary::Command::Decrypt): it holds the shared lock while out and
/// changes none of keyhive, which is all the machine knows of it.
pub(crate) enum Request {
    /// Open a batch of ciphertexts ([`encode_batch`]).
    Open(Vec<Vec<u8>>),
    /// Whether the document is due a checkpoint: the tree's heads, each with its ciphertext.
    Cover(Vec<(CommitId, Vec<u8>)>),
}

const OPEN: u8 = 0;
const COVER: u8 = 1;

pub(crate) fn encode_request(request: Request) -> Vec<u8> {
    match request {
        Request::Open(blobs) => {
            let mut out = vec![OPEN];
            out.extend(encode_batch(blobs));
            out
        }
        Request::Cover(heads) => {
            let mut out = vec![COVER];
            out.extend(encode_batch(heads.into_iter().map(|(head, mut blob)| {
                let mut item = head.as_bytes().to_vec();
                item.append(&mut blob);
                item
            })));
            out
        }
    }
}

/// Whether `payload` is a [`Request::Cover`].
pub(crate) fn is_cover(payload: &[u8]) -> bool {
    payload[0] == COVER
}

pub(crate) fn decode_request(mut payload: Vec<u8>) -> Request {
    let rest = payload.split_off(1);
    match payload[0] {
        OPEN => Request::Open(decode_batch(rest)),
        COVER => Request::Cover(
            decode_batch(rest)
                .into_iter()
                .map(|item| {
                    let (head, blob) = item.split_at(32);
                    (
                        CommitId::new(head.try_into().expect("32 bytes")),
                        blob.to_vec(),
                    )
                })
                .collect(),
        ),
        other => panic!("a decryption request has a tag, not {other}"),
    }
}

/// A checkpoint's answer: nothing, or the individual that is to write it, the id and the covered
/// heads (the plaintext is fixed).
pub(crate) fn encode_cover_answer(due: Option<(IndividualId, Plain)>) -> Vec<u8> {
    let Some((who, plain)) = due else {
        return vec![0];
    };
    let mut out = vec![1];
    out.extend_from_slice(who.as_bytes());
    out.extend_from_slice(plain.head.as_bytes());
    for parent in &plain.parents {
        out.extend_from_slice(parent.as_bytes());
    }
    out
}

pub(crate) fn decode_cover_answer(payload: &[u8]) -> Option<(IndividualId, Plain)> {
    let (tag, rest) = payload.split_first().expect("a cover answer is tagged");
    if *tag == 0 {
        return None;
    }
    let (who, rest) = rest.split_at(32);
    let who = IndividualId::from(
        Identifier::from_bytes(who.try_into().expect("32 bytes"))
            .expect("a cover answer names a valid individual"),
    );
    let (head, parents) = rest.split_at(32);
    Some((
        who,
        Plain {
            head: CommitId::new(head.try_into().expect("32 bytes")),
            parents: parents
                .as_chunks::<32>()
                .0
                .iter()
                .map(|parent| CommitId::new(*parent))
                .collect(),
            bytes: crate::cipher::CHECKPOINT.to_vec(),
            fragment: None,
        },
    ))
}

/// A decryption's answer as the machine carries it, in the plaintext's place: the plaintext and
/// a tag after it, or the tag alone when the key has not arrived. The machine answers `Failed`
/// for anything keyhive refused, and cannot tell this apart from that.
pub(crate) fn encode_decrypted(decrypted: Decrypted) -> Vec<u8> {
    match decrypted {
        Decrypted::Plain(mut plain) => {
            plain.push(PLAIN);
            plain
        }
        Decrypted::NoKey => vec![NO_KEY],
    }
}

pub(crate) fn decode_decrypted(mut payload: Vec<u8>) -> Opened {
    match payload.pop().expect("a decryption payload is tagged") {
        PLAIN => Opened::Plain(payload),
        NO_KEY => {
            assert!(payload.is_empty(), "no key carries no plaintext");
            Opened::NoKey
        }
        other => panic!("a decryption payload has a tag, not {other}"),
    }
}

/// A document's key epoch, as peers name it to each other: the hash of the group secret and the
/// hash of the CGKA update that produced it, 64 bytes. Neither is secret, so it travels in the
/// clear beside what is sealed under the epoch's key (see [`Handle::epoch_key`](super::Handle::epoch_key)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EpochId([u8; Self::LEN]);

impl EpochId {
    pub const LEN: usize = 64;

    pub const fn from_bytes(bytes: [u8; Self::LEN]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; Self::LEN] {
        &self.0
    }

    fn of(epoch: &EphemeralEpoch) -> Self {
        let mut bytes = [0; Self::LEN];
        bytes[..32].copy_from_slice(epoch.pcs_key_hash.as_slice());
        bytes[32..].copy_from_slice(epoch.origin.as_slice());
        Self(bytes)
    }

    pub(super) fn to_keyhive(self) -> EphemeralEpoch {
        let (pcs_key_hash, origin) = self.0.split_at(32);
        EphemeralEpoch {
            pcs_key_hash: Digest::from(<[u8; 32]>::try_from(pcs_key_hash).expect("32 bytes")),
            origin: Digest::from(<[u8; 32]>::try_from(origin).expect("32 bytes")),
        }
    }
}

/// The key a document's members seal ephemeral messages under in one epoch. Wiped when dropped.
#[derive(Clone)]
pub struct EpochKey {
    pub epoch: EpochId,
    pub key: SymmetricKey,
}

/// What the machine carries of an epoch-key answer, in the place of the key: the epoch's 64 bytes
/// and the key's 32.
pub(crate) fn encode_epoch_key(epoch: &EphemeralEpoch, key: &SymmetricKey) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(EpochId::LEN + 32);
    bytes.extend_from_slice(EpochId::of(epoch).as_bytes());
    bytes.extend_from_slice(key.as_slice());
    bytes
}

pub(crate) fn decode_epoch_key(bytes: &[u8]) -> EpochKey {
    let (epoch, key) = bytes.split_at(EpochId::LEN);
    EpochKey {
        epoch: EpochId::from_bytes(epoch.try_into().expect("an epoch is 64 bytes")),
        key: SymmetricKey::try_from_slice(key).expect("a key is 32 bytes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> Identifier {
        let key = ed25519_dalek::SigningKey::from_bytes(&[byte; 32]);
        Identifier::from(&key)
    }

    #[test]
    fn a_membership_change_survives_the_byte_form() {
        for change in [
            Membership::Add {
                who: id(1),
                resource: MemberedId::DocumentId(DocumentId::from(id(2))),
                can: Power::Edit,
            },
            Membership::Revoke {
                who: id(3),
                resource: MemberedId::GroupId(GroupId::from(id(4))),
                retain_others: true,
            },
        ] {
            assert_eq!(Membership::decode(&change.encode()), change);
        }
    }

    #[test]
    fn a_founding_survives_the_byte_form() {
        let founding = Founding {
            roots: Roots::Explicit(vec![
                (id(1).into(), Power::Admin),
                (id(2).into(), Power::Edit),
            ]),
            members: vec![(id(3), Power::Read), (id(4), Power::Edit)],
        };
        for kind in [
            FoundKind::Document { reserved: None },
            FoundKind::Document {
                reserved: Some([9; 32]),
            },
            FoundKind::Group { reserved: None },
            FoundKind::Group {
                reserved: Some([8; 32]),
            },
        ] {
            assert_eq!(
                Founding::decode(&founding.encode(kind)),
                (kind, founding.clone())
            );
        }
        let empty = Founding::default();
        assert_eq!(
            Founding::decode(&empty.encode(FoundKind::Group { reserved: None })),
            (FoundKind::Group { reserved: None }, empty)
        );
    }

    #[test]
    fn an_encryption_request_survives_the_byte_form() {
        use sedimentree_core::loose_commit::id::CommitId;
        for (parents, fragment) in [
            (vec![], None),
            (vec![[1; 32]], Some(vec![0xbb; 7])),
            (vec![[3; 32], [2; 32], [9; 32]], Some(vec![])),
        ] {
            let plain = Plain {
                head: CommitId::new([7; 32]),
                parents: parents
                    .iter()
                    .map(|parent| CommitId::new(*parent))
                    .collect(),
                bytes: vec![0xaa; 5],
                fragment,
            };
            // the parents are a set, so they come back as one
            assert_eq!(decode_plain(encode_plain(plain.clone())), plain);
        }
    }

    #[test]
    fn a_decryption_answer_tells_a_missing_key_from_empty_plaintext() {
        assert_eq!(
            decode_decrypted(encode_decrypted(Decrypted::NoKey)),
            Opened::NoKey
        );
        assert_eq!(
            decode_decrypted(encode_decrypted(Decrypted::Plain(vec![]))),
            Opened::Plain(vec![])
        );
        assert_eq!(
            decode_decrypted(encode_decrypted(Decrypted::Plain(vec![1, 0, 1]))),
            Opened::Plain(vec![1, 0, 1])
        );
    }
}
