//! The byte forms of the two locked operations. The [Keyhive boundary](crate::keyhive_boundary)
//! machine carries a [`LockedOp`](crate::keyhive_boundary::LockedOp)'s payload as bytes it never
//! looks inside; this module is how the [handle](super::Handle) writes them and the driver reads
//! them back. Both ends are this crate, so a payload that does not decode is a bug and panics.
//!
//! - **Ingest** is the keyhive events back to back, each in keyhive's own self-delimiting frame
//!   ([`StaticEvent`]'s encoding).
//! - **Membership** is a tag, the principal, the resource and then the power or the retain flag:
//!   `1 ‖ who(32) ‖ kind(1) ‖ resource(32) ‖ power(1)` for an add, and
//!   `2 ‖ who(32) ‖ kind(1) ‖ resource(32) ‖ retain(1)` for a revocation, where `kind` is `G` for
//!   a group and `D` for a document.

use keyhive_codec::traits::Encode;
use keyhive_codec::traits::StreamDecode;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Ref;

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
}
