//! What a plan's membership batch is on the wire between the facade and the keyhive driver's run:
//! the steps of a [`Batch`] (a group to found, a grant, a revocation), the principals and
//! resources they name, and the byte form the Keyhive boundary machine carries them in without
//! looking inside. A group a step founds is named by a [`GroupRef`], the position of its founding
//! among the steps, which later steps name it by. The byte form is the count of documents and each
//! one's founding, then the steps in order, each a tag and its operands, then the count of groups
//! founded under a reserved identity and, for each, its step's position and the key's 32 bytes.

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::DOCUMENT;
use super::FoundKind;
use super::Founding;
use super::GROUP;
use super::Reader;
use super::Roots;

/// A group a [`Batch`] founds, named by the position of its founding among the batch's steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupRef(pub(crate) usize);

/// A principal a step of a batch names: one that exists, or a group an earlier step founds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Principal {
    Id(Identifier),
    Founded(GroupRef),
}

impl<I: Into<Identifier>> From<I> for Principal {
    fn from(id: I) -> Self {
        Principal::Id(id.into())
    }
}

impl Principal {
    pub(super) fn encode_into(self, out: &mut Vec<u8>) {
        match self {
            Principal::Id(id) => {
                out.push(PRINCIPAL_ID);
                out.extend_from_slice(&id.to_bytes());
            }
            Principal::Founded(GroupRef(at)) => {
                out.push(PRINCIPAL_FOUNDED);
                out.extend_from_slice(
                    &u32::try_from(at)
                        .expect("a batch has fewer than 2^32 steps")
                        .to_le_bytes(),
                );
            }
        }
    }

    pub(super) fn decode_from(reader: &mut Reader<'_>) -> Self {
        match reader.byte() {
            PRINCIPAL_ID => Principal::Id(reader.identifier()),
            PRINCIPAL_FOUNDED => Principal::Founded(GroupRef(reader.count())),
            other => panic!("a payload has a principal tag, not {other}"),
        }
    }
}

impl From<GroupRef> for Principal {
    fn from(group: GroupRef) -> Self {
        Principal::Founded(group)
    }
}

/// The group or document a step of a batch changes the members of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Doc(DocumentId),
    Group(GroupId),
    Founded(GroupRef),
}

impl From<DocumentId> for Resource {
    fn from(doc: DocumentId) -> Self {
        Resource::Doc(doc)
    }
}

impl From<GroupId> for Resource {
    fn from(group: GroupId) -> Self {
        Resource::Group(group)
    }
}

impl From<GroupRef> for Resource {
    fn from(group: GroupRef) -> Self {
        Resource::Founded(group)
    }
}

/// One step of a [`Batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BatchStep {
    /// Found a group with these roots.
    FoundGroup(Roots),
    Add {
        who: Principal,
        resource: Resource,
        can: Power,
    },
    Revoke {
        who: Principal,
        resource: Resource,
        retain_others: bool,
    },
}

/// What a plan's locked run does to keyhive, in this order: found the groups its steps name,
/// found the documents, in order, then apply every membership change as one keyhive batch
/// (one reconciliation of the documents' readers, not one per change). The steps keep the order
/// the caller wrote them in, and a refusal names a step by its position.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Batch {
    /// The documents the plan founds, in the order they are founded, each with the kind it is
    /// founded as.
    pub documents: Vec<(FoundKind, Founding)>,
    pub steps: Vec<BatchStep>,
    /// The signing key each group founding step reserved its identity with, by the step's
    /// position: the group's id is the key's verifying key. A founding step not named here
    /// founds under a fresh key.
    pub reserved: std::collections::BTreeMap<usize, [u8; 32]>,
}

const STEP_FOUND: u8 = 1;
const STEP_ADD: u8 = 2;
const STEP_REVOKE: u8 = 3;
const PRINCIPAL_ID: u8 = 0;
const PRINCIPAL_FOUNDED: u8 = 1;

impl Batch {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let index = |out: &mut Vec<u8>, at: usize| {
            out.extend_from_slice(
                &u32::try_from(at)
                    .expect("a batch has fewer than 2^32 steps")
                    .to_le_bytes(),
            );
        };
        index(&mut out, self.documents.len());
        for (kind, founding) in &self.documents {
            founding.encode_into(*kind, &mut out);
        }
        index(&mut out, self.steps.len());
        for step in &self.steps {
            let principal = |out: &mut Vec<u8>, who: Principal| who.encode_into(out);
            let resource = |out: &mut Vec<u8>, resource: Resource| match resource {
                Resource::Doc(doc) => {
                    out.push(DOCUMENT);
                    out.extend_from_slice(&doc.to_bytes());
                }
                Resource::Group(group) => {
                    out.push(GROUP);
                    out.extend_from_slice(&group.to_bytes());
                }
                Resource::Founded(GroupRef(at)) => {
                    out.push(b'F');
                    index(out, at);
                }
            };
            match step {
                BatchStep::FoundGroup(roots) => {
                    out.push(STEP_FOUND);
                    roots.encode_into(&mut out);
                }
                BatchStep::Add {
                    who,
                    resource: on,
                    can,
                } => {
                    out.push(STEP_ADD);
                    principal(&mut out, *who);
                    resource(&mut out, *on);
                    out.push(*can as u8);
                }
                BatchStep::Revoke {
                    who,
                    resource: on,
                    retain_others,
                } => {
                    out.push(STEP_REVOKE);
                    principal(&mut out, *who);
                    resource(&mut out, *on);
                    out.push(u8::from(*retain_others));
                }
            }
        }
        index(&mut out, self.reserved.len());
        for (at, key) in &self.reserved {
            index(&mut out, *at);
            out.extend_from_slice(key);
        }
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Self {
        let mut reader = Reader::new(bytes);
        let documents = (0..reader.count())
            .map(|_| Founding::decode_from(&mut reader))
            .collect();
        let steps = (0..reader.count())
            .map(|_| {
                let principal = |reader: &mut Reader<'_>| Principal::decode_from(reader);
                let resource = |reader: &mut Reader<'_>| match reader.byte() {
                    DOCUMENT => Resource::Doc(DocumentId::from(reader.identifier())),
                    GROUP => Resource::Group(GroupId::from(reader.identifier())),
                    b'F' => Resource::Founded(GroupRef(reader.count())),
                    other => panic!("a batch payload has a resource tag, not {other}"),
                };
                match reader.byte() {
                    STEP_FOUND => BatchStep::FoundGroup(Roots::decode_from(&mut reader)),
                    STEP_ADD => BatchStep::Add {
                        who: principal(&mut reader),
                        resource: resource(&mut reader),
                        can: reader.power(),
                    },
                    STEP_REVOKE => BatchStep::Revoke {
                        who: principal(&mut reader),
                        resource: resource(&mut reader),
                        retain_others: reader.byte() != 0,
                    },
                    other => panic!("a batch payload has a step tag, not {other}"),
                }
            })
            .collect();
        let reserved = (0..reader.count())
            .map(|_| {
                let at = reader.count();
                let key: [u8; 32] = reader.take(32).try_into().expect("32 bytes");
                (at, key)
            })
            .collect();
        reader.finish();
        Self {
            documents,
            steps,
            reserved,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> Identifier {
        Identifier::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[byte; 32])
                .verifying_key()
                .to_bytes(),
        )
        .expect("a verifying key is an identifier")
    }

    #[test]
    fn a_batch_survives_the_byte_form() {
        let batch = Batch {
            documents: vec![
                (
                    FoundKind::Document {
                        reserved: Some([4; 32]),
                    },
                    Founding {
                        roots: Roots::Explicit(vec![
                            (id(1).into(), Power::Edit),
                            (GroupRef(0).into(), Power::Read),
                        ]),
                        members: vec![(id(2), Power::Read)],
                    },
                ),
                (
                    FoundKind::Document { reserved: None },
                    Founding {
                        roots: Roots::Admins(vec![]),
                        members: vec![],
                    },
                ),
            ],
            steps: vec![
                BatchStep::FoundGroup(Roots::Admins(vec![id(3).into()])),
                BatchStep::Add {
                    who: Principal::Founded(GroupRef(0)),
                    resource: Resource::Doc(DocumentId::from(id(5))),
                    can: Power::Edit,
                },
                BatchStep::Add {
                    who: Principal::Id(id(6)),
                    resource: Resource::Founded(GroupRef(0)),
                    can: Power::Read,
                },
                BatchStep::Revoke {
                    who: Principal::Id(id(7)),
                    resource: Resource::Group(GroupId::from(id(8))),
                    retain_others: true,
                },
            ],
            reserved: std::collections::BTreeMap::from([(0, [5; 32])]),
        };
        assert_eq!(Batch::decode(&batch.encode()), batch);
        let empty = Batch::default();
        assert_eq!(Batch::decode(&empty.encode()), empty);
    }
}
