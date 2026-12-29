//! The profile this node presents as its own person's (ADR
//! `key-dids-and-a-referenced-profile-document`).
//!
//! There is one per node, in its own read-only drawer, founded the first time it is changed. Every
//! drawer it is presented to gets the same ticket and reads the same document, so a change of name
//! is one edit. The ticket is kept in the profile drawer's `ManagerMeta`, which its reader cannot
//! read: it holds the reader's whole individual, and a secret belongs in no SQLite row.

use big_cabinet_core::DatumKey;
use big_cabinet_core::anchoring::Did;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::IdentityMethod;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::DocAccess;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::doc_ticket::PrekeyBundleAccess;
use big_cabinet_core::drawer::service;
use big_cabinet_core::invite::encode_b64url;
use big_cabinet_core::profile::DidKey;
use big_cabinet_core::profile::DidKeyAttestation;
use big_cabinet_core::profile::IdentityScope;
use big_cabinet_core::profile::Profile;
use big_cabinet_core::profile::ProfileAttestation;
use big_cabinet_core::profile::attestation_message;
use big_cabinet_core::profile::attestation_subject;
use big_hive::PrekeyBundle;
use big_hive::Principal;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::dialer::Contact;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::InviteHostError;
use super::invites::doc_ops::edit_hydrated;
use super::invites::doc_ops::read_datum;
use super::invites::doc_ops::read_hydrated;
use super::invites::doc_ops::stage_datum;
use super::invites::doc_ops::write_datum;
use super::invites::document::node;
use super::invites::document::reference;
use super::members::OpenDrawer;
use super::realm::RealmError;
use super::realm::invites::OwnProfile;
use super::titles::DrawerText;
use crate::hive::Founding;

#[cfg(test)]
#[path = "own_profile_tests.rs"]
mod tests;

/// What a node presents beside a proxy. Its ticket names no nodes until it is written somewhere, with
/// [`ticket_at`].
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PresentedProfile {
    pub ticket: DocTicket,
    pub nodes: Vec<NodeTicket>,
    pub identity: Identity,
}

/// The slot of the `index`th node of the ticket at `slot`.
pub(super) fn node_slot(slot: &str, index: usize) -> String {
    format!("{slot}:{index}")
}

/// `ticket` as it is written at `slot`, with its `nodes` nodes beside it in the same document.
pub(super) fn ticket_at(slot: &str, ticket: DocTicket, nodes: usize) -> DocTicket {
    let via = (0..nodes)
        .map(|index| reference::<NodeTicket>(&node_slot(slot, index)))
        .collect();
    DocTicket { via, ..ticket }
}

/// The datums that keep a presented profile at `slot` of a document, with whom it is said to be.
pub(super) fn ticket_datums(
    slot: &str,
    ticket: DocTicket,
    nodes: &[NodeTicket],
    identity: Option<&Identity>,
) -> Vec<(DatumKey, serde_json::Value)> {
    fn datum<T: DatumMember + serde::Serialize>(
        slot: &str,
        value: &T,
    ) -> (DatumKey, serde_json::Value) {
        (
            DatumKey::from_text(T::ID, slot).expect("a ticket's slots are well formed"),
            serde_json::to_value(value).expect("a datum serializes"),
        )
    }
    let ticket = ticket_at(slot, ticket, nodes.len());
    let nodes = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| datum(&node_slot(slot, index), node));
    std::iter::once(datum(slot, &ticket))
        .chain(nodes)
        .chain(identity.map(|identity| datum(slot, identity)))
        .collect()
}

fn did_of(person: IndividualId) -> DidKey {
    DidKey::new(Identifier::from(person).to_bytes()).expect("an individual is an Ed25519 key")
}

fn failed(error: impl std::fmt::Display) -> HostError {
    InviteHostError::Failed(error.to_string()).into()
}

impl KeylineDrawers {
    /// This node's own profile, or `None` before the first [`Self::change_own_profile`].
    pub async fn own_profile(&self) -> Result<Option<service::OwnProfile>, HostError> {
        let Some(own) = self.realms().own_profile().await? else {
            return Ok(None);
        };
        let text = read_hydrated(self.hive(), &own.doc, |doc| Ok(DrawerText::read(doc)))
            .await?
            .ok_or_else(|| failed("this node's own profile is unreadable"))?;
        Ok(Some(service::OwnProfile {
            did: did_of(own.person).to_string(),
            doc: own.doc,
            display_name: text.title,
            description: text.description,
        }))
    }

    /// Change how this node's person is named and described, founding the profile the first time.
    pub async fn change_own_profile(
        &self,
        change: DrawerText,
    ) -> Result<service::OwnProfile, HostError> {
        {
            let _founding = self
                .own_profile
                .acquire()
                .await
                .expect("the semaphore is never closed");
            match self.realms().own_profile().await? {
                None => self.found_own_profile(change).await?,
                Some(own) if change != DrawerText::default() => {
                    let device = self.open_own_profile(&own).await?.acting().device;
                    edit_hydrated(self.hive(), &own.doc, device, move |tx| change.write(tx))
                        .await?;
                }
                Some(_) => {}
            }
        }
        Ok(self
            .own_profile()
            .await?
            .expect("it was founded above, and nothing removes it"))
    }

    async fn found_own_profile(&self, text: DrawerText) -> Result<(), HostError> {
        let hive = self.hive();
        let realms = self.realms();
        let person = realms.mint_invite_individual(hive, false).await?;
        let steward = realms.mint_invite_individual(hive, false).await?;
        // Served across restarts: it answers whoever holds a ticket.
        let device = realms.mint_invite_individual(hive, true).await?;
        let reader = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let open = self
            .found_temporary(steward, device, &reader.contact_card())
            .await?;
        realms.remember_founder(*open.acting()).await?;

        let reservation = hive.reserve_doc();
        let doc = crate::hive::doc_id(reservation.id());
        let did = did_of(person);
        let signature = realms
            .sign(person, &attestation_message(&did, &doc))
            .await
            .map_err(|_| RealmError::Unavailable)?;
        let profile = Profile {
            display_name: None,
            attestation: Some(ProfileAttestation::DidKey(DidKeyAttestation {
                did: did.to_string(),
                subject: attestation_subject(&doc),
                signature: encode_b64url(&signature),
                extra: Default::default(),
            })),
            extra: Default::default(),
        };
        let drawer = Identifier::from_bytes(open.reference().drawer.node().0)
            .expect("a founded drawer is a key");
        // The first name is founded with the profile, so nobody can fetch one without the other.
        let mut history = stage_datum("main", &profile).map_err(failed)?;
        let mut tx = history.transaction();
        text.write(&mut tx).map_err(failed)?;
        tx.commit();
        let document = Founding::new()
            .rooted(vec![(Principal::Id(drawer), Power::Edit)])
            .with_history(history)
            .reserved(&reservation)
            .found(hive, device)
            .await?;
        open.attest(document).await?;

        let ticket = DocTicket {
            drawer: open.reference().drawer,
            descriptor: Some(open.reference().descriptor.clone()),
            doc: doc.clone(),
            access: DocAccess::PrekeyBundle(PrekeyBundleAccess {
                bundle: encode_b64url(reader.to_bytes().as_slice()),
                extra: Default::default(),
            }),
            // The nodes that serve it depend on whom it is presented to.
            via: Vec::new(),
            extra: Default::default(),
        };
        edit_hydrated(hive, open.manager_meta_doc(), device, move |tx| {
            write_datum(tx, "main", &ticket)
        })
        .await?;
        // Last, so that a node that stops before this founds another rather than keeping half of one.
        realms
            .put_own_profile(&OwnProfile {
                person,
                drawer: open.reference().clone(),
                doc,
            })
            .await?;
        Ok(())
    }

    async fn open_own_profile(&self, own: &OwnProfile) -> Result<OpenDrawer, HostError> {
        let founder = self
            .realms()
            .founder(own.drawer.drawer)
            .await?
            .expect("the profile's row refers to its founder");
        self.register_steward(founder.steward);
        Ok(OpenDrawer::open(self.hive(), founder, own.drawer.clone()).await?)
    }

    /// This node's profile as `scope` is shown it, signed for its proxy.
    ///
    /// `host` is the node that keeps an invite's bids until they expire, for a bidder that is not
    /// reachable or will not stay: it then keeps the profile's drawer as well. Without one this
    /// node serves it.
    pub(super) async fn present_own_profile(
        self: &std::sync::Arc<Self>,
        scope: IdentityScope,
        host: Option<(Contact, Timestamp)>,
    ) -> Result<PresentedProfile, HostError> {
        let own = self
            .realms()
            .own_profile()
            .await?
            .ok_or_else(|| failed("this node has no profile to present"))?;
        let open = self.open_own_profile(&own).await?;
        let ticket = read_hydrated(self.hive(), open.manager_meta_doc(), |doc| {
            read_datum::<DocTicket>(doc, "main")
        })
        .await?
        .flatten()
        .expect("the ticket is written before the profile is remembered");
        let served = match host {
            Some((host, expires)) => {
                let agreement = self
                    .host_temporary(*open.acting(), open.reference(), &host, expires)
                    .await?;
                let card = self.link_card(agreement, expires).await?;
                Some(node(&card, &host.addresses))
            }
            None => {
                let addresses = self.invite_net().local_addresses().await;
                let card = self
                    .hive()
                    .local_keyhive_contact_card(open.acting().device)
                    .await;
                // A node nobody can dial names none, and the profile stays unavailable.
                (!addresses.is_empty()).then(|| node(&card.to_bytes(), &addresses))
            }
        };
        let did = did_of(own.person);
        let proof = self
            .realms()
            .sign(own.person, &scope.message(&did))
            .await
            .map_err(|_| RealmError::Unavailable)?;
        Ok(PresentedProfile {
            ticket,
            nodes: served.into_iter().collect(),
            identity: Identity {
                method: IdentityMethod::Did(Did {
                    did: did.to_string(),
                    proof: Some(encode_b64url(&proof)),
                    extra: Default::default(),
                }),
                also_known_as: Vec::new(),
                extra: Default::default(),
            },
        })
    }
}
