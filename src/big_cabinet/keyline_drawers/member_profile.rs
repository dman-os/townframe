//! What a drawer keeps to say who a member is (ADR `key-dids-and-a-referenced-profile-document`).
//!
//! There are two parts. A document of the drawer holds the member's name, for everybody in it. If
//! the member presented a profile, the drawer's `ManagerMeta` holds the ticket to it and the proof
//! that it is theirs: a ticket carries its reader's signing key, so only managers may have it.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::DrawerMember;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::PresentedAs;
use big_cabinet_core::profile::IdentityScope;
use big_cabinet_core::profile::Profile;
use big_cabinet_core::text::TITLE;
use big_cabinet_core::text::TextDatum;
use big_hive::Plan;
use big_hive::Principal;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use serde_json::Value;

use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::InviteHostError;
use super::invites::default_expiry;
use super::invites::doc_ops::read_datum;
use super::invites::doc_ops::read_hydrated;
use super::members::Change;
use super::members::OpenDrawer;
use super::own_profile::node_slot;
use super::own_profile::ticket_datums;
use super::signed;
use crate::hive::Founding;

fn key<T: DatumMember>(slot: &str) -> DatumKey {
    DatumKey::from_text(T::ID, slot).expect("a profile's slots are well formed")
}

/// The `T` of the member document `doc`.
pub(super) fn reference<T: DatumMember>(doc: &DocId) -> DatumReference {
    DatumReference::new(ReferenceDocId::Concrete(doc.clone()), key::<T>("main"))
}

/// What a member document says: the datums it has, and the ones it must not have. The name is its
/// title as well, so that it reads as something wherever the drawer's documents are listed.
fn datums(
    profile: Profile,
    identity: Option<&Identity>,
) -> (Vec<(DatumKey, Value)>, BTreeSet<DatumKey>) {
    let json = |value: Result<Value, _>| value.expect("a datum serializes");
    let title = profile.display_name.clone().map(TextDatum::plain);
    let mut set = vec![(key::<Profile>("main"), json(serde_json::to_value(profile)))];
    let mut remove = BTreeSet::new();
    for (key, value) in [
        (key::<TextDatum>(TITLE), title.map(serde_json::to_value)),
        (key::<Identity>("main"), identity.map(serde_json::to_value)),
    ] {
        match value {
            Some(value) => set.push((key, json(value))),
            None => {
                remove.insert(key);
            }
        }
    }
    (set, remove)
}

/// Found a member document in `plan`, owned and listed by the drawer. We found it ourselves and
/// never take one a bidder names, so nobody is granted anything over a document of theirs. The
/// steward writes the entry, because the plans this is part of also change memberships, and a batch
/// has one writer.
pub(super) async fn found<E: Send + 'static>(
    open: &OpenDrawer,
    plan: &mut Plan<sqlite_rs::Database, E>,
    profile: Profile,
    identity: Option<&Identity>,
) -> Result<(DocId, DocumentId), HostError> {
    let reservation = open.hive().reserve_doc();
    let doc = crate::hive::doc_id(reservation.id());
    let history = signed::stage(
        open.hive(),
        open.acting().device,
        &doc,
        datums(profile, identity).0,
    )
    .await
    .map_err(InviteHostError::Failed)?;
    let drawer =
        Identifier::from_bytes(open.reference().drawer.node().0).expect("valid drawer key");
    let founding = Founding::new()
        .rooted(vec![(Principal::Id(drawer), Power::Edit)])
        .with_history(history)
        .reserved(&reservation);
    let steward = open.acting().steward;
    let document = plan
        .found(steward, founding.into_new_doc())
        .map_err(|error| InviteHostError::Failed(format!("profile founding: {error}")))?;
    let roster = crate::hive::doc_id(open.verified_roster_source().await?);
    let entry = serde_json::to_value(DrawerDocEntry::listed()).expect("a datum serializes");
    let (handle, listing) = signed::prepare_as(
        open.hive(),
        open.acting().device,
        steward,
        &roster,
        vec![(key::<DrawerDocEntry>(&doc.to_string()), entry)],
        BTreeSet::new(),
    )
    .await
    .map_err(InviteHostError::Failed)?
    .expect("a document being founded is not listed yet");
    plan.edit(&handle, steward, listing);
    Ok((doc, document))
}

impl KeylineDrawers {
    /// Show `drawer`, which this node manages, who its person is.
    ///
    /// Everything is in one plan, so the name that members read and the profile that managers check
    /// change together.
    pub async fn present_profile(
        self: &Arc<Self>,
        drawer: DrawerId,
        present: PresentedAs,
    ) -> Result<(), HostError> {
        let open = self.open_drawer(drawer).await?;
        open.require_manager().await?;
        let acting = *open.acting();
        let proxy = acting.group;
        let slot = proxy.to_string();

        let row = {
            let slot = slot.clone();
            read_hydrated(self.hive(), open.member_list_doc(), move |doc| {
                read_datum::<DrawerMember>(doc, &slot)
            })
            .await?
            .flatten()
            .ok_or_else(|| {
                InviteHostError::Failed("this node is not in the drawer's member list yet".into())
            })?
        };
        let (name, presented) = match present {
            PresentedAs::OwnProfile => {
                let scope = IdentityScope::Member { drawer, proxy };
                let host = self.default_host()?.map(|host| (host, default_expiry()));
                let presented = self.present_own_profile(scope, host).await?;
                let own = self.own_profile().await?.expect("it was just presented");
                (own.display_name, Some(presented))
            }
            PresentedAs::Stated { display_name } => (Some(display_name), None),
            PresentedAs::Nobody => (None, None),
        };
        let identity = presented.as_ref().map(|presented| &presented.identity);

        let steward = acting.steward;
        let mut plan = Plan::new(open.hive());
        let edit = async |plan: &mut Plan<_, _>, doc: &DocId, set, remove| {
            let prepared =
                signed::prepare_as(open.hive(), acting.device, steward, doc, set, remove)
                    .await
                    .map_err(InviteHostError::Failed)?;
            if let Some((handle, edit)) = prepared {
                plan.edit(&handle, steward, edit);
            }
            Ok::<_, HostError>(())
        };

        let profile = Profile {
            display_name: name,
            attestation: None,
            extra: Default::default(),
        };
        let doc = match row.profile.as_ref().map(DatumReference::document) {
            Some(ReferenceDocId::Concrete(doc)) => {
                let (set, remove) = datums(profile, identity);
                edit(&mut plan, doc, set, remove).await?;
                doc.clone()
            }
            // There is nothing to take back: a presented profile always has its document.
            _ if profile.display_name.is_none() && identity.is_none() => return Ok(()),
            _ => {
                let (doc, _) = found(&open, &mut plan, profile, identity).await?;
                doc
            }
        };
        open.record_change(
            &mut plan,
            Identifier::from_bytes(proxy.0).expect("a proxy is a valid key"),
            Change::Presented {
                role: row.role,
                profile: reference::<Profile>(&doc),
                identity: identity.map(|_| reference::<Identity>(&doc)),
            },
        )
        .await?;

        let nodes = {
            let slot = slot.clone();
            read_hydrated(self.hive(), open.manager_meta_doc(), move |doc| {
                read_datum::<DocTicket>(doc, &slot)
            })
            .await?
            .flatten()
            .map_or(0, |ticket| ticket.via.len())
        };
        let set = presented.map_or_else(Vec::new, |presented| {
            ticket_datums(
                &slot,
                presented.ticket,
                &presented.nodes,
                Some(&presented.identity),
            )
        });
        let mut remove: BTreeSet<_> = [key::<DocTicket>(&slot), key::<Identity>(&slot)]
            .into_iter()
            .chain((0..nodes).map(|index| key::<NodeTicket>(&node_slot(&slot, index))))
            .collect();
        for (key, _) in &set {
            remove.remove(key);
        }
        edit(&mut plan, open.manager_meta_doc(), set, remove).await?;

        open.hive()
            .write_docs(plan)
            .await
            .map_err(super::members::DrawerError::from)?;
        Ok(())
    }
}
