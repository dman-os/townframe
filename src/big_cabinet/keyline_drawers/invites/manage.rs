//! Manager review, listing, admission, rejection, and closing of drawer invites (`ListInvites` and
//! `ManageInvite`, ADR 077 sections 3 and 7).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use automerge::ChangeHash;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::Did;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::IdentityMethod;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteAdmissionView;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::invite::Invite;
use big_cabinet_core::invite::InviteAdmission;
use big_cabinet_core::invite::InviteAdmissionStatus;
use big_cabinet_core::invite::InviteBid;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteAdmissionStatus;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteRecordStatus;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::profile::Profile;
use big_hive::Plan;
use big_hive::Principal;
use big_hive::coordinator::PlanError;
use big_hive::document::Rejected;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::InviteHostError;
use super::doc_ops::edit_hydrated;
use super::doc_ops::read_all_datums;
use super::doc_ops::read_datum;
use super::doc_ops::read_hydrated;
use super::doc_ops::write_datum;
use super::usher::DiscoveredBid;
use crate::hive::Founding;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::Change;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::signed;

fn decode_admitted_bid(
    bid: &InviteBid,
) -> Result<(Identifier, ContactCard, Vec<Vec<u8>>), InviteHostError> {
    let card_bytes = decode_b64url(&bid.device_card)
        .map_err(|e| InviteHostError::Failed(format!("bid device_card: {e}")))?;
    let device_card = ContactCard::from_bytes(&card_bytes)
        .map_err(|e| InviteHostError::Failed(format!("bid contact card: {e}")))?;
    let proof: Vec<Vec<u8>> = bid
        .proof
        .iter()
        .map(|item| decode_b64url(item))
        .collect::<Result<_, _>>()
        .map_err(|e| InviteHostError::Failed(format!("bid proof: {e}")))?;
    let group_id = Identifier::from_bytes(bid.offered_group.0)
        .map_err(|_| InviteHostError::Failed("invalid offered_group key".into()))?;
    Ok((group_id, device_card, proof))
}

fn admission_slot(invite_drawer: DrawerId, invite_realm: DrawerId) -> String {
    format!("{invite_drawer}:{invite_realm}")
}

async fn commit_admission(
    open: &OpenDrawer,
    role: KnownInviteGrantRole,
    heads: Vec<ChangeHash>,
    expires_at: Option<Timestamp>,
    mut admission: InviteAdmission,
) -> Result<(), HostError> {
    let device = open.acting().device;
    let steward = open.acting().steward;
    let who = Identifier::from_bytes(admission.offered_group.0).expect("validated bid proxy");
    let (mut batch, role) = open.prepare_grant(who, role).await?;
    // Found the placeholder ourselves, never grant Edit over a bidder-supplied ID.
    // The drawer root, curator attestation and direct grant make it reachable
    // immediately and editable even while the admitting manager is offline.
    let reservation = open.hive().reserve_doc();
    let profile = crate::hive::doc_id(reservation.id());
    let details = Profile {
        display_name: admission.display_name.clone(),
        extra: Default::default(),
    };
    let mut values = vec![(
        DatumKey::from_text(Profile::ID, "main").unwrap(),
        serde_json::to_value(details).unwrap(),
    )];
    if let Some(did) = &admission.did_claim {
        let identity = Identity {
            method: IdentityMethod::Did(Did {
                did: did.clone(),
                proof: None,
                extra: Default::default(),
            }),
            also_known_as: Vec::new(),
            extra: Default::default(),
        };
        values.push((
            DatumKey::from_text(Identity::ID, "main").unwrap(),
            serde_json::to_value(identity).unwrap(),
        ));
    }
    let history = signed::stage(open.hive(), device, &profile, values)
        .await
        .map_err(InviteHostError::Failed)?;
    let drawer =
        Identifier::from_bytes(open.reference().drawer.node().0).expect("valid drawer key");
    let founding = Founding::new()
        .rooted(vec![(Principal::Id(drawer), Power::Edit)])
        .with_history(history)
        .reserved(&reservation);
    let mut plan = Plan::<_, InviteHostError>::new(open.hive());
    let document = plan
        .found(steward, founding.into_new_doc())
        .map_err(|e| InviteHostError::Failed(format!("profile founding: {e}")))?;
    batch
        .add(who, document, Power::Edit)
        .add(drawer, document, Power::Relay);
    admission.profile_doc = Some(profile.clone());
    let reference = |tag| {
        DatumReference::new(
            ReferenceDocId::Concrete(profile.clone()),
            DatumKey::from_text(tag, "main").unwrap(),
        )
    };
    open.record_change(
        &mut plan,
        who,
        Change::Admission {
            role,
            profile: reference(Profile::ID),
            identity: admission
                .did_claim
                .as_ref()
                .map(|_| reference(Identity::ID)),
        },
    )
    .await?;
    plan.memberships(steward, batch);
    if let Some(expiry) = expires_at {
        // Proof import, signing and the plan itself may run past the deadline.
        // Check again inside the commit transaction, rolling back every write.
        plan.with_rows(move |_| {
            Box::pin(async move {
                if Timestamp::now() >= expiry {
                    Err(InviteHostError::Expired)
                } else {
                    Ok(())
                }
            })
        });
    }
    commit_decision(open, plan, steward, heads, admission).await
}

/// A rejection racing an admission must not erase the only manager record
/// naming the direct placeholder grant that removal will have to revoke.
async fn commit_decision(
    open: &OpenDrawer,
    mut plan: Plan<sqlite_rs::Database, InviteHostError>,
    writer: keyhive_core::principal::individual::id::IndividualId,
    heads: Vec<ChangeHash>,
    mut admission: InviteAdmission,
) -> Result<(), HostError> {
    let slot = admission_slot(
        DrawerId::new(admission.invite_drawer),
        DrawerId::new(admission.invite_realm),
    );
    admission.decided_at = Some(Timestamp::now());
    let decision = (
        DatumKey::from_text(InviteAdmission::ID, &slot).unwrap(),
        serde_json::to_value(admission).unwrap(),
    );
    let (handle, edit) = signed::prepare_as(
        open.hive(),
        open.acting().device,
        writer,
        open.manager_meta_doc(),
        vec![decision],
    )
    .await
    .map_err(InviteHostError::Failed)?
    .ok_or(InviteHostError::DuplicateBid)?;
    // Compare with the original review snapshot, not the later signing snapshot.
    plan.edit(&handle, writer, edit.if_heads(heads));
    match open.hive().write_docs(plan).await {
        Ok(_) => Ok(()),
        Err(PlanError::Rows(error)) => Err(error.into()),
        Err(PlanError::Refused {
            why: Rejected::HeadsMoved { .. },
            ..
        }) => Err(InviteHostError::Failed(
            "invite state changed; refresh invites and retry admission".into(),
        )
        .into()),
        Err(error) => Err(InviteHostError::Failed(format!("admission plan: {error:?}")).into()),
    }
}

impl KeylineDrawers {
    /// List manager-visible invites, undecided incoming bids, and admission decisions for `drawer`
    /// without exposing raw custody bundles.
    pub async fn list_invites(&self, drawer: DrawerRef) -> Result<DrawerInvites, HostError> {
        let open = self.get(drawer).await?;
        open.require_manager().await?;
        let manager_meta = open.manager_meta_doc().clone();

        let records = read_hydrated(self.hive(), &manager_meta, |doc| {
            read_all_datums::<InviteRecord>(doc)
        })
        .await?
        .unwrap_or_default();
        let admissions = read_hydrated(self.hive(), &manager_meta, |doc| {
            read_all_datums::<InviteAdmission>(doc)
        })
        .await?
        .unwrap_or_default();

        let mut admissions_by_invite: BTreeMap<GroupKey, Vec<InviteAdmission>> = BTreeMap::new();
        for (_, admission) in admissions {
            admissions_by_invite
                .entry(admission.invite_drawer)
                .or_default()
                .push(admission);
        }

        let now = Timestamp::now();
        let mut views = Vec::with_capacity(records.len());
        for (_, record) in records {
            let invite_admissions = admissions_by_invite
                .remove(&record.invite_drawer)
                .unwrap_or_default();
            let decided_realms: BTreeSet<DrawerId> = invite_admissions
                .iter()
                .filter(|a| {
                    matches!(
                        a.status.known(),
                        Some(
                            KnownInviteAdmissionStatus::Admitted
                                | KnownInviteAdmissionStatus::Rejected
                        )
                    )
                })
                .map(|a| DrawerId::new(a.invite_realm))
                .collect();
            let admitted_count = invite_admissions
                .iter()
                .filter(|a| a.status.known() == Some(KnownInviteAdmissionStatus::Admitted))
                .count() as u64;

            let effective_status = if record.status.known() == Some(KnownInviteRecordStatus::Open)
                && record.expires_at.is_some_and(|exp| now >= exp)
            {
                InviteRecordStatus::Expired
            } else {
                record.status.clone()
            };

            let pending_bids = if effective_status.known() == Some(KnownInviteRecordStatus::Open) {
                let (usher, _, _) = self.import_record_custody(&record, true).await?;
                self.discover_usher_bids(usher)
                    .await?
                    .into_iter()
                    .filter(|(bid_realm, _)| !decided_realms.contains(&bid_realm.drawer))
                    .filter_map(|(invite_realm, discovered)| match discovered {
                        // A realm that roots more than one document has no reviewable bid: it is
                        // refused at admission, so listing one would misrepresent it.
                        DiscoveredBid::Ambiguous => None,
                        DiscoveredBid::Bid { doc, bid } => Some(InviteBidView {
                            invite_realm,
                            bid_doc: doc,
                            offered_group: bid.offered_group,
                            display_name: bid.display_name,
                            did_claim: bid.did_claim,
                        }),
                    })
                    .collect()
            } else {
                Vec::new()
            };

            let admission_views = invite_admissions
                .into_iter()
                .map(|a| InviteAdmissionView {
                    invite_realm: a.invite_realm_ref(),
                    bid_doc: a.bid_doc,
                    offered_group: a.offered_group,
                    profile_doc: a.profile_doc,
                    display_name: a.display_name,
                    did_claim: a.did_claim,
                    status: a.status,
                    decided_by: a.decided_by,
                    decided_at: a.decided_at,
                })
                .collect();

            views.push(InviteView {
                invite_drawer: record.invite_drawer_ref(),
                invite_doc: record.invite_doc,
                kind: record.kind,
                grant_role: record.grant_role,
                status: effective_status,
                created_by: record.created_by,
                created_at: record.created_at,
                expires_at: record.expires_at,
                admitted_count,
                pending_bids,
                admissions: admission_views,
            });
        }
        Ok(DrawerInvites { invites: views })
    }

    /// Execute a manager action (`AdmitBid`, `RejectBid`, or `Close`) on an invite of `drawer`.
    pub async fn manage_invite(
        &self,
        drawer: DrawerRef,
        action: InviteAction,
    ) -> Result<(), HostError> {
        let open = self.get(drawer).await?;
        open.require_manager().await?;
        match action {
            InviteAction::AdmitBid {
                invite_drawer,
                invite_realm,
                grant_role,
            } => {
                self.admit_invite_bid(&open, invite_drawer, invite_realm, grant_role)
                    .await
            }
            InviteAction::RejectBid {
                invite_drawer,
                invite_realm,
            } => {
                self.reject_invite_bid(&open, invite_drawer, invite_realm)
                    .await
            }
            InviteAction::Close { invite_drawer } => self.close_invite(&open, invite_drawer).await,
        }
    }

    async fn load_record(
        &self,
        open: &OpenDrawer,
        invite_drawer: DrawerId,
    ) -> Result<InviteRecord, HostError> {
        let slot = invite_drawer.to_string();
        read_hydrated(self.hive(), open.manager_meta_doc(), move |doc| {
            read_datum::<InviteRecord>(doc, &slot)
        })
        .await?
        .flatten()
        .ok_or_else(|| InviteHostError::NotFound(invite_drawer).into())
    }

    async fn admit_invite_bid(
        &self,
        open: &OpenDrawer,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        override_role: Option<KnownInviteGrantRole>,
    ) -> Result<(), HostError> {
        let slot = invite_drawer.to_string();
        let (record, admissions, heads) =
            read_hydrated(self.hive(), open.manager_meta_doc(), move |doc| {
                let Some(record) = read_datum::<InviteRecord>(doc, &slot)? else {
                    return Ok(None);
                };
                let admissions = read_all_datums::<InviteAdmission>(doc)?;
                Ok(Some((record, admissions, doc.get_heads())))
            })
            .await?
            .flatten()
            .ok_or(InviteHostError::NotFound(invite_drawer))?;
        match record.status.known() {
            Some(KnownInviteRecordStatus::Open) => {}
            Some(KnownInviteRecordStatus::Closed) => return Err(InviteHostError::Closed.into()),
            Some(KnownInviteRecordStatus::Expired) => return Err(InviteHostError::Expired.into()),
            None => {
                return Err(InviteHostError::Failed(format!(
                    "unknown invite status {}",
                    record.status.as_str()
                ))
                .into());
            }
        }
        if record.expires_at.is_some_and(|exp| Timestamp::now() >= exp) {
            return Err(InviteHostError::Expired.into());
        }

        let for_invite = admissions
            .iter()
            .map(|(_, a)| a)
            .filter(|a| a.invite_drawer == invite_drawer.node());
        if for_invite.clone().any(|a| {
            a.invite_realm == invite_realm.node()
                && matches!(
                    a.status.known(),
                    Some(
                        KnownInviteAdmissionStatus::Admitted | KnownInviteAdmissionStatus::Rejected
                    )
                )
        }) {
            return Err(InviteHostError::DuplicateBid.into());
        }
        let (usher, _, _) = self.import_record_custody(&record, true).await?;
        let (bid_realm_ref, bid_doc, bid) = match self
            .discover_usher_bids(usher)
            .await?
            .into_iter()
            .find(|(realm_ref, _)| realm_ref.drawer == invite_realm)
        {
            Some((realm_ref, DiscoveredBid::Bid { doc, bid })) => (realm_ref, doc, bid),
            Some((_, DiscoveredBid::Ambiguous)) => {
                return Err(InviteHostError::AmbiguousBid(invite_realm).into());
            }
            None => return Err(InviteHostError::NotFound(invite_realm).into()),
        };

        if admissions.iter().any(|(_, a)| {
            a.offered_group == bid.offered_group
                && a.status.known() == Some(KnownInviteAdmissionStatus::Admitted)
        }) {
            return Err(InviteHostError::DuplicateBid.into());
        }

        let (group_id, device_card, proof) = decode_admitted_bid(&bid)?;
        let device_id = Identifier::from(device_card.id());
        self.hive()
            .receive_keyhive_contact_card(open.acting().steward, &device_card)
            .await
            .map_err(|e| InviteHostError::Failed(format!("contact card ingest: {e}")))?;
        self.hive()
            .welcome_keyhive_events(open.acting().steward, group_id, device_id, &proof)
            .await
            .map_err(|e| InviteHostError::Failed(format!("welcome proof: {e}")))?;

        let role = override_role
            .or_else(|| record.grant_role.known())
            .ok_or_else(|| {
                InviteHostError::Failed(format!(
                    "unsupported invite grant role {}",
                    record.grant_role.as_str()
                ))
            })?;
        let admission = InviteAdmission {
            invite_drawer: invite_drawer.node(),
            invite_realm: bid_realm_ref.drawer.node(),
            invite_realm_descriptor: bid_realm_ref.descriptor,
            bid_doc,
            offered_group: bid.offered_group,
            profile_doc: None,
            device_card: bid.device_card,
            proof: bid.proof,
            invitee_addresses: bid.invitee_addresses,
            display_name: bid.display_name,
            did_claim: bid.did_claim,
            status: InviteAdmissionStatus::Admitted,
            decided_by: Some(open.acting().group),
            decided_at: None,
            extra: Default::default(),
        };
        commit_admission(open, role, heads, record.expires_at, admission).await?;

        // Delivery of the committed grant to the offered `D''` is an owed demand derived from the
        // admission record and grant, retried by the follow Dialer while authorized and unexpired
        // (ADR 085 §4(a)). The bidder may instead collect it later without this node returning.
        self.dialer_wake.notify_one();
        Ok(())
    }

    async fn reject_invite_bid(
        &self,
        open: &OpenDrawer,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    ) -> Result<(), HostError> {
        let record = self.load_record(open, invite_drawer).await?;
        let slot = admission_slot(invite_drawer, invite_realm);
        let (existing, heads) = read_hydrated(self.hive(), open.manager_meta_doc(), move |doc| {
            Ok((read_datum::<InviteAdmission>(doc, &slot)?, doc.get_heads()))
        })
        .await?
        .ok_or(InviteHostError::NotFound(invite_drawer))?;
        if let Some(existing) = existing
            && matches!(
                existing.status.known(),
                Some(KnownInviteAdmissionStatus::Admitted | KnownInviteAdmissionStatus::Rejected)
            )
        {
            return Err(InviteHostError::DuplicateBid.into());
        }

        let (usher, _, _) = self.import_record_custody(&record, true).await?;
        let (bid_realm_ref, bid_doc, bid) = match self
            .discover_usher_bids(usher)
            .await?
            .into_iter()
            .find(|(realm_ref, _)| realm_ref.drawer == invite_realm)
        {
            Some((realm_ref, DiscoveredBid::Bid { doc, bid })) => (realm_ref, doc, bid),
            Some((_, DiscoveredBid::Ambiguous)) => {
                return Err(InviteHostError::AmbiguousBid(invite_realm).into());
            }
            None => return Err(InviteHostError::NotFound(invite_realm).into()),
        };

        let admission = InviteAdmission {
            invite_drawer: invite_drawer.node(),
            invite_realm: bid_realm_ref.drawer.node(),
            invite_realm_descriptor: bid_realm_ref.descriptor,
            bid_doc,
            offered_group: bid.offered_group,
            profile_doc: None,
            device_card: bid.device_card,
            proof: bid.proof,
            invitee_addresses: bid.invitee_addresses,
            display_name: bid.display_name,
            did_claim: bid.did_claim,
            status: InviteAdmissionStatus::Rejected,
            decided_by: Some(open.acting().group),
            decided_at: None,
            extra: Default::default(),
        };
        commit_decision(
            open,
            Plan::new(self.hive()),
            open.acting().device,
            heads,
            admission,
        )
        .await
    }

    async fn close_invite(
        &self,
        open: &OpenDrawer,
        invite_drawer: DrawerId,
    ) -> Result<(), HostError> {
        let mut record = self.load_record(open, invite_drawer).await?;
        let (usher, owner_steward, owner_device) =
            self.import_record_custody(&record, false).await?;
        let owner_realm = Realm {
            drawer: invite_drawer,
            group: record.owner_group,
            steward: owner_steward,
            device: owner_device,
        };
        if record.status.known() != Some(KnownInviteRecordStatus::Closed) {
            let invite_open =
                OpenDrawer::open(self.hive(), owner_realm, record.invite_drawer_ref()).await?;
            let reader_id = Identifier::from_bytes(record.reader_id.0)
                .map_err(|_| InviteHostError::Failed("invalid invite reader key".into()))?;
            let Some(Some(mut bulletin)) = read_hydrated(self.hive(), &record.invite_doc, |doc| {
                read_datum::<Invite>(doc, "main")
            })
            .await?
            else {
                return Err(
                    InviteHostError::Failed("invite bulletin is not available".into()).into(),
                );
            };
            if bulletin.status != InviteDocStatus::Closed {
                bulletin.status = InviteDocStatus::Closed;
                edit_hydrated(self.hive(), &record.invite_doc, owner_device, move |tx| {
                    write_datum(tx, "main", &bulletin)
                })
                .await?;
            }
            // Retrying a partially completed close must not require a second revocation.
            let members = invite_open.role_node(RoleKind::Members)?;
            let members = Identifier::from_bytes(members.0).expect("a role is a valid key");
            if self
                .hive()
                .agent_access_on(reader_id, members)
                .await
                .is_some()
            {
                invite_open.remove_member(reader_id).await?;
            }
            record.status = InviteRecordStatus::Closed;
            let slot = invite_drawer.to_string();
            edit_hydrated(
                self.hive(),
                open.manager_meta_doc(),
                open.acting().device,
                move |tx| write_datum(tx, &slot, &record),
            )
            .await?;
        }

        for who in [usher, owner_device] {
            self.realms()
                .set_invite_individual_served(who, false)
                .await?;
            self.unserve_individual(who).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use big_cabinet_core::drawer::node::DocKind;

    use super::*;
    use crate::keyline_drawers::descriptor_doc;
    use crate::keyline_drawers::found::NewDrawer;
    use crate::keyline_drawers::found::Reserved;
    use crate::keyline_drawers::found::found_drawer;
    use crate::keyline_drawers::test_hive::people;

    fn admission(drawer: &DrawerRef, manager: Realm, bid: Realm) -> InviteAdmission {
        InviteAdmission {
            invite_drawer: drawer.drawer.node(),
            invite_realm: bid.group,
            invite_realm_descriptor: drawer.descriptor.clone(),
            bid_doc: drawer.descriptor.clone(),
            offered_group: bid.group,
            profile_doc: None,
            device_card: String::new(),
            proof: Vec::new(),
            invitee_addresses: Vec::new(),
            display_name: Some("Alice".into()),
            did_claim: Some("did:plc:alice".into()),
            status: InviteAdmissionStatus::Admitted,
            decided_by: Some(manager.group),
            decided_at: None,
            extra: Default::default(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_admission_does_not_grant_membership_or_write_a_decision() {
        let (hive, persons) = people(4).await;
        let reserved = Reserved::new(&hive);
        let owner = persons[0].founder(&reserved);
        let founded = found_drawer(
            &hive,
            reserved,
            &owner,
            NewDrawer {
                realm_default: false,
                accepts: DocKind::everything(),
            },
            descriptor_doc::stage,
        )
        .await
        .unwrap();
        let open = OpenDrawer::open(&hive, owner, founded.reference.clone())
            .await
            .unwrap();
        let manager = persons[1].invitee(&hive, owner.drawer).await;
        open.add_member_manager(Identifier::from_bytes(manager.group.0).unwrap())
            .await
            .unwrap();
        let as_manager = OpenDrawer::open(&hive, manager, founded.reference.clone())
            .await
            .unwrap();
        let make_admission = |bid| admission(&founded.reference, manager, bid);
        let first = make_admission(persons[2].invitee(&hive, owner.drawer).await);
        let second = make_admission(persons[3].invitee(&hive, owner.drawer).await);
        let first_group = Identifier::from_bytes(first.offered_group.0).unwrap();
        let second_group = Identifier::from_bytes(second.offered_group.0).unwrap();

        // Both contenders expect the same ManagerMeta snapshot. The first decision advances its
        // heads before the second tries to apply its plan.
        let heads = read_hydrated(&hive, open.manager_meta_doc(), |doc| Ok(doc.get_heads()))
            .await
            .unwrap()
            .unwrap();
        let members = Identifier::from_bytes(open.role_node(RoleKind::Members).unwrap().0).unwrap();
        let role = KnownInviteGrantRole::MemberRead;
        // An expiry discovered at commit rolls back even the freshly founded
        // placeholder, the public entry and the membership certificate.
        assert!(matches!(
            commit_admission(
                &as_manager,
                role,
                heads.clone(),
                Some(Timestamp::now()),
                second.clone()
            )
            .await,
            Err(HostError::Invite(InviteHostError::Expired))
        ));
        assert_eq!(hive.agent_access_on(second_group, members).await, None);
        commit_admission(&as_manager, role, heads.clone(), None, first.clone())
            .await
            .unwrap();
        let mut rejected = first.clone();
        rejected.status = InviteAdmissionStatus::Rejected;
        assert!(matches!(
            commit_decision(&as_manager, Plan::new(&hive), manager.device, heads.clone(), rejected).await,
            Err(HostError::Invite(InviteHostError::Failed(message))) if message.contains("retry")
        ));
        assert!(matches!(
            commit_admission(&as_manager, role, heads, None, second).await,
            Err(HostError::Invite(InviteHostError::Failed(message))) if message.contains("retry")
        ));
        let mut recorded = read_hydrated(&hive, open.manager_meta_doc(), |doc| {
            read_all_datums::<InviteAdmission>(doc)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(recorded.len(), 1);
        let (_, mut decision) = recorded.pop().unwrap();
        assert!(decision.decided_at.take().is_some());
        let profile = decision.profile_doc.take().unwrap();
        assert_eq!(decision, first);
        assert_eq!(
            hive.agent_access_on(first_group, members).await,
            Some(Power::Read)
        );
        assert_eq!(hive.agent_access_on(second_group, members).await, None);
        let entries = read_hydrated(&hive, &open.descriptor().member_list, |doc| {
            read_all_datums::<big_cabinet_core::anchoring::DrawerMember>(doc)
        })
        .await
        .unwrap()
        .unwrap();
        let (_, seat) = entries
            .iter()
            .find(|(slot, _)| slot == &first.offered_group.to_string())
            .unwrap();
        let seat = serde_json::to_value(seat).unwrap();
        assert_eq!(seat["role"], "memberRead");
        assert_eq!(
            seat["profile"],
            format!("dtxt:datum:{profile}/org.example.daybook.profile/main")
        );
        assert_eq!(
            seat["identity"],
            format!("dtxt:datum:{profile}/org.example.daybook.identity/main")
        );
        let identity = read_hydrated(&hive, &profile, |doc| read_datum::<Identity>(doc, "main"))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(identity.method, IdentityMethod::Did(did) if did.did == "did:plc:alice"));
        assert!(
            !entries
                .iter()
                .any(|(slot, _)| slot == &GroupKey(second_group.to_bytes()).to_string())
        );
        let profile_id = Identifier::from(crate::hive::document_id(&profile).unwrap());
        assert_eq!(
            hive.agent_access_on(first_group, profile_id).await,
            Some(Power::Edit)
        );
        as_manager.remove_member(first_group).await.unwrap();
        assert_eq!(hive.agent_access_on(first_group, profile_id).await, None);
        let removed = read_hydrated(&hive, &open.descriptor().member_list, move |doc| {
            read_datum::<big_cabinet_core::anchoring::DrawerMember>(
                doc,
                &first.offered_group.to_string(),
            )
        })
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert!(removed.removed_at.is_some());
        assert_eq!(
            serde_json::to_value(removed).unwrap()["profile"],
            seat["profile"]
        );
        as_manager
            .add_member(
                first_group,
                big_cabinet_core::drawer::views::MemberLevel::Read,
            )
            .await
            .unwrap();
        as_manager.remove_member(first_group).await.unwrap();
        assert_eq!(hive.agent_access_on(first_group, profile_id).await, None);
        drop((open, as_manager));
        hive.shutdown().await;
    }
}
