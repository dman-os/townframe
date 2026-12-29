//! Manager review, listing, admission, rejection, and closing of drawer invites (`ListInvites` and
//! `ManageInvite`, ADR 077 sections 3 and 7).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use automerge::ChangeHash;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteAdmissionView;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::invite::Invite;
use big_cabinet_core::invite::InviteAdmission;
use big_cabinet_core::invite::InviteAdmissionStatus;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteKind;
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

enum Decision {
    Admit(Option<KnownInviteGrantRole>),
    Reject,
}

fn decode_admitted_bid(
    bid: &InviteAdmission,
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
    details: &Profile,
    identity: Option<&Identity>,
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
    let mut values = vec![(
        DatumKey::from_text(Profile::ID, "main").unwrap(),
        serde_json::to_value(details).unwrap(),
    )];
    if let Some(identity) = identity {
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
            identity: identity.map(|_| reference(Identity::ID)),
        },
    )
    .await?;
    plan.memberships(steward, batch);
    commit_decision(open, plan, steward, heads, expires_at, admission).await
}

/// A rejection racing an admission must not erase the only manager record
/// naming the direct placeholder grant that removal will have to revoke.
async fn commit_decision(
    open: &OpenDrawer,
    mut plan: Plan<sqlite_rs::Database, InviteHostError>,
    writer: keyhive_core::principal::individual::id::IndividualId,
    heads: Vec<ChangeHash>,
    expires_at: Option<Timestamp>,
    mut admission: InviteAdmission,
) -> Result<(), HostError> {
    if let Some(expiry) = expires_at {
        // Proof import, signing and the plan itself may run past either deadline.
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
    pub async fn list_invites(&self, drawer: DrawerId) -> Result<DrawerInvites, HostError> {
        let open = self.open_drawer(drawer).await?;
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
                self.discover_usher_bids(usher, record.expires_at)
                    .await?
                    .into_iter()
                    .filter(|(bid_realm, _)| !decided_realms.contains(&bid_realm.drawer))
                    .filter_map(|(invite_realm, discovered)| match discovered {
                        // A realm that roots more than one document has no reviewable bid: it is
                        // refused at admission, so listing one would misrepresent it.
                        DiscoveredBid::Ambiguous => None,
                        DiscoveredBid::Bid { bid, .. } if bid.expired() => None,
                        DiscoveredBid::Bid { doc, bid } => Some(InviteBidView {
                            invite_realm: invite_realm.drawer,
                            bid_doc: doc,
                            offered_group: bid.offered_group,
                            display_name: bid.profile.display_name,
                            identity: bid.identity,
                        }),
                    })
                    .collect()
            } else {
                Vec::new()
            };

            let admission_views = invite_admissions
                .into_iter()
                .map(|a| InviteAdmissionView {
                    invite_realm: DrawerId::new(a.invite_realm),
                    bid_doc: a.bid_doc,
                    offered_group: a.offered_group,
                    profile_doc: a.profile_doc,
                    display_name: a.display_name,
                    status: a.status,
                    decided_by: a.decided_by,
                    decided_at: a.decided_at,
                })
                .collect();

            views.push(InviteView {
                invite_drawer: DrawerId::new(record.invite_drawer),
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
        drawer: DrawerId,
        action: InviteAction,
    ) -> Result<(), HostError> {
        let open = self.open_drawer(drawer).await?;
        open.require_manager().await?;
        let (invite_drawer, invite_realm, decision) = match action {
            InviteAction::AdmitBid {
                invite_drawer,
                invite_realm,
                grant_role,
            } => (invite_drawer, invite_realm, Decision::Admit(grant_role)),
            InviteAction::RejectBid {
                invite_drawer,
                invite_realm,
            } => (invite_drawer, invite_realm, Decision::Reject),
            InviteAction::Close { invite_drawer } => {
                return self.close_invite(&open, invite_drawer).await;
            }
        };
        self.decide_invite_bid(&open, invite_drawer, invite_realm, decision)
            .await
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

    async fn decide_invite_bid(
        &self,
        open: &OpenDrawer,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        decision: Decision,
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
        if record.kind != InviteKind::DrawerInvite {
            return Err(InviteHostError::Failed("unsupported invite kind".into()).into());
        }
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

        if admissions.iter().any(|(_, a)| {
            a.invite_drawer == invite_drawer.node()
                && a.invite_realm == invite_realm.node()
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
            .discover_usher_bids(usher, record.expires_at)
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

        if bid.expired() {
            return Err(InviteHostError::Expired.into());
        }
        let admission = InviteAdmission {
            invite_drawer: invite_drawer.node(),
            invite_realm: bid_realm_ref.drawer.node(),
            invite_realm_descriptor: bid_realm_ref.descriptor,
            bid_doc,
            offered_group: bid.offered_group,
            profile_doc: None,
            device_card: bid.device_card,
            proof: bid.proof,
            display_name: bid.profile.display_name.clone(),
            status: match decision {
                Decision::Admit(_) => InviteAdmissionStatus::Admitted,
                Decision::Reject => InviteAdmissionStatus::Rejected,
            },
            decided_by: Some(open.acting().group),
            decided_at: None,
            extra: Default::default(),
        };
        let Decision::Admit(override_role) = decision else {
            return commit_decision(
                open,
                Plan::new(self.hive()),
                open.acting().device,
                heads,
                bid.expires_at,
                admission,
            )
            .await;
        };
        if admissions.iter().any(|(_, a)| {
            a.offered_group == admission.offered_group
                && a.status.known() == Some(KnownInviteAdmissionStatus::Admitted)
        }) {
            return Err(InviteHostError::DuplicateBid.into());
        }
        let (group_id, device_card, proof) = decode_admitted_bid(&admission)?;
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
        commit_admission(
            open,
            role,
            heads,
            bid.expires_at,
            admission,
            &bid.profile,
            bid.identity.as_ref(),
        )
        .await?;

        // Delivery of the committed grant to the offered `D''` is an owed demand derived from the
        // admission record and grant, retried by the follow Dialer while authorized and unexpired
        // (ADR 085 §4(a)). The bidder may instead collect it later without this node returning.
        self.dialer_wake.notify_one();
        Ok(())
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
#[path = "manage_tests.rs"]
mod tests;
