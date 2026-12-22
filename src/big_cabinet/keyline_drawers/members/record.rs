//! The public record of a membership change (ADR 086). This never decides standing.

use super::*;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::signed;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::anchoring::DrawerMember;
use big_cabinet_core::datum::DatumMember;
use jiff::Timestamp;

pub(in crate::keyline_drawers) enum Change {
    Grant(MemberRole),
    Admission {
        role: MemberRole,
        profile: DatumReference,
        identity: Option<DatumReference>,
    },
    Level(MemberRole),
    Remove(MemberRole),
}

fn entry(proxy: GroupKey, member: DrawerMember) -> (DatumKey, serde_json::Value) {
    let key =
        DatumKey::from_text(DrawerMember::ID, proxy.to_string()).expect("a proxy is a valid slot");
    (
        key,
        serde_json::to_value(member).expect("a drawer member serializes"),
    )
}

fn unlisted(role: MemberRole) -> DrawerMember {
    DrawerMember {
        role,
        profile: None,
        identity: None,
        removed_at: None,
        extra: Default::default(),
    }
}

pub(in crate::keyline_drawers) fn founder_entry(proxy: GroupKey) -> (DatumKey, serde_json::Value) {
    entry(proxy, unlisted(MemberRole::Owner))
}

impl Change {
    pub(super) fn apply(self, previous: Option<DrawerMember>) -> DrawerMember {
        match self {
            Self::Remove(role) => {
                let mut record = previous.unwrap_or_else(|| unlisted(role));
                record.removed_at = Some(Timestamp::now());
                record
            }
            Self::Level(role) => {
                // A level change is not readmission. Preserve a concurrent removal,
                // as well as the participant references and any unknown fields.
                if let Some(record) = previous {
                    DrawerMember { role, ..record }
                } else {
                    unlisted(role)
                }
            }
            Self::Grant(role) => {
                if let Some(record) = previous {
                    DrawerMember {
                        role,
                        removed_at: None,
                        ..record
                    }
                } else {
                    unlisted(role)
                }
            }
            Self::Admission {
                role,
                profile,
                identity,
            } => DrawerMember {
                role,
                profile: Some(profile),
                identity,
                removed_at: None,
                extra: previous.map(|m| m.extra).unwrap_or_default(),
            },
        }
    }
}

impl OpenDrawer {
    pub(in crate::keyline_drawers) async fn record_change<E: Send + 'static>(
        &self,
        plan: &mut Plan<sqlite_rs::Database, E>,
        who: Identifier,
        change: Change,
    ) -> Result<(), DrawerError> {
        // An invite's temporary reader and usher are individuals, not participants.
        if self.hive.known_as(who).await == Some(big_hive::Known::Agent) {
            return Ok(());
        }
        let list = &self.descriptor.member_list;
        let proxy = GroupKey(who.to_bytes());
        let (previous, heads) = read_hydrated(&self.hive, list, move |doc| {
            Ok((
                read_datum::<DrawerMember>(doc, &proxy.to_string())?,
                doc.get_heads(),
            ))
        })
        .await
        .map_err(|err| DrawerError::MemberList(err.to_string()))?
        .ok_or_else(|| DrawerError::MemberList("member list not yet available".into()))?;
        let value = entry(proxy, change.apply(previous));
        // The steward runs the exclusive Keyline batch and seals all its writes.
        // Attribution inside the document is the acting drawer device's, not the steward's.
        let prepared = signed::prepare_as(
            &self.hive,
            self.acting.device,
            self.acting.steward,
            list,
            vec![value],
        )
        .await
        .map_err(DrawerError::MemberList)?;
        if let Some((handle, edit)) = prepared {
            // Guard the original read, not only the later signing snapshot: the
            // record may have been removed or its profile replaced between them.
            plan.edit(&handle, self.acting.steward, edit.if_heads(heads));
        }
        Ok(())
    }

    pub(super) async fn commit_change(
        &self,
        batch: MembershipBatch,
        who: Identifier,
        change: Change,
    ) -> Result<(), DrawerError> {
        let mut plan = Plan::<_, Infallible>::new(&self.hive);
        self.record_change(&mut plan, who, change).await?;
        plan.memberships(self.acting.steward, batch);
        self.hive.write_docs(plan).await?;
        Ok(())
    }

    async fn resolve_standing(
        &self,
        who: Identifier,
    ) -> big_cabinet_core::drawer::service::MemberStanding {
        use big_cabinet_core::drawer::service::MemberStanding;
        let access = async |role: RoleKind| match self.descriptor.role(&role) {
            Some(node) => self.hive.agent_access_on(who, identifier(node)).await,
            None => None,
        };
        if access(RoleKind::Owners).await >= Some(Power::Admin) {
            return MemberStanding::Owner;
        }
        if access(RoleKind::MemberManagers).await >= Some(Power::Admin) {
            return MemberStanding::MemberManager;
        }
        if access(RoleKind::Curators).await >= Some(Power::Edit) {
            return MemberStanding::Curator;
        }
        match access(RoleKind::Members).await {
            Some(Power::Edit | Power::Admin) => return MemberStanding::MemberEdit,
            Some(Power::Read) => return MemberStanding::MemberRead,
            Some(Power::Relay) | None => {}
        }
        if access(RoleKind::Relays).await >= Some(Power::Read) {
            return MemberStanding::Relay;
        }
        MemberStanding::None
    }

    async fn readable_by_realm(&self, doc_id: &big_cabinet_core::DocId) -> bool {
        let Ok(document) = crate::hive::document_id(doc_id) else {
            return false;
        };
        let power = self
            .hive
            .standing(
                Identifier::from(document),
                &[Identifier::from(self.acting.steward)],
            )
            .await[0];
        power >= Some(Power::Read)
    }

    async fn resolve_profile_name(&self, reference: &DatumReference) -> Option<String> {
        let big_cabinet_core::ReferenceDocId::Concrete(doc_id) = reference.document() else {
            return None;
        };
        if !self.readable_by_realm(doc_id).await {
            return None;
        }
        let slot = std::str::from_utf8(reference.key().slot_bytes())
            .ok()?
            .to_owned();
        let profile = read_hydrated(&self.hive, doc_id, move |doc| {
            read_datum::<big_cabinet_core::profile::Profile>(doc, &slot)
        })
        .await
        .ok()??;
        profile?.display_name
    }

    async fn resolve_identity_did(&self, reference: &DatumReference) -> Option<String> {
        let big_cabinet_core::ReferenceDocId::Concrete(doc_id) = reference.document() else {
            return None;
        };
        if !self.readable_by_realm(doc_id).await {
            return None;
        }
        let slot = std::str::from_utf8(reference.key().slot_bytes())
            .ok()?
            .to_owned();
        let identity = read_hydrated(&self.hive, doc_id, move |doc| {
            read_datum::<big_cabinet_core::anchoring::Identity>(doc, &slot)
        })
        .await
        .ok()??;
        match identity?.method {
            big_cabinet_core::anchoring::IdentityMethod::Did(did) => Some(did.did),
            _ => None,
        }
    }

    /// Read the drawer's recorded `drawer.member` entries joined with live Keyline standing
    /// and locally readable profile/identity details.
    pub async fn list_members(
        &self,
    ) -> Result<Vec<big_cabinet_core::drawer::service::MemberEntry>, DrawerError> {
        use crate::keyline_drawers::invites::doc_ops::read_all_datums;
        let list = &self.descriptor.member_list;
        if !self.readable_by_realm(list).await {
            return Err(DrawerError::Unreadable);
        }
        let entries = read_hydrated(&self.hive, list, read_all_datums::<DrawerMember>)
            .await
            .map_err(|err| DrawerError::MemberList(err.to_string()))?
            .unwrap_or_default();
        let mut members = Vec::with_capacity(entries.len());
        for (slot, record) in entries {
            let Ok(proxy) = slot.parse::<GroupKey>() else {
                continue;
            };
            let Ok(who) = Identifier::from_bytes(proxy.0) else {
                continue;
            };
            let standing = self.resolve_standing(who).await;
            let profile_ref = record.profile.as_ref().map(ToString::to_string);
            let display_name = match &record.profile {
                Some(r) => self.resolve_profile_name(r).await,
                None => None,
            };
            let identity_ref = record.identity.as_ref().map(ToString::to_string);
            let identity_did = match &record.identity {
                Some(r) => self.resolve_identity_did(r).await,
                None => None,
            };
            members.push(big_cabinet_core::drawer::service::MemberEntry {
                proxy,
                role: record.role,
                standing,
                removed_at: record.removed_at,
                profile_ref,
                display_name,
                identity_ref,
                identity_did,
            });
        }
        members.sort_by_key(|entry| entry.proxy.to_string());
        Ok(members)
    }
}
