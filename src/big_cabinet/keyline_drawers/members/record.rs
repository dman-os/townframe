//! The public record of a membership change (ADR 086). This never decides standing.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::DrawerMember;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::IdentityMethod;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::profile::Profile;
use big_cabinet_core::profile::VerificationStatus;
use jiff::Timestamp;
use serde::de::DeserializeOwned;

use super::*;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::invites::doc_ops::read_each_datum;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::signed;

pub(in crate::keyline_drawers) enum Change {
    Grant(MemberRole),
    Admission {
        role: MemberRole,
        profile: DatumReference,
        identity: Option<DatumReference>,
    },
    Role(MemberRole),
    /// Who the member says they are now. `role` is only for a row that is gone.
    Presented {
        role: MemberRole,
        profile: DatumReference,
        identity: Option<DatumReference>,
    },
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
            Self::Role(role) => {
                // A role change is not readmission. Preserve a concurrent removal,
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
            Self::Presented {
                role,
                profile,
                identity,
            } => DrawerMember {
                profile: Some(profile),
                identity,
                ..previous.unwrap_or_else(|| unlisted(role))
            },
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
            Default::default(),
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
        done: Option<&Record>,
    ) -> Result<(), DrawerError> {
        let mut plan = Plan::<_, SqlError>::new(&self.hive);
        self.record_change(&mut plan, who, change).await?;
        plan.memberships(self.acting.steward, batch);
        if let Some(done) = done {
            commands::record_in(&mut plan, done.clone());
        }
        match self.hive.write_docs(plan).await {
            // The command's id is taken, and whoever took it is who the caller answers from.
            Ok(_) | Err(PlanError::Rows(SqlError::NoRows)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// How the member recorded under `proxy` stands now: `None` for a key the drawer's directory
    /// does not name, whatever that key reaches.
    pub(in crate::keyline_drawers) async fn member_standing(
        &self,
        proxy: GroupKey,
    ) -> Result<big_cabinet_core::drawer::service::MemberStanding, DrawerError> {
        use big_cabinet_core::drawer::service::MemberStanding;
        let list = &self.descriptor.member_list;
        let document = crate::hive::document_id(list).map_err(|_| DrawerError::NotADescriptor)?;
        if !self.readable_by_realm(document).await {
            return Err(DrawerError::Unreadable);
        }
        let slot = proxy.to_string();
        let recorded = read_hydrated(&self.hive, list, move |doc| {
            read_datum::<DrawerMember>(doc, &slot)
        })
        .await
        .map_err(|err| DrawerError::MemberList(err.to_string()))?
        .flatten();
        let Some((_, who)) = recorded.zip(Identifier::from_bytes(proxy.0).ok()) else {
            return Ok(MemberStanding::None);
        };
        Ok(self.resolve_standing(who).await)
    }

    /// Everybody the member list names, those removed since too. None if this seat does not read it.
    pub(in crate::keyline_drawers) async fn recorded_members(
        &self,
    ) -> Result<std::collections::BTreeSet<GroupKey>, DrawerError> {
        let list = &self.descriptor.member_list;
        let document = crate::hive::document_id(list).map_err(|_| DrawerError::NotADescriptor)?;
        if !self.readable_by_realm(document).await {
            return Ok(Default::default());
        }
        let recorded = read_hydrated(&self.hive, list, read_each_datum::<DrawerMember>)
            .await
            .map_err(|err| DrawerError::MemberList(err.to_string()))?
            .unwrap_or_default();
        let named = recorded
            .into_iter()
            .filter_map(|(slot, _)| slot.parse().ok());
        Ok(named.collect())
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

    pub(in crate::keyline_drawers) async fn readable_by_realm(&self, document: DocumentId) -> bool {
        let power = self
            .hive
            .standing(
                Identifier::from(document),
                &[Identifier::from(self.acting.steward)],
            )
            .await[0];
        power >= Some(Power::Read)
    }

    /// Read the `T` that the member row at `slot` refers to. `None` if this realm may not read its
    /// document, the document has not arrived, or it holds no such datum. The row and the datum
    /// are other people's writes, so one that cannot be decoded is logged and is also `None`; only
    /// a failure of our own hive to read is an error.
    async fn read_reference<T: DatumMember + DeserializeOwned + Send + 'static>(
        &self,
        slot: &str,
        reference: &DatumReference,
    ) -> Result<Option<T>, DrawerError> {
        let ReferenceDocId::Concrete(doc_id) = reference.document() else {
            return Ok(None);
        };
        let malformed = |error: &str| {
            tracing::warn!(
                drawer = ?self.drawer(),
                member_list = %self.descriptor.member_list,
                slot,
                %reference,
                error,
                "ignoring a malformed drawer member reference"
            );
        };
        let Ok(document) = crate::hive::document_id(doc_id) else {
            malformed("the reference does not name a document");
            return Ok(None);
        };
        let Ok(datum_slot) = std::str::from_utf8(reference.key().slot_bytes()) else {
            malformed("the referenced slot is not text");
            return Ok(None);
        };
        if !self.readable_by_realm(document).await {
            return Ok(None);
        }
        let datum_slot = datum_slot.to_owned();
        // The decode result is the read's value, so it stays apart from a failure to read at all.
        let decoded = read_hydrated(&self.hive, doc_id, move |doc| {
            Ok(read_datum::<T>(doc, &datum_slot))
        })
        .await
        .map_err(|err| DrawerError::MemberList(format!("reading {reference}: {err}")))?;
        match decoded {
            None => Ok(None),
            Some(Ok(value)) => Ok(value),
            Some(Err(error)) => {
                malformed(&error);
                Ok(None)
            }
        }
    }

    /// Read the drawer's recorded `drawer.member` entries joined with live Keyline standing
    /// and locally readable profile/identity details.
    pub async fn list_members(
        &self,
    ) -> Result<Vec<big_cabinet_core::drawer::service::MemberEntry>, DrawerError> {
        let list = &self.descriptor.member_list;
        let document = crate::hive::document_id(list).map_err(|_| DrawerError::NotADescriptor)?;
        if !self.readable_by_realm(document).await {
            return Err(DrawerError::Unreadable);
        }
        let entries = read_hydrated(&self.hive, list, read_each_datum::<DrawerMember>)
            .await
            .map_err(|err| DrawerError::MemberList(err.to_string()))?
            .unwrap_or_default();
        let mut members = Vec::with_capacity(entries.len());
        for (slot, record) in entries {
            // A row is any manager's write: one that names no key or does not decode describes no
            // member, and must not hide the others.
            let row = slot
                .parse::<GroupKey>()
                .ok()
                .and_then(|proxy| Some((proxy, Identifier::from_bytes(proxy.0).ok()?)))
                .ok_or_else(|| "the slot is not a key".to_owned())
                .and_then(|(proxy, who)| Ok((proxy, who, record?)));
            let (proxy, who, record) = match row {
                Ok(row) => row,
                Err(error) => {
                    tracing::warn!(
                        drawer = ?self.drawer(),
                        member_list = %list,
                        slot,
                        error,
                        "ignoring a malformed drawer member row"
                    );
                    continue;
                }
            };
            let standing = self.resolve_standing(who).await;
            let profile_ref = record.profile.as_ref().map(ToString::to_string);
            let profile = match &record.profile {
                Some(reference) => self.read_reference::<Profile>(&slot, reference).await?,
                None => None,
            };
            let unread = profile.is_none() && record.profile.is_some();
            let display_name = profile.and_then(|profile| profile.display_name);
            let verification = if display_name.is_some() {
                VerificationStatus::Claimed
            } else if unread || record.identity.is_some() {
                // There is something, and only a manager's node can learn more.
                VerificationStatus::Unavailable
            } else {
                VerificationStatus::NotPresented
            };
            let identity_ref = record.identity.as_ref().map(ToString::to_string);
            let identity = match &record.identity {
                Some(reference) => self.read_reference::<Identity>(&slot, reference).await?,
                None => None,
            };
            let identity_did = match identity.map(|identity| identity.method) {
                Some(IdentityMethod::Did(did)) => Some(did.did),
                _ => None,
            };
            members.push(big_cabinet_core::drawer::service::MemberEntry {
                member: MemberId(proxy),
                role: record.role,
                standing,
                removed_at: record.removed_at,
                profile_ref,
                verification,
                display_name,
                identity_ref,
                identity_did,
            });
        }
        members.sort_by_key(|entry| entry.member.to_string());
        Ok(members)
    }
}
