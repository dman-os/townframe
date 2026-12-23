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
}
