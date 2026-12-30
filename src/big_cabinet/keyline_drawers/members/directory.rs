//! The directory can be checked before the source's bytes have arrived. A marker in a
//! curator-editable document could neither bootstrap a lease nor authorize a rotation.

use big_cabinet_core::drawer::node::RoleKind;
use big_hive::Known;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::DrawerError;
use super::OpenDrawer;
use crate::hive::document_id;

impl OpenDrawer {
    fn directory_role(&self, kind: RoleKind) -> Result<Identifier, DrawerError> {
        let mut names = self
            .descriptor
            .roles
            .iter()
            .filter(|entry| entry.role == kind);
        let entry = names.next().ok_or(DrawerError::NotADescriptor)?;
        if names.next().is_some() {
            return Err(DrawerError::NotADescriptor);
        }
        Identifier::from_bytes(entry.node.0).map_err(|_| DrawerError::NotADescriptor)
    }

    /// A rewritten role directory must not let a rotation claim success
    /// while the real generation still has its direct grants. The plan's
    /// certificate guard keeps this snapshot current through the switch.
    pub(super) async fn rotation_metadata(&self) -> Result<(GroupId, DocumentId), DrawerError> {
        let source = self
            .sensitive_meta_doc()
            .ok_or(DrawerError::NotADescriptor)?;
        let document = document_id(source).map_err(|_| DrawerError::NotADescriptor)?;
        let meta = self.directory_role(RoleKind::Meta)?;
        let sensitive = self.directory_role(RoleKind::Sensitive)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let managers = self.directory_role(RoleKind::MemberManagers)?;
        let members = self.directory_role(RoleKind::Members)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let member_list =
            document_id(&self.descriptor.member_list).map_err(|_| DrawerError::NotADescriptor)?;
        let member_list = Identifier::from(member_list);
        let doc = Identifier::from(document);
        let grants = self
            .hive
            .delegations_about(&[doc, sensitive, member_list])
            .await;
        // Checking only for the expected grants admits a directory that
        // names another role twice. Both checks see the power, and the old
        // generation's grant survives the rotation. Check member_list too so
        // a swapped MemberManagers role is refused before submitting a plan.
        for (subject, expected) in [
            (
                doc,
                [
                    (sensitive, Power::Read, true),
                    (owners, Power::Edit, true),
                    (curators, Power::Edit, false),
                ],
            ),
            (
                sensitive,
                [
                    (owners, Power::Edit, true),
                    (members, Power::Read, false),
                    (curators, Power::Read, false),
                ],
            ),
            (
                member_list,
                [
                    (meta, Power::Read, true),
                    (owners, Power::Edit, true),
                    (managers, Power::Edit, false),
                ],
            ),
        ] {
            let mut seen = [false; 3];
            for edge in &grants[&subject] {
                let Some(power) = edge.conveys else { continue };
                let actual = (edge.audience, power, edge.issuer == subject);
                let Some(index) = expected.iter().position(|grant| *grant == actual) else {
                    return Err(DrawerError::NotADescriptor);
                };
                if edge.power != power {
                    return Err(DrawerError::NotADescriptor);
                }
                seen[index] = true;
            }
            if seen.contains(&false) {
                return Err(DrawerError::NotADescriptor);
            }
        }
        Ok((GroupId::from(sensitive), document))
    }

    /// Require the separately founded source even when its bytes have not arrived.
    /// Rotation guards both this certificate snapshot and the descriptor heads captured
    /// when opening the drawer.
    pub(in crate::keyline_drawers) async fn verified_roster_source(
        &self,
    ) -> Result<DocumentId, DrawerError> {
        let directory = &self.descriptor;
        let source = self
            .founding
            .roster
            .as_ref()
            .ok_or(DrawerError::NotADescriptor)?;
        if directory.roster.as_ref() != Some(source)
            || self.acting.drawer != self.reference.drawer
            || source == &self.reference.descriptor
            || source == &directory.member_list
            || source == &directory.manager_meta
            || directory.sensitive_meta.as_ref() == Some(source)
            || directory
                .inventories
                .iter()
                .any(|entry| &entry.doc == source)
        {
            return Err(DrawerError::NotADescriptor);
        }
        let meta = self.directory_role(RoleKind::Meta)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let drawer =
            Identifier::from_bytes(directory.drawer.0).map_err(|_| DrawerError::NotADescriptor)?;
        let descriptor = Identifier::from(
            document_id(&self.reference.descriptor).map_err(|_| DrawerError::NotADescriptor)?,
        );
        let document = document_id(source).map_err(|_| DrawerError::NotADescriptor)?;
        let roster = Identifier::from(document);
        let subjects = [drawer, descriptor, meta, owners, curators, roster];
        if subjects
            .iter()
            .enumerate()
            .any(|(i, id)| subjects[..i].contains(id))
        {
            return Err(DrawerError::NotADescriptor);
        }
        match self.hive.known_as(roster).await {
            // Before the first CGKA operation the hive cannot distinguish this document
            // from a group. Re-evaluate on the access feed even without another grant.
            None | Some(Known::Delegated) => return Err(DrawerError::Absent),
            Some(Known::Document) => {}
            Some(Known::Agent) => return Err(DrawerError::NotADescriptor),
        }
        let grants = self
            .hive
            .delegations_about(&[drawer, descriptor, meta, roster])
            .await;
        let root = |subject: Identifier, audience, power| {
            grants[&subject].iter().any(|edge| {
                edge.issuer == subject
                    && edge.audience == audience
                    && edge.power == power
                    && edge.conveys == Some(power)
            })
        };
        // A second permanent editor, or another active generation, cannot be cut by
        // transferring the one Curators grant. Refuse rather than leave a surviving writer.
        for subject in [descriptor, roster] {
            if grants[&subject].iter().any(|edge| {
                if edge.issuer == subject {
                    !((edge.audience == owners && edge.power == Power::Edit)
                        || (edge.audience == meta && edge.power == Power::Read))
                } else {
                    edge.conveys >= Some(Power::Edit)
                        && (subject != roster
                            || edge.audience != curators
                            || edge.power != Power::Edit)
                }
            }) {
                return Err(DrawerError::NotADescriptor);
            }
        }
        if !root(drawer, owners, Power::Edit)
            || !root(meta, owners, Power::Edit)
            || !root(descriptor, meta, Power::Read)
            || !root(descriptor, owners, Power::Edit)
            || !root(roster, meta, Power::Read)
            || !root(roster, owners, Power::Edit)
            || !grants[&drawer]
                .iter()
                .any(|edge| edge.audience == descriptor && edge.conveys == Some(Power::Relay))
            || ![drawer, roster].into_iter().all(|subject| {
                grants[&subject].iter().any(|edge| {
                    edge.audience == curators
                        && edge.issuer != subject
                        && edge.conveys == Some(Power::Edit)
                })
            })
        {
            return Err(DrawerError::Absent);
        }
        Ok(document)
    }
}
