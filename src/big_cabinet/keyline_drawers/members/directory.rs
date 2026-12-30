//! The directory can be checked before the source's bytes have arrived. A marker in a
//! curator-editable document could neither bootstrap a lease nor authorize a rotation.

use big_cabinet_core::drawer::node::RoleKind;
use big_hive::Known;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::DrawerError;
use super::OpenDrawer;
use crate::hive::document_id;

impl OpenDrawer {
    /// Only an original legacy descriptor may omit the source. Treat incomplete authority
    /// evidence as unavailable, never as an empty directory. The caller rotating roles guards
    /// both this certificate snapshot and the heads captured when opening the drawer.
    pub(in crate::keyline_drawers) async fn verified_roster_source(
        &self,
    ) -> Result<Option<DocumentId>, DrawerError> {
        let directory = &self.descriptor;
        let initial = self
            .founding_roster
            .as_ref()
            .map_err(|_| DrawerError::NotADescriptor)?;
        if initial != &directory.roster || self.acting.drawer != self.reference.drawer {
            return Err(DrawerError::NotADescriptor);
        }
        let Some(source) = initial else {
            return Ok(None);
        };
        if source == &self.reference.descriptor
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
        let role = |kind| {
            let mut entries = directory.roles.iter().filter(|entry| entry.role == kind);
            let entry = entries.next().ok_or(DrawerError::NotADescriptor)?;
            if entries.next().is_some() {
                return Err(DrawerError::NotADescriptor);
            }
            Identifier::from_bytes(entry.node.0).map_err(|_| DrawerError::NotADescriptor)
        };
        let meta = role(RoleKind::Meta)?;
        let owners = role(RoleKind::Owners)?;
        let curators = role(RoleKind::Curators)?;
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
        let root = |subject: Identifier, audience| {
            grants[&subject].iter().any(|edge| {
                edge.issuer == subject
                    && edge.audience == audience
                    && edge.power == Power::Edit
                    && edge.conveys == Some(Power::Edit)
            })
        };
        // A second permanent editor, or another active generation, cannot be cut by
        // transferring the one Curators grant. Refuse rather than leave a surviving writer.
        for subject in [descriptor, roster] {
            if grants[&subject].iter().any(|edge| {
                if edge.issuer == subject {
                    edge.power != Power::Edit || ![meta, owners].contains(&edge.audience)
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
        if !root(drawer, owners)
            || !root(meta, owners)
            || !root(descriptor, meta)
            || !root(descriptor, owners)
            || !root(roster, meta)
            || !root(roster, owners)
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
        Ok(Some(document))
    }
}
