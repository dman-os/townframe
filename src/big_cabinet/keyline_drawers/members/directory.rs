//! The directory can be checked before the source's bytes have arrived. A marker in a
//! curator-editable document could neither bootstrap a lease nor authorize a rotation.

use std::collections::BTreeSet;

use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::drawer::DrawerRosterShard;
use big_cabinet_core::drawer::node::RoleKind;
use big_hive::Known;
use big_hive::OpenOptions;
use big_hive::certificates::Delegated;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use serde::Deserialize;

use super::DrawerError;
use super::OpenDrawer;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::hive::doc_id;
use crate::hive::document_id;
use crate::schema::core_schema;

/// Maximum hop count when traversing chained roster shards from the founding root shard.
pub(super) const MAX_ROSTER_SHARD_DEPTH: usize = 32;

fn check_exact_grants(
    edges: &[Delegated],
    subject: Identifier,
    expected: &[(Identifier, Power, bool)],
) -> Result<(), DrawerError> {
    let mut seen = vec![false; expected.len()];
    for edge in edges {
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
    Ok(())
}

fn check_sole_roots(
    edges: &[Delegated],
    subject: Identifier,
    expected_roots: &[(Identifier, Power)],
) -> Result<(), DrawerError> {
    let mut seen = vec![false; expected_roots.len()];
    for edge in edges {
        if edge.issuer != subject {
            continue;
        }
        let Some(power) = edge.conveys else { continue };
        let actual = (edge.audience, power);
        let Some(index) = expected_roots.iter().position(|root| *root == actual) else {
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
    Ok(())
}

fn shard_link_targets(doc: &automerge::Automerge) -> Result<Vec<DocId>, DrawerError> {
    let prefix = format!("{}/", DrawerRosterShard::ID);
    let Some((automerge::Value::Object(ObjType::Map), datums)) = doc
        .get(ROOT, "datums")
        .map_err(|error| DrawerError::Descriptor(error.to_string()))?
    else {
        return Ok(Vec::new());
    };
    let heads = doc.get_heads();
    let gate = Gate::new(doc, &heads);
    let schema = core_schema(DrawerRosterShard::ID);
    let mut targets = BTreeSet::new();
    for key in doc.keys(&datums) {
        let Some(slot) = key.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(target) = slot.parse::<DocId>() else {
            continue;
        };
        // A second spelling must never alias the canonical shard DocId.
        if target.to_string() != slot {
            continue;
        }
        let Ok(datum_key) = DatumKey::from_text(DrawerRosterShard::ID, slot) else {
            continue;
        };
        // Only follow shard links whose datum signature and provenance are accepted
        // with a live value at the document frontier; ignore unsigned edits, forgeries,
        // and signed removals.
        if !matches!(
            gate.verify(&datum_key),
            Verdict::Accepted {
                native: Some(_),
                ..
            }
        ) {
            continue;
        }
        // Only follow links that decode as a DrawerRosterShard with `empty != Some(false)`
        // (matching `index/datum_set/roster.rs`). When concurrent live values exist, keep the
        // target if at least one live map is a valid link with `empty` absent, `true`, or `null`.
        let values = doc
            .get_all(&datums, key.as_str())
            .map_err(|error| DrawerError::Descriptor(error.to_string()))?;
        let is_link = match values.as_slice() {
            [(automerge::Value::Object(ObjType::Map), _)] => {
                hydrate_value(doc, &datums, key.as_str().into(), schema.compiled())
                    .ok()
                    .and_then(|raw| DrawerRosterShard::deserialize(&raw).ok())
                    .is_some_and(|shard| shard.empty != Some(false))
            }
            _ => {
                let mut found = false;
                for (value, obj) in &values {
                    if !matches!(value, automerge::Value::Object(ObjType::Map)) {
                        continue;
                    }
                    let empty_values = doc
                        .get_all(obj, "empty")
                        .map_err(|error| DrawerError::Descriptor(error.to_string()))?;
                    let valid = empty_values.is_empty()
                        || empty_values.iter().any(|(val, _)| {
                            matches!(
                                val,
                                automerge::Value::Scalar(scalar)
                                    if matches!(
                                        scalar.as_ref(),
                                        automerge::ScalarValue::Boolean(true)
                                            | automerge::ScalarValue::Null
                                    )
                            )
                        });
                    if valid {
                        found = true;
                        break;
                    }
                }
                found
            }
        };
        if is_link {
            targets.insert(target);
        }
    }
    Ok(targets.into_iter().collect())
}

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

    fn optional_directory_role(&self, kind: RoleKind) -> Result<Option<Identifier>, DrawerError> {
        let mut names = self
            .descriptor
            .roles
            .iter()
            .filter(|entry| entry.role == kind);
        let Some(entry) = names.next() else {
            return Ok(None);
        };
        if names.next().is_some() {
            return Err(DrawerError::NotADescriptor);
        }
        Identifier::from_bytes(entry.node.0)
            .map(Some)
            .map_err(|_| DrawerError::NotADescriptor)
    }

    fn is_reserved_non_roster_doc(&self, candidate: &DocId) -> bool {
        let directory = &self.descriptor;
        candidate == &self.drawer().doc()
            || candidate == &directory.member_list
            || candidate == &directory.manager_meta
            || directory.cipher_meta.as_ref() == Some(candidate)
            || directory
                .inventories
                .iter()
                .any(|entry| &entry.doc == candidate)
    }

    /// Verify every role group's sole root edge matches the drawer's authority,
    /// and verify exact live grants on `descriptor`, `cipher_meta` and its doc,
    /// `member_docs`, `member_list`, and every named inventory.
    ///
    /// A rewritten role directory must not let a rotation claim success while the
    /// real generation or an extra root edge survives. The plan's certificate guard
    /// keeps this snapshot current through the switch.
    pub(super) async fn rotation_metadata(&self) -> Result<DocumentId, DrawerError> {
        let source = self.cipher_meta_doc().ok_or(DrawerError::NotADescriptor)?;
        let document = document_id(source).map_err(|_| DrawerError::NotADescriptor)?;
        let drawer = self.node();
        let descriptor = Identifier::from(
            document_id(&self.drawer().doc()).map_err(|_| DrawerError::NotADescriptor)?,
        );
        let clear_meta = self.directory_role(RoleKind::ClearMeta)?;
        let manager_meta = self.directory_role(RoleKind::ManagerMeta)?;
        let cipher_meta = self.directory_role(RoleKind::CipherMeta)?;
        let member_docs = self.directory_role(RoleKind::MemberDocs)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let managers = self.directory_role(RoleKind::MemberManagers)?;
        let members = self.directory_role(RoleKind::Members)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let relays = self.directory_role(RoleKind::Relays)?;
        let shared = self.optional_directory_role(RoleKind::Shared)?;
        let links = self.optional_directory_role(RoleKind::Links)?;
        let member_list =
            document_id(&self.descriptor.member_list).map_err(|_| DrawerError::NotADescriptor)?;
        let member_list = Identifier::from(member_list);
        let doc = Identifier::from(document);

        let mut role_ids = vec![
            drawer,
            clear_meta,
            manager_meta,
            cipher_meta,
            member_docs,
            owners,
            managers,
            members,
            curators,
            relays,
        ];
        role_ids.extend(shared);
        role_ids.extend(links);
        if role_ids
            .iter()
            .enumerate()
            .any(|(i, id)| role_ids[..i].contains(id))
        {
            return Err(DrawerError::NotADescriptor);
        }

        let mut inventory_ids = Vec::with_capacity(self.descriptor.inventories.len());
        for entry in &self.descriptor.inventories {
            let inv =
                Identifier::from(document_id(&entry.doc).map_err(|_| DrawerError::NotADescriptor)?);
            if inv == descriptor
                || inv == member_list
                || inv == doc
                || self.descriptor.manager_meta == entry.doc
                || inventory_ids.contains(&inv)
            {
                return Err(DrawerError::NotADescriptor);
            }
            inventory_ids.push(inv);
        }

        let mut subjects = Vec::with_capacity(role_ids.len() + 3 + inventory_ids.len());
        subjects.extend_from_slice(&role_ids);
        subjects.extend_from_slice(&[descriptor, doc, member_list]);
        subjects.extend_from_slice(&inventory_ids);
        let grants = self.hive.delegations_about(&subjects).await;

        // Every role group's sole root edge must match the drawer's authority.
        for (subject, expected_roots) in [
            (clear_meta, [(owners, Power::Edit)].as_slice()),
            (manager_meta, [(owners, Power::Edit)].as_slice()),
            (cipher_meta, [(owners, Power::Edit)].as_slice()),
            (member_docs, [(owners, Power::Edit)].as_slice()),
            (managers, [(owners, Power::Admin)].as_slice()),
            (members, [(managers, Power::Admin)].as_slice()),
            (curators, [(managers, Power::Admin)].as_slice()),
            (relays, [(owners, Power::Admin)].as_slice()),
            (drawer, [(owners, Power::Edit)].as_slice()),
        ] {
            check_sole_roots(&grants[&subject], subject, expected_roots)?;
        }
        if let Some(shared) = shared {
            check_sole_roots(&grants[&shared], shared, &[(drawer, Power::Edit)])?;
        }
        if let Some(links) = links {
            check_sole_roots(&grants[&links], links, &[(managers, Power::Admin)])?;
        }
        // Reject unrevocable/unexpected non-root editors on ClearMeta and ManagerMeta.
        if grants[&clear_meta]
            .iter()
            .any(|edge| edge.issuer != clear_meta && edge.conveys >= Some(Power::Edit))
        {
            return Err(DrawerError::NotADescriptor);
        }
        if grants[&manager_meta].iter().any(|edge| {
            edge.issuer != manager_meta
                && edge.conveys >= Some(Power::Edit)
                && (edge.audience != managers || edge.power != Power::Edit)
        }) {
            return Err(DrawerError::NotADescriptor);
        }

        // Checking only for the expected grants admits a directory that names
        // another role twice. Both checks see the power, and the old generation's
        // grant survives the rotation. Check descriptor, cipher_meta and its doc, member_docs,
        // member_list, and every named inventory before submitting a plan.
        check_exact_grants(
            &grants[&descriptor],
            descriptor,
            &[(clear_meta, Power::Read, true), (owners, Power::Edit, true)],
        )?;
        check_exact_grants(
            &grants[&doc],
            doc,
            &[
                (cipher_meta, Power::Read, true),
                (owners, Power::Edit, true),
                (curators, Power::Edit, false),
            ],
        )?;
        for role in [cipher_meta, member_docs] {
            check_exact_grants(
                &grants[&role],
                role,
                &[
                    (owners, Power::Edit, true),
                    (members, Power::Read, false),
                    (curators, Power::Read, false),
                ],
            )?;
        }
        check_exact_grants(
            &grants[&member_list],
            member_list,
            &[
                (member_docs, Power::Read, true),
                (owners, Power::Edit, true),
                (drawer, Power::Relay, true),
                (managers, Power::Edit, false),
            ],
        )?;
        for inv in inventory_ids {
            check_exact_grants(
                &grants[&inv],
                inv,
                &[
                    (clear_meta, Power::Read, true),
                    (owners, Power::Edit, true),
                    (members, Power::Edit, false),
                    (curators, Power::Edit, false),
                ],
            )?;
        }
        Ok(document)
    }

    async fn verify_roster_shard(
        &self,
        source: &DocId,
        owners: Identifier,
        clear_meta: Identifier,
        curators: Identifier,
    ) -> Result<DocumentId, DrawerError> {
        if self.is_reserved_non_roster_doc(source) {
            return Err(DrawerError::NotADescriptor);
        }
        let document = document_id(source).map_err(|_| DrawerError::NotADescriptor)?;
        let shard = Identifier::from(document);
        match self.hive.known_as(shard).await {
            None | Some(Known::Delegated) => return Err(DrawerError::Absent),
            Some(Known::Document) => {}
            Some(Known::Agent) => return Err(DrawerError::NotADescriptor),
        }
        let grants = self.hive.delegations_about(&[shard]).await;
        Self::check_roster_shard_grants(&grants[&shard], shard, owners, clear_meta, curators)?;
        Ok(document)
    }

    fn check_roster_shard_grants(
        edges: &[Delegated],
        shard: Identifier,
        owners: Identifier,
        clear_meta: Identifier,
        curators: Identifier,
    ) -> Result<(), DrawerError> {
        // A second permanent editor, or another active generation, cannot be cut by
        // transferring the one Curators grant. Refuse rather than leave a surviving writer.
        if edges.iter().any(|edge| {
            if edge.issuer == shard {
                !((edge.audience == owners && edge.power == Power::Edit)
                    || (edge.audience == clear_meta && edge.power == Power::Read))
            } else {
                edge.conveys >= Some(Power::Edit)
                    && (edge.audience != curators || edge.power != Power::Edit)
            }
        }) {
            return Err(DrawerError::NotADescriptor);
        }
        let has_root = |audience, power| {
            edges.iter().any(|edge| {
                edge.issuer == shard
                    && edge.audience == audience
                    && edge.power == power
                    && edge.conveys == Some(power)
            })
        };
        if !has_root(clear_meta, Power::Read)
            || !has_root(owners, Power::Edit)
            || !edges.iter().any(|edge| {
                edge.audience == curators
                    && edge.issuer != shard
                    && edge.conveys == Some(Power::Edit)
            })
        {
            return Err(DrawerError::Absent);
        }
        Ok(())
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
        if directory.roster.as_ref() != Some(source) || self.is_reserved_non_roster_doc(source) {
            return Err(DrawerError::NotADescriptor);
        }
        let clear_meta = self.directory_role(RoleKind::ClearMeta)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let drawer = self.node();
        let descriptor = Identifier::from(
            document_id(&self.drawer().doc()).map_err(|_| DrawerError::NotADescriptor)?,
        );
        let document = document_id(source).map_err(|_| DrawerError::NotADescriptor)?;
        let roster = Identifier::from(document);
        let subjects = [drawer, descriptor, clear_meta, owners, curators, roster];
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
            .delegations_about(&[drawer, descriptor, clear_meta, roster])
            .await;
        let root = |subject: Identifier, audience, power| {
            grants[&subject].iter().any(|edge| {
                edge.issuer == subject
                    && edge.audience == audience
                    && edge.power == power
                    && edge.conveys == Some(power)
            })
        };
        if grants[&descriptor].iter().any(|edge| {
            if edge.issuer == descriptor {
                !((edge.audience == owners && edge.power == Power::Edit)
                    || (edge.audience == clear_meta && edge.power == Power::Read))
            } else {
                edge.conveys >= Some(Power::Edit)
            }
        }) {
            return Err(DrawerError::NotADescriptor);
        }
        Self::check_roster_shard_grants(&grants[&roster], roster, owners, clear_meta, curators)?;
        if !root(drawer, owners, Power::Edit)
            || !root(clear_meta, owners, Power::Edit)
            || !root(descriptor, clear_meta, Power::Read)
            || !root(descriptor, owners, Power::Edit)
            || !grants[&drawer]
                .iter()
                .any(|edge| edge.audience == descriptor && edge.conveys == Some(Power::Relay))
            || !grants[&drawer].iter().any(|edge| {
                edge.audience == curators
                    && edge.issuer != drawer
                    && edge.conveys == Some(Power::Edit)
            })
        {
            return Err(DrawerError::Absent);
        }
        Ok(document)
    }

    /// Resolve and verify the entire roster shard chain starting at the founding root
    /// shard. Rejects cycles, excessive hop depth, reserved-doc collisions, and shards
    /// with extra roots or unrevocable editors. Deduplicates DAG diamonds.
    pub(in crate::keyline_drawers) async fn verified_roster_chain(
        &self,
    ) -> Result<Vec<DocumentId>, DrawerError> {
        let root_doc = self.verified_roster_source().await?;
        let clear_meta = self.directory_role(RoleKind::ClearMeta)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let root_id = doc_id(root_doc);

        let mut on_path = BTreeSet::from([root_id.clone()]);
        let mut visited = BTreeSet::from([root_id.clone()]);
        let mut chain = vec![root_doc];
        let mut stack: Vec<(DocumentId, Vec<DocId>, usize, usize)> = Vec::new();

        let children = self.read_shard_links(&root_doc).await?;
        if !children.is_empty() {
            stack.push((root_doc, children, 0, 0));
        }

        while let Some((_doc, children, next_index, depth)) = stack.last_mut() {
            if *next_index >= children.len() {
                let (finished, _, _, _) = stack.pop().expect("non-empty stack");
                on_path.remove(&doc_id(finished));
                continue;
            }
            let target = children[*next_index].clone();
            *next_index += 1;
            let next_depth = *depth + 1;
            if next_depth > MAX_ROSTER_SHARD_DEPTH {
                return Err(DrawerError::NotADescriptor);
            }
            if on_path.contains(&target) {
                return Err(DrawerError::NotADescriptor);
            }
            if !visited.insert(target.clone()) {
                continue;
            }
            let target_doc = self
                .verify_roster_shard(&target, owners, clear_meta, curators)
                .await?;
            let target_children = self.read_shard_links(&target_doc).await?;
            chain.push(target_doc);
            if !target_children.is_empty() {
                on_path.insert(target);
                stack.push((target_doc, target_children, 0, next_depth));
            }
        }

        Ok(chain)
    }

    /// The roster documents to fetch: the root, and every shard a roster that arrived links whose
    /// grants verify. Unlike [`Self::verified_roster_chain`] this asks for one that has not arrived
    /// instead of failing on it, and what is wrong with one link does not keep the others from coming.
    pub(in crate::keyline_drawers) async fn linked_rosters(
        &self,
    ) -> Result<Vec<DocumentId>, DrawerError> {
        let root = self.verified_roster_source().await?;
        let clear_meta = self.directory_role(RoleKind::ClearMeta)?;
        let owners = self.directory_role(RoleKind::Owners)?;
        let curators = self.directory_role(RoleKind::Curators)?;
        let mut linked = vec![root];
        let mut level = 0..1;
        for _ in 0..MAX_ROSTER_SHARD_DEPTH {
            for at in level.clone() {
                let links = match self.read_shard_links(&linked[at]).await {
                    Ok(links) => links,
                    Err(DrawerError::Draining) => return Err(DrawerError::Draining),
                    Err(_) => continue,
                };
                for link in links {
                    let shard = self.verify_roster_shard(&link, owners, clear_meta, curators);
                    if let Ok(shard) = shard.await
                        && !linked.contains(&shard)
                    {
                        linked.push(shard);
                    }
                }
            }
            level = level.end..linked.len();
        }
        Ok(linked)
    }

    async fn read_shard_links(&self, shard: &DocumentId) -> Result<Vec<DocId>, DrawerError> {
        let Some(head_state) = self.hive.doc_head_state(shard).await else {
            return Err(DrawerError::Absent);
        };
        if head_state.tree_rev == 0 {
            return Err(DrawerError::Absent);
        }
        let handle = self
            .hive
            .get_doc(shard, OpenOptions::default())
            .await
            .map_err(|_| DrawerError::Draining)?;
        handle
            .read(shard_link_targets)
            .await
            .map_err(|rejected| match rejected {
                big_hive::document::Rejected::Unreadable => DrawerError::Unreadable,
                other => DrawerError::Descriptor(format!("{other:?}")),
            })?
    }
}
