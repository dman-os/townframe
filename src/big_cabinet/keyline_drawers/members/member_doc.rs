//! The participant-controlled member document: the neutral substrate a drawer keeps so each member
//! can say who they are, whatever identity system they use (ADR 086 §1, the identity-first ADR).
//!
//! The participant founds the empty container; Cabinet welcomes it, binds it in the member list, and
//! verifies control and authorship before it is followed. What the document says — identity, profile,
//! disclosure — is the application's to interpret; Cabinet decodes none of it. The document's only
//! `Edit` root is the member's realm proxy, and it is supplied to `Shared` at `Read`, so members
//! read it and relays only carry it. No manager, curator or other member holds `Edit` through the
//! association.

use automerge::Automerge;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use big_cabinet_core::DocId;
use big_hive::Known;
use big_hive::certificates::Delegated;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::*;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;

impl OpenDrawer {
    /// Resolve the member-document binding recorded for `proxy`: read the current row, then verify
    /// the binding before it is followed. Answers the member document, or `None` when the row names
    /// none. This is the neutral substrate a reader uses before reading a member's document; what
    /// the document says is the reader's to interpret.
    pub(in crate::keyline_drawers) async fn member_doc(
        &self,
        proxy: GroupKey,
    ) -> Result<Option<DocId>, DrawerError> {
        let list = &self.descriptor.member_list;
        let slot = proxy.to_string();
        let recorded = read_hydrated(&self.hive, list, move |doc| {
            read_datum::<big_cabinet_core::anchoring::DrawerMember>(doc, &slot)
        })
        .await
        .map_err(|error| DrawerError::MemberList(error.to_string()))?
        .flatten();
        let Some(record) = recorded else {
            return Ok(None);
        };
        let Some(doc) = record.doc else {
            return Ok(None);
        };
        let who = Identifier::from_bytes(proxy.0).map_err(|_| DrawerError::NotADescriptor)?;
        self.verify_member_doc(who, &doc).await?;
        Ok(Some(doc))
    }

    /// Verify a member-document binding before it is followed: the proxy still stands in the
    /// drawer, and [`Self::verify_member_doc_binding`] holds. A matching id, a display name or a
    /// stale row does not qualify.
    pub(in crate::keyline_drawers) async fn verify_member_doc(
        &self,
        proxy: Identifier,
        doc: &DocId,
    ) -> Result<(), DrawerError> {
        // The proxy still stands in the drawer: removal revokes its memberships, so the binding
        // stops resolving even though the participant keeps its own document.
        if self.hive.agent_access_on(proxy, self.node()).await < Some(Power::Read) {
            return Err(DrawerError::Absent);
        }
        self.verify_member_doc_binding(proxy, doc).await
    }

    /// Verify the binding of `doc` to `proxy` without checking whether `proxy` still stands in the
    /// drawer: the named document is one the hive holds, its only `Edit` root is `proxy` (with
    /// `Shared` at `Read`), the acting realm can read it, and its founding is empty or authored by
    /// an `Edit` member of `proxy`. Control alone is not authorship: a manager could found a doc
    /// rooted at the victim's proxy and pre-stage forged content, so the founding is inspected too.
    /// Called directly at admission before standing is granted in the committing plan.
    pub(in crate::keyline_drawers) async fn verify_member_doc_binding(
        &self,
        proxy: Identifier,
        doc: &DocId,
    ) -> Result<(), DrawerError> {
        let document = crate::hive::document_id(doc).map_err(|_| DrawerError::NotADescriptor)?;
        let subject = Identifier::from(document);
        // While only keyhive admission events have arrived the hive cannot yet tell the document
        // from a group; re-evaluate on the access feed rather than following a bare delegation.
        match self.hive.known_as(subject).await {
            None | Some(Known::Delegated) => return Err(DrawerError::Absent),
            Some(Known::Document) => {}
            Some(Known::Agent) => return Err(DrawerError::NotADescriptor),
        }
        let shared = identifier(self.role(RoleKind::Shared)?);
        let grants = self.hive.delegations_about(&[subject]).await;
        Self::check_member_doc_grants(&grants[&subject], subject, proxy, shared)?;
        // The acting realm has a live Read supply. A relay reaches the document at Relay (it carries
        // the ciphertext) and does not read it; check before attempting the read below.
        if self
            .hive
            .agent_access_on(identifier(self.acting.group), subject)
            .await
            < Some(Power::Read)
        {
            return Err(DrawerError::Unreadable);
        }
        // An empty welcomed container has no content commits yet (missing or tree_rev == 0), so
        // there is no founding change to inspect. Once any commit arrives, check authorship below.
        if self
            .hive
            .doc_head_state(&document)
            .await
            .is_none_or(|head| head.tree_rev == 0)
        {
            return Ok(());
        }
        let (empty, author) = read_hydrated(&self.hive, doc, founding_authorship)
            .await
            .map_err(|error| DrawerError::Descriptor(error.to_string()))?
            .ok_or(DrawerError::Absent)?;
        if !empty {
            // Content at founding is only the participant's own: its author must hold Edit of the
            // proxy.
            let author = author.ok_or(DrawerError::NotADescriptor)?;
            if self.hive.agent_access_on(author, proxy).await < Some(Power::Edit) {
                return Err(DrawerError::NotADescriptor);
            }
        }
        Ok(())
    }

    /// The member document's control: the founding roots are exactly the proxy at `Edit` and
    /// `Shared` at `Read`, both live, and no other edge — root or grant — conveys `Edit`. Stricter
    /// than the roster shard check, which tolerates a revocable Curators `Edit`: here the participant
    /// is the sole writer, so a co-editor or a manager `Edit` fails the binding.
    fn check_member_doc_grants(
        edges: &[Delegated],
        subject: Identifier,
        proxy: Identifier,
        shared: Identifier,
    ) -> Result<(), DrawerError> {
        for edge in edges {
            if edge.issuer == subject {
                if !((edge.audience == proxy && edge.power == Power::Edit)
                    || (edge.audience == shared && edge.power == Power::Read))
                {
                    return Err(DrawerError::NotADescriptor);
                }
            } else if edge.conveys >= Some(Power::Edit) {
                return Err(DrawerError::NotADescriptor);
            }
        }
        let root = |audience, power| {
            edges.iter().any(|edge| {
                edge.issuer == subject
                    && edge.audience == audience
                    && edge.power == power
                    && edge.conveys == Some(power)
            })
        };
        if !root(proxy, Power::Edit) || !root(shared, Power::Read) {
            return Err(DrawerError::Absent);
        }
        Ok(())
    }
}

/// What the founding alone produced: whether it wrote any datum, and the node key it was authored
/// under (if that is a node key at all). The founder writes the whole founding under one actor; a
/// later participant edit is under a different actor, so reconstructing the changes of the founding
/// actor recovers the founding even when it is more than one change. An empty founding needs no
/// author; content at founding must be the participant's own.
fn founding_authorship(doc: &Automerge) -> Result<(bool, Option<Identifier>), String> {
    let changes = doc.get_changes(&[]);
    let root = changes
        .iter()
        .find(|change| change.deps().is_empty())
        .ok_or("the document has no founding change")?;
    let author = crate::doc::gate::node_key(root.actor_id())
        .and_then(|key| Identifier::from_bytes(*key.as_bytes()).ok());
    let founding: Vec<_> = changes
        .iter()
        .filter(|change| change.actor_id() == root.actor_id())
        .cloned()
        .collect();
    let mut at_founding = Automerge::new();
    at_founding
        .apply_changes(founding)
        .map_err(|error| error.to_string())?;
    let empty = match at_founding.get(ROOT, "datums") {
        Ok(Some((automerge::Value::Object(ObjType::Map), datums))) => {
            at_founding.keys(&datums).next().is_none()
        }
        _ => true,
    };
    Ok((empty, author))
}
