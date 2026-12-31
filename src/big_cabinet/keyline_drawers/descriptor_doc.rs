//! A drawer's descriptor as it sits in its doc: staging it, reading it back and rewriting it.
//!
//! The descriptor is the datum `org.example.daybook.drawer.descriptor/main` under the doc's
//! `datums` map, like every datum, so the doc stays an ordinary Cabinet doc. This layer stages it
//! without a dmeta attribution: the descriptor is authority-adjacent metadata whose truth is
//! checked against the graph (it must name the drawer it was found for, [`read`] callers check
//! that), not a claim a signature carries. The service layer that holds a capability may stage a
//! signed one instead, through [`found_drawer`](super::found::found_drawer)'s content closure.

use automerge::Automerge;
use automerge::ObjId;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_in;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::RoleKind;

use crate::schema::core_schema;

fn key() -> String {
    DatumKey::from_text(DrawerDescriptor::ID, "main")
        .expect("the descriptor key is well formed")
        .to_string()
}

/// Write `descriptor` into the transaction's doc, replacing the one there.
pub fn write(
    tx: &mut automerge::transaction::Transaction<'_>,
    descriptor: &DrawerDescriptor,
) -> Result<(), String> {
    let datums: ObjId = match tx.get(ROOT, "datums").map_err(|error| error.to_string())? {
        Some((automerge::Value::Object(ObjType::Map), datums)) => datums,
        Some(_) => return Err("datums is not a map".into()),
        None => tx
            .put_object(ROOT, "datums", ObjType::Map)
            .map_err(|error| error.to_string())?,
    };
    let value = serde_json::to_value(descriptor).expect("a descriptor serializes");
    reconcile_json_in(
        tx,
        core_schema(DrawerDescriptor::ID).compiled(),
        &datums,
        key().as_str().into(),
        value,
    )
    .map_err(|error| error.to_string())
}

/// A doc holding only `descriptor`: the first history of a drawer's descriptor doc.
pub fn stage(descriptor: &DrawerDescriptor) -> Result<Automerge, String> {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    match write(&mut tx, descriptor) {
        Ok(()) => {
            tx.commit();
            Ok(doc)
        }
        Err(error) => {
            tx.rollback();
            Err(error)
        }
    }
}

/// Bind each source independently to the descriptor's dependency-free change.
/// A later edit cannot establish a binding or let rotation skip a revocation.
/// A source switch would need explicit evidence of the transition.
#[derive(Default)]
pub(super) struct FoundingDirectory {
    pub roster: Option<DocId>,
    cipher_meta: Option<(DocId, GroupKey)>,
}

impl FoundingDirectory {
    pub fn member_metadata<'a>(
        &self,
        directory: &'a DrawerDescriptor,
        descriptor: &DocId,
    ) -> Option<&'a DocId> {
        let (expected, role) = self.cipher_meta.as_ref()?;
        let source = directory.cipher_meta.as_ref()?;
        let mut names = directory
            .roles
            .iter()
            .filter(|entry| entry.role == RoleKind::CipherMeta);
        if names.next()?.node != *role
            || names.next().is_some()
            || source != expected
            || source == descriptor
            || source == &directory.member_list
            || source == &directory.manager_meta
            || Some(source) == directory.roster.as_ref()
            || directory
                .inventories
                .iter()
                .any(|entry| entry.doc == *source)
        {
            return None;
        }
        Some(source)
    }
}

pub(super) fn founding(doc: &Automerge) -> Result<FoundingDirectory, String> {
    let datums = doc.get_all(ROOT, "datums").map_err(|e| e.to_string())?;
    let [(_, map)] = datums.as_slice() else {
        return Ok(FoundingDirectory::default());
    };
    let slots = doc.get_all(map, key()).map_err(|e| e.to_string())?;
    let [(_, slot)] = slots.as_slice() else {
        return Ok(FoundingDirectory::default());
    };
    let initial = doc
        .hash_for_opid(slot)
        .expect("a visible object has a change");
    if !doc
        .get_change_meta_by_hash(&initial)
        .expect("a visible change has metadata")
        .deps
        .is_empty()
    {
        return Ok(FoundingDirectory::default());
    }
    // Read only the directory fields at the founding change, not a history fork.
    // In particular an Automerge winner is not an unambiguous pointer.
    let source = |field: &str| -> Result<Option<DocId>, automerge::AutomergeError> {
        if doc.get_all(slot, field)?.len() != 1 {
            return Ok(None);
        }
        Ok(doc
            .get_at(slot, field, &[initial])?
            .and_then(|(value, _)| value.as_str()?.parse().ok()))
    };
    let member_role = || -> Result<Option<GroupKey>, automerge::AutomergeError> {
        // Hydration picks a winner. A conflicting role could hide another
        // Sensitive binding or another generation to revoke.
        let current = doc.get_all(slot, "roles")?;
        let [(automerge::Value::Object(ObjType::List), roles)] = current.as_slice() else {
            return Ok(None);
        };
        for entry in doc.list_range(roles, ..) {
            if entry.conflict
                || doc.get_all(entry.id(), "role")?.len() != 1
                || doc.get_all(entry.id(), "node")?.len() != 1
            {
                return Ok(None);
            }
        }
        let Some((automerge::Value::Object(ObjType::List), roles)) =
            doc.get_at(slot, "roles", &[initial])?
        else {
            return Ok(None);
        };
        let mut node = None;
        for entry in doc.list_range_at(&roles, .., &[initial]) {
            if doc
                .get_at(entry.id(), "role", &[initial])?
                .is_some_and(|(role, _)| role.as_str() == Some("cipherMeta"))
            {
                if node.is_some() {
                    return Ok(None);
                }
                node = doc
                    .get_at(entry.id(), "node", &[initial])?
                    .and_then(|(value, _)| value.as_str()?.parse().ok());
                if node.is_none() {
                    return Ok(None);
                }
            }
        }
        Ok(node)
    };
    Ok(FoundingDirectory {
        roster: source("roster").map_err(|e| e.to_string())?,
        cipher_meta: source("cipherMeta")
            .map_err(|e| e.to_string())?
            .zip(member_role().map_err(|e| e.to_string())?),
    })
}

/// The descriptor a doc holds, `None` if it holds none.
pub fn read(doc: &Automerge) -> Result<Option<DrawerDescriptor>, String> {
    let Some((automerge::Value::Object(ObjType::Map), datums)) =
        doc.get(ROOT, "datums").map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let key = key();
    if doc
        .get(&datums, key.as_str())
        .map_err(|error| error.to_string())?
        .is_none()
    {
        return Ok(None);
    }
    let value = hydrate_value(
        doc,
        &datums,
        key.as_str().into(),
        core_schema(DrawerDescriptor::ID).compiled(),
    )
    .map_err(|error| error.to_string())?;
    serde_json::from_value(value)
        .map(Some)
        .map_err(|error| error.to_string())
}
