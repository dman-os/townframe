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
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_in;
use big_cabinet_core::drawer::node::DrawerDescriptor;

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

/// The first directory is fixed by the descriptor's founding change. Read one field at
/// that change, not the whole history. A missing field there means legacy; deleting it
/// later must not let a rotation skip revoking the old curators. A future source switch
/// will need explicit evidence of the transition, not just a replacement pointer.
pub(super) fn founding_roster(doc: &Automerge) -> Result<Option<big_cabinet_core::DocId>, String> {
    let datums = doc.get_all(ROOT, "datums").map_err(|e| e.to_string())?;
    let [(_, map)] = datums.as_slice() else {
        return Err("no unique descriptor map".into());
    };
    let slots = doc.get_all(map, key()).map_err(|e| e.to_string())?;
    let [(_, slot)] = slots.as_slice() else {
        return Err("no unique descriptor".into());
    };
    let initial = doc
        .hash_for_opid(slot)
        .expect("a visible object has a change");
    if !doc
        .get_change_meta_by_hash(&initial)
        .expect("a visible change has metadata")
        .deps
        .is_empty()
        || doc
            .get_all(slot, "roster")
            .map_err(|e| e.to_string())?
            .len()
            > 1
    {
        return Err("replaced or ambiguous roster directory".into());
    }
    doc.get_at(slot, "roster", &[initial])
        .map_err(|e| e.to_string())?
        .map(|(value, _)| {
            let id = value.as_str().ok_or("invalid founding roster ID")?;
            id.parse()
                .map_err(|_| "invalid founding roster ID".to_owned())
        })
        .transpose()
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
