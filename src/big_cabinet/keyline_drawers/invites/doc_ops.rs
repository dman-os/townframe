//! Automerge read, stage, and edit helpers for invite datums (`Invite`, `InviteBid`,
//! `InviteRecord`, `InviteAdmission`) under Cabinet's standard `datums` map.

use std::convert::Infallible;
use std::sync::Arc;

use automerge::Automerge;
use automerge::ObjId;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use automerge::transaction::Transaction;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_in;
use big_hive::DocEdit;
use big_hive::OpenOptions;
use big_hive::Plan;
use big_hive::document::Rejected;
use keyhive_core::principal::individual::id::IndividualId;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hive::Hive;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::invites::InviteHostError;
use crate::schema::core_schema;

fn datum_key<T: DatumMember>(slot: &str) -> String {
    DatumKey::from_text(T::ID, slot)
        .expect("invite datum slot is a well-formed DatumKey")
        .to_string()
}

pub(in crate::keyline_drawers) fn write_datum<T: DatumMember + Serialize>(
    tx: &mut Transaction<'_>,
    slot: &str,
    value: &T,
) -> Result<(), String> {
    let datums: ObjId = match tx.get(ROOT, "datums").map_err(|e| e.to_string())? {
        Some((automerge::Value::Object(ObjType::Map), datums)) => datums,
        Some(_) => return Err("datums is not a map".into()),
        None => tx
            .put_object(ROOT, "datums", ObjType::Map)
            .map_err(|e| e.to_string())?,
    };
    let json = serde_json::to_value(value).expect("invite datum serializes");
    reconcile_json_in(
        tx,
        core_schema(T::ID).compiled(),
        &datums,
        datum_key::<T>(slot).as_str().into(),
        json,
    )
    .map_err(|e| e.to_string())
}

pub(in crate::keyline_drawers) fn stage_datum<T: DatumMember + Serialize>(
    slot: &str,
    value: &T,
) -> Result<Automerge, String> {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    match write_datum(&mut tx, slot, value) {
        Ok(()) => {
            tx.commit();
            Ok(doc)
        }
        Err(err) => {
            tx.rollback();
            Err(err)
        }
    }
}

/// The `datums` map of `doc`, if it has the datum `key`. The value is not looked at.
pub(in crate::keyline_drawers) fn datums_holding(
    doc: &impl ReadDoc,
    key: &str,
) -> Result<Option<ObjId>, String> {
    let Some((automerge::Value::Object(ObjType::Map), datums)) =
        doc.get(ROOT, "datums").map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    let held = doc.get(&datums, key).map_err(|e| e.to_string())?.is_some();
    Ok(held.then_some(datums))
}

pub(in crate::keyline_drawers) fn read_datum<T: DatumMember + DeserializeOwned>(
    doc: &impl ReadDoc,
    slot: &str,
) -> Result<Option<T>, String> {
    let key = datum_key::<T>(slot);
    let Some(datums) = datums_holding(doc, &key)? else {
        return Ok(None);
    };
    let value = hydrate_value(
        doc,
        &datums,
        key.as_str().into(),
        core_schema(T::ID).compiled(),
    )
    .map_err(|e| e.to_string())?;
    serde_json::from_value(value)
        .map(Some)
        .map_err(|e| e.to_string())
}

/// A document's datums of one type, each with the slot it is stored under.
type BySlot<D> = Vec<(String, D)>;

pub(in crate::keyline_drawers) fn read_all_datums<T: DatumMember + DeserializeOwned>(
    doc: &Automerge,
) -> Result<BySlot<T>, String> {
    read_each_datum(doc)?
        .into_iter()
        .map(|(slot, datum)| Ok((slot, datum?)))
        .collect()
}

/// Every `T` in `doc` by slot, each with its own decode result, for a document whose other rows
/// still count when somebody wrote a bad one.
pub(in crate::keyline_drawers) fn read_each_datum<T: DatumMember + DeserializeOwned>(
    doc: &Automerge,
) -> Result<BySlot<Result<T, String>>, String> {
    let Some((automerge::Value::Object(ObjType::Map), datums)) =
        doc.get(ROOT, "datums").map_err(|e| e.to_string())?
    else {
        return Ok(Vec::new());
    };
    let schema = core_schema(T::ID);
    let schema = schema.compiled();
    let mut out = Vec::new();
    for key in doc.keys(&datums) {
        let Ok(parsed_key) = key.parse::<DatumKey>() else {
            continue;
        };
        if parsed_key.tag().as_str() == T::ID {
            let slot = String::from_utf8_lossy(parsed_key.slot_bytes()).into_owned();
            let datum = hydrate_value(doc, &datums, key.as_str().into(), schema)
                .map_err(|e| e.to_string())
                .and_then(|value| serde_json::from_value(value).map_err(|e| e.to_string()));
            out.push((slot, datum));
        }
    }
    Ok(out)
}

/// Read a hydrated document from `hive` without starting an empty document machine while
/// `tree_rev == 0`.
pub(in crate::keyline_drawers) async fn read_hydrated<R: Send + 'static>(
    hive: &Arc<Hive>,
    doc_id: &DocId,
    reader: impl FnOnce(&Automerge) -> Result<R, String> + Send + 'static,
) -> Result<Option<R>, HostError> {
    let document =
        crate::hive::document_id(doc_id).map_err(|_| HostError::NotADoc(doc_id.clone()))?;
    let Some(head_state) = hive.doc_head_state(&document).await else {
        return Ok(None);
    };
    if head_state.tree_rev == 0 {
        return Ok(None);
    }
    let handle = hive
        .get_doc(&document, OpenOptions::default())
        .await
        .map_err(|_| InviteHostError::Failed("hive is draining".into()))?;
    match handle.read(reader).await {
        Ok(Ok(value)) => Ok(Some(value)),
        Ok(Err(err)) => Err(InviteHostError::Failed(err).into()),
        Err(Rejected::Unreadable) => Ok(None),
        Err(other) => Err(InviteHostError::Failed(format!("{other:?}")).into()),
    }
}

/// Commit a datum edit into `doc_id` signed by `by`.
pub(in crate::keyline_drawers) async fn edit_hydrated(
    hive: &Arc<Hive>,
    doc_id: &DocId,
    by: IndividualId,
    edit: impl FnOnce(&mut Transaction<'_>) -> Result<(), String> + Send + 'static,
) -> Result<(), HostError> {
    let document =
        crate::hive::document_id(doc_id).map_err(|_| HostError::NotADoc(doc_id.clone()))?;
    let handle = hive
        .get_doc(&document, OpenOptions::default())
        .await
        .map_err(|_| InviteHostError::Failed("hive is draining".into()))?;
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.edit(
        &handle,
        by,
        DocEdit::<(), Infallible>::new(move |tx| {
            edit(tx).expect("invite datum write succeeds");
            Ok(())
        }),
    );
    hive.write_docs(plan)
        .await
        .map_err(|e| InviteHostError::Failed(format!("{e:?}")))?;
    Ok(())
}
