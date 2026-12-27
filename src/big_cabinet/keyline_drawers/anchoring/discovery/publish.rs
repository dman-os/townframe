use big_hive::Plan;
use big_hive::Principal;
use big_hive::coordinator::PlanError;

use super::*;
use crate::hive::Founding;
use crate::hive::doc_id;
use crate::keyline_drawers::listing::sqlite;

/// Publish this device, or refresh a previous announcement in place. The caller
/// keeps the returned document id; no owner signature or listing is involved.
pub async fn announce(
    drawer: &OpenDrawer,
    previous: Option<DocId>,
    addresses: Vec<String>,
    expires_at: Timestamp,
) -> Result<DocId, Error> {
    publish(drawer, previous, addresses, expires_at, None).await
}

pub(in crate::keyline_drawers::anchoring) async fn announce_hosted(
    drawer: &OpenDrawer,
    previous: Option<DocId>,
    addresses: Vec<String>,
    expires_at: Timestamp,
    slot: [u8; 16],
) -> Result<DocId, Error> {
    publish(drawer, previous, addresses, expires_at, Some(slot)).await
}

async fn publish(
    drawer: &OpenDrawer,
    previous: Option<DocId>,
    routes: Vec<String>,
    expires_at: Timestamp,
    slot: Option<[u8; 16]>,
) -> Result<DocId, Error> {
    addresses(&routes).ok_or(Error::Terms)?;
    let scope = Scope::new(drawer).await.ok_or(Error::Standing)?;
    let realm = drawer.acting();
    let hive = drawer.hive();
    let proxy = Identifier::from_bytes(realm.group.0).map_err(|_| Error::Standing)?;
    let card = hive.local_keyhive_contact_card(realm.device).await;
    let node_key = DatumKey::from_text(NodeAddress::ID, "main").unwrap();
    let key = DatumKey::from_text(DrawerAnchor::ID, "main").unwrap();
    let mut anchor = DrawerAnchor {
        drawer: realm.drawer.node(),
        member: realm.group,
        nodes: vec![DatumReference::new(
            ReferenceDocId::SelfDoc,
            node_key.clone(),
        )],
        expires_at,
        extra: Default::default(),
    };
    let mut node = NodeAddress {
        contact_card: encode_b64url(&card.to_bytes()),
        addresses: routes,
        extra: Default::default(),
    };
    let mut values = Vec::new();
    if let Some(doc) = previous {
        if !scope.owned(hive, &doc, proxy).await {
            return Err(Error::Standing);
        }
        let route = |datum_key| DatumRoute {
            doc_id: doc.clone(),
            datum_key,
        };
        let old = read::<DrawerAnchor>(hive, &route(key.clone()))
            .await
            .map_err(Box::new)?
            .ok_or(Error::Standing)?;
        if old.drawer != anchor.drawer || old.member != anchor.member || old.nodes != anchor.nodes {
            return Err(Error::Standing);
        }
        let old_node = read::<NodeAddress>(hive, &route(node_key.clone()))
            .await
            .map_err(Box::new)?
            .ok_or(Error::Standing)?;
        anchor.extra.clone_from(&old.extra);
        node.extra.clone_from(&old_node.extra);
        // Reconciliation may run again because of our own write. Don't move a
        // signature frontier (or an address's referrers) without a real edit.
        if old != anchor {
            values.push((key, serde_json::to_value(anchor).unwrap()));
        }
        if old_node != node {
            values.push((node_key, serde_json::to_value(node).unwrap()));
        }
        if !values.is_empty() {
            signed::edit(hive, realm.device, &doc, values)
                .await
                .map_err(Error::Identity)?;
        }
        return Ok(doc);
    }

    let reservation = hive.reserve_doc();
    let doc = doc_id(reservation.id());
    values.push((key, serde_json::to_value(anchor).unwrap()));
    values.push((node_key, serde_json::to_value(node).unwrap()));
    let history = signed::stage(hive, realm.device, &doc, values)
        .await
        .map_err(Error::Identity)?;
    let mut plan = Plan::<_, Error>::new(hive);
    plan.found(
        realm.steward,
        Founding::new()
            .rooted(vec![
                (Principal::Id(proxy), Power::Edit),
                (Principal::Id(scope.shared), Power::Read),
            ])
            .with_history(history)
            .reserved(&reservation)
            .into_new_doc(),
    )
    .map_err(|e| Error::Identity(e.to_string()))?;
    if let Some(slot) = slot {
        // Losing the slot race rolls back the document and both of its grants.
        let bytes = doc.as_bytes().to_vec();
        plan.with_rows(move |tx| {
            let bytes = bytes.clone();
            Box::pin(async move {
                let changed = sqlite::found_anchor_service(tx, bytes, slot.to_vec()).await?;
                if changed.rows_affected != 1 {
                    return Err(Error::Conflict);
                }
                Ok(())
            })
        });
    }
    hive.write_docs(plan).await.map_err(|error| match error {
        PlanError::Rows(err) => err,
        other => Error::Identity(format!("{other:?}")),
    })?;
    Ok(doc)
}
