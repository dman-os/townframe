use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;

use super::*;
use crate::doc::ClaimHistoryResult;
use crate::doc::reconstruct_current_claims;
use crate::hive::Founding;
use crate::hive::doc_id;
use crate::hive::test_support::TestHive;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::test_hive;

fn value(slot: &str, route: &str) -> (DatumKey, serde_json::Value) {
    (
        DatumKey::from_text(NodeTicket::ID, slot).unwrap(),
        serde_json::json!({"contactCard": "key", "addresses": [format!("dnode:iroh:{route}")]}),
    )
}

fn check(doc: &Automerge, id: &DocId, device: IndividualId, slot: &str, route: &str) {
    let key = value(slot, route).0;
    let heads = doc.get_heads();
    let verdict = Gate::new(doc, &heads).verify(&key);
    assert!(
        matches!(
            verdict,
            Verdict::Accepted {
                native: Some(_),
                ..
            }
        ),
        "{verdict:?}"
    );
    let claims = reconstruct_current_claims(doc, &key, &heads, HistoryBudget::default()).unwrap();
    let [entry] = claims.as_slice() else {
        panic!("expected one current signature")
    };
    let ClaimHistoryResult::Accepted(claim) = &entry.result else {
        panic!("{entry:?}")
    };
    assert_eq!(claim.actor_public_key.as_bytes(), &device.to_bytes());
    assert_eq!(&claim.claim.origin_document, id);
    let raw = read_datum::<NodeTicket>(doc, slot).unwrap().unwrap();
    assert_eq!(serde_json::to_value(raw).unwrap(), value(slot, route).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn device_signs_the_history_and_only_changed_slots_in_an_edit() {
    let test = TestHive::open(42).await;
    let hive = &test.hive;
    let by = test.who;
    let reservation = hive.reserve_doc();
    let id = doc_id(reservation.id());
    let history = stage(
        hive,
        by,
        &id,
        vec![value("main", "first"), value("other", "same")],
    )
    .await
    .unwrap();
    check(&history, &id, by, "main", "first");
    check(&history, &id, by, "other", "same");
    let original = history.get_heads();
    Founding::new()
        .reserved(&reservation)
        .with_history(history)
        .found(hive, by)
        .await
        .unwrap();
    let handle = hive
        .get_doc(&reservation.id(), OpenOptions::default())
        .await
        .unwrap();
    let changes = || vec![value("main", "second"), value("other", "same")];
    let (prepared, stale) = prepare::<Infallible>(hive, by, &id, changes())
        .await
        .unwrap()
        .unwrap();
    edit(hive, by, &id, changes()).await.unwrap();
    assert!(matches!(
        prepared.edit(by, stale).await,
        Err(big_hive::coordinator::PlanError::Refused {
            why: big_hive::document::Rejected::HeadsMoved { .. },
            ..
        })
    ));
    let edited = handle.read(Automerge::get_heads).await.unwrap();
    assert_ne!(edited, original);
    edit(hive, by, &id, changes()).await.unwrap();
    handle.read(move |doc| {
        assert_eq!(doc.get_heads(), edited);
        check(doc, &id, by, "main", "second");
        check(doc, &id, by, "other", "same");
        let other = value("other", "same").0;
        assert!(matches!(Gate::new(doc, &edited).verify(&other), Verdict::Accepted { datum_heads, .. } if datum_heads == original));
    }).await.unwrap();
    drop((prepared, handle));
    test.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steward_authored_edit_carries_the_devices_signature() {
    let (hive, people) = test_hive::people(1).await;
    let test_hive::Person { steward, device } = people[0];
    let document = Founding::new().found(&hive, steward).await.unwrap();
    let id = doc_id(document);
    let (handle, edit) = prepare_as::<Infallible>(
        &hive,
        device,
        steward,
        &id,
        vec![value("main", "device")],
        Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    handle.edit(steward, edit).await.unwrap();
    let checked = id.clone();
    handle
        .read(move |doc| check(doc, &checked, device, "main", "device"))
        .await
        .unwrap();
    drop(handle);

    // A removal is signed too, so the same datum can be written again.
    let main = value("main", "again");
    let prepared = async |set, remove| {
        prepare_as::<Infallible>(&hive, device, steward, &id, set, remove)
            .await
            .unwrap()
    };
    let removed = || BTreeSet::from([main.0.clone()]);
    let (handle, edit) = prepared(vec![], removed()).await.unwrap();
    handle.edit(steward, edit).await.unwrap();
    drop(handle);
    assert!(prepared(vec![], removed()).await.is_none(), "it is gone");
    let (handle, edit) = prepared(vec![main.clone()], BTreeSet::new()).await.unwrap();
    handle.edit(steward, edit).await.unwrap();
    let checked = id.clone();
    handle
        .read(move |doc| check(doc, &checked, device, "main", "again"))
        .await
        .unwrap();
    drop(handle);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn matching_unsigned_content_is_not_a_successful_no_op() {
    let test = TestHive::open(43).await;
    let data = value("main", "untrusted");
    let raw: NodeTicket = serde_json::from_value(data.1.clone()).unwrap();
    let unsigned = crate::keyline_drawers::invites::doc_ops::stage_datum("main", &raw).unwrap();
    let original = unsigned.get_heads();
    let document = Founding::new()
        .with_history(unsigned)
        .found(&test.hive, test.who)
        .await
        .unwrap();
    let id = doc_id(document);
    assert!(edit(&test.hive, test.who, &id, vec![data]).await.is_err());
    let handle = test
        .hive
        .get_doc(&document, OpenOptions::default())
        .await
        .unwrap();
    assert_eq!(handle.read(Automerge::get_heads).await.unwrap(), original);
    drop(handle);
    test.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_index_follows_a_signed_anchor_to_the_selected_devices_address() {
    use big_cabinet_core::DatumReference;
    use big_cabinet_core::ReferenceDocId;
    use big_cabinet_core::anchoring::DrawerAnchor;
    use big_cabinet_core::drawer::GroupKey;

    use crate::index::datum_ref::DatumRefQuery;
    use crate::index::datum_set::DatumSetQuery;

    let (hive, db, people) = test_hive::hive_with_db(&[11, 22]).await;
    let device = people[1];
    let reservation = hive.reserve_doc();
    let id = doc_id(reservation.id());
    let node = value("main", "device");
    let address = node.0.clone();
    let key = DatumKey::from_text(DrawerAnchor::ID, "main").unwrap();
    let anchor = DrawerAnchor {
        drawer: GroupKey([1; 32]),
        member: GroupKey([2; 32]),
        nodes: vec![DatumReference::new(
            ReferenceDocId::SelfDoc,
            address.clone(),
        )],
        expires_at: jiff::Timestamp::from_second(1000).unwrap(),
        extra: Default::default(),
    };
    let doc = stage(
        &hive,
        device,
        &id,
        vec![node, (key.clone(), serde_json::to_value(anchor).unwrap())],
    )
    .await
    .unwrap();
    check(&doc, &id, device, "main", "device");
    Founding::new()
        .reserved(&reservation)
        .with_history(doc)
        .found(&hive, people[0])
        .await
        .unwrap();

    let index = test_hive::index(&db).await;
    let refs = &index.references;
    let mut settled = index.subscribe_settled();
    // This hive holds just the one document. The worker notifies after both
    // its datum frontiers and its resolved reference edges have committed.
    index
        .run_until(
            Arc::clone(&hive),
            std::num::NonZeroUsize::MIN,
            async move {
                settled.changed().await.unwrap();
            },
            &mut None,
        )
        .await
        .unwrap();
    let records = index.query(DatumSetQuery::Doc(id.clone())).await.unwrap();
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|record| !record.datum_heads.is_empty()));
    let edges = refs
        .query(DatumRefQuery::OriginDoc(id.clone()))
        .await
        .unwrap();
    let [edge] = edges.as_slice() else {
        panic!("{edges:?}")
    };
    assert_eq!(edge.origin.datum_key, key);
    assert_eq!(edge.path, "/nodes/0");
    assert_eq!(edge.target.doc_id, id);
    assert_eq!(edge.target.datum_key, address);
    hive.shutdown().await;
}
