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
async fn a_signed_roster_projects_through_the_worker_without_the_drawer_service() {
    use big_cabinet_core::drawer::DrawerAccess;
    use big_cabinet_core::drawer::DrawerChildEntry;
    use big_cabinet_core::drawer::DrawerDocEntry;

    let (hive, db, people) = test_hive::hive_with_db(&[11]).await;
    let device = people[0];
    let reservation = hive.reserve_doc();
    let source = doc_id(reservation.id());
    let target = DocId::new([42; 32]);
    let key = DatumKey::from_text(DrawerDocEntry::ID, target.to_string()).unwrap();
    let child = DatumKey::from_text(DrawerChildEntry::ID, target.to_string()).unwrap();
    let entry = serde_json::to_value(DrawerDocEntry::new(DrawerAccess::Read)).unwrap();
    let history = stage(
        &hive,
        device,
        &source,
        vec![
            (key.clone(), entry.clone()),
            (
                DatumKey::from_text(DrawerDocEntry::ID, "bad id").unwrap(),
                entry,
            ),
            (
                child.clone(),
                serde_json::to_value(DrawerChildEntry::new(DrawerAccess::Write)).unwrap(),
            ),
        ],
    )
    .await
    .unwrap();
    let receipt = history.get_heads();
    Founding::new()
        .reserved(&reservation)
        .with_history(history)
        .found(&hive, device)
        .await
        .unwrap();
    let index = test_hive::index(&db).await;
    let check = async {
        index
            .settled_through(&hive, &source, &receipt)
            .await
            .unwrap();
        let rows = || index.roster_entries(&source);
        assert_eq!(
            rows().await.unwrap(),
            BTreeMap::from([
                (key.clone(), DrawerAccess::Read),
                (child.clone(), DrawerAccess::Write),
            ])
        );
        // Unknown access remains a signed, portable value, not an actionable
        // entry. Replacing the same slot with known access reinstates the row.
        for (value, expected) in [("Future", None), ("Admin", Some(DrawerAccess::Admin))] {
            let (handle, edit) = prepare_as::<Infallible>(
                &hive,
                device,
                device,
                &source,
                vec![(key.clone(), serde_json::json!({"access": value}))],
                BTreeSet::new(),
            )
            .await
            .unwrap()
            .unwrap();
            handle.edit(device, edit).await.unwrap();
            let heads = handle.read(Automerge::get_heads).await.unwrap();
            index.settled_through(&hive, &source, &heads).await.unwrap();
            assert_eq!(rows().await.unwrap().get(&key).copied(), expected);
        }
        // Removing one slot must not touch a child entry for the same target.
        let (handle, removal) = prepare_as::<Infallible>(
            &hive,
            device,
            device,
            &source,
            vec![],
            BTreeSet::from([key]),
        )
        .await
        .unwrap()
        .unwrap();
        handle.edit(device, removal).await.unwrap();
        let heads = handle.read(Automerge::get_heads).await.unwrap();
        index.settled_through(&hive, &source, &heads).await.unwrap();
        assert_eq!(
            rows().await.unwrap(),
            BTreeMap::from([(child, DrawerAccess::Write)])
        );
        // A raw change can remove every signature without touching a single
        // content slot. The child must no longer be counted as verified.
        handle
            .edit(
                device,
                DocEdit::plain(|tx| {
                    use automerge::transaction::Transactable;
                    let datums = tx.get(automerge::ROOT, "datums")?.unwrap().1;
                    let meta = tx
                        .get(&datums, "org.example.daybook.dmeta/main")?
                        .unwrap()
                        .1;
                    tx.delete(&meta, "datums")?;
                    Ok(())
                }),
            )
            .await
            .unwrap();
        let heads = handle.read(Automerge::get_heads).await.unwrap();
        index.settled_through(&hive, &source, &heads).await.unwrap();
        assert!(rows().await.unwrap().is_empty());
    };
    index
        .run_until(
            Arc::clone(&hive),
            std::num::NonZeroUsize::MIN,
            check,
            &mut None,
        )
        .await
        .unwrap();
    // The previous worker missed deletion of the whole signature map. Its
    // stored child membership can still point to a valid, older revision.
    db.execute_batch(include_str!(
        "../index/datum_set/sqlite/fixtures/pre_roster.sql"
    ))
    .await
    .unwrap();
    sqlite_rs::Sql::new("UPDATE big_cabinet_datum_set_entries SET doc_heads = ")
        .bind(serde_json::to_vec(&receipt).unwrap())
        .execute(&db)
        .await
        .unwrap();
    let verify_upgrade = async {
        index
            .settled_through(&hive, &source, &receipt)
            .await
            .unwrap();
        assert!(index.roster_entries(&source).await.unwrap().is_empty());
    };
    index
        .run_until(
            Arc::clone(&hive),
            std::num::NonZeroUsize::MIN,
            verify_upgrade,
            &mut None,
        )
        .await
        .unwrap();
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_roster_missed_at_upgrade_backfills_when_a_reader_returns_without_new_heads() {
    use std::num::NonZeroUsize;

    use big_automata::rev::RevSource;
    use big_cabinet_core::drawer::DrawerAccess;
    use big_cabinet_core::drawer::DrawerDocEntry;

    let (hive, db, people) = test_hive::hive_with_db(&[19]).await;
    let device = people[0];
    let reservation = hive.reserve_doc();
    let source = doc_id(reservation.id());
    let key = DatumKey::from_text(DrawerDocEntry::ID, DocId::new([7; 32]).to_string()).unwrap();
    let entry = serde_json::to_value(DrawerDocEntry::new(DrawerAccess::Read)).unwrap();
    let history = stage(&hive, device, &source, vec![(key.clone(), entry)])
        .await
        .unwrap();
    let receipt = history.get_heads();
    Founding::new()
        .reserved(&reservation)
        .with_history(history)
        .found(&hive, device)
        .await
        .unwrap();
    let index = test_hive::index(&db).await;
    let parts = hive.automerge_heads_part_store();
    let walked = async {
        index
            .settled_through(&hive, &source, &receipt)
            .await
            .unwrap();
        loop {
            let state = hive.doc_head_state(&reservation.id()).await.unwrap();
            if state.automerge_heads_epoch > 0
                && state.automerge_heads_rev == state.tree_rev
                && index.source_revision().await.unwrap()
                    == RevSource::latest_rev(&parts).await.unwrap()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    };
    index
        .run_until(Arc::clone(&hive), NonZeroUsize::MIN, walked, &mut None)
        .await
        .unwrap();
    let position = index.source_revision().await.unwrap();
    // A pre-upgrade database has the original memberships and walk position,
    // but neither the derived rows nor the new tag checkpoints.
    db.execute_batch(include_str!(
        "../index/datum_set/sqlite/fixtures/pre_roster.sql"
    ))
    .await
    .unwrap();
    hive.unregister_individual(device).await;
    let check = async {
        assert!(index.roster_entries(&source).await.unwrap().is_empty());
        let mut settled = index.subscribe_settled();
        hive.register_individual(device).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), settled.changed())
            .await
            .expect("a returning reader wakes backfill")
            .unwrap();
        index
            .settled_through(&hive, &source, &receipt)
            .await
            .unwrap();
        assert_eq!(
            index.roster_entries(&source).await.unwrap(),
            BTreeMap::from([(key, DrawerAccess::Read)])
        );
        assert_eq!(RevSource::latest_rev(&parts).await.unwrap(), position);
    };
    index
        .run_until(Arc::clone(&hive), NonZeroUsize::MIN, check, &mut None)
        .await
        .unwrap();
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_add_removes_only_observed_veto_slots() {
    use big_cabinet_core::drawer::DrawerAccess;
    use big_cabinet_core::drawer::DrawerDocEntry;

    let (hive, people) = test_hive::people(2).await;
    let (alice, bob) = (people[0].device, people[1].device);
    let id = doc_id(hive.reserve_doc().id());
    // The payload is incidental: one positive slot seeds the shared datums map,
    // and each delist of the same document gets its own occurrence slot.
    let slot = |name| DatumKey::from_text(DrawerDocEntry::ID, name).unwrap();
    let entry = serde_json::to_value(DrawerDocEntry::new(DrawerAccess::Read)).unwrap();
    let positive = slot("doc");
    let veto_a = slot("doc-veto-1");
    let veto_b = slot("doc-veto-2");
    let mut left = stage(&hive, alice, &id, vec![(positive.clone(), entry.clone())])
        .await
        .unwrap();
    let mut right = left.fork();

    // Stage against each offline fork, not a live handle's latest heads.
    let write = async |doc: &mut Automerge, by: IndividualId, set, remove| {
        doc.set_actor(doc_actor(&by.to_bytes(), &id));
        let mut plan = Draft::new(by, by, set, remove)
            .unwrap()
            .against(doc)
            .unwrap()
            .plan(&hive, &id)
            .await
            .unwrap();
        let mut tx = doc.transaction();
        let claims = CODEC.stage(&mut tx, &mut plan, None).unwrap();
        tx.rollback();
        let signed = signatures(&hive, by, &claims).await.unwrap();
        let mut tx = doc.transaction();
        CODEC
            .stage(&mut tx, &mut plan, Some((&claims, &signed)))
            .unwrap();
        tx.commit();
    };
    // Distinguish a signed removal (Some(false)) from an unseen slot (None).
    let present =
        |doc: &Automerge, key: &DatumKey| match Gate::new(doc, &doc.get_heads()).verify(key) {
            Verdict::Accepted {
                native,
                datum_heads,
                ..
            } => (!datum_heads.is_empty()).then_some(native.is_some()),
            other => panic!("{key}: {other:?}"),
        };
    let add = async |doc: &mut Automerge| {
        let observed = [&veto_a, &veto_b]
            .into_iter()
            .filter(|key| present(doc, key) == Some(true))
            .cloned()
            .collect();
        write(doc, alice, vec![], observed).await;
    };
    for (doc, by, veto) in [(&mut left, alice, &veto_a), (&mut right, bob, &veto_b)] {
        write(
            doc,
            by,
            vec![(veto.clone(), entry.clone())],
            BTreeSet::new(),
        )
        .await;
        assert_eq!(present(doc, veto), Some(true));
    }

    // Alice can only remove her own veto while partitioned.
    assert_eq!(present(&left, &veto_b), None);
    add(&mut left).await;
    assert_eq!(present(&left, &veto_a), Some(false));
    left.merge(&mut right).unwrap();
    right.merge(&mut left).unwrap();
    for doc in [&left, &right] {
        assert_eq!(present(doc, &positive), Some(true));
        assert_eq!(present(doc, &veto_a), Some(false));
        assert_eq!(present(doc, &veto_b), Some(true));
    }

    // Only an explicit Add after seeing Bob's veto clears it on both replicas.
    add(&mut left).await;
    right.merge(&mut left).unwrap();
    for doc in [&left, &right] {
        assert_eq!(present(doc, &positive), Some(true));
        assert_eq!(present(doc, &veto_a), Some(false));
        assert_eq!(present(doc, &veto_b), Some(false));
    }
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
