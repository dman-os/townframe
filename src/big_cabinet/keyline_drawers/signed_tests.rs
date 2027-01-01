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
    use big_cabinet_core::drawer::DrawerChildEntry;
    use big_cabinet_core::drawer::DrawerDocEntry;

    use crate::index::datum_set::RosterEntry;

    let (hive, db, people) = test_hive::hive_with_db(&[11]).await;
    let device = people[0];
    let reservation = hive.reserve_doc();
    let source = doc_id(reservation.id());
    let target = DocId::new([42; 32]);
    let key = DatumKey::from_text(DrawerDocEntry::ID, target.to_string()).unwrap();
    let child = DatumKey::from_text(DrawerChildEntry::ID, target.to_string()).unwrap();
    let entry = serde_json::to_value(DrawerDocEntry::listed()).unwrap();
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
                serde_json::to_value(DrawerChildEntry::listed()).unwrap(),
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
        let listed = RosterEntry {
            listed: true,
            removed: false,
        };
        assert_eq!(
            rows().await.unwrap(),
            BTreeMap::from([(key.clone(), listed), (child.clone(), listed)])
        );
        // Neither listed nor removed retracts the row; restoring `empty: true` reinstates it.
        for (value, expected) in [
            (serde_json::json!({"empty": false, "removals": {}}), false),
            (serde_json::json!({"empty": true, "removals": {}}), true),
        ] {
            let (handle, edit) = prepare_as::<Infallible>(
                &hive,
                device,
                device,
                &source,
                vec![(key.clone(), value)],
                BTreeSet::new(),
            )
            .await
            .unwrap()
            .unwrap();
            handle.edit(device, edit).await.unwrap();
            let heads = handle.read(Automerge::get_heads).await.unwrap();
            index.settled_through(&hive, &source, &heads).await.unwrap();
            assert_eq!(rows().await.unwrap().contains_key(&key), expected);
        }
        // An editorial removal lives in `removals` inside the same entry slot: both flags show
        // up in the single row, leaving the difference to the reader.
        let at: jiff::Timestamp = "2026-12-31T12:00:00Z".parse().unwrap();
        let mut with_removal = DrawerDocEntry::listed();
        with_removal.removals.insert("first-occurrence".into(), at);
        let (handle, edit) = prepare_as::<Infallible>(
            &hive,
            device,
            device,
            &source,
            vec![(key.clone(), serde_json::to_value(&with_removal).unwrap())],
            BTreeSet::new(),
        )
        .await
        .unwrap()
        .unwrap();
        handle.edit(device, edit).await.unwrap();
        let heads = handle.read(Automerge::get_heads).await.unwrap();
        index.settled_through(&hive, &source, &heads).await.unwrap();
        assert_eq!(
            rows().await.unwrap().get(&key).copied(),
            Some(RosterEntry {
                listed: true,
                removed: true,
            })
        );
        // A removal-only stub (no `empty`) projects `listed: false, removed: true`.
        let stub = DrawerDocEntry::removed("cross-shard", at);
        let (handle, edit) = prepare_as::<Infallible>(
            &hive,
            device,
            device,
            &source,
            vec![(key.clone(), serde_json::to_value(&stub).unwrap())],
            BTreeSet::new(),
        )
        .await
        .unwrap()
        .unwrap();
        handle.edit(device, edit).await.unwrap();
        let heads = handle.read(Automerge::get_heads).await.unwrap();
        index.settled_through(&hive, &source, &heads).await.unwrap();
        assert_eq!(
            rows().await.unwrap().get(&key).copied(),
            Some(RosterEntry {
                listed: false,
                removed: true,
            })
        );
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
        assert_eq!(rows().await.unwrap(), BTreeMap::from([(child, listed)]));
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
    use big_cabinet_core::drawer::DrawerDocEntry;

    let (hive, db, people) = test_hive::hive_with_db(&[19]).await;
    let device = people[0];
    let reservation = hive.reserve_doc();
    let source = doc_id(reservation.id());
    let key = DatumKey::from_text(DrawerDocEntry::ID, DocId::new([7; 32]).to_string()).unwrap();
    let entry = serde_json::to_value(DrawerDocEntry::listed()).unwrap();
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
            BTreeMap::from([(
                key,
                crate::index::datum_set::RosterEntry {
                    listed: true,
                    removed: false,
                },
            )])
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
    use big_cabinet_core::drawer::node::DrawerId;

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
        drawer: DrawerId::new([1; 32]),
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

#[tokio::test(flavor = "multi_thread")]
async fn roster_shard_links_project_retract_and_backfill_through_the_worker() {
    use big_cabinet_core::drawer::DrawerRosterShard;

    let (hive, db, people) = test_hive::hive_with_db(&[29]).await;
    let device = people[0];
    let reservation = hive.reserve_doc();
    let source = doc_id(reservation.id());
    let target = DocId::new([77; 32]);
    let invalid_target = DocId::new([78; 32]);
    let key = DatumKey::from_text(DrawerRosterShard::ID, target.to_string()).unwrap();
    let invalid_key =
        DatumKey::from_text(DrawerRosterShard::ID, invalid_target.to_string()).unwrap();
    let shard_value = serde_json::to_value(DrawerRosterShard::link()).unwrap();
    let doc = stage(
        &hive,
        device,
        &source,
        vec![
            (key.clone(), shard_value),
            (invalid_key.clone(), serde_json::json!({"empty": false})),
        ],
    )
    .await
    .unwrap();
    let document = Founding::new()
        .reserved(&reservation)
        .with_history(doc)
        .found(&hive, device)
        .await
        .unwrap();
    let handle = hive
        .get_doc(&document, OpenOptions::default())
        .await
        .unwrap();
    let index = test_hive::index(&db).await;
    let check = async {
        let heads = handle.read(Automerge::get_heads).await.unwrap();
        index.settled_through(&hive, &source, &heads).await.unwrap();
        assert_eq!(
            index.roster_shards(&source).await.unwrap(),
            BTreeSet::from([target.clone()]),
            "only valid DrawerRosterShard slots project"
        );

        // Signed removal retracts the shard link in the same transaction.
        let (_, remove_edit) = prepare_as::<std::convert::Infallible>(
            &hive,
            device,
            device,
            &source,
            vec![],
            BTreeSet::from([key]),
        )
        .await
        .unwrap()
        .expect("signed removal of shard link");
        handle.edit(device, remove_edit).await.unwrap();
        let after_remove = handle.read(Automerge::get_heads).await.unwrap();
        index
            .settled_through(&hive, &source, &after_remove)
            .await
            .unwrap();
        assert!(index.roster_shards(&source).await.unwrap().is_empty());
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
    drop(handle);
    hive.shutdown().await;
}

/// Concurrent edits to one `docEntry/<id>` slot merge inside `Gate` by Automerge's map rules:
/// independent removal keys both survive, re-adding deletes only the keys its base observed
/// (keeping an unseen concurrent removal), and a fresh removal key while already removed is never
/// skipped as a no-op by `Draft::against`.
#[test]
fn concurrent_entry_removals_merge_and_preserve_unseen_keys_in_gate() {
    use big_cabinet_core::drawer::DrawerDocEntry;
    use ed25519_dalek::Signer;
    use ed25519_dalek::SigningKey;

    let source = DocId::new([91; 32]);
    let target = DocId::new([92; 32]);
    let key = DatumKey::from_text(DrawerDocEntry::ID, target.to_string()).unwrap();
    let t1: jiff::Timestamp = "2026-12-31T10:00:00Z".parse().unwrap();
    let t2: jiff::Timestamp = "2026-12-31T11:00:00Z".parse().unwrap();
    let t3: jiff::Timestamp = "2026-12-31T12:00:00Z".parse().unwrap();

    let apply = |doc: &mut Automerge, by: u8, entry: &DrawerDocEntry| -> bool {
        let device = SigningKey::from_bytes(&[by; 32]);
        let id = IndividualId::try_from(device.verifying_key()).unwrap();
        let sign = |bytes: &[u8]| {
            SignatureBytes::try_from(device.sign(bytes).to_bytes().as_slice()).unwrap()
        };
        doc.set_actor(doc_actor(&id.to_bytes(), &source));
        let draft = Draft::new(
            id,
            id,
            vec![(key.clone(), serde_json::to_value(entry).unwrap())],
            BTreeSet::new(),
        )
        .unwrap()
        .against(doc)
        .unwrap();
        if draft.set.is_empty() && draft.remove.is_empty() {
            return false;
        }
        let attribution = Attribution {
            issuer: draft.issuer,
            actor_uuid: draft.actor.unwrap_or_default(),
            pubkey: draft.public_key,
            actor_url: draft.url,
        };
        let certificate = attribution
            .certificate(sign(&attribution.signing_bytes().unwrap()))
            .unwrap();
        let actor = Actor {
            certificate,
            actor_id: attribution.actor_uuid,
            public_key: attribution.pubkey,
            url: attribution.actor_url,
            parent_actor_id: None,
        };
        let mut plan = Plan::change_datums(
            source.clone(),
            id,
            actor,
            draft.set,
            draft.remove,
            draft.predecessors,
        );
        let mut tx = doc.transaction();
        let claims = CODEC.stage(&mut tx, &mut plan, None).unwrap();
        tx.rollback();
        let signed = claims
            .iter()
            .map(|(k, c)| (k.clone(), sign(&c.signing_bytes().unwrap())))
            .collect();
        let mut tx = doc.transaction();
        CODEC
            .stage(&mut tx, &mut plan, Some((&claims, &signed)))
            .unwrap();
        tx.commit();
        true
    };

    let read_entry = |doc: &Automerge| -> DrawerDocEntry {
        let heads = doc.get_heads();
        match Gate::new(doc, &heads).verify(&key) {
            Verdict::Accepted {
                native: Some(_), ..
            } => {}
            other => panic!("expected Gate to accept merged entry, got {other:?}"),
        }
        let (_, datums) = doc.get(automerge::ROOT, "datums").unwrap().unwrap();
        let raw = hydrate_value(
            doc,
            &datums,
            key.to_string().as_str().into(),
            SchemaRepo::open([])
                .unwrap()
                .resolve_for_read(DrawerDocEntry::ID)
                .unwrap()
                .compiled(),
        )
        .unwrap();
        serde_json::from_value(raw).unwrap()
    };

    // Start from a listed entry carrying an empty `removals` map object.
    let mut alice = Automerge::new();
    assert!(apply(&mut alice, 1, &DrawerDocEntry::listed()));
    let mut bob = alice.fork();

    // Two concurrent removals write distinct keys; both survive after merge.
    let mut alice_rem = DrawerDocEntry::listed();
    alice_rem.removals.insert("rem-a".into(), t1);
    assert!(apply(&mut alice, 1, &alice_rem));

    let mut bob_rem = DrawerDocEntry::listed();
    bob_rem.removals.insert("rem-b".into(), t2);
    assert!(apply(&mut bob, 2, &bob_rem));

    alice.merge(&mut bob).unwrap();
    let merged = read_entry(&alice);
    assert!(merged.is_listed());
    assert_eq!(
        merged.removals,
        BTreeMap::from([("rem-a".into(), t1), ("rem-b".into(), t2)])
    );

    // Fork at the merged state carrying `rem-a` and `rem-b`. Re-adding from `stale` deletes
    // those two keys inside the existing map; `rem-c`, added concurrently with a fresh key on
    // `fresh` (not skipped as a no-op by `Draft::against`), survives the merge.
    let mut stale = alice.fork();
    let mut fresh = alice.fork();
    assert!(apply(&mut stale, 3, &DrawerDocEntry::listed()));

    let mut again = read_entry(&fresh);
    again.removals.insert("rem-c".into(), t3);
    assert!(apply(&mut fresh, 4, &again));

    fresh.merge(&mut stale).unwrap();
    let after = read_entry(&fresh);
    assert!(after.is_listed());
    assert_eq!(after.removals, BTreeMap::from([("rem-c".into(), t3)]));
}

#[test]
fn distinct_slots_and_removal_only_edits_reuse_actor_uuid_per_device_and_writer() {
    use ed25519_dalek::Signer;
    use ed25519_dalek::SigningKey;

    let source = DocId::new([95; 32]);
    let apply = |doc: &mut Automerge,
                 device_seed: u8,
                 writer_seed: u8,
                 set: Vec<(DatumKey, Value)>,
                 remove: BTreeSet<DatumKey>|
     -> Uuid7 {
        let device_key = SigningKey::from_bytes(&[device_seed; 32]);
        let writer_key = SigningKey::from_bytes(&[writer_seed; 32]);
        let device_id = IndividualId::try_from(device_key.verifying_key()).unwrap();
        let writer_id = IndividualId::try_from(writer_key.verifying_key()).unwrap();
        let sign = |key: &SigningKey, bytes: &[u8]| {
            SignatureBytes::try_from(key.sign(bytes).to_bytes().as_slice()).unwrap()
        };
        doc.set_actor(doc_actor(&writer_id.to_bytes(), &source));
        let draft = Draft::new(device_id, writer_id, set, remove)
            .unwrap()
            .against(doc)
            .unwrap();
        assert!(
            !draft.set.is_empty() || !draft.remove.is_empty(),
            "expected a non-empty draft"
        );
        let attribution = Attribution {
            issuer: draft.issuer,
            actor_uuid: draft.actor.unwrap_or_default(),
            pubkey: draft.public_key,
            actor_url: draft.url,
        };
        let certificate = attribution
            .certificate(sign(&writer_key, &attribution.signing_bytes().unwrap()))
            .unwrap();
        let actor = Actor {
            certificate,
            actor_id: attribution.actor_uuid,
            public_key: attribution.pubkey,
            url: attribution.actor_url,
            parent_actor_id: None,
        };
        let mut plan = Plan::change_datums(
            source.clone(),
            writer_id,
            actor,
            draft.set,
            draft.remove,
            draft.predecessors,
        );
        let mut tx = doc.transaction();
        let claims = CODEC.stage(&mut tx, &mut plan, None).unwrap();
        tx.rollback();
        let signed = claims
            .iter()
            .map(|(k, c)| (k.clone(), sign(&device_key, &c.signing_bytes().unwrap())))
            .collect();
        let mut tx = doc.transaction();
        CODEC
            .stage(&mut tx, &mut plan, Some((&claims, &signed)))
            .unwrap();
        tx.commit();
        attribution.actor_uuid
    };

    let mut doc = Automerge::new();
    let slot_a = value("a", "first");
    let u1 = apply(&mut doc, 1, 10, vec![slot_a.clone()], BTreeSet::new());
    let u2 = apply(&mut doc, 1, 10, vec![value("b", "second")], BTreeSet::new());
    assert_eq!(
        u2, u1,
        "editing a distinct slot by the same (device, writer) reuses actor_uuid"
    );
    let u3 = apply(&mut doc, 1, 10, vec![], BTreeSet::from([slot_a.0.clone()]));
    assert_eq!(
        u3, u1,
        "removal-only edit by the same (device, writer) reuses actor_uuid"
    );
    let u_dev = apply(
        &mut doc,
        2,
        10,
        vec![value("c", "other-device")],
        BTreeSet::new(),
    );
    assert_ne!(u_dev, u1, "different device gets its own actor_uuid");
    let u_wri = apply(
        &mut doc,
        1,
        20,
        vec![value("d", "other-writer")],
        BTreeSet::new(),
    );
    assert_ne!(u_wri, u1, "different writer gets its own actor_uuid");
    assert_ne!(u_wri, u_dev);

    let (_, datums) = doc.get(automerge::ROOT, "datums").unwrap().unwrap();
    let (_, dmeta) = doc.get(&datums, DMETA_KEY).unwrap().unwrap();
    let (_, actors) = doc.get(&dmeta, "actors").unwrap().unwrap();
    let actor_ids: BTreeSet<String> = doc.keys(&actors).collect();
    assert_eq!(
        actor_ids,
        BTreeSet::from([u1.to_string(), u_dev.to_string(), u_wri.to_string()])
    );

    let heads = doc.get_heads();
    for (key, expected) in [
        (slot_a.0, u1),
        (value("b", "second").0, u1),
        (value("c", "other-device").0, u_dev),
        (value("d", "other-writer").0, u_wri),
    ] {
        let claims =
            reconstruct_current_claims(&doc, &key, &heads, HistoryBudget::default()).unwrap();
        let [entry] = claims.as_slice() else {
            panic!("expected one current signature for {key}");
        };
        let ClaimHistoryResult::Accepted(claim) = &entry.result else {
            panic!("{entry:?}");
        };
        assert_eq!(claim.signature.actor_uuid, expected, "slot {key}");
    }
}
