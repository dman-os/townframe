use super::*;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use crate::hive::test_support::TestHive;
use crate::index::DatumRefQuery;
use crate::index::DatumRefStore;
use automerge::transaction::Transactable;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::BranchPath;
use big_cabinet_core::dpath::DpathClaim;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use sqlite_rs::IntoValue;

/// An empty schema repo: these tests project memberships, and a tag with no known schema
/// declares no reference position, so nothing here extracts edges. The reference tests below
/// build their own repo.
fn schemas() -> Arc<SchemaRepo> {
    Arc::new(SchemaRepo::open(Vec::new()).unwrap())
}

const NOTE: &str = "org.example.note";

fn key(name: &str) -> DatumKey {
    format!("{NOTE}/{name}").parse().unwrap()
}

/// A repo whose `org.example.note` declares a `datumRef` position: the settle, removal, and
/// backfill paths extract and clear edges only for tags whose schema is known to declare one.
fn ref_schemas() -> Arc<SchemaRepo> {
    let lexicon = serde_json::json!({
        "lexicon": 1,
        "id": NOTE,
        "defs": {"main": {"type": "record", "key": "tid", "record": {
            "type": "object",
            "required": ["value"],
            "properties": {
                "value": {"type": "string"},
                "link": {"type": "ref", "ref": "org.example.daybook.defs#datumRef"}
            }
        }}}
    });
    Arc::new(
        SchemaRepo::open([crate::schema::SchemaRegistrationGroup::new(
            None,
            [crate::schema::SchemaRegistration::new(NOTE, lexicon)],
            Vec::new(),
        )])
        .unwrap(),
    )
}

fn ephemeral() -> Database {
    sqlite_rs::SqliteRuntime::new(Default::default())
        .ephemeral(&[])
        .unwrap()
}

fn route(doc: u8, name: &str) -> DatumRoute {
    DatumRoute {
        doc_id: DocId::new([doc; 32]),
        datum_key: key(name),
    }
}

fn edge(origin: &DatumRoute, target: &DatumRoute) -> DatumRefEdge {
    DatumRefEdge {
        origin: origin.clone(),
        path: "/link".to_owned(),
        target: target.clone(),
        ref_heads: vec![ChangeHash([7; 32])],
    }
}

/// Put rows in the shared edge table directly: the removal and backfill paths must react to
/// edges a previous projection wrote, however they got there.
async fn seed_edges(sql: &Database, edges: &[DatumRefEdge]) {
    for edge in edges {
        Sql::new(
            r#"INSERT INTO big_cabinet_datum_ref_edges (
                   origin_doc
                 , origin_datum
                 , origin_path
                 , target_doc
                 , target_datum
                 , ref_heads
               ) VALUES "#,
        )
        .bind_list([
            edge.origin.doc_id.to_string().into_value(),
            edge.origin.datum_key.to_string().into_value(),
            edge.path.clone().into_value(),
            edge.target.doc_id.to_string().into_value(),
            edge.target.datum_key.to_string().into_value(),
            serde_json::to_vec(&edge.ref_heads).unwrap().into_value(),
        ])
        .execute(sql)
        .await
        .unwrap();
    }
}

fn heads_clock(doc: &Automerge, heads: &[automerge::ChangeHash]) -> u64 {
    heads
        .iter()
        .filter_map(|head| doc.get_change_by_hash(head))
        .map(|change| change.max_op())
        .max()
        .unwrap_or(0)
}

fn state(doc: &Automerge) -> DocState {
    let mut heads = doc.get_heads();
    heads.sort_unstable();
    DocState {
        heads: Some(heads),
        epoch: None,
    }
}

fn fixture() -> (Automerge, ObjId, ObjId, ObjId) {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let datums = tx.put_object(ROOT, "datums", ObjType::Map).unwrap();
    let first = tx
        .put_object(&datums, key("a").to_string(), ObjType::Map)
        .unwrap();
    tx.put(&first, "value", "a").unwrap();
    tx.put(&datums, key("b").to_string(), "b").unwrap();
    let dmeta = tx.put_object(&datums, DMETA_KEY, ObjType::Map).unwrap();
    let metadata = tx.put_object(&dmeta, "datums", ObjType::Map).unwrap();
    let entry = tx
        .put_object(&metadata, key("a").to_string(), ObjType::Map)
        .unwrap();
    let signatures = tx.put_object(&entry, "signatures", ObjType::List).unwrap();
    tx.insert_object(&signatures, 0, ObjType::Map).unwrap();
    tx.commit();
    (doc, datums, first, metadata)
}

fn project(doc: &Automerge, previous: Option<&DocState>) -> Prepared {
    let next = state(doc);
    let (slots, replace_all) = DocView::new(doc, next.heads.as_ref().unwrap())
        .unwrap()
        .project(previous)
        .unwrap();
    Prepared {
        work: Work {
            doc_id: DocId::new([1; 32]),
            state: next,
        },
        previous: previous.cloned(),
        slots,
        replace_all,
        ref_edges: BTreeMap::new(),
        memberships: BTreeMap::new(),
    }
}

#[test]
fn raw_initial_and_historical_views_do_not_verify_or_hydrate() {
    let (mut doc, datums, _, _) = fixture();
    let initial = state(&doc);
    let first = project(&doc, None);
    assert!(first.replace_all);
    assert_eq!(
        first.slots,
        BTreeMap::from([
            (
                key("a"),
                DatumMembership::Present {
                    doc_heads: initial.heads.clone().unwrap(),
                    clock: heads_clock(&doc, initial.heads.as_ref().unwrap()),
                    datum_heads: initial.heads.clone().unwrap()
                }
            ),
            (
                key("b"),
                DatumMembership::Present {
                    doc_heads: initial.heads.clone().unwrap(),
                    datum_heads: Vec::new(),
                    clock: 0
                }
            ),
        ])
    );
    let mut tx = doc.transaction();
    tx.delete(&datums, key("a").to_string()).unwrap();
    tx.commit();
    let view = DocView::new(&doc, initial.heads.as_ref().unwrap()).unwrap();
    assert!(!view.current);
    assert_eq!(view.project(None).unwrap().0, first.slots);
    let next = project(&doc, Some(&initial));
    assert_eq!(
        next.slots,
        BTreeMap::from([(
            key("a"),
            DatumMembership::Removed {
                doc_heads: Some(doc.get_heads()),
                clock: heads_clock(&doc, initial.heads.as_ref().unwrap()),
                datum_heads: initial.heads.unwrap(),
            }
        )])
    );
}

#[test]
fn nested_unsigned_edits_emit_only_the_touched_slot_with_unchanged_signature_heads() {
    let (mut doc, _, first, _) = fixture();
    let initial = state(&doc);
    let mut tx = doc.transaction();
    tx.put(&first, "value", "changed").unwrap();
    tx.commit();
    let next = project(&doc, Some(&initial));
    assert!(!next.replace_all);
    assert_eq!(
        next.slots,
        BTreeMap::from([(
            key("a"),
            DatumMembership::Present {
                doc_heads: doc.get_heads(),
                clock: heads_clock(&doc, initial.heads.as_ref().unwrap()),
                datum_heads: initial.heads.unwrap(),
            }
        )])
    );
}

#[test]
fn hidden_and_deleted_object_operations_still_touch_their_datum() {
    let (mut doc, datums, first, _) = fixture();
    let base = state(&doc);
    let mut peer = doc.fork();
    let mut tx = doc.transaction();
    tx.put(&first, "value", "same").unwrap();
    tx.commit();
    let before = state(&doc);
    let mut tx = peer.transaction();
    tx.put(&first, "value", "same").unwrap();
    tx.commit();
    doc.merge(&mut peer).unwrap();
    assert_eq!(
        project(&doc, Some(&before))
            .slots
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [key("a")]
    );
    let mut tx = doc.transaction();
    tx.delete(&datums, key("a").to_string()).unwrap();
    tx.commit();
    let before = state(&doc);
    let mut peer = doc.fork_at(base.heads.as_ref().unwrap()).unwrap();
    let mut tx = peer.transaction();
    tx.put(&first, "hidden", "invisible").unwrap();
    tx.commit();
    doc.merge(&mut peer).unwrap();
    assert_eq!(
        project(&doc, Some(&before))
            .slots
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [key("a")]
    );
}

#[test]
fn concurrent_metadata_maps_contribute_all_signature_introductions() {
    let (mut doc, _, _, metadata) = fixture();
    let before = state(&doc);
    let mut peer = doc.fork();
    for branch in [&mut doc, &mut peer] {
        let mut tx = branch.transaction();
        let entry = tx
            .put_object(&metadata, key("b").to_string(), ObjType::Map)
            .unwrap();
        let list = tx.put_object(&entry, "signatures", ObjType::List).unwrap();
        tx.insert_object(&list, 0, ObjType::Map).unwrap();
        tx.commit();
    }
    let mut introductions = doc.get_heads();
    introductions.extend(peer.get_heads());
    introductions.sort_unstable();
    doc.merge(&mut peer).unwrap();
    let next = project(&doc, Some(&before));
    assert_eq!(
        next.slots,
        BTreeMap::from([(
            key("b"),
            DatumMembership::Present {
                doc_heads: introductions.clone(),
                clock: heads_clock(&doc, &introductions),
                datum_heads: introductions,
            }
        )])
    );
}

#[test]
fn dmeta_fields_other_than_datums_do_not_touch_slots() {
    let (mut doc, datums, _, _) = fixture();
    let before = state(&doc);
    let (_, dmeta) = doc.get(&datums, DMETA_KEY).unwrap().unwrap();
    let mut tx = doc.transaction();
    tx.put(&dmeta, "aliases", "renamed").unwrap();
    tx.commit();
    let next = project(&doc, Some(&before));
    assert!(!next.replace_all);
    assert!(next.slots.is_empty(), "{:?}", next.slots);
}

#[test]
fn projection_across_a_tombstoned_signature_uses_historical_paths() {
    let (mut doc, _, _, metadata) = fixture();
    let before = state(&doc);
    let (_, entry) = doc.get(&metadata, key("a").to_string()).unwrap().unwrap();
    let (_, signatures) = doc.get(&entry, "signatures").unwrap().unwrap();
    let (_, signature) = doc.get(&signatures, 0).unwrap().unwrap();
    let mut tx = doc.transaction();
    tx.put(&signature, "actor", "z").unwrap();
    tx.commit();
    // Tombstone the signature map in a later change of the same
    // projection window: its creator insert becomes the list's only,
    // invisible op, which automerge's clock-less parent walk cannot
    // seek (fast/slow `seek_list_opid` divergence).
    let mut tx = doc.transaction();
    tx.delete(&signatures, 0).unwrap();
    tx.commit();
    let next = project(&doc, Some(&before));
    assert!(!next.replace_all);
    assert_eq!(
        next.slots,
        BTreeMap::from([(
            key("a"),
            DatumMembership::Present {
                doc_heads: doc.get_heads(),
                datum_heads: Vec::new(),
                clock: 0,
            }
        )])
    );
}

#[tokio::test]
async fn key_query_returns_records_with_signature_clocks() {
    let sql = sqlite_rs::SqliteRuntime::new(Default::default())
        .ephemeral(&[])
        .unwrap();
    let store = DatumSetStore::new(sql, schemas()).await.unwrap();
    let (mut doc, _, first, _) = fixture();
    let initial = state(&doc);
    store.settle(project(&doc, None)).await.unwrap();
    let records = store.query(DatumSetQuery::Key(key("a"))).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].route.doc_id, DocId::new([1; 32]));
    assert_eq!(
        records[0].clock,
        heads_clock(&doc, initial.heads.as_ref().unwrap())
    );
    assert!(records[0].clock > 0);
    let first_clock = records[0].clock;
    let mut tx = doc.transaction();
    tx.put(&first, "value", "changed").unwrap();
    tx.commit();
    // An unsigned value edit does not move the datum version: its clock is
    // over the signature introductions, which are unchanged.
    store
        .settle(project(&doc, Some(&initial)))
        .await
        .unwrap();
    let records = store.query(DatumSetQuery::Key(key("a"))).await.unwrap();
    assert_eq!(records[0].clock, first_clock);
    assert!(
        store
            .query(DatumSetQuery::Key(key("missing")))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn selectors_and_document_batches_preserve_routes_and_filter_intersections() {
    let sql = sqlite_rs::SqliteRuntime::new(Default::default())
        .ephemeral(&[])
        .unwrap();
    let store = DatumSetStore::new(sql, schemas()).await.unwrap();
    let (doc, _, _, _) = fixture();
    let tag = DatumTag::new("org.example.note").unwrap();
    let first_id = DocId::new([1; 32]);
    let second_id = DocId::new([2; 32]);
    store.settle(project(&doc, None)).await.unwrap();
    let mut second = project(&doc, None);
    second.work.doc_id = second_id.clone();
    store.settle(second).await.unwrap();
    let heads = state(&doc).heads.unwrap();
    let expected: Vec<_> = [first_id.clone(), second_id.clone()]
        .into_iter()
        .flat_map(|doc_id| {
            [
                DatumRecord {
                    route: DatumRoute {
                        doc_id: doc_id.clone(),
                        datum_key: key("a"),
                    },
                    doc_heads: heads.clone(),
                    datum_heads: heads.clone(),
                    clock: heads_clock(&doc, &heads),
                },
                DatumRecord {
                    route: DatumRoute {
                        doc_id,
                        datum_key: key("b"),
                    },
                    doc_heads: heads.clone(),
                    datum_heads: Vec::new(),
                    clock: 0,
                },
            ]
        })
        .collect();
    let mut expected = expected;
    expected.sort_by(|left, right| left.route.cmp(&right.route));
    assert_eq!(
        store.query(DatumSetQuery::Tag(tag.clone())).await.unwrap(),
        expected
    );
    for record in &expected {
        assert_eq!(
            store
                .query(DatumSetQuery::Route(record.route.clone()))
                .await
                .unwrap(),
            vec![record.clone()]
        );
    }
    let docs = BTreeSet::from([first_id, second_id, DocId::new([3; 32])]);
    assert_eq!(store.query_docs(&docs, None, None).await.unwrap(), expected);
    assert_eq!(
        store.query_docs(&docs, Some(&tag), None).await.unwrap(),
        expected
    );
    let selected: Vec<_> = expected
        .into_iter()
        .filter(|record| record.route.datum_key == key("a"))
        .collect();
    assert_eq!(
        store.query(DatumSetQuery::Key(key("a"))).await.unwrap(),
        selected
    );
    assert_eq!(
        store
            .query_docs(&docs, None, Some(&key("a")))
            .await
            .unwrap(),
        selected
    );
    assert_eq!(
        store
            .query_docs(&docs, Some(&tag), Some(&key("a")))
            .await
            .unwrap(),
        selected
    );
    assert!(
        store
            .query_docs(
                &docs,
                Some(&DatumTag::new("org.example.other").unwrap()),
                Some(&key("a"))
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .query_docs(&BTreeSet::new(), Some(&tag), Some(&key("a")))
            .await
            .unwrap()
            .is_empty()
    );
}

#[test]
fn envelope_replacement_rescans_and_ignores_later_materialized_changes() {
    let (mut doc, _, _, _) = fixture();
    let before = state(&doc);
    let mut tx = doc.transaction();
    let datums = tx.put_object(ROOT, "datums", ObjType::Map).unwrap();
    tx.put(&datums, key("c").to_string(), "c").unwrap();
    tx.commit();
    let replacement = state(&doc);
    let next = project(&doc, Some(&before));
    assert!(next.replace_all);
    assert_eq!(next.slots.keys().cloned().collect::<Vec<_>>(), [key("c")]);
    let mut tx = doc.transaction();
    tx.put(&datums, key("later").to_string(), "later").unwrap();
    tx.commit();
    let historic = DocView::new(&doc, replacement.heads.as_ref().unwrap())
        .unwrap()
        .project(Some(&before))
        .unwrap();
    assert_eq!(historic, (next.slots, next.replace_all));
}

async fn next_entries(
    store: &DatumSetStore,
    tag: &str,
    after: u64,
) -> (u64, Vec<FrontierEntry<DatumRoute, DatumMembership>>) {
    let mut reader = store
        .open(DatumTag::new(tag).unwrap(), after)
        .await
        .unwrap();
    loop {
        match reader.next(RevisionReadLimits::default()).await.unwrap() {
            RevisionRead::Entries { revision, entries } if !entries.is_empty() => {
                return (revision, entries);
            }
            RevisionRead::Entries { .. } | RevisionRead::ReplayComplete { .. } => {}
        }
    }
}

#[tokio::test]
async fn settlements_are_atomic_idempotent_and_removals_preserve_tombstone_heads() {
    let sql = sqlite_rs::SqliteRuntime::new(Default::default())
        .ephemeral(&[])
        .unwrap();
    let store = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    let (mut doc, datums, _, _) = fixture();
    let initial = state(&doc);
    sql.execute_batch("CREATE TRIGGER reject_datum_set BEFORE INSERT ON big_cabinet_datum_set_docs BEGIN SELECT RAISE(ABORT, 'injected'); END")
        .await.unwrap();
    assert!(store.settle(project(&doc, None)).await.is_err());
    assert_eq!(store.latest_revision().await.unwrap(), 0);
    assert_eq!(store.doc_state(&DocId::new([1; 32])).await.unwrap(), None);
    assert!(
        store
            .query(DatumSetQuery::Tag(
                DatumTag::new("org.example.note").unwrap()
            ))
            .await
            .unwrap()
            .is_empty()
    );
    sql.execute_batch("DROP TRIGGER reject_datum_set")
        .await
        .unwrap();
    store.settle(project(&doc, None)).await.unwrap();
    let (revision, entries) = next_entries(&store, "org.example.note", 0).await;
    assert_eq!((revision, entries.len()), (1, 2));
    store
        .settle(project(&doc, Some(&initial)))
        .await
        .unwrap();
    assert_eq!(store.latest_revision().await.unwrap(), 1);
    let mut tx = doc.transaction();
    tx.delete(&datums, key("a").to_string()).unwrap();
    tx.commit();
    store
        .settle(project(&doc, Some(&initial)))
        .await
        .unwrap();
    let (revision, entries) = next_entries(&store, "org.example.note", 1).await;
    assert_eq!(
        entries,
        vec![FrontierEntry {
            revision,
            key: DatumRoute {
                doc_id: DocId::new([1; 32]),
                datum_key: key("a")
            },
            value: Some(DatumMembership::Removed {
                doc_heads: Some(doc.get_heads()),
                clock: heads_clock(&doc, initial.heads.as_ref().unwrap()),
                datum_heads: initial.heads.unwrap()
            })
        }]
    );
    let reopened = DatumSetStore::new(sql, schemas()).await.unwrap();
    assert_eq!(
        reopened
            .query(DatumSetQuery::Doc(DocId::new([1; 32])))
            .await
            .unwrap()
            .into_iter()
            .map(|record| record.route.datum_key)
            .collect::<Vec<_>>(),
        [key("b")]
    );
    assert_eq!(store.source_revision().await.unwrap(), 0);
}

#[tokio::test]
async fn replacement_and_physical_removal_remove_all_old_routes_without_regressing_state() {
    let store = DatumSetStore::new(
        sqlite_rs::SqliteRuntime::new(Default::default())
            .ephemeral(&[])
            .unwrap(),
        schemas(),
    )
    .await
    .unwrap();
    let (mut doc, _, _, _) = fixture();
    let initial = state(&doc);
    store.settle(project(&doc, None)).await.unwrap();
    let stale = project(&doc, Some(&initial));
    let mut tx = doc.transaction();
    tx.put_object(ROOT, "datums", ObjType::Map).unwrap();
    tx.commit();
    store
        .settle(project(&doc, Some(&initial)))
        .await
        .unwrap();
    // the walk runs one job of a document at a time, so a projection prepared before another
    // settled is a broken invariant: refused, and the state does not regress
    assert!(store.settle(stale).await.is_err());
    assert_eq!(
        store.doc_state(&DocId::new([1; 32])).await.unwrap(),
        Some(state(&doc))
    );
    assert!(
        store
            .query(DatumSetQuery::Doc(DocId::new([1; 32])))
            .await
            .unwrap()
            .is_empty()
    );
}

/// A hive holding a document founded with `content`, and the cabinet name it got.
async fn hive_with(content: Automerge) -> (TestHive, DocId) {
    let hive = TestHive::open(31).await;
    let doc_id = found(&hive, content).await;
    (hive, doc_id)
}

async fn found(hive: &TestHive, content: Automerge) -> DocId {
    let doc_id = crate::hive::doc_id(
        hive.hive
            .create_doc(
                hive.who,
                big_hive::NewDoc {
                    content: Some(content),
                    ..big_hive::NewDoc::default()
                },
            )
            .await
            .unwrap(),
    );
    published(hive, &doc_id).await;
    doc_id
}

/// Wait until the heads the hive published for the document reflect everything it stored: its
/// key epoch settles with its founding (the heads are first published at epoch 0, and again at
/// the founding epoch), and a worker that starts earlier projects the document once for each.
async fn published(hive: &TestHive, doc_id: &DocId) {
    let document = crate::hive::document_id(doc_id).unwrap();
    loop {
        let state = hive.hive.doc_head_state(&document).await.unwrap();
        if state.automerge_heads_rev > 0
            && state.automerge_heads_rev == state.tree_rev
            && state.automerge_heads_epoch > 0
        {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// Wait until the worker has walked everything the hive published so far: its stored position is
/// the heads part's head. A document's heads row can move more than once as it settles (its key
/// epoch follows its founding), and each move is a revision the worker projects.
async fn walked(store: &DatumSetStore, hive: &TestHive) {
    use big_automata::rev::RevSource;
    let parts = hive.hive.automerge_heads_part_store();
    loop {
        let head = RevSource::latest_rev(&parts).await.unwrap();
        if store.source_revision().await.unwrap() >= head {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// The worker over `hive`'s heads part, running until the returned token stops it.
async fn start_worker(
    store: &DatumSetStore,
    hive: &TestHive,
) -> (service_utils_rs::StopToken, service_utils_rs::Spawner) {
    let (stop, tasks) = service_utils_rs::StopToken::new();
    let (ready, started) = tokio::sync::oneshot::channel();
    let owner = tasks.clone();
    let (store, hive, acting) = (store.clone(), Arc::clone(&hive.hive), hive.acting);
    tasks
        .spawn(async move {
            store
                .run_until(
                    hive,
                    acting,
                    NonZeroUsize::new(2).unwrap(),
                    owner.cancelled(),
                    &mut Some(ready),
                )
                .await
                .unwrap();
        })
        .unwrap();
    started.await.unwrap().unwrap();
    (stop, tasks)
}

#[tokio::test]
async fn projection_does_not_acquire_sync_demand() {
    let (document, _, _, _) = fixture();
    let next = state(&document);
    let heads = next.heads.clone().unwrap();
    let (hive, doc_id) = hive_with(document).await;
    let demand = hive.hive.interests(hive.who);
    let sql = sqlite_rs::SqliteRuntime::new(Default::default())
        .ephemeral(&[])
        .unwrap();
    let store = DatumSetStore::new(sql, schemas()).await.unwrap();
    let prepared = store
        .prepare(
            &hive.hive,
            &hive.acting,
            Work {
                doc_id: doc_id.clone(),
                state: next,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        prepared.slots.keys().cloned().collect::<Vec<_>>(),
        [key("a"), key("b")]
    );
    assert!(demand.borrow().is_empty());
    store.settle(prepared).await.unwrap();
    assert!(store.latest_revision().await.unwrap() > 0);
    assert_eq!(
        store
            .query(DatumSetQuery::Doc(doc_id.clone()))
            .await
            .unwrap()
            .into_iter()
            .map(|record| (record.route.datum_key, record.doc_heads))
            .collect::<Vec<_>>(),
        [(key("a"), heads.clone()), (key("b"), heads)]
    );
    assert!(demand.borrow().is_empty());
    hive.shutdown().await;
}

#[tokio::test]
async fn a_document_the_hive_does_not_hold_is_not_prepared_yet() {
    let hive = TestHive::open(31).await;
    let store = DatumSetStore::new(ephemeral(), schemas()).await.unwrap();
    let (document, _, _, _) = fixture();
    let absent = DocId::new([9; 32]);
    assert!(
        store
            .prepare(
                &hive.hive,
                &hive.acting,
                Work {
                    doc_id: absent,
                    state: state(&document),
                },
            )
            .await
            .unwrap()
            .is_none()
    );
    hive.shutdown().await;
}

#[tokio::test]
async fn live_projection_needs_no_docs_service_and_resumes_without_duplicate_output() {
    let (document, _, _, _) = fixture();
    let (hive, doc_id) = hive_with(document).await;
    let store = DatumSetStore::new(ephemeral(), schemas()).await.unwrap();
    let (worker_stop, worker_tasks) = start_worker(&store, &hive).await;
    let (_, entries) = next_entries(&store, "org.example.note", 0).await;
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|entry| entry.key.doc_id == doc_id));
    walked(&store, &hive).await;
    let revision = store.latest_revision().await.unwrap();
    let before = store.doc_state(&doc_id).await.unwrap().unwrap();
    worker_stop.stop().await;
    assert_eq!(worker_tasks.live_tasks(), 0);
    // the walk's position is stored with the settled work
    assert!(store.source_revision().await.unwrap() > 0);
    // settling the same projection again is a no-op
    let work = Work {
        doc_id: doc_id.clone(),
        state: before.clone(),
    };
    store
        .settle(
            store
                .prepare(&hive.hive, &hive.acting, work)
                .await
                .unwrap()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(store.latest_revision().await.unwrap(), revision);
    // a document founded while the worker is down is found by the restarted walk, and the one
    // already settled is not projected again
    let (second, _, _, _) = fixture();
    let second_id = found(&hive, second).await;
    let (worker_stop, worker_tasks) = start_worker(&store, &hive).await;
    let (_, entries) = next_entries(&store, "org.example.note", revision).await;
    assert!(entries.iter().all(|entry| entry.key.doc_id == second_id), "{:?} second={second_id} first={doc_id}", entries.iter().map(|e| (e.key.doc_id.to_string(), e.revision)).collect::<Vec<_>>());
    walked(&store, &hive).await;
    let revision = store.latest_revision().await.unwrap();
    let document = crate::hive::document_id(&doc_id).unwrap();
    hive.hive
        .get_doc(hive.who, &document, big_hive::OpenOptions::default())
        .await
        .unwrap()
        .edit(big_hive::DocEdit::plain(|tx| {
            use automerge::ReadDoc;
            let datums = tx.get(ROOT, "datums")?.unwrap().1;
            let first = tx.get(&datums, key("a").to_string())?.unwrap().1;
            tx.put(&first, "value", "remote-like raw edit")?;
            Ok(())
        }))
        .await
        .unwrap();
    let (_, entries) = next_entries(&store, "org.example.note", revision).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].key.doc_id, doc_id);
    assert_eq!(entries[0].key.datum_key, key("a"));
    let DatumMembership::Present { datum_heads, .. } = entries[0].value.as_ref().unwrap() else {
        panic!("live datum")
    };
    assert_eq!(Some(datum_heads.clone()), before.heads);
    worker_stop.stop().await;
    assert_eq!(worker_tasks.live_tasks(), 0);
    hive.shutdown().await;
}

#[test]
fn a_value_the_gate_does_not_accept_publishes_no_edges() {
    let (mut doc, datums, _, _) = fixture();
    // Give the unsigned datum a well-formed reference value: extraction is gated on the
    // signatures covering the value, not on its shape.
    let mut tx = doc.transaction();
    let unsigned = tx
        .put_object(&datums, key("b").to_string(), ObjType::Map)
        .unwrap();
    tx.put(&unsigned, "value", "text").unwrap();
    tx.put(
        &unsigned,
        "link",
        format!("dtxt:datum:{}/{NOTE}/main", DocId::new([2; 32])),
    )
    .unwrap();
    tx.commit();
    // The value is never read: the route is not gate-accepted, so no projection asks for it.
    let heads = doc.get_heads();
    assert!(!accepted(&doc, &heads, &route(1, "b")));
}

#[tokio::test]
async fn settle_replaces_the_edges_of_the_routes_it_scanned_and_keeps_the_rest() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), ref_schemas())
        .await
        .unwrap();
    let refs = DatumRefStore::new(sql.clone()).await.unwrap();
    let (mut doc, _, first, _) = fixture();
    let initial = state(&doc);
    let (a, b) = (route(1, "a"), route(1, "b"));
    let target = route(2, "main");
    let mut prepared = project(&doc, None);
    prepared.ref_edges = BTreeMap::from([
        (a.clone(), vec![edge(&a, &target)]),
        (b.clone(), vec![edge(&b, &target)]),
    ]);
    store.settle(prepared).await.unwrap();
    assert_eq!(
        refs.query(DatumRefQuery::Origin(a.clone())).await.unwrap(),
        vec![edge(&a, &target)]
    );
    assert_eq!(
        refs.query(DatumRefQuery::Origin(b.clone())).await.unwrap(),
        vec![edge(&b, &target)]
    );
    // A later projection that only re-read `a` publishes its edges as empty and says nothing
    // about `b`, whose stored edges must survive the settle.
    let mut tx = doc.transaction();
    tx.put(&first, "value", "changed").unwrap();
    tx.commit();
    let mut next = project(&doc, Some(&initial));
    next.ref_edges = BTreeMap::from([(a.clone(), Vec::new())]);
    store.settle(next).await.unwrap();
    assert!(
        refs.query(DatumRefQuery::Origin(a))
            .await
            .unwrap()
            .is_empty()
    );
    let kept = vec![edge(&b, &target)];
    assert_eq!(refs.query(DatumRefQuery::Origin(b)).await.unwrap(), kept);
}

#[tokio::test]
async fn a_removed_datum_clears_its_edges_only_when_its_tag_declares_references() {
    let (a, target) = (route(1, "a"), route(2, "main"));
    for declares_references in [true, false] {
        let sql = ephemeral();
        let schemas = if declares_references {
            ref_schemas()
        } else {
            schemas()
        };
        let store = DatumSetStore::new(sql.clone(), schemas).await.unwrap();
        seed_edges(&sql, &[edge(&a, &target)]).await;
        let (mut doc, datums, _, _) = fixture();
        let initial = state(&doc);
        store.settle(project(&doc, None)).await.unwrap();
        let mut tx = doc.transaction();
        tx.delete(&datums, key("a").to_string()).unwrap();
        tx.commit();
        store
            .settle(project(&doc, Some(&initial)))
            .await
            .unwrap();
        let refs = DatumRefStore::new(sql.clone()).await.unwrap();
        let remaining = refs.query(DatumRefQuery::Origin(a.clone())).await.unwrap();
        assert_eq!(
            remaining.is_empty(),
            declares_references,
            "declares_references={declares_references}: {remaining:?}"
        );
    }
}

#[tokio::test]
async fn backfill_records_a_tag_only_once_every_stored_document_was_readable() {
    let (document, _, _, _) = fixture();
    let prepared = project(&document, None);
    let (hive, doc_id) = hive_with(document).await;
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), ref_schemas())
        .await
        .unwrap();
    store
        .settle(Prepared {
            work: Work {
                doc_id: doc_id.clone(),
                ..prepared.work
            },
            ..prepared
        })
        .await
        .unwrap();
    store
        .backfill_reference_tags(&hive.hive, hive.acting, NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    // The repo also always knows the core `BranchPath` and `DpathClaim` datums, whose `from` and
    // `targets` positions declare references: they have no stored entries here, so they are
    // trivially complete and seen too.
    let mut expected = [
        NOTE.to_owned(),
        BranchPath::ID.to_owned(),
        DpathClaim::ID.to_owned(),
    ];
    expected.sort();
    let mut seen = queries::ref_tags(&sql).await.unwrap();
    seen.sort();
    assert_eq!(seen, expected);
    // A second pass finds the tags seen and does no work.
    store
        .backfill_reference_tags(&hive.hive, hive.acting, NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    let mut seen = queries::ref_tags(&sql).await.unwrap();
    seen.sort();
    assert_eq!(seen, expected);
    hive.shutdown().await;
}

#[tokio::test]
async fn backfill_leaves_a_tag_unseen_while_a_stored_document_is_not_local() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), ref_schemas())
        .await
        .unwrap();
    let (document, _, _, _) = fixture();
    // Settled under DocId([1; 32]), which no hive below ever holds.
    store.settle(project(&document, None)).await.unwrap();
    let (elsewhere, _, _, _) = fixture();
    let (hive, _doc_id) = hive_with(elsewhere).await;
    store
        .backfill_reference_tags(&hive.hive, hive.acting, NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    assert!(queries::ref_tags(&sql).await.unwrap().is_empty());
    hive.shutdown().await;
}

fn doc(byte: u8) -> DocId {
    DocId::new([byte; 32])
}

fn key_in(tag: &str, slot: &str) -> DatumKey {
    DatumKey::from_text(tag, slot).unwrap()
}

fn tag(name: &str) -> DatumTag {
    DatumTag::new(name).unwrap()
}

/// Insert one live entry directly: predicate selection only reads the route columns, so the heads
/// and clock do not matter to it.
async fn seed_entry(sql: &Database, route: &DatumRoute) {
    Sql::new(
        r#"INSERT INTO big_cabinet_datum_set_entries (
               doc_id
             , datum_key
             , datum_tag
             , doc_heads
             , datum_heads
             , clock
           ) VALUES "#,
    )
    .bind_list([
        route.doc_id.to_string().into_value(),
        route.datum_key.to_string().into_value(),
        route.datum_key.tag().to_string().into_value(),
        b"[]".to_vec().into_value(),
        b"[]".to_vec().into_value(),
        0i64.into_value(),
    ])
    .execute(sql)
    .await
    .unwrap();
}

async fn seed_drawers(sql: &Database) {
    sql.execute_batch(include_str!(
        "../../drawer/sqlite/migrations/001_drawers.sql"
    ))
    .await
    .unwrap();
}

async fn seed_drawer(sql: &Database, drawer: &DocId, layout: &str) {
    Sql::new("INSERT INTO big_cabinet_drawers (drawer_id, descriptor_json) VALUES ")
        .bind_list([
            drawer.to_string().into_value(),
            serde_json::json!({ "layout": { "$type": layout } })
                .to_string()
                .into_value(),
        ])
        .execute(sql)
        .await
        .unwrap();
}

async fn seed_drawer_doc(sql: &Database, drawer: &DocId, doc: &DocId, access: &str) {
    Sql::new("INSERT INTO big_cabinet_drawer_docs (drawer_id, doc_id, access) VALUES ")
        .bind_list([
            drawer.to_string().into_value(),
            doc.to_string().into_value(),
            access.to_owned().into_value(),
        ])
        .execute(sql)
        .await
        .unwrap();
}

async fn seed_drawer_child(sql: &Database, parent: &DocId, child: &DocId, access: &str) {
    Sql::new("INSERT INTO big_cabinet_drawer_children (parent_id, child_id, access) VALUES ")
        .bind_list([
            parent.to_string().into_value(),
            child.to_string().into_value(),
            access.to_owned().into_value(),
        ])
        .execute(sql)
        .await
        .unwrap();
}

fn routes(records: Vec<DatumRecord>) -> Vec<(DocId, DatumKey)> {
    records
        .into_iter()
        .map(|record| (record.route.doc_id, record.route.datum_key))
        .collect()
}

#[tokio::test]
async fn predicate_clauses_select_documents_and_return_every_live_route_of_them() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    let first = doc(1);
    let second = doc(2);
    let third = doc(3);
    let blob = tag("org.example.blob");
    for route in [
        DatumRoute {
            doc_id: first.clone(),
            datum_key: key("a"),
        },
        DatumRoute {
            doc_id: first.clone(),
            datum_key: key("b"),
        },
        DatumRoute {
            doc_id: second.clone(),
            datum_key: key("a"),
        },
        DatumRoute {
            doc_id: third.clone(),
            datum_key: key_in(blob.as_str(), "main"),
        },
    ] {
        seed_entry(&sql, &route).await;
    }
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::HasTag { tag: tag(NOTE) })
                .await
                .unwrap()
        ),
        vec![
            (first.clone(), key("a")),
            (first.clone(), key("b")),
            (second.clone(), key("a")),
        ]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::HasKey { key: key("a") })
                .await
                .unwrap()
        ),
        vec![
            (first.clone(), key("a")),
            (first.clone(), key("b")),
            (second.clone(), key("a")),
        ]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::IsDoc {
                    doc_id: third.clone(),
                })
                .await
                .unwrap()
        ),
        vec![(third.clone(), key_in(blob.as_str(), "main"))]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::And {
                    clauses: vec![
                        Predicate::HasTag { tag: tag(NOTE) },
                        Predicate::HasKey { key: key("b") },
                    ],
                })
                .await
                .unwrap()
        ),
        vec![(first.clone(), key("a")), (first.clone(), key("b"))]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::Or {
                    clauses: vec![
                        Predicate::IsDoc {
                            doc_id: third.clone(),
                        },
                        Predicate::HasKey { key: key("a") },
                    ],
                })
                .await
                .unwrap()
        ),
        vec![
            (first.clone(), key("a")),
            (first.clone(), key("b")),
            (second.clone(), key("a")),
            (third.clone(), key_in(blob.as_str(), "main")),
        ]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::Not {
                    inner: Box::new(Predicate::HasTag { tag: tag(NOTE) }),
                })
                .await
                .unwrap()
        ),
        vec![(third.clone(), key_in(blob.as_str(), "main"))]
    );
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::And {
                    clauses: Vec::new()
                })
                .await
                .unwrap()
        )
        .len(),
        4
    );
    assert!(
        store
            .query_predicate(&Predicate::Or {
                clauses: Vec::new()
            })
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn matching_docs_bounds_the_predicate_to_its_candidates_without_needing_entries() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    let first = doc(1);
    let second = doc(2);
    let third = doc(3);
    let blob_doc = doc(4);
    let absent = doc(9);
    let blob = tag("org.example.blob");
    for route in [
        DatumRoute {
            doc_id: first.clone(),
            datum_key: key("a"),
        },
        DatumRoute {
            doc_id: first.clone(),
            datum_key: key("b"),
        },
        DatumRoute {
            doc_id: second.clone(),
            datum_key: key("a"),
        },
        DatumRoute {
            doc_id: blob_doc.clone(),
            datum_key: key_in(blob.as_str(), "main"),
        },
    ] {
        seed_entry(&sql, &route).await;
    }
    let candidates = BTreeSet::from([
        first.clone(),
        second.clone(),
        third.clone(),
        blob_doc.clone(),
        absent,
    ]);
    assert_eq!(
        store
            .matching_docs(&Predicate::HasTag { tag: tag(NOTE) }, &candidates)
            .await
            .unwrap(),
        BTreeSet::from([first.clone(), second.clone()])
    );
    assert_eq!(
        store
            .matching_docs(&Predicate::IsDoc { doc_id: doc(9) }, &candidates)
            .await
            .unwrap(),
        BTreeSet::from([doc(9)])
    );
    assert!(
        store
            .matching_docs(&Predicate::IsDoc { doc_id: doc(7) }, &candidates)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::Not {
                    inner: Box::new(Predicate::HasTag { tag: tag(NOTE) }),
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([third, blob_doc, doc(9)])
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::And {
                    clauses: vec![
                        Predicate::HasTag { tag: tag(NOTE) },
                        Predicate::HasKey { key: key("b") },
                    ],
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([first])
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::And {
                    clauses: Vec::new()
                },
                &candidates
            )
            .await
            .unwrap(),
        candidates
    );
    assert!(
        store
            .matching_docs(
                &Predicate::Or {
                    clauses: Vec::new()
                },
                &candidates
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .matching_docs(&Predicate::HasTag { tag: tag(NOTE) }, &BTreeSet::new())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn in_drawer_follows_the_reach_cte_with_and_without_transitivity() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    seed_drawers(&sql).await;
    let root = doc(10);
    let child = doc(11);
    let self_doc = doc(12);
    seed_drawer(&sql, &root, "org.example.daybook.drawer.singleGroup").await;
    seed_drawer(&sql, &child, "org.example.daybook.drawer.singleGroup").await;
    seed_drawer(&sql, &self_doc, "org.example.daybook.drawer.selfDoc").await;
    seed_drawer_child(&sql, &root, &child, "Write").await;
    seed_drawer_child(&sql, &root, &self_doc, "Read").await;
    for (doc_id, access) in [
        (doc(1), "Read"),
        (doc(2), "Write"),
        (doc(3), "Relay"),
        (doc(4), "Write"),
        (doc(5), "Read"),
    ] {
        seed_drawer_doc(
            &sql,
            if doc_id == doc(4) || doc_id == doc(5) {
                &child
            } else {
                &root
            },
            &doc_id,
            access,
        )
        .await;
    }
    for doc_id in [doc(1), doc(4)] {
        seed_entry(
            &sql,
            &DatumRoute {
                doc_id,
                datum_key: key("a"),
            },
        )
        .await;
    }
    let candidates = BTreeSet::from([doc(1), doc(2), doc(3), doc(4), doc(5), doc(12), doc(99)]);
    let in_drawer = |drawer_id: DocId, transitive: bool, at_least| Predicate::InDrawer {
        drawer_id,
        transitive,
        at_least,
    };
    assert_eq!(
        store
            .matching_docs(
                &Predicate::InDrawer {
                    drawer_id: root.clone(),
                    transitive: true,
                    at_least: DrawerAccess::Read,
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(1), doc(2), doc(4), doc(5), doc(12)])
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::InDrawer {
                    drawer_id: root.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(1), doc(2), doc(12)])
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::InDrawer {
                    drawer_id: root.clone(),
                    transitive: true,
                    at_least: DrawerAccess::Write,
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(2), doc(4)])
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::InDrawer {
                    drawer_id: child.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(4), doc(5)])
    );
    assert_eq!(
        store
            .reachable_docs(&root, false, DrawerAccess::Read)
            .await
            .unwrap(),
        BTreeSet::from([doc(1), doc(2), doc(12)])
    );
    assert_eq!(
        store
            .reachable_docs(&root, true, DrawerAccess::Read)
            .await
            .unwrap(),
        BTreeSet::from([doc(1), doc(2), doc(4), doc(5), doc(12)])
    );
    // A `selfDoc` drawer reaches its own document, which need not carry an entry.
    assert_eq!(
        store
            .matching_docs(
                &Predicate::InDrawer {
                    drawer_id: self_doc.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(12)])
    );
    // The blob-worker shape: intersect the drawer anchor with a tag.
    assert_eq!(
        routes(
            store
                .query_predicate(&Predicate::And {
                    clauses: vec![
                        in_drawer(root.clone(), true, DrawerAccess::Read),
                        Predicate::HasTag { tag: tag(NOTE) },
                    ],
                })
                .await
                .unwrap()
        ),
        vec![(doc(1), key("a")), (doc(4), key("a"))]
    );
    assert_eq!(
        store
            .matching_docs(
                &Predicate::And {
                    clauses: vec![
                        Predicate::InDrawer {
                            drawer_id: root,
                            transitive: false,
                            at_least: DrawerAccess::Read,
                        },
                        Predicate::Not {
                            inner: Box::new(Predicate::HasKey { key: key("a") }),
                        },
                    ],
                },
                &candidates,
            )
            .await
            .unwrap(),
        BTreeSet::from([doc(2), doc(12)])
    );
}

#[tokio::test]
async fn has_reference_to_joins_the_edge_table_to_the_targets_entry_row() {
    let sql = ephemeral();
    let store = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    let note = tag(NOTE);
    let cipher = tag("org.example.cipherBlob");
    let origin = DatumRoute {
        doc_id: doc(1),
        datum_key: key("a"),
    };
    let target = DatumRoute {
        doc_id: doc(2),
        datum_key: key_in(cipher.as_str(), "main"),
    };
    let other_target = DatumRoute {
        doc_id: doc(3),
        datum_key: key_in(cipher.as_str(), "other"),
    };
    seed_entry(&sql, &origin).await;
    seed_entry(&sql, &target).await;
    seed_entry(&sql, &other_target).await;
    seed_edges(
        &sql,
        &[edge(&origin, &target), edge(&origin, &other_target)],
    )
    .await;
    let candidates = BTreeSet::from([doc(1), doc(2), doc(3)]);
    let reference_to = |target_doc| Predicate::HasReferenceTo {
        target_tag: cipher.clone(),
        target_doc,
    };
    assert_eq!(
        store
            .matching_docs(&reference_to(None), &candidates)
            .await
            .unwrap(),
        BTreeSet::from([doc(1)])
    );
    assert_eq!(
        store
            .matching_docs(&reference_to(Some(doc(2))), &candidates)
            .await
            .unwrap(),
        BTreeSet::from([doc(1)])
    );
    assert_eq!(
        store
            .matching_docs(&reference_to(Some(doc(3))), &candidates)
            .await
            .unwrap(),
        BTreeSet::from([doc(1)])
    );
    assert!(
        store
            .matching_docs(&reference_to(Some(doc(9))), &candidates)
            .await
            .unwrap()
            .is_empty()
    );
    // The target's entry row supplies the tag; without one matching `note`, no origin matches.
    assert!(
        store
            .matching_docs(
                &Predicate::HasReferenceTo {
                    target_tag: note,
                    target_doc: None,
                },
                &candidates,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        routes(store.query_predicate(&reference_to(None)).await.unwrap()),
        vec![(doc(1), key("a"))]
    );
}
