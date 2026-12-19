//! Law 8: a tree is never without its arrival marker, nor a marker without its tree. The marker
//! is written in the transaction that writes the tree, at both sites that write one: the
//! executor's plan (a local write) and `SedimentreeStore::apply` (a remote ingest).

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::HiveNamespaces as _;
use big_automata::part_store::PartStoreRead as _;
use big_automata_rpc_core::ObjKey;
use big_automata_sqlite::keys::BlobKey as _;
use futures::executor::block_on;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sqlite_rs::Database;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqliteDb;

use super::Doc;
use super::Rig;
use super::fresh_db;
use super::plan;
use super::tree;
use crate::sedimentree::Mutation;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::arrival_obj;
use crate::sedimentree::arrivals_part;
use sqlite_rs::FaultyDb;
use sqlite_rs::Statement;

async fn parts_over<D: SqliteDb>(db: D) -> crate::HivePartStore<D> {
    crate::declared::open_parts(
        db,
        Arc::new(web_time::Instant::now),
        big_automata::kit::Rng::os(),
    )
    .await
    .unwrap()
}

/// A rig whose trees publish, as a hive's do, over the plain database.
async fn publishing_rig(db: Database) -> Rig<Database> {
    let parts = parts_over(db.clone()).await;
    let trees = SedimentreeStore::unauthored(db.clone(), CountLeadingZeroBytes).publishing(parts);
    Rig::over(db, trees, super::fixture_individual()).await
}

/// The trees that live, and the trees whose marker is a live member of the arrivals part. A
/// pending member would be a marker the part store does not show, so it is counted apart.
async fn arrivals(
    db: &impl QueryExecutor,
    namespace_id: i64,
) -> (BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>, i64) {
    let trees = crate::sqlite::queries::live_tree_ids(db).await.unwrap();
    let part = arrivals_part().blob();
    let markers = crate::sqlite::queries::member_marker_live_keys(db, namespace_id, part.clone())
        .await
        .unwrap();
    let pending = crate::sqlite::queries::pending_member_count(db, namespace_id, part)
        .await
        .unwrap();
    (
        trees.into_iter().collect(),
        markers
            .into_iter()
            .map(|marker| ObjKey::from_blob(&marker).as_bytes().to_vec())
            .collect(),
        pending,
    )
}

/// Every live tree has its marker, every marker its live tree, and none is left pending.
async fn assert_paired(db: &impl QueryExecutor, namespace_id: i64, when: &str) {
    let (trees, markers, pending) = arrivals(db, namespace_id).await;
    assert_eq!(trees, markers, "a tree and its marker part ways {when}");
    assert_eq!(pending, 0, "a marker is pending {when}");
}

#[test]
fn a_local_plan_writes_each_trees_marker_with_a_constant_payload_and_stamps_it_once() {
    block_on(async {
        let db = fresh_db().await;
        let rig = publishing_rig(db.clone()).await;
        rig.run(vec![Doc::new(0).commits(&[0]), Doc::new(1).commits(&[1])])
            .await;
        assert_paired(
            &db,
            rig.parts.arrivals().namespace_id(),
            "after the first plan",
        )
        .await;

        let marker = rig
            .parts
            .arrivals()
            .obj_states(&[arrival_obj(&tree(0))])
            .await
            .unwrap()
            .remove(0)
            .expect("the marker has a payload");
        assert_eq!(marker.content.unwrap().0, serde_json::json!({}));
        assert_eq!(marker.parts, [arrivals_part()].into());

        // A later write of the same tree changes its heads, not its arrival: the marker's member
        // row keeps the revision it was stamped at.
        let namespace_id = rig.parts.arrivals().namespace_id();
        let stamped = |db: Database| async move {
            crate::sqlite::queries::member_rev(
                &db,
                namespace_id,
                arrivals_part().blob(),
                arrival_obj(&tree(0)).blob(),
            )
            .await
            .unwrap()
        };
        let before = stamped(db.clone()).await;
        rig.run(vec![Doc::new(0).commits(&[2])]).await;
        assert_eq!(
            stamped(db.clone()).await,
            before,
            "a hot tree is not an arrival"
        );
        assert_paired(
            &db,
            rig.parts.arrivals().namespace_id(),
            "after the second plan",
        )
        .await;
    });
}

#[test]
fn arrival_markers_belong_only_to_the_local_log() {
    block_on(async {
        let db = fresh_db().await;
        let rig = publishing_rig(db.clone()).await;
        rig.run(vec![Doc::new(0).commits(&[0])]).await;
        let key = arrival_obj(&tree(0));
        assert!(
            arrivals(&db, rig.parts.namespace_id()).await.1.is_empty(),
            "the served docs namespace must not hold arrival markers"
        );
        let served = rig
            .parts
            .obj_states(&[key])
            .await
            .unwrap()
            .remove(0)
            .unwrap();
        assert!(
            served
                .parts
                .contains(&crate::sedimentree::object_lane_part())
        );
        assert!(
            served.content.unwrap().0["heads"].is_array(),
            "peers replay tree heads, not a marker"
        );
        assert_paired(
            &db,
            rig.parts.arrivals().namespace_id(),
            "in the local feed",
        )
        .await;
    });
}

/// A failure at every write of a local plan: nothing of it is visible, and what was there stays
/// paired.
#[test]
fn a_fault_at_every_write_of_a_local_plan_leaves_no_tree_without_its_marker() {
    block_on(async {
        let writes = {
            let db = fresh_db().await;
            let flaky = FaultyDb::new(db);
            let rig = flaky_rig(flaky.clone()).await;
            flaky.disarm();
            super::committed(rig.exec.execute(two_trees().await).await.unwrap());
            flaky.writes()
        };
        assert!(
            writes >= 6,
            "the plan writes trees, markers and heads: {writes}"
        );
        for at in 0..writes {
            let db = fresh_db().await;
            let flaky = FaultyDb::new(db.clone());
            let rig = flaky_rig(flaky.clone()).await;
            flaky.arm_statement(at, Statement::Fail);
            rig.exec
                .execute(two_trees().await)
                .await
                .expect_err("the armed write fails the plan");
            assert_paired(
                &db,
                rig.parts.arrivals().namespace_id(),
                &format!("after a fault at write {at}"),
            )
            .await;
            assert!(
                arrivals(&db, rig.parts.arrivals().namespace_id())
                    .await
                    .0
                    .is_empty(),
                "a tree survived the fault at {at}"
            );
            flaky.disarm();
            super::committed(rig.exec.execute(two_trees().await).await.unwrap());
            assert_paired(
                &db,
                rig.parts.arrivals().namespace_id(),
                &format!("after the plan retried past a fault at write {at}"),
            )
            .await;
            assert_eq!(
                arrivals(&db, rig.parts.arrivals().namespace_id())
                    .await
                    .0
                    .len(),
                2
            );
        }
    });
}

/// The same for a remote ingest, which writes the tree in a transaction of its own.
#[test]
fn a_fault_at_every_write_of_an_ingest_leaves_no_tree_without_its_marker() {
    block_on(async {
        let ingest = |store: SedimentreeStore<FaultyDb<Database>, CountLeadingZeroBytes>| async move {
            let doc = Doc::new(0).commits(&[0, 1]).build().await;
            store
                .apply(
                    doc.tree,
                    Mutation::Save {
                        commits: doc.commits,
                        fragments: Vec::new(),
                    },
                )
                .await
        };
        let writes = {
            let flaky = FaultyDb::new(fresh_db().await);
            let store = flaky_store(flaky.clone()).await;
            flaky.disarm();
            ingest(store).await.unwrap();
            flaky.writes()
        };
        assert!(
            writes >= 3,
            "an ingest writes a tree, its heads and its marker: {writes}"
        );
        for at in 0..writes {
            let db = fresh_db().await;
            let flaky = FaultyDb::new(db.clone());
            let store = flaky_store(flaky.clone()).await;
            // registering a namespace is idempotent: this handle names the id the store writes under
            let namespace_id = parts_over(db.clone()).await.arrivals().namespace_id();
            flaky.arm_statement(at, Statement::Fail);
            ingest(store.clone())
                .await
                .expect_err("the armed write fails the ingest");
            assert_paired(&db, namespace_id, &format!("after a fault at write {at}")).await;
            assert!(
                arrivals(&db, namespace_id).await.0.is_empty(),
                "a tree survived the fault at {at}"
            );
            flaky.disarm();
            ingest(store).await.unwrap();
            assert_paired(
                &db,
                namespace_id,
                &format!("after the ingest retried past a fault at write {at}"),
            )
            .await;
            assert_eq!(arrivals(&db, namespace_id).await.0.len(), 1);
        }
    });
}

/// A retired tree's marker leaves with it, and exists again with the tree.
#[test]
fn a_retired_tree_takes_its_marker_and_a_returning_one_gets_it_back() {
    block_on(async {
        let db = fresh_db().await;
        let rig = publishing_rig(db.clone()).await;
        rig.run(vec![Doc::new(0).commits(&[0])]).await;
        assert_eq!(
            arrivals(&db, rig.parts.arrivals().namespace_id())
                .await
                .1
                .len(),
            1
        );
        rig.trees.apply(tree(0), Mutation::Retire).await.unwrap();
        assert_paired(
            &db,
            rig.parts.arrivals().namespace_id(),
            "after the retirement",
        )
        .await;
        assert!(
            arrivals(&db, rig.parts.arrivals().namespace_id())
                .await
                .1
                .is_empty()
        );
        rig.run(vec![Doc::new(0).commits(&[3])]).await;
        assert_paired(
            &db,
            rig.parts.arrivals().namespace_id(),
            "after it returned",
        )
        .await;
        assert_eq!(
            arrivals(&db, rig.parts.arrivals().namespace_id())
                .await
                .1
                .len(),
            1
        );
    });
}

async fn flaky_store(
    flaky: FaultyDb<Database>,
) -> SedimentreeStore<FaultyDb<Database>, CountLeadingZeroBytes> {
    let parts = parts_over(flaky.clone()).await;
    SedimentreeStore::unauthored(flaky, CountLeadingZeroBytes).publishing(parts)
}

async fn flaky_rig(flaky: FaultyDb<Database>) -> Rig<FaultyDb<Database>> {
    let trees = flaky_store(flaky.clone()).await;
    Rig::over(flaky, trees, super::fixture_individual()).await
}

async fn two_trees() -> crate::executor::CommitPlan<super::Ref, ()> {
    plan(vec![Doc::new(0).commits(&[0]), Doc::new(1).commits(&[1])]).await
}
