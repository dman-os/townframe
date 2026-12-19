//! Law 4: the frontier row is written exactly when the tree's prior revision is the one it was
//! computed against. Law 2: a plan is one revision, and `Landed` is what the change feed shows.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::part_store::PartStoreRead as _;
use big_automata::part_store::PartStoreWrite as _;
use big_automata_rpc_core::ObjKey;
use big_automata_sqlite::keys::BlobKey as _;
use futures::executor::block_on;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sqlite_rs::SqliteDb as _;

use super::Doc;
use super::Rig;
use super::fresh_db;
use super::head;
use super::tree;
use crate::HiveNamespaces as _;
use crate::document::Landed;
use crate::executor::Frontier;
use crate::executor::FrontierOutcome;
use crate::executor::frontier_all_part;
use crate::executor::frontier_part;
use crate::scope::GroupScope;
use crate::scope::ScopeCell;
use crate::scope::ScopeWatch;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::suite::pooled;
use big_automata::rev::RevSource;

fn written(heads: &[u8], rev: u64) -> Option<Frontier> {
    Some(Frontier {
        heads: heads.iter().copied().map(head).collect(),
        rev,
        epoch: 0,
    })
}

async fn frontier_of(rig: &Rig<sqlite_rs::Database>, doc: u8) -> Option<Frontier> {
    rig.frontier(doc).await.map(|(frontier, _)| frontier)
}

#[test]
fn the_frontier_row_is_written_only_if_the_tree_is_where_the_heads_were_computed() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;

        // A new tree is at revision 0.
        let first = rig
            .run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        assert_eq!(
            first.docs[0].landed,
            Landed {
                rev: 1,
                prior_rev: 0
            }
        );
        assert_eq!(first.docs[0].frontier, FrontierOutcome::Written);
        assert_eq!(frontier_of(&rig, 0).await, written(&[1], 1));

        // Computed against revision 0, but the tree has moved to 1: the row is skipped, and the
        // commit is not.
        let stale = rig
            .run(vec![Doc::new(0).commits(&[1]).frontier(&[2], 0)])
            .await;
        assert_eq!(
            stale.docs[0].landed,
            Landed {
                rev: 2,
                prior_rev: 1
            }
        );
        assert_eq!(stale.docs[0].frontier, FrontierOutcome::Stale);
        assert_eq!(frontier_of(&rig, 0).await, written(&[1], 1), "unchanged");
        assert!(rig.feed().await.contains_key(&tree(0)));

        // Computed against the tree's current revision: written, and it records the revision of
        // the plan's batch.
        let current = rig
            .run(vec![Doc::new(0).commits(&[2]).frontier(&[3], 2)])
            .await;
        assert_eq!(
            current.docs[0].landed,
            Landed {
                rev: 3,
                prior_rev: 2
            }
        );
        assert_eq!(current.docs[0].frontier, FrontierOutcome::Written);
        assert_eq!(frontier_of(&rig, 0).await, written(&[3], 3));

        // A frontier alone, no commit (how remote content is published): the tree does not move,
        // the row records the revision it is at.
        let publish = rig.run(vec![Doc::new(0).frontier(&[4], 3)]).await;
        assert_eq!(
            publish.docs[0].landed,
            Landed {
                rev: 3,
                prior_rev: 3
            }
        );
        assert_eq!(publish.tree_rev, None);
        assert_eq!(frontier_of(&rig, 0).await, written(&[4], 3));
        assert_eq!(rig.trees_latest().await, 3);

        // A document with no row asks for none.
        let plain = rig.run(vec![Doc::new(1).commits(&[0])]).await;
        assert_eq!(plain.docs[0].frontier, FrontierOutcome::Absent);
        assert_eq!(frontier_of(&rig, 1).await, None);
    });
}

/// Law 6, both halves. The frontier is a member of exactly the frontier-scope parts of the parts
/// its document's object is in (so a local reader lists frontiers by group part), in the heads
/// namespace; the served docs namespace, where the group part a peer is served lives, holds no
/// row of it.
#[test]
fn a_frontier_row_is_in_the_frontier_scope_of_the_documents_group_parts_and_not_in_the_docs_namespace()
 {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        rig.run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        let (_, parts) = rig.frontier(0).await.unwrap();
        assert_eq!(
            parts,
            [frontier_part(&super::group()), frontier_all_part()].into(),
            "the frontier is in the frontier scope of the group and the hive-wide one, and nowhere else"
        );
        assert!(
            rig.parts
                .obj_states(&[super::frontier_obj(0)])
                .await
                .unwrap()[0]
                .is_none(),
            "the served docs namespace holds no row of the frontier"
        );
        let object = rig
            .parts
            .obj_states(&[super::doc_obj(0)])
            .await
            .unwrap()
            .remove(0)
            .expect("the document's object is a member of the group");
        assert_eq!(object.parts, [super::group()].into());
    });
}

/// What a peer replays of a document is its tree object's payload, the **sedimentree heads**,
/// which the publishing store writes with the commit: the heads of the stored ciphertext's commit
/// graph, there before any document is materialized.
#[test]
fn a_publishing_store_writes_the_trees_heads_with_the_commit() {
    block_on(async {
        let db = fresh_db().await;
        let parts = crate::declared::open_parts(
            db.clone(),
            Arc::new(web_time::Instant::now),
            big_automata::kit::Rng::os(),
        )
        .await
        .unwrap();
        let trees = SedimentreeStore::unauthored(db.clone(), CountLeadingZeroBytes)
            .publishing(parts.clone());
        let rig = Rig::over(db, trees, super::fixture_individual()).await;
        rig.run(vec![Doc::new(0).commits(&[0, 1])]).await;

        let payload = rig
            .parts
            .obj_states(&[ObjKey::new(tree(0).as_bytes())])
            .await
            .unwrap()
            .remove(0)
            .and_then(|state| state.content)
            .expect("the tree's object has a payload")
            .0;
        let mut wanted: Vec<String> = [0, 1]
            .into_iter()
            .map(|n| {
                pooled(n)
                    .as_bytes()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect()
            })
            .collect();
        wanted.sort();
        assert_eq!(payload, serde_json::json!({ "heads": wanted }));
    });
}

#[test]
fn a_multi_document_plan_is_one_revision_and_landed_is_what_the_feed_shows() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        let first = rig
            .run(vec![
                Doc::new(0).commits(&[0]),
                Doc::new(1).commits(&[0, 1]),
                Doc::new(2).commits(&[3]),
            ])
            .await;
        assert_eq!(first.tree_rev, Some(1));
        for report in &first.docs {
            assert_eq!(
                report.landed,
                Landed {
                    rev: 1,
                    prior_rev: 0
                }
            );
        }
        let feed = rig.feed().await;
        assert_eq!(feed.len(), 3);
        assert!(
            feed.values().all(|rev| *rev == 1),
            "one step for the batch: {feed:?}"
        );
        assert_eq!(rig.trees_latest().await, 1);

        // Two documents change; the third is saved a commit it already holds, which changes
        // nothing and so stays where it was.
        let second = rig
            .run(vec![
                Doc::new(0).commits(&[1]),
                Doc::new(1).commits(&[2]),
                Doc::new(2).commits(&[3]),
            ])
            .await;
        assert_eq!(second.tree_rev, Some(2));
        assert_eq!(
            second.landed(),
            vec![
                (
                    0,
                    Landed {
                        rev: 2,
                        prior_rev: 1
                    }
                ),
                (
                    1,
                    Landed {
                        rev: 2,
                        prior_rev: 1
                    }
                ),
                (
                    2,
                    Landed {
                        rev: 1,
                        prior_rev: 1
                    }
                ),
            ]
        );
        let feed = rig.feed().await;
        for (doc, rev) in [(0u8, 2), (1, 2), (2, 1)] {
            assert_eq!(feed[&tree(doc)], rev, "document {doc}");
        }
        assert_eq!(rig.trees_latest().await, 2);

        // A plan that changes no tree draws no revision.
        let none = rig.run(vec![Doc::new(2).commits(&[3])]).await;
        assert_eq!(none.tree_rev, None);
        assert_eq!(rig.trees_latest().await, 2);
    });
}

/// Law 7. A frontier row of a document none of whose parts the heads scope admits is skipped, and
/// the rest of the plan (the commit) is not. A document in an admitted part publishes as before,
/// and only into the frontier scope of the parts that are admitted.
#[test]
fn a_frontier_row_is_written_only_for_a_document_in_an_admitted_part() {
    block_on(async {
        let elsewhere = ScopeWatch::fixed(GroupScope::Parts([super::extra_part()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(elsewhere);
        let out = rig
            .run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        assert_eq!(out.docs[0].frontier, FrontierOutcome::OutOfScope);
        assert_eq!(out.docs[0].landed.rev, 1, "the commit landed");
        assert_eq!(frontier_of(&rig, 0).await, None);

        let admitted = ScopeWatch::fixed(GroupScope::Parts([super::group()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(admitted);
        let out = rig
            .run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        assert_eq!(out.docs[0].frontier, FrontierOutcome::Written);
        assert_eq!(frontier_of(&rig, 0).await, written(&[1], 1));
    });
}

/// A frontier follows only the admitted parts of its document: a document in two parts, one of
/// them admitted, is listed by the frontier scope of that one.
#[test]
fn a_frontier_joins_only_the_admitted_parts_of_its_document() {
    block_on(async {
        let admitted = ScopeWatch::fixed(GroupScope::Parts([super::group()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(admitted);
        let mut plan = rig
            .plan(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        plan.parts
            .add
            .push((super::doc_obj(0), super::extra_part()));
        rig.exec.execute(plan).await.unwrap();
        let (_, parts) = rig.frontier(0).await.unwrap();
        assert_eq!(
            parts,
            [frontier_part(&super::group()), frontier_all_part()].into()
        );
    });
}

/// Law 3 at the store: a scope that narrows retracts what was published. The frontier of a
/// document that left the scope entirely is dropped, one that keeps a part stays in that part
/// only, and a publication that follows the change is refused (law 7), so it cannot undo it.
#[test]
fn narrowing_the_scope_retracts_the_heads_it_no_longer_admits() {
    block_on(async {
        let cell = ScopeCell::new(GroupScope::All);
        let rig = Rig::on(fresh_db().await).await.scoped(cell.watch());
        let mut plan = rig
            .plan(vec![
                Doc::new(0).commits(&[0]).frontier(&[1], 0),
                Doc::new(1).commits(&[0]).frontier(&[1], 0),
            ])
            .await;
        plan.parts
            .add
            .push((super::doc_obj(0), super::extra_part()));
        rig.exec.execute(plan).await.unwrap();
        let both: BTreeSet<_> = [
            frontier_part(&super::group()),
            frontier_part(&super::extra_part()),
            frontier_all_part(),
        ]
        .into();
        assert_eq!(rig.frontier(0).await.unwrap().1, both);

        let docs: Vec<_> = (0..2)
            .map(|doc| (super::doc_obj(doc), super::frontier_obj(doc)))
            .collect();
        // document 0 is in `extra` and `group`, document 1 only in `group`
        cell.set(GroupScope::Parts([super::extra_part()].into()));
        rig.exec.align_heads(&docs).await.unwrap();
        assert_eq!(
            rig.frontier(0).await.unwrap().1,
            [frontier_part(&super::extra_part()), frontier_all_part()].into(),
            "document 0 keeps the admitted part (and the hive-wide one)"
        );
        assert_eq!(
            frontier_of(&rig, 1).await,
            None,
            "document 1 left the scope"
        );

        let refused = rig
            .run(vec![Doc::new(1).commits(&[1]).frontier(&[2], 1)])
            .await;
        assert_eq!(refused.docs[0].frontier, FrontierOutcome::OutOfScope);
        assert_eq!(frontier_of(&rig, 1).await, None);

        // widening is the Hub's catch-up, not the store's: nothing is published by the change
        cell.set(GroupScope::All);
        rig.exec.align_heads(&docs).await.unwrap();
        assert_eq!(frontier_of(&rig, 1).await, None);
        assert_eq!(
            rig.frontier(0).await.unwrap().1,
            both,
            "document 0 follows its parts again"
        );
        let again = rig
            .run(vec![Doc::new(1).commits(&[2]).frontier(&[3], 2)])
            .await;
        assert_eq!(again.docs[0].frontier, FrontierOutcome::Written);
    });
}

/// A frontier row that differs only in its epoch is a different payload: the part store stamps it
/// a new revision, which is how a consumer following the frontier learns of a key epoch move that
/// changed no head (ADR 063 section 4).
#[test]
fn a_frontier_that_differs_only_in_its_epoch_is_a_new_revision_and_the_same_row_is_not() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        rig.run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;
        let before = RevSource::latest_rev(&rig.parts).await.unwrap();

        // the same row again: nothing changed, so nothing is stamped
        rig.run(vec![Doc::new(0).frontier(&[1], 1)]).await;
        assert_eq!(RevSource::latest_rev(&rig.parts).await.unwrap(), before);

        // the same heads at the same tree revision, materialized at a later epoch
        let moved = rig
            .run(vec![Doc::new(0).frontier(&[1], 1).frontier_epoch(3)])
            .await;
        assert_eq!(moved.docs[0].frontier, FrontierOutcome::Written);
        assert_eq!(
            frontier_of(&rig, 0).await,
            Some(Frontier {
                heads: vec![head(1)],
                rev: 1,
                epoch: 3,
            })
        );
        assert!(RevSource::latest_rev(&rig.parts).await.unwrap() > before);
    });
}

/// A document that arrived by interest alone is a member of the object lane and of no group part
/// (and one that no grant has put in a part is a member of nothing). The lane is no group's, so
/// no frontier follows a tree into it, and the frontier of such a document was listed by no part:
/// a local consumer following the frontier scope by group part never saw it, though the heads
/// scope admits it. The hive-wide frontier part lists every frontier the scope admits.
#[test]
fn a_frontier_of_a_document_in_no_group_part_is_listed_by_the_hive_wide_frontier_part() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        let mut plan = rig
            .plan(vec![Doc::new(2).commits(&[0]).frontier(&[1], 0)])
            .await;
        plan.parts.add.clear();
        plan.parts
            .add
            .push((super::doc_obj(2), crate::sedimentree::object_lane_part()));
        rig.exec.execute(plan).await.unwrap();
        let (_, parts) = rig.frontier(2).await.unwrap();
        assert_eq!(
            parts,
            [frontier_all_part()].into(),
            "listed by the hive-wide part alone: the lane is no group's"
        );
    });
}

/// The docs namespace and the heads namespace are two key spaces: an object of the docs
/// namespace keyed exactly like a frontier (and one that starts with the `frontier/` the heads
/// used to be spelled with) is another object than the frontier, whatever a plan says of it.
/// Before the namespaces split, the first of them *was* the frontier.
#[test]
fn an_object_of_the_docs_namespace_keyed_like_a_frontier_is_not_the_frontier() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        let lookalikes = [
            super::frontier_obj(0),
            ObjKey::new(&[b"frontier/".as_slice(), &[0u8; 32]].concat()),
        ];
        let mut tx = rig.parts.begin().await.unwrap();
        rig.parts
            .set_payloads(
                &mut tx,
                lookalikes
                    .iter()
                    .map(|key| (key.clone(), serde_json::json!("docs")))
                    .collect(),
            )
            .await
            .unwrap();
        rig.parts
            .add_members(
                &mut tx,
                &lookalikes
                    .iter()
                    .map(|key| (key.clone(), super::extra_part()))
                    .collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();

        rig.run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;

        assert_eq!(frontier_of(&rig, 0).await, written(&[1], 1));
        assert_eq!(
            rig.frontier(0).await.unwrap().1,
            [frontier_part(&super::group()), frontier_all_part()].into(),
            "the frontier is in the heads namespace's parts alone"
        );
        for key in &lookalikes {
            let state = rig
                .parts
                .obj_states(std::slice::from_ref(key))
                .await
                .unwrap()
                .remove(0)
                .expect("the docs namespace still holds its own object");
            assert_eq!(state.content.unwrap().0, serde_json::json!("docs"));
            assert_eq!(state.parts, [super::extra_part()].into());
        }
    });
}

/// A write commits a document's object lane, arrival marker and frontier row in three namespaces
/// through one transaction, at one store revision.
#[test]
fn a_tree_arrival_object_route_and_frontier_commit_at_one_rev_across_namespaces() {
    block_on(async {
        let db = fresh_db().await;
        let parts = crate::declared::open_parts(
            db.clone(),
            Arc::new(web_time::Instant::now),
            big_automata::kit::Rng::os(),
        )
        .await
        .unwrap();
        let trees =
            SedimentreeStore::unauthored(db.clone(), CountLeadingZeroBytes).publishing(parts);
        let rig = Rig::over(db, trees, super::fixture_individual()).await;
        // an earlier commit, so the revs are past the first one and a shared rev is no accident
        rig.run(vec![Doc::new(1).commits(&[0]).frontier(&[1], 0)])
            .await;
        rig.run(vec![Doc::new(0).commits(&[0]).frontier(&[1], 0)])
            .await;

        let (docs, heads) = (rig.parts.namespace_id(), rig.parts.heads().namespace_id());
        assert_ne!(docs, heads, "two namespaces");
        let x = rig.db.begin_read().await.unwrap();
        let in_docs = crate::sqlite::queries::member_rev(
            &x,
            docs,
            crate::sedimentree::object_lane_part().blob(),
            ObjKey::new(tree(0).as_bytes()).blob(),
        )
        .await
        .unwrap();
        let in_arrivals = crate::sqlite::queries::member_rev(
            &x,
            rig.parts.arrivals().namespace_id(),
            crate::sedimentree::arrivals_part().blob(),
            crate::sedimentree::arrival_obj(&tree(0)).blob(),
        )
        .await
        .unwrap();
        let in_heads = crate::sqlite::queries::member_rev(
            &x,
            heads,
            frontier_all_part().blob(),
            super::frontier_obj(0).blob(),
        )
        .await
        .unwrap();
        sqlite_rs::Database::end_read(x).await.unwrap();
        assert_eq!(in_docs, in_arrivals, "arrival and replay commit at one rev");
        assert_eq!(in_docs, in_heads, "one commit, one rev");
        assert!(in_docs > 1, "the second plan's rev");
    });
}
