//! Law 4: the automerge_heads row is written exactly when the tree's prior revision is the one it was
//! computed against. Law 2: a plan is one revision, and `Landed` is what the change feed shows.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::ObjKey;
use big_automata::part_store::PartStoreRead as _;
use big_automata_sqlite::SqlitePartStore;
use futures::executor::block_on;
use sedimentree_core::depth::CountLeadingZeroBytes;

use super::Doc;
use super::Rig;
use super::fresh_db;
use super::head;
use super::tree;
use crate::document::Landed;
use crate::executor::AutomergeHeads;
use crate::executor::AutomergeHeadsOutcome;
use crate::executor::automerge_heads_part;
use crate::scope::GroupScope;
use crate::scope::ScopeCell;
use crate::scope::ScopeWatch;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::suite::pooled;

fn written(heads: &[u8], rev: u64) -> Option<AutomergeHeads> {
    Some(AutomergeHeads {
        heads: heads.iter().copied().map(head).collect(),
        rev,
    })
}

async fn automerge_heads_of(rig: &Rig<sqlite_rs::Database>, doc: u8) -> Option<AutomergeHeads> {
    rig.automerge_heads(doc)
        .await
        .map(|(automerge_heads, _)| automerge_heads)
}

#[test]
fn the_automerge_heads_row_is_written_only_if_the_tree_is_where_the_heads_were_computed() {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;

        // A new tree is at revision 0.
        let first = rig
            .run(vec![Doc::new(0).commits(&[0]).automerge_heads(&[1], 0)])
            .await;
        assert_eq!(
            first.docs[0].landed,
            Landed {
                rev: 1,
                prior_rev: 0
            }
        );
        assert_eq!(
            first.docs[0].automerge_heads,
            AutomergeHeadsOutcome::Written
        );
        assert_eq!(automerge_heads_of(&rig, 0).await, written(&[1], 1));

        // Computed against revision 0, but the tree has moved to 1: the row is skipped, and the
        // commit is not.
        let stale = rig
            .run(vec![Doc::new(0).commits(&[1]).automerge_heads(&[2], 0)])
            .await;
        assert_eq!(
            stale.docs[0].landed,
            Landed {
                rev: 2,
                prior_rev: 1
            }
        );
        assert_eq!(stale.docs[0].automerge_heads, AutomergeHeadsOutcome::Stale);
        assert_eq!(
            automerge_heads_of(&rig, 0).await,
            written(&[1], 1),
            "unchanged"
        );
        assert!(rig.feed().await.contains_key(&tree(0)));

        // Computed against the tree's current revision: written, and it records the revision of
        // the plan's batch.
        let current = rig
            .run(vec![Doc::new(0).commits(&[2]).automerge_heads(&[3], 2)])
            .await;
        assert_eq!(
            current.docs[0].landed,
            Landed {
                rev: 3,
                prior_rev: 2
            }
        );
        assert_eq!(
            current.docs[0].automerge_heads,
            AutomergeHeadsOutcome::Written
        );
        assert_eq!(automerge_heads_of(&rig, 0).await, written(&[3], 3));

        // A automerge_heads alone, no commit (how remote content is published): the tree does not move,
        // the row records the revision it is at.
        let publish = rig.run(vec![Doc::new(0).automerge_heads(&[4], 3)]).await;
        assert_eq!(
            publish.docs[0].landed,
            Landed {
                rev: 3,
                prior_rev: 3
            }
        );
        assert_eq!(publish.tree_rev, None);
        assert_eq!(automerge_heads_of(&rig, 0).await, written(&[4], 3));
        assert_eq!(rig.trees_latest().await, 3);

        // A document with no row asks for none.
        let plain = rig.run(vec![Doc::new(1).commits(&[0])]).await;
        assert_eq!(plain.docs[0].automerge_heads, AutomergeHeadsOutcome::Absent);
        assert_eq!(automerge_heads_of(&rig, 1).await, None);
    });
}

/// Law 6, both halves. The automerge_heads is a member of exactly the automerge-heads-scope parts of the parts
/// its document's object is in (so a local reader lists automerge_heads by group part), and of the
/// group part itself, which a peer is served, it is not.
#[test]
fn a_automerge_heads_row_is_in_the_automerge_heads_scope_of_the_documents_group_parts_and_not_in_them()
 {
    block_on(async {
        let rig = Rig::on(fresh_db().await).await;
        rig.run(vec![Doc::new(0).commits(&[0]).automerge_heads(&[1], 0)])
            .await;
        let (_, parts) = rig.automerge_heads(0).await.unwrap();
        assert_eq!(
            parts,
            [automerge_heads_part(&super::group())].into(),
            "the automerge_heads is in the automerge_heads scope of the group, and only there"
        );
        assert!(!parts.contains(&super::group()));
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
        let parts = SqlitePartStore::open(db.clone(), Arc::new(web_time::Instant::now))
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

/// Law 7. A automerge_heads row of a document none of whose parts the heads scope admits is skipped, and
/// the rest of the plan (the commit) is not. A document in an admitted part publishes as before,
/// and only into the automerge_heads scope of the parts that are admitted.
#[test]
fn a_automerge_heads_row_is_written_only_for_a_document_in_an_admitted_part() {
    block_on(async {
        let elsewhere = ScopeWatch::fixed(GroupScope::Parts([super::extra_part()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(elsewhere);
        let out = rig
            .run(vec![Doc::new(0).commits(&[0]).automerge_heads(&[1], 0)])
            .await;
        assert_eq!(
            out.docs[0].automerge_heads,
            AutomergeHeadsOutcome::OutOfScope
        );
        assert_eq!(out.docs[0].landed.rev, 1, "the commit landed");
        assert_eq!(automerge_heads_of(&rig, 0).await, None);

        let admitted = ScopeWatch::fixed(GroupScope::Parts([super::group()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(admitted);
        let out = rig
            .run(vec![Doc::new(0).commits(&[0]).automerge_heads(&[1], 0)])
            .await;
        assert_eq!(out.docs[0].automerge_heads, AutomergeHeadsOutcome::Written);
        assert_eq!(automerge_heads_of(&rig, 0).await, written(&[1], 1));
    });
}

/// A automerge_heads follows only the admitted parts of its document: a document in two parts, one of
/// them admitted, is listed by the automerge_heads scope of that one.
#[test]
fn a_automerge_heads_joins_only_the_admitted_parts_of_its_document() {
    block_on(async {
        let admitted = ScopeWatch::fixed(GroupScope::Parts([super::group()].into()));
        let rig = Rig::on(fresh_db().await).await.scoped(admitted);
        let mut plan = rig
            .plan(vec![Doc::new(0).commits(&[0]).automerge_heads(&[1], 0)])
            .await;
        plan.parts
            .add
            .push((super::doc_obj(0), super::extra_part()));
        rig.exec.execute(plan).await.unwrap();
        let (_, parts) = rig.automerge_heads(0).await.unwrap();
        assert_eq!(parts, [automerge_heads_part(&super::group())].into());
    });
}

/// Law 3 at the store: a scope that narrows retracts what was published. The automerge_heads of a
/// document that left the scope entirely is dropped, one that keeps a part stays in that part
/// only, and a publication that follows the change is refused (law 7), so it cannot undo it.
#[test]
fn narrowing_the_scope_retracts_the_heads_it_no_longer_admits() {
    block_on(async {
        let cell = ScopeCell::new(GroupScope::All);
        let rig = Rig::on(fresh_db().await).await.scoped(cell.watch());
        let mut plan = rig
            .plan(vec![
                Doc::new(0).commits(&[0]).automerge_heads(&[1], 0),
                Doc::new(1).commits(&[0]).automerge_heads(&[1], 0),
            ])
            .await;
        plan.parts
            .add
            .push((super::doc_obj(0), super::extra_part()));
        rig.exec.execute(plan).await.unwrap();
        let both: BTreeSet<_> = [
            automerge_heads_part(&super::group()),
            automerge_heads_part(&super::extra_part()),
        ]
        .into();
        assert_eq!(rig.automerge_heads(0).await.unwrap().1, both);

        let docs: Vec<_> = (0..2)
            .map(|doc| (super::doc_obj(doc), super::automerge_heads_obj(doc)))
            .collect();
        // document 0 is in `extra` and `group`, document 1 only in `group`
        cell.set(GroupScope::Parts([super::extra_part()].into()));
        rig.exec.align_heads(&docs).await.unwrap();
        assert_eq!(
            rig.automerge_heads(0).await.unwrap().1,
            [automerge_heads_part(&super::extra_part())].into(),
            "document 0 keeps the admitted part only"
        );
        assert_eq!(
            automerge_heads_of(&rig, 1).await,
            None,
            "document 1 left the scope"
        );

        let refused = rig
            .run(vec![Doc::new(1).commits(&[1]).automerge_heads(&[2], 1)])
            .await;
        assert_eq!(
            refused.docs[0].automerge_heads,
            AutomergeHeadsOutcome::OutOfScope
        );
        assert_eq!(automerge_heads_of(&rig, 1).await, None);

        // widening is the Hub's catch-up, not the store's: nothing is published by the change
        cell.set(GroupScope::All);
        rig.exec.align_heads(&docs).await.unwrap();
        assert_eq!(automerge_heads_of(&rig, 1).await, None);
        assert_eq!(
            rig.automerge_heads(0).await.unwrap().1,
            both,
            "document 0 follows its parts again"
        );
        let again = rig
            .run(vec![Doc::new(1).commits(&[2]).automerge_heads(&[3], 2)])
            .await;
        assert_eq!(
            again.docs[0].automerge_heads,
            AutomergeHeadsOutcome::Written
        );
    });
}
