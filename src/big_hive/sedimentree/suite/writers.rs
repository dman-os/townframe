//! Law 1's second half: only a writer's fragment covers. A relay, a reader or a stranger can put
//! a fragment in a tree, and it is stored, but it never deletes a commit and never dominates
//! another fragment, on the save that stores it or on any later one.

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

use super::TestDb;
use big_automata::rev::RevSource as _;
use future_form::Sendable;
use futures::executor::block_on;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::crypto::digest::Digest;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use subduction_core::storage::traits::Storage;
use subduction_crypto::signer::memory::MemorySigner;

use super::POOL;
use super::Spec;
use super::Store;
use super::pooled;
use super::seal;
use super::seal_fragment_by;
use super::tree_id;
use crate::executor::suite::fresh_db as fresh_database;
use crate::sedimentree::Mutation;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::write::PLANT;
use crate::sedimentree::write::Plant;

const C0: u8 = 0;
const C1: u8 = 1;
const B2: u8 = 2;
const C3: u8 = 3;
const D4: u8 = 4;

/// The seed of the document's writer: the fixture signer that seals the suite's commits.
const WRITER: u8 = 42;
/// A principal holding whatever standing a test grants it.
const OTHER: u8 = 7;
const TREE: u8 = 1;

/// The keyhive document of tree `n`: `id(n + 100)`, which can issue the grants over itself.
fn document(tree: SedimentreeId) -> Identifier {
    id(tree.as_bytes()[0].wrapping_add(100))
}

/// A store that asks the Keyline of `db` about the writers of the trees of [`document`].
fn keyed(db: &TestDb) -> Store {
    SedimentreeStore::new(db.clone(), CountLeadingZeroBytes, |tree| {
        Some(document(tree))
    })
}

async fn grant(db: &TestDb, seed: u8, power: Power) {
    let document = document(tree_id(TREE));
    let cert = signed(delegation(document, id(seed), document, power));
    Keyline::<Sendable>::insert(&SqliteKeyline::<(), TestDb>::new(db.clone()), vec![cert])
        .await
        .expect("a grant inserts");
}

async fn revoke(db: &TestDb, seed: u8, power: Power) {
    let document = document(tree_id(TREE));
    let granted = delegation(document, id(seed), document, power);
    let cert = signed(revocation::<()>(document, granted.digest()));
    Keyline::<Sendable>::insert(&SqliteKeyline::<(), TestDb>::new(db.clone()), vec![cert])
        .await
        .expect("a revocation inserts");
}

async fn commit(store: &Store, head: u8, parents: &[u8]) {
    let id = tree_id(TREE);
    let (commits, fragments) = seal(
        id,
        &[Spec::Commit {
            head,
            parents: parents.to_vec(),
            blob: 0,
            pcs: None,
        }],
    )
    .await;
    store
        .apply(id, Mutation::Save { commits, fragments })
        .await
        .expect("a commit saves");
}

/// A fragment of the tree headed by pool commit `head`, covering `checkpoints`, signed by the
/// principal of `seed`; `blob` makes two fragments of one head differ.
async fn fragment(store: &Store, seed: u8, head: u8, checkpoints: &[u8], blob: u8) {
    let id = tree_id(TREE);
    let fragment = seal_fragment_by(
        &MemorySigner::from_bytes(&[seed; 32]),
        id,
        pooled(head),
        BTreeSet::from([pooled(5)]),
        checkpoints.iter().map(|head| pooled(*head)).collect(),
        blob,
        None,
    )
    .await;
    store
        .apply(
            id,
            Mutation::Save {
                commits: Vec::new(),
                fragments: vec![fragment],
            },
        )
        .await
        .expect("a fragment saves");
}

/// The heads of the commit rows, and of the fragment rows with the verdict each was stored
/// under.
async fn rows(store: &Store, db: &TestDb) -> (Vec<CommitId>, Vec<(CommitId, bool)>) {
    let id = tree_id(TREE);
    let mut commits: Vec<_> = Storage::<Sendable>::list_commit_ids(store, id)
        .await
        .unwrap()
        .into_iter()
        .collect();
    commits.sort();
    // by pool number, which is how the expectations list them
    let mut verdicts: Vec<_> = fragment_rows(db)
        .await
        .into_iter()
        .map(|(head, covers, _)| (head, covers))
        .collect();
    verdicts.sort_by_key(|(head, _)| (0..POOL as u8).find(|n| pooled(*n) == *head));
    (commits, verdicts)
}

/// The fragment rows as the table holds them: head, verdict and digest.
async fn fragment_rows(db: &TestDb) -> Vec<(CommitId, bool, Vec<u8>)> {
    let set = db
        .query(
            "SELECT fragment_head, covers, digest FROM sedimentree_fragments ORDER BY fragment_head",
            (),
        )
        .await
        .unwrap();
    let mut rows: Vec<_> = set
        .rows
        .iter()
        .map(|row| {
            (
                CommitId::new(
                    row.get::<Vec<u8>>("fragment_head")
                        .unwrap()
                        .try_into()
                        .unwrap(),
                ),
                row.get::<i64>("covers").unwrap() == 1,
                row.get::<Vec<u8>>("digest").unwrap(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// A pool commit by number, for the expected rows.
fn heads(of: &[u8]) -> Vec<CommitId> {
    let mut heads: Vec<_> = of.iter().map(|head| pooled(*head)).collect();
    heads.sort();
    heads
}

/// The history every scene starts from: a chain of commits, 0 to 3, written by the writer.
async fn chain(store: &Store) {
    commit(store, C0, &[]).await;
    commit(store, C1, &[C0]).await;
    commit(store, B2, &[C1]).await;
    commit(store, C3, &[B2]).await;
}

/// What a principal with `standing` over the document (or none) does by putting fragments in:
/// nothing is deleted, in the save that stores them or in any later one, even by a store that
/// opens the rows afresh; and then the writer's own fragment prunes what is under it.
async fn a_fragment_of_a_non_writer_covers_nothing(standing: Option<Power>) {
    let db = TestDb::new(fresh_database().await);
    grant(&db, WRITER, Power::Edit).await;
    if let Some(power) = standing {
        grant(&db, OTHER, power).await;
    }
    let store = keyed(&db);
    chain(&store).await;

    // the fragment covers commits 0, 1 and 2, and is stored
    fragment(&store, OTHER, B2, &[C1, C0], 0).await;
    assert_eq!(
        rows(&store, &db).await,
        (heads(&[C0, C1, B2, C3]), vec![(pooled(B2), false)]),
        "stored, and nothing deleted"
    );

    // a later minimization, by a store that knows only the rows: a new commit, then a deeper
    // fragment that would dominate the first and cover everything
    let store = keyed(&db);
    commit(&store, D4, &[C3]).await;
    fragment(&store, OTHER, D4, &[C3, B2, C1, C0], 0).await;
    assert_eq!(
        rows(&store, &db).await,
        (
            heads(&[C0, C1, B2, C3, D4]),
            vec![(pooled(B2), false), (pooled(D4), false)]
        ),
        "no later save lets it cover, and it dominates nothing"
    );

    // the writer's own fragment, the same payload (a relay may only forward what a writer
    // made): it upgrades the stored row, and prunes
    fragment(&keyed(&db), WRITER, B2, &[C1, C0], 0).await;
    assert_eq!(
        rows(&store, &db).await,
        (
            heads(&[C3, D4]),
            vec![(pooled(B2), true), (pooled(D4), false)]
        ),
        "the writer's copy covers"
    );

    // and nothing a relay forwards afterwards takes it back
    fragment(&keyed(&db), OTHER, B2, &[C1, C0], 0).await;
    assert_eq!(
        rows(&store, &db).await,
        (
            heads(&[C3, D4]),
            vec![(pooled(B2), true), (pooled(D4), false)]
        )
    );
}

#[test]
fn law_1_a_fragment_of_a_relay_a_reader_or_a_stranger_covers_nothing() {
    for standing in [None, Some(Power::Relay), Some(Power::Read)] {
        block_on(a_fragment_of_a_non_writer_covers_nothing(standing));
    }
}

#[test]
fn law_1_an_editor_or_an_admin_covers() {
    for power in [Power::Edit, Power::Admin] {
        block_on(async {
            let db = TestDb::new(fresh_database().await);
            grant(&db, OTHER, power).await;
            let store = keyed(&db);
            chain(&store).await;
            fragment(&store, OTHER, B2, &[C1, C0], 0).await;
            assert_eq!(
                rows(&store, &db).await,
                (heads(&[C3]), vec![(pooled(B2), true)])
            );
        });
    }
}

#[test]
fn law_1_a_tree_of_no_document_has_no_writer() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        let store = SedimentreeStore::new(db.clone(), CountLeadingZeroBytes, |_| None);
        chain(&store).await;
        fragment(&store, WRITER, B2, &[C1, C0], 0).await;
        assert_eq!(
            rows(&store, &db).await,
            (heads(&[C0, C1, B2, C3]), vec![(pooled(B2), false)])
        );
    });
}

#[test]
fn law_1_a_head_holds_the_writers_payload_whichever_has_the_lower_digest_or_comes_first() {
    for (writers, others) in [(0, 1), (1, 0)] {
        for writer_first in [true, false] {
            block_on(async {
                let db = TestDb::new(fresh_database().await);
                grant(&db, WRITER, Power::Edit).await;
                let store = keyed(&db);
                chain(&store).await;
                if writer_first {
                    fragment(&store, WRITER, B2, &[C1, C0], writers).await;
                    fragment(&store, OTHER, B2, &[C1, C0], others).await;
                } else {
                    fragment(&store, OTHER, B2, &[C1, C0], others).await;
                    fragment(&store, WRITER, B2, &[C1, C0], writers).await;
                }
                assert_eq!(
                    rows(&store, &db).await,
                    (heads(&[C3]), vec![(pooled(B2), true)]),
                    "writer's blob {writers}, relay's {others}, writer first: {writer_first}"
                );
                // the payload at the head is the writer's: its digest, not the other's
                let held = fragment_rows(&db).await;
                let expected = Digest::hash(
                    seal_fragment_by(
                        &MemorySigner::from_bytes(&[WRITER; 32]),
                        tree_id(TREE),
                        pooled(B2),
                        BTreeSet::from([pooled(5)]),
                        vec![pooled(C1), pooled(C0)],
                        writers,
                        None,
                    )
                    .await
                    .verified
                    .payload(),
                );
                assert_eq!(held.len(), 1);
                assert_eq!(held[0].2, expected.into_bytes().to_vec());
            });
        }
    }
}

#[test]
fn law_1_a_writer_revoked_later_keeps_what_its_fragment_pruned_and_covers_nothing_new() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        grant(&db, OTHER, Power::Edit).await;
        let store = keyed(&db);
        chain(&store).await;
        fragment(&store, OTHER, B2, &[C1, C0], 0).await;
        assert_eq!(rows(&store, &db).await.0, heads(&[C3]));

        revoke(&db, OTHER, Power::Edit).await;
        // pruning was valid when stored: a later minimization does not bring the commits back,
        // and the fragment keeps its verdict
        let store = keyed(&db);
        commit(&store, D4, &[C3]).await;
        assert_eq!(
            rows(&store, &db).await,
            (heads(&[C3, D4]), vec![(pooled(B2), true)])
        );
        // a fragment it signs now covers nothing
        fragment(&store, OTHER, D4, &[C3], 0).await;
        assert_eq!(
            rows(&store, &db).await,
            (
                heads(&[C3, D4]),
                vec![(pooled(B2), true), (pooled(D4), false)]
            )
        );
    });
}

/// A store that lets a non-writer's fragment cover is caught by the law above.
#[test]
fn a_store_that_lets_a_non_writers_fragment_cover_is_caught() {
    PLANT.with(|slot| slot.set(Some(Plant::EveryoneCovers)));
    let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
        block_on(a_fragment_of_a_non_writer_covers_nothing(Some(
            Power::Relay,
        )));
    }))
    .is_err();
    PLANT.with(|slot| slot.set(None));
    assert!(caught, "the law did not catch a covering relay");
}

/// The verdict is not final: a grant that arrives after the fragment (the keyhive race the sync
/// retry loop exists for) promotes the stored fragment on the next rejudge, which prunes what it
/// spans, and the tree ends where it would have had the grant come first. Run in both orders.
async fn a_grant_that_arrives_late_promotes_the_fragment(late: bool) {
    let db = TestDb::new(fresh_database().await);
    let store = keyed(&db);
    if !late {
        grant(&db, OTHER, Power::Edit).await;
    }
    chain(&store).await;
    fragment(&store, OTHER, B2, &[C1, C0], 0).await;
    if late {
        assert_eq!(
            rows(&store, &db).await,
            (heads(&[C0, C1, B2, C3]), vec![(pooled(B2), false)]),
            "stored non-covering before the grant"
        );
        assert!(
            !store.rejudge(tree_id(TREE)).await.unwrap(),
            "nothing to promote before the grant"
        );
        grant(&db, OTHER, Power::Edit).await;
        let before = store.latest_rev().await.unwrap();
        assert!(store.rejudge(tree_id(TREE)).await.unwrap(), "promoted");
        assert!(store.latest_rev().await.unwrap() > before, "the rev moves");
    }
    assert_eq!(
        rows(&store, &db).await,
        (heads(&[C3]), vec![(pooled(B2), true)]),
        "late: {late}"
    );
    // settled: another rejudge changes nothing and moves nothing
    let settled = store.latest_rev().await.unwrap();
    assert!(!store.rejudge(tree_id(TREE)).await.unwrap());
    assert_eq!(store.latest_rev().await.unwrap(), settled);
}

#[test]
fn law_1_a_late_grant_promotes_the_stored_fragment_and_prunes_what_it_spans() {
    for late in [false, true] {
        block_on(a_grant_that_arrives_late_promotes_the_fragment(late));
    }
}

/// A store that never judges again leaves the late-granted fragment inert, and the law above
/// catches it.
#[test]
fn a_store_that_never_rejudges_is_caught() {
    PLANT.with(|slot| slot.set(Some(Plant::NeverRejudge)));
    let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
        block_on(a_grant_that_arrives_late_promotes_the_fragment(true));
    }))
    .is_err();
    PLANT.with(|slot| slot.set(None));
    assert!(
        caught,
        "the law did not catch a verdict that is never asked again"
    );
}

/// Only standing now promotes: a grant revoked before the rejudge leaves the fragment inert, a
/// reader's grant does too, and a covering fragment is never judged again, so a revocation after
/// its promotion does not undo what it pruned.
#[test]
fn law_1_a_rejudge_promotes_on_standing_now_and_a_promotion_is_final() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        let store = keyed(&db);
        chain(&store).await;
        fragment(&store, OTHER, B2, &[C1, C0], 0).await;

        grant(&db, OTHER, Power::Read).await;
        assert!(!store.rejudge(tree_id(TREE)).await.unwrap());
        grant(&db, OTHER, Power::Edit).await;
        revoke(&db, OTHER, Power::Edit).await;
        revoke(&db, OTHER, Power::Read).await;
        assert!(!store.rejudge(tree_id(TREE)).await.unwrap());
        assert_eq!(
            rows(&store, &db).await,
            (heads(&[C0, C1, B2, C3]), vec![(pooled(B2), false)])
        );

        // another writer's grant over the same document, then a promotion, then a revocation
        let other = 9;
        fragment(&store, other, D4, &[C3, B2, C1, C0], 0).await;
        grant(&db, other, Power::Edit).await;
        assert!(store.rejudge(tree_id(TREE)).await.unwrap());
        let promoted = rows(&store, &db).await;
        assert!(promoted.1.contains(&(pooled(D4), true)));
        revoke(&db, other, Power::Edit).await;
        assert!(!store.rejudge(tree_id(TREE)).await.unwrap());
        assert_eq!(rows(&store, &db).await, promoted);
    });
}

/// What a tree holds is what it covers, as the tree itself answers it: a loose commit, a covering
/// fragment's head, and the commits a covering fragment absorbed (which no row stores any more).
/// A commit the tree only refers to (the fragment's boundary) is not held, and a fragment that
/// does not cover absorbed nothing.
#[test]
fn law_1_a_head_is_held_when_the_tree_covers_it_and_not_when_it_only_refers_to_it() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        let store = keyed(&db);
        grant(&db, OTHER, Power::Edit).await;
        chain(&store).await;
        // the writer's fragment absorbs commits 0 and 1 and the head, whose rows are gone
        fragment(&store, OTHER, B2, &[C1, C0], 0).await;
        assert_eq!(rows(&store, &db).await.0, heads(&[C3]));
        let held = async |of: &[u8]| {
            store
                .holds_heads(tree_id(TREE), &heads(of))
                .await
                .expect("the rows read")
        };
        assert!(held(&[C3]).await, "a loose commit");
        assert!(held(&[B2]).await, "a covering fragment's head");
        assert!(held(&[C1, C0]).await, "what the fragment absorbed");
        assert!(held(&[]).await);
        assert!(!held(&[5]).await, "the boundary is referred to, not held");
        assert!(!held(&[D4]).await, "a commit the tree does not have");
        assert!(!held(&[C3, D4]).await, "every head must be held");

        // a fragment of someone with no standing is stored and covers nothing, so it holds
        // neither its head nor what it lists
        let db = TestDb::new(fresh_database().await);
        let store = keyed(&db);
        grant(&db, WRITER, Power::Edit).await;
        chain(&store).await;
        fragment(&store, OTHER, D4, &[6], 0).await;
        let held = async |of: &[u8]| {
            store
                .holds_heads(tree_id(TREE), &heads(of))
                .await
                .expect("the rows read")
        };
        assert!(!held(&[D4]).await, "an inert fragment's head");
        assert!(!held(&[6]).await, "what an inert fragment lists");
        assert!(held(&[C3]).await);
    });
}

/// A head says nothing of the history under it. A tree that was handed `x` and `z` of
/// `x -> y -> z` holds `z` ([`holds_heads`](SedimentreeStore::holds_heads)) and not its history:
/// `y` is only referred to. What a covering fragment absorbed is history held (no row stores it),
/// so a gap is only a parent that no row and no covering fragment accounts for.
#[test]
fn law_1_a_head_over_a_missing_middle_is_held_and_its_history_is_not() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        grant(&db, OTHER, Power::Edit).await;
        let store = keyed(&db);
        let history = async |store: &Store, of: &[u8]| {
            store
                .holds_history(tree_id(TREE), &heads(of))
                .await
                .expect("the rows read")
        };
        commit(&store, C0, &[]).await;
        assert!(
            history(&store, &[C0]).await,
            "a root has no history to lack"
        );
        assert!(history(&store, &[]).await);

        // z is stored with x, and y between them is not
        commit(&store, C3, &[B2]).await;
        assert!(
            store
                .holds_heads(tree_id(TREE), &heads(&[C3]))
                .await
                .unwrap()
        );
        assert!(
            !history(&store, &[C3]).await,
            "the head over a missing middle"
        );
        assert!(
            history(&store, &[C0]).await,
            "what is under no gap stays held"
        );
        assert!(
            !history(&store, &[C0, C3]).await,
            "every head's history must be held"
        );

        // y arrives, and still hangs on a parent that is not here
        commit(&store, B2, &[C1]).await;
        assert!(!history(&store, &[C3]).await, "the gap moved down a step");
        commit(&store, C1, &[C0]).await;
        assert!(history(&store, &[C3]).await, "the chain is whole");

        // a covering fragment absorbs the middle: no row stores it, and it is not a gap
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        grant(&db, OTHER, Power::Edit).await;
        let store = keyed(&db);
        chain(&store).await;
        fragment(&store, OTHER, B2, &[C1, C0], 0).await;
        assert_eq!(rows(&store, &db).await.0, heads(&[C3]));
        assert!(history(&store, &[C3]).await, "history a fragment holds");

        // a fragment that covers nothing absorbs nothing, so the gap under its head stays one
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        let store = keyed(&db);
        commit(&store, C3, &[B2]).await;
        fragment(&store, OTHER, B2, &[C1, C0], 0).await;
        assert!(
            !history(&store, &[C3]).await,
            "an inert fragment's head is not the middle"
        );
    });
}

/// A concurrent writer branches from the middle of what a fragment later covers: `e` is a child
/// of `c1`, which is neither the fragment's head nor a boundary, but interior to its range. The
/// tree that has everything keeps `c1` and `c0` loose under `e` (minimization drops a commit only
/// when every range it is in is covered, and `e`'s path has none), so a held history never has
/// a parent inside a fragment's range that is neither stored nor a checkpoint, and holding the
/// fragment and `e` without `c1` is a gap, which a round fills.
#[test]
fn law_1_a_branch_from_inside_a_fragments_range_keeps_its_parents_and_lacking_them_is_a_gap() {
    const E: u8 = 5;
    block_on(async {
        let history = async |store: &Store, of: &[u8]| {
            store
                .holds_history(tree_id(TREE), &heads(of))
                .await
                .expect("the rows read")
        };

        // the holder of everything: the chain and the branch, then the writer's fragment
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        grant(&db, OTHER, Power::Edit).await;
        let store = keyed(&db);
        chain(&store).await;
        commit(&store, E, &[C1]).await;
        fragment(&store, OTHER, B2, &[C0], 0).await;
        assert_eq!(
            rows(&store, &db).await,
            (heads(&[C0, C1, E, C3]), vec![(pooled(B2), true)]),
            "the branch keeps what it hangs from loose; the fragment took the head under c3"
        );
        assert!(
            history(&store, &[C3, E]).await,
            "a complete tree is no gap, whatever fragment it has"
        );

        // a holder of the fragment, the branch and the tip, and not of the interior commit
        let db = TestDb::new(fresh_database().await);
        grant(&db, WRITER, Power::Edit).await;
        grant(&db, OTHER, Power::Edit).await;
        let store = keyed(&db);
        fragment(&store, OTHER, B2, &[C0], 0).await;
        commit(&store, C3, &[B2]).await;
        commit(&store, E, &[C1]).await;
        assert!(
            store
                .holds_heads(tree_id(TREE), &heads(&[C3, E]))
                .await
                .unwrap()
        );
        assert!(
            history(&store, &[C3]).await,
            "the tip hangs from the fragment's head"
        );
        assert!(
            !history(&store, &[C3, E]).await,
            "the branch hangs from c1, which is in the fragment's range and not held"
        );
        commit(&store, C1, &[C0]).await;
        assert!(
            history(&store, &[C3, E]).await,
            "c1 arrives, and c0 under it is the fragment's checkpoint"
        );
    });
}

/// A fragment that covers nothing is stored, but the tree the node is handed (to summarize, to
/// diff against a peer's, to take the heads of) does not list it: in a summary it would claim the
/// range under it, the peer's diff would skip the commits there, and a reader that holds the
/// fragment without the commits under it would never be sent them.
#[test]
fn law_1_the_tree_the_node_is_handed_lists_no_fragment_that_covers_nothing() {
    block_on(async {
        let db = TestDb::new(fresh_database().await);
        let store = keyed(&db);
        grant(&db, WRITER, Power::Edit).await;
        chain(&store).await;
        fragment(&store, OTHER, D4, &[6], 0).await;
        assert_eq!(
            rows(&store, &db).await.1,
            vec![(pooled(D4), false)],
            "stored, as a row"
        );
        // the tree the save warmed, and the tree a store that opens the rows afresh reads
        for reader in [store.clone(), keyed(&db)] {
            let tree = reader
                .tree(tree_id(TREE))
                .await
                .unwrap()
                .expect("the tree exists");
            assert_eq!(tree.tree().fragments().count(), 0, "no fragment listed");
            assert!(!tree.tree().heads_assuming_minimal().contains(&pooled(D4)));
        }
    });
}
