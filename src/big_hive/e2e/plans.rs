//! Writes that span documents, through the coordinator's driver: one transaction, nothing on a
//! failure, a retry that encrypts only the document whose epoch moved, and a refusal that
//! releases every document.

use super::*;
use crate::coordinator::PlanError;
use crate::document::Rejected;
use crate::document::Work;
use crate::executor::frontier_part;
use crate::executor::suite::dump;

fn put_in(key: &'static str, val: &'static str) -> Work<Out> {
    Work::Op(put(key, val))
}

fn outputs(answer: coordinator::Answer<Out>) -> Vec<(DocId, Option<String>)> {
    answer
        .expect("the plan commits")
        .into_iter()
        .map(|(doc, out)| (doc, out.flatten()))
        .collect()
}

#[test]
fn a_plan_over_two_documents_lands_in_one_transaction() {
    local(async {
        let mut world = World::real(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);

        let answer = world
            .coordinator
            .submit(vec![(0, put_in("a", "1")), (1, put_in("b", "2"))], None)
            .await;
        assert_eq!(
            outputs(answer),
            [(0, Some("1".to_owned())), (1, Some("2".to_owned()))]
        );

        // one commit call, one revision for both trees, one signed commit each
        assert_eq!(world.backend.commits.load(Ordering::SeqCst), 1);
        let (rev0, rev1) = (world.tree_rev(0).await, world.tree_rev(1).await);
        assert_eq!(rev0, rev1, "the plan is one step on the change feed");
        for doc in [0, 1] {
            let commits = world.commits(doc).await;
            assert_eq!(commits.len(), 1);
            commits[0]
                .signed()
                .try_verify()
                .expect("the signature verifies");
            assert_eq!(commits[0].issuer(), World::signer_key());
            let (heads, frontier_rev, parts) = world.frontier(doc).await.unwrap();
            assert_eq!(heads.len(), 1);
            assert_eq!(frontier_rev, rev0);
            assert_eq!(
                parts,
                BTreeSet::from([
                    frontier_part(&group()),
                    crate::executor::frontier_all_part()
                ])
            );
        }

        // each document applied its change
        let (h0, h1) = (zero.open().await, one.open().await);
        assert_eq!(zero.read(h0, get("a")).await.unwrap().as_deref(), Some("1"));
        assert_eq!(one.read(h1, get("b")).await.unwrap().as_deref(), Some("2"));

        zero.close(h0);
        one.close(h1);
        drop((zero, one));
        world.finish().await;
    });
}

#[test]
fn a_plan_whose_commit_fails_writes_nothing_and_releases_both_documents() {
    local(async {
        let mut world = World::real(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);
        let before = dump(&world.db).await;

        world.backend.fail_next(Fail::Before);
        let answer = world
            .coordinator
            .submit(vec![(0, put_in("a", "1")), (1, put_in("b", "2"))], None)
            .await;
        assert_eq!(answer, Err(PlanError::Failed));
        assert_eq!(
            dump(&world.db).await,
            before,
            "not one row of the plan is visible"
        );
        // (both encryptions were settled as not applied; `finish` checks each was settled once)
        assert!(
            world
                .cipher
                .settled
                .lock()
                .unwrap()
                .iter()
                .all(|(_, applied)| !applied)
        );

        // both documents were released and see nothing of it
        let (h0, h1) = (zero.open().await, one.open().await);
        assert_eq!(zero.read(h0, get("a")).await.unwrap(), None);
        assert_eq!(one.read(h1, get("b")).await.unwrap(), None);
        // and a later plan commits
        let answer = world
            .coordinator
            .submit(vec![(0, put_in("a", "1")), (1, put_in("b", "2"))], None)
            .await;
        outputs(answer);
        assert_eq!(world.commits(0).await.len(), 1);
        assert_eq!(world.commits(1).await.len(), 1);

        zero.close(h0);
        one.close(h1);
        drop((zero, one));
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs a membership change of one document between its encryption and the commit
// (`bump_epoch_after_next_encryption`).
fn a_stale_plan_encrypts_again_only_the_document_whose_epoch_moved() {
    local(async {
        let mut world = World::new().await;
        let (zero, one) = (world.start(0).await, world.start(1).await);

        world.cipher.bump_epoch_after_next_encryption(1);
        let answer = world
            .coordinator
            .submit(vec![(0, put_in("a", "1")), (1, put_in("b", "2"))], None)
            .await;
        outputs(answer);

        assert_eq!(
            world.cipher.encryptions_of(0),
            1,
            "its encryption was still good"
        );
        assert_eq!(world.cipher.encryptions_of(1), 2);
        assert_eq!(
            world.backend.commits.load(Ordering::SeqCst),
            2,
            "the first wrote nothing"
        );
        // the retry committed the first document's earlier encryption together with the new one
        assert_eq!(world.tree_rev(0).await, world.tree_rev(1).await);
        assert_eq!(world.commits(0).await.len(), 1);
        assert_eq!(world.commits(1).await.len(), 1);
        let settled = world.cipher.settled.lock().unwrap().clone();
        assert_eq!(settled.iter().filter(|(_, applied)| !applied).count(), 1);
        assert_eq!(settled.iter().filter(|(_, applied)| *applied).count(), 2);

        drop((zero, one));
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs a document whose content has no key on this node (`withheld`).
fn a_plan_a_parked_document_refuses_aborts_whole_and_releases_the_rest() {
    local(async {
        let mut world = World::new().await;
        // document 1 has content that, on this node, has no key
        let one = world.start(1).await;
        let h1 = one.open().await;
        one.write(h1, put("old", "x")).await.unwrap();
        one.close(h1);
        world.stop(1, one).await;
        world.cipher.withheld.lock().unwrap().insert(1);

        let (zero, one) = (world.start(0).await, world.start(1).await);
        let before = dump(&world.db).await;
        let answer = world
            .coordinator
            .submit(vec![(0, put_in("a", "1")), (1, put_in("b", "2"))], None)
            .await;
        assert_eq!(
            answer,
            Err(PlanError::Refused {
                doc: 1,
                why: Rejected::Parked
            })
        );
        assert_eq!(dump(&world.db).await, before);

        // document 0 was released: it writes on its own
        let h0 = zero.open().await;
        zero.write(h0, put("a", "1")).await.unwrap();
        assert_eq!(world.commits(0).await.len(), 1);

        zero.close(h0);
        drop((zero, one));
        world.finish().await;
    });
}
