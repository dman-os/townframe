//! Writes that span documents, through the coordinator's driver: one transaction, nothing on a
//! failure, a retry that encrypts only the document whose epoch moved, and a refusal that
//! releases every document.

use sqlite_rs::Sql;

use super::hub_driver::entry;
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
        .map(|(doc, written)| (doc, written.out.flatten()))
        .collect()
}

#[test]
fn a_plan_over_two_documents_lands_in_one_transaction() {
    local(async {
        let mut world = World::real(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);

        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                None,
            )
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
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                None,
            )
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
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                None,
            )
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
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                None,
            )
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
        one.write(h1, fixture_individual(), put("old", "x"))
            .await
            .unwrap();
        one.close(h1);
        world.stop(1, one).await;
        world.cipher.withheld.lock().unwrap().insert(1);

        let (zero, one) = (world.start(0).await, world.start(1).await);
        let before = dump(&world.db).await;
        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                None,
            )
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
        zero.write(h0, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        assert_eq!(world.commits(0).await.len(), 1);

        zero.close(h0);
        drop((zero, one));
        world.finish().await;
    });
}

/// A table of the caller's own, in the hive's database, and the rows a plan writes into it: a
/// closure that inserts `key`, counts its runs, and fails afterwards if `fail`.
mod caller {
    use sqlite_rs::SqliteDb as _;

    use super::*;
    use crate::executor::Rows;

    pub(super) async fn table(db: &Database) {
        db.write(|tx| {
            Box::pin(async move {
                Sql::new("CREATE TABLE caller_rows (k TEXT PRIMARY KEY, v TEXT NOT NULL)")
                    .execute(tx)
                    .await?;
                Ok::<_, sqlite_rs::SqlError>(())
            })
        })
        .await
        .expect("the caller's table is made");
    }

    pub(super) async fn keys(db: &Database) -> Vec<String> {
        let mut keys: Vec<String> = db
            .read(|tx| {
                Box::pin(async move {
                    Ok::<_, sqlite_rs::SqlError>(
                        Sql::new("SELECT k FROM caller_rows")
                            .query(tx)
                            .await?
                            .all::<(String,)>()?
                            .into_iter()
                            .map(|(key,)| key)
                            .collect(),
                    )
                })
            })
            .await
            .expect("the caller's rows read");
        keys.sort();
        keys
    }

    pub(super) fn rows(key: &'static str, runs: &Arc<AtomicUsize>, fail: bool) -> Rows {
        let runs = Arc::clone(runs);
        Rows::new::<Database>(move |tx| {
            runs.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Sql::new("INSERT INTO caller_rows (k, v) VALUES (")
                    .bind(key)
                    .push(", 'v')")
                    .execute(tx)
                    .await
                    .expect("the caller's table takes the row");
                if fail { Err(()) } else { Ok(()) }
            })
        })
    }
}

/// **Rows** (C68): the caller's rows commit in the plan's own transaction, with its documents.
#[test]
fn a_plans_rows_commit_with_its_documents() {
    local(async {
        let mut world = World::real(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);
        caller::table(&world.db).await;
        let runs = Arc::new(AtomicUsize::new(0));

        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                Some(caller::rows("r", &runs, false)),
            )
            .await;
        outputs(answer);

        assert_eq!(caller::keys(&world.db).await, ["r"]);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(world.commits(0).await.len(), 1);
        assert_eq!(world.commits(1).await.len(), 1);

        drop((zero, one));
        world.finish().await;
    });
}

/// An error from the rows aborts the whole plan: no document changes and no row of the caller's
/// remains (the rows were written after the plan's own, in the same transaction, which rolls
/// back), and the plan answers [`PlanError::Rows`].
#[test]
fn a_plans_rows_that_fail_abort_the_whole_plan() {
    local(async {
        let mut world = World::real(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);
        caller::table(&world.db).await;
        let runs = Arc::new(AtomicUsize::new(0));
        let before = dump(&world.db).await;

        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                Some(caller::rows("r", &runs, true)),
            )
            .await;

        assert_eq!(answer, Err(PlanError::Rows(())));
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "it ran, after the plan's rows"
        );
        assert_eq!(
            dump(&world.db).await,
            before,
            "neither a document nor a row of the caller's changed"
        );
        // the documents were released: the same plan with rows that succeed commits
        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                Some(caller::rows("r", &runs, false)),
            )
            .await;
        outputs(answer);
        assert_eq!(caller::keys(&world.db).await, ["r"]);

        drop((zero, one));
        world.finish().await;
    });
}

/// A plan whose document's key epoch moved before its commit is encrypted again and committed
/// again, so its rows are a closure that may be run again. The commit that finds the epoch moved
/// stops before the rows (they run after the plan's checks), so the closure runs once, in the
/// attempt that commits, and the caller's table holds one row: the stopped attempt wrote none.
#[test]
fn a_plans_rows_run_in_the_attempt_that_commits_after_an_epoch_moved() {
    local(async {
        let mut world = World::new().await;
        let (zero, one) = (world.start(0).await, world.start(1).await);
        caller::table(&world.db).await;
        let runs = Arc::new(AtomicUsize::new(0));

        world.cipher.bump_epoch_after_next_encryption(1);
        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                None,
                Some(caller::rows("r", &runs, false)),
            )
            .await;
        outputs(answer);

        assert_eq!(world.backend.commits.load(Ordering::SeqCst), 2);
        assert_eq!(world.cipher.encryptions_of(1), 2);
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "the attempt that found the epoch moved stopped before the rows"
        );
        assert_eq!(caller::keys(&world.db).await, ["r"]);

        drop((zero, one));
        world.finish().await;
    });
}

#[test]
// Real keyhive, with a hook on the cipher (`Watched::after_encrypting`) because a membership
// change cannot otherwise land between a plan's encryption and its locked run. The hook sits in
// the cipher and not at the facade or in the sim: it is test code over the real keyhive driver,
// so no production code grows a seam, and the coordinator driver is where the race is (the
// facade only wraps it, and the sim has no keyhive to move the epoch of).
fn a_founding_plan_whose_edited_document_changes_epoch_after_its_encryption_founds_once_under_the_new_one()
 {
    use keyhive_core::principal::membered::id::MemberedId;
    use keyline::power::Power;

    use crate::cipher::Foundation;
    use crate::cipher::PlanOp;
    use crate::keyhive_driver::Founding;
    use crate::keyhive_driver::Membership;
    use crate::keyhive_driver::tests::world::introduction;
    use crate::keyhive_driver::tests::world::peer;

    local(async {
        let mut world = World::real_founding(&[0, 1]).await;
        let (zero, one) = (world.start(0).await, world.start(1).await);
        let mine = world.cipher.inner.clone();
        let edited = world
            .keyhive
            .as_ref()
            .expect("a hive on the real keyhive")
            .documents[&1];
        let third = peer().await;
        mine.ingest(7, &introduction(&third).await).await.unwrap();
        let count = async |world: &World<Watched<crate::keyhive_driver::tests::world::Mine>>,
                           table: &str|
               -> i64 {
            Sql::new("SELECT COUNT(*) AS n FROM ")
                .ident(table)
                .query(&world.db)
                .await
                .unwrap()
                .rows[0]
                .get::<i64>("n")
                .unwrap()
        };
        let documents = count(&world, "hive_document").await;

        // document 1 is encrypted under the epoch it is at; before the plan commits, a third
        // member joins it, which is a CGKA operation and moves that epoch
        let moved = {
            let mine = mine.clone();
            async move {
                mine.membership(Membership::Add {
                    who: third.id().into(),
                    resource: MemberedId::DocumentId(edited),
                    can: Power::Read,
                })
                .await
                .expect("the member joins");
            }
        };
        world.cipher.after_encrypting(1, moved);
        let founding = PlanOp::Found(Box::new(Foundation {
            by: mine.us,
            doc: 9,
            reserved: std::sync::Arc::new(crate::cipher::ReservedKey::new(
                ed25519_dalek::SigningKey::from_bytes(&[5; 32]),
            )),
            founding: Founding::default(),
            genesis: None,
        }));
        let answer = world
            .coordinator
            .submit(
                vec![entry(0, put_in("a", "1")), entry(1, put_in("b", "2"))],
                Some(founding),
                None,
            )
            .await;
        outputs(answer);

        // the run found document 1 at a later epoch than its encryption and wrote nothing; the
        // plan encrypted that document again (and only it) and the second run committed
        assert_eq!(world.cipher.encryptions_of(1), 2);
        assert_eq!(world.cipher.encryptions_of(0), 1);
        let settled = world.cipher.settled.lock().unwrap().clone();
        assert_eq!(
            settled.iter().filter(|(_, applied)| !applied).count(),
            1,
            "the stale encryption was settled as not applied"
        );
        assert_eq!(settled.iter().filter(|(_, applied)| *applied).count(), 2);
        // the stale run's founding was undone with it: one document, not two
        assert_eq!(count(&world, "hive_document").await, documents + 1);
        assert_eq!(world.commits(0).await.len(), 1);
        assert_eq!(world.commits(1).await.len(), 1);

        // every handle the test made is dropped before the world is wound down, the keyhive's
        // loop among them
        drop((zero, one, mine));
        world.finish().await;
    });
}
