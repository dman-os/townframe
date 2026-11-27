//! Encryption, settlement and decryption through the handle, with the commit executor on the
//! same database standing in for the Document that commits.

use big_automata_sqlite::SqlitePartStore;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::Database;

use super::locked::epoch;
use super::world::Author;
use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::kek;
use super::world::peer;
use super::world::quick;
use crate::document::EncryptedChange;
use crate::document::Outcome;
use crate::executor::CommitPlan;
use crate::executor::DocCommit;
use crate::executor::Executor;
use crate::executor::Verdict;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::Asker;
use crate::keyhive_driver::DocumentKeys;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::Ref;
use crate::sedimentree::SedimentreeStore;

const SOURCE: u64 = 7;

type Exec = Executor<Database, CountLeadingZeroBytes, Ref, ContentHeads<Ref>>;

fn executor(world: &World<Database>) -> Exec {
    Executor::new(
        SedimentreeStore::new(world.db.clone(), CountLeadingZeroBytes),
        SqliteKeyline::new(world.db.clone()),
        keyhive_sqlite::SqliteKeyhiveStore::new(world.db.clone(), kek()),
        SqlitePartStore::clone(&world.parts),
    )
}

/// The plan that commits `change` of `doc`, carrying the rows the encryption made.
async fn plan(
    handle: &Handle,
    doc: DocumentId,
    change: &EncryptedChange,
) -> CommitPlan<Ref, ContentHeads<Ref>> {
    CommitPlan {
        docs: vec![DocCommit {
            doc: DOC,
            tree: SedimentreeId::new([9; 32]),
            commits: vec![],
            fragments: vec![],
            frontier: None,
            keyhive_doc: doc,
            if_epoch: Some(change.epoch),
        }],
        certificates: vec![],
        keyhive: handle.rows(change.token).await,
        parts: Default::default(),
    }
}

fn done<T: std::fmt::Debug>(outcome: Outcome<T>) -> T {
    match outcome {
        Outcome::Done(value) => value,
        other => panic!("expected the call to be done: {other:?}"),
    }
}

/// Ingest what the founder sent and name the document.
async fn joined(handle: &Handle, scene: &Scene) {
    handle.ingest(SOURCE, &scene.events).await.unwrap();
    handle.name_doc(DOC, scene.doc);
}

#[tokio::test]
async fn an_encryption_carries_the_epoch_the_store_holds() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(SOURCE, &intro).await.unwrap();
        let first = done(
            handle
                .prepare_encrypt(Asker::Document(DOC), DOC, Author::new().change("a"))
                .await,
        );
        assert_eq!(first.epoch, epoch(&world, scene.doc).await);
        assert!(first.epoch > 0, "the founder's operations are in the store");
        handle.settle_encrypt(first.token, false);

        // a membership change moves the epoch, and the next encryption is under the new one
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        let second = done(
            handle
                .prepare_encrypt(Asker::Document(DOC), DOC, Author::new().change("b"))
                .await,
        );
        assert!(second.epoch > first.epoch);
        assert_eq!(second.epoch, epoch(&world, scene.doc).await);
        handle.settle_encrypt(second.token, false);
    })
    .await;
}

#[tokio::test]
async fn a_removal_between_encrypt_and_commit_makes_the_executor_answer_stale() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let exec = executor(&world);
    let mut author = Author::new();
    let trace = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(SOURCE, &intro).await.unwrap();
        let resource = MemberedId::DocumentId(scene.doc);
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource,
                can: Power::Read,
            })
            .await
            .unwrap();

        let prepared = done(
            handle
                .prepare_encrypt(Asker::Document(DOC), DOC, author.change("a"))
                .await,
        );
        handle
            .membership(Membership::Revoke {
                who: third.id().into(),
                resource,
                retain_others: false,
            })
            .await
            .unwrap();
        let verdict = exec
            .execute(plan(&handle, scene.doc, &prepared).await)
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Stale { doc: DOC });
        handle.settle_encrypt(prepared.token, false);

        // encrypted again under the epoch it is now, the same plan commits, and then it applies
        let again = done(
            handle
                .prepare_encrypt(Asker::Document(DOC), DOC, author.change("a"))
                .await,
        );
        assert!(again.epoch > prepared.epoch);
        let verdict = exec
            .execute(plan(&handle, scene.doc, &again).await)
            .await
            .unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle_encrypt(again.token, true);
        // a locked operation starts only once every keyhive call has finished, so when it is
        // answered the apply has run
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource,
                can: Power::Read,
            })
            .await
            .unwrap();
        world.hive.trace.lock().unwrap().clone()
    })
    .await
    .0;
    assert_eq!(
        trace.iter().filter(|step| **step == "apply").count(),
        1,
        "only the preparation whose commit landed is applied: {trace:?}"
    );
}

#[tokio::test]
async fn a_decryption_after_a_restart_hydrates_the_document_first() {
    let mut world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let exec = executor(&world);
    let plaintext = Author::new().change("a");
    let ciphertext = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let prepared = done(
            handle
                .prepare_encrypt(Asker::Document(DOC), DOC, plaintext.clone())
                .await,
        );
        let verdict = exec
            .execute(plan(&handle, scene.doc, &prepared).await)
            .await
            .unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle_encrypt(prepared.token, true);
        prepared.ciphertext
    })
    .await
    .0;

    world.restart().await;
    let (garbage, trace) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc);
        let opened = done(
            handle
                .decrypt(Asker::Document(DOC), DOC, ciphertext.clone())
                .await,
        );
        assert_eq!(opened, plaintext);
        let garbage = handle
            .decrypt(Asker::Document(DOC), DOC, vec![1, 2, 3])
            .await;
        (garbage, world.hive.trace.lock().unwrap().clone())
    })
    .await
    .0;
    assert_eq!(
        &trace[..2],
        ["hydrate", "decrypt"],
        "the instance after the restart holds no document, so the machine hydrates first: {trace:?}"
    );
    assert_eq!(
        garbage,
        Outcome::Failed,
        "ciphertext keyhive cannot open is a failure, not a trap"
    );
}
