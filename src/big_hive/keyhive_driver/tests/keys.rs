//! Encryption, settlement and decryption through the handle, with the commit executor on the
//! same database standing in for the Document that commits.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata_sqlite::SqlitePartStore;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::Database;

use super::locked::epoch;
use super::world::Author;
use super::world::DOC;
use super::world::Mine;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::kek;
use super::world::peer;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::executor::CommitPlan;
use crate::executor::DocCommit;
use crate::executor::Executor;
use crate::executor::Verdict;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::Ref;
use crate::sedimentree::SedimentreeStore;

const SOURCE: u64 = 7;

pub(super) type Exec = Executor<Database, CountLeadingZeroBytes, Ref, ContentHeads<Ref>>;

pub(super) fn executor(world: &World<Database>) -> Exec {
    Executor::new(
        SedimentreeStore::new(world.db.clone(), CountLeadingZeroBytes, |_| None),
        SqliteKeyline::new(world.db.clone()),
        {
            let (db, us) = (world.db.clone(), world.us);
            Arc::new(move |who| {
                assert_eq!(who, us, "the world has one individual");
                keyhive_sqlite::SqliteKeyhiveStore::new(db.clone(), us, kek())
            })
        },
        SqlitePartStore::clone(&world.parts),
    )
}

/// The plan that commits `change` of `doc`, carrying the rows the encryption made.
pub(super) fn plan(
    who: IndividualId,
    doc: DocumentId,
    change: &Prepared,
) -> CommitPlan<Ref, ContentHeads<Ref>> {
    CommitPlan {
        individual: who,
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
        keyhive: change.rows.clone(),
        parts: Default::default(),
    }
}

/// Ingest what the founder sent and name the document.
pub(crate) async fn joined(handle: &Mine, scene: &Scene) {
    handle.ingest(SOURCE, &scene.events).await.unwrap();
    handle.name_doc(DOC, scene.doc).await;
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
        let first = handle
            .prepare_encrypt(DOC, vec![Author::new().change("a")])
            .await
            .unwrap();
        assert_eq!(first.epoch, epoch(&world, scene.doc).await);
        assert!(first.epoch > 0, "the founder's operations are in the store");
        handle.settle(first.token, false);

        // a membership change moves the epoch, and the next encryption is under the new one
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        let second = handle
            .prepare_encrypt(DOC, vec![Author::new().change("b")])
            .await
            .unwrap();
        assert!(second.epoch > first.epoch);
        assert_eq!(second.epoch, epoch(&world, scene.doc).await);
        handle.settle(second.token, false);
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

        let prepared = handle
            .prepare_encrypt(DOC, vec![author.change("a")])
            .await
            .unwrap();
        handle
            .membership(Membership::Revoke {
                who: third.id().into(),
                resource,
                retain_others: false,
            })
            .await
            .unwrap();
        let verdict = exec
            .execute(plan(world.us, scene.doc, &prepared))
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Stale { doc: DOC });
        handle.settle(prepared.token, false);

        // encrypted again under the epoch it is now, the same plan commits, and then it applies
        let again = handle
            .prepare_encrypt(DOC, vec![author.change("a")])
            .await
            .unwrap();
        assert!(again.epoch > prepared.epoch);
        let verdict = exec
            .execute(plan(world.us, scene.doc, &again))
            .await
            .unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle(again.token, true);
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

fn sealed(plain: &Plain, prepared: &Prepared) -> Sealed {
    Sealed {
        kind: Kind::Commit,
        head: plain.head,
        parents: plain.parents.clone(),
        blob: prepared.ciphertexts[0].clone(),
    }
}

#[tokio::test]
async fn an_encryption_names_the_callers_head_and_carries_its_rows() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let first = Author::new().change("a");
    assert_eq!(first.parents, BTreeSet::new());
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let prepared = handle
            .prepare_encrypt(DOC, vec![first.clone()])
            .await
            .unwrap();
        let [(doc, content_ref, _)] = &prepared.rows.content_keys[..] else {
            panic!("one content key: the content this encryption made");
        };
        assert_eq!(*doc, scene.doc);
        assert_eq!(
            content_ref,
            first.head.as_bytes(),
            "the key is stored under the caller's head"
        );
        assert_ne!(prepared.pcs_update_hashes[0], [0; 32]);
        handle.settle(prepared.token, false);
    })
    .await;
}

#[tokio::test]
async fn a_decryption_after_a_restart_hydrates_the_document_first() {
    let mut world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let exec = executor(&world);
    let mut author = Author::new();
    let (first, second) = (author.change("a"), author.change("b"));
    let (first_sealed, second_sealed) = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let mut stored = Vec::new();
        for plain in [&first, &second] {
            let prepared = handle
                .prepare_encrypt(DOC, vec![plain.clone()])
                .await
                .unwrap();
            let verdict = exec
                .execute(plan(world.us, scene.doc, &prepared))
                .await
                .unwrap();
            assert!(matches!(verdict, Verdict::Committed(_)));
            handle.settle(prepared.token, true);
            stored.push(sealed(plain, &prepared));
        }
        let second = stored.pop().unwrap();
        (stored.pop().unwrap(), second)
    })
    .await
    .0;

    world.restart().await;
    let (opened, garbage, trace) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        // a batch is answered in order
        let opened = handle
            .decrypt(DOC, vec![second_sealed.clone(), first_sealed.clone()])
            .await;
        let garbage = handle
            .decrypt(
                DOC,
                vec![Sealed {
                    blob: vec![1, 2, 3],
                    ..first_sealed.clone()
                }],
            )
            .await;
        (opened, garbage, world.hive.trace.lock().unwrap().clone())
    })
    .await
    .0;
    assert_eq!(
        opened,
        Ok(vec![
            Opened::Plain(second.bytes.clone()),
            Opened::Plain(first.bytes.clone())
        ])
    );
    assert_eq!(
        &trace[..2],
        ["hydrate", "decrypt"],
        "the instance after the restart holds no document, so the machine hydrates first: {trace:?}"
    );
    assert_eq!(
        garbage,
        Err(Refused),
        "ciphertext keyhive cannot open is a refusal, not a trap"
    );
}

/// A revocation hands keyhive the content heads each document last published, and a document
/// published before a restart is not in the new instance's memory until it is hydrated: setting
/// its heads before that has nowhere to put them.
#[tokio::test]
async fn a_revocation_after_a_restart_sets_the_heads_of_a_document_not_yet_hydrated() {
    let mut world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let exec = executor(&world);
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(SOURCE, &intro).await.unwrap();
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        // the Document published a frontier: its heads are stored with it
        let prepared = handle
            .prepare_encrypt(DOC, vec![Author::new().change("a")])
            .await
            .unwrap();
        let mut commit = plan(handle.us, scene.doc, &prepared);
        commit.keyhive.content_heads = vec![(scene.doc, vec![[1; 32]])];
        let verdict = exec.execute(commit).await.unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle(prepared.token, true);
    })
    .await;

    world.restart().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        handle
            .membership(Membership::Revoke {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                retain_others: false,
            })
            .await
            .unwrap();
    })
    .await;
}
