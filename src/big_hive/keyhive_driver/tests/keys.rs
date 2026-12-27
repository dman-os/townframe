//! Encryption, settlement and decryption through the handle, with the commit executor on the
//! same database standing in for the Document that commits.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::HivePartStore;
use keyhive_codec::traits::Encode;
use keyhive_content::application_secret::ApplicationSecret;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::Database;

use super::locked::epoch;
use super::remote_parents::child_of;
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
use super::world::sync;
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
use crate::keyhive_driver::hive::ops::uncovered_heads;
use crate::sedimentree::SedimentreeStore;
use sedimentree_core::loose_commit::id::CommitId;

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
        HivePartStore::clone(&world.parts),
    )
}

/// An executor for a world of several individuals: each commits under its own store.
pub(super) fn executor_of_all(world: &World<Database>) -> Exec {
    Executor::new(
        SedimentreeStore::new(world.db.clone(), CountLeadingZeroBytes, |_| None),
        SqliteKeyline::new(world.db.clone()),
        {
            let db = world.db.clone();
            Arc::new(move |who| keyhive_sqlite::SqliteKeyhiveStore::new(db.clone(), who, kek()))
        },
        HivePartStore::clone(&world.parts),
    )
}

/// The plan that commits `change` of `doc`, carrying the rows the encryption made.
pub(super) fn plan(
    who: IndividualId,
    doc: DocumentId,
    change: &Prepared,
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
        keyhive: std::collections::BTreeMap::from([(who, change.rows.clone())]),
        content_heads: Vec::new(),
        rows: None,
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

/// The founder writes A and then B on top of it, and grants us. A is sealed again as content
/// whose group-secret header names an epoch the CGKA group has no secret for, under the key B's
/// envelope lists for it: a key that is reachable only through B, as for content written in an
/// update our membership was not part of.
pub(super) async fn concurrent_epoch_pair(
    world: &World<Database>,
) -> (Scene, Plain, Plain, Sealed, Sealed) {
    let scene = world.founded().await;
    let a = Author::new().change("a");
    let (written, a_key) = scene
        .founder
        .try_encrypt_content_keyed(scene.doc, a.head.as_bytes(), &[], &a.bytes)
        .await
        .expect("the founder encrypts");
    let written = written.encrypted_content();
    let doc_id: Identifier = scene.doc.into();
    let (sealed_a_blob, _) = ApplicationSecret::new(
        a_key,
        Digest::from([0xa1; 32]),
        Digest::from([0xa2; 32]),
        *a.head.as_bytes(),
        written.pred_refs,
    )
    .try_encrypt::<Vec<u8>>(doc_id, &[], &a.bytes)
    .expect("A has no predecessors");
    let sealed_a = Sealed {
        kind: Kind::Commit,
        head: a.head,
        parents: a.parents.clone(),
        blob: sealed_a_blob.encode().into_bytes(),
    };
    let b = child_of(&[a.head], 2);
    let sealed_b = Sealed {
        kind: Kind::Commit,
        head: b.head,
        parents: b.parents.clone(),
        blob: scene
            .founder
            .try_encrypt_content(
                scene.doc,
                b.head.as_bytes(),
                &[*a.head.as_bytes()],
                &b.bytes,
            )
            .await
            .expect("the founder encrypts on top of its own content")
            .encrypted_content()
            .encode()
            .into_bytes(),
    };
    let scene = Scene {
        events: world.events_for_us(&scene).await,
        ..scene
    };
    (scene, a, b, sealed_a, sealed_b)
}

/// GAP4 on real keyhive: a head nothing descends from, under an epoch we cannot derive. An editor
/// rotates and writes while the founder grants us, neither having seen the other: the editor's
/// update is concurrent with our add, which wraps only what the founder could derive. We cannot
/// open the head, and the operation graph says a checkpoint is due ([`uncovered_heads`]). The
/// editor, who holds both, writes one: its write rotates under an update after both, which wraps
/// the earlier secret for every member of the tree, us included, and its envelope names the head
/// as a predecessor and carries its key. After it the graph says nothing is due, and the head
/// opens, alone and with the checkpoint.
#[tokio::test]
async fn a_head_under_a_concurrent_epoch_opens_once_an_editor_who_holds_both_writes() {
    let world = World::on(fresh_db().await).await;
    let scene = world.unshared().await;
    let editor = peer().await;
    for event in introduction(&editor).await {
        scene.founder.receive_static_event(event).await.unwrap();
    }
    scene
        .founder
        .add_member(editor.id(), scene.doc, Power::Edit)
        .await
        .expect("the founder adds the editor");
    world.introduce_us_to(&editor).await;
    sync(&scene.founder, &editor).await;
    // concurrent: the grant of us, the editor's rotation and its write under it (a write rotates
    // when its author cannot derive the current root secret; the editor, added with an
    // invitation, can, so the rotation is forced)
    world.grant(&scene, Power::Read).await;
    editor
        .force_pcs_update(scene.doc)
        .await
        .expect("the editor rotates its key");
    let a = Author::new().change("a");
    let (written, _) = editor
        .try_encrypt_content_keyed(scene.doc, a.head.as_bytes(), &[], &a.bytes)
        .await
        .expect("the editor writes");
    let origin: [u8; 32] = *written
        .encrypted_content()
        .group_secret_origin_hash
        .raw
        .as_bytes();
    let sealed_a = Sealed {
        kind: Kind::Commit,
        head: a.head,
        parents: a.parents.clone(),
        blob: written.encrypted_content().encode().into_bytes(),
    };
    sync(&editor, &scene.founder).await;
    sync(&scene.founder, &editor).await;
    let ops = editor
        .cgka_ops_for_doc(&scene.doc)
        .await
        .expect("the editor holds the document's operations");
    assert_eq!(
        uncovered_heads(&ops, &[(a.head, origin)]),
        BTreeSet::from([a.head]),
        "our add is concurrent with the head's update, and no update follows both"
    );
    let scene = Scene {
        events: world.events_for_us(&scene).await,
        ..scene
    };
    let (closed, due) = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let closed = handle.decrypt(DOC, vec![sealed_a.clone()]).await;
        (
            closed,
            handle
                .checkpoint(DOC, vec![(a.head, sealed_a.blob.clone())])
                .await,
        )
    })
    .await
    .0;
    // the cipher answers the same from our own graph: a checkpoint covering the head, a commit
    // whose id says so and whose parent is the head (we are a reader and cannot write it)
    let (_, due) = due.unwrap().expect("a checkpoint is due");
    assert_eq!(due.parents, BTreeSet::from([a.head]));
    assert!(due.head.as_bytes().starts_with(b"ckpt"));
    assert_eq!(due.bytes, crate::cipher::CHECKPOINT);
    assert_eq!(
        closed,
        Ok(vec![Opened::NoKey]),
        "closed: nothing descends from the head, and the group cannot derive its epoch"
    );

    // the editor's checkpoint, under the epoch that follows
    let marker = CommitId::new([0xcc; 32]);
    let sealed_marker = Sealed {
        kind: Kind::Commit,
        head: marker,
        parents: BTreeSet::from([a.head]),
        blob: editor
            .try_encrypt_content(
                scene.doc,
                marker.as_bytes(),
                &[*a.head.as_bytes()],
                b"checkpoint",
            )
            .await
            .expect("the editor holds the head's key and the epoch")
            .encrypted_content()
            .encode()
            .into_bytes(),
    };
    sync(&editor, &scene.founder).await;
    let ops = editor
        .cgka_ops_for_doc(&scene.doc)
        .await
        .expect("the editor holds the document's operations");
    assert_eq!(
        uncovered_heads(&ops, &[(a.head, origin)]),
        BTreeSet::new(),
        "the checkpoint's rotation follows both: nothing is due any more"
    );
    let later = world.events_for_us(&scene).await;
    let (alone, with_marker) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        handle.ingest(SOURCE, &later).await.unwrap();
        assert_eq!(
            handle
                .checkpoint(DOC, vec![(a.head, sealed_a.blob.clone())])
                .await,
            Ok(None),
            "nothing is due once an update follows both"
        );
        let alone = handle.decrypt(DOC, vec![sealed_a.clone()]).await;
        let with_marker = handle
            .decrypt(DOC, vec![sealed_a.clone(), sealed_marker.clone()])
            .await;
        (alone, with_marker)
    })
    .await
    .0;
    assert_eq!(
        alone,
        Ok(vec![Opened::Plain(a.bytes.clone())]),
        "the update the checkpoint wrote wraps the head's secret for us"
    );
    assert_eq!(
        with_marker,
        Ok(vec![
            Opened::Plain(a.bytes.clone()),
            Opened::Plain(b"checkpoint".to_vec())
        ])
    );
}

/// The descendant is opened in a batch of its own, and the ancestor arrives in a later one: the
/// descendant's envelope listed the ancestor's key, which opens it though nothing of the second
/// batch names it. (Old big_repo walked the whole stored ciphertext set, and kept a descendant
/// pending until the ancestor's ciphertext arrived.)
#[tokio::test]
async fn an_ancestor_opens_through_a_descendant_that_arrived_in_an_earlier_batch() {
    let mut world = World::on(fresh_db().await).await;
    let (scene, a, b, sealed_a, sealed_b) = concurrent_epoch_pair(&world).await;
    let (first, second) = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let first = handle.decrypt(DOC, vec![sealed_b.clone()]).await;
        (first, handle.decrypt(DOC, vec![sealed_a.clone()]).await)
    })
    .await
    .0;
    assert_eq!(first, Ok(vec![Opened::Plain(b.bytes.clone())]));
    assert_eq!(second, Ok(vec![Opened::Plain(a.bytes.clone())]));

    // what was opened is kept: after a restart the content opens on its own, and a write on it
    // encrypts
    world.restart().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        assert_eq!(
            handle.decrypt(DOC, vec![sealed_a.clone()]).await,
            Ok(vec![Opened::Plain(a.bytes.clone())]),
            "the key learned through the descendant opens the content alone"
        );
        let prepared = handle
            .prepare_encrypt(DOC, vec![child_of(&[a.head], 3)])
            .await
            .expect("the key learned through the earlier descendant is stored");
        handle.settle(prepared.token, false);
    })
    .await;
}

/// Content written in an epoch we cannot derive from the CGKA group (concurrently with our
/// grant) opens through a later write that names it as a predecessor: that write's envelope
/// carries the key. The decryption has to follow it, whatever the order of the batch, and keep
/// the key it learned (a write of ours on top of the old content names it as a predecessor).
#[tokio::test]
async fn content_from_before_our_grant_opens_through_a_descendants_ancestor_keys() {
    for descendant_first in [true, false] {
        let mut world = World::on(fresh_db().await).await;
        let (scene, a, b, sealed_a, sealed_b) = concurrent_epoch_pair(&world).await;
        let batch = if descendant_first {
            vec![sealed_b.clone(), sealed_a.clone()]
        } else {
            vec![sealed_a.clone(), sealed_b.clone()]
        };
        let expected = if descendant_first {
            vec![
                Opened::Plain(b.bytes.clone()),
                Opened::Plain(a.bytes.clone()),
            ]
        } else {
            vec![
                Opened::Plain(a.bytes.clone()),
                Opened::Plain(b.bytes.clone()),
            ]
        };

        let (opened, alone) = driven(&world, quick(), async |handle, _| {
            joined(&handle, &scene).await;
            // content from before the grant, without its descendant, has no key here
            let alone = handle.decrypt(DOC, vec![sealed_a.clone()]).await;
            (handle.decrypt(DOC, batch.clone()).await, alone)
        })
        .await
        .0;
        assert_eq!(alone, Ok(vec![Opened::NoKey]));
        assert_eq!(opened, Ok(expected), "descendant first: {descendant_first}");

        // the key it learned is durable: a write on the old content encrypts after a restart
        world.restart().await;
        driven(&world, quick(), async |handle, _| {
            handle.name_doc(DOC, scene.doc).await;
            let prepared = handle
                .prepare_encrypt(DOC, vec![child_of(&[a.head], 3)])
                .await
                .expect("the key learned through the descendant is stored");
            handle.settle(prepared.token, false);
        })
        .await;
    }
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

/// A revocation hands keyhive the content heads each document last applied, and a document
/// applied before a restart is not in the new instance's memory until it is hydrated: setting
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
        commit.keyhive_of(handle.us).content_heads = vec![(scene.doc, vec![[1; 32]])];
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

/// Another preparation's apply lands between two items of a batch, as it does when a checkpoint's
/// commit settles while a burst is being prepared. The apply rotates the document's key, so the
/// plans the batch has made so far were made from a CGKA graph that has since grown: keyhive
/// refuses the next item as `StaleWrite`, and the batch is prepared again on the graph that
/// landed instead of being refused (which the author saw as `Denied`).
///
/// The generative test found this as a flake because the apply has to land inside a batch of a
/// few items, a window of a few milliseconds that only a commit settling at that moment hits, and
/// its generator made such a window only once in several hundred cases. The hook makes it every
/// run.
#[tokio::test]
async fn a_batch_prepared_while_another_preparation_applies_is_prepared_again_not_refused() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        let hive = &world.hive;
        // the driver loads a document before it prepares anything on it, and this test calls the
        // hive itself: naming evicted the copy that taking in the events had loaded
        hive.hydrate(world.us, scene.doc)
            .await
            .expect("the document loads");
        let mut author = Author::new();
        // the checkpoint: prepared, not applied yet, and (the first write) it rotates
        let (_, _) = hive
            .encrypt(world.us, 1, scene.doc, &[author.change("checkpoint")])
            .await
            .expect("the checkpoint is prepared");
        let burst: Vec<Plain> = ["a", "b", "c", "d"]
            .iter()
            .map(|key| Author::new().change(key))
            .collect();
        hive.land_during_prepare.lock().unwrap().push(1);
        let (prepared, _) = hive
            .encrypt(world.us, 2, scene.doc, &burst)
            .await
            .expect("the burst is prepared again on the graph the checkpoint left");
        assert_eq!(prepared.ciphertexts.len(), burst.len());
        assert!(
            hive.land_during_prepare.lock().unwrap().is_empty(),
            "the checkpoint landed during the burst"
        );
        // the batch applies: it was prepared on the graph that has the checkpoint's rotation
        hive.apply(2).await.expect("the burst applies");
    })
    .await;
}

/// Old big_repo's checkpoint resolved a conflicted CGKA root by minting an update, and two
/// writers that both saw the conflict minted concurrent updates again, forever (150+ ops on one
/// document), until the lowest issuer alone resolved it (`establish_pcs_root`). big_hive has no
/// such trigger: a checkpoint is due by [`uncovered_heads`], a rule over the operation graph that
/// an update after both an add and a head's epoch satisfies for good, whoever wrote it and
/// however many concurrent updates there are. This runs the worst case on real keyhive: two
/// editors each rotate and write while the founder adds a reader, all three concurrent; they
/// exchange everything, so the heads are due and both editors see a conflicted root; then both
/// write the checkpoint at once, every round, until nothing is due. It must settle after the
/// first round with the same few updates, not grow.
#[tokio::test]
async fn two_editors_writing_checkpoints_at_once_settle_in_one_round() {
    let founder = peer().await;
    let editors = [peer().await, peer().await];
    let reader = peer().await;
    let everyone = [&founder, &editors[0], &editors[1], &reader];
    for from in everyone {
        for to in everyone {
            if from.id() != to.id() {
                for event in introduction(from).await {
                    to.receive_static_event(event).await.unwrap();
                }
            }
        }
    }
    let doc = founder
        .generate_doc(vec![], nonempty::nonempty![[0; 32]])
        .await
        .expect("the founder founds a document");
    for editor in &editors {
        founder
            .add_member(editor.id(), doc, Power::Edit)
            .await
            .expect("the founder adds an editor");
        sync(&founder, editor).await;
    }
    sync(&editors[0], &editors[1]).await;
    sync(&editors[1], &editors[0]).await;
    sync(&editors[0], &founder).await;
    sync(&editors[1], &founder).await;

    // concurrent: the reader's add, and each editor's rotation and write
    founder
        .add_member(reader.id(), doc, Power::Read)
        .await
        .expect("the founder adds the reader");
    let mut heads = Vec::new();
    let mut sealed = Vec::new();
    for (index, editor) in editors.iter().enumerate() {
        editor
            .force_pcs_update(doc)
            .await
            .expect("the editor rotates its key");
        let change = Author::new().change(&format!("w{index}"));
        let (written, _) = editor
            .try_encrypt_content_keyed(doc, change.head.as_bytes(), &[], &change.bytes)
            .await
            .expect("the editor writes");
        let origin: [u8; 32] = *written
            .encrypted_content()
            .group_secret_origin_hash
            .raw
            .as_bytes();
        heads.push((change.head, origin));
        sealed.push(written.encrypted_content().clone());
    }
    let exchange = async || {
        for _ in 0..2 {
            for from in everyone {
                for to in everyone {
                    if from.id() != to.id() {
                        sync(from, to).await;
                    }
                }
            }
        }
    };
    exchange().await;
    // each editor holds the other's head, whose key a checkpoint over it needs
    for (editor, other) in [(&editors[0], 1), (&editors[1], 0)] {
        editor
            .try_decrypt_content(doc, &sealed[other])
            .await
            .expect("an editor opens the other editor's head");
    }
    let updates = async |peer: &super::world::Peer| {
        peer.cgka_ops_for_doc(&doc)
            .await
            .expect("the peer holds the document's operations")
            .len()
    };
    let before = updates(&editors[0]).await;

    let mut written = Vec::new();
    for round in 0.. {
        // every editor decides from the same converged state, then all of them write at once
        let mut due_any = false;
        for editor in &editors {
            let ops = editor
                .cgka_ops_for_doc(&doc)
                .await
                .expect("the editor holds the document's operations");
            let due = uncovered_heads(&ops, &heads);
            if due.is_empty() {
                continue;
            }
            due_any = true;
            let predecessors: BTreeSet<_> = ops
                .iter()
                .flat_map(|op| op.payload().predecessors().iter().copied())
                .collect();
            let epoch: BTreeSet<[u8; 32]> = ops
                .iter()
                .map(|op| op.digest())
                .filter(|digest| !predecessors.contains(digest))
                .map(|digest| *digest.raw.as_bytes())
                .collect();
            let checkpoint = crate::cipher::checkpoint_of(&epoch, due);
            let parents: Vec<Ref> = checkpoint.parents.iter().map(|id| *id.as_bytes()).collect();
            editor
                .try_encrypt_content(doc, checkpoint.head.as_bytes(), &parents, &checkpoint.bytes)
                .await
                .expect("an editor that holds the heads writes the checkpoint");
            written.push((round, checkpoint.head));
        }
        if !due_any {
            break;
        }
        assert!(
            round < 3,
            "checkpoints are still due after {round} rounds of both editors writing: {written:?}"
        );
        exchange().await;
    }
    let after = updates(&editors[0]).await;
    assert_eq!(
        written.iter().map(|(round, _)| *round).collect::<Vec<_>>(),
        vec![0, 0],
        "both editors wrote in the first round and nobody after it"
    );
    assert!(
        after <= before + 2,
        "each editor's checkpoint rotates once and nothing else does: {before} operations became {after}"
    );
}

/// The same change written twice, with a membership change between: keyhive derives a different
/// key for the same content reference under the new epoch, and both writes commit. The tree
/// holds the first ciphertext (a commit it already holds is not stored again), so the content
/// key kept for the reference must be the first one, the key of the ciphertext that is stored;
/// the second ciphertext is never stored, and its key is not the stored content's. A store that
/// kept the latest key would pair the stored ciphertext with a key that does not open it.
#[tokio::test]
async fn a_change_written_again_under_a_later_epoch_keeps_the_key_of_the_ciphertext_the_tree_holds()
{
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let exec = executor(&world);
    let change = Author::new().change("w");
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(SOURCE, &intro).await.unwrap();

        let first = handle
            .prepare_encrypt(DOC, vec![change.clone()])
            .await
            .unwrap();
        let verdict = exec
            .execute(plan(world.us, scene.doc, &first))
            .await
            .unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle(first.token, true);

        // the epoch moves, and the same change is written again under it
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        let second = handle
            .prepare_encrypt(DOC, vec![change.clone()])
            .await
            .unwrap();
        let [(_, first_ref, first_key)] = &first.rows.content_keys[..] else {
            panic!("one content key");
        };
        let [(_, second_ref, second_key)] = &second.rows.content_keys[..] else {
            panic!("one content key");
        };
        assert_eq!(first_ref, second_ref, "the same content reference");
        assert_ne!(
            first_key, second_key,
            "a new epoch derives a new key for it, which is why the store must say which one stands"
        );
        let verdict = exec
            .execute(plan(world.us, scene.doc, &second))
            .await
            .unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle(second.token, true);

        // what the tree holds is the first ciphertext, and the key kept opens it
        let opened = handle
            .decrypt(DOC, vec![sealed(&change, &first)])
            .await
            .unwrap();
        assert_eq!(opened, vec![Opened::Plain(change.bytes.clone())]);
    })
    .await;
}

/// How `third` comes to read the document in [`checkpoint_for_a_reader_admitted_early`].
#[derive(Clone, Copy)]
enum Admitted {
    /// We admit `third` to a group while the document is not ours yet; the group governs the
    /// document once the founder says so. The CGKA add of `third` is issued by nobody.
    BeforeWeHoldTheDocument,
    /// The founder admits `third` to the group, and `third`'s prekeys never reach us.
    UnknownToUs,
}

/// What the checkpoint question (`hive::ops::checkpoint`, through keyhive's `implied_cgka_adds`)
/// answers for a document `third` reads through a group, and whether it still does after the
/// write that carried the checkpoint: `(due, due again)`.
///
/// The gap this pins: no test admitted a reader before the admitter held the document. Keyhive
/// issues the CGKA add of a reader when the certificate is inserted, and only for documents the
/// inserting replica holds, so the founder's later grant of the group over the document leaves
/// `third` in no CGKA group of it.
async fn checkpoint_for_a_reader_admitted_early(how: Admitted) -> (bool, bool) {
    let world = World::on(fresh_db().await).await;
    let founder = peer().await;
    world.introduce_us_to(&founder).await;
    let doc = founder
        .generate_doc(vec![], nonempty::nonempty![[0; 32]])
        .await
        .unwrap();
    let group = founder.generate_group(vec![]).await.unwrap();
    founder
        .add_member(world.identifier(), MemberedId::GroupId(group), Power::Admin)
        .await
        .unwrap();
    let third = peer().await;
    let intro = introduction(&third).await;
    for event in intro.clone() {
        founder.receive_static_event(event).await.unwrap();
    }
    let events_of_us = async || -> Vec<_> {
        founder
            .events_for_agent(world.identifier())
            .await
            .unwrap()
            .into_values()
            .map(keyhive_core::event::static_event::StaticEvent::from)
            .collect()
    };
    // the founder wrote before anyone else was a member
    let change = Author::new().change("a");
    let (written, _) = founder
        .try_encrypt_content_keyed(doc, change.head.as_bytes(), &[], &change.bytes)
        .await
        .expect("the founder writes");
    let heads = vec![(
        change.head,
        written.encrypted_content().encode().into_bytes(),
    )];
    let sealed = Sealed {
        kind: Kind::Commit,
        head: change.head,
        parents: change.parents.clone(),
        blob: heads[0].1.clone(),
    };
    // what reaches us first is the group alone: the document is not ours to see
    let group_only = events_of_us().await;
    if matches!(how, Admitted::UnknownToUs) {
        founder
            .add_member(
                Identifier::from(third.id()),
                MemberedId::GroupId(group),
                Power::Read,
            )
            .await
            .unwrap();
    }
    founder
        .add_member(Identifier::from(group), doc, Power::Admin)
        .await
        .unwrap();
    let with_document = events_of_us().await;
    let exec = executor(&world);
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &group_only).await.unwrap();
        if !matches!(how, Admitted::UnknownToUs) {
            handle.ingest(SOURCE, &intro).await.unwrap();
            handle
                .membership(Membership::Add {
                    who: third.id().into(),
                    resource: MemberedId::GroupId(group),
                    can: Power::Read,
                })
                .await
                .unwrap();
        }
        handle.ingest(SOURCE, &with_document).await.unwrap();
        handle.name_doc(DOC, doc).await;
        // we hold the head's key, as the writer of a checkpoint over it must
        assert_eq!(
            handle.decrypt(DOC, vec![sealed.clone()]).await,
            Ok(vec![Opened::Plain(change.bytes.clone())])
        );
        let due = handle.checkpoint(DOC, heads.clone()).await.unwrap();
        let Some((_, checkpoint)) = due else {
            return (false, false);
        };
        // the write that carries the checkpoint adds the reader first
        let prepared = handle.prepare_encrypt(DOC, vec![checkpoint]).await.unwrap();
        let verdict = exec.execute(plan(world.us, doc, &prepared)).await.unwrap();
        assert!(matches!(verdict, Verdict::Committed(_)));
        handle.settle(prepared.token, true);
        let again = handle.checkpoint(DOC, heads.clone()).await.unwrap();
        (true, again.is_some())
    })
    .await
    .0
}

#[tokio::test]
async fn a_checkpoint_is_due_once_for_a_reader_admitted_before_the_admitter_held_the_document() {
    assert_eq!(
        checkpoint_for_a_reader_admitted_early(Admitted::BeforeWeHoldTheDocument).await,
        (true, false),
        "due, and not again once the write has added the reader"
    );
}

#[tokio::test]
async fn no_checkpoint_is_due_for_a_reader_whose_prekeys_we_do_not_hold() {
    assert_eq!(
        checkpoint_for_a_reader_admitted_early(Admitted::UnknownToUs).await,
        (false, false)
    );
}
