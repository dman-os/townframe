//! A real Document driver on the real keyhive driver's `Handle` as its [`Cipher`], over real
//! SQLite: the fixtures of both ([`crate::tests`]'s hive harness, and this module's founder and
//! peers) on one database. What the Document and keyhive tests each fake of the other is real
//! here: what the Document commits is what keyhive encrypted and stored the keys of, and what it
//! reads is what keyhive opens.

use std::collections::BTreeSet;
use std::sync::Arc;

use automerge::transaction::Transactable;
use big_automata_rpc_core::Rev;
use keyhive_codec::traits::Encode;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;

use super::keys::joined;
use super::world::DOC;
use super::world::Mine;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::found;
use super::world::peer;
use super::world::quick;
use crate::backend::Backend;
use crate::coordinator::DocId;
use crate::document::Edit;
use crate::document::EncryptedBatch;
use crate::document::Origin;
use crate::executor::KeyhiveRows;
use crate::executor::suite::Rig;
use crate::executor::suite::committed;
use crate::executor::suite::fixture_individual;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Membership;
use crate::tests::Faulty;
use crate::tests::Out;
use crate::tests::TestDirectory;
use crate::tests::World as Hive;
use crate::tests::author_chain;
use crate::tests::get;
use crate::tests::local;
use crate::tests::made_change;
use crate::tests::put;
use crate::translate::Extras;
use crate::translate::ItemExtras;
use crate::translate::Write;

const SOURCE: u64 = 7;

/// The Document and coordinator loops over `db`, with `handle` their cipher and `scene`'s
/// document their keyhive document.
pub(super) async fn hive_on(db: &Database, handle: &Mine, khdoc: DocumentId) -> Hive<Mine> {
    Hive::with(
        db.clone(),
        Arc::new(Rig::on_as(db.clone(), handle.us).await),
        Arc::new(handle.clone()),
        TestDirectory::of([(DOC as u8, khdoc)]),
    )
    .await
}

#[test]
fn a_local_write_lands_encrypted_and_reads_back_decrypted_through_keyhive() {
    local(async {
        let world = World::on(fresh_db().await).await;
        let db = world.db.clone();
        let (_, exit) = driven(&world, quick(), async |handle, _| {
            let khdoc = found(&handle).await;
            let mut hive = hive_on(&db, &handle, khdoc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            let written = doc
                .write(open, handle.us, put("k", "v"))
                .await
                .expect("the write commits");
            assert_eq!(written.out.as_deref(), Some("v"));

            // what is stored is keyhive's ciphertext of the change, not the change
            let commits = hive.commits(DOC as u8).await;
            assert_eq!(commits.len(), 1);
            assert!(
                automerge::Change::from_bytes(commits[0].blob().as_slice().to_vec()).is_err(),
                "the blob is not an automerge change"
            );

            // a machine that starts afterwards opens the blob with keyhive
            doc.close(open);
            hive.stop(DOC as u8, doc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            let read = doc
                .read(open, get("k"))
                .await
                .expect("the read is answered");
            assert_eq!(read.as_deref(), Some("v"));

            doc.close(open);
            drop(doc);
            drop(hive.finish_loops().await);
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    });
}

#[test]
fn two_writes_queued_together_each_find_the_previous_ones_key_stored() {
    local(async {
        let world = World::on(fresh_db().await).await;
        let db = world.db.clone();
        let (_, exit) = driven(&world, quick(), async |handle, _| {
            let khdoc = found(&handle).await;
            let mut hive = hive_on(&db, &handle, khdoc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            // Both are queued before the first commits, so the second is made (on the first's
            // change) and encrypted the moment the first's commit settles: its predecessor's key
            // must be stored by then.
            let (first, second, third) = futures::join!(
                doc.write(open, handle.us, put("a", "1")),
                doc.write(open, handle.us, put("b", "2")),
                doc.write(open, handle.us, put("c", "3")),
            );
            first.expect("the first commits");
            second.expect("the second commits");
            third.expect("the third commits");
            assert_eq!(hive.commits(DOC as u8).await.len(), 3);

            doc.close(open);
            hive.stop(DOC as u8, doc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            for (key, val) in [("a", "1"), ("b", "2"), ("c", "3")] {
                let read = doc.read(open, get(key)).await.expect("answered");
                assert_eq!(read.as_deref(), Some(val), "{key}");
            }
            doc.close(open);
            drop(doc);
            drop(hive.finish_loops().await);
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    });
}

#[test]
fn several_changes_ingested_together_are_each_a_commit_and_read_back_on_a_fresh_machine() {
    local(async {
        let world = World::on(fresh_db().await).await;
        let db = world.db.clone();
        let (_, exit) = driven(&world, quick(), async |handle, _| {
            let khdoc = found(&handle).await;
            let mut hive = hive_on(&db, &handle, khdoc).await;
            let doc = hive.start(DOC as u8).await;
            // each change names the one before as a predecessor, so each is encrypted only
            // once the one before is committed and its key applied
            let chain = author_chain(&["a", "b", "c"]);
            doc.ingest(handle.us, chain.clone())
                .await
                .expect("the author's changes commit");
            // the tree is the change DAG, one commit per change named by its hash, less what fragments cover
            hive.assert_tree_is_the_minimized_dag(DOC as u8, &chain)
                .await;
            hive.stop(DOC as u8, doc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            for key in ["a", "b", "c"] {
                let read = doc.read(open, get(key)).await.expect("answered");
                assert_eq!(read.as_deref(), Some("v"), "{key}");
            }
            doc.close(open);
            drop(doc);
            drop(hive.finish_loops().await);
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    });
}

/// A burst of an author's changes next to a membership change, read back on a fresh machine: a
/// change prepared after it is encrypted under the rotated key, and the commits are the change DAG.
async fn burst_beside_a_membership_change(together: bool) {
    let world = World::on(fresh_db().await).await;
    let db = world.db.clone();
    let third = peer().await;
    let (_, exit) = driven(&world, quick(), async |handle, _| {
        let khdoc = found(&handle).await;
        handle
            .receive_contact_card(SOURCE, &third.get_existing_contact_card().await)
            .await
            .unwrap();
        let add = Membership::Add {
            who: third.id().into(),
            resource: MemberedId::DocumentId(khdoc),
            can: Power::Read,
        };
        let mut hive = hive_on(&db, &handle, khdoc).await;
        let doc = hive.start(DOC as u8).await;
        let chain = author_chain(&["a", "b", "c", "d"]);
        if together {
            // the membership change runs between the burst's changes: a change prepared before it
            // goes stale at its commit and is encrypted again under the new epoch, and the ones
            // after it are prepared under it
            let (burst, added) =
                futures::join!(doc.ingest(handle.us, chain.clone()), handle.membership(add));
            burst.expect("the author's changes commit");
            added.expect("the member is added");
        } else {
            // the first encryption after the change is the one that rotates the group key
            handle.membership(add).await.expect("the member is added");
            doc.ingest(handle.us, chain.clone())
                .await
                .expect("the author's changes commit");
        }
        hive.assert_tree_is_the_minimized_dag(DOC as u8, &chain)
            .await;
        hive.stop(DOC as u8, doc).await;
        let doc = hive.start(DOC as u8).await;
        let open = doc.open().await;
        for key in ["a", "b", "c", "d"] {
            let read = doc.read(open, get(key)).await.expect("answered");
            assert_eq!(read.as_deref(), Some("v"), "{key}");
        }
        doc.close(open);
        drop(doc);
        drop(hive.finish_loops().await);
        drop(handle);
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[test]
fn a_burst_prepared_right_after_a_membership_change_is_each_a_commit_and_reads_back() {
    local(burst_beside_a_membership_change(false));
}

#[test]
fn a_burst_with_a_membership_change_landing_among_its_changes_reads_back() {
    local(burst_beside_a_membership_change(true));
}

/// A change a founder made and encrypted on its own keyhive, as the write of document `doc` that
/// commits it to our tree. The encryption is the founder's now: the keyhive events it leaves for
/// us (a rotation, say) exist from here on, whenever the commit lands.
pub(crate) async fn remote_write(doc: DocId, scene: &Scene, change: &automerge::Change) -> Write {
    let encrypted = scene
        .founder
        .try_encrypt_content(scene.doc, &change.hash().0, &[], &change.clone().bytes())
        .await
        .expect("the founder encrypts");
    let content = encrypted.encrypted_content();
    let extras = Extras {
        // a remote change is signed by no individual of ours: the fixture's stands in, and its
        // rows are empty
        by: fixture_individual(),
        items: vec![ItemExtras {
            head: CommitId::new(change.hash().0),
            parents: change
                .deps()
                .iter()
                .map(|dep| CommitId::new(dep.0))
                .collect(),
            pcs_update_hash: *content.group_secret_origin_hash.raw.as_bytes(),
            fragment: None,
        }],
        // the keys of a remote commit are the founder's to give: we have none to store
        rows: KeyhiveRows::default(),
    };
    Write {
        doc,
        changes: Some((
            EncryptedBatch {
                token: 0,
                ciphertexts: vec![content.encode().into_bytes()],
                epoch: 0,
                fragments: vec![None],
            },
            Box::new(extras),
        )),
        frontier: None,
        if_epoch: None,
        // the change is stored on the tree for a document this hive does not apply it to
        applied: None,
    }
}

/// Commit a [`remote_write`] to our tree, the way a remote commit arrives. Answers the tree's
/// revision after it.
pub(crate) async fn commit_remote(backend: &Faulty, write: Write) -> Rev {
    let verdict = backend
        .commit(vec![write], None)
        .await
        .expect("the backend runs it");
    committed(verdict)
        .tree_rev
        .expect("a new commit moved the tree")
}

/// [`remote_write`] and [`commit_remote`] at once.
pub(crate) async fn remote_commit(
    backend: &Faulty,
    doc: DocId,
    scene: &Scene,
    change: &automerge::Change,
) -> Rev {
    commit_remote(backend, remote_write(doc, scene, change).await).await
}

#[test]
fn a_remote_commit_whose_key_has_not_arrived_parks_the_document_until_it_does() {
    local(async {
        let world = World::on(fresh_db().await).await;
        let scene = world.founded().await;
        let db = world.db.clone();
        let us = world.identifier();
        let (_, exit) = driven(&world, quick(), async |handle, _| {
            joined(&handle, &scene).await;
            let known: BTreeSet<_> = scene
                .founder
                .events_for_agent(us)
                .await
                .unwrap()
                .into_keys()
                .collect();
            let mut hive = hive_on(&db, &handle, scene.doc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            let mut heard = doc.subscribe();
            // `open` does not wait for the hydration it starts, so the commit below may reach the
            // document before, during or after it: a hydration that reads it parks the document
            // from `Cold` and, once woken, hydrates without a live document ever having
            // announced the content; a live document hears of it by a decryption. The subscriber
            // must hear of it whichever it is.

            // the founder writes, which leaves keyhive events we have not been sent
            let rev = remote_commit(&hive.backend, DOC, &scene, &made_change("remote", "1")).await;
            doc.send(crate::document::driver::Input::Notice(crate::hub::Notice {
                tree: Some(rev),
                ..Default::default()
            }));
            // the events arrive, and the hub tells the document it may read now
            let fresh: Vec<_> = scene
                .founder
                .events_for_agent(us)
                .await
                .unwrap()
                .into_iter()
                .filter(|(digest, _)| !known.contains(digest))
                .map(|(_, event)| keyhive_core::event::static_event::StaticEvent::from(event))
                .collect();
            assert!(!fresh.is_empty(), "the founder's write made events for us");
            handle.ingest(SOURCE, &fresh).await.unwrap();
            doc.send(crate::document::driver::Input::Notice(crate::hub::Notice {
                readable: Some(true),
                epoch: Some(0),
                ..Default::default()
            }));
            assert_eq!(heard.recv().await.unwrap().origin, Origin::Remote);
            let read: Out = doc.read(open, get("remote")).await.unwrap();
            assert_eq!(read.as_deref(), Some("1"));

            doc.close(open);
            drop(doc);
            drop(hive.finish_loops().await);
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    });
}

#[test]
fn a_compressible_change_is_stored_compressed_and_reads_back_on_a_fresh_machine() {
    const KEY: &str = "text";
    let text = "the quick brown fox jumps over the lazy dog. ".repeat(60);
    // the change as automerge's uncompressed form, for the size to beat
    let raw = {
        let mut other = automerge::Automerge::new();
        other
            .transact::<_, _, automerge::AutomergeError>(|tx| {
                tx.put(automerge::ROOT, KEY, text.as_str())?;
                Ok(())
            })
            .expect("an author writes");
        other
            .get_last_local_change()
            .expect("it wrote")
            .raw_bytes()
            .len()
    };
    assert!(
        raw > 2000,
        "the change is well over the compression threshold"
    );
    local(async {
        let world = World::on(fresh_db().await).await;
        let db = world.db.clone();
        let (_, exit) = driven(&world, quick(), async |handle, _| {
            let khdoc = found(&handle).await;
            let mut hive = hive_on(&db, &handle, khdoc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            let value = text.clone();
            doc.write(
                open,
                handle.us,
                Edit::new(move |tx| {
                    tx.put(automerge::ROOT, KEY, value.as_str())?;
                    Ok(None)
                }),
            )
            .await
            .expect("the write commits");

            // ciphertext cannot be compressed, so the blob is smaller than the raw change only
            // if the change was compressed before it was encrypted
            let commits = hive.commits(DOC as u8).await;
            assert_eq!(commits.len(), 1);
            let stored = commits[0].blob().as_slice().len();
            assert!(
                stored < raw / 2,
                "stored {stored} bytes for a {raw}-byte change"
            );

            doc.close(open);
            hive.stop(DOC as u8, doc).await;
            let doc = hive.start(DOC as u8).await;
            let open = doc.open().await;
            let read = doc.read(open, get(KEY)).await.expect("answered");
            assert_eq!(read.as_deref(), Some(text.as_str()));
            doc.close(open);
            drop(doc);
            drop(hive.finish_loops().await);
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    });
}
