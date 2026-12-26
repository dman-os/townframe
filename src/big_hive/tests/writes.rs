//! A document's own writes through its driver: the commit, the frontier, a reader, and what a
//! failed or stale commit leaves behind.

use automerge::Change;

use super::*;
use crate::document::Draft;
use crate::document::Origin;
use crate::document::Outcome;
use crate::document::Rejected;
use crate::executor::frontier_part;
use crate::hub::Notice;
use crate::tests::author_chain;
use crate::translate;
use crate::translate::Planned;

fn value(out: Result<Out, Rejected<Out>>) -> Option<String> {
    out.expect("the read is answered")
}

/// A change another node made on a document of its own, encrypted and committed to this hive's
/// tree for `doc` the way a remote commit arrives. Answers the tree's revision after it.
async fn remote_commit<C: Cipher + 'static>(world: &World<C>, doc: u8, change: &Change) -> Rev {
    commit_remote(&world.backend, &*world.cipher, DocId::from(doc), change).await
}

#[test]
fn a_write_lands_as_a_signed_commit_with_its_frontier_and_a_reader_sees_it() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        let out = doc
            .write(handle, fixture_individual(), put("k", "v"))
            .await
            .expect("the write commits");
        assert_eq!(out.out.as_deref(), Some("v"));

        // one commit, signed by the node, whose id is the change's hash (which its frontier
        // names)
        let commits = world.commits(0).await;
        assert_eq!(commits.len(), 1);
        let commit = &commits[0];
        commit
            .signed()
            .try_verify()
            .expect("the signature verifies");
        assert_eq!(commit.issuer(), World::signer_key());
        assert!(
            commit.payload().parents().is_empty(),
            "the first commit has no parents"
        );

        // its frontier is published at the tree's revision, in the frontier scope of the group
        let (heads, rev, parts) = world.frontier(0).await.expect("the frontier is published");
        assert_eq!(
            heads,
            vec![automerge::ChangeHash(*commit.payload().head().as_bytes())]
        );
        assert_eq!(rev, world.tree_rev(0).await);
        assert_eq!(
            parts,
            BTreeSet::from([
                frontier_part(&group()),
                crate::executor::frontier_all_part()
            ])
        );

        // the encryption was settled as applied, and the writer reads its own write
        let settled: Vec<_> = world
            .cipher
            .settled
            .lock()
            .unwrap()
            .iter()
            .map(|(_, applied)| *applied)
            .collect();
        assert_eq!(settled, [true]);
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );

        // a machine that starts afterwards hydrates the write from storage
        doc.close(handle);
        world.stop(0, doc).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );
        assert_eq!(
            world.backend.reads.load(Ordering::SeqCst),
            2,
            "one hydration per machine"
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A document out of the heads scope applies a write and publishes no frontier. The heads it
/// applied are still recorded, because keyhive's revocation watermark is "the heads it has
/// seen", not "the heads it has published": a revocation signed after this write must retain it.
/// Before the watermark was decoupled from publication, such a write left no heads row at all,
/// and a later downgrade of its author withheld the write from every replica, its own included.
#[test]
fn a_write_out_of_the_heads_scope_records_the_heads_it_applied() {
    local(async {
        let mut world = World::real(&[0]).await;
        // the document is out of the heads scope: it serves callers and publishes nothing
        let doc = world.start_with(0, false).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("k", "v"))
            .await
            .expect("the write commits");

        assert!(
            world.frontier(0).await.is_none(),
            "a document out of the heads scope publishes no frontier"
        );

        let commits = world.commits(0).await;
        let applied: Vec<crate::keyhive_driver::Ref> = commits
            .iter()
            .map(|commit| *commit.payload().head().as_bytes())
            .collect();
        assert_eq!(
            world.rig.content_heads(world.keyhive_doc(0)).await,
            Some(applied),
            "the write records the heads it applied, not the frontier it did not publish"
        );
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v"),
            "the caller is still served"
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A local commit records the heads at drafting time. A decryption that finishes after
/// drafting has to wait for the commit, then record both branches before the caller hears.
#[test]
fn a_revocation_watermark_includes_remote_content_applied_during_a_write() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start_with(0, false).await;
        let handle = doc.open().await;
        let base = doc
            .write(handle, fixture_individual(), put("base", "1"))
            .await
            .unwrap();
        let remote = made_change("remote", "2");
        let rev = remote_commit(&world, 0, &remote).await;
        let (held, ready) = futures::channel::oneshot::channel();
        let (release, gate) = futures::channel::oneshot::channel();
        world.cipher.after_encrypting(0, async move {
            held.send(()).unwrap();
            gate.await.unwrap();
        });
        let mut heard = doc.subscribe();
        let write = doc.write(handle, fixture_individual(), put("local", "3"));
        let apply = async {
            ready.await.unwrap();
            doc.send(Input::Notice(Notice {
                tree: Some(rev),
                ..Notice::default()
            }));
            world.caught_up(0, 1).await;
            assert_eq!(
                world.rig.content_heads(world.keyhive_doc(0)).await,
                Some(vec![base.heads[0].0]),
                "the live document still contains an uncommitted change"
            );
            release.send(()).unwrap();
        };
        let (written, ()) = tokio::join!(write, apply);
        let mut expected = vec![written.unwrap().heads[0].0, remote.hash().0];
        expected.sort();
        assert_eq!(
            world.rig.content_heads(world.keyhive_doc(0)).await,
            Some(expected)
        );
        assert_eq!(heard.recv().await.unwrap().heads.len(), 2);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_second_write_names_the_first_as_its_parent() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        doc.write(handle, fixture_individual(), put("b", "2"))
            .await
            .unwrap();

        let commits = world.commits(0).await;
        assert_eq!(commits.len(), 2);
        let heads: BTreeSet<_> = commits
            .iter()
            .map(|commit| commit.payload().head())
            .collect();
        let child = commits
            .iter()
            .find(|commit| !commit.payload().parents().is_empty())
            .expect("one commit has a parent");
        let parent = commits
            .iter()
            .find(|commit| commit.payload().parents().is_empty())
            .expect("one commit has none");
        assert_eq!(
            child.payload().parents(),
            &BTreeSet::from([parent.payload().head()])
        );
        assert_eq!(heads.len(), 2);
        assert_eq!(
            world.backend.reads.load(Ordering::SeqCst),
            1,
            "writes do not re-read the tree"
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn remote_content_is_applied_and_published_and_only_its_commits_are_opened() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("local", "1"))
            .await
            .unwrap();
        let mut heard = doc.subscribe();

        let rev = remote_commit(&world, 0, &made_change("remote", "2")).await;
        doc.send(Input::Notice(Notice {
            tree: Some(rev),
            ..Notice::default()
        }));
        assert_eq!(heard.recv().await.unwrap().origin, Origin::Remote);
        world.caught_up(0, 1).await;

        assert_eq!(
            value(doc.read(handle, get("local")).await).as_deref(),
            Some("1")
        );
        assert_eq!(
            value(doc.read(handle, get("remote")).await).as_deref(),
            Some("2")
        );
        // the machine already held its own write: the decryption opened the one new commit
        assert_eq!(*world.cipher.opened.lock().unwrap(), [(0, 1)]);
        // and the frontier was published at the tree's revision, with both concurrent heads
        let (heads, frontier_rev, _) = world.frontier(0).await.unwrap();
        assert_eq!(frontier_rev, rev);
        assert_eq!(heads.len(), 2);

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs a remote commit whose key has not arrived (`withheld_commits`), which real
// keyhive cannot hold back on demand.
fn a_commit_names_its_changes_deps_as_parents_not_the_trees_heads() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("local", "1"))
            .await
            .unwrap();
        let first = world.commits(0).await[0].payload().head();
        let mut heard = doc.subscribe();

        // a remote commit lands in the tree, but its key has not arrived: the document holds it
        // unapplied, so the tree has a head the document does not
        let remote_change = made_change("remote", "2");
        let remote = CommitId::new(remote_change.hash().0);
        world.cipher.withheld_commits.lock().unwrap().insert(remote);
        let rev = remote_commit(&world, 0, &remote_change).await;
        doc.send(Input::Notice(Notice {
            tree: Some(rev),
            ..Notice::default()
        }));
        world.caught_up(0, 1).await;
        assert_eq!(value(doc.read(handle, get("remote")).await), None);

        // a local write depends on the first change only
        doc.write(handle, fixture_individual(), put("local2", "3"))
            .await
            .unwrap();
        let commits = world.commits(0).await;
        let second = commits
            .iter()
            .map(|commit| commit.payload())
            .find(|payload| payload.head() != first && payload.head() != remote)
            .expect("the second local commit");
        assert_eq!(
            second.parents(),
            &BTreeSet::from([first]),
            "parents are the change's deps; the pending head is not among them"
        );
        let (_, plain) = world
            .cipher
            .plains
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("the cipher was asked to encrypt");
        assert_eq!(plain.head, second.head());
        assert_eq!(
            plain.parents,
            BTreeSet::from([first]),
            "the cipher names the same predecessors"
        );
        // the tree now has both heads
        let all = world.commits(0).await;
        let named: BTreeSet<_> = all
            .iter()
            .flat_map(|commit| commit.payload().parents().iter().copied())
            .collect();
        let tips: BTreeSet<_> = all
            .iter()
            .map(|commit| commit.payload().head())
            .filter(|head| !named.contains(head))
            .collect();
        assert_eq!(tips, BTreeSet::from([second.head(), remote]));

        // the key arrives: the document converges, and the next write depends on both heads
        world.cipher.withheld_commits.lock().unwrap().clear();
        doc.send(Input::Notice(Notice {
            readable: Some(true),
            epoch: Some(0),
            ..Notice::default()
        }));
        while value(doc.read(handle, get("remote")).await).as_deref() != Some("2") {
            heard.recv().await.unwrap();
        }
        assert_eq!(
            value(doc.read(handle, get("local2")).await).as_deref(),
            Some("3")
        );
        doc.write(handle, fixture_individual(), put("local3", "4"))
            .await
            .unwrap();
        let (_, plain) = world.cipher.plains.lock().unwrap().last().cloned().unwrap();
        assert_eq!(plain.parents, BTreeSet::from([second.head(), remote]));

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A checkpoint the cipher says is due is a commit of its own, written by the document's driver
/// after a write: its parent is the head it covers, its id says it is a checkpoint, the document
/// does not see it (no change, no new heads), and it is not written again for the same heads.
#[test]
fn a_checkpoint_that_is_due_is_committed_beside_the_document_and_only_once_per_heads() {
    local(async {
        let mut world = World::new().await;
        world.cipher.due.lock().unwrap().insert(0);
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("k", "1"))
            .await
            .unwrap();
        // the driver checks after the commit, in a call of its own
        let commits = loop {
            let commits = world.commits(0).await;
            if commits.len() == 2 {
                break commits;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        };
        // the commits come back in no promised order, which the checkpoint may precede under load:
        // the document's own commit is the one with no parent, the checkpoint the one covering it
        let first = commits
            .iter()
            .map(|commit| commit.payload())
            .find(|payload| payload.parents().is_empty())
            .expect("the document's commit has no parent")
            .head();
        let checkpoint = commits
            .iter()
            .map(|commit| commit.payload())
            .find(|payload| payload.head() != first)
            .expect("the checkpoint");
        assert!(
            checkpoint.head().as_bytes().starts_with(b"ckpt"),
            "a checkpoint's id says so"
        );
        assert_eq!(
            checkpoint.parents(),
            &BTreeSet::from([first]),
            "it covers the head"
        );
        // the document is as it was: the checkpoint is delivered, never given to Automerge
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("1")
        );
        // a second write moves the heads, which is a new question: it is covered again, and no more
        doc.write(handle, fixture_individual(), put("k", "2"))
            .await
            .unwrap();
        loop {
            if world.commits(0).await.len() == 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(world.commits(0).await.len(), 4, "once per heads");

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_failed_commit_answers_failed_leaves_nothing_and_rehydrates() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(value(doc.read(handle, get("k")).await), None);
        assert_eq!(
            world.backend.reads.load(Ordering::SeqCst),
            1,
            "hydrated once, empty"
        );

        world.backend.fail_next(Fail::Before);
        let refused = doc.write(handle, fixture_individual(), put("k", "v")).await;
        assert_eq!(refused, Err(Rejected::Failed));
        assert!(world.commits(0).await.is_empty());
        assert!(world.frontier(0).await.is_none());

        // the live document held the change; it was thrown away and read again from storage
        assert_eq!(value(doc.read(handle, get("k")).await), None);
        assert_eq!(world.backend.reads.load(Ordering::SeqCst), 2);
        assert_eq!(
            world
                .cipher
                .settled
                .lock()
                .unwrap()
                .iter()
                .map(|(_, applied)| *applied)
                .collect::<Vec<_>>(),
            [false]
        );

        // and the document works afterwards
        doc.write(handle, fixture_individual(), put("k", "v2"))
            .await
            .unwrap();
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v2")
        );
        assert_eq!(world.commits(0).await.len(), 1);

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_commit_that_landed_but_was_reported_failed_is_found_by_the_rehydration() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        // This is the document's first write, so it rotates the member's leaf: a CGKA operation keyhive
        // holds in memory only once the preparation is applied. A commit that landed but was
        // reported failed is dropped unapplied, and what opens it is the rows it landed with (the
        // rotation, its leaf secret, its content key): the dropped preparation has the document read
        // again from them (cipher contract 7, 9a).
        world.backend.fail_next(Fail::After);
        assert_eq!(
            doc.write(handle, fixture_individual(), put("k", "v")).await,
            Err(Rejected::Failed)
        );
        assert_eq!(world.commits(0).await.len(), 1, "it landed all the same");

        // the machine learns what landed by reading the tree again
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );
        // under a fresh actor, so the next change cannot collide with the undecided one
        doc.write(handle, fixture_individual(), put("k2", "w"))
            .await
            .unwrap();
        assert_eq!(world.commits(0).await.len(), 2);
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );
        assert_eq!(
            value(doc.read(handle, get("k2")).await).as_deref(),
            Some("w")
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs a membership change that lands between an encryption and its commit, at a
// chosen moment (`bump_epoch_after_next_encryption`).
fn a_stale_epoch_encrypts_again_and_commits_once() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        // a membership change lands between the encryption and its commit
        world.cipher.bump_epoch_after_next_encryption(0);
        doc.write(handle, fixture_individual(), put("k", "v"))
            .await
            .expect("the retry commits");

        assert_eq!(
            world.cipher.encryptions_of(0),
            2,
            "re-encrypted under the new epoch"
        );
        assert_eq!(
            world.cipher.settled.lock().unwrap().clone(),
            [(1, false), (2, true)]
        );
        assert_eq!(
            world.backend.commits.load(Ordering::SeqCst),
            2,
            "the first wrote nothing"
        );
        assert_eq!(world.commits(0).await.len(), 1);
        // the membership change, and the rotation the write after it makes (keyhive rotates the
        // writer's leaf when a membership change left no root secret to derive)
        assert_eq!(world.rig.epoch(0).await, 2);
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_frontier_joins_the_parts_its_document_is_in_when_the_commit_runs() {
    use crate::document::FrontierRow;
    use crate::executor::CommitPlan;
    use crate::executor::PartRows;
    use crate::executor::suite::doc_obj;
    use crate::executor::suite::extra_part;

    local(async {
        let mut world = World::real(&[0]).await;
        // starting the document puts its object in the group
        let doc = world.start(0).await;
        drop(doc);

        // a plan is translated while the document is in the group...
        let change = made_change("k", "v");
        let did = DocId::from(0_u8);
        let Outcome::Done((encrypted, extras)) = translate::encrypt(
            &*world.cipher,
            did,
            fixture_individual(),
            vec![Draft {
                bytes: change.raw_bytes().to_vec(),
                fragment: None,
            }],
        )
        .await
        else {
            panic!("the cipher encrypts");
        };
        let translator = Translator::new(
            std::sync::Arc::new(|_| MemorySigner::from_bytes(&SIGNER_SEED)),
            world.directory(),
        );
        let Planned {
            docs,
            keyhive,
            content_heads,
        } = translator
            .plan(vec![Write {
                doc: did,
                changes: Some((encrypted.clone(), extras)),
                frontier: Some(FrontierRow {
                    heads: vec![change.hash()],
                    if_prior_rev: 0,
                    epoch: encrypted.epoch,
                }),
                if_epoch: Some(encrypted.epoch),
                applied: Some(vec![change.hash()]),
            }])
            .await;

        // ...and the document moves to another part before the plan runs
        let mut moved = world.rig.plan(vec![]).await;
        moved.parts.add = vec![(doc_obj(0), extra_part())];
        moved.parts.remove = vec![(doc_obj(0), group())];
        committed(world.rig.exec.execute(moved).await.unwrap());

        committed(
            world
                .rig
                .exec
                .execute(CommitPlan {
                    docs,
                    certificates: Vec::new(),
                    keyhive,
                    content_heads,
                    parts: PartRows::default(),
                    rows: None,
                })
                .await
                .unwrap(),
        );
        world.cipher.settle(encrypted.token, true);

        let (_, _, parts) = world.frontier(0).await.expect("the frontier is published");
        assert_eq!(
            parts,
            BTreeSet::from([
                frontier_part(&extra_part()),
                crate::executor::frontier_all_part()
            ]),
            "the frontier follows the document's parts as of its own transaction, in the frontier scope"
        );
        world.finish().await;
    });
}

#[test]
fn several_changes_ingested_together_land_in_one_transaction_a_commit_each() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let chain = author_chain(&["a", "b", "c"]);
        let ingested = doc
            .ingest(fixture_individual(), chain.clone())
            .await
            .expect("the author's changes commit");
        // the document machine answers the heads the burst left, with the commit (what the
        // facade's receipt carries: `hub_keyhive` pins that end)
        assert_eq!(
            ingested,
            vec![chain.last().expect("a chain of three").hash()],
            "ingest answers the heads the burst left"
        );

        // the tree is the change DAG, less what a fragment of a boundary change covers
        world.assert_tree_is_the_minimized_dag(0, &chain).await;
        // the burst is one transaction: it took one revision of the tree
        assert_eq!(world.tree_rev(0).await, 1);
        // and one preparation of the whole batch, settled once as applied
        assert_eq!(world.cipher.encryptions_of(0), 1);
        let settled: Vec<_> = world
            .cipher
            .settled
            .lock()
            .unwrap()
            .iter()
            .map(|(_, applied)| *applied)
            .collect();
        assert_eq!(settled, [true]);

        // a machine that starts afterwards hydrates all of it
        world.stop(0, doc).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        for key in ["a", "b", "c"] {
            assert_eq!(
                value(doc.read(handle, get(key)).await).as_deref(),
                Some("v"),
                "{key}"
            );
        }
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}
