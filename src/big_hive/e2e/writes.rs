//! A document's own writes through its driver: the commit, the frontier, a reader, and what a
//! failed or stale commit leaves behind.

use automerge::Change;
use automerge::transaction::CommitOptions;

use super::*;
use crate::document::Origin;
use crate::document::Outcome;
use crate::document::Rejected;
use crate::e2e::author_chain;
use crate::hub::Notice;
use crate::translate;

fn value(out: Result<Out, Rejected<Out>>) -> Option<String> {
    out.expect("the read is answered")
}

/// A change another node made on a document of its own, encrypted and committed to this hive's
/// tree for `doc` the way a remote commit arrives. Answers the tree's revision after it.
async fn remote_commit(world: &World, doc: u8, change: &Change) -> Rev {
    let doc = DocId::from(doc);
    let Outcome::Done((encrypted, extras)) =
        translate::encrypt(&*world.cipher, doc, change.raw_bytes().to_vec()).await
    else {
        panic!("the fake cipher encrypts");
    };
    let verdict = world
        .backend
        .commit(vec![Write {
            doc,
            change: Some((encrypted.ciphertext, extras)),
            frontier: None,
            if_epoch: Some(encrypted.epoch),
        }])
        .await
        .expect("the backend runs it");
    world.cipher.settle(encrypted.token, true);
    committed(verdict)
        .tree_rev
        .expect("a new commit moved the tree")
}

#[test]
fn a_write_lands_as_a_signed_commit_with_its_frontier_and_a_reader_sees_it() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        let out = doc
            .write(handle, put("k", "v"))
            .await
            .expect("the write commits");
        assert_eq!(out.as_deref(), Some("v"));

        // one commit, signed by the node, whose blob is the encryption of the change and whose id
        // is the change's hash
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
        let change = Change::from_bytes(FakeCipher::unmask(commit.blob().as_slice()))
            .expect("the blob holds a change");
        assert_eq!(commit.payload().head(), CommitId::new(change.hash().0));

        // its frontier is published in the part scope, at the tree's revision, in the group
        let (heads, rev, parts) = world.frontier(0).await.expect("the frontier is published");
        assert_eq!(heads, vec![change.hash()]);
        assert_eq!(rev, world.tree_rev(0).await);
        assert_eq!(parts, BTreeSet::from([group()]));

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

#[test]
fn a_second_write_names_the_first_as_its_parent() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, put("a", "1")).await.unwrap();
        doc.write(handle, put("b", "2")).await.unwrap();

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
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, put("local", "1")).await.unwrap();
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
fn a_commit_names_its_changes_deps_as_parents_not_the_trees_heads() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, put("local", "1")).await.unwrap();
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
        doc.write(handle, put("local2", "3")).await.unwrap();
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
            ..Notice::default()
        }));
        while value(doc.read(handle, get("remote")).await).as_deref() != Some("2") {
            heard.recv().await.unwrap();
        }
        assert_eq!(
            value(doc.read(handle, get("local2")).await).as_deref(),
            Some("3")
        );
        doc.write(handle, put("local3", "4")).await.unwrap();
        let (_, plain) = world.cipher.plains.lock().unwrap().last().cloned().unwrap();
        assert_eq!(plain.parents, BTreeSet::from([second.head(), remote]));

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_failed_commit_answers_failed_leaves_nothing_and_rehydrates() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(value(doc.read(handle, get("k")).await), None);
        assert_eq!(
            world.backend.reads.load(Ordering::SeqCst),
            1,
            "hydrated once, empty"
        );

        world.backend.fail_next(Fail::Before);
        let refused = doc.write(handle, put("k", "v")).await;
        assert_eq!(refused, Err(Rejected::Failed));
        assert!(world.commits(0).await.is_empty());
        assert!(world.frontier(0).await.is_none());

        // the live document held the change; it was thrown away and read again from storage
        assert_eq!(value(doc.read(handle, get("k")).await), None);
        assert_eq!(world.backend.reads.load(Ordering::SeqCst), 2);
        assert_eq!(world.cipher.settled.lock().unwrap().clone(), [(1, false)]);

        // and the document works afterwards
        doc.write(handle, put("k", "v2")).await.unwrap();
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
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        world.backend.fail_next(Fail::After);
        assert_eq!(
            doc.write(handle, put("k", "v")).await,
            Err(Rejected::Failed)
        );
        assert_eq!(world.commits(0).await.len(), 1, "it landed all the same");

        // the machine learns what landed by reading the tree again
        assert_eq!(
            value(doc.read(handle, get("k")).await).as_deref(),
            Some("v")
        );
        // under a fresh actor, so the next change cannot collide with the undecided one
        doc.write(handle, put("k2", "w")).await.unwrap();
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
fn a_stale_epoch_encrypts_again_and_commits_once() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        // a membership change lands between the encryption and its commit
        world.cipher.bump_epoch_after_next_encryption(0);
        doc.write(handle, put("k", "v"))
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
        let mut world = World::new().await;
        // starting the document puts its object in the group
        let doc = world.start(0).await;
        drop(doc);

        // a plan is translated while the document is in the group...
        let change = made_change("k", "v");
        let did = DocId::from(0_u8);
        let Outcome::Done((encrypted, extras)) =
            translate::encrypt(&*world.cipher, did, change.raw_bytes().to_vec()).await
        else {
            panic!("the fake cipher encrypts");
        };
        let translator = Translator::<future_form::Local, _, _>::new(
            MemorySigner::from_bytes(&SIGNER_SEED),
            TestDirectory::default(),
        );
        let (docs, keyhive) = translator
            .plan(vec![Write {
                doc: did,
                change: Some((encrypted.ciphertext, extras)),
                frontier: Some(FrontierRow {
                    heads: vec![change.hash()],
                    if_prior_rev: 0,
                }),
                if_epoch: Some(encrypted.epoch),
            }])
            .await;

        // ...and the document moves to another part before the plan runs
        let mut moved = plan(vec![]).await;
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
                    parts: PartRows::default(),
                })
                .await
                .unwrap(),
        );
        world.cipher.settle(encrypted.token, true);

        let (_, _, parts) = world.frontier(0).await.expect("the frontier is published");
        assert_eq!(
            parts,
            BTreeSet::from([extra_part()]),
            "the frontier follows the document's parts as of its own transaction"
        );
        world.finish().await;
    });
}

#[test]
fn several_changes_ingested_together_land_as_one_commit_each_one_after_another() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let chain = author_chain(&["a", "b", "c"]);
        doc.ingest(chain.clone())
            .await
            .expect("the author's changes commit");

        // the commits are the change DAG: one each, named by the change, parented by its deps
        world.assert_commits_are_the_dag(0, &chain).await;
        // each change was its own transaction: the burst took three revisions of the tree
        assert_eq!(world.tree_rev(0).await, 3);
        // each encryption was its own preparation, and each was settled as applied
        let settled: Vec<_> = world
            .cipher
            .settled
            .lock()
            .unwrap()
            .iter()
            .map(|(_, applied)| *applied)
            .collect();
        assert_eq!(settled, [true, true, true]);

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

/// The document's heads, as hex joined by commas.
fn heads() -> ReadOp<Out> {
    Box::new(|doc| {
        Some(
            doc.get_heads()
                .iter()
                .map(|head| {
                    head.0
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join(","),
        )
    })
}

fn parse_heads(hex: &str) -> Vec<automerge::ChangeHash> {
    hex.split(',')
        .filter(|head| !head.is_empty())
        .map(|head| {
            let mut bytes = [0u8; 32];
            for (at, byte) in bytes.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&head[2 * at..2 * at + 2], 16).expect("hex");
            }
            automerge::ChangeHash(bytes)
        })
        .collect()
}

#[test]
fn a_write_at_heads_is_a_commit_whose_parents_are_those_heads_and_unheld_heads_are_refused() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, put("a", "1")).await.unwrap();
        let first = parse_heads(&value(doc.read(handle, heads()).await).unwrap());
        assert_eq!(first.len(), 1);
        doc.write(handle, put("b", "2")).await.unwrap();

        // a branch off the first write: it lands beside the second, and does not name it
        doc.write(handle, put("c", "3").at(first.clone()))
            .await
            .expect("heads the document holds");
        let both = parse_heads(&value(doc.read(handle, heads()).await).unwrap());
        assert_eq!(both.len(), 2, "two branches");
        for key in ["a", "b", "c"] {
            assert!(value(doc.read(handle, get(key)).await).is_some());
        }
        let commits = world.commits(0).await;
        let branch = commits
            .iter()
            .find(|commit| {
                both.contains(&automerge::ChangeHash(*commit.payload().head().as_bytes()))
                    && commit.payload().parents() == &BTreeSet::from([CommitId::new(first[0].0)])
            })
            .expect("a commit whose parents are the heads it was written at");
        assert!(branch.payload().head() != CommitId::new(first[0].0));

        // heads the document does not hold: refused, nothing committed, the next write runs
        let unheld = automerge::ChangeHash([0xee; 32]);
        let refused = doc
            .write(handle, put("d", "4").at(vec![unheld]))
            .await
            .expect_err("unheld heads");
        assert_eq!(refused, Rejected::UnknownHeads(vec![unheld]));
        assert_eq!(world.commits(0).await.len(), 3);
        assert!(value(doc.read(handle, get("d")).await).is_none());
        doc.write(handle, put("e", "5")).await.unwrap();
        assert_eq!(world.commits(0).await.len(), 4);

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn a_write_carries_its_commit_message_into_the_stored_change() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(
            handle,
            put("a", "1").commit_with(CommitOptions::default().with_message("cmd-17")),
        )
        .await
        .unwrap();
        doc.write(handle, put("b", "2")).await.unwrap();

        let messages: BTreeSet<Option<String>> = world
            .commits(0)
            .await
            .iter()
            .map(|commit| {
                Change::from_bytes(FakeCipher::unmask(commit.blob().as_slice()))
                    .expect("the blob holds a change")
                    .message()
                    .map(str::to_owned)
            })
            .collect();
        assert_eq!(
            messages,
            BTreeSet::from([Some("cmd-17".to_owned()), None]),
            "the message is in the stored change, and only on the write that gave it"
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}
