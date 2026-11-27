//! Remote trees: fragments, which hydrate through automerge bundles the way `big_repo` stored
//! them, and items that open to something that is not what their kind says.

use std::collections::BTreeSet;

use automerge::Automerge;
use automerge::ReadDoc;
use sedimentree_core::blob::Blob;
use sedimentree_core::blob::verified::VerifiedBlobMeta;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::id::SedimentreeId;

use super::*;
use crate::executor::DocCommit;
use crate::sedimentree::Save;

const MASKED: [u8; 32] = [1; 32];

/// The blob this cipher makes of `plaintext`.
fn masked(plaintext: &[u8]) -> Blob {
    let mut blob = MAGIC.to_vec();
    blob.extend(plaintext.iter().map(|byte| byte ^ MASK));
    Blob::new(blob)
}

fn commit_id(head: automerge::ChangeHash) -> CommitId {
    CommitId::new(head.0)
}

async fn sealed_commit(
    tree: SedimentreeId,
    head: CommitId,
    parents: BTreeSet<CommitId>,
    plaintext: &[u8],
) -> Save<LooseCommit> {
    Save {
        verified: VerifiedMeta::seal::<future_form::Local, _>(
            &MemorySigner::from_bytes(&SIGNER_SEED),
            (tree, head, parents),
            VerifiedBlobMeta::new(masked(plaintext)),
        )
        .await
        .expect("a commit seals"),
        pcs_update_hash: Some(MASKED),
    }
}

async fn sealed_fragment(
    tree: SedimentreeId,
    head: CommitId,
    boundary: BTreeSet<CommitId>,
    checkpoints: Vec<CommitId>,
    plaintext: &[u8],
) -> Save<Fragment> {
    Save {
        verified: VerifiedMeta::seal::<future_form::Local, _>(
            &MemorySigner::from_bytes(&SIGNER_SEED),
            (tree, head, boundary, checkpoints),
            VerifiedBlobMeta::new(masked(plaintext)),
        )
        .await
        .expect("a fragment seals"),
        pcs_update_hash: Some(MASKED),
    }
}

/// Store `commits` and `fragments` in document `doc`'s tree, the way remote data arrives.
async fn arrive(
    world: &World,
    doc: u8,
    commits: Vec<Save<LooseCommit>>,
    fragments: Vec<Save<Fragment>>,
) {
    let mut arriving = plan(vec![]).await;
    arriving.docs.push(DocCommit {
        doc: DocId::from(doc),
        tree: tree(doc),
        commits,
        fragments,
        frontier: None,
        keyhive_doc: doc_key(doc),
        if_epoch: None,
    });
    committed(world.rig.exec.execute(arriving).await.unwrap());
}

/// A document whose history has a fragment: changes are added until one has a hash with a leading
/// zero byte (which is what makes a head of depth 1 under the tree's metric and a fragment head in
/// automerge's), and then a few more, which stay loose.
fn fragmented() -> Automerge {
    let mut doc = Automerge::new();
    let mut after = None;
    for n in 0_i64..20_000 {
        doc.transact::<_, _, automerge::AutomergeError>(|tx| {
            tx.put(ROOT, "n", n)?;
            Ok(())
        })
        .expect("a put");
        let head = doc.get_heads()[0];
        if head.0[0] == 0 && after.is_none() {
            after = Some(n);
        }
        if after.is_some_and(|at| n >= at + 3) {
            assert!(!doc.fragments(1..).is_empty(), "the history has a fragment");
            return doc;
        }
    }
    panic!("no change hashed to a fragment head");
}

fn count(key: &'static str) -> ReadOp<Out> {
    Box::new(move |doc| {
        let value = doc
            .get(ROOT, key)
            .expect("a read")
            .map(|(value, _)| value.as_i64().expect("an integer"));
        Some(format!(
            "{}/{}",
            value.expect("the key is set"),
            doc.get_changes(&[]).len()
        ))
    })
}

#[test]
fn a_tree_with_fragments_hydrates_from_their_bundles_and_the_loose_commits_above_them() {
    local(async {
        let mut world = World::new().await;
        let source = fragmented();
        let total = source.get_changes(&[]).len();
        let last = source.get(ROOT, "n").unwrap().unwrap().0.as_i64().unwrap();

        // staged the way `big_repo` did: the cached fragments as bundles, the rest as loose
        // commits that carry their own change
        let cached = source.fragments(1..);
        let bundles = source.bundle_fragments(cached.iter().cloned());
        let mut fragments = Vec::new();
        for (fragment, bundle) in cached.iter().zip(&bundles) {
            fragments.push(
                sealed_fragment(
                    tree(0),
                    commit_id(fragment.head),
                    fragment.boundary.iter().copied().map(commit_id).collect(),
                    fragment
                        .checkpoints
                        .iter()
                        .copied()
                        .map(commit_id)
                        .collect(),
                    bundle,
                )
                .await,
            );
        }
        let mut commits = Vec::new();
        for loose in source.fragments(0..=0) {
            let change = source
                .get_change_by_hash(&loose.head)
                .expect("a loose head is a change");
            commits.push(
                sealed_commit(
                    tree(0),
                    commit_id(loose.head),
                    loose.boundary.iter().copied().map(commit_id).collect(),
                    change.raw_bytes(),
                )
                .await,
            );
        }
        assert!(!fragments.is_empty() && !commits.is_empty());
        arrive(&world, 0, commits, fragments).await;

        let doc = world.start(0).await;
        let handle = doc.open().await;
        let seen = doc.read(handle, count("n")).await.unwrap().unwrap();
        assert_eq!(
            seen,
            format!("{last}/{total}"),
            "every change, from bundles and commits"
        );
        // both kinds were opened in the one hydration
        assert_eq!(world.cipher.opened.lock().unwrap().len(), 1);
        assert_eq!(doc.skipped_items(), 0);

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
fn an_item_that_opens_to_garbage_is_skipped_counted_and_does_not_hide_the_rest() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, put("good", "1")).await.unwrap();
        doc.close(handle);
        world.stop(0, doc).await;

        // a member with a key committed a commit that is not a change, and a fragment that is not
        // a bundle
        let bad_commit = sealed_commit(
            tree(0),
            CommitId::new([9; 32]),
            BTreeSet::new(),
            b"not a change",
        )
        .await;
        let bad_fragment = sealed_fragment(
            tree(0),
            CommitId::new([8; 32]),
            BTreeSet::new(),
            Vec::new(),
            b"not a bundle",
        )
        .await;
        arrive(&world, 0, vec![bad_commit], vec![bad_fragment]).await;

        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            value(doc.read(handle, get("good")).await).as_deref(),
            Some("1")
        );
        assert_eq!(doc.skipped_items(), 2);

        // reading the tree again does not count them again
        let release = doc.clone();
        release.send(Input::Notice(crate::hub::Notice {
            readable: Some(false),
            ..Default::default()
        }));
        release.send(Input::Notice(crate::hub::Notice {
            readable: Some(true),
            ..Default::default()
        }));
        assert_eq!(
            value(doc.read(handle, get("good")).await).as_deref(),
            Some("1")
        );
        assert_eq!(doc.skipped_items(), 2, "each item is counted once");

        drop(release);
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

fn value(out: Result<Out, crate::document::Rejected>) -> Option<String> {
    out.expect("the read is answered")
}
