//! Remote trees: fragments, which hydrate through automerge bundles the way `big_repo` stored
//! them, and items that open to something that is not what their kind says.

use std::collections::BTreeSet;

use automerge::Automerge;
use automerge::ReadDoc;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::blob::Blob;
use sedimentree_core::blob::verified::VerifiedBlobMeta;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::id::SedimentreeId;

use super::*;
use crate::executor::DocCommit;
use crate::sedimentree::Save;

const MASKED: [u8; 32] = [1; 32];

/// The author of the tests' items: the fixture signer, which the rig makes a writer of every
/// test document. `SIGNER_SEED` is `[WRITER; 32]`.
pub(super) const WRITER: u8 = 42;
/// A principal that is a relay of document 0 in the tests that seat it.
const RELAY: u8 = 9;

/// The blob this cipher makes of `plaintext`.
fn masked(plaintext: &[u8]) -> Blob {
    let mut blob = MAGIC.to_vec();
    blob.extend(plaintext.iter().map(|byte| byte ^ MASK));
    Blob::new(blob)
}

pub(super) fn commit_id(head: automerge::ChangeHash) -> CommitId {
    CommitId::new(head.0)
}

async fn sealed_commit(
    tree: SedimentreeId,
    head: CommitId,
    parents: BTreeSet<CommitId>,
    plaintext: &[u8],
) -> Save<LooseCommit> {
    sealed_commit_by(WRITER, tree, head, parents, plaintext).await
}

/// A commit signed by the principal whose signing key is `[author; 32]`.
pub(super) async fn sealed_commit_by(
    author: u8,
    tree: SedimentreeId,
    head: CommitId,
    parents: BTreeSet<CommitId>,
    plaintext: &[u8],
) -> Save<LooseCommit> {
    Save {
        verified: VerifiedMeta::seal::<future_form::Local, _>(
            &MemorySigner::from_bytes(&[author; 32]),
            (tree, head, parents),
            VerifiedBlobMeta::new(masked(plaintext)),
        )
        .await
        .expect("a commit seals"),
        pcs_update_hash: Some(MASKED),
    }
}

/// A fragment signed by the principal whose signing key is `[author; 32]`.
async fn sealed_fragment(
    author: u8,
    tree: SedimentreeId,
    head: CommitId,
    boundary: BTreeSet<CommitId>,
    checkpoints: Vec<CommitId>,
    plaintext: &[u8],
) -> Save<Fragment> {
    Save {
        verified: VerifiedMeta::seal::<future_form::Local, _>(
            &MemorySigner::from_bytes(&[author; 32]),
            (tree, head, boundary, checkpoints),
            VerifiedBlobMeta::new(masked(plaintext)),
        )
        .await
        .expect("a fragment seals"),
        pcs_update_hash: Some(MASKED),
    }
}

/// Store `commits` and `fragments` in document `doc`'s tree, the way remote data arrives.
pub(super) async fn arrive(
    rig: &Rig<Database>,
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
    committed(rig.exec.execute(arriving).await.unwrap());
}

/// A document whose history has `fragments` fragments: changes are added until that many have a
/// hash with a leading zero byte (which is what makes a head of depth 1 under the tree's metric
/// and a fragment head in automerge's), and then a few more, which stay loose (the one that ends the run is no boundary, or it would
/// cover the loose ones before it).
fn fragmented(fragments: usize) -> Automerge {
    let mut doc = Automerge::new();
    let mut found = 0;
    let mut tail = 0;
    for n in 0_i64..50_000 {
        doc.transact::<_, _, automerge::AutomergeError>(|tx| {
            tx.put(ROOT, "n", n)?;
            Ok(())
        })
        .expect("a put");
        if doc.get_heads()[0].0[0] == 0 && found < fragments {
            found += 1;
        } else if found == fragments && doc.get_heads()[0].0[0] != 0 {
            // a tail change that is itself a boundary heads a fragment, which covers the loose
            // commits before it, and a history with no loose commit left stages none
            tail += 1;
        }
        if tail == 3 {
            assert!(
                doc.fragments(1..).len() >= fragments,
                "the history has its fragments"
            );
            return doc;
        }
    }
    panic!("not enough changes hashed to a fragment head");
}

/// A document's history as a remote peer's tree holds it, staged the way `big_repo` did: the cached
/// fragments as bundles (oldest first), the rest as loose commits that carry their own change.
struct Staged {
    fragments: Vec<Save<Fragment>>,
    commits: Vec<Save<LooseCommit>>,
    changes: usize,
    last: i64,
}

/// `source`'s history staged as `Staged`, its fragments signed by the principal of `[author; 32]`.
async fn stage(source: &Automerge, author: u8) -> Staged {
    let cached = source.fragments(1..);
    let bundles = source.bundle_fragments(cached.iter().cloned());
    let mut fragments = Vec::new();
    for (fragment, bundle) in cached.iter().zip(&bundles) {
        fragments.push(
            sealed_fragment(
                author,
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
    Staged {
        fragments,
        commits,
        changes: source.get_changes(&[]).len(),
        last: source.get(ROOT, "n").unwrap().unwrap().0.as_i64().unwrap(),
    }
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

fn changes() -> ReadOp<Out> {
    Box::new(|doc| Some(doc.get_changes(&[]).len().to_string()))
}

#[test]
fn a_tree_with_fragments_hydrates_from_their_bundles_and_the_loose_commits_above_them() {
    local(async {
        let mut world = World::new().await;
        let staged = stage(&fragmented(1), WRITER).await;
        let (total, last) = (staged.changes, staged.last);
        arrive(&world.rig, 0, staged.commits, staged.fragments).await;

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
            WRITER,
            tree(0),
            CommitId::new([8; 32]),
            BTreeSet::new(),
            Vec::new(),
            b"not a bundle",
        )
        .await;
        arrive(&world.rig, 0, vec![bad_commit], vec![bad_fragment]).await;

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

fn value(out: Result<Out, crate::document::Rejected<Out>>) -> Option<String> {
    out.expect("the read is answered")
}

/// Round one of a sync: the tree holds what `first` picks from the history, and the document is
/// hydrated from it. Round two: the rest arrives, the Hub reports the tree moved, and the document
/// must end up holding every change, with no restart. Answers what the document held after round
/// one and after round two.
async fn two_rounds(
    fragments: usize,
    first: impl FnOnce(&mut Staged) -> (Vec<Save<LooseCommit>>, Vec<Save<Fragment>>),
) -> (String, String, usize) {
    let mut world = World::new().await;
    let mut staged = stage(&fragmented(fragments), WRITER).await;
    let total = staged.changes;
    let (commits, frags) = first(&mut staged);
    arrive(&world.rig, 0, commits, frags).await;

    let doc = world.start(0).await;
    let handle = doc.open().await;
    let after_one = doc.read(handle, changes()).await.unwrap().unwrap();

    let mut heard = doc.subscribe();
    arrive(&world.rig, 0, staged.commits, staged.fragments).await;
    let rev = world.tree_rev(0).await;
    doc.send(Input::Notice(crate::hub::Notice {
        tree: Some(rev),
        ..Default::default()
    }));
    assert_eq!(
        heard.recv().await.unwrap().origin,
        crate::document::Origin::Remote
    );
    world.caught_up(0, 1).await;
    let after_two = doc.read(handle, changes()).await.unwrap().unwrap();

    doc.close(handle);
    drop(doc);
    world.finish().await;
    (after_one, after_two, total)
}

#[test]
fn a_bundle_whose_dependencies_arrive_in_a_later_round_is_applied_without_a_restart() {
    local(async {
        // round one: every fragment but the oldest, which the later ones depend on, and the loose
        // commits above them; round two: the oldest fragment
        let (one, two, total) = two_rounds(2, |staged| {
            let newer = staged.fragments.split_off(1);
            (std::mem::take(&mut staged.commits), newer)
        })
        .await;
        assert_eq!(one, "0", "nothing can be applied yet");
        assert_eq!(
            two,
            total.to_string(),
            "the waiting bundle and commits applied"
        );
    });
}

#[test]
fn loose_commits_whose_parents_arrive_in_a_later_round_are_applied_without_a_restart() {
    local(async {
        // round one: only the loose commits above the fragments; round two: the fragments
        let (one, two, total) = two_rounds(1, |staged| {
            (std::mem::take(&mut staged.commits), Vec::new())
        })
        .await;
        assert_eq!(one, "0");
        assert_eq!(two, total.to_string());
    });
}

/// A remote peer's change arrives in document `doc`'s tree: one `key = val` put on a fresh
/// document, stored as a commit of its own.
pub(super) async fn remote_put(rig: &Rig<Database>, doc: u8, key: &'static str, val: &'static str) {
    let change = made_change(key, val);
    let parents = change.deps().iter().copied().map(commit_id).collect();
    let commit = sealed_commit(
        tree(doc),
        commit_id(change.hash()),
        parents,
        change.raw_bytes(),
    )
    .await;
    arrive(rig, doc, vec![commit], vec![]).await;
}

/// Every change of `source` as a loose commit signed by the fixture writer, as a peer holds the
/// history before a fragment of theirs exists.
async fn all_commits(source: &Automerge) -> Vec<Save<LooseCommit>> {
    let mut commits = Vec::new();
    for change in source.get_changes(&[]) {
        commits.push(
            sealed_commit(
                tree(0),
                commit_id(change.hash()),
                change.deps().iter().copied().map(commit_id).collect(),
                change.raw_bytes(),
            )
            .await,
        );
    }
    commits
}

/// The loose commits document 0's tree holds.
async fn loose_heads(world: &World) -> BTreeSet<CommitId> {
    Storage::<future_form::Sendable>::list_commit_ids(&world.rig.trees, tree(0))
        .await
        .unwrap()
        .into_iter()
        .collect()
}

/// A relay's fragment arrives through the driver, as a synced one does, signed by a principal
/// whose standing over the document is `Relay`: it cannot decrypt, and subduction admits its put.
/// The store keeps the history it covers, and the document reads in full from the writer's own
/// commits (a relay's bundle is never applied); a writer's fragment over the same history prunes
/// it, and the document still reads in full.
#[test]
fn a_relays_fragment_leaves_the_history_intact_and_a_writers_prunes_it() {
    local(async {
        let mut world = World::new().await;
        let document = Identifier::from(doc_key(0));
        Keyline::<future_form::Sendable>::insert(
            &SqliteKeyline::<(), Database>::new(world.db.clone()),
            vec![signed(delegation(
                document,
                id(RELAY),
                document,
                Power::Relay,
            ))],
        )
        .await
        .expect("the relay is seated");

        let source = fragmented(1);
        let writers = stage(&source, WRITER).await;
        let relayed = stage(&source, RELAY).await;
        let (total, last) = (writers.changes, writers.last);
        // the whole history as the writer's loose commits: a relay's fragment bundle is not
        // applied (its author may not write), so the history cannot depend on it
        arrive(&world.rig, 0, all_commits(&source).await, vec![]).await;
        let before = loose_heads(&world).await;

        arrive(&world.rig, 0, vec![], relayed.fragments).await;
        assert_eq!(
            loose_heads(&world).await,
            before,
            "a relay's fragment deletes nothing"
        );
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            doc.read(handle, count("n")).await.unwrap().unwrap(),
            format!("{last}/{total}"),
            "the history is intact and readable"
        );
        assert_eq!(doc.skipped_items(), 0);
        doc.close(handle);
        world.stop(0, doc).await;

        arrive(&world.rig, 0, vec![], writers.fragments).await;
        let after = loose_heads(&world).await;
        assert!(
            after.len() < before.len(),
            "a writer's fragment prunes the commits under it ({} to {})",
            before.len(),
            after.len()
        );
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            doc.read(handle, count("n")).await.unwrap().unwrap(),
            format!("{last}/{total}"),
            "the history is still whole after the prune"
        );
        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// Content written before its writer's grant reaches the replica ends up minimized after the
/// grant: a fragment whose author held no standing when it arrived is stored beside the commits
/// it spans, and the keyhive move that reports the grant (what the keyhive driver tells the Hub
/// when a locked operation commits) makes the Hub driver judge it again and prune them.
#[test]
fn a_grant_after_the_fragment_minimizes_the_tree_through_the_hub() {
    use crate::hub::driver::Config;
    local(async {
        let world = hub_driver::HubWorld::new(Config::default()).await;
        let source = fragmented(1);
        let late = stage(&source, RELAY).await;
        arrive(&world.rig, 0, all_commits(&source).await, vec![]).await;
        arrive(&world.rig, 0, vec![], late.fragments).await;
        let loose = async || {
            Storage::<future_form::Sendable>::list_commit_ids(&world.rig.trees, tree(0))
                .await
                .unwrap()
                .len()
        };
        let before = loose().await;

        let document = Identifier::from(doc_key(0));
        Keyline::<future_form::Sendable>::insert(
            &SqliteKeyline::<(), Database>::new(world.db.clone()),
            vec![signed(delegation(
                document,
                id(RELAY),
                document,
                Power::Edit,
            ))],
        )
        .await
        .expect("the grant arrives late");
        world.hub.epoch_moved(vec![DocId::from(0u8)]);
        world.until(async || loose().await < before).await;
        world.finish().await;
    });
}
