use std::collections::BTreeMap;
use std::collections::BTreeSet;

use sedimentree_core::fragment::checkpoint::Checkpoint;
use sedimentree_core::loose_commit::id::CommitId;

use crate::backend::Admission;
use crate::backend::HeadResolution;
use crate::backend::Skeleton;
use crate::backend::Standing;
use crate::sedimentree::Authored;

const AUTHOR: [u8; 32] = [7; 32];

fn id(byte: u8) -> CommitId {
    CommitId::new([byte; 32])
}

fn item(head: u8, parents: &[u8], checkpoints: &[u8]) -> Authored {
    Authored {
        head: id(head),
        author: AUTHOR,
        origin: None,
        parents: parents.iter().copied().map(id).collect(),
        checkpoints: checkpoints
            .iter()
            .copied()
            .map(id)
            .map(Checkpoint::new)
            .collect(),
    }
}

/// The tree: `2` is a loose commit whose boundary parent is `3`; fragment `9` depends on `3`
/// and lists `1` (already absorbed) and `2` as checkpoints. Nothing else is in the tree.
fn skeleton() -> Skeleton {
    Skeleton {
        commits: vec![item(2, &[3], &[])],
        fragments: vec![item(9, &[3], &[1, 2])],
    }
}

fn cut_by(heads: &[u8]) -> Admission {
    let cuts = vec![heads.iter().copied().map(id).collect::<Vec<_>>()];
    Admission {
        standings: BTreeMap::from([(AUTHOR, Standing::Cut(cuts))]),
        reach: BTreeMap::new(),
        resolutions: BTreeMap::new(),
    }
}

#[test]
fn a_witness_is_specific_to_an_origin_and_never_widens_a_signed_cut() {
    let mut admission = cut_by(&[2]);
    admission.standings.insert(
        AUTHOR,
        Standing::Witnessed {
            cuts: vec![vec![id(2)], vec![id(9)]],
            origins: BTreeSet::from([[5; 32]]),
        },
    );
    assert!(admission.needs_skeleton());
    assert!(admission.revoked(&AUTHOR));
    admission.resolve(&skeleton());
    assert!(admission.admits(&AUTHOR, id(3), Some([5; 32])));
    assert!(!admission.admits(&AUTHOR, id(3), None));
    assert!(!admission.admits(&AUTHOR, id(3), Some([6; 32])));
    for head in [2, 9] {
        assert!(!admission.admits(&AUTHOR, id(head), Some([5; 32])));
    }
}

/// Each class is distinguishable, which is what lets a canary report *why* a watermark
/// withheld content instead of only that it did.
#[test]
fn watermark_heads_are_classified_against_the_stored_tree() {
    let skeleton = skeleton();
    let mut admission = cut_by(&[1, 2, 3, 4, 9]);
    admission.resolve(&skeleton);
    let resolutions = &admission.resolutions[&AUTHOR][0];
    assert_eq!(
        resolutions,
        &vec![
            HeadResolution::Checkpoint,   // 1: absorbed by fragment 9
            HeadResolution::Commit,       // 2: a loose commit
            HeadResolution::Boundary,     // 3: fragment 9's boundary
            HeadResolution::Unknown,      // 4: the tree has never held it
            HeadResolution::FragmentHead, // 9: fragment 9 itself
        ]
    );
}

/// This records today's verdict, not the intended one. Fragment 9 absorbed `1` after a
/// revocation recorded it as a head, so the walk reaches the fragment's boundary (`3`) but not
/// the fragment's own head: the whole fragment is withheld, including `1` and whatever precedes
/// it inside the fragment. That is the data-loss side of the P2 hole; flipping it to admit the
/// covering fragment keeps content the revoker recorded, at the cost of also keeping fragment
/// members it may not have seen. It changes ADR 070's verdict, so it waits on the ruling.
#[test]
fn a_checkpoint_watermark_does_not_reach_the_fragment_that_absorbed_it() {
    let skeleton = skeleton();
    let mut admission = cut_by(&[1]);
    admission.resolve(&skeleton);
    let reach = &admission.reach[&AUTHOR][0];
    assert!(reach.contains(&id(1)), "the head itself is admitted");
    assert!(
        reach.contains(&id(3)),
        "the boundary is reached, standing for what the fragment depends on"
    );
    assert!(
        !reach.contains(&id(9)),
        "the covering fragment is not admitted today: this is the hole"
    );
}

/// The ciphertext index and the bundle answer different questions. Decode the bytes afresh,
/// without consulting the source document: the member edges survive, not just their hashes.
#[test]
fn an_opened_bundle_recovers_the_interior_watermarks_exact_parents() {
    use automerge::transaction::Transactable;

    let mut doc = automerge::Automerge::new();
    let [a, b, c] = [1_u8, 2, 1].map(|actor| {
        doc.set_actor(automerge::ActorId::from(vec![actor]));
        let mut tx = doc.transaction();
        tx.put(automerge::ROOT, "value", i64::from(actor)).unwrap();
        tx.commit().0.unwrap()
    });
    let bytes = doc.bundle([a, b, c]).unwrap().bytes().to_vec();
    drop(doc);
    let changes = automerge::Bundle::try_from(bytes.as_slice())
        .unwrap()
        .to_changes()
        .unwrap();
    let by_hash: BTreeMap<_, _> = changes
        .iter()
        .map(|change| (change.hash(), change))
        .collect();
    assert_eq!(by_hash[&b].deps(), &[a]);
    // Automerge also records this actor's previous change (a), even though
    // it is already an ancestor of the current head (b).
    assert_eq!(
        by_hash[&c].deps().iter().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([a, b])
    );
    // Even an honest bundler need not be the writer of the retained change. Actor IDs
    // are claims here, not signatures authenticating those writers.
    assert_ne!(by_hash[&b].actor_id(), by_hash[&c].actor_id());

    let [a, b, c] = [a, b, c].map(|hash| CommitId::new(hash.0));
    let mut admission = Admission {
        standings: BTreeMap::from([(AUTHOR, Standing::Cut(vec![vec![b]]))]),
        reach: BTreeMap::new(),
        resolutions: BTreeMap::new(),
    };
    admission.resolve(&Skeleton {
        commits: vec![],
        fragments: vec![Authored {
            head: c,
            parents: BTreeSet::new(),
            checkpoints: BTreeSet::from([Checkpoint::new(a), Checkpoint::new(b)]),
            author: AUTHOR,
            origin: None,
        }],
    });
    assert_eq!(
        admission.resolutions[&AUTHOR][0],
        [HeadResolution::Checkpoint]
    );
    assert_eq!(admission.reach[&AUTHOR][0], BTreeSet::from([b]));
    assert!(!admission.admits(&AUTHOR, c, None));
}

/// A head the tree has never held admits only itself. Every commit before it is withheld even
/// though the revoker recorded them as ancestors, which is the shape of "acknowledged edits
/// disappeared from my own view". Recorded here so the canary can tell this apart from a lost
/// write; the recording side (never sign a head the tree cannot place) is the other half.
#[test]
fn an_unknown_watermark_head_admits_only_itself() {
    let skeleton = skeleton();
    let mut admission = cut_by(&[4]);
    admission.resolve(&skeleton);
    let reach = &admission.reach[&AUTHOR][0];
    assert_eq!(reach, &BTreeSet::from([id(4)]));
    assert_eq!(
        admission.resolutions[&AUTHOR][0],
        vec![HeadResolution::Unknown]
    );
}
