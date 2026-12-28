use beekem::operation::CitationId;
use beekem::tree::PathChange;
use ed25519_dalek::SigningKey;
use keyhive_codec::traits::Encode;
use keyhive_content::encrypted::EncryptedContent;
use keyhive_content::padding::PaddedBody;
use keyhive_crypto::symmetric_key::SymmetricKey;

use super::*;
use crate::executor::suite::doc_key;
use crate::executor::suite::secret;

type Op = Arc<Verified<CgkaOperation>>;

fn op(doc: u8, parents: &[&Op], change: CgkaChange) -> Op {
    let payload = CgkaOperation {
        doc_id: doc_key(doc).into(),
        predecessors: parents.iter().map(|op| op.digest()).collect(),
        change,
    };
    Arc::new(Verified::sign_sync(&payload, &SigningKey::from_bytes(&[9; 32])).unwrap())
}

fn add(citation: u8) -> CgkaChange {
    CgkaChange::Add {
        added_id: (&SigningKey::from_bytes(&[citation; 32])).into(),
        pk: secret(citation).0,
        invitation: None,
        key_proof: None,
        citations: BTreeSet::from([CitationId([citation; 32])]),
    }
}

fn update(parents: &[&Op]) -> Op {
    op(
        1,
        parents,
        CgkaChange::Update {
            new_path: Box::new(PathChange {
                leaf_idx: 0,
                leaf_pk: secret(7).0,
                path: Vec::new(),
            }),
            predecessor_secrets: Vec::new(),
        },
    )
}

fn hash(op: &Op) -> [u8; 32] {
    *op.digest().raw.as_bytes()
}

#[test]
fn only_causal_citations_reach_an_update_and_rotations_share_them() {
    let root = op(1, &[], add(1));
    let added = op(1, &[&root], add(2));
    let removed = op(
        1,
        &[&root],
        CgkaChange::Remove {
            citations: BTreeSet::from([CitationId([3; 32])]),
            removed: BTreeSet::new(),
        },
    );
    let left = update(&[&added]);
    let right = update(&[&removed]);
    let join = update(&[&left, &right]);
    let next = update(&[&join]);
    let epochs = Epochs::index(
        doc_key(1),
        &[
            Arc::clone(&next),
            Arc::clone(&join),
            Arc::clone(&right),
            Arc::clone(&left),
            added,
            removed,
            Arc::clone(&root),
        ],
    );
    assert_eq!(
        epochs.cited(hash(&left)),
        Some(&BTreeSet::from([[1; 32], [2; 32]]))
    );
    assert_eq!(
        epochs.cited(hash(&right)),
        Some(&BTreeSet::from([[1; 32], [3; 32]]))
    );
    let both = epochs.cited(hash(&join)).unwrap();
    assert_eq!(both, &BTreeSet::from([[1; 32], [2; 32], [3; 32]]));
    assert!(std::ptr::eq(both, epochs.cited(hash(&next)).unwrap()));
    assert_eq!(epochs.origins().count(), 4);
    for (origin, citations) in epochs.origins() {
        assert!(std::ptr::eq(citations, epochs.cited(origin).unwrap()));
    }
    assert!(epochs.cited(hash(&root)).is_none());
    assert!(epochs.cited([0; 32]).is_none());
}

#[test]
fn missing_foreign_or_ambiguous_ancestry_is_not_evidence() {
    let root = op(1, &[], add(1));
    let good = update(&[&root]);
    let foreign = op(2, &[&root], add(2));
    let merge = update(&[&good, &foreign]);
    let later = update(&[&merge]);
    let mut rows = vec![root, Arc::clone(&good), merge, Arc::clone(&later)];
    for extra in [foreign, op(1, &[], add(3))] {
        let epochs = Epochs::index(doc_key(1), &rows);
        assert!(epochs.cited(hash(&good)).is_some());
        assert!(epochs.cited(hash(&later)).is_none());
        rows.push(extra);
    }
    assert!(
        Epochs::index(doc_key(1), &rows)
            .cited(hash(&good))
            .is_none()
    );
}

#[test]
fn only_an_independent_edit_episode_can_pass_a_silent_group_cut() {
    use keyhive_core::content::heads::ContentHeads;
    use keyline::power::Power;
    use keyline::test_utils::delegation;
    use keyline::test_utils::id;
    use keyline::test_utils::revocation;
    use keyline::test_utils::signed;

    use crate::backend::Standing;
    use crate::backend::routes::Routes;

    let (doc, group, author) = (id(1), id(2), id(3));
    let grant = delegation(group, author, group, Power::Edit);
    let direct = delegation(doc, author, doc, Power::Edit);
    let removed = revocation::<ContentHeads<Ref>>(group, grant.digest());
    let revoked = revocation::<ContentHeads<Ref>>(doc, direct.digest())
        .retaining([(doc, [[7; 32]].into_iter().collect())].into());
    let closure = vec![
        signed(delegation(doc, group, doc, Power::Edit)),
        signed(grant),
        signed(removed),
        signed(direct),
        signed(revoked),
        signed(delegation(doc, author, doc, Power::Read)),
    ];
    let cited = |indices: &[usize]| {
        Arc::new(
            indices
                .iter()
                .map(|&i| closure[i].id().to_bytes())
                .collect(),
        )
    };
    let epochs = Epochs {
        updates: BTreeMap::from([
            ([1; 32], cited(&[0, 1, 2, 3])), // independent Edit after removal
            ([2; 32], cited(&[0, 1, 3])),    // both paths possible
            ([3; 32], cited(&[0, 3])),       // membership evidence is incomplete
            ([4; 32], cited(&[0, 1, 2, 3, 4, 5])), // downgraded reader
            ([5; 32], cited(&[0, 1, 2])),    // another writer's epoch
            ([6; 32], cited(&[])),
        ]),
    };
    let routes = Routes::new(closure);
    let Standing::Witnessed { origins, .. } = routes.standing(doc, author, Some(&epochs)).unwrap()
    else {
        panic!("a signed document watermark and independent direct Edit establish a witness")
    };
    assert_eq!(origins, BTreeSet::from([[1; 32]]));
}

#[test]
fn signed_blob_and_sql_prefix_agree_on_the_origin() {
    let encrypted = EncryptedContent::<Vec<u8>, Ref>::encrypt(
        &SymmetricKey::from([1; 32]),
        doc_key(1).into(),
        [2; 32],
        [3; 32].into(),
        [4; 32].into(),
        [5; 32].into(),
        &PaddedBody::pad(b"content"),
    )
    .unwrap();
    let mut blob = encrypted.encode().into_bytes();
    // The same header can identify a loose commit's episode, never the episodes
    // of the changes absorbed in a fragment.
    let mut item = crate::cipher::Sealed {
        kind: crate::cipher::Kind::Commit,
        head: sedimentree_core::loose_commit::id::CommitId::new([2; 32]),
        parents: BTreeSet::new(),
        blob: blob.clone(),
    };
    assert_eq!(origin(&item), Some([5; 32]));
    assert_eq!(
        Authored::origin_from_header(&blob[..132], blob.len()),
        origin(&item)
    );
    item.kind = crate::cipher::Kind::Fragment;
    assert_eq!(origin(&item), None);
    assert_eq!(Authored::origin_from_header(&blob[..132], 132), None);
    blob[3] ^= 1;
    assert_eq!(Authored::origin_from_header(&blob, blob.len()), None);
}
