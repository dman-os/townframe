//! Encrypting on top of a remote commit. A change whose automerge dependencies name a commit
//! another peer wrote can only be encrypted if keyhive can name that commit as a predecessor,
//! and it can only do that for content whose key this replica holds. [`Hive::decrypt`] stores the
//! key it derives for exactly this reason, so the key has to be durable: a restart between the
//! read and the write must not lose it.

use std::collections::BTreeSet;

use keyhive_codec::traits::Encode;
use keyhive_core::event::static_event::StaticEvent;
use sedimentree_core::loose_commit::id::CommitId;

use super::keys::joined;
use super::world::Author;
use super::world::DOC;
use super::world::World;
use super::world::driven;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::executor::suite::fresh_db;

/// A commit that depends only on `parents`, to encrypt. Its bytes are not an automerge change:
/// the keyhive boundary encrypts the bytes it is given and names the commit by `head`.
pub(super) fn child_of(parents: &[CommitId], head: u8) -> Plain {
    Plain {
        head: CommitId::new([head; 32]),
        parents: parents.iter().copied().collect(),
        bytes: vec![head; 8],
        fragment: None,
    }
}

#[tokio::test]
async fn a_write_on_a_remote_commit_encrypts_now_and_after_a_restart() {
    let mut world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let us = world.identifier();

    // The founder encrypts commit A on its own keyhive.
    let a = Author::new().change("a");
    let known: BTreeSet<_> = scene
        .founder
        .events_for_agent(us)
        .await
        .unwrap()
        .into_keys()
        .collect();
    let encrypted = scene
        .founder
        .try_encrypt_content(scene.doc, a.head.as_bytes(), &[], &a.bytes)
        .await
        .expect("the founder encrypts");
    let sealed_a = Sealed {
        kind: Kind::Commit,
        head: a.head,
        parents: a.parents.clone(),
        blob: encrypted.encrypted_content().encode().into_bytes(),
    };
    // What the founder's write left for us: the CGKA operation that carries A's key.
    let fresh: Vec<StaticEvent<_>> = scene
        .founder
        .events_for_agent(us)
        .await
        .unwrap()
        .into_iter()
        .filter(|(digest, _)| !known.contains(digest))
        .map(|(_, event)| StaticEvent::from(event))
        .collect();
    assert!(!fresh.is_empty(), "the founder's write made events for us");

    let (b, never_read) = driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(7, &fresh).await.unwrap();

        // We decrypt A, which stores the key it derived.
        assert_eq!(
            handle.decrypt(DOC, vec![sealed_a.clone()]).await,
            Ok(vec![Opened::Plain(a.bytes.clone())])
        );

        // B depends on A, a commit we did not write.
        let b = child_of(&[a.head], 2);
        let prepared = handle
            .prepare_encrypt(DOC, vec![b.clone()])
            .await
            .expect("a write on a remote commit we decrypted encrypts");
        handle.settle(prepared.token, false);

        // A commit we never decrypted cannot be named as a predecessor.
        let never_read = handle
            .prepare_encrypt(DOC, vec![child_of(&[CommitId::new([9; 32])], 3)])
            .await;
        (b, never_read)
    })
    .await
    .0;
    assert_eq!(b.parents, BTreeSet::from([a.head]));
    assert_eq!(
        never_read.map(|prepared| prepared.token),
        Err(Refused),
        "a predecessor this replica never decrypted is refused"
    );

    // A restart: a new instance holds nothing the store does not.
    world.restart().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        let prepared = handle
            .prepare_encrypt(DOC, vec![child_of(&[a.head], 4)])
            .await
            .expect("the key derived by the earlier decryption is durable");
        handle.settle(prepared.token, false);
    })
    .await;
}
