//! The content path end to end: two hives opened the production way and driven through the facade
//! only. What one wrote before it granted the other is read by the other once it connects, with no
//! step of the test between the connection and the read: the keyhive round learns the grant, the
//! part pull learns the tree's heads, the tree pull brings the commits, and the commits decrypt
//! through the predecessor chain that the keyhive events carry.

use std::time::Duration;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyline::power::Power;
use subduction_core::connection::test_utils::ChannelTransport;

use super::rounds::Pair;

/// Read the string at `key` of `hive`'s copy of `doc`, waiting for the document to arrive and
/// for its content to decrypt.
pub(super) async fn read(
    hive: &super::nodes::Acting,
    doc: &keyhive_core::principal::document::id::DocumentId,
    key: &'static str,
) -> Option<String> {
    let waited = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let crate::DocLookup::Ready(handle) =
                hive.get_doc(doc).await.expect("the hive is not draining")
            {
                let value = handle
                    .with_document_read(move |doc| {
                        doc.get(ROOT, key)
                            .expect("a read of a key")
                            .map(|(value, _)| value.into_string().expect("a string value"))
                    })
                    .await;
                match value {
                    Ok(Some(value)) => return Some(value),
                    // not yet readable here: its access has not arrived
                    Ok(None) | Err(crate::document::Rejected::Unreadable) => {}
                    Err(other) => panic!("a read: {other:?}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_| panic!("the hive never read {key}"))
}

#[tokio::test]
async fn what_a_wrote_before_granting_b_is_read_by_b_once_it_connects() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);

    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "before", "the grant")?;
            Ok(())
        })
        .await
        .expect("a writes");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    // a second write, after the grant: the key it is encrypted under is a later epoch
    handle
        .with_document(|tx| {
            tx.put(ROOT, "after", "the grant")?;
            Ok(())
        })
        .await
        .expect("a writes again");

    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    assert_eq!(read(b, &doc, "before").await.as_deref(), Some("the grant"));
    assert_eq!(read(b, &doc, "after").await.as_deref(), Some("the grant"));

    drop(handle);
    pair.close().await;
}

#[tokio::test]
async fn a_document_is_missing_until_granted_and_what_a_writes_afterwards_follows_live() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    // a document of a that b has no standing over is not b's to hold
    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "first", "write")?;
            Ok(())
        })
        .await
        .expect("a writes");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        b.doc_ids().is_empty(),
        "b is not told of a document it may not read"
    );
    assert!(matches!(
        b.get_doc(&doc).await.unwrap(),
        crate::DocLookup::Missing
    ));

    // the grant reaches b over the connection that is already up, and so does the document
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    assert_eq!(read(b, &doc, "first").await.as_deref(), Some("write"));

    // a moves the document's key epoch (another member joins) and writes under the new one: b,
    // which holds the document, follows
    let third = crate::keyhive_driver::tests::world::peer().await;
    a.receive_keyhive_contact_card(&third.get_existing_contact_card().await)
        .await
        .expect("a takes the third party's card");
    a.grant_doc_access(doc, third.id().into(), Power::Read)
        .await
        .expect("a grants the third party");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "rotated", "write")?;
            Ok(())
        })
        .await
        .expect("a writes under the new epoch");
    assert_eq!(read(b, &doc, "rotated").await.as_deref(), Some("write"));

    drop(handle);
    pair.close().await;
}

#[tokio::test]
async fn a_revocation_stops_what_b_may_pull() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "granted", "write")?;
            Ok(())
        })
        .await
        .expect("a writes");
    assert_eq!(read(b, &doc, "granted").await.as_deref(), Some("write"));

    // the revocation takes b's standing, and with it the access to its part, in one transaction
    // at a: the part store no longer answers b the document's rows
    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    // the membership is the group-part worker's: it follows the revocation
    a.group_parts_ready().await;
    let part = big_automata::PartKey::new(&b.local_peer_id().to_bytes());
    use big_automata::part_store::PartStoreRead as _;
    assert_eq!(
        a.node().part_store().member_count(&part).await.unwrap(),
        0,
        "b's part holds nothing of the document after the revocation"
    );

    drop(handle);
    pair.close().await;
}

/// A declared group's documents arrive at a peer that declared the same part: each node's part of
/// the other's principal lists the document **it holds**, derived by its own worker from its own
/// Keyline and trees (membership is local-only), and a node that holds nothing of a document lists
/// nothing of it.
#[tokio::test]
async fn each_node_lists_in_a_declared_part_the_documents_it_holds() {
    use big_automata::part_store::PartStoreRead as _;

    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "k", "v")?;
            Ok(())
        })
        .await
        .expect("a writes");
    let (part_of_a, part_of_b) = (
        big_automata::PartKey::new(&a.local_peer_id().to_bytes()),
        big_automata::PartKey::new(&b.local_peer_id().to_bytes()),
    );
    // b holds nothing of the document, and has no standing: its part lists nothing of it at a,
    // and a's part lists nothing at b
    a.group_parts_ready().await;
    assert_eq!(
        a.node()
            .part_store()
            .member_count(&part_of_b)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        b.node()
            .part_store()
            .member_count(&part_of_a)
            .await
            .unwrap(),
        0
    );

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    assert_eq!(
        read(b, &doc, "k").await.as_deref(),
        Some("v"),
        "the document arrives at b"
    );
    a.group_parts_ready().await;
    b.group_parts_ready().await;
    assert_eq!(
        a.node()
            .part_store()
            .member_count(&part_of_b)
            .await
            .unwrap(),
        1,
        "a holds the document and b reads it"
    );
    assert_eq!(
        b.node()
            .part_store()
            .member_count(&part_of_a)
            .await
            .unwrap(),
        1,
        "b holds the document now, and a's standing over it is in b's Keyline"
    );
    drop(handle);
    pair.close().await;
}

/// A writes while a membership change of the same document runs at the same time, over and over,
/// so that the change lands between some write's commit and its apply (the preparation is settled
/// applied after the change: the apply is refused and a's keyhive reads the document again from
/// the rows). Whenever that interleaving happens, the write must be read by a and by b: what
/// opens a landed commit is durable with it (cipher contract 9a), including its rotation, which
/// b is served from a's rows.
///
/// The public API cannot force the interleaving, and it is not asserted to have happened: the
/// driver's conformance suite (`a_membership_change_between_commit_and_apply_does_not_lose_the_write`
/// and the proptest) pins it, and this is the same law over two real hives.
#[tokio::test]
async fn a_write_racing_a_membership_change_is_read_by_a_and_by_b() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");

    let third = crate::keyhive_driver::tests::world::peer().await;
    a.receive_keyhive_contact_card(&third.get_existing_contact_card().await)
        .await
        .expect("a takes the third party's card");
    let third_id = third.id().into();

    const KEYS: [&str; 6] = ["w0", "w1", "w2", "w3", "w4", "w5"];
    for (round, key) in KEYS.into_iter().enumerate() {
        let write = handle.with_document(move |tx| {
            tx.put(ROOT, key, "raced")?;
            Ok(())
        });
        // every other round the third party is removed again, so the epoch keeps moving
        let membership = async {
            if round % 2 == 0 {
                a.grant_doc_access(doc, third_id, Power::Read).await
            } else {
                a.revoke_doc_access(doc, third_id).await
            }
        };
        let (written, changed) = tokio::join!(write, membership);
        written.expect("a writes");
        changed.expect("a changes the membership");
    }

    for key in KEYS {
        // a reads its own writes: the author's reload opens them
        let own = tokio::time::timeout(
            Duration::from_secs(30),
            handle.with_document_read(move |doc| {
                doc.get(ROOT, key)
                    .expect("a read of a key")
                    .map(|(value, _)| value.into_string().expect("a string value"))
            }),
        )
        .await
        .expect("a reads its own write")
        .expect("a document read");
        assert_eq!(own.as_deref(), Some("raced"), "a lost its own write {key}");
        assert_eq!(read(b, &doc, key).await.as_deref(), Some("raced"));
    }

    drop(handle);
    pair.close().await;
}

/// `a` grants `b` each of `first_grants` in turn, `b` writes, `a` revokes `b`, `a` grants
/// `b` `regrant`, `b` writes again, and `a` revokes `b` again: both episodes must still show.
///
/// keyhive signs the re-grant as one delegation citing each revocation that reached `b`
/// (`Keyhive::add_member`), and the backend's verdict skips a revocation that a delegation to
/// the author cites, so the second revocations (whose watermark covers both writes, since `a` had
/// applied them when it revoked) are the only ones that judge the author. A revocation left
/// uncited would apply too, and the first revocations, which had not seen the second episode's
/// write, would withhold it.
async fn both_episodes_survive_a_second_revocation(first_grants: &[Power], regrant: Power) {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    handle
        .with_document(|tx| {
            tx.put(ROOT, "base", "a")?;
            Ok(())
        })
        .await
        .expect("a writes");
    for power in first_grants {
        a.grant_doc_access(doc, b.local_peer_id(), *power)
            .await
            .expect("a grants b");
    }
    assert_eq!(read(b, &doc, "base").await.as_deref(), Some("a"));
    let held = b
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("b holds it");

    held.with_document(|tx| {
        tx.put(ROOT, "first", "b")?;
        Ok(())
    })
    .await
    .expect("b writes under the first grant");
    assert_eq!(read(a, &doc, "first").await.as_deref(), Some("b"));
    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");

    a.grant_doc_access(doc, b.local_peer_id(), regrant)
        .await
        .expect("a grants b again");
    // b learns of the re-grant before it can write under it
    let written = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let tried = held
                .with_document(|tx| {
                    tx.put(ROOT, "second", "b")?;
                    Ok(())
                })
                .await;
            if tried.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(written.is_ok(), "b never wrote under the second grant");
    assert_eq!(read(a, &doc, "second").await.as_deref(), Some("b"));

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b again");
    // a judges the author again after the second revocation: give the audit and the rebuild
    // time to run, then both episodes must still show
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(read(a, &doc, "first").await.as_deref(), Some("b"));
    assert_eq!(read(a, &doc, "second").await.as_deref(), Some("b"));
    assert_eq!(read(a, &doc, "base").await.as_deref(), Some("a"));

    drop(held);
    drop(handle);
    pair.close().await;
}

/// The re-grant is the delegation the first revocation named, so it cites that revocation.
#[tokio::test]
async fn a_writer_revoked_regranted_and_revoked_again_keeps_its_second_episode() {
    both_episodes_survive_a_second_revocation(&[Power::Edit], Power::Edit).await;
}

/// The re-grant is at another power, so it is not the delegation the first revocation named and
/// the grant path cites by the revocation reaching the member, not by the delegation's bytes.
#[tokio::test]
async fn a_regrant_at_another_power_keeps_the_second_episode() {
    both_episodes_survive_a_second_revocation(&[Power::Edit], Power::Admin).await;
}

/// `b` is held through two delegations, so `a`'s revocation names both and cuts `b` twice. The
/// re-grant cites both, one delegation each, or the revocation it left uncited would still judge
/// `b`'s second episode.
#[tokio::test]
async fn a_regrant_after_a_revocation_through_two_delegations_keeps_the_second_episode() {
    both_episodes_survive_a_second_revocation(&[Power::Edit, Power::Admin], Power::Edit).await;
}
