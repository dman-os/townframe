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
                    .read(move |doc| {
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "before", "the grant")?;
            Ok(())
        }))
        .await
        .expect("a writes");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    // a second write, after the grant: the key it is encrypted under is a later epoch
    handle
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "after", "the grant")?;
            Ok(())
        }))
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "first", "write")?;
            Ok(())
        }))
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "rotated", "write")?;
            Ok(())
        }))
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "granted", "write")?;
            Ok(())
        }))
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
    let part = big_automata_rpc_core::PartKey::new(&b.local_peer_id().to_bytes());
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "k", "v")?;
            Ok(())
        }))
        .await
        .expect("a writes");
    let (part_of_a, part_of_b) = (
        big_automata_rpc_core::PartKey::new(&a.local_peer_id().to_bytes()),
        big_automata_rpc_core::PartKey::new(&b.local_peer_id().to_bytes()),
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
        let write = handle.edit(crate::DocEdit::plain(move |tx| {
            tx.put(ROOT, key, "raced")?;
            Ok(())
        }));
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
            handle.read(move |doc| {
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

const EPISODE_KEYS: [&str; 3] = ["ep0", "ep1", "ep2"];

/// `a` runs one episode per entry of `episodes` against `b`: it grants `b` each power listed,
/// `b` writes `ep{i}` under the grant, and `a` revokes `b` (an Admin `revoke_member`, which
/// names every delegation to `b`, live or not). With `heal` set, `a` then grants `b` that power
/// once more. Returns whether `a` shows each `ep{i}` after the last revocation, and again after
/// the heal.
///
/// A grant after a revocation is signed by `Keyhive::unrevoked` when it is the identical
/// delegation, citing the revocation that cut it. The backend's verdict skips every revocation of
/// a delegation that a delegation to the same audience cites (Keyline README, "The `citation`
/// Field", rule 3: "When several revocations name the same delegation, any of them serves"), so
/// a heal answers the earlier revocations of that delegation, including the ones a later Admin
/// revocation re-issued. A revocation of a delegation no heal cites keeps cutting `b` at its own
/// watermark, which predates the later episodes.
async fn run_episodes(
    episodes: &[&[Power]],
    heal: &[Power],
    withheld_in_flight: bool,
) -> (Vec<bool>, Vec<bool>) {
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
        .edit(crate::DocEdit::plain(|tx| {
            tx.put(ROOT, "base", "a")?;
            Ok(())
        }))
        .await
        .expect("a writes");
    let mut held = None;
    for (episode, powers) in episodes.iter().enumerate() {
        for power in *powers {
            a.grant_doc_access(doc, b.local_peer_id(), *power)
                .await
                .expect("a grants b");
        }
        if episode == 0 {
            assert_eq!(read(b, &doc, "base").await.as_deref(), Some("a"));
            held = Some(
                b.get_doc(&doc)
                    .await
                    .unwrap()
                    .into_ready(doc)
                    .expect("b holds it"),
            );
        }
        let held = held.as_ref().expect("b holds the document");
        let key = EPISODE_KEYS[episode];
        // b learns of a re-grant before it can write under it
        let written = tokio::time::timeout(Duration::from_secs(30), async move {
            loop {
                let tried = held
                    .edit(crate::DocEdit::plain(move |tx| {
                        tx.put(ROOT, key, "b")?;
                        Ok(())
                    }))
                    .await;
                if tried.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(written.is_ok(), "b never wrote under grant {episode}");
        if withheld_in_flight {
            // a withholds it already (an uncited revocation of an earlier delegation reaches b), so
            // give the write time to arrive instead of waiting to read it
            tokio::time::sleep(Duration::from_millis(500)).await;
        } else {
            assert_eq!(read(a, &doc, key).await.as_deref(), Some("b"));
        }
        a.revoke_doc_access(doc, b.local_peer_id())
            .await
            .expect("a revokes b");
    }
    // a judges the author again after each revocation: give the audit and the rebuild time to
    // run before reading
    let count = episodes.len();
    let shown = async |pair: &Pair| {
        tokio::time::sleep(Duration::from_millis(500)).await;
        // one look: a withheld write is absent, and waiting for it would only time out
        let held = match pair
            .a
            .get_doc(&doc)
            .await
            .expect("the hive is not draining")
        {
            crate::DocLookup::Ready(handle) => handle,
            _ => panic!("a lost its own document"),
        };
        let seen = held
            .read(move |doc| {
                EPISODE_KEYS
                    .into_iter()
                    .take(count)
                    .map(|key| doc.get(ROOT, key).expect("a read of a key").is_some())
                    .collect::<Vec<_>>()
            })
            .await
            .expect("a reads its own document");
        assert_eq!(read(&pair.a, &doc, "base").await.as_deref(), Some("a"));
        seen
    };
    let revoked = shown(&pair).await;
    let healed = if heal.is_empty() {
        Vec::new()
    } else {
        for power in heal {
            a.grant_doc_access(doc, b.local_peer_id(), *power)
                .await
                .expect("a heals b");
        }
        shown(&pair).await
    };

    drop(held);
    drop(handle);
    pair.close().await;
    (revoked, healed)
}

/// The case rule 3 is for. Each heal cites a revocation of the newest delegation (keyhive's grant
/// path follows the chain of heals, whichever revocation of the first delegation sorts first by
/// digest), and the Admin revocation after it re-revokes the first delegation too: a revocation
/// of the first delegation whose watermark predates the later episodes. Rule 3 makes the first
/// heal answer it, so every episode is kept, the third included.
#[tokio::test]
async fn a_writer_revoked_and_healed_twice_keeps_every_episode() {
    let (revoked, _) = run_episodes(
        &[&[Power::Edit], &[Power::Edit], &[Power::Edit]],
        &[],
        false,
    )
    .await;
    assert_eq!(revoked, [true; 3]);
}

/// Documented residual, fail-closed. The re-grant is at another power, so it is not a heal of
/// the delegation the first revocation named: that revocation stays uncited and reaches `b` at
/// its old watermark, which predates the second episode, so `a` withholds it (and, never having
/// had it, cannot cover it in the second revocation's watermark). Writes are withheld, not lost:
/// a later heal at each power that cut `b` answers every revocation and the episode returns.
#[tokio::test]
async fn a_regrant_at_another_power_withholds_the_second_episode_until_a_heal() {
    let (revoked, healed) = run_episodes(
        &[&[Power::Edit], &[Power::Admin]],
        &[Power::Edit, Power::Admin],
        true,
    )
    .await;
    assert_eq!(revoked, [true, false]);
    assert_eq!(healed, [true, true]);
}

/// Documented residual, fail-closed. `b` is held through two delegations, so `a`'s revocation
/// names both and cuts `b` twice; the re-grant heals one of them and the other's revocation stays
/// uncited at its old watermark, so `a` withholds the second episode. A later heal at both powers
/// answers every revocation and re-admits it.
#[tokio::test]
async fn a_revocation_through_two_delegations_withholds_the_second_episode_until_a_heal() {
    let (revoked, healed) = run_episodes(
        &[&[Power::Edit, Power::Admin], &[Power::Edit]],
        &[Power::Edit, Power::Admin],
        true,
    )
    .await;
    assert_eq!(revoked, [true, false]);
    assert_eq!(healed, [true, true]);
}
