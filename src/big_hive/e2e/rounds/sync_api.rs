//! The caller-driven sync of the facade ([`BigHive::sync_doc_with_peer`],
//! [`BigHive::sync_keyhive_with_peer`], and the wrappers on a [`ServingNode`]): two hives opened the
//! production way and driven through the public API only. The old tests they replace are
//! `big_repo/test2`'s tier 5 and tier 9 (a sync on a closed connection, duplicate concurrent
//! syncs, the receipt after the round's apply). What none of them does is wait for a public
//! condition: each call returns only when what it promises holds, so each test reads straight
//! after it.

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyline::power::Power;
use subduction_core::connection::test_utils::ChannelTransport;

use super::Cuttable;
use super::Pair;
use crate::SyncDocError;
use crate::SyncDocReceipt;
use crate::SyncKeyhiveError;
use crate::e2e::nodes::Acting;
use crate::e2e::nodes::Client;

/// What `b` reads of `doc`'s `key` **now**, without waiting for anything.
async fn read_now(
    hive: &Acting,
    doc: &keyhive_core::principal::document::id::DocumentId,
    key: &'static str,
) -> Option<String> {
    let crate::DocLookup::Ready(handle) = hive.get_doc(doc).await.expect("not draining") else {
        panic!("the hive holds the document");
    };
    handle
        .with_document_read(move |doc| {
            doc.get(ROOT, key)
                .expect("a read of a key")
                .map(|(value, _)| value.into_string().expect("a string value"))
        })
        .await
        .expect("the document reads")
}

/// A document of `a` with `key = value` written and `b` granted read, committed on `a` (nothing
/// has crossed to `b` yet unless the pair is connected).
async fn a_document_granted_to_b(
    pair: &Pair,
    key: &'static str,
    value: &'static str,
) -> keyhive_core::principal::document::id::DocumentId {
    let (a, b) = (&pair.a, &pair.b);
    let doc = a.create_doc().await.expect("a founds a document");
    let handle = a
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("a holds it");
    handle
        .with_document(move |tx| {
            tx.put(ROOT, key, value)?;
            Ok(())
        })
        .await
        .expect("a writes");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    doc
}

/// The receipt of a sync is `Applied` only once the Document applied the content: `b` reads it
/// straight after the call, with no wait of its own. (Missed before: the hive had no
/// caller-driven sync at all, so every test polled a public condition.)
#[tokio::test]
async fn a_sync_returns_applied_only_when_the_document_reads_what_the_peer_wrote() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let doc = a_document_granted_to_b(&pair, "k", "v").await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    // the keyhive first: b's Keyline must know the grant before its policy lets the pull out
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    let receipt = b
        .node()
        .sync_doc_with_peer(doc, a.local_peer_id())
        .await
        .expect("b syncs the document");
    assert_eq!(receipt, SyncDocReceipt::Applied);
    assert_eq!(
        read_now(b, &doc, "k").await.as_deref(),
        Some("v"),
        "applied means the document reads it now"
    );

    pair.close().await;
}

/// Two syncs of one document at once from one peer both complete and agree (old
/// `tier9_duplicate_concurrent_sync_converges`): the pulls overlap, which is safe and unserialized.
#[tokio::test]
async fn duplicate_concurrent_syncs_of_one_document_both_complete_and_converge() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let doc = a_document_granted_to_b(&pair, "k", "v").await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");

    let (first, second, third) = tokio::join!(
        b.node().sync_doc_with_peer(doc, a.local_peer_id()),
        b.node().sync_doc_with_peer(doc, a.local_peer_id()),
        b.node().sync_doc_with_peer(doc, a.local_peer_id()),
    );
    for receipt in [first, second, third] {
        assert_eq!(receipt.expect("a sync completes"), SyncDocReceipt::Applied);
    }
    assert_eq!(read_now(b, &doc, "k").await.as_deref(), Some("v"));

    pair.close().await;
}

/// A sync with a peer the acting individual is not connected to says so at once, for either kind
/// (the old `is_closed` gate, `big_repo/lib.rs:1407`): no hang, no pretence.
#[tokio::test]
async fn a_sync_with_a_peer_that_is_not_connected_fails_at_once() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let doc = a_document_granted_to_b(&pair, "k", "v").await;

    let error = b
        .node()
        .sync_doc_with_peer(doc, a.local_peer_id())
        .await
        .expect_err("b is not connected to a");
    assert!(matches!(error, SyncDocError::Disconnected), "{error:?}");
    assert_eq!(
        b.node()
            .sync_keyhive_with_peer(a.local_peer_id())
            .await
            .expect_err("b is not connected to a"),
        SyncKeyhiveError::NotConnected
    );

    pair.close().await;
}

/// `sync_keyhive_with_peer` returns once the peer's events are ingested durably: `b` holds every
/// event `a` would send it **at once**, where the tests that wait for a round poll for that (the
/// Hub's rounds are `rounds.rs`'s subject, this call is the caller's way to know).
#[tokio::test]
async fn a_keyhive_sync_returns_when_the_peers_events_have_landed() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let doc = a.create_doc().await.expect("a founds a document");
    let held_before = b.keyhive_events_for(b.local_peer_id()).await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    let owed = a.keyhive_events_for(b.local_peer_id()).await;
    assert!(
        !owed.is_subset(&held_before),
        "the grant is news to b: a holds events b does not"
    );

    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    assert!(
        owed.is_subset(&b.keyhive_events_for(b.local_peer_id()).await),
        "the call returned before the events landed"
    );

    pair.close().await;
}

/// One more connection between the pair, over a transport of its own, with the connection handles.
async fn dial(pair: &Pair) -> (crate::Connection, crate::Connection) {
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = ChannelTransport::pair();
    let (dialed, accepted) = tokio::join!(
        a.node().connect(
            ours,
            Client::to(b.node(), a.local_peer_id()),
            b.local_peer_id()
        ),
        b.node()
            .accept(theirs, Client::to(a.node(), b.local_peer_id()))
    );
    (dialed.expect("a dials b"), accepted.expect("b accepts"))
}

/// A connect whose caller drops it after the node's loop was asked to make the connection, and
/// before the answer: the loop makes it whole (a connection is never half made, as it was when
/// the registration was a lock the dropped future held) and, with nobody to hold it, closes it.
/// The old runtime's hub loop made and ended connections the same way, one event at a time
/// (`ConnEstablished` and `close_connection_async`, `big_repo/runtime2/hub.rs:1702`).
#[tokio::test]
async fn a_connect_dropped_while_the_node_makes_it_leaves_no_connection() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let (ours, theirs) = Cuttable::pair();
    let mut connect = Some(Box::pin(a.node().connect(
        ours.clone(),
        Client::to(b.node(), a.local_peer_id()),
        b.local_peer_id(),
    )));
    // Polled by hand and dropped in the very poll that asks the node's loop, which runs only
    // when this task yields (the runtime is single-threaded), so the loop finds nobody waiting.
    let dropped = std::future::poll_fn(|cx| {
        let pending = connect.as_mut().expect("dropped once");
        assert!(
            pending.as_mut().poll(cx).is_pending(),
            "the connect cannot answer before the loop runs"
        );
        if a.node().commands_queued() > 0 {
            connect = None;
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    });
    let ((), accepted) = tokio::join!(
        dropped,
        b.node()
            .accept(theirs, Client::to(a.node(), b.local_peer_id()))
    );
    accepted.expect("b accepts the peer that dialed");
    // every command sent before this is applied, the connect's among them
    a.node().settled().await;

    assert!(
        !a.node().has_session(b.local_peer_id()),
        "nobody holds the connection, so the node ended it"
    );
    assert!(
        ours.is_cut(),
        "the node made the connection and then disconnected its transport"
    );

    drop(connect);
    pair.close().await;
}

/// A peer's second connection that lands before the first one's end is reported **replaces** it
/// (old `tier5_conn_two_live_conns_same_peer_both_sync` and
/// `tier5_conn_stop_of_superseded_conn_keeps_replacement_alive`, `big_repo/test2/conn_lifecycle.rs`):
/// it used to panic ("a peer has one session at a time", "a peer has one connection at a time").
/// Closing the replaced connection leaves the replacement, and closing the current one, with no
/// other left, takes the peer down at once.
#[tokio::test]
async fn a_reconnect_that_lands_before_the_old_connection_ends_replaces_it() {
    let pair = Pair::open().await;
    let (a, b) = (&pair.a, &pair.b);
    let doc = a_document_granted_to_b(&pair, "k", "v").await;
    let (first_a, first_b) = dial(&pair).await;
    // the second connection while the first is up: the old end has not been reported
    let (second_a, second_b) = dial(&pair).await;

    // both ends serve over the replacement
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a over the second connection");
    assert_eq!(
        b.node()
            .sync_doc_with_peer(doc, a.local_peer_id())
            .await
            .expect("b syncs over the second connection"),
        SyncDocReceipt::Applied
    );

    // closing the replaced connection (on both sides) leaves the replacement alone
    a.node().close_connection(&first_a).await;
    b.node().close_connection(&first_b).await;
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("the replacement survived the end of the first connection");
    assert!(
        b.node().has_session(a.local_peer_id()),
        "the peer is still connected"
    );

    // closing the current one takes the peer down before the call returns
    b.node().close_connection(&second_b).await;
    assert_eq!(
        b.node()
            .sync_keyhive_with_peer(a.local_peer_id())
            .await
            .expect_err("b has no connection left to a"),
        SyncKeyhiveError::NotConnected
    );
    assert!(!b.node().has_session(a.local_peer_id()));
    // (closing it again is no second end)
    b.node().close_connection(&second_b).await;
    a.node().close_connection(&second_a).await;

    pair.close().await;
}
