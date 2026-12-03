//! The end signal of a [`Connection`](crate::Connection): `ended()` resolves once, when the hive's
//! session for that connection is over, whatever the cause, and `is_closed()` says so without
//! waiting. The causes are the ones a node tears a session down for: the transport failing, the
//! hive dropping the session while the transport stays up (what the QUIC connection of an iroh
//! embedder cannot tell, and which the hive leaves up), a replacement by the embedder, a close,
//! and the node stopping.

use super::super::nodes::Node;
use super::super::nodes::link_over;
use super::super::nodes::until;
use super::super::rounds::Cuttable;
use crate::Ended;

/// The transport failing ends the session of the connection on both sides, with the transport's
/// own account, and `is_closed` follows `ended`.
#[tokio::test]
async fn facade_end_a_failed_transport_ends_the_connection_with_its_account() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = Cuttable::pair();
    let (dialed, accepted) = link_over(&a, &b, ours.clone(), theirs.clone()).await;
    assert!(!dialed.is_closed() && !accepted.is_closed());

    ours.cut();
    theirs.cut();
    for connection in [&dialed, &accepted] {
        assert!(
            matches!(connection.ended().await, Ended::Transport(_)),
            "the transport was cut"
        );
        assert!(connection.is_closed());
    }
    assert!(!a.node().has_session(b.local_peer_id()));
    a.shutdown().await;
    b.shutdown().await;
}

/// The hive dropping a session whose transport stays up ends the connection, and says that it was
/// the session. Subduction does this for a handler's failure (the node is told by
/// `on_peer_disconnect`, [`ServingNode::drop_session`] tells it the same), and leaves the
/// transport to its owner: the transport is up when `ended` resolves, which is the case the QUIC
/// connection of an iroh embedder never reports.
#[tokio::test]
async fn facade_end_a_session_the_hive_drops_with_its_transport_up_ends_the_connection() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = Cuttable::pair();
    let (dialed, accepted) = link_over(&a, &b, ours.clone(), theirs.clone()).await;
    assert!(!dialed.is_closed());

    a.node().drop_session(b.local_peer_id()).await;
    assert_eq!(dialed.ended().await, Ended::SessionDropped);
    assert!(dialed.is_closed());
    // the hive closes no transport on its own account: that is the embedder's, on `ended`
    assert!(!ours.is_cut(), "the hive left the transport up");
    assert!(!a.node().has_session(b.local_peer_id()));
    // (the test wire cuts one end only, so the peer's connection is not told: `accepted` stands)
    assert!(!accepted.is_closed());
    a.shutdown().await;
    b.shutdown().await;
}

/// The same drop through subduction's own path: a frame the node cannot decode drops the session,
/// and the connection ends as the session, whatever becomes of the transport after.
#[tokio::test]
async fn facade_end_a_frame_subduction_cannot_decode_ends_the_connection_as_a_dropped_session() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = Cuttable::pair();
    let (dialed, _) = link_over(&a, &b, ours, theirs.clone()).await;

    use subduction_core::transport::Transport as _;
    theirs
        .send_bytes(&[0xff; 32])
        .await
        .expect("the wire is up");
    assert_eq!(dialed.ended().await, Ended::SessionDropped);
    assert!(!a.node().has_session(b.local_peer_id()));
    a.shutdown().await;
    b.shutdown().await;
}

/// A newer connection of the peer ends no other: both stand, a close ends exactly the connection
/// it names (the session stays on the other), and a second close is no second end.
#[tokio::test]
async fn facade_end_a_newer_connection_ends_no_other_and_a_close_ends_only_its_own() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = Cuttable::pair();
    let (first, _) = link_over(&a, &b, ours.clone(), theirs.clone()).await;
    let (ours2, theirs2) = Cuttable::pair();
    let (second, _) = link_over(&a, &b, ours2.clone(), theirs2.clone()).await;
    assert_ne!(first, second);
    assert_eq!(first, first.clone());
    assert!(!first.is_closed() && !second.is_closed());
    assert!(!ours.is_cut() && !ours2.is_cut());

    a.node().close_connection(&first).await;
    assert_eq!(first.ended().await, Ended::Closed);
    assert!(!second.is_closed(), "the other connection stands");
    assert!(a.node().has_session(b.local_peer_id()));

    // a second close is no second end, and leaves the one that stands
    a.node().close_connection(&first).await;
    assert_eq!(first.ended().await, Ended::Closed);
    assert!(!second.is_closed());

    a.node().close_connection(&second).await;
    assert_eq!(second.ended().await, Ended::Closed);
    // the wire of a test cuts one end only: the peer's ends of the two closed connections go too
    theirs.cut();
    theirs2.cut();
    let (ours, theirs) = Cuttable::pair();
    let (second, _) = link_over(&a, &b, ours, theirs).await;
    // the node stopping ends what still stands, for whoever holds the connection
    let a_id = a.local_peer_id();
    a.shutdown().await;
    until("b learns the peer left", async || {
        !b.node().has_session(a_id)
    })
    .await;
    assert_eq!(second.ended().await, Ended::Shutdown);
    b.shutdown().await;
}

/// Two nodes dial each other at once. Each node sees the two connections finish in an order of its
/// own, so a rule that ended "the older" at the arrival of a newer one would have each side close
/// the connection the other kept, and the pair would be left with no session. No connection is
/// ended by another's arrival: both stand on both sides, the pair keeps its session, and closing
/// either of the two leaves the other as the session.
#[tokio::test]
async fn facade_end_a_simultaneous_dial_leaves_both_sides_a_session() {
    use super::super::nodes::Client;
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    super::super::nodes::introduce(&a, &b).await;
    let (a_out, b_in) = Cuttable::pair();
    let (b_out, a_in) = Cuttable::pair();
    let rpc_ab = || Client::to(b.node(), a.local_peer_id());
    let rpc_ba = || Client::to(a.node(), b.local_peer_id());
    let (a_dialed, b_accepted, b_dialed, a_accepted) = tokio::join!(
        a.node().connect(a_out.clone(), rpc_ab(), b.local_peer_id()),
        b.node()
            .accept(b.node().admit().unwrap(), b_in.clone(), rpc_ba()),
        b.node().connect(b_out.clone(), rpc_ba(), a.local_peer_id()),
        a.node()
            .accept(a.node().admit().unwrap(), a_in.clone(), rpc_ab()),
    );
    let [a_dialed, b_accepted, b_dialed, a_accepted] =
        [a_dialed, b_accepted, b_dialed, a_accepted].map(|made| made.expect("a handshake holds"));
    // let any end the arrivals caused reach the hives
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    for connection in [&a_dialed, &b_accepted, &b_dialed, &a_accepted] {
        assert!(!connection.is_closed(), "a newer connection ended another");
    }
    assert!(!a_out.is_cut() && !b_out.is_cut() && !a_in.is_cut() && !b_in.is_cut());
    assert!(a.node().has_session(b.local_peer_id()));
    assert!(b.node().has_session(a.local_peer_id()));

    // closing one of the pair's two connections, at both ends, leaves the other
    a.node().close_connection(&a_dialed).await;
    b.node().close_connection(&b_accepted).await;
    assert!(a.node().has_session(b.local_peer_id()));
    assert!(b.node().has_session(a.local_peer_id()));
    assert!(!b_dialed.is_closed() && !a_accepted.is_closed());
    a.shutdown().await;
    b.shutdown().await;
}

/// `replace(old, new)` makes `new` the peer's current connection and ends `old` with `Replaced`,
/// and leaves `old`'s transport up: the hive closes nothing, and the caller does. The peer keeps
/// its session throughout, over three connections and whichever of them is current: replacing
/// the newest by the oldest moves the session to the oldest, and a sync over it still lands.
#[tokio::test]
async fn facade_end_a_replaced_connection_ends_with_its_reason_and_the_peer_keeps_a_session() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (c1_out, c1_in) = Cuttable::pair();
    let (c2_out, c2_in) = Cuttable::pair();
    let (c3_out, c3_in) = Cuttable::pair();
    let (first, _) = link_over(&a, &b, c1_out.clone(), c1_in.clone()).await;
    let (second, _) = link_over(&a, &b, c2_out.clone(), c2_in.clone()).await;
    let (third, _) = link_over(&a, &b, c3_out.clone(), c3_in.clone()).await;
    let peer = b.local_peer_id();
    assert_eq!(
        a.node().connections(peer).await,
        [first.clone(), second.clone(), third.clone()],
        "the current connection is the last"
    );

    // the newest is replaced by the oldest: the oldest becomes current
    a.node().replace(&third, &first).await.expect("both stand");
    assert_eq!(third.ended().await, Ended::Replaced);
    assert!(third.is_closed() && !first.is_closed() && !second.is_closed());
    assert_eq!(
        a.node().connections(peer).await,
        [second.clone(), first.clone()],
        "the replacement is current, and the others stay as they were"
    );
    assert!(a.node().has_session(peer));
    // the hive closed no transport for it
    assert!(
        !c3_out.is_cut(),
        "the replaced connection's transport is the caller's"
    );
    a.node()
        .sync_keyhive_with_peer(peer)
        .await
        .expect("the peer is connected over the replacement");

    // the caller closes the replaced transport: nothing more ends, and the peer stays
    c3_out.cut();
    c3_in.cut();
    a.node().settled().await;
    assert_eq!(
        third.ended().await,
        Ended::Replaced,
        "a connection ends once"
    );
    assert!(a.node().has_session(peer));
    a.node()
        .sync_keyhive_with_peer(peer)
        .await
        .expect("the peer is still connected");

    // the current one ends by its own transport: the survivor is the newest that remains
    c1_out.cut();
    c1_in.cut();
    assert!(matches!(first.ended().await, Ended::Transport(_)));
    assert_eq!(
        a.node().connections(peer).await,
        std::slice::from_ref(&second)
    );
    a.node()
        .sync_keyhive_with_peer(peer)
        .await
        .expect("the survivor carries the peer");

    // a connection that is over cannot take part in a replacement
    assert_eq!(
        a.node().replace(&first, &second).await,
        Err(crate::facade::ReplaceError)
    );
    assert_eq!(
        a.node().replace(&second, &third).await,
        Err(crate::facade::ReplaceError)
    );
    assert!(!second.is_closed());
    a.shutdown().await;
    b.shutdown().await;
}
