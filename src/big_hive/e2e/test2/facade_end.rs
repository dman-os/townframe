//! The end signal of a [`Connection`](crate::Connection): `ended()` resolves once, when the hive's
//! session for that connection is over, whatever the cause, and `is_closed()` says so without
//! waiting. The causes are the ones a node tears a session down for: the transport failing, the
//! hive dropping the session while the transport stays up (what the QUIC connection of an iroh
//! embedder cannot tell), a close, and the node stopping.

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
    // the hive closed the transport it was left holding: no zombie link
    assert!(ours.is_cut(), "the transport follows the dropped session");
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

/// A connection that a newer one of the peer replaces ends as `Replaced`, with its transport
/// closed, and the newer one stands; a close ends exactly the connection it names, and a second
/// close is no second end.
#[tokio::test]
async fn facade_end_a_replaced_connection_ends_and_the_one_that_replaced_it_stands() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = Cuttable::pair();
    let (first, _) = link_over(&a, &b, ours.clone(), theirs).await;
    let (ours2, theirs) = Cuttable::pair();
    let (second, _) = link_over(&a, &b, ours2.clone(), theirs).await;
    assert_ne!(first, second);
    assert_eq!(first, first.clone());

    // Both ends replace the old connection and close its transport, so this side learns it
    // either from its own replacement or, if the peer's close lands first, from the transport.
    let why = first.ended().await;
    assert!(
        matches!(why, Ended::Replaced | Ended::Transport(_)),
        "{why:?}"
    );
    assert!(ours.is_cut(), "the replaced connection's transport closed");
    assert!(
        !second.is_closed(),
        "the connection that replaced it stands"
    );
    assert!(!ours2.is_cut());
    assert!(a.node().has_session(b.local_peer_id()));

    // closing the ended one is no second end, and leaves the one that stands
    a.node().close_connection(&first).await;
    assert_eq!(first.ended().await, why);
    assert!(!second.is_closed());

    a.node().close_connection(&second).await;
    assert_eq!(second.ended().await, Ended::Closed);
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
