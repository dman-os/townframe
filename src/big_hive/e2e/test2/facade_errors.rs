//! The facade's error story, one test per class of public call: the shared leaves
//! (`Draining`, `Disconnected`, `KeyUnavailable`) have one name wherever they arise, a refusal
//! never reads as a disconnect, and a call that cannot be refused by a peer does not offer the
//! variant. What each call can answer is its signature; these tests pin that the answers are the
//! right ones for the conditions that produce them.

use ed25519_dalek::SigningKey;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use subduction_core::connection::test_utils::ChannelTransport;

use super::super::hub_keyhive::TestEmbedder;
use super::super::nodes::Acting;
use super::super::nodes::Node;
use super::super::nodes::link_over;
use super::write;
use crate::CreateError;
use crate::KeyUnavailable;
use crate::MembershipError;
use crate::NewDoc;
use crate::SyncDocError;
use crate::SyncKeyhiveError;

fn forged(seed: u8) -> Identifier {
    Identifier::from(&SigningKey::from_bytes(&[seed; 32]))
}

/// Membership calls (grant, revoke, groups, cards) and a founding answer a refusal as
/// `Refused`, which is not `Draining`, and a refused operation leaves nothing behind.
#[tokio::test]
async fn facade_errors_a_refused_membership_change_or_founding_is_refused_not_draining() {
    let a = Node::open(1).await;
    let unknown_doc = DocumentId::from(forged(90));
    assert_eq!(
        a.grant_doc_access(unknown_doc, forged(91), Power::Read)
            .await,
        Err(MembershipError::Refused),
        "a grant over a document no keyhive of ours holds"
    );
    assert_eq!(
        a.revoke_doc_access(unknown_doc, forged(91)).await,
        Err(MembershipError::Refused)
    );
    assert_eq!(
        a.add_member_to_group(forged(91), forged(92).into(), Power::Read)
            .await,
        Err(MembershipError::Refused),
        "a group no keyhive of ours holds"
    );
    assert_eq!(
        a.create_doc_with_parents(vec![forged(93)]).await,
        Err(CreateError::Refused),
        "a founding under a parent nobody knows"
    );
    assert!(
        a.doc_ids().is_empty(),
        "a refused founding leaves no document"
    );
    a.shutdown().await;
}

/// A pull the peer or our own policy refuses is a refusal (`Policy`, `Unauthorized`,
/// `NotFound`), and so is distinct from `Disconnected`, which is what the same call answers once
/// the connection is closed: the caller retries the second and not the first.
#[tokio::test]
async fn facade_errors_a_refused_pull_is_not_a_disconnect_and_a_closed_link_is() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let (ours, theirs) = ChannelTransport::pair();
    let (_, b_side) = link_over(&a, &b, ours, theirs).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "withheld").await;

    let refused = b
        .node()
        .sync_doc_with_peer(doc, a.local_peer_id())
        .await
        .expect_err("b holds no standing over the document");
    assert!(
        matches!(
            refused,
            SyncDocError::Policy { .. } | SyncDocError::Unauthorized | SyncDocError::NotFound
        ),
        "a refusal while connected: {refused:?}"
    );

    b.node().close_connection(&b_side).await;
    let gone = b
        .node()
        .sync_doc_with_peer(doc, a.local_peer_id())
        .await
        .expect_err("b is not connected to a");
    assert!(matches!(gone, SyncDocError::Disconnected), "{gone:?}");
    a.shutdown().await;
    b.shutdown().await;
}

/// A keyhive round with a peer never connected and with one whose connection was closed answer
/// the same `Disconnected`: the old `NotConnected` and `Lost` were one condition to the caller.
#[tokio::test]
async fn facade_errors_a_keyhive_round_with_no_connection_is_disconnected_whichever_way_it_went() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    assert_eq!(
        b.node()
            .sync_keyhive_with_peer(a.local_peer_id())
            .await
            .expect_err("never connected"),
        SyncKeyhiveError::Disconnected
    );
    let (ours, theirs) = ChannelTransport::pair();
    let (_, b_side) = link_over(&a, &b, ours, theirs).await;
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("connected, a round completes");
    b.node().close_connection(&b_side).await;
    assert_eq!(
        b.node()
            .sync_keyhive_with_peer(a.local_peer_id())
            .await
            .expect_err("closed"),
        SyncKeyhiveError::Disconnected
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// Registering an individual the embedder holds no key for is `KeyUnavailable`, which writes
/// nothing: the hive does not list it and acting as it is still a programming error.
#[tokio::test]
async fn facade_errors_an_individual_without_keys_is_key_unavailable_and_not_registered() {
    let embedder = TestEmbedder::new().await;
    let acting = Acting::open(&embedder, 1).await;
    let keyless = IndividualId::from(forged(94));
    assert_eq!(
        acting.register_individual(keyless).await,
        Err(KeyUnavailable)
    );
    assert_eq!(acting.individuals(), vec![acting.me]);
    assert!(
        acting.create_doc_from(NewDoc::default()).await.is_ok(),
        "the registered individual still acts"
    );
    acting.shutdown().await;
}
