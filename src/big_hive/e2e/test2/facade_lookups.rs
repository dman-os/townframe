//! The facade's two lookups, between two hives that learned of each other over a real link:
//! [`BigHive::known_as`] and [`BigHive::members_of`] replace the raw keyhive handle that
//! cabinet and node reached through. Each is asked of both hives, because what a hive knows is
//! what it has learned, not what the other holds.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::nodes::Node;
use super::super::nodes::link;
use super::shared;
use super::until_power;
use crate::Known;
use crate::Reach;

/// A card makes an agent known to both hives; a document is known where it is held, and to a
/// peer once it holds it; a group is known where it was founded; a forged id is nothing.
#[tokio::test]
async fn facade_known_as_tells_agents_groups_and_documents_apart_on_each_hive() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    assert_eq!(a.known_as(b.local_peer_id()).await, Some(Known::Agent));
    assert_eq!(b.known_as(a.local_peer_id()).await, Some(Known::Agent));

    let doc = a.create_doc().await.unwrap();
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    assert_eq!(a.known_as(doc.into()).await, Some(Known::Document));
    assert_eq!(
        a.known_as(group.into()).await,
        Some(Known::Delegated),
        "a subject with no CGKA operation is not guessed to be a group"
    );
    assert_eq!(
        b.known_as(doc.into()).await,
        None,
        "b was told of nothing yet"
    );
    assert_eq!(b.known_as(group.into()).await, None);

    let forged = Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[77; 32]));
    assert_eq!(a.known_as(forged).await, None);
    assert_eq!(b.known_as(forged).await, None);

    let shared_doc = shared(&a, &b, Power::Edit, "known").await;
    assert_eq!(b.known_as(shared_doc.into()).await, Some(Known::Document));
    a.shutdown().await;
    b.shutdown().await;
}

/// A document founded under a group lists the group directly and its members only flattened, on
/// the founder's hive and, once it learned the grants, on the member's.
#[tokio::test]
async fn facade_members_of_separates_direct_audiences_from_flattened_members() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    let doc = a.create_doc_with_parents(vec![group.into()]).await.unwrap();
    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;

    let (group, doc) = (Identifier::from(group), Identifier::from(doc));
    let ids =
        |members: &BTreeMap<Identifier, Power>| members.keys().copied().collect::<BTreeSet<_>>();
    for (name, node) in [("a", &a), ("b", &b)] {
        let direct = node
            .members_of(&[doc], Reach::Direct)
            .await
            .remove(&doc)
            .unwrap();
        assert!(
            ids(&direct).contains(&group),
            "{name}: the group the document was founded under is a direct audience"
        );
        assert!(
            !ids(&direct).contains(&b.local_peer_id()),
            "{name}: b reaches the document only through the group"
        );
        let flattened = node
            .members_of(&[doc], Reach::Flattened)
            .await
            .remove(&doc)
            .unwrap();
        assert!(
            ids(&flattened).is_superset(&BTreeSet::from([group, b.local_peer_id()])),
            "{name}: the flattened members hold the group and its member"
        );
        assert_eq!(
            flattened.get(&b.local_peer_id()).copied(),
            Some(Power::Read),
            "{name}: b reads"
        );
    }
    // the answer is keyed by the resource asked about
    let both = a.members_of(&[group, doc], Reach::Direct).await;
    assert_eq!(
        both.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([group, doc])
    );
    assert_eq!(
        both[&doc],
        a.members_of(&[doc], Reach::Direct)
            .await
            .remove(&doc)
            .unwrap()
    );
    a.shutdown().await;
    b.shutdown().await;
}
