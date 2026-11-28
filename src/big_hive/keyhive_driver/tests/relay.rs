//! What `Relay` standing is, in keyhive: the floor a serving-only identity is delegated at.
//! The claim the serving identities stand on is that a principal can hold `Relay` over a document
//! without joining its CGKA group, so it is never given a content key. Keyhive adds to a document's
//! CGKA group the individuals that are *readers* of it (`Power::Read` and above: `Keyhive::readers`
//! filters by `is_reader`), and a delegation below `Read` is not even reconciled
//! (`is_below_read_delegation`).

use keyline::power::Power;
use nonempty::nonempty;

use super::world::peer;
use crate::keyhive_driver::serving_card;

#[tokio::test]
async fn a_relay_holds_standing_over_a_document_without_joining_its_cgka_group() {
    let founder = peer().await;
    let doc = founder
        .generate_doc(vec![], nonempty![[0; 32]])
        .await
        .expect("the founder founds a document");

    // a serving-only identity: a signing key and a card, no keyhive secrets of its own
    let relay = serving_card(&[7; 32]).await;
    founder
        .receive_contact_card(&relay)
        .await
        .expect("the founder takes the card");
    let reader = peer().await;
    founder
        .receive_contact_card(&reader.get_existing_contact_card().await)
        .await
        .expect("the founder takes the reader's card");

    founder
        .add_member(relay.id(), doc, Power::Relay)
        .await
        .expect("the founder delegates Relay to the serving identity");
    founder
        .add_member(reader.id(), doc, Power::Read)
        .await
        .expect("the founder delegates Read to a reader");

    let document = founder
        .get_document(doc)
        .await
        .expect("the founder holds it");
    let members = document
        .cgka_members()
        .await
        .expect("the founder is in the group");
    assert!(
        !members.contains(&relay.id()),
        "a Relay is not a CGKA member, so no content key is ever derived for it"
    );
    assert!(
        members.contains(&reader.id()),
        "a Read is: the control that the group does grow for readers"
    );
    // yet it has standing: it is a member of the document in Keyline, which is what serves it
    let standing = document
        .transitive_members()
        .await
        .expect("the members are read");
    assert_eq!(standing.get(&relay.id().into()), Some(&Power::Relay));
}
