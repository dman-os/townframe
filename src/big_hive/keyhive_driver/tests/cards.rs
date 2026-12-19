//! A peer's contact card is taken in a locked operation: what keyhive learns of the individual is
//! durable when the call returns, so a restart still knows the peer.

use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::MembershipError;

const SOURCE: u64 = 7;

#[tokio::test]
async fn a_peer_we_hold_no_card_of_cannot_be_added_and_the_card_makes_it_possible_durably() {
    let mut world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let card = third.get_existing_contact_card().await;
    let add = Membership::Add {
        who: third.id().into(),
        resource: MemberedId::DocumentId(doc),
        can: Power::Read,
    };
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        assert_eq!(
            handle.membership(add).await,
            Err(MembershipError::Refused),
            "keyhive does not know the individual"
        );
        handle.receive_contact_card(1, &card).await.unwrap();
        // a repeated card is the same prekey operation
        handle.receive_contact_card(1, &card).await.unwrap();
    })
    .await;
    // a new instance, as after a restart, finds the card in the store
    world.restart().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.membership(add).await.unwrap();
    })
    .await;
}
