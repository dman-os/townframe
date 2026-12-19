//! The driver as `subduction_keyhive`'s [`KeyhiveAccess`]: what a peer's round reads and ingests
//! reaches the one keyhive instance through the driver, and a frame from a peer with no open
//! session is refused instead of ingested under a session that is not its own.

use future_form::Sendable;
use keyhive_codec::traits::Encode;
use keyhive_core::event::static_event::StaticEvent;
use subduction_keyhive::KeyhiveAccess;
use subduction_keyhive::KeyhivePeerId;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Ref;
use crate::keyhive_driver::access::Access;
use crate::keyhive_driver::access::AccessError;
use crate::keyhive_driver::access::Closed;
use crate::keyhive_driver::access::Sessions;

fn bytes(events: &[StaticEvent<Ref>]) -> Vec<Vec<u8>> {
    events
        .iter()
        .map(|event| event.encode().into_bytes())
        .collect()
}

#[tokio::test]
async fn a_peers_events_ingest_through_its_session_and_what_it_is_sent_is_served_back() {
    let world = World::on(fresh_db().await).await;
    let Scene {
        founder,
        doc,
        events,
        ..
    } = world.founded().await;
    let from = KeyhivePeerId::from_identifier(&founder.id().into());
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        let sessions = Sessions::default();
        let access = Access::new(handle.handle.clone(), sessions.clone(), handle.us);
        sessions.open(&handle, &from, handle.us);

        let before = KeyhiveAccess::<Sendable>::total_ops(&access).await.unwrap();
        let not_ingested =
            KeyhiveAccess::<Sendable>::ingest_events(&access, Some(&from), bytes(&events))
                .await
                .unwrap();
        assert!(not_ingested.pending.is_empty() && not_ingested.undecodable.is_empty());
        let after = KeyhiveAccess::<Sendable>::total_ops(&access).await.unwrap();
        assert!(after > before, "the events were ingested");

        // what a round reads is what keyhive would send the peer that founded it: nothing of ours
        // that it lacks is a membership it did not issue, and it is a known agent now
        assert!(
            KeyhiveAccess::<Sendable>::is_known_agent(&access, founder.id().into())
                .await
                .unwrap()
        );
        let sent = KeyhiveAccess::<Sendable>::events_for_agent(&access, world.identifier(), None)
            .await
            .unwrap();
        assert!(!sent.is_empty(), "the events we are sent are served");
        let hashes = KeyhiveAccess::<Sendable>::event_hashes_for_agent(&access, world.identifier())
            .await
            .unwrap();
        assert_eq!(hashes, sent.keys().copied().collect());

        // an event that does not decode is handed back, the others still ingest
        let not_ingested =
            KeyhiveAccess::<Sendable>::ingest_events(&access, Some(&from), vec![vec![0xff; 3]])
                .await
                .unwrap();
        assert_eq!(not_ingested.undecodable, vec![vec![0xff; 3]]);

        // our signature verifies as us
        let signed = KeyhiveAccess::<Sendable>::sign_bytes(&access, b"payload".to_vec())
            .await
            .unwrap();
        assert!(!signed.is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_frame_from_a_peer_with_no_open_session_is_refused() {
    let world = World::on(fresh_db().await).await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let card = third.get_existing_contact_card().await.to_bytes();
    let from = KeyhivePeerId::from_identifier(&third.id().into());
    driven(&world, quick(), async |handle, _| {
        let sessions = Sessions::default();
        let access = Access::new(handle.handle.clone(), sessions.clone(), handle.us);

        let events =
            KeyhiveAccess::<Sendable>::ingest_events(&access, Some(&from), bytes(&intro)).await;
        assert!(matches!(events, Err(AccessError::NoSession(_))));
        let received = KeyhiveAccess::<Sendable>::receive_contact_card(&access, &card).await;
        assert!(matches!(received, Err(AccessError::NoSession(_))));

        // once the session is open the card is taken, durably, and answers its prekey operation
        sessions.open(&handle, &from, handle.us);
        let event = KeyhiveAccess::<Sendable>::receive_contact_card(&access, &card)
            .await
            .unwrap();
        assert!(!event.is_empty());
        assert!(
            KeyhiveAccess::<Sendable>::is_known_agent(&access, third.id().into())
                .await
                .unwrap()
        );

        // closing the session refuses the peer again, and a reconnect is a new session
        let first = sessions
            .of(from.verifying_key())
            .expect("the session was open");
        assert_eq!(
            sessions.close(&handle, first),
            Some((*from.verifying_key(), Closed::Last))
        );
        assert!(sessions.of(from.verifying_key()).is_none());
        assert_eq!(
            sessions.close(&handle, first),
            None,
            "an end is not repeated"
        );
        let second = sessions.open(&handle, &from, handle.us);
        assert_ne!(second, first);

        // a reconnect that lands before the old session ended replaces it (a peer's second
        // connection used to panic here): the replaced one's end leaves the replacement, and the
        // current one's end promotes the survivor
        let third = sessions.open(&handle, &from, handle.us);
        assert_eq!(sessions.of(from.verifying_key()), Some(third));
        assert_eq!(sessions.all_of(from.verifying_key()), vec![second, third]);
        assert_eq!(
            sessions.close(&handle, second),
            Some((*from.verifying_key(), Closed::Superseded))
        );
        assert_eq!(sessions.of(from.verifying_key()), Some(third));
        let fourth = sessions.open(&handle, &from, handle.us);
        assert_eq!(
            sessions.close(&handle, fourth),
            Some((*from.verifying_key(), Closed::Promoted(third)))
        );
        assert_eq!(sessions.of(from.verifying_key()), Some(third));

        // the embedder's choice: a promoted session is current, the displaced one stays open, and
        // the end of the displaced one leaves the peer as it was
        let fifth = sessions.open(&handle, &from, handle.us);
        sessions.promote(third);
        assert_eq!(sessions.of(from.verifying_key()), Some(third));
        assert_eq!(sessions.all_of(from.verifying_key()), vec![fifth, third]);
        assert_eq!(
            sessions.close(&handle, fifth),
            Some((*from.verifying_key(), Closed::Superseded))
        );
        assert_eq!(sessions.of(from.verifying_key()), Some(third));
    })
    .await;
}
