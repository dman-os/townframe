//! Serving a peer's round: the reads of `subduction_keyhive`'s `KeyhiveAccess` come from the
//! store's rows through the driver, under the shared lock, and load nothing.

use std::collections::BTreeSet;

use futures::future::join_all;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_crypto::identifier::Identifier;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::AgentEvents;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Ref;

const SOURCE: u64 = 7;

fn hash(event: &StaticEvent<Ref>) -> [u8; 32] {
    *event.digest().raw.as_bytes()
}

async fn events_for(
    handle: &Handle,
    agent: Identifier,
) -> std::collections::BTreeMap<[u8; 32], Vec<u8>> {
    let Served::EventsForAgent(events) = handle
        .serve(ServeRequest::EventsForAgent {
            agent: agent.to_bytes(),
            within: None,
        })
        .await
        .unwrap()
    else {
        panic!("EventsForAgent answers EventsForAgent");
    };
    events
}

#[tokio::test]
async fn a_round_reads_what_an_agent_is_sent_from_the_rows() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        let us = world.identifier();

        let sent = events_for(&handle, us).await;
        for event in &events {
            if matches!(
                event,
                StaticEvent::Delegated(_) | StaticEvent::CgkaOperation(_)
            ) {
                assert!(
                    sent.contains_key(&hash(event)),
                    "an ingested event we stand over is sent to us"
                );
            }
        }
        assert!(!sent.is_empty());

        // the hashes are the keys, the index agrees, and `within` and `skip` restrict
        let Served::EventHashesForAgent(hashes) = handle
            .serve(ServeRequest::EventHashesForAgent(us.to_bytes()))
            .await
            .unwrap()
        else {
            panic!("EventHashesForAgent answers EventHashesForAgent");
        };
        assert_eq!(hashes, sent.keys().copied().collect::<BTreeSet<_>>());
        let first = *hashes.iter().next().unwrap();
        let Served::EventsForAgent(within) = handle
            .serve(ServeRequest::EventsForAgent {
                agent: us.to_bytes(),
                within: Some([first].into()),
            })
            .await
            .unwrap()
        else {
            panic!();
        };
        assert_eq!(within.keys().copied().collect::<Vec<_>>(), [first]);
        let Served::AllAgentEvents(AgentEvents {
            events: all,
            agent_hashes,
        }) = handle
            .serve(ServeRequest::AllAgentEvents {
                skip: [first].into(),
            })
            .await
            .unwrap()
        else {
            panic!("AllAgentEvents answers AllAgentEvents");
        };
        assert_eq!(
            agent_hashes[&us.to_bytes()],
            hashes,
            "skipped hashes stay in the index"
        );
        assert!(
            all.iter().all(|(hash, _)| *hash != first),
            "and out of the events"
        );
        assert!(!all.is_empty());
    })
    .await;
}

#[tokio::test]
async fn a_round_asks_what_we_know_and_holds() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let stranger = peer().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        let known = async |id: Identifier| {
            let Served::IsKnownAgent(known) = handle
                .serve(ServeRequest::IsKnownAgent(id.to_bytes()))
                .await
                .unwrap()
            else {
                panic!("IsKnownAgent answers IsKnownAgent");
            };
            known
        };
        let ops = async || {
            let Served::TotalOps(ops) = handle.serve(ServeRequest::TotalOps).await.unwrap() else {
                panic!("TotalOps answers TotalOps");
            };
            ops
        };
        assert!(known(world.identifier()).await, "we know ourselves");
        assert!(!known(stranger.id().into()).await);
        assert!(!known(doc.into()).await, "the document is not ours yet");
        let before = ops().await;
        handle.ingest(SOURCE, &events).await.unwrap();
        assert!(known(doc.into()).await, "an ingested document is known");
        assert!(
            known(events_founder(&events)).await,
            "and so is its founder"
        );
        assert!(ops().await > before, "the count grows with what we hold");
        let Served::PendingEventHashes(pending) = handle
            .serve(ServeRequest::PendingEventHashes)
            .await
            .unwrap()
        else {
            panic!("PendingEventHashes answers PendingEventHashes");
        };
        assert!(pending.is_empty(), "everything the founder sent applied");
    })
    .await;
}

/// The issuer of the first event of a scene: the founder.
fn events_founder(events: &[StaticEvent<Ref>]) -> Identifier {
    match &events[0] {
        StaticEvent::PrekeysExpanded(signed) => signed.issuer(),
        StaticEvent::PrekeyRotated(signed) => signed.issuer(),
        StaticEvent::CgkaOperation(signed) => signed.issuer(),
        StaticEvent::Delegated(signed) => signed.issuer(),
        StaticEvent::Revoked(signed) => signed.issuer(),
    }
}

#[tokio::test]
async fn our_contact_card_and_signature_are_served() {
    let world = World::on(fresh_db().await).await;
    driven(&world, quick(), async |handle, _| {
        let Served::ContactCard(card) = handle.serve(ServeRequest::ContactCard).await.unwrap()
        else {
            panic!("ContactCard answers ContactCard");
        };
        let card = ContactCard::from_bytes(&card).expect("the card decodes");
        assert_eq!(card.id(), world.us, "the card is ours");
        // a peer can take it: it is what makes our events usable there
        let peer = peer().await;
        assert_eq!(peer.receive_contact_card(&card).await.unwrap(), world.us);

        let sign = async |payload: &[u8]| {
            let Served::SignBytes(signed) = handle
                .serve(ServeRequest::SignBytes(payload.to_vec()))
                .await
                .unwrap()
            else {
                panic!("SignBytes answers SignBytes");
            };
            signed
        };
        let (a, b) = (sign(b"one").await, sign(b"two").await);
        assert!(!a.is_empty());
        assert_ne!(a, b, "the signature covers the payload");
        assert_eq!(a, sign(b"one").await, "ed25519 is deterministic");
    })
    .await;
}

#[tokio::test]
async fn serving_loads_no_document() {
    let mut world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
    })
    .await;
    // a new instance, as after a restart, holds the document in the store and not in memory
    world.restart().await;
    assert!(!world.hive.holds(doc).await);
    driven(&world, quick(), async |handle, _| {
        let us = world.identifier();
        events_for(&handle, us).await;
        handle
            .serve(ServeRequest::EventHashesForAgent(us.to_bytes()))
            .await
            .unwrap();
        handle
            .serve(ServeRequest::AllAgentEvents {
                skip: BTreeSet::new(),
            })
            .await
            .unwrap();
        handle.serve(ServeRequest::TotalOps).await.unwrap();
        let Served::IsKnownAgent(known) = handle
            .serve(ServeRequest::IsKnownAgent(doc.to_bytes()))
            .await
            .unwrap()
        else {
            panic!();
        };
        assert!(
            known,
            "the document is known by Keyline's subjects, loaded or not"
        );
    })
    .await;
    assert!(
        !world.hive.holds(doc).await,
        "serving left the document unloaded, so the machine's loaded set is still keyhive's"
    );
}

#[tokio::test]
async fn serves_and_locked_operations_never_overlap_under_load() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let ((), exit) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        // the hive panics if a serve starts under the exclusive lock or the lock is taken with a
        // serve in flight, so finishing is the check
        let serves = (0..8).map(|_| handle.serve(ServeRequest::TotalOps));
        let (served, a, b) = futures::join!(
            join_all(serves),
            handle.ingest(SOURCE, &events),
            handle.ingest(SOURCE, &intro),
        );
        a.unwrap();
        b.unwrap();
        assert!(served.iter().all(Result::is_ok));
    })
    .await;
    assert!(matches!(exit, crate::keyhive_driver::Exit::Closed));
    let trace = world.hive.trace.lock().unwrap().clone();
    let mut locked = false;
    for step in trace {
        match step {
            "begin" => locked = true,
            "commit" | "rollback" => locked = false,
            "serve" => assert!(!locked, "a serve ran inside a locked operation"),
            _ => {}
        }
    }
}
