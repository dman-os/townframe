//! The closure filter (`hive::closure`): of the keyhive events a peer hands the hive, only what
//! lies in the ingesting individual's closure is kept. What a peer shares with us, however its
//! batch is shaped, is kept whole; what no grant to us reaches is not kept, whether it is
//! delegations, CGKA operations, prekey operations or pending events, in the rows or at open.

use std::collections::BTreeSet;

use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;

use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_driver::Ref;

const SOURCE: u64 = 7;

/// Every event `peer` holds, as it would give them to itself: a stranger's whole history.
async fn history(peer: &super::world::Peer) -> Vec<StaticEvent<Ref>> {
    peer.events_for_agent(peer.id())
        .await
        .expect("the peer serves its own events")
        .into_values()
        .map(StaticEvent::from)
        .collect()
}

/// What the world's database stores of keyhive's public state: `(CGKA operations, Keyline
/// delegations, pending events)`.
async fn stored(db: &Database) -> (i64, i64, i64) {
    let count = async |sql: &str| -> i64 { db.query(sql, ()).await.unwrap().one().unwrap() };
    (
        count("SELECT count(*) FROM kh_cgka_op").await,
        count("SELECT count(*) FROM keyline_certificates WHERE subject IS NOT NULL").await,
        count("SELECT count(*) FROM kh_pending_event").await,
    )
}

/// A document the founder shares with us at `can` is kept whole, in the one batch that founds it
/// and grants it: the founding, the grant, its CGKA operations (a relay's reach holds the document,
/// so it keeps them too: it serves them to the members that need them).
async fn shared_is_kept(can: Power) {
    let world = World::on(fresh_db().await).await;
    let scene = world.unshared().await;
    world.grant(&scene, can).await;
    let events = world.events_for_us(&scene).await;
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &events).await.unwrap();
    })
    .await;
    let (cgka, delegations, pending) = stored(&world.db).await;
    assert!(delegations > 0, "the grant and the founding are kept");
    assert!(cgka > 0, "the document's CGKA operations are kept");
    assert_eq!(pending, 0);
    let reader = world.db.begin_read().await.unwrap();
    let reach = keyline_sqlite::positive_reach_in(&reader, world.identifier())
        .await
        .unwrap();
    Database::end_read(reader).await.unwrap();
    assert!(
        reach.contains(&Identifier::from(scene.doc)),
        "the document is in our reach"
    );
}

#[tokio::test]
async fn a_document_shared_with_us_is_kept_whole() {
    shared_is_kept(Power::Read).await;
}

#[tokio::test]
async fn a_relays_standing_keeps_the_delegations_it_holds() {
    shared_is_kept(Power::Relay).await;
}

#[tokio::test]
async fn a_contact_card_then_a_grant_onboards() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let card = introduction(&scene.founder).await;
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &card).await.unwrap();
        handle.ingest(SOURCE, &scene.events).await.unwrap();
    })
    .await;
    let (cgka, delegations, _) = stored(&world.db).await;
    assert!(cgka > 0 && delegations > 0);
}

#[tokio::test]
async fn a_grant_through_groups_of_groups_is_kept() {
    let world = World::on(fresh_db().await).await;
    let Scene { founder, doc, .. } = world.unshared().await;
    // us -> inner -> outer -> doc: no delegation of the chain names us but the first
    let (inner, outer) = (
        founder.generate_group(vec![]).await.unwrap(),
        founder.generate_group(vec![]).await.unwrap(),
    );
    founder
        .add_member(world.identifier(), MemberedId::GroupId(inner), Power::Admin)
        .await
        .unwrap();
    founder
        .add_member(
            Identifier::from(inner),
            MemberedId::GroupId(outer),
            Power::Read,
        )
        .await
        .unwrap();
    founder
        .add_member(Identifier::from(outer), doc, Power::Read)
        .await
        .unwrap();
    let events: Vec<_> = founder
        .events_for_agent(world.identifier())
        .await
        .unwrap()
        .into_values()
        .map(StaticEvent::from)
        .collect();
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &events).await.unwrap();
    })
    .await;
    let reader = world.db.begin_read().await.unwrap();
    let reach = keyline_sqlite::positive_reach_in(&reader, world.identifier())
        .await
        .unwrap();
    Database::end_read(reader).await.unwrap();
    for subject in [
        Identifier::from(inner),
        Identifier::from(outer),
        Identifier::from(doc),
    ] {
        assert!(
            reach.contains(&subject),
            "the chain's {subject:?} is reached"
        );
    }
}

#[tokio::test]
async fn what_no_grant_to_us_reaches_is_not_kept() {
    let world = World::on(fresh_db().await).await;
    let stranger = world.unshared().await;
    let events = history(&stranger.founder).await;
    assert!(
        events.len() > 2,
        "the stranger's history is a founding, CGKA operations and prekeys"
    );
    let before = stored(&world.db).await;
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &events).await.unwrap();
    })
    .await;
    assert_eq!(stored(&world.db).await, before);
}

/// After any ingest, no stored delegation, CGKA operation or prekey operation lies outside the
/// ingesting individual's reach, or (for a prekey operation) is of an individual no kept event
/// names: shared and unshared documents, a stranger, a group chain and a card, in one run.
#[tokio::test]
async fn after_any_ingest_nothing_stored_lies_outside_the_reach() {
    let world = World::on(fresh_db().await).await;
    let shared = world.founded().await;
    let stranger = world.unshared().await;
    let third = peer().await;
    let stranger_events = history(&stranger.founder).await;
    // a batch from the stranger's session that also carries the prekey operations of a third
    // party no kept event names
    let smuggled: Vec<_> = stranger_events
        .iter()
        .take(1)
        .cloned()
        .chain(introduction(&third).await)
        .collect();
    let mixed: Vec<Vec<StaticEvent<Ref>>> = vec![stranger_events, shared.events.clone(), smuggled];
    driven(&world, quick(), async |handle, _| {
        for batch in &mixed {
            handle.ingest(SOURCE, batch).await.unwrap();
        }
    })
    .await;

    let db = world.db.clone();
    let reader = db.begin_read().await.unwrap();
    let mut reach = keyline_sqlite::positive_reach_in(&reader, world.identifier())
        .await
        .unwrap();
    reach.insert(world.identifier());
    let ids = |rows: Vec<Vec<u8>>| -> BTreeSet<Identifier> {
        rows.into_iter()
            .map(|id| Identifier::from_bytes(id.try_into().expect("32 bytes")).expect("an id"))
            .collect()
    };
    let subjects = ids(db
        .query(
            "SELECT DISTINCT subject FROM keyline_certificates WHERE subject IS NOT NULL",
            (),
        )
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    let docs = ids(db
        .query("SELECT DISTINCT doc_id FROM kh_cgka_op", ())
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    let parties = ids(db
        .query(
            "SELECT audience FROM keyline_certificates WHERE audience IS NOT NULL UNION SELECT issuer FROM keyline_certificates",
            (),
        )
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    let prekeys = ids(db
        .query("SELECT DISTINCT individual_id FROM kh_prekey_op", ())
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    Database::end_read(reader).await.unwrap();
    assert!(
        subjects.is_subset(&reach),
        "a stored delegation is about a subject outside the reach"
    );
    assert!(
        docs.is_subset(&reach),
        "a stored CGKA operation is of a document outside the reach"
    );
    let mut known = parties;
    known.insert(world.identifier());
    known.insert(Identifier::from(shared.founder.id()));
    // a session's own peer may always give its own prekey operations, a stranger's included
    known.insert(Identifier::from(stranger.founder.id()));
    assert!(
        prekeys.is_subset(&known),
        "a prekey operation is stored of an individual no kept event names"
    );
    assert!(
        !prekeys.contains(&Identifier::from(third.id())),
        "a third party's prekey operations were kept though no kept event names it"
    );
}

/// Pending events outside the closure are pruned when an individual's instance opens, in the same
/// transaction as its reads; those inside it stay.
#[tokio::test]
async fn pending_events_outside_the_closure_are_dropped_at_open() {
    let world = World::on(fresh_db().await).await;
    let shared = world.founded().await;
    let stranger = world.unshared().await;
    let outside: Vec<_> = history(&stranger.founder)
        .await
        .into_iter()
        .filter(|event| {
            !matches!(
                event,
                StaticEvent::PrekeysExpanded(_) | StaticEvent::PrekeyRotated(_)
            )
        })
        .collect();
    let inside: Vec<_> = shared
        .events
        .iter()
        .filter(|event| matches!(event, StaticEvent::Delegated(_)))
        .cloned()
        .collect();
    assert!(!outside.is_empty() && !inside.is_empty());
    let store = keyhive_sqlite::SqliteKeyhiveStore::<Ref, Database>::new(
        world.db.clone(),
        world.us,
        super::world::kek(),
    );
    let tx = world.db.begin_write().await.unwrap();
    store
        .session(&tx)
        .put_pending_events(&[outside.clone(), inside.clone()].concat())
        .await
        .unwrap();
    // the delegations that reach us need their grant to be in the reach: ours sits in the stored
    // certificates, which `inside` makes pending only, so the grant itself is what keeps them
    Database::commit(tx).await.unwrap();
    let pending = async || {
        let n: i64 = world
            .db
            .query("SELECT count(*) FROM kh_pending_event", ())
            .await
            .unwrap()
            .one()
            .unwrap();
        n
    };
    assert_eq!(pending().await, (outside.len() + inside.len()) as i64);
    driven(&world, quick(), async |handle, _| {
        // any call opens the instance
        handle.serve(ServeRequest::TotalOps).await.unwrap();
    })
    .await;
    assert_eq!(
        pending().await,
        inside.len() as i64,
        "the stranger's pending events were dropped, ours were kept"
    );
}
