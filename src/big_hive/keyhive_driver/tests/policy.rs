//! The part store's access policy over the driver's own transactions: a revocation the driver
//! commits wakes a parked session, which re-judges and is refused.

use big_automata::long_poll::Linger;
use big_automata::long_poll::Outcome;
use big_automata::long_poll::RuntimeTimer;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::Verdict;
use big_automata::rev::Cursor;
use big_automata_rpc_core::PeerKey;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::SqliteDb;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::GroupPartPolicy;
use crate::declared::PartitionState;
use crate::declared::write;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::scope::group_part;

const SOURCE: u64 = 7;

async fn verdict(
    world: &World<sqlite_rs::Database>,
    part: &big_automata_rpc_core::PartKey,
    who: Identifier,
) -> Verdict {
    let snapshot = world.db.begin_read().await.unwrap();
    let verdict = GroupPartPolicy::default()
        .verdict(&snapshot, part, &PeerKey::new(&who.to_bytes()))
        .await
        .unwrap();
    sqlite_rs::Database::end_read(snapshot).await.unwrap();
    verdict
}

/// A document is a declared partition, a peer is granted it and then revoked, each by the driver
/// in its own transaction: the grant is standing and the revocation takes it away, and the
/// revocation's commit wakes a session parked on the part, whose re-judgement is a refusal.
#[tokio::test]
async fn a_revocation_wakes_a_parked_session_which_is_then_denied() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let (subject, them) = (Identifier::from(doc), Identifier::from(third.id()));
    let part = group_part(subject);
    write(&world.parts, &[subject], Some(PartitionState::Ready)).await;
    let membership = |add: bool| {
        if add {
            Membership::Add {
                who: them,
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            }
        } else {
            Membership::Revoke {
                who: them,
                resource: MemberedId::DocumentId(doc),
                retain_others: false,
            }
        }
    };
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        assert_eq!(verdict(&world, &part, them).await, Verdict::Denied);

        handle.membership(membership(true)).await.unwrap();
        assert_eq!(
            verdict(&world, &part, them).await,
            Verdict::Granted(AccessLevel::Read),
            "the driver's grant is standing"
        );

        // A session of the peer's, parked on the part it was just served.
        let hub = world.parts.long_poll();
        let mut interests = Vec::new();
        LogRoutes {
            parts: [(part.clone(), Cursor::whole(0))].into(),
            objects: Default::default(),
        }
        .interests_into(&PeerKey::new(&them.to_bytes()), &mut interests);
        let head = PartStoreServe::latest_rev(&world.parts).await.unwrap();
        let parked = hub.park(
            &interests,
            head,
            hub.now() + std::time::Duration::from_secs(3600),
            Linger::NONE,
        );
        assert!(parked.outcome().is_none());

        handle.membership(membership(false)).await.unwrap();
        assert!(
            matches!(parked.wait(&RuntimeTimer).await, Outcome::Ready { .. }),
            "the revocation's commit woke the session"
        );
        assert_eq!(
            verdict(&world, &part, them).await,
            Verdict::Denied,
            "re-judged, it is refused"
        );
    })
    .await;
}
