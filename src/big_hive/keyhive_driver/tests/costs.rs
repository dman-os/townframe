//! What a locked operation costs follows what the operation did, not how much the hive holds:
//! the key pairs it writes are the ones keyhive generated during it, and the documents whose
//! readers it works out are the ones it touched.

use std::sync::atomic::Ordering;

use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;

use super::keys::joined;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;

#[tokio::test]
async fn a_locked_operation_writes_only_the_key_pairs_keyhive_made_during_it() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let before = world.hive.prekeys().await;
    // a floor above what the hive holds makes every locked operation refill, so each writes a key
    let config = crate::keyhive_boundary::Config {
        prekey_floor: 1000,
        ..quick()
    };
    driven(&world, config, async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(8, &intro).await.unwrap();
        for _ in 0..3 {
            handle
                .membership(Membership::Add {
                    who: third.id().into(),
                    resource: MemberedId::DocumentId(scene.doc),
                    can: Power::Read,
                })
                .await
                .unwrap();
        }
    })
    .await;
    // however many keys the identity holds, each locked operation wrote the new ones and no more:
    // the ones written in all are exactly the prekeys that were added
    let added = world.hive.prekeys().await - before;
    assert!(added > 0, "the refills made keys");
    assert_eq!(world.hive.key_pairs_put.load(Ordering::SeqCst), added);
}
