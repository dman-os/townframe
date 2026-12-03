//! What a locked operation costs follows what the operation did, not how much the hive holds:
//! the key pairs it writes are the ones keyhive generated during it, and the documents whose
//! readers it works out are the ones it touched.

use std::sync::atomic::Ordering;

use keyhive_core::principal::membered::id::MemberedId;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;

use super::keys::joined;
use super::world::DOC;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::kek;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::Ref;

/// How many secret keys the store holds.
async fn stored_key_pairs(world: &World<Database>) -> usize {
    let store = SqliteKeyhiveStore::<Ref, Database>::new(world.db.clone(), world.us, kek());
    let reader = world.db.begin_read().await.unwrap();
    let held = store.session(&reader).load_key_pairs().await.unwrap().len();
    Database::end_read(reader).await.unwrap();
    held
}

#[tokio::test]
async fn a_locked_operation_writes_only_the_key_pairs_keyhive_made_during_it() {
    let mut world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let before = stored_key_pairs(&world).await;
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
    // What counts is the store, not the dropped instance: the loop ending can cut a refill off
    // after keyhive generated its prekey and before it committed, and that prekey was never
    // published. Every key the store holds the secret of was written by a run that committed,
    // exactly once, and every prekey the store publishes has its secret.
    let added = stored_key_pairs(&world).await - before;
    assert!(added > 0, "the refills made keys");
    // none was written twice or for nothing (a run cut off after taking its secret wrote none)
    assert!(added <= world.hive.key_pairs_put.load(Ordering::SeqCst));
    world.restart().await;
    assert_eq!(
        world.hive.prekeys(world.us).await.unwrap(),
        stored_key_pairs(&world).await,
        "a published prekey has a stored secret, and the store holds no other secret"
    );
}

#[tokio::test]
async fn a_membership_change_works_out_the_readers_of_the_document_it_touches_only() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |handle, _| {
        joined(&handle, &scene).await;
        handle.ingest(8, &intro).await.unwrap();
        // many documents are named, and none of them is the one the change is about
        for named in 0..20 {
            let other = scene
                .founder
                .generate_doc(vec![], nonempty::nonempty![[0; 32]])
                .await
                .expect("the founder founds a document");
            handle.name_doc(DOC + 1 + named, other).await;
        }
        let before = world.hive.readers_computed.load(Ordering::SeqCst);
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(scene.doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        // the one document it touches, once before and once after: not once per named document
        assert_eq!(
            world.hive.readers_computed.load(Ordering::SeqCst) - before,
            2
        );
    })
    .await;
}
