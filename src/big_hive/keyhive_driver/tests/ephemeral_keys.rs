//! The ephemeral key of a document's epoch through the handle: read after a write, kept by the
//! loop while the epoch stays, and never kept past a change of who the epoch is for.

use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use sqlite_rs::Database;

use super::keys::executor;
use super::keys::plan;
use super::world::Author;
use super::world::DOC;
use super::world::Mine;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::cipher::Cipher;
use crate::executor::Verdict;
use crate::executor::suite::fresh_db;

use crate::keyhive_driver::Membership;

/// How many times the loop asked keyhive for an ephemeral key.
fn keyhive_reads(world: &World<Database>) -> usize {
    world
        .hive
        .trace
        .lock()
        .unwrap()
        .iter()
        .filter(|step| **step == "epoch_key")
        .count()
}

#[tokio::test]
async fn the_key_of_an_epoch_is_read_once_and_a_membership_change_leaves_none_until_a_write() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let exec = executor(&world);
    let mut author = Author::new();
    driven(&world, quick(), async |handle: Mine, _| {
        super::keys::joined(&handle, &scene).await;
        handle.ingest(7, &intro).await.unwrap();
        let resource = MemberedId::DocumentId(scene.doc);
        let write = async |handle: &Mine, author: &mut Author| {
            let prepared = handle
                .prepare_encrypt(DOC, vec![author.change("w")])
                .await
                .unwrap();
            let verdict = exec
                .execute(plan(handle.us, scene.doc, &prepared))
                .await
                .unwrap();
            assert!(matches!(verdict, Verdict::Committed(_)));
            handle.settle(prepared.token, true);
        };

        write(&handle, &mut author).await;
        let first = handle
            .epoch_key(DOC)
            .await
            .expect("this replica wrote in the epoch, so it holds its secret");
        assert_eq!(keyhive_reads(&world), 1);

        // the same epoch again, and by its id, is no keyhive call
        let again = handle.epoch_key(DOC).await.expect("remembered");
        assert_eq!(again.epoch, first.epoch);
        assert_eq!(again.key, first.key);
        let by_id = handle.epoch_key_for(DOC, first.epoch).await;
        assert_eq!(by_id, Some(first.key.clone()));
        assert_eq!(
            keyhive_reads(&world),
            1,
            "the loop answered from what it read"
        );

        // a membership change moves who the epoch is for: the remembered key must not be
        // answered, and there is no current secret until a write rotates one
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource,
                can: Power::Read,
            })
            .await
            .unwrap();
        assert!(
            handle.epoch_key(DOC).await.is_none(),
            "an add blanks the root: nothing to seal to the new member under"
        );
        assert_eq!(
            handle.epoch_key_for(DOC, first.epoch).await,
            Some(first.key.clone()),
            "the epoch that was is still derivable, and was kept"
        );

        write(&handle, &mut author).await;
        let second = handle
            .epoch_key(DOC)
            .await
            .expect("the write rotated a secret");
        assert_ne!(second.epoch, first.epoch);
        assert_ne!(second.key, first.key);

        // a removal does the same
        handle
            .membership(Membership::Revoke {
                who: third.id().into(),
                resource,
                retain_others: false,
            })
            .await
            .unwrap();
        assert!(
            handle.epoch_key(DOC).await.is_none(),
            "after a removal the key the removed member holds is not sealed to"
        );
    })
    .await;
}
