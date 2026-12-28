//! The locked path: membership and ingest commit in one transaction or not at all, and a failure
//! that is the store's ends the driver.

use future_form::Sendable;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::FaultyDb;
use sqlite_rs::SqliteDb;
use sqlite_rs::Statement;

use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::executor::suite::dump;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::Step;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::MembershipError;
use crate::keyhive_driver::Ref;

const SOURCE: u64 = 7;

/// Who holds what over `doc`, as the database says now.
async fn members<D: SqliteDb>(
    world: &World<D>,
    doc: keyhive_core::principal::document::id::DocumentId,
) -> std::collections::BTreeMap<keyhive_crypto::identifier::Identifier, Power> {
    let keyline = SqliteKeyline::<ContentHeads<Ref>, D>::new(world.db.clone());
    Keyline::<Sendable>::members(&keyline, doc.into())
        .await
        .unwrap()
        .value
}

/// The document's key epoch, as the database says now.
pub(super) async fn epoch<D: SqliteDb>(
    world: &World<D>,
    doc: keyhive_core::principal::document::id::DocumentId,
) -> u64 {
    let store = keyhive_sqlite::SqliteKeyhiveStore::<Ref, D>::new(
        world.db.clone(),
        world.us,
        super::world::kek(),
    );
    let reader = world.db.begin_read().await.unwrap();
    let epoch = store.session(&reader).doc_epoch(doc).await.unwrap();
    D::end_read(reader).await.unwrap();
    epoch
}

#[tokio::test]
async fn ingested_events_make_us_an_admin_and_a_membership_change_commits_everything_at_once() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let (epoch_before, epoch_after, readers) = driven(&world, quick(), async |handle, _| {
        // named before the events arrive, so that what they grant us is part membership too
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        let before = epoch(&world, doc).await;
        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        let members = members(&world, doc).await;
        (before, epoch(&world, doc).await, members)
    })
    .await
    .0;
    assert_eq!(readers.get(&world.identifier()), Some(&Power::Admin));
    assert_eq!(
        readers.get(&third.id().into()),
        Some(&Power::Read),
        "the certificate keyhive inserted landed with the commit"
    );
    assert!(
        epoch_after > epoch_before,
        "the CGKA operation of the add was written in the same transaction"
    );
}

/// Once a locked membership change finishes, a decrypt queued behind it needs no input or timer
/// to choose its reader. Inline SQLite has no worker wakeups, and paused time advances only if
/// the driver actually runs out of work and waits for a timer.
#[tokio::test(start_paused = true)]
async fn a_queued_decrypt_runs_on_lock_release_without_another_wake() {
    use sqlite_rs::Execution;
    use sqlite_rs::RuntimeConfig;
    use sqlite_rs::SqliteRuntime;

    use crate::cipher::Cipher;
    use crate::cipher::Opened;

    let runtime = SqliteRuntime::new(RuntimeConfig {
        execution: Execution::Inline,
        ..RuntimeConfig::default()
    });
    let db = runtime.ephemeral(crate::MIGRATIONS).unwrap();
    crate::executor::suite::migrate(&db).await;
    let world = World::on(db).await;
    let (scene, _, plain, _, sealed) = super::keys::concurrent_epoch_pair(&world).await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let ((), exit) = driven(&world, quick(), async |handle, _| {
        super::keys::joined(&handle, &scene).await;
        handle.ingest(SOURCE, &intro).await.unwrap();

        // The membership operation acquires the hive lock but cannot begin its transaction.
        let writer = world.db.begin_write().await.unwrap();
        let mut add = std::pin::pin!(handle.membership(Membership::Add {
            who: third.id().into(),
            resource: MemberedId::DocumentId(scene.doc),
            can: Power::Read,
        }));
        let mut decrypt = std::pin::pin!(handle.decrypt(DOC, vec![sealed]));
        assert!(futures::poll!(&mut add).is_pending());
        assert!(futures::poll!(&mut decrypt).is_pending());
        // Acknowledgement of the next FIFO input means the driver has taken both requests.
        handle.name_doc(DOC, scene.doc).await;
        let released = tokio::time::Instant::now();
        writer.rollback().await.unwrap();
        add.await.unwrap();
        assert_eq!(decrypt.await.unwrap(), [Opened::Plain(plain.bytes)]);
        assert_eq!(
            released.elapsed(),
            std::time::Duration::ZERO,
            "routing waited for a timer"
        );
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[tokio::test]
async fn a_refused_membership_change_leaves_nothing_and_the_instance_reopens() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let (third, fourth) = (peer().await, peer().await);
    let (intro3, intro4) = (introduction(&third).await, introduction(&fourth).await);
    let add = |who: &super::world::Peer| Membership::Add {
        who: who.id().into(),
        resource: MemberedId::DocumentId(doc),
        can: Power::Edit,
    };
    let (trace, refused, after) = driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro3).await.unwrap();
        handle.ingest(SOURCE, &intro4).await.unwrap();
        handle.name_doc(DOC, doc).await;
        let before = dump(&world.db).await;

        // Keyhive inserts the certificate and issues the CGKA operation; then the run is refused,
        // after everything was written.
        world
            .hive
            .refuse_runs
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let refused = (
            handle.membership(add(&third)).await,
            dump(&world.db).await == before,
            members(&world, doc).await.contains_key(&third.id().into()),
        );
        world
            .hive
            .refuse_runs
            .store(false, std::sync::atomic::Ordering::SeqCst);

        // The reopened instance is a working one: the same change now commits, and a document
        // it had loaded loads again.
        handle.membership(add(&third)).await.unwrap();
        handle.membership(add(&fourth)).await.unwrap();
        let trace = world.hive.trace.lock().unwrap().clone();
        (trace, refused, members(&world, doc).await)
    })
    .await
    .0;
    assert_eq!(refused.0, Err(MembershipError::Refused));
    assert!(refused.1, "a refused run left no row in any table");
    assert!(!refused.2, "its certificate went with the transaction");
    assert!(after.contains_key(&third.id().into()) && after.contains_key(&fourth.id().into()));
    let around: Vec<_> = trace
        .iter()
        .copied()
        .skip_while(|step| *step != "rollback")
        .take(2)
        .collect();
    assert_eq!(
        around,
        ["rollback", "reopen"],
        "a refusal rolls back and reopens: {trace:?}"
    );
}

#[tokio::test]
async fn a_store_failure_in_the_locked_path_traps_the_driver_and_leaves_nothing() {
    let db = FaultyDb::new(fresh_db().await);
    let control = db.clone();
    let world = World::on(db.clone()).await;
    let Scene { doc, events, .. } = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let (result, exit) = driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        handle.name_doc(DOC, doc).await;
        let before = dump(db.inner()).await;
        // the third write statement of the next transaction fails: after the certificate went in
        control.arm_statement(2, Statement::Fail);
        let result = handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await;
        (result, dump(db.inner()).await == before)
    })
    .await;
    // the call that waited is told the driver is gone; the fault itself is the loop's exit
    assert_eq!(result.0, Err(MembershipError::Draining));
    assert!(result.1, "the failed transaction left nothing");
    let Exit::Trapped { during, cause } = exit else {
        panic!("a store failure ends the driver: {exit:?}");
    };
    assert_eq!(during, Step::Run);
    assert!(cause.is_some_and(|cause| cause.to_string().contains("injected fault")));
    // the writer was released: a transaction opens at once
    let tx = db.begin_write().await.unwrap();
    FaultyDb::<sqlite_rs::Database>::rollback(tx).await.unwrap();
}
