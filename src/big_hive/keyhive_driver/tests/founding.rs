//! Founding through the public handle ([`Handle::start`], not an attached instance): a document
//! or group made by one locked operation, with its coparents and members, named and usable at once,
//! and either all committed or nothing. No peer keyhive founds anything here.

use keyhive_core::principal::document::id::DocumentId;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;

use super::locked::epoch;
use super::world::Author;
use super::world::DOC;
use super::world::World;
use super::world::driven;
use super::world::found;
use super::world::partitions;
use super::world::peer;
use super::world::quick;
use super::world::started;
use crate::cipher::Cipher;
use crate::executor::suite::dump;
use crate::executor::suite::flaky::Break;
use crate::executor::suite::flaky::Flaky;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::Step;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Founded;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::Ref;
use big_automata::part_store::PartStoreRead;
use keyhive_core::content::heads::ContentHeads;
use sqlite_rs::SqliteDb;

async fn members<D: SqliteDb>(
    world: &World<D>,
    id: impl Into<keyhive_crypto::identifier::Identifier>,
) -> std::collections::BTreeMap<keyhive_crypto::identifier::Identifier, Power> {
    let keyline = SqliteKeyline::<ContentHeads<Ref>, D>::new(world.db.clone());
    Keyline::<future_form::Sendable>::members(&keyline, id.into())
        .await
        .unwrap()
        .value
}

#[tokio::test]
async fn a_founded_document_is_named_and_usable_at_once_and_its_founding_is_idempotent() {
    let world = World::on(fresh_db().await).await;
    let third = peer().await;
    let reserved = ed25519_dalek::SigningKey::from_bytes(&[5; 32]);
    let id = DocumentId::from(keyhive_crypto::identifier::Identifier::from(&reserved));
    let founding = Founding {
        coparents: vec![],
        members: vec![(third.id().into(), Power::Read)],
    };
    let (_, exit) = started(&world, async |handle, notices| {
        // the member must be known before it is named: its card is taken in a locked operation
        handle
            .receive_contact_card(1, &third.get_existing_contact_card().await)
            .await
            .unwrap();
        let made = handle
            .found_document(DOC, Some(reserved.clone()), &founding)
            .await
            .unwrap();
        assert_eq!(made, Founded::Document { id, created: true });
        let Notice::EpochMoved { docs } = notices.recv().await.unwrap() else {
            panic!("the founding moves the document's epoch");
        };
        assert_eq!(docs, [DOC], "named in the founding, so the hub hears of it");

        // named, so usable with no further step
        let change = handle
            .prepare_encrypt(DOC, vec![Author::new().change("a")])
            .await
            .unwrap();
        assert_eq!(change.epoch, epoch(&world, id).await);
        handle.settle(change.token, false);

        let held = members(&world, id).await;
        assert_eq!(held.get(&world.identifier()), Some(&Power::Admin));
        assert_eq!(held.get(&third.id().into()), Some(&Power::Read));
        // its readers' parts follow, in the same transaction
        let state = world
            .parts
            .obj_states(&[(partitions().object)(id)])
            .await
            .unwrap()
            .remove(0)
            .expect("the founding wrote the document's part membership");
        assert!(
            state
                .parts
                .contains(&(partitions().part)(third.id().into()))
        );

        // a retry (a crashed caller asking again) finds the document and changes nothing
        let before = epoch(&world, id).await;
        let again = handle
            .found_document(DOC, Some(reserved.clone()), &founding)
            .await
            .unwrap();
        assert_eq!(again, Founded::Document { id, created: false });
        assert_eq!(epoch(&world, id).await, before);
    })
    .await;
    assert!(matches!(exit, Exit::Closed));

    // a restart forgets the name, and the same founding gets it back without making anything
    let (_, exit) = started(&world, async |handle, _| {
        let again = handle
            .found_document(DOC, Some(reserved.clone()), &founding)
            .await
            .unwrap();
        assert_eq!(again, Founded::Document { id, created: false });
        let change = handle
            .prepare_encrypt(DOC, vec![Author::new().change("b")])
            .await
            .unwrap();
        handle.settle(change.token, false);
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[tokio::test]
async fn a_refused_founding_leaves_nothing_and_names_nothing() {
    let world = World::on(fresh_db().await).await;
    let unknown = peer().await;
    let (_, exit) = started(&world, async |handle, _| {
        // a locked operation of ours first: the machine's start-up prekey refill is queued before
        // it, so what follows compares against a settled store
        handle
            .receive_contact_card(1, &peer().await.get_existing_contact_card().await)
            .await
            .unwrap();
        let before = dump(&world.db).await;
        // a coparent keyhive does not know
        let refused = handle
            .found_document(
                DOC,
                None,
                &Founding {
                    coparents: vec![unknown.id().into()],
                    members: vec![],
                },
            )
            .await;
        assert_eq!(refused, Err(LockedError::Refused));
        assert!(
            dump(&world.db).await == before,
            "no row of the refused founding"
        );
        // the instance reopened, and the same name is free for a founding that works
        let id = found(&handle).await;
        assert_eq!(
            members(&world, id).await.get(&world.identifier()),
            Some(&Power::Admin)
        );
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[tokio::test]
async fn a_store_failure_in_a_founding_traps_and_the_document_does_not_exist() {
    let db = Flaky::new(fresh_db().await);
    let control = std::sync::Arc::clone(&db.control);
    let world = World::on(db.clone()).await;
    let reserved = ed25519_dalek::SigningKey::from_bytes(&[6; 32]);
    let id = DocumentId::from(keyhive_crypto::identifier::Identifier::from(&reserved));
    let (result, exit) = started(&world, async |handle, _| {
        // a locked operation of ours first: the machine's start-up prekey refill is queued before
        // it, so what follows compares against a settled store (without it the refill could land
        // between the dump and the armed failure, and the dumps differ by its rows)
        handle
            .receive_contact_card(1, &peer().await.get_existing_contact_card().await)
            .await
            .unwrap();
        let before = dump(&db.inner).await;
        control.arm(2, Break::Fail);
        let result = handle
            .found_document(DOC, Some(reserved.clone()), &Founding::default())
            .await;
        (result, dump(&db.inner).await == before)
    })
    .await;
    assert_eq!(result.0, Err(LockedError::Trapped));
    assert!(
        result.1,
        "the failed transaction left nothing of the document"
    );
    assert!(matches!(
        exit,
        Exit::Trapped {
            during: Step::Run,
            ..
        }
    ));
    assert!(members(&world, id).await.is_empty());
    // the same founding after a restart is a fresh one: nothing was committed to find
    let (_, exit) = started(&world, async |handle, _| {
        let made = handle
            .found_document(DOC, Some(reserved.clone()), &Founding::default())
            .await
            .unwrap();
        assert_eq!(made, Founded::Document { id, created: true });
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[tokio::test]
async fn a_group_is_founded_with_its_members_and_can_then_be_a_member_of_a_document() {
    let world = World::on(fresh_db().await).await;
    let third = peer().await;
    let (_, exit) = started(&world, async |handle, _| {
        handle
            .receive_contact_card(1, &third.get_existing_contact_card().await)
            .await
            .unwrap();
        let group = handle
            .found_group(&Founding {
                coparents: vec![],
                members: vec![(third.id().into(), Power::Edit)],
            })
            .await
            .unwrap();
        let held = members(&world, group).await;
        assert_eq!(held.get(&world.identifier()), Some(&Power::Admin));
        assert_eq!(held.get(&third.id().into()), Some(&Power::Edit));

        // the group is a principal like any other: a document founded with it as a coparent is
        // administered by it
        let doc = match handle
            .found_document(
                DOC,
                None,
                &Founding {
                    coparents: vec![group.into()],
                    members: vec![],
                },
            )
            .await
            .unwrap()
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            members(&world, doc).await.get(&group.into()),
            Some(&Power::Admin)
        );
    })
    .await;
    assert!(matches!(exit, Exit::Closed));
}

#[tokio::test]
async fn a_founding_writes_the_hives_name_for_the_document_and_a_refused_one_leaves_no_name() {
    let world = World::on(fresh_db().await).await;
    let reserved = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
    let id = DocumentId::from(keyhive_crypto::identifier::Identifier::from(&reserved));
    let names = async |world: &World<_>| -> Vec<(i64, Vec<u8>)> {
        let rows = crate::sqlite::queries::documents(&world.db).await.unwrap();
        rows.into_iter()
            .map(|row| (row.doc_id, row.keyhive_doc))
            .collect()
    };
    let (outcome, _) = driven(&world, quick(), async |handle, _| {
        // the run is refused after everything, the name included, was written
        let before = dump(&world.db).await;
        world
            .hive
            .refuse_runs
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let refused = handle
            .found_document(DOC, Some(reserved.clone()), &Founding::default())
            .await;
        world
            .hive
            .refuse_runs
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let untouched = dump(&world.db).await == before;
        let nameless = names(&world).await.is_empty();

        // the same founding, not refused, commits the name with the document
        let made = handle
            .found_document(DOC, Some(reserved.clone()), &Founding::default())
            .await;
        let named = names(&world).await;
        // and a retry that finds the document made adds no second name
        let again = handle
            .found_document(DOC, Some(reserved.clone()), &Founding::default())
            .await;
        (
            refused,
            untouched,
            nameless,
            made,
            named,
            again,
            names(&world).await,
        )
    })
    .await;
    let (refused, untouched, nameless, made, named, again, after) = outcome;
    assert_eq!(refused, Err(LockedError::Refused));
    assert!(untouched && nameless, "a refused founding left no name");
    assert_eq!(made, Ok(Founded::Document { id, created: true }));
    let expected = vec![(i64::try_from(DOC).unwrap(), id.to_bytes().to_vec())];
    assert_eq!(named, expected, "the commit carried the name");
    assert_eq!(again, Ok(Founded::Document { id, created: false }));
    assert_eq!(after, expected, "a retry names nothing again");
}
