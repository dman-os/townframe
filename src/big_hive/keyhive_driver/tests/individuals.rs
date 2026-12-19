//! Several individuals of ours over one database and one driver: each acts as itself and is
//! walled off from the others' secrets, the instances share one Keyline store and so stay
//! coherent, an instance is closed only when nothing depends on it, and one failed locked
//! operation leaves every individual as committed.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::Database;

use super::world::Author;
use super::world::DOC;
use super::world::Mine;
use super::world::World;
use super::world::driven;
use super::world::driven_idle;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Sealed;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Founded;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::MembershipError;

const SOURCE: u64 = 7;

/// The view of the second individual of a document the first founded: B is made an editor of it
/// at its founding, so it can load the document and write it.
async fn shared_by(a: &Mine, b: IndividualId) -> DocumentId {
    let founding = Founding {
        coparents: Vec::new(),
        members: vec![(Identifier::from(b), Power::Edit)],
    };
    match a
        .found_document(DOC, None, &founding)
        .await
        .expect("the founding commits")
    {
        Founded::Document { id, created: true } => id,
        other => panic!("a fresh founding makes a document: {other:?}"),
    }
}

fn members(db: &Database, doc: DocumentId) -> impl Future<Output = Vec<Identifier>> {
    let keyline =
        SqliteKeyline::<keyhive_core::content::heads::ContentHeads<[u8; 32]>, _>::new(db.clone());
    async move {
        Keyline::<future_form::Sendable>::members(&keyline, doc.into())
            .await
            .expect("Keyline answers")
            .value
            .into_keys()
            .collect()
    }
}

/// Wait until the driver has run what it was told to do after an answer (an eviction it owes is
/// carried out by the loop after the commit that moved the document).
async fn until(mut done: impl AsyncFnMut() -> bool) {
    while !done().await {
        tokio::task::yield_now().await;
    }
}

/// Law 4: what an individual makes it signs as itself. A founding makes its founder an admin and
/// no other individual of ours; and a membership change is allowed by the founder's standing,
/// which another of our individuals does not have, however it is asked for.
#[tokio::test]
async fn an_individual_founds_and_grants_as_itself() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let p = peer().await;
    let intro = introduction(&p).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let a_doc = shared_by(&a_handle, b).await;
        let b_doc = match b_handle
            .found_document(DOC + 1, None, &Founding::default())
            .await
            .expect("the founding commits")
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };

        let of_a = members(&world.db, a_doc).await;
        assert!(of_a.contains(&Identifier::from(world.us)), "A founded it");
        assert_eq!(
            members(&world.db, b_doc).await,
            vec![Identifier::from(b)],
            "B alone founded its document: A's key did not sign for B"
        );

        // A holds no standing over B's document, so A cannot grant on it; B can
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        let grant = |who: IndividualId| Membership::Add {
            who: p.id().into(),
            resource: MemberedId::DocumentId(if who == b { b_doc } else { a_doc }),
            can: Power::Read,
        };
        let refused = a_handle
            .handle
            .membership(world.us, grant(b))
            .await
            .expect_err("A is no admin of B's document");
        assert_eq!(refused, MembershipError::Refused);
        b_handle
            .membership(grant(b))
            .await
            .expect("B is an admin of its own document");
        assert!(
            members(&world.db, b_doc)
                .await
                .contains(&Identifier::from(p.id()))
        );
    })
    .await;
}

/// Law 3 at the driver: an individual that holds no key for a document cannot use it, although
/// the database is shared. B founds a document and writes it; A, which was never made a member,
/// cannot encrypt to it nor open what B wrote.
#[tokio::test]
async fn an_individual_cannot_use_what_only_another_holds() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let b_doc = match b_handle
            .found_document(DOC + 1, None, &Founding::default())
            .await
            .expect("the founding commits")
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };
        let change = Author::new().change("secret");
        let written = b_handle
            .prepare_encrypt(DOC + 1, vec![change.clone()])
            .await
            .expect("B writes its own document");
        b_handle.settle(written.token, false);
        let sealed = Sealed {
            kind: Kind::Commit,
            head: change.head,
            parents: change.parents.clone(),
            blob: written.ciphertexts[0].clone(),
        };
        let opened = b_handle
            .decrypt(DOC + 1, vec![sealed.clone()])
            .await
            .expect("B opens its write");
        assert!(matches!(opened[0], Opened::Plain(_)));

        // the same document, as A's view of it
        a_handle.name_doc(DOC + 2, b_doc).await;
        assert!(
            a_handle
                .prepare_encrypt(DOC + 2, vec![Author::new().change("intrusion")])
                .await
                .is_err(),
            "A is no member of the document"
        );
        let opened = a_handle.decrypt(DOC + 2, vec![sealed]).await;
        assert!(
            matches!(opened.as_deref(), Ok([Opened::NoKey]) | Err(_)),
            "A opened what only B holds: {opened:?}"
        );
    })
    .await;
}

/// Law 6: what one individual's locked operation does to a document is what every other
/// individual's instance reads again. A makes a change that moves the document's epoch; B, which
/// holds it loaded, forgets it, A (which ran the operation and applied it) keeps it, and B's next
/// use loads it from the rows under the new epoch.
#[tokio::test]
async fn a_locked_operation_of_one_individual_makes_the_others_reload() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let doc = shared_by(&a_handle, b).await;
        b_handle.name_doc(DOC + 1, doc).await;
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        // applied, as a landed commit would be: a dropped preparation that carried CGKA
        // operations has the document read again, and each holds it loaded after
        for (handle, view) in [(&a_handle, DOC), (&b_handle, DOC + 1)] {
            let made = handle
                .prepare_encrypt(view, vec![Author::new().change("load")])
                .await
                .expect("a member loads and writes the document");
            handle.settle(made.token, true);
        }
        until(async || world.holds(world.us, doc).await && world.holds(b, doc).await).await;

        a_handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .unwrap();

        until(async || !world.holds(b, doc).await).await;
        assert!(
            world.holds(world.us, doc).await,
            "the instance that ran the operation applied it and keeps the document"
        );
        let again = b_handle
            .prepare_encrypt(DOC + 1, vec![Author::new().change("after")])
            .await
            .expect("B loads the document again from the rows");
        assert_eq!(again.epoch, super::locked::epoch(&world, doc).await);
        b_handle.settle(again.token, false);
    })
    .await;
}

/// Law 7: an instance is closed when it has been idle, never while a preparation of it waits for
/// its commit, and opens again from the rows when it is next asked for.
#[tokio::test]
async fn an_idle_instance_is_closed_and_never_with_a_preparation_outstanding() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let idle = Duration::from_millis(20);
    driven_idle(&world, quick(), idle, async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let doc = shared_by(&a_handle, b).await;
        b_handle.name_doc(DOC + 1, doc).await;

        // a preparation waiting for its commit keeps B's instance open however long it is idle
        let held = b_handle
            .prepare_encrypt(DOC + 1, vec![Author::new().change("held")])
            .await
            .expect("B writes");
        tokio::time::sleep(idle * 5).await;
        assert!(
            world.hive.open_instances().contains(&b),
            "an instance is closed with a preparation outstanding"
        );

        // settled, B has nothing out, and its instance goes (A's too, which nothing needs)
        b_handle.settle(held.token, false);
        until(async || !world.hive.open_instances().contains(&b)).await;

        // asked again it opens from the rows, with the document's key state as committed
        let again = b_handle
            .prepare_encrypt(DOC + 1, vec![Author::new().change("again")])
            .await
            .expect("B's instance opens again");
        assert_eq!(again.epoch, super::locked::epoch(&world, doc).await);
        b_handle.settle(again.token, false);
    })
    .await;
}

/// Law 10: one database has one writer. A locked operation of A that the store refuses is rolled
/// back, and since the instances share the Keyline store's record of citations, every instance
/// is dropped with A's: B holds no document in memory, a preparation it had made is lost (its
/// commit, which landed, is read back from the rows), and what both write next is as committed.
#[tokio::test]
async fn a_refused_locked_operation_reopens_every_instance() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let doc = shared_by(&a_handle, b).await;
        b_handle.name_doc(DOC + 1, doc).await;
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        let prepared = b_handle
            .prepare_encrypt(DOC + 1, vec![Author::new().change("before")])
            .await
            .expect("B writes");
        let before = super::locked::epoch(&world, doc).await;

        world.hive.refuse_runs.store(true, Ordering::SeqCst);
        a_handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .expect_err("the run is refused");
        world.hive.refuse_runs.store(false, Ordering::SeqCst);

        assert_eq!(
            super::locked::epoch(&world, doc).await,
            before,
            "the refused operation left the rows as committed"
        );
        assert_eq!(
            world.hive.open_instances(),
            BTreeSet::new(),
            "every instance went with the failed one"
        );
        // B's preparation was made on an instance that is gone: nothing is applied, and the
        // machine settles it without a keyhive call
        b_handle.settle(prepared.token, true);
        for (handle, view) in [(&a_handle, DOC), (&b_handle, DOC + 1)] {
            let made = handle
                .prepare_encrypt(view, vec![Author::new().change("after")])
                .await
                .expect("each individual loads the document again");
            assert_eq!(made.epoch, before);
            handle.settle(made.token, false);
        }
    })
    .await;
}

/// Law 5: a connection as one individual speaks for that individual alone. B and A each found a
/// document and give the same peer standing over it. What a round on A's connection sends the
/// peer is what both the peer and A may see, so it differs from what B's connection sends; and a
/// notification of an event is for a session only if its principal and the local individual both
/// have standing over the event's resource.
#[tokio::test]
async fn a_connection_as_one_individual_sends_and_notifies_only_what_both_may_see() {
    use crate::keyhive_boundary::ServeRequest;
    use crate::keyhive_boundary::Served;

    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let p = peer().await;
    let intro = introduction(&p).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        let a_doc = match a_handle
            .found_document(DOC, None, &Founding::default())
            .await
            .expect("A founds a document")
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };
        let b_doc = match b_handle
            .found_document(DOC + 1, None, &Founding::default())
            .await
            .expect("B founds a document")
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };
        for (by, doc) in [(&a_handle, a_doc), (&b_handle, b_doc)] {
            by.membership(Membership::Add {
                who: p.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .expect("the founder gives the peer standing");
        }

        let sent = async |by: &Mine| match by
            .serve(ServeRequest::EventHashesForAgent(p.id().to_bytes()))
            .await
            .expect("a round reads")
        {
            Served::EventHashesForAgent(hashes) => hashes,
            other => panic!("{other:?}"),
        };
        let (from_a, from_b) = (sent(&a_handle).await, sent(&b_handle).await);
        assert!(
            from_a.difference(&from_b).next().is_some(),
            "A's connection tells what only A may see"
        );
        assert!(
            from_b.difference(&from_a).next().is_some(),
            "and B's what only B may"
        );

        // the notification: the peer's standing is over both documents, A's over one
        let (of_a, of_b) = (
            world.hive.name_event(Identifier::from(a_doc)),
            world.hive.name_event(Identifier::from(b_doc)),
        );
        let events = BTreeSet::from([of_a, of_b]);
        let principal = Identifier::from(p.id());
        assert_eq!(
            world
                .hive
                .eligible(world.us, principal, &events)
                .await
                .unwrap(),
            BTreeSet::from([of_a]),
            "a session of A's node is told of what A may see"
        );
        assert_eq!(
            world.hive.eligible(b, principal, &events).await.unwrap(),
            BTreeSet::from([of_b]),
            "and a session of B's node of what B may"
        );
    })
    .await;
}

/// A keyhive document is one view of an individual. The machine tracks whether a view's document
/// is loaded in the instance, and the instance holds one copy of the document, so two views of
/// one document would be told by an eviction of the one, never of the other, and the other would
/// meet keyhive's `NotLoaded` when it encrypted (what the generator found, as `Denied`, when its
/// three test documents were one keyhive document). The driver refuses to name the second view.
#[tokio::test]
#[should_panic(expected = "an individual has one view of a keyhive document")]
async fn a_second_view_of_one_keyhive_document_by_one_individual_is_refused() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let (_, exit) = driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &scene.events).await.unwrap();
        handle.name_doc(DOC, scene.doc).await;
        handle.name_doc(DOC + 1, scene.doc).await;
    })
    .await;
    drop(exit);
}
