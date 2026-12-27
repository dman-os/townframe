//! Several individuals of ours over one database and one driver: each acts as itself and is
//! walled off from the others' secrets, the instances share one Keyline store and so stay
//! coherent, an instance is closed only when nothing depends on it, and one failed locked
//! operation leaves every individual as committed.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use keyhive_codec::traits::Encode;
use keyhive_core::event::static_event::StaticEvent;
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
use crate::keyhive_driver::Roots;
use crate::keyhive_driver::hive::author::Acting;

const SOURCE: u64 = 7;

/// Whether `event` is a root delegation: the subject grounding its own authority, which the
/// delegations issued after it wait for.
fn is_root_delegation(event: &StaticEvent<crate::keyhive_driver::Ref>) -> bool {
    let StaticEvent::Delegated(signed) = event else {
        return false;
    };
    let (issuer, delegation): (Identifier, keyline::delegation::Delegation) =
        keyhive_core::certificate::decode_stored::<_, std::convert::Infallible>(signed)
            .expect("a delegation of the scene decodes");
    issuer == delegation.subject
}

/// A document the first individual founded, with the second made an editor of it at its founding,
/// so that both stand over it and each can load it and write it (the one machine of the document
/// is [`DOC`] whichever of them writes).
async fn shared_by(a: &Mine, b: IndividualId) -> DocumentId {
    let founding = Founding {
        roots: Roots::Admins(Vec::new()),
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

/// Law 3 at the driver: an individual that has no standing over a document cannot write it,
/// although the database is shared. B founds a document and writes it; A, which was never made a
/// member, cannot encrypt to it. Opening is the hive's, not A's: it opens through B.
#[tokio::test]
async fn an_individual_cannot_use_what_only_another_holds() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        match b_handle
            .found_document(DOC + 1, None, &Founding::default())
            .await
            .expect("the founding commits")
        {
            Founded::Document { .. } => {}
            other => panic!("{other:?}"),
        }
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

        // the same document, written as A
        assert!(
            a_handle
                .prepare_encrypt(DOC + 1, vec![Author::new().change("intrusion")])
                .await
                .is_err(),
            "A is no member of the document"
        );
        // opening names no individual: the hive opens what any of its individuals that stands
        // can, which here is B
        let opened = a_handle
            .decrypt(DOC + 1, vec![sealed])
            .await
            .expect("the document opens through the individual that stands over it");
        assert!(matches!(opened[0], Opened::Plain(_)), "{opened:?}");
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
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        // applied, as a landed commit would be: a dropped preparation that carried CGKA
        // operations has the document read again, and each holds it loaded after
        for handle in [&a_handle, &b_handle] {
            let made = handle
                .prepare_encrypt(DOC, vec![Author::new().change("load")])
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
            .prepare_encrypt(DOC, vec![Author::new().change("after")])
            .await
            .expect("B loads the document again from the rows");
        assert_eq!(again.epoch, super::locked::epoch(&world, doc).await);
        b_handle.settle(again.token, false);
        // the dropped preparation read the document again for B and told A's instance, which
        // the notices' receiver (dropped with this body) must outlive
        until(async || !world.holds(b, doc).await && !world.holds(world.us, doc).await).await;
    })
    .await;
}

/// What is in an instance before its document has a name. A's ingest loads the document while the
/// hive has no name for it, so A's machine is told of no loaded document, and the naming comes
/// after. The founder then moves the key and writes under the new one, and B, a sibling, takes in
/// the founder's operations: they are in the rows both read. A's copy must be read again from
/// them, or the content stays closed for the whole hive, since A is the one asked to open it (see
/// `Hive::acting`) and no sibling has opened it whose key it could use.
#[tokio::test]
async fn a_document_loaded_before_it_was_named_is_read_again_after_a_siblings_ingest() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (scene, for_b) = world.founded_with_sibling(b).await;
    driven(&world, quick(), async |a_handle, _notices| {
        let b_handle = a_handle.as_(b);
        a_handle.ingest(SOURCE, &scene.events).await.unwrap();
        b_handle.ingest(SOURCE, &for_b).await.unwrap();
        assert!(
            world.holds(world.us, scene.doc).await && world.holds(b, scene.doc).await,
            "each ingest loads the document, which has no name yet"
        );
        a_handle.name_doc(DOC, scene.doc).await;

        scene
            .founder
            .force_pcs_update(scene.doc)
            .await
            .expect("the founder rotates its key");
        let change = Author::new().change("under the new key");
        let blob = scene
            .founder
            .try_encrypt_content(scene.doc, change.head.as_bytes(), &[], &change.bytes)
            .await
            .expect("the founder writes")
            .encrypted_content()
            .encode()
            .into_bytes();
        let sealed = Sealed {
            kind: Kind::Commit,
            head: change.head,
            parents: change.parents.clone(),
            blob,
        };
        let for_b = world.events_for(b, &scene).await;
        b_handle.ingest(SOURCE, &for_b).await.unwrap();

        assert_eq!(
            world.hive.acting(scene.doc, Acting::Reader).await.unwrap(),
            Some(world.us),
            "the content is opened as A, an admin, and not as B, an editor"
        );
        assert_eq!(
            a_handle.decrypt(DOC, vec![sealed]).await,
            Ok(vec![Opened::Plain(change.bytes)]),
            "A opens what the operations B took in give the key of"
        );
    })
    .await;
}

/// F4 of the multi-individual audit: a write of one individual that rotates the document's key
/// lands (its rows hold the rotation and its leaf secret), and its preparation is then settled as
/// dropped (the outcome of the commit was lost). The writer reads the document again, and so must
/// every sibling that holds it loaded at the old epoch: nothing else moves them, since the rows
/// are the same ones they would read and the epoch they hold is the one before.
#[tokio::test]
async fn a_landed_rotation_settled_as_dropped_makes_the_siblings_reload_too() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let doc = shared_by(&a_handle, b).await;
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        // a membership change, so that the next encryption rotates the key
        a_handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        // B holds the document loaded, at the epoch before the rotation (applied, as a landed
        // commit would be)
        let loaded = b_handle
            .prepare_encrypt(DOC, vec![Author::new().change("loads")])
            .await
            .expect("B loads the document and writes it");
        b_handle.settle(loaded.token, true);
        until(async || world.holds(b, doc).await).await;

        let made = a_handle
            .prepare_encrypt(DOC, vec![Author::new().change("rotates")])
            .await
            .expect("A writes the document");
        assert!(
            !made.rows.cgka_ops.is_empty(),
            "the first write after a membership change rotates"
        );
        let mut commit = super::keys::plan(world.us, doc, &made);
        commit.keyhive = std::collections::BTreeMap::from([(world.us, made.rows.clone())]);
        let verdict = super::keys::executor_of_all(&world)
            .execute(commit)
            .await
            .unwrap();
        assert!(matches!(verdict, crate::executor::Verdict::Committed(_)));
        // the commit landed and its outcome was lost: dropped, never applied
        a_handle.settle(made.token, false);

        let reloaded = tokio::time::timeout(Duration::from_secs(5), async {
            until(async || !world.holds(b, doc).await).await;
        })
        .await;
        assert!(
            reloaded.is_ok(),
            "B still holds the document at the epoch before A's landed rotation"
        );
    })
    .await;
}

/// F7 of the multi-individual audit: a revocation records, for each document, the heads the
/// revoker's hive has applied (its watermark: the author's changes before them stay, the rest are
/// withheld, and a document the revocation does not name fails closed, withholding all of the
/// author's changes). The frontier rows are the hive's, shared by its individuals, so the revoker
/// names every document that a revoked member stood over and a frontier was published for, not
/// only those it holds a view of. B founds a document under a group of A's and publishes a
/// frontier of it; A, with no view of the document, revokes a member of the group.
#[tokio::test]
async fn a_revocation_names_a_document_whose_frontier_the_hive_published_through_a_sibling() {
    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        let group = a_handle
            .found_group(&Founding {
                roots: Roots::Admins(vec![]),
                members: vec![(Identifier::from(third.id()), Power::Edit)],
            })
            .await
            .expect("A founds a group with the third party in it");
        let doc = match b_handle
            .found_document(
                DOC + 1,
                None,
                &Founding {
                    roots: Roots::Admins(vec![group.into()]),
                    members: vec![],
                },
            )
            .await
            .expect("the founding commits")
        {
            Founded::Document { id, .. } => id,
            other => panic!("{other:?}"),
        };
        // B's view published a frontier of the document: its heads are the hive's
        let prepared = b_handle
            .prepare_encrypt(DOC + 1, vec![Author::new().change("a")])
            .await
            .unwrap();
        let mut commit = super::keys::plan(b, doc, &prepared);
        commit.docs[0].doc = DOC + 1;
        commit.keyhive_of(b).content_heads = vec![(doc, vec![[1; 32]])];
        let verdict = super::keys::executor_of_all(&world)
            .execute(commit)
            .await
            .unwrap();
        assert!(matches!(verdict, crate::executor::Verdict::Committed(_)));
        b_handle.settle(prepared.token, true);

        // A holds no view of the document: it revokes through the group
        a_handle
            .membership(Membership::Revoke {
                who: third.id().into(),
                resource: MemberedId::GroupId(group),
                retain_others: false,
            })
            .await
            .expect("A is an admin of its group");

        let tx = world.db.begin_read().await.unwrap();
        let closure = keyline_sqlite::SqliteKeyline::<
            keyhive_core::content::heads::ContentHeads<crate::keyhive_driver::Ref>,
            Database,
        >::new(world.db.clone())
        .verified_closure_in(&tx, group.into())
        .await
        .unwrap();
        <Database as sqlite_rs::SqliteDb>::end_read(tx)
            .await
            .unwrap();
        let named: Vec<bool> = closure
            .into_iter()
            .filter_map(|certificate| match certificate {
                keyline::certificate::VerifiedCertificate::Revocation(signed) => {
                    Some(signed.payload().retain.contains_key(&Identifier::from(doc)))
                }
                keyline::certificate::VerifiedCertificate::Delegation(_) => None,
            })
            .collect();
        assert_eq!(
            named,
            vec![true],
            "the revocation names the document the hive published a frontier of"
        );
    })
    .await;
}

/// F5 of the multi-individual audit: an event that waits on a dependency waits in the instance
/// that ingested it, and the dependency arrives through a sibling (the Keyline and the rows the two
/// share hold it at once). The waiting event is applied when its own instance next ingests,
/// not when what it waits for lands, and a peer does not send it again while it is listed as
/// waiting (`our_pending`), so with nothing else to ingest it stays.
///
/// B must have standing over the document: the closure filter keeps a delegation only when its
/// subject is in the ingesting individual's reach, and an honest peer sends B only what B may
/// see, so what A waits for reaches A through B only when A and B both stand over what it is
/// about. Here the peer makes both of them members of the document and sends B its events.
#[tokio::test]
async fn an_event_waiting_in_one_individual_is_applied_when_a_sibling_ingests_what_it_waits_for() {
    use crate::keyhive_boundary::ServeRequest;
    use crate::keyhive_boundary::Served;

    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (scene, for_b) = world.founded_with_sibling(b).await;
    driven(&world, quick(), async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let pending = async |handle: &Mine| {
            let Served::PendingEventHashes(pending) = handle
                .serve(ServeRequest::PendingEventHashes)
                .await
                .unwrap()
            else {
                panic!("PendingEventHashes answers PendingEventHashes");
            };
            pending
        };
        // what a delegation of the founder's is a dependency of, ingested without it by A
        let at = scene
            .events
            .iter()
            .position(is_root_delegation)
            .expect("the document has a root delegation");
        let rest: Vec<_> = scene
            .events
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != at)
            .map(|(_, event)| event.clone())
            .collect();
        a_handle.ingest(SOURCE, &rest).await.unwrap();
        assert!(
            !pending(&a_handle).await.is_empty(),
            "without the delegation, something of what A ingested waits for it"
        );

        // the delegation arrives through B, which holds standing over the document: the rows and the
        // Keyline hold it now
        b_handle.ingest(SOURCE, &for_b).await.unwrap();
        let settled = tokio::time::timeout(Duration::from_secs(3), async {
            while !pending(&a_handle).await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            settled.is_ok(),
            "A's waiting events still wait for what B ingested"
        );
        crate::keyhive_driver::hive::sibling::waiting_events_are_a_fixpoint(&world.hive)
            .await
            .expect("no open instance holds a waiting event the rows resolve");
    })
    .await;
}

/// The same with A's instance closed when B's ingest lands: nothing is asked of a closed sibling,
/// and when A's instance opens again (here by a read) it replays the waiting events it loads
/// once, without an ingest of its own, since what they wait for is in the rows.
///
/// B has standing over the document for the reason the test above gives (the closure filter).
#[tokio::test]
async fn an_instance_reopened_with_waiting_events_replays_them() {
    use crate::keyhive_boundary::ServeRequest;
    use crate::keyhive_boundary::Served;

    let world = World::on(fresh_db().await).await;
    let b = world.add_individual().await;
    let (scene, for_b) = world.founded_with_sibling(b).await;
    let idle = Duration::from_millis(20);
    driven_idle(&world, quick(), idle, async |a_handle, _| {
        let b_handle = a_handle.as_(b);
        let pending = async |handle: &Mine| {
            let Served::PendingEventHashes(pending) = handle
                .serve(ServeRequest::PendingEventHashes)
                .await
                .unwrap()
            else {
                panic!("PendingEventHashes answers PendingEventHashes");
            };
            pending
        };
        let at = scene
            .events
            .iter()
            .position(is_root_delegation)
            .expect("the document has a root delegation");
        let rest: Vec<_> = scene
            .events
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != at)
            .map(|(_, event)| event.clone())
            .collect();
        a_handle.ingest(SOURCE, &rest).await.unwrap();
        assert!(
            !pending(&a_handle).await.is_empty(),
            "without the delegation, something of what A ingested waits for it"
        );

        // A's instance closes with its waiting events, and the delegation arrives through B
        until(async || !world.hive.open_instances().contains(&world.us)).await;
        b_handle.ingest(SOURCE, &for_b).await.unwrap();

        // A opens again (the read does it) holding what it waited with, and replays it once
        let settled = tokio::time::timeout(Duration::from_secs(3), async {
            while !pending(&a_handle).await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            settled.is_ok(),
            "A's instance opened with waiting events and never replayed them"
        );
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

        // a preparation waiting for its commit keeps B's instance open however long it is idle
        let held = b_handle
            .prepare_encrypt(DOC, vec![Author::new().change("held")])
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
            .prepare_encrypt(DOC, vec![Author::new().change("again")])
            .await
            .expect("B's instance opens again");
        assert_eq!(again.epoch, super::locked::epoch(&world, doc).await);
        b_handle.settle(again.token, false);
        // the dropped preparation tells the hub its siblings' view moved: the notices' receiver
        // is dropped with this body, so wait for it
        until(async || !world.holds(b, doc).await).await;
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
        a_handle.ingest(SOURCE, &intro).await.unwrap();
        let prepared = b_handle
            .prepare_encrypt(DOC, vec![Author::new().change("before")])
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
        for handle in [&a_handle, &b_handle] {
            let made = handle
                .prepare_encrypt(DOC, vec![Author::new().change("after")])
                .await
                .expect("each individual loads the document again");
            assert_eq!(made.epoch, before);
            handle.settle(made.token, false);
        }
        // each dropped preparation read the document again, for its writer and for the sibling,
        // before the notices' receiver is dropped with this body
        until(async || !world.holds(b, doc).await && !world.holds(world.us, doc).await).await;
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

/// A grant reconciles readers into the grantor's CGKA tree, but the delegation and the CGKA
/// operation can reach another replica separately. Checkpoint authorship needs both.
#[tokio::test]
async fn checkpoint_authorship_goes_to_the_highest_standing_with_a_leaf_and_ties_to_the_lowest_id()
{
    use keyhive_crypto::signer::memory::MemorySigner;

    let world = World::on(fresh_db().await).await;
    let a = world.us;
    let b = world
        .add_individual_with(MemorySigner([8; 32].into()))
        .await;
    let c = world
        .add_individual_with(MemorySigner([12; 32].into()))
        .await;
    assert!(
        c < b && b < a,
        "make the lower ID lose to standing and to a missing leaf"
    );
    let (scene, _) = world.founded_with_sibling(b).await;
    let doc = scene.doc;
    world.introduce_to(c, &scene.founder).await;
    let grant = scene
        .founder
        .add_member(c, doc, Power::Admin)
        .await
        .unwrap();
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &scene.events).await.unwrap();
        assert_eq!(
            world.hive.acting(doc, Acting::Author).await.unwrap(),
            Some(a),
            "admin A outranks editor B despite B's lower ID"
        );
        handle
            .membership(Membership::Add {
                who: b.into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Admin,
            })
            .await
            .unwrap();
        assert_eq!(
            world.hive.acting(doc, Acting::Author).await.unwrap(),
            Some(b),
            "B wins the tie between admins with leaves"
        );

        let certificate = StaticEvent::Delegated(grant.delegation.signed().as_ref().clone());
        handle.ingest(SOURCE, &[certificate]).await.unwrap();
        let inst = world.hive.inst(a).await.unwrap();
        let document = inst.keyhive.get_document(doc).await.unwrap();
        assert_eq!(
            document.transitive_members().await.unwrap().get(&c.into()),
            Some(&Power::Admin)
        );
        assert!(!document.cgka_members().await.unwrap().contains(&c));
        assert_eq!(
            world.hive.acting(doc, Acting::Author).await.unwrap(),
            Some(b),
            "C's admin standing and lower ID cannot substitute for a leaf"
        );

        let adds: Vec<_> = grant
            .cgka_ops
            .iter()
            .map(|op| StaticEvent::CgkaOperation(Box::new(op.signed().as_ref().clone())))
            .collect();
        handle.ingest(SOURCE, &adds).await.unwrap();
        assert!(document.cgka_members().await.unwrap().contains(&c));
        assert_eq!(
            world.hive.acting(doc, Acting::Author).await.unwrap(),
            Some(c),
            "C wins the same tie once the grant's CGKA add arrives"
        );
        assert_eq!(
            world.hive.acting(doc, Acting::Reader).await.unwrap(),
            Some(c)
        );
    })
    .await;
}

/// Opening an instance is not guarded (`Hive::inst` says it happens from one place at a time), and
/// its key comes from the embedder, which on a real keyring is asynchronous. Two callers asking
/// for the same closed instance across that wait each open one, and the second to finish replaces
/// the first in the table: whatever the first one's caller loaded into it (a hydrated document) is
/// gone, so a call that believed it loaded fails with `NotLoaded`. The driver's loop does ask
/// twice: it opens an instance it is about to call (`to_open`) while the call, a hydration, opens
/// it itself. This is the interleaving that
/// `an_idle_instance_is_closed_and_never_with_a_preparation_outstanding` meets when its 20 ms
/// idle close lands between the instance's use and the next call ("B writes: Refused": keyhive's
/// `NotFound(NotLoaded(doc))`).
#[tokio::test]
async fn two_openers_of_one_closed_instance_share_the_instance() {
    let world = World::on(fresh_db().await).await;
    world.keys.yield_at_signer();
    let (first, second) = futures::join!(world.hive.inst(world.us), world.hive.inst(world.us));
    assert!(
        std::sync::Arc::ptr_eq(&first.unwrap(), &second.unwrap()),
        "the second opener replaced the instance the first one opened"
    );
}
