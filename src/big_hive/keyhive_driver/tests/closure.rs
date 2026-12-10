//! The closure filter (`hive::closure`): of the keyhive events a peer hands the hive, only what
//! lies in the ingesting individual's closure is kept. What a peer shares with us, however its
//! batch is shaped, is kept whole; what no grant to us reaches is not kept, whether it is
//! delegations, CGKA operations, prekey operations or pending events, in the rows or at open.

use std::collections::BTreeSet;

use keyhive_codec::traits::Encode;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb;

use super::world::Author;
use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use super::world::sync;
use crate::cipher::Cipher as _;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Sealed;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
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
    let count = async |sql: Sql| -> i64 { sql.query(db).await.unwrap().one().unwrap() };
    (
        count(Sql::new("SELECT count(*) FROM kh_cgka_op")).await,
        count(Sql::new(
            "SELECT count(*) FROM keyline_certificates WHERE subject IS NOT NULL",
        ))
        .await,
        count(Sql::new("SELECT count(*) FROM kh_pending_event")).await,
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

/// After any ingest, no stored delegation lies outside the ingesting individual's reach and the
/// member groups under it, no CGKA operation is of a document outside the reach, and no prekey
/// operation is of an individual no kept event names: shared and unshared documents, a stranger, a
/// group chain, a document held through a group of members, and a card, in one run.
#[tokio::test]
async fn after_any_ingest_nothing_stored_lies_outside_the_reach() {
    let world = World::on(fresh_db().await).await;
    let shared = world.founded().await;
    let stranger = world.unshared().await;
    let third = peer().await;
    let stranger_events = history(&stranger.founder).await;
    let chain = member_chain(&world, Power::Read).await;
    // a batch from the stranger's session that also carries the prekey operations of a third
    // party no kept event names
    let smuggled: Vec<_> = stranger_events
        .iter()
        .take(1)
        .cloned()
        .chain(introduction(&third).await)
        .collect();
    let mixed: Vec<Vec<StaticEvent<Ref>>> = vec![
        stranger_events,
        shared.events.clone(),
        smuggled,
        chain.from_owner.clone(),
        chain.from_member.clone(),
    ];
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
    let subjects = ids(Sql::new(
        "SELECT DISTINCT subject FROM keyline_certificates WHERE subject IS NOT NULL",
    )
    .query(&db)
    .await
    .unwrap()
    .all::<Vec<u8>>()
    .unwrap());
    let docs = ids(Sql::new("SELECT DISTINCT doc_id FROM kh_cgka_op")
        .query(&db)
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    let parties = ids(Sql::new("SELECT audience FROM keyline_certificates WHERE audience IS NOT NULL UNION SELECT issuer FROM keyline_certificates").query(&db)
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    let prekeys = ids(Sql::new("SELECT DISTINCT individual_id FROM kh_prekey_op")
        .query(&db)
        .await
        .unwrap()
        .all::<Vec<u8>>()
        .unwrap());
    // the closure is the reach and the member groups under it: a group with standing over a
    // subject of the reach, whose own delegations are the member chains that prove what its
    // members do there
    let mut closure = reach.clone();
    for subject in &subjects {
        let theirs = keyline_sqlite::positive_reach_in(&reader, *subject)
            .await
            .unwrap();
        if !theirs.is_disjoint(&reach) {
            closure.insert(*subject);
        }
    }
    Database::end_read(reader).await.unwrap();
    assert!(
        subjects.is_subset(&closure),
        "a stored delegation is about a subject outside the reach and its member groups"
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
        let n: i64 = Sql::new("SELECT count(*) FROM kh_pending_event")
            .query(&world.db)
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

/// A document we hold by a direct grant, one of whose members is a group, and a member of that
/// group who wrote to the document: what the owner says to us, what the member holds, and the
/// member's write sealed as a commit of the document.
struct MemberChain {
    group: keyhive_core::principal::group::id::GroupId,
    scene: Scene,
    member: super::world::Peer,
    from_owner: Vec<StaticEvent<Ref>>,
    from_member: Vec<StaticEvent<Ref>>,
    change: Plain,
    sealed: Sealed,
}

/// The owner founds a group with a member and a document with the group as a member, and grants
/// us the document directly (we are in no group). The member learns the document through the
/// group and writes to it.
async fn member_chain(world: &World<Database>, our_power: Power) -> MemberChain {
    let scene = world.unshared().await;
    let (owner, doc) = (&scene.founder, scene.doc);
    let member = peer().await;
    owner
        .ingest_unsorted_static_events(introduction(&member).await)
        .await;
    let group = owner.generate_group(vec![]).await.unwrap();
    owner
        .add_member(
            Identifier::from(member.id()),
            MemberedId::GroupId(group),
            Power::Edit,
        )
        .await
        .unwrap();
    owner
        .add_member(Identifier::from(group), doc, Power::Edit)
        .await
        .unwrap();
    world.grant(&scene, our_power).await;
    sync(owner, &member).await;
    let change = Author::new().change("the member wrote this");
    let encrypted = member
        .try_encrypt_content(doc, change.head.as_bytes(), &[], &change.bytes)
        .await
        .expect("the member encrypts");
    let sealed = Sealed {
        kind: Kind::Commit,
        head: change.head,
        parents: change.parents.clone(),
        blob: encrypted.encrypted_content().encode().into_bytes(),
    };
    MemberChain {
        group,
        from_owner: world.events_for_us(&scene).await,
        from_member: history(&member).await,
        scene,
        member,
        change,
        sealed,
    }
}

/// The document's member chain (document -> group -> member) is the proof of the member's
/// operations on the document, and the delegation that makes the member part of the group is about
/// the group, a subject we have no standing over. We hold the document, so the member's write on it
/// is ours to read, and so is the chain that proves it.
#[tokio::test]
async fn the_member_chain_of_a_document_we_hold_is_kept() {
    let world = World::on(fresh_db().await).await;
    let MemberChain {
        scene,
        from_owner,
        from_member,
        change,
        sealed,
        ..
    } = member_chain(&world, Power::Read).await;
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &from_owner).await.unwrap();
        handle.ingest(SOURCE, &from_member).await.unwrap();
        let Served::PendingEventHashes(pending) = handle
            .serve(ServeRequest::PendingEventHashes)
            .await
            .unwrap()
        else {
            panic!("PendingEventHashes answers PendingEventHashes");
        };
        assert!(
            pending.is_empty(),
            "the member's operations wait on a chain we did not keep: {pending:?}"
        );
        handle.name_doc(DOC, scene.doc).await;
        let opened = handle.decrypt(DOC, vec![sealed]).await;
        assert!(
            matches!(opened.as_deref(), Ok([Opened::Plain(bytes)]) if *bytes == change.bytes),
            "we cannot read the member's write: {opened:?}"
        );
    })
    .await;
}

/// The relay stands on the document, not its member group. Once the relay has the grant, a
/// later round sends only the difference. Removing an editor from that group must reach it
/// without having to resend the delegation that identifies the group.
#[tokio::test]
async fn a_relay_learns_a_group_revocation_after_it_already_holds_the_grant() {
    let world = World::on(fresh_db().await).await;
    let chain = member_chain(&world, Power::Relay).await;
    let editor = Identifier::from(chain.member.id());
    let before: BTreeSet<_> = chain.from_owner.iter().map(StaticEvent::digest).collect();
    chain
        .scene
        .founder
        .revoke_member(editor, false, MemberedId::GroupId(chain.group))
        .await
        .unwrap();
    let delta: Vec<_> = world
        .events_for_us(&chain.scene)
        .await
        .into_iter()
        .filter(|event| !before.contains(&event.digest()))
        .collect();
    assert!(
        delta
            .iter()
            .any(|event| matches!(event, StaticEvent::Revoked(_))),
        "the owner offers the relay the removal"
    );
    assert!(
        !delta
            .iter()
            .any(|event| matches!(event, StaticEvent::Delegated(_))),
        "no grant has to be repeated"
    );
    let power = async || {
        keyline_sqlite::effective_power(&world.db, chain.scene.doc.into(), editor)
            .await
            .unwrap()
    };
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &chain.from_owner).await.unwrap();
        assert_eq!(power().await, Some(Power::Edit));
        handle.ingest(SOURCE, &delta).await.unwrap();
        assert_eq!(
            power().await,
            None,
            "the relay still counts the removed editor"
        );
    })
    .await;
}

/// The member chain is the groups under what we reach, and no more: a group the same member
/// belongs to for a document of someone else's is connected to nothing we reach, and is not kept
/// though the member holds it and hands it to us.
#[tokio::test]
async fn a_members_other_groups_are_not_our_member_chain() {
    let world = World::on(fresh_db().await).await;
    let MemberChain {
        from_owner, member, ..
    } = member_chain(&world, Power::Read).await;
    let other = peer().await;
    other
        .ingest_unsorted_static_events(introduction(&member).await)
        .await;
    let other_group = other.generate_group(vec![]).await.unwrap();
    other
        .add_member(
            Identifier::from(member.id()),
            MemberedId::GroupId(other_group),
            Power::Edit,
        )
        .await
        .unwrap();
    let other_doc = other
        .generate_doc(vec![], nonempty::nonempty![[0; 32]])
        .await
        .unwrap();
    other
        .add_member(Identifier::from(other_group), other_doc, Power::Edit)
        .await
        .unwrap();
    sync(&other, &member).await;
    let from_member = history(&member).await;
    driven(&world, quick(), async |handle, _| {
        handle.ingest(SOURCE, &from_owner).await.unwrap();
        handle.ingest(SOURCE, &from_member).await.unwrap();
    })
    .await;
    let subjects: BTreeSet<Vec<u8>> =
        Sql::new("SELECT DISTINCT subject FROM keyline_certificates WHERE subject IS NOT NULL")
            .query(&world.db)
            .await
            .unwrap()
            .all::<Vec<u8>>()
            .unwrap()
            .into_iter()
            .collect();
    for stranger in [Identifier::from(other_group), Identifier::from(other_doc)] {
        assert!(
            !subjects.contains(stranger.as_bytes().as_slice()),
            "{stranger:?}, a group and a document of someone else's, was kept"
        );
    }
    let (_, _, pending) = stored(&world.db).await;
    assert_eq!(pending, 0, "what was dropped is not pending either");
}

/// A welcome proof is a remote node's, so it may add only the establishment of the group it is
/// for: a proof carrying an unrelated group's events, in a batch with the real ones or alone, is
/// refused whole and leaves no trace, while the real proof is taken.
#[tokio::test]
async fn a_welcome_proof_may_only_establish_its_group() {
    let world = World::on(fresh_db().await).await;
    let invitee = peer().await;
    let group = invitee.generate_group(vec![]).await.unwrap();
    let stranger = peer().await;
    let unrelated = stranger.generate_group(vec![]).await.unwrap();
    assert_ne!(group, unrelated);
    let proof = history(&invitee).await;
    let foreign = history(&stranger).await;
    let group = Identifier::from(group);
    let device = Identifier::from(invitee.id());
    let (taken, _) = driven(&world, quick(), async |handle, _| {
        let mixed: Vec<_> = proof.iter().chain(&foreign).cloned().collect();
        assert_eq!(
            handle.welcome(group, device, &mixed).await,
            Err(crate::keyhive_driver::MembershipError::NotAProof),
            "a proof with another group's events is refused whole"
        );
        assert_eq!(
            handle.welcome(group, device, &foreign).await,
            Err(crate::keyhive_driver::MembershipError::NotAProof),
            "the proof of another group is no proof of this one"
        );
        let flood: Vec<_> = proof
            .iter()
            .cycle()
            .take(crate::keyhive_driver::WELCOME_MAX_EVENTS + 1)
            .cloned()
            .collect();
        assert_eq!(
            handle.welcome(group, device, &flood).await,
            Err(crate::keyhive_driver::MembershipError::NotAProof),
            "a proof past the bound is refused"
        );
        let (_, delegations, pending) = stored(&world.db).await;
        assert_eq!(
            (delegations, pending),
            (0, 0),
            "a refused proof leaves no trace"
        );
        handle.welcome(group, device, &proof).await
    })
    .await;
    taken.expect("the group's own establishment is taken");
    let (_, delegations, _) = stored(&world.db).await;
    assert!(delegations > 0, "the group's founding is kept");
}
