//! A plan that founds several documents beside the groups of its membership batch
//! ([`Plan::found`] more than once): a new drawer is groups, three documents and their grants in
//! one keyhive run and one transaction, with the documents' identities reserved up front so that
//! the descriptor's content can name the inventories it describes.

use std::sync::Arc;

use automerge::Automerge;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;
use sqlite_rs::Statement;

use super::super::hub_keyhive::Db;
use super::super::multi_individual::hive_of;
use super::super::multi_individual::introduce;
use super::super::nodes::until;
use super::founding::Shaky;
use super::founding::settled;
use crate::BigHive;
use crate::DocReservation;
use crate::GroupRef;
use crate::GroupReservation;
use crate::MembershipBatch;
use crate::NewDoc;
use crate::OpenOptions;
use crate::Plan;
use crate::Roots;
use crate::coordinator::PlanError;
use crate::keyhive_driver::Principal;

/// What a new drawer's plan founds: its groups and its three documents.
struct Drawer {
    owners: GroupRef,
    meta: GroupRef,
    sensitive: GroupRef,
    /// The descriptor, the ciphertext blob inventory and the plaintext inventory.
    descriptor: DocumentId,
    ciphertexts: DocumentId,
    plaintexts: DocumentId,
}

/// The new-drawer plan of `creator`: Owners (the creator at `Admin`), Drawer, Meta and Sensitive
/// under Owners at `Edit`, Members (`member` at `Edit`) and Relays (`relay`) with their grants,
/// and three documents founded under reservations: a descriptor and a ciphertext inventory
/// rooted in Meta and a plaintext inventory rooted in Sensitive, each also naming the founding
/// device at `Edit`. The descriptor's content holds the inventories' ids, which is why the
/// identities are reserved before the descriptor is built (`reservations`, which the caller keeps:
/// a plan that fails is built again under the same ones). The relays read Meta and nothing of
/// Sensitive: ADR 073's ciphertext inventory is read by relays to know what to host, so they hold
/// Meta at `Read` (`Power::Relay` only carries opaque bytes and would not let them read it).
fn new_drawer<D: SqliteDb>(
    hive: &Arc<BigHive<D>>,
    creator: IndividualId,
    member: Option<IndividualId>,
    relay: Option<IndividualId>,
    reservations: &[DocReservation; 3],
) -> (Plan<D>, Drawer) {
    let mut batch = MembershipBatch::new();
    let owners = batch.found_group(Roots::Explicit(vec![(creator.into(), Power::Admin)]), None);
    let drawer = batch.found_group(Roots::Explicit(vec![(owners.into(), Power::Edit)]), None);
    let meta = batch.found_group(Roots::Explicit(vec![(owners.into(), Power::Edit)]), None);
    let sensitive = batch.found_group(Roots::Explicit(vec![(owners.into(), Power::Edit)]), None);
    let members = batch.found_group(Roots::Explicit(vec![(creator.into(), Power::Admin)]), None);
    let relays = batch.found_group(Roots::Explicit(vec![(creator.into(), Power::Admin)]), None);
    batch.add(members, drawer, Power::Edit);
    batch.add(members, meta, Power::Read);
    batch.add(members, sensitive, Power::Read);
    batch.add(relays, meta, Power::Read);
    if let Some(member) = member {
        batch.add(member, members, Power::Edit);
    }
    if let Some(relay) = relay {
        batch.add(relay, relays, Power::Edit);
    }

    let [descriptor, ciphertexts, plaintexts] = reservations;
    let ids = reservations.each_ref().map(DocReservation::id);
    let named = {
        let mut history = Automerge::new();
        history
            .transact::<_, _, automerge::AutomergeError>(|tx| {
                tx.put(
                    ROOT,
                    "ciphertexts",
                    automerge::ScalarValue::Bytes(ids[1].to_bytes().to_vec()),
                )?;
                tx.put(
                    ROOT,
                    "plaintexts",
                    automerge::ScalarValue::Bytes(ids[2].to_bytes().to_vec()),
                )?;
                Ok(())
            })
            .expect("the descriptor's content builds");
        history
    };
    let mut plan = Plan::new(hive);
    for (reservation, group, content) in [
        (descriptor, meta, Some(named)),
        (ciphertexts, meta, None),
        (plaintexts, sensitive, None),
    ] {
        plan.found(
            creator,
            NewDoc {
                roots: Some(vec![
                    (group.into(), Power::Edit),
                    (creator.into(), Power::Edit),
                ]),
                content,
                reservation: Some(reservation),
                ..NewDoc::default()
            },
        )
        .expect("the content is storable");
    }
    plan.memberships(creator, batch);
    let [descriptor, ciphertexts, plaintexts] = ids;
    (
        plan,
        Drawer {
            owners,
            meta,
            sensitive,
            descriptor,
            ciphertexts,
            plaintexts,
        },
    )
}

async fn id_at<D: SqliteDb>(
    hive: &Arc<BigHive<D>>,
    by: IndividualId,
    doc: DocumentId,
    key: &'static str,
) -> Option<DocumentId> {
    let handle = hive
        .get_doc(by, &doc, OpenOptions::default())
        .await
        .expect("the hive runs");
    let bytes = handle
        .read(move |doc| {
            doc.get(ROOT, key)
                .unwrap()
                .map(|(value, _)| value.into_bytes().expect("the id is bytes"))
        })
        .await
        .expect("reads")?;
    Some(DocumentId::from(
        Identifier::from_bytes(bytes.try_into().expect("an id is 32 bytes")).expect("an id"),
    ))
}

/// A new drawer is one plan: its groups, its three documents, with the descriptor's content
/// naming the inventories, exist after one commit; a relay reads the ciphertext inventory and the
/// descriptor, and not the plaintext inventory.
#[tokio::test]
async fn a_new_drawer_founds_its_groups_and_three_documents_in_one_plan() {
    let (hive, who) = hive_of(&[1, 2, 3]).await;
    let [creator, member, relay] = [who[0], who[1], who[2]];
    introduce(&hive, creator, member).await;
    introduce(&hive, creator, relay).await;

    let reservations = [(); 3].map(|()| hive.reserve_doc());
    let (plan, drawer) = new_drawer(&hive, creator, Some(member), Some(relay), &reservations);
    let before = hive.doc_ids().len();
    let out = hive.write_docs(plan).await.expect("the drawer commits");
    for group in [drawer.owners, drawer.meta, drawer.sensitive] {
        out.group(group);
    }

    let held = hive.doc_ids();
    assert_eq!(held.len(), before + 3, "the plan founded three documents");
    for doc in [drawer.descriptor, drawer.ciphertexts, drawer.plaintexts] {
        assert!(held.contains(&doc), "{doc:?} exists after the commit");
    }
    assert_eq!(
        id_at(&hive, creator, drawer.descriptor, "ciphertexts").await,
        Some(drawer.ciphertexts),
        "the descriptor reads back the ciphertext inventory's id"
    );
    assert_eq!(
        id_at(&hive, creator, drawer.descriptor, "plaintexts").await,
        Some(drawer.plaintexts),
        "the descriptor reads back the plaintext inventory's id"
    );

    // the relay reads what Meta holds, once its membership has reached its own view
    until("the relay reads the descriptor", async || {
        id_at(&hive, relay, drawer.descriptor, "ciphertexts").await == Some(drawer.ciphertexts)
    })
    .await;
    let ciphertexts = hive
        .get_doc(relay, &drawer.ciphertexts, OpenOptions::default())
        .await
        .expect("the hive runs");
    ciphertexts
        .read(|doc| doc.get_heads())
        .await
        .expect("the relay reads the ciphertext inventory");
    let plaintexts = hive
        .get_doc(relay, &drawer.plaintexts, OpenOptions::default())
        .await
        .expect("the hive runs");
    assert!(
        matches!(
            plaintexts.read(|doc| doc.get_heads()).await,
            Err(crate::document::Rejected::Unreadable)
        ),
        "the relay holds nothing over the plaintext inventory"
    );
    drop((ciphertexts, plaintexts));
    // a member of Members reads it, through Sensitive
    until("the member reads the plaintext inventory", async || {
        let handle = hive
            .get_doc(member, &drawer.plaintexts, OpenOptions::default())
            .await
            .expect("the hive runs");
        handle.read(|doc| doc.get_heads()).await.is_ok()
    })
    .await;
    hive.shutdown().await;
}

/// A founding keyhive refuses undoes the whole plan and names its position: here the second
/// document, whose roots leave the founder unable to start its history. The reservations the
/// plan was given still hold their keys (nothing committed), so the same plan, corrected, founds
/// both documents under the same identities; and the commit spends them.
#[tokio::test]
async fn a_refused_multi_found_plan_leaves_its_reservations_to_found_again() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [creator, other] = [who[0], who[1]];
    introduce(&hive, creator, other).await;
    let before = hive.doc_ids();
    let reservations = [(); 2].map(|()| hive.reserve_doc());
    let ids = reservations.each_ref().map(DocReservation::id);
    let build = |second_roots: Option<Vec<(Principal, Power)>>| {
        let mut plan = Plan::<Db>::new(&hive);
        plan.found(
            creator,
            NewDoc {
                reservation: Some(&reservations[0]),
                ..NewDoc::default()
            },
        )
        .expect("storable");
        plan.found(
            creator,
            NewDoc {
                roots: second_roots,
                reservation: Some(&reservations[1]),
                ..NewDoc::default()
            },
        )
        .expect("storable");
        let mut batch = MembershipBatch::new();
        batch.found_group(Roots::Admins(vec![]), None);
        plan.memberships(creator, batch);
        plan
    };

    // the founder is not among the roots and holds nothing over `other`
    let refused = build(Some(vec![(other.into(), Power::Edit)]));
    assert_eq!(
        hive.write_docs(refused).await.err(),
        Some(PlanError::Founding { at: 1 })
    );
    assert_eq!(hive.doc_ids(), before, "no document stands");
    assert!(
        reservations
            .iter()
            .all(|reservation| !reservation.is_spent()),
        "a plan that did not commit spent nothing"
    );

    hive.write_docs(build(None))
        .await
        .expect("the corrected plan commits under the same reservations");
    let held = hive.doc_ids();
    assert!(
        ids.iter().all(|id| held.contains(id)),
        "both under the same identities"
    );
    assert!(
        reservations.iter().all(DocReservation::is_spent),
        "the commit dropped the keys"
    );
    hive.shutdown().await;
}

/// A store fault anywhere in the drawer plan's transaction, the commit's last statement
/// included, leaves nothing of it: no document (the reserved identities are unknown after a
/// restart) and no keyhive event of its groups or foundings; the plan that is not broken commits
/// all of it.
#[tokio::test]
async fn a_new_drawer_that_fails_at_a_write_leaves_nothing() {
    let embedder = Shaky::new().await;
    let me = embedder.individual();
    let control = embedder.db.clone();
    let events = async |hive: &Arc<BigHive<sqlite_rs::FaultyDb<Database>>>| {
        hive.keyhive_events_for(me, Identifier::from(me)).await
    };

    // how many statements the plan writes, and what it adds to the keyhive
    let (total, grown) = {
        let hive = settled(&embedder).await;
        let before = events(&hive).await;
        control.disarm();
        let reservations = [(); 3].map(|()| hive.reserve_doc());
        let (plan, drawer) = new_drawer(&hive, me, None, None, &reservations);
        hive.write_docs(plan).await.expect("the drawer commits");
        let after = events(&hive).await;
        assert!(hive.doc_ids().contains(&drawer.descriptor));
        (control.writes(), after.len() - before.len())
    };
    assert!(total > 10, "the plan writes many statements: {total}");
    assert!(
        grown > 0,
        "the plan's groups and documents are keyhive events"
    );

    // The first write, the middle one and the last few (the last of all is the hive's own
    // reaction to the commit, after it, so a fault there finds the plan committed whole).
    let mut broken_before_commit = 0;
    for at in [0, total / 2].into_iter().chain(total - 6..total) {
        let embedder = Shaky::new().await;
        let control = embedder.db.clone();
        let hive = settled(&embedder).await;
        let before = (events(&hive).await, hive.doc_ids());
        let reservations = [(); 3].map(|()| hive.reserve_doc());
        let (plan, drawer) = new_drawer(&hive, me, None, None, &reservations);
        control.arm_statement(at, Statement::Fail);
        let answered = hive.write_docs(plan).await;
        control.disarm();
        drop(hive);

        // after a restart all of it stands or none of it does
        let hive = settled(&embedder).await;
        if answered.is_ok() {
            for doc in [drawer.descriptor, drawer.ciphertexts, drawer.plaintexts] {
                assert!(
                    hive.doc_ids().contains(&doc),
                    "write {at}: the plan committed"
                );
            }
            continue;
        }
        broken_before_commit += 1;
        assert_eq!(hive.doc_ids(), before.1, "no document after write {at}");
        for doc in [drawer.descriptor, drawer.ciphertexts, drawer.plaintexts] {
            assert_eq!(hive.known_as(Identifier::from(doc)).await, None);
        }
        assert_eq!(
            events(&hive).await,
            before.0,
            "no keyhive event after write {at}"
        );
    }
    assert!(
        broken_before_commit >= 2,
        "the plan broke where it was meant to"
    );
}

/// How long the drawer plan holds the exclusive keyhive lock, which is the single writer's hold
/// too (every founding's history is encrypted inside it). Instrumentation: prints the hold.
#[tokio::test]
async fn the_lock_a_new_drawer_holds() {
    let (hive, who) = hive_of(&[1, 2, 3]).await;
    let [creator, member, relay] = [who[0], who[1], who[2]];
    introduce(&hive, creator, member).await;
    introduce(&hive, creator, relay).await;
    for round in 0..3 {
        let reservations = [(); 3].map(|()| hive.reserve_doc());
        let (plan, _) = new_drawer(&hive, creator, Some(member), Some(relay), &reservations);
        crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clear();
        let started = std::time::Instant::now();
        hive.write_docs(plan).await.expect("the drawer commits");
        let wall = started.elapsed();
        let holds = crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clone();
        eprintln!("new drawer {round}: lock hold {holds:?}, plan wall {wall:?}");
        assert!(!holds.is_empty(), "the plan took the exclusive lock");
    }
    hive.shutdown().await;
}

/// Rows beside foundings and no entry at all: the caller's rows (which may record the new
/// documents) run in the plan's transaction and commit with it, or their refusal undoes the
/// foundings.
#[tokio::test]
async fn a_plan_of_empty_foundings_commits_or_aborts_with_its_rows() {
    let (hive, who) = hive_of(&[1]).await;
    let creator = who[0];
    let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    // rows that refuse take the foundings with them
    let mut plan = Plan::<Db, &'static str>::new(&hive);
    let refused = [
        plan.found(creator, NewDoc::default()).unwrap(),
        plan.found(creator, NewDoc::default()).unwrap(),
    ];
    plan.with_rows(|_| Box::pin(async { Err("the caller's own") }));
    assert_eq!(
        hive.write_docs(plan).await.err(),
        Some(PlanError::Rows("the caller's own"))
    );
    assert!(refused.iter().all(|doc| !hive.doc_ids().contains(doc)));

    // rows that succeed run once and commit with the documents
    let mut plan = Plan::<Db, &'static str>::new(&hive);
    let born = [
        plan.found(creator, NewDoc::default()).unwrap(),
        plan.found(creator, NewDoc::default()).unwrap(),
    ];
    let counted = Arc::clone(&ran);
    plan.with_rows(move |_| {
        let counted = Arc::clone(&counted);
        Box::pin(async move {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })
    });
    hive.write_docs(plan).await.expect("the plan commits");
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(born.iter().all(|doc| hive.doc_ids().contains(doc)));
    hive.shutdown().await;
}

/// A role a document names, founded in the same plan as the document: under a group reservation
/// its id is known before the plan runs, so the descriptor's content carries it and the
/// descriptor is rooted in it. A plan refused before its commit leaves the reservation's key for
/// the corrected plan, which founds the role under the same identity, resolves the batch's
/// reference to it, and spends the key.
#[tokio::test]
async fn a_group_founded_under_a_reservation_is_named_by_a_document_of_the_same_plan() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [creator, other] = [who[0], who[1]];
    introduce(&hive, creator, other).await;
    let role: GroupReservation = hive.reserve_group();
    let descriptor = hive.reserve_doc();
    let build = |refused: bool| {
        let mut batch = MembershipBatch::new();
        let members = batch.found_group(
            Roots::Explicit(vec![(creator.into(), Power::Admin)]),
            Some(&role),
        );
        let mut content = Automerge::new();
        content
            .transact::<_, _, automerge::AutomergeError>(|tx| {
                tx.put(
                    ROOT,
                    "members",
                    automerge::ScalarValue::Bytes(Identifier::from(role.id()).to_bytes().to_vec()),
                )?;
                Ok(())
            })
            .expect("the descriptor's content builds");
        // refused: the founder is not among the roots and holds nothing over `other`
        let roots = if refused {
            vec![(other.into(), Power::Edit)]
        } else {
            vec![(members.into(), Power::Edit), (creator.into(), Power::Edit)]
        };
        let mut plan = Plan::<Db>::new(&hive);
        plan.found(
            creator,
            NewDoc {
                roots: Some(roots),
                content: Some(content),
                reservation: Some(&descriptor),
                ..NewDoc::default()
            },
        )
        .expect("storable");
        plan.memberships(creator, batch);
        (plan, members)
    };

    let (refused, _) = build(true);
    assert_eq!(
        hive.write_docs(refused).await.err(),
        Some(PlanError::Founding { at: 0 })
    );
    assert!(!role.is_spent(), "a plan that did not commit spent nothing");

    let (plan, members) = build(false);
    let outputs = hive
        .write_docs(plan)
        .await
        .expect("the corrected plan commits");
    assert_eq!(
        outputs.group(members),
        role.id(),
        "the role has the reserved identity"
    );
    assert!(
        role.is_spent() && descriptor.is_spent(),
        "the commit dropped the keys"
    );
    let role_id = Identifier::from(role.id());
    assert_eq!(
        id_at(&hive, creator, descriptor.id(), "members")
            .await
            .map(Identifier::from),
        Some(role_id),
        "the descriptor names the role it was founded with"
    );
    assert_eq!(
        hive.standing(descriptor.id().into(), &[role_id]).await,
        [Some(Power::Edit)],
        "the role governs the descriptor"
    );
    hive.shutdown().await;
}
