use std::convert::Infallible;

use big_cabinet_core::anchoring::MemberRole;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::service::ContentRole;
use big_cabinet_core::drawer::views::MemberLevel as Level;
use big_hive::MembershipBatch;
use big_hive::NewDoc;
use big_hive::Plan;
use big_hive::Principal;
use keyline::power::Power;

use super::*;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::test_hive::node as test_node;

/// A doc a person's device founds: rooted at Edit in each of `roots`, or in nothing but the
/// device itself when there are none (a doc of one's own). A device is never a root of a doc
/// that has an audience: keyhive lets a history start from a member of a root audience at Edit.
async fn doc(
    hive: &Arc<Hive>,
    device: keyhive_core::principal::individual::id::IndividualId,
    roots: &[Identifier],
) -> DocumentId {
    let edges: Vec<_> = roots
        .iter()
        .map(|root| (Principal::Id(*root), Power::Edit))
        .collect();
    hive.create_doc(
        device,
        NewDoc {
            parents: Vec::new(),
            roots: (!edges.is_empty()).then_some(edges),
            content: None,
            reservation: None,
        },
    )
    .await
    .expect("the doc is founded")
}

/// `by` (an individual of the hive) supplies `doc` into `role`, signing it with their own
/// standing over the doc.
async fn supply(
    hive: &Arc<Hive>,
    by: keyhive_core::principal::individual::id::IndividualId,
    role: GroupKey,
    doc: DocumentId,
) {
    let mut batch = MembershipBatch::new();
    batch.add(node(role), doc, Power::Edit);
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.memberships(by, batch);
    hive.write_docs(plan).await.expect("the supply commits");
}

async fn listed(listing: &Listing, drawer: DrawerId) -> Vec<(DocId, EntryKind, EntryState)> {
    listing
        .entries(drawer)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| (entry.doc, entry.kind, entry.state))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_doc_is_listed_by_its_curators_hidden_by_a_delisting_and_lapses_with_its_signer() {
    let test = test_node(5).await;
    let (hive, db) = (test.hive, test.db);
    let [owner, alice, carla, bob, dana] = [
        test.people[0],
        test.people[1],
        test.people[2],
        test.people[3],
        test.people[4],
    ];
    let reserved = Reserved::new(&hive);
    let owner_realm = owner.founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &owner_realm,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    let reference = founded.reference;
    let open = OpenDrawer::open(&hive, owner_realm, reference.clone())
        .await
        .unwrap();
    let [alice, carla, bob] = [
        alice.invitee(&hive, reference.drawer).await,
        carla.invitee(&hive, reference.drawer).await,
        bob.invitee(&hive, reference.drawer).await,
    ];
    let group = |realm: &Realm| Identifier::from_bytes(realm.group.0).unwrap();
    open.add_curator(group(&alice)).await.unwrap();
    open.add_curator(group(&carla)).await.unwrap();
    // Curators hold no read over Meta (the standard drawer gives it to Members and Relays), so a
    // curator who is to operate the drawer is a member too.
    for curator in [&alice, &carla] {
        open.add_member(group(curator), Level::Edit).await.unwrap();
    }
    open.add_member(group(&bob), Level::Edit).await.unwrap();
    let shared = open.descriptor().role(&RoleKind::Shared).unwrap();
    let drawer_node = node(reference.drawer.node());

    let listing = Listing::open(
        &hive,
        db.clone(),
        crate::keyline_drawers::test_hive::index(&db).await,
    )
    .await
    .unwrap();
    listing.track(&open).await.unwrap();
    assert!(listed(&listing, reference.drawer).await.is_empty());

    // Dana, outside the drawer, supplies a doc of her own into Shared. It is not listed: no
    // curator signed it. (A stranger cannot root a doc in the Drawer node at all any more: only
    // a member of the root audience starts a doc's history.)
    let dana_doc = doc(&hive, dana.device, &[]).await;
    supply(&hive, dana.device, shared, dana_doc).await;
    listing.catch_up().await.unwrap();
    assert!(listed(&listing, reference.drawer).await.is_empty());

    // A curator who owns a doc supplies it: listed Shared. An owner roots a doc in the drawer and
    // a curator attests it: listed Owned.
    let alice_doc = doc(&hive, alice.device, &[]).await;
    supply(&hive, alice.device, shared, alice_doc).await;
    let owned = doc(&hive, owner_realm.device, &[drawer_node]).await;
    let as_alice = OpenDrawer::open(&hive, alice, reference.clone())
        .await
        .unwrap();
    as_alice.attest(owned).await.unwrap();
    listing.catch_up().await.unwrap();
    let id = |doc: DocumentId| crate::hive::doc_id(doc);
    let mut want = vec![
        (id(alice_doc), EntryKind::Shared, EntryState::Listed),
        (id(owned), EntryKind::Owned, EntryState::Listed),
    ];
    want.sort_by_key(|(doc, ..)| doc.clone());
    assert_eq!(listed(&listing, reference.drawer).await, want);
    assert!(
        listed(&listing, reference.drawer)
            .await
            .iter()
            .all(|(doc, ..)| *doc != id(dana_doc))
    );

    // A curator de-lists the owned doc: hidden, and members still reach it.
    let as_carla = OpenDrawer::open(&hive, carla, reference.clone())
        .await
        .unwrap();
    as_carla.delist(owned).await.unwrap();
    listing.catch_up().await.unwrap();
    let state = |entries: Vec<(DocId, EntryKind, EntryState)>, doc: DocumentId| {
        entries
            .into_iter()
            .find(|(d, ..)| *d == id(doc))
            .map(|(.., s)| s)
    };
    assert_eq!(
        state(listed(&listing, reference.drawer).await, owned),
        Some(EntryState::Delisted)
    );
    assert!(
        hive.agent_access_on(group(&bob), Identifier::from(owned))
            .await
            .is_some()
    );

    // Alice's Shared supply must not be adopted. The drawer owns the other
    // document independently: preserve its acceptance and Carla's delisting.
    open.remove_curator(group(&alice)).await.unwrap();
    listing.catch_up().await.unwrap();
    let entries = listing.entries(reference.drawer).await.unwrap();
    let carried = entries.iter().find(|e| e.doc == id(owned)).unwrap();
    assert_eq!(carried.state, EntryState::Delisted);
    assert_eq!(carried.signer, Identifier::from(owner_realm.steward));
    {
        let entry = entries.iter().find(|e| e.doc == id(alice_doc)).unwrap();
        assert_eq!(entry.state, EntryState::Lapsed, "{entry:?}");
        assert_eq!(
            entry.signer,
            Identifier::from(alice.device),
            "the device signed"
        );
    }
    // Historical rows remain visible, but the doc is no longer listed: membership is gone,
    // while write authority stays with keyline (delisting revokes no one's access).
    assert!(
        listing
            .drawers_listing(&id(alice_doc))
            .await
            .unwrap()
            .contains(&reference.drawer)
    );
    assert!(
        !listing
            .is_listed(reference.drawer, &id(alice_doc))
            .await
            .unwrap()
    );

    // A survivor re-signs: listed again. A lapsed entry the user dismisses is gone.
    let carla_signs = OpenDrawer::open(&hive, carla, reference.clone())
        .await
        .unwrap();
    carla_signs.attest(owned).await.unwrap();
    listing.catch_up().await.unwrap();
    assert_eq!(
        state(listed(&listing, reference.drawer).await, owned),
        Some(EntryState::Delisted),
        "listed by Carla again, still hidden by her de-listing"
    );
    listing
        .dismiss(reference.drawer, &id(alice_doc))
        .await
        .unwrap();
    assert_eq!(
        state(listed(&listing, reference.drawer).await, alice_doc),
        None
    );

    // The walk is durable: a second listing over the same database resumes at the cursor.
    drop((open, as_alice, as_carla, carla_signs, listing));
    hive.shutdown().await;
}

/// A curator who becomes a member keeps their access and their place in the member list. What they
/// listed of the drawer's own stays listed, and what they shared from elsewhere lapses from the
/// listing with the seat, though the members still reach it.
#[tokio::test(flavor = "multi_thread")]
async fn a_curator_becomes_a_member_and_back_in_one_step() {
    let test = test_node(3).await;
    let (hive, db) = (test.hive, test.db);
    let reserved = Reserved::new(&hive);
    let owner = test.people[0].founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    let reference = founded.reference;
    let open = OpenDrawer::open(&hive, owner, reference.clone())
        .await
        .unwrap();
    let alice = test.people[1].invitee(&hive, reference.drawer).await;
    let bob = test.people[2].invitee(&hive, reference.drawer).await;
    let who = Identifier::from_bytes(alice.group.0).unwrap();
    let reader = Identifier::from_bytes(bob.group.0).unwrap();
    // both seats at once, as the two separate grants leave somebody
    open.add_member(who, Level::Edit).await.unwrap();
    open.add_curator(who).await.unwrap();
    open.add_member(reader, Level::Read).await.unwrap();

    let listing = Listing::open(
        &hive,
        db.clone(),
        crate::keyline_drawers::test_hive::index(&db).await,
    )
    .await
    .unwrap();
    listing.track(&open).await.unwrap();
    let drawer_node = node(reference.drawer.node());
    let shared = open.descriptor().role(&RoleKind::Shared).unwrap();
    let hers = doc(&hive, alice.device, &[]).await;
    supply(&hive, alice.device, shared, hers).await;
    let owned = doc(&hive, owner.device, &[drawer_node]).await;
    let as_alice = OpenDrawer::open(&hive, alice, reference.clone())
        .await
        .unwrap();
    as_alice.attest(owned).await.unwrap();
    let states = async || {
        listing.catch_up().await.unwrap();
        let entries = listed(&listing, reference.drawer).await;
        [owned, hers].map(|doc| {
            let doc = crate::hive::doc_id(doc);
            entries.iter().find(|(id, ..)| *id == doc).unwrap().2
        })
    };
    assert_eq!(states().await, [EntryState::Listed; 2]);

    let seats = async || {
        let node_of = |role| node(open.role_node(role).unwrap());
        let mut seats = Vec::new();
        for role in [RoleKind::Members, RoleKind::Curators] {
            seats.push(hive.agent_access_on(who, node_of(role)).await);
        }
        let row = open
            .list_members()
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.proxy == alice.group)
            .unwrap();
        assert_eq!(row.removed_at, None);
        (seats, row.role)
    };
    open.set_role(who, ContentRole::MemberRead).await.unwrap();
    assert_eq!(
        seats().await,
        (vec![Some(Power::Read), None], MemberRole::MemberRead)
    );
    assert_eq!(states().await, [EntryState::Listed, EntryState::Lapsed]);
    assert!(
        hive.agent_access_on(reader, Identifier::from(hers))
            .await
            .is_some()
    );
    assert!(!as_alice.is_curator().await.unwrap());

    // the same role again writes nothing
    let version = hive.certificate_version().await;
    open.set_role(who, ContentRole::MemberRead).await.unwrap();
    assert_eq!(hive.certificate_version().await, version);

    open.set_role(who, ContentRole::Curator).await.unwrap();
    assert_eq!(
        seats().await,
        (vec![None, Some(Power::Edit)], MemberRole::Curator)
    );
    assert!(as_alice.is_curator().await.unwrap());
    drop((open, as_alice, listing));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_role_is_permitted_what_it_can_do() {
    use KnownInviteGrantRole as Role;
    let test = test_node(6).await;
    let (hive, db) = (test.hive, test.db);
    let reserved = Reserved::new(&hive);
    let owner = test.people[0].founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    let drawer = founded.reference.drawer;
    let open = OpenDrawer::open(&hive, owner, founded.reference.clone())
        .await
        .unwrap();
    let listing = Listing::open(
        &hive,
        db.clone(),
        crate::keyline_drawers::test_hive::index(&db).await,
    )
    .await
    .unwrap();
    listing.track(&open).await.unwrap();
    let permitted = async |realm: &Realm| {
        let who = Identifier::from_bytes(realm.group.0).unwrap();
        let standing = listing.standing(who, drawer).await.unwrap().unwrap();
        let permitted = listing.permitted(who, drawer, standing).await.unwrap();
        (
            permitted.edit,
            permitted.publish,
            permitted.grant,
            permitted.remove,
        )
    };
    let all = Role::ALL.to_vec();
    assert_eq!(permitted(&owner).await, (true, true, all.clone(), all));
    let content = [Role::MemberRead, Role::MemberEdit, Role::Curator];
    for (person, role, edit, publish) in [
        (1, Role::MemberManager, true, true),
        (2, Role::Curator, true, true),
        (3, Role::MemberEdit, true, false),
        (4, Role::MemberRead, false, false),
        (5, Role::Relay, false, false),
    ] {
        let realm = test.people[person].invitee(&hive, drawer).await;
        let who = Identifier::from_bytes(realm.group.0).unwrap();
        match role {
            Role::MemberManager => open.add_member_manager(who).await,
            Role::Curator => open.add_curator(who).await,
            Role::MemberEdit => open.add_member(who, Level::Edit).await,
            Role::MemberRead => open.add_member(who, Level::Read).await,
            Role::Relay => open.add_relay(who).await,
        }
        .unwrap();
        let (mut grant, mut remove) = (Vec::new(), Vec::new());
        if role == Role::MemberManager {
            remove = content.to_vec();
            grant = [&content[..], &[Role::MemberManager]].concat();
        }
        assert_eq!(
            permitted(&realm).await,
            (edit, publish, grant, remove),
            "{role:?}"
        );
    }
    drop((open, listing));
    hive.shutdown().await;
}
