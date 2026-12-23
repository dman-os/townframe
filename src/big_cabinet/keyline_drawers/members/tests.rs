use super::*;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::test_hive::Person;
use crate::keyline_drawers::test_hive::people;
use big_cabinet_core::drawer::node::DocKind;

/// A drawer `founder` founds: its reference, its realm in it and the drawer opened through it.
async fn drawer(hive: &Arc<Hive>, founder: Person) -> (DrawerRef, Realm, OpenDrawer) {
    let reserved = Reserved::new(hive);
    let realm = founder.founder(&reserved);
    let founded = found_drawer(
        hive,
        reserved,
        &realm,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .expect("the drawer is founded");
    let open = OpenDrawer::open(hive, realm, founded.reference.clone())
        .await
        .expect("the founder opens its drawer");
    (founded.reference, realm, open)
}

/// `person`'s realm in the drawer, and the identifier of its group, which is what admits it.
async fn invitee(hive: &Arc<Hive>, person: Person, drawer: DrawerId) -> (Realm, Identifier) {
    let realm = person.invitee(hive, drawer).await;
    (realm, identifier(realm.group))
}

/// What the realm's group holds over `node`.
async fn power(hive: &Hive, realm: &Realm, node: GroupKey) -> Option<Power> {
    hive.agent_access_on(identifier(realm.group), identifier(node))
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_descriptor_reads_back_and_resolves_the_roles() {
    let (hive, who) = people(1).await;
    let (reference, realm, open) = drawer(&hive, who[0]).await;
    for role in RoleKind::FOUNDING {
        assert!(open.descriptor().role(&role).is_some(), "{role:?}");
    }
    // a descriptor that does not name the drawer it was found for is somebody else's
    let (other, other_realm, _) = drawer(&hive, who[0]).await;
    let forged = DrawerRef {
        drawer: other.drawer,
        descriptor: reference.descriptor,
    };
    assert!(matches!(
        OpenDrawer::open(&hive, other_realm, forged).await,
        Err(DrawerError::NotADescriptor)
    ));
    // a held doc with no descriptor in it (here the drawer's main inventory, which is founded
    // empty) reads as a descriptor whose content has not been delivered yet: absent, to be
    // opened again when it moves, and not somebody else's
    let undelivered = DrawerRef {
        drawer: reference.drawer,
        descriptor: open
            .descriptor()
            .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
            .expect("the main inventory is named")
            .clone(),
    };
    assert!(matches!(
        OpenDrawer::open(&hive, realm, undelivered).await,
        Err(DrawerError::Absent)
    ));
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_adds_a_named_inventory_that_members_read_and_nobody_names_twice() {
    let (hive, who) = people(2).await;
    let (reference, owner_realm, mut drawer) = drawer(&hive, who[0]).await;
    let (bob, bob_group) = invitee(&hive, who[1], reference.drawer).await;
    let added = drawer
        .add_inventory("sensitive")
        .await
        .expect("an owner adds one");
    assert_eq!(drawer.descriptor().inventory("sensitive"), Some(&added));
    assert!(matches!(
        drawer.add_inventory("sensitive").await,
        Err(DrawerError::InventoryExists(_))
    ));
    drawer.add_member(bob_group, Level::Read).await.unwrap();
    let inventory = Identifier::from_bytes(added.to_bytes32().unwrap()).unwrap();
    assert_eq!(
        hive.agent_access_on(bob_group, inventory).await,
        Some(Power::Read)
    );
    // the rewrite reads back from the descriptor doc
    let reopened = OpenDrawer::open(&hive, owner_realm, reference)
        .await
        .unwrap();
    assert_eq!(reopened.descriptor().inventory("sensitive"), Some(&added));
    assert!(reopened.descriptor().inventory("main").is_some());
    drop((reopened, drawer, bob));
    hive.shutdown().await;
}

/// The founding seam: every doc the drawer layer founds (the descriptor, the main inventory, an added
/// one) reads back Ready at once, never Missing, and an inventory reads empty.
#[tokio::test(flavor = "multi_thread")]
async fn every_doc_a_drawer_founds_reads_back_ready_and_an_inventory_reads_empty() {
    let (hive, who) = people(1).await;
    let (reference, _realm, mut drawer) = drawer(&hive, who[0]).await;
    let added = drawer.add_inventory("backup").await.unwrap();
    let main = drawer
        .descriptor()
        .inventory("main")
        .expect("founded with the drawer")
        .clone();
    for (doc, inventory) in [
        (reference.descriptor.clone(), false),
        (main, true),
        (added, true),
    ] {
        let id = crate::hive::document_id(&doc).unwrap();
        let handle = hive
            .get_doc(&id, big_hive::OpenOptions::default())
            .await
            .unwrap();
        // a doc founded with no history never becomes ready, so the wait is bounded
        tokio::time::timeout(std::time::Duration::from_secs(5), handle.ready())
            .await
            .unwrap_or_else(|_| panic!("{doc} is not ready"))
            .unwrap();
        assert_eq!(
            handle.availability().await,
            big_hive::Availability::Ready,
            "{doc}"
        );
        if inventory {
            let empty = handle
                .read(|doc| {
                    use automerge::ReadDoc as _;
                    match doc.get(automerge::ROOT, "datums").unwrap() {
                        Some((automerge::Value::Object(automerge::ObjType::Map), datums)) => {
                            doc.keys(datums).count() == 0
                        }
                        _ => false,
                    }
                })
                .await
                .unwrap();
            assert!(empty, "{doc} reads empty");
        }
    }
    drop(drawer);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_admits_a_relay_that_holds_the_drawer_at_relay_and_removes_it() {
    let (hive, who) = people(3).await;
    let (reference, _, open) = drawer(&hive, who[0]).await;
    let (relay, relay_group) = invitee(&hive, who[1], reference.drawer).await;
    let (bob, bob_group) = invitee(&hive, who[2], reference.drawer).await;
    let drawer_node = reference.drawer.node();
    open.add_relay(relay_group).await.unwrap();
    assert_eq!(power(&hive, &relay, drawer_node).await, Some(Power::Relay));
    // only an owner administers Relays
    open.add_member_manager(bob_group).await.unwrap();
    let as_bob = OpenDrawer::open(&hive, bob, reference.clone())
        .await
        .unwrap();
    assert!(matches!(
        as_bob.add_relay(bob_group).await,
        Err(DrawerError::Denied {
            needs: RoleKind::Relays
        })
    ));
    open.remove_relay(relay_group).await.unwrap();
    assert_eq!(power(&hive, &relay, drawer_node).await, None);
    drop((open, as_bob));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn managers_add_and_remove_members_at_levels_and_plain_members_only_invite_provisionally() {
    let (hive, who) = people(5).await;
    let (reference, _, open) = drawer(&hive, who[0]).await;
    let drawer_id = reference.drawer;
    let (manager, manager_group) = invitee(&hive, who[1], drawer_id).await;
    let (bob, bob_group) = invitee(&hive, who[2], drawer_id).await;
    let (carol, carol_group) = invitee(&hive, who[3], drawer_id).await;
    let (dana, dana_group) = invitee(&hive, who[4], drawer_id).await;
    let drawer_node = reference.drawer.node();

    // an owner makes a member manager; only managers add people
    open.add_member_manager(manager_group).await.unwrap();
    let as_manager = OpenDrawer::open(&hive, manager, reference.clone())
        .await
        .unwrap();
    as_manager.add_member(bob_group, Level::Edit).await.unwrap();
    as_manager
        .add_member(carol_group, Level::Read)
        .await
        .unwrap();
    assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
    assert_eq!(power(&hive, &carol, drawer_node).await, Some(Power::Read));

    // a plain member may not add people by default, and invites only at or below their level
    let as_bob = OpenDrawer::open(&hive, bob, reference.clone())
        .await
        .unwrap();
    assert!(matches!(
        as_bob.add_member(dana_group, Level::Read).await,
        Err(DrawerError::Denied {
            needs: RoleKind::Members
        })
    ));
    let as_carol = OpenDrawer::open(&hive, carol, reference.clone())
        .await
        .unwrap();
    assert!(matches!(
        as_carol.invite_provisionally(dana_group, Level::Edit).await,
        Err(DrawerError::Denied { .. })
    ));
    as_bob
        .invite_provisionally(dana_group, Level::Read)
        .await
        .unwrap();
    assert_eq!(power(&hive, &dana, drawer_node).await, Some(Power::Read));

    // a level change is one batch; removal is one certificate and keeps survivors
    as_manager
        .set_level(carol_group, Level::Edit)
        .await
        .unwrap();
    assert!(power(&hive, &carol, drawer_node).await >= Some(Power::Edit));
    as_manager.remove_member(carol_group).await.unwrap();
    assert_eq!(power(&hive, &carol, drawer_node).await, None);
    assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
    drop((open, as_manager, as_bob, as_carol));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_member_manager_rotates_the_classes_and_keeps_the_survivors() {
    let (hive, who) = people(4).await;
    let (reference, _, mut open) = drawer(&hive, who[0]).await;
    let drawer_id = reference.drawer;
    let (alice, alice_group) = invitee(&hive, who[1], drawer_id).await;
    let (frank, frank_group) = invitee(&hive, who[2], drawer_id).await;
    let (bob, bob_group) = invitee(&hive, who[3], drawer_id).await;
    open.add_member_manager(alice_group).await.unwrap();
    open.add_member_manager(frank_group).await.unwrap();
    let as_alice = OpenDrawer::open(&hive, alice, reference.clone())
        .await
        .unwrap();
    as_alice.add_member(bob_group, Level::Edit).await.unwrap();
    let old_members = open.descriptor().role(&RoleKind::Members).unwrap();
    let manager_meta = open.descriptor().role(&RoleKind::ManagerMeta).unwrap();
    assert_eq!(power(&hive, &alice, manager_meta).await, Some(Power::Edit));
    assert_eq!(power(&hive, &frank, manager_meta).await, Some(Power::Edit));
    assert_eq!(power(&hive, &bob, manager_meta).await, None);

    // non-owner manager founds a ManagerMeta doc directly via [(Principal::Id(manager_meta), Edit)]
    let manager_doc = Founding::new()
        .rooted(vec![(Principal::Id(identifier(manager_meta)), Power::Edit)])
        .found(&hive, alice.device)
        .await
        .expect("a non-owner manager founds a ManagerMeta doc");

    // Frank alone accepted and hid a drawer-owned document. Rotating him out
    // must preserve both decisions under a survivor, without moving the root.
    let owned = Founding::new()
        .rooted(vec![(
            Principal::Id(identifier(drawer_id.node())),
            Power::Edit,
        )])
        .found(&hive, frank.device)
        .await
        .unwrap();
    let as_frank = OpenDrawer::open(&hive, frank, reference.clone())
        .await
        .unwrap();
    as_frank.attest(owned).await.unwrap();
    as_frank.delist(owned).await.unwrap();
    // Rotation must use the descriptor heads left by the previous rewrite on this handle.
    open.add_inventory("backup").await.unwrap();
    open.rotate(frank_group).await.unwrap();

    let rotated = OpenDrawer::open(&hive, open.acting, reference.clone())
        .await
        .unwrap();
    assert_eq!(
        rotated.descriptor().role(&RoleKind::ManagerMeta),
        Some(manager_meta),
        "ManagerMeta is non-rotating"
    );
    assert!(rotated.descriptor().inventory("backup").is_some());
    let version = hive.certificate_version().await;
    assert!(
        matches!(
            as_frank.delist(owned).await,
            Err(DrawerError::Denied { .. })
        ),
        "an old handle cannot sign on retired authority"
    );
    assert!(
        matches!(
            as_alice.remove_curator(bob_group).await,
            Err(DrawerError::Denied { .. })
        ),
        "a surviving manager must reopen the new generation too"
    );
    assert_eq!(hive.certificate_version().await, version);
    drop(as_frank);
    let signals = hive.delegations_about(&[owned.into()]).await;
    for role in [
        drawer_id.node(),
        rotated.role_node(RoleKind::Delisted).unwrap(),
    ] {
        assert!(
            signals[&owned.into()].iter().any(|edge| {
                edge.audience == identifier(role)
                    && edge.power == Power::Relay
                    && edge.issuer == Identifier::from(open.acting.steward)
            }),
            "a survivor must preserve the observed decision for {role:?}"
        );
    }
    let new_members = rotated.descriptor().role(&RoleKind::Members).unwrap();
    assert_ne!(
        new_members, old_members,
        "the descriptor names the new generation"
    );
    assert!(power(&hive, &bob, reference.drawer.node()).await >= Some(Power::Edit));
    assert_eq!(
        power(&hive, &alice, new_members).await,
        Some(Power::Admin),
        "Alice still manages"
    );
    assert_eq!(
        power(&hive, &alice, manager_meta).await,
        Some(Power::Edit),
        "surviving manager keeps Edit on ManagerMeta"
    );
    assert!(
        hive.agent_access_on(identifier(alice.group), Identifier::from(manager_doc))
            .await
            >= Some(Power::Edit)
    );
    assert_eq!(
        power(&hive, &frank, new_members).await,
        None,
        "Frank is out of the new Members"
    );
    assert_eq!(
        power(&hive, &frank, manager_meta).await,
        None,
        "removed manager loses ManagerMeta standing"
    );
    let new_managers = rotated
        .descriptor()
        .role(&RoleKind::MemberManagers)
        .unwrap();
    assert_eq!(power(&hive, &frank, new_managers).await, None);
    // the ex-manager reads no metadata any more, so cannot even open the drawer
    assert!(
        OpenDrawer::open(&hive, frank, reference.clone())
            .await
            .is_err()
    );
    // and what he still administers reaches nothing live: revoking Bob from the new Members is
    // refused
    let mut attempt = MembershipBatch::new();
    attempt.revoke(bob_group, group(new_members), true);
    let mut plan = Plan::<_, Infallible>::new(&hive);
    plan.memberships(frank.steward, attempt);
    assert!(hive.write_docs(plan).await.is_err());
    assert!(power(&hive, &bob, reference.drawer.node()).await >= Some(Power::Edit));
    drop((open, as_alice, rotated));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_unknown_roles_without_changing_the_descriptor_or_standing() {
    let (hive, who) = people(2).await;
    let (reference, owner, mut stale) = drawer(&hive, who[0]).await;
    let (manager, manager_group) = invitee(&hive, who[1], reference.drawer).await;
    stale.add_member_manager(manager_group).await.unwrap();
    let managers = stale.role_node(RoleKind::MemberManagers).unwrap();
    let manager_meta = stale.role_node(RoleKind::ManagerMeta).unwrap();

    // A newer build adds a role administered by the current generation of MemberManagers.
    let mut writer = OpenDrawer::open(&hive, owner, reference.clone())
        .await
        .unwrap();
    let reserved = hive.reserve_group();
    let mut batch = MembershipBatch::new();
    batch.found_group(
        Roots::Explicit(vec![(Principal::Id(identifier(managers)), Power::Admin)]),
        Some(&reserved),
    );
    let future_node = key(reserved.id());
    let mut before = writer.descriptor().clone();
    before.roles.push(RoleEntry {
        role: RoleKind::Unknown("futureManagers".into()),
        node: future_node,
        extra: Default::default(),
    });
    writer
        .commit_rewriting(Some(batch), before.clone())
        .await
        .unwrap();
    let mut current = OpenDrawer::open(&hive, owner, reference.clone())
        .await
        .unwrap();
    assert_eq!(current.descriptor(), &before);
    assert_eq!(
        power(&hive, &manager, future_node).await,
        Some(Power::Admin)
    );

    assert!(matches!(
        current.rotate(manager_group).await,
        Err(DrawerError::UnknownRotationRole(role)) if role == "futureManagers"
    ));
    assert_eq!(current.descriptor(), &before);
    // A handle opened before the new role arrived must not erase it with its older descriptor.
    assert!(matches!(
        stale.rotate(manager_group).await,
        Err(DrawerError::Plan(PlanError::Refused {
            why: big_hive::document::Rejected::HeadsMoved { .. },
            ..
        }))
    ));

    let reopened = OpenDrawer::open(&hive, owner, reference).await.unwrap();
    assert_eq!(reopened.descriptor(), &before);
    assert_eq!(
        power(&hive, &manager, manager_meta).await,
        Some(Power::Edit)
    );
    drop((writer, current, stale, reopened));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_is_included_in_a_child_and_cut_by_the_child_alone() {
    let (hive, who) = people(3).await;
    let (parent, _, parent_open) = drawer(&hive, who[0]).await;
    let (bob, bob_group) = invitee(&hive, who[2], parent.drawer).await;
    parent_open
        .add_member(bob_group, Level::Edit)
        .await
        .unwrap();
    let (child, child_realm, mut child_open) = drawer(&hive, who[1]).await;

    // direct inclusion rides the includer's standing; a level above theirs is not theirs to give
    child_open
        .include(parent.drawer, Level::Edit, false)
        .await
        .unwrap();
    assert!(power(&hive, &bob, child.drawer.node()).await >= Some(Power::Edit));
    child_open.cut(parent.drawer, false).await.unwrap();
    assert_eq!(power(&hive, &bob, child.drawer.node()).await, None);

    // through Links: the child's managers include and cut, the parent cannot
    child_open.add_links_role().await.unwrap();
    child_open
        .include(parent.drawer, Level::Read, true)
        .await
        .unwrap();
    assert_eq!(
        power(&hive, &bob, child.drawer.node()).await,
        Some(Power::Read)
    );
    let as_parent_owner = OpenDrawer::open(&hive, child_realm, child.clone())
        .await
        .unwrap();
    assert!(
        as_parent_owner
            .descriptor()
            .role(&RoleKind::Links)
            .is_some()
    );
    child_open.cut(parent.drawer, true).await.unwrap();
    assert_eq!(power(&hive, &bob, child.drawer.node()).await, None);
    drop((parent_open, child_open, as_parent_owner));
    hive.shutdown().await;
}
