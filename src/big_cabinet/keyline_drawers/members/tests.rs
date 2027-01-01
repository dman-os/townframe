use std::convert::Infallible;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::NewDoc;

use super::*;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::signed;
use crate::keyline_drawers::test_hive::Person;
use crate::keyline_drawers::test_hive::people;
use crate::keyline_drawers::test_hive::read_note;
use crate::keyline_drawers::test_hive::write_note;

/// A drawer `founder` founds: its id, its realm in it and the drawer opened through it.
async fn founded_by(hive: &Arc<Hive>, founder: Person) -> (DrawerId, Realm, OpenDrawer) {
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
    let open = OpenDrawer::open(hive, realm)
        .await
        .expect("the founder opens its drawer");
    (founded.drawer, realm, open)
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

async fn entry(open: &OpenDrawer, proxy: GroupKey) -> serde_json::Value {
    use big_cabinet_core::anchoring::DrawerMember;

    use crate::doc::ClaimHistoryResult;
    use crate::doc::HistoryBudget;
    use crate::doc::reconstruct_current_claims;
    use crate::keyline_drawers::invites::doc_ops::read_datum;
    use crate::keyline_drawers::invites::doc_ops::read_hydrated;
    let signer = open.acting().device;
    let member = read_hydrated(open.hive(), &open.descriptor().member_list, move |doc| {
        let key = big_cabinet_core::DatumKey::from_text(
            "org.example.daybook.drawer.member",
            proxy.to_string(),
        )
        .unwrap();
        let verdict = crate::doc::gate::Gate::new(doc, &doc.get_heads()).verify(&key);
        assert!(
            matches!(verdict, crate::doc::gate::Verdict::Accepted { .. }),
            "{verdict:?}"
        );
        let claims =
            reconstruct_current_claims(doc, &key, &doc.get_heads(), HistoryBudget::default())
                .unwrap();
        assert_eq!(claims.len(), 1);
        let ClaimHistoryResult::Accepted(claim) = &claims[0].result else {
            panic!("expected a valid signature")
        };
        assert_eq!(claim.actor_public_key.as_bytes(), &signer.to_bytes());
        read_datum::<DrawerMember>(doc, &proxy.to_string())
    })
    .await
    .unwrap()
    .unwrap()
    .expect("proxy is recorded");
    serde_json::to_value(member).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_descriptor_reads_back_and_resolves_the_roles() {
    let (hive, who) = people(1).await;
    let (drawer, realm, open) = founded_by(&hive, who[0]).await;
    for role in RoleKind::FOUNDING {
        assert!(open.descriptor().role(&role).is_some(), "{role:?}");
    }
    assert_eq!(open.drawer(), drawer);
    let descriptor = open.descriptor().clone();
    drop(open);

    // A descriptor that states another drawer's node isn't one of that drawer, whoever founded it.
    let found = async |stage: &dyn Fn(&DrawerDescriptor) -> Result<Automerge, String>| {
        let reserved = Reserved::new(&hive);
        let owner = who[0].founder(&reserved);
        let new = NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        };
        found_drawer(&hive, reserved, &owner, new, stage)
            .await
            .unwrap();
        OpenDrawer::open(&hive, owner).await
    };
    let borrow = |own: &DrawerDescriptor| {
        let mut borrowed = own.clone();
        borrowed.drawer = descriptor.drawer;
        descriptor_doc::stage(&borrowed)
    };
    assert!(matches!(found(&borrow).await, Err(DrawerError::Absent)));
    // One that holds no descriptor yet is one to open again when it moves.
    let undelivered = |_: &DrawerDescriptor| Ok(crate::hive::seeded_history());
    assert!(matches!(
        found(&undelivered).await,
        Err(DrawerError::Absent)
    ));
    // A copy the owner made names the same node, and the owners never named it.
    let copy = NewDoc {
        content: Some(descriptor_doc::stage(&descriptor).unwrap()),
        ..Default::default()
    };
    let copy = hive.create_doc(realm.steward, copy).await.unwrap();
    let copied = Realm {
        drawer: DrawerId::of(&crate::hive::doc_id(copy)).unwrap(),
        ..realm
    };
    assert!(matches!(
        OpenDrawer::open(&hive, copied).await,
        Err(DrawerError::Absent)
    ));
    assert!(OpenDrawer::open(&hive, realm).await.is_ok());
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_adds_a_named_inventory_that_members_read_and_nobody_names_twice() {
    let (hive, who) = people(2).await;
    let (id, owner_realm, mut drawer) = founded_by(&hive, who[0]).await;
    let (bob, bob_group) = invitee(&hive, who[1], id).await;
    let added = drawer
        .add_inventory("spare")
        .await
        .expect("an owner adds one");
    assert_eq!(drawer.descriptor().inventory("spare"), Some(&added));
    assert!(matches!(
        drawer.add_inventory("spare").await,
        Err(DrawerError::InventoryExists(_))
    ));
    drawer.admit(bob_group, Grant::MemberRead).await.unwrap();
    let inventory = Identifier::from_bytes(added.to_bytes32().unwrap()).unwrap();
    assert_eq!(
        hive.agent_access_on(bob_group, inventory).await,
        Some(Power::Read)
    );
    // the rewrite reads back from the descriptor doc
    let reopened = OpenDrawer::open(&hive, owner_realm).await.unwrap();
    assert_eq!(reopened.descriptor().inventory("spare"), Some(&added));
    assert!(reopened.descriptor().inventory("main").is_some());
    assert_eq!(
        reopened.verified_roster_source().await.unwrap(),
        crate::hive::document_id(drawer.descriptor().roster.as_ref().unwrap()).unwrap()
    );
    drop((reopened, drawer, bob));
    hive.shutdown().await;
}

/// The founding seam: every doc the drawer layer founds (the descriptor, the main inventory, an added
/// one) reads back Ready at once, never Missing, and an inventory reads empty.
#[tokio::test(flavor = "multi_thread")]
async fn every_doc_a_drawer_founds_reads_back_ready_and_an_inventory_reads_empty() {
    let (hive, who) = people(1).await;
    let (id, _realm, mut drawer) = founded_by(&hive, who[0]).await;
    let added = drawer.add_inventory("backup").await.unwrap();
    let main = drawer
        .descriptor()
        .inventory("main")
        .expect("founded with the drawer")
        .clone();
    for (doc, inventory) in [
        (id.doc(), false),
        (drawer.descriptor().roster.clone().unwrap(), false),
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

#[test]
fn concurrent_level_and_removal_merge_without_resurrecting_the_member() {
    use big_cabinet_core::anchoring::DrawerMember;

    use crate::keyline_drawers::invites::doc_ops::read_datum;
    use crate::keyline_drawers::invites::doc_ops::stage_datum;
    use crate::keyline_drawers::invites::doc_ops::write_datum;
    let proxy = GroupKey([7; 32]).to_string();
    let original: DrawerMember = serde_json::from_value(serde_json::json!({
        "role": "memberRead", "removedAt": null,
        "doc": big_cabinet_core::DocId::new([8; 32]),
        "futureField": true
    }))
    .unwrap();
    let mut removal = stage_datum(&proxy, &original).unwrap();
    let mut level = removal.fork();
    for (doc, change) in [
        (&mut removal, Change::Remove(MemberRole::MemberRead)),
        (&mut level, Change::Role(MemberRole::MemberEdit)),
    ] {
        let record = change.apply(Some(original.clone()));
        let mut tx = doc.transaction();
        write_datum(&mut tx, &proxy, &record).unwrap();
        tx.commit();
    }
    removal.merge(&mut level).unwrap();
    let merged = read_datum::<DrawerMember>(&removal, &proxy)
        .unwrap()
        .unwrap();
    assert_eq!(merged.role, MemberRole::MemberEdit);
    assert!(merged.removed_at.is_some());
    assert_eq!(merged.doc, original.doc);
    assert_eq!(merged.extra, original.extra);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_member_list_is_read_by_members_and_only_carried_by_relays_and_parent_drawers() {
    let (hive, who) = people(4).await;
    let (_, _, parent_open) = founded_by(&hive, who[0]).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let value = serde_json::to_value(open.descriptor()).unwrap();
    let list: big_cabinet_core::DocId = serde_json::from_value(value["memberList"].clone())
        .expect("the descriptor names the member list");
    let list = Identifier::from(crate::hive::document_id(&list).unwrap());
    assert_eq!(entry(&open, open.acting().group).await["role"], "owner");
    let (_, relay) = invitee(&hive, who[1], drawer).await;
    let (_, manager) = invitee(&hive, who[2], drawer).await;
    let (_, editor) = invitee(&hive, who[3], drawer).await;
    open.add_relay(relay).await.unwrap();
    open.admit(manager, Grant::MemberManager).await.unwrap();
    open.admit(editor, Grant::MemberEdit).await.unwrap();
    // the parent drawer reads the child's content, and not who is in it
    open.add_links_role().await.unwrap();
    let links = group(open.role_node(RoleKind::Links).unwrap());
    let parent = parent_open.node();
    let mut batch = MembershipBatch::new();
    batch.add(parent, links, Power::Read);
    open.commit(open.acting().steward, batch).await.unwrap();
    let content = open.node();
    assert_eq!(
        hive.agent_access_on(parent, content).await,
        Some(Power::Read)
    );
    assert_eq!(hive.agent_access_on(parent, list).await, Some(Power::Relay));
    assert_eq!(hive.agent_access_on(relay, list).await, Some(Power::Relay));
    assert_eq!(hive.agent_access_on(editor, list).await, Some(Power::Read));
    assert_eq!(hive.agent_access_on(manager, list).await, Some(Power::Edit));
    drop((open, parent_open));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cipher_metadata_is_read_by_members_written_by_curators_and_closed_to_relays() {
    let (hive, who) = people(6).await;
    let (drawer, _, open) = founded_by(&hive, who[0]).await;
    let node = identifier(open.role_node(RoleKind::CipherMeta).unwrap());
    let named = open.cipher_meta_doc().expect("a new drawer names it");
    let doc = Identifier::from(crate::hive::document_id(named).unwrap());
    let (relay, relay_group) = invitee(&hive, who[1], drawer).await;
    let (manager, manager_group) = invitee(&hive, who[2], drawer).await;
    let (editor, editor_group) = invitee(&hive, who[3], drawer).await;
    let (curator, curator_group) = invitee(&hive, who[4], drawer).await;
    let (reader, reader_group) = invitee(&hive, who[5], drawer).await;
    open.add_relay(relay_group).await.unwrap();
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    open.admit(editor_group, Grant::MemberEdit).await.unwrap();
    open.admit(reader_group, Grant::MemberRead).await.unwrap();
    open.admit(curator_group, Grant::Curator).await.unwrap();

    // An Edit member of the drawer still only reads its metadata; Curators+ write it
    // (MemberManagers reaches Edit transitively through Curators, with no direct grant).
    assert_eq!(
        hive.standing(doc, &[manager_group, editor_group, curator_group])
            .await,
        [Some(Power::Edit), Some(Power::Read), Some(Power::Edit)]
    );
    // Inventories grant Edit to Members and Curators so Editors+ can pin blobs they embed,
    // while Read-level members attenuate to Read automatically.
    let main_inv = open.descriptor().inventory("main").unwrap();
    let main_inv_id = Identifier::from(crate::hive::document_id(main_inv).unwrap());
    assert_eq!(
        hive.standing(
            main_inv_id,
            &[reader_group, editor_group, curator_group, relay_group]
        )
        .await,
        [
            Some(Power::Read),
            Some(Power::Edit),
            Some(Power::Edit),
            Some(Power::Read),
        ]
    );
    write_note(&hive, named, curator.device, "by a curator")
        .await
        .expect("a curator writes it");
    write_note(&hive, named, manager.device, "by a manager")
        .await
        .expect("a member manager writes it transitively");
    assert!(
        write_note(&hive, named, editor.device, "by a member")
            .await
            .is_err(),
        "a plain member does not"
    );
    assert_eq!(
        read_note(&hive, named).await.as_deref(),
        Some("by a manager")
    );
    write_note(&hive, main_inv, editor.device, "by an editor")
        .await
        .expect("an Edit member writes inventories");
    assert!(
        write_note(&hive, main_inv, reader.device, "by a reader")
            .await
            .is_err(),
        "a Read member does not write inventories"
    );

    // The relay is seated, and reaches neither the node nor the doc by any path, not even at
    // Relay: its role, its group and both keys of its realm.
    assert_eq!(
        power(&hive, &relay, open.descriptor().drawer).await,
        Some(Power::Relay)
    );
    let seats = [
        identifier(open.role_node(RoleKind::Relays).unwrap()),
        relay_group,
        relay.device.into(),
        relay.steward.into(),
    ];
    let flattened = hive.members_of(&[node, doc], Reach::Flattened).await;
    for resource in [node, doc] {
        assert_eq!(hive.standing(resource, &seats).await, [None; 4]);
        assert!(flattened[&resource].contains_key(&editor.device.into()));
        for seat in seats {
            assert!(!flattened[&resource].contains_key(&seat), "{seat:?}");
        }
    }
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_admits_a_relay_that_holds_the_drawer_at_relay_and_removes_it() {
    let (hive, who) = people(3).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (relay, relay_group) = invitee(&hive, who[1], drawer).await;
    let (bob, bob_group) = invitee(&hive, who[2], drawer).await;
    let drawer_node = open.descriptor().drawer;
    // Pause one enrollment after its checks. The other commits and is then
    // revoked before this old attempt gets to write the grant and its record.
    let pending = open.relay_grant(relay_group).await.unwrap().unwrap();
    open.add_relay(relay_group).await.unwrap();
    assert_eq!(power(&hive, &relay, drawer_node).await, Some(Power::Relay));
    let version = hive.certificate_version().await;
    open.add_relay(relay_group)
        .await
        .expect("idempotent replay");
    assert_eq!(hive.certificate_version().await, version);
    let seat = entry(&open, relay.group).await;
    assert_eq!(seat["role"], "relay");
    assert!(seat["removedAt"].is_null());
    // only an owner administers Relays
    open.admit(bob_group, Grant::MemberManager).await.unwrap();
    let as_bob = OpenDrawer::open(&hive, bob).await.unwrap();
    assert!(matches!(
        as_bob.add_relay(bob_group).await,
        Err(DrawerError::Denied {
            needs: RoleKind::Relays
        })
    ));
    open.remove(relay_group, None).await.unwrap();
    assert_eq!(power(&hive, &relay, drawer_node).await, None);
    let removed = entry(&open, relay.group).await;
    assert_eq!(removed["role"], "relay");
    assert!(!removed["removedAt"].is_null());
    assert!(matches!(
        open.commit_change(pending, relay_group, Change::Grant(MemberRole::Relay), None)
            .await,
        Err(DrawerError::Plan(PlanError::Membership { .. }))
    ));
    assert!(open.add_relay(relay_group).await.is_err());
    assert_eq!(power(&hive, &relay, drawer_node).await, None);
    assert_eq!(entry(&open, relay.group).await, removed);
    drop((open, as_bob));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn managers_add_move_and_remove_members_and_plain_members_do_not() {
    let (hive, who) = people(5).await;
    let (drawer, _, open) = founded_by(&hive, who[0]).await;
    let (manager, manager_group) = invitee(&hive, who[1], drawer).await;
    let (bob, bob_group) = invitee(&hive, who[2], drawer).await;
    let (carol, carol_group) = invitee(&hive, who[3], drawer).await;
    let (_, dana_group) = invitee(&hive, who[4], drawer).await;
    let drawer_node = open.descriptor().drawer;

    // an owner makes a member manager; only managers add people
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    let mut as_manager = OpenDrawer::open(&hive, manager).await.unwrap();
    as_manager
        .admit(bob_group, Grant::MemberEdit)
        .await
        .unwrap();
    as_manager
        .admit(carol_group, Grant::MemberRead)
        .await
        .unwrap();
    assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
    assert_eq!(power(&hive, &carol, drawer_node).await, Some(Power::Read));

    // a plain member may not
    let mut as_bob = OpenDrawer::open(&hive, bob).await.unwrap();
    assert!(matches!(
        as_bob.admit(dana_group, Grant::MemberRead).await,
        Err(DrawerError::Denied {
            needs: RoleKind::Members
        })
    ));
    // a level change is one batch; removal is one certificate and keeps survivors
    as_manager
        .set_role(carol_group, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    assert!(power(&hive, &carol, drawer_node).await >= Some(Power::Edit));
    let updated = entry(&as_manager, carol.group).await;
    assert_eq!(updated["role"], "memberEdit");
    assert!(updated.get("membership").is_none());
    assert!(matches!(
        as_bob
            .set_role(carol_group, AssignableRole::MemberRead, None)
            .await,
        Err(DrawerError::Denied { .. })
    ));
    as_manager.remove(carol_group, None).await.unwrap();
    assert_eq!(power(&hive, &carol, drawer_node).await, None);
    // changing a role is not a way back in
    assert!(matches!(
        as_manager
            .set_role(carol_group, AssignableRole::MemberEdit, None)
            .await,
        Err(DrawerError::NotAMember(who)) if who == MemberId(carol.group)
    ));
    let removed = entry(&as_manager, carol.group).await;
    assert_eq!(removed["role"], "memberEdit");
    assert!(!removed["removedAt"].is_null());
    as_manager
        .admit(carol_group, Grant::MemberRead)
        .await
        .unwrap();
    let readmitted = entry(&as_manager, carol.group).await;
    assert_eq!(readmitted["role"], "memberRead");
    assert!(readmitted["removedAt"].is_null());
    assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
    drop((open, as_manager, as_bob));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roster_edit_follows_current_curators_not_content_editors() {
    let (hive, who) = people(5).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (manager, manager_group) = invitee(&hive, who[1], drawer).await;
    let (curator, curator_group) = invitee(&hive, who[2], drawer).await;
    let (editor, editor_group) = invitee(&hive, who[3], drawer).await;
    let (relay, relay_group) = invitee(&hive, who[4], drawer).await;
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    open.admit(curator_group, Grant::Curator).await.unwrap();
    open.admit(editor_group, Grant::MemberEdit).await.unwrap();
    open.add_relay(relay_group).await.unwrap();

    let source = open.descriptor().roster.clone().unwrap();
    let roster = Identifier::from(crate::hive::document_id(&source).unwrap());
    let old = identifier(open.role_node(RoleKind::Curators).unwrap());
    let devices = [manager, curator, editor, relay].map(|realm| Identifier::from(realm.device));
    let edit = Some(Power::Edit);
    let read = Some(Power::Read);
    assert_eq!(
        hive.standing(roster, &devices).await,
        [edit, edit, read, read]
    );
    let directory = Identifier::from(crate::hive::document_id(&drawer.doc()).unwrap());
    assert_eq!(hive.standing(directory, &devices).await, [read; 4]);
    assert_eq!(power(&hive, &editor, open.descriptor().drawer).await, edit);
    write_note(&hive, &source, manager.device, "before")
        .await
        .unwrap();

    let stale = OpenDrawer::open(&hive, relay).await.unwrap();
    assert_eq!(
        Identifier::from(stale.verified_roster_source().await.unwrap()),
        roster
    );
    open.remove(manager_group, None).await.unwrap();
    // A peer may see the new grants before the directory update. It cannot keep following
    // the old generation on the strength of the unchanged document ID.
    assert!(matches!(
        stale.verified_roster_source().await,
        Err(DrawerError::NotADescriptor)
    ));
    drop(stale);
    let reopened = OpenDrawer::open(&hive, relay).await.unwrap();
    assert_eq!(
        Identifier::from(reopened.verified_roster_source().await.unwrap()),
        roster
    );
    drop(reopened);
    let current = identifier(open.role_node(RoleKind::Curators).unwrap());
    assert_eq!(open.descriptor().roster.as_ref(), Some(&source));
    assert_eq!(hive.standing(roster, &[old, current]).await, [None, edit]);
    assert_eq!(
        hive.standing(roster, &devices).await,
        [None, edit, read, read]
    );
    for denied in [manager, editor, relay] {
        assert!(
            write_note(&hive, &source, denied.device, "denied")
                .await
                .is_err()
        );
    }
    write_note(&hive, &source, curator.device, "survivor")
        .await
        .unwrap();

    // Losing the curator seat must cut Edit even when the same proxy still edits content.
    open.admit(curator_group, Grant::MemberEdit).await.unwrap();
    open.set_role(curator_group, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    assert_eq!(power(&hive, &curator, open.descriptor().drawer).await, edit);
    assert_eq!(
        hive.standing(roster, &[curator.device.into()]).await,
        [read]
    );
    drop(open);
    hive.shutdown().await;
}

async fn assert_roster_rejected(open: &OpenDrawer, manager: Identifier) {
    let hive = open.hive();
    let mut reopened = OpenDrawer::open(hive, *open.acting()).await.unwrap();
    assert_eq!(reopened.descriptor(), open.descriptor());
    let version = hive.certificate_version().await;
    assert!(matches!(
        reopened.verified_roster_source().await,
        Err(DrawerError::NotADescriptor)
    ));
    assert!(matches!(
        reopened.remove(manager, None).await,
        Err(DrawerError::NotADescriptor)
    ));
    assert_eq!(hive.certificate_version().await, version);
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_a_substituted_or_deleted_roster_before_changing_grants() {
    let (hive, who) = people(2).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (manager, manager_group) = invitee(&hive, who[1], drawer).await;
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    let roster = Identifier::from(open.verified_roster_source().await.unwrap());
    // An inventory shares the roots; a different drawer has a real roster. Neither is this
    // directory's source. Deleting the pointer must not bypass verification either.
    let (_, _, other) = founded_by(&hive, who[0]).await;
    let original = open.descriptor().clone();
    for pointer in [
        Some(original.inventories[0].doc.clone()),
        other.descriptor().roster.clone(),
        None,
    ] {
        let mut swapped = original.clone();
        swapped.roster = pointer;
        open.commit_rewriting(Plan::new(&hive), swapped)
            .await
            .unwrap();
        assert_roster_rejected(&open, manager_group).await;
    }
    drop(other);
    assert_eq!(
        hive.standing(roster, &[manager.device.into()]).await,
        [Some(Power::Edit)]
    );
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_member_manager_rotates_the_classes_and_keeps_the_survivors() {
    let (hive, who) = people(4).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (alice, alice_group) = invitee(&hive, who[1], drawer).await;
    let (frank, frank_group) = invitee(&hive, who[2], drawer).await;
    let (bob, bob_group) = invitee(&hive, who[3], drawer).await;
    open.admit(alice_group, Grant::MemberManager).await.unwrap();
    open.admit(frank_group, Grant::MemberManager).await.unwrap();
    let mut as_alice = OpenDrawer::open(&hive, alice).await.unwrap();
    as_alice.admit(bob_group, Grant::MemberEdit).await.unwrap();
    let old_members = open.descriptor().role(&RoleKind::Members).unwrap();
    let manager_meta = open.descriptor().role(&RoleKind::ManagerMeta).unwrap();
    assert_eq!(power(&hive, &alice, manager_meta).await, Some(Power::Edit));
    assert_eq!(power(&hive, &frank, manager_meta).await, Some(Power::Edit));
    assert_eq!(power(&hive, &bob, manager_meta).await, None);
    let old_managers = open.role_node(RoleKind::MemberManagers).unwrap();
    let old_curators = open.role_node(RoleKind::Curators).unwrap();
    let cipher_meta = open.role_node(RoleKind::CipherMeta).unwrap();
    let member_docs = open.role_node(RoleKind::MemberDocs).unwrap();
    let cipher_doc = open.cipher_meta_doc().unwrap().clone();
    let cipher_id = Identifier::from(crate::hive::document_id(&cipher_doc).unwrap());
    assert_eq!(
        hive.standing(cipher_id, &[frank_group, bob_group]).await,
        [Some(Power::Edit), Some(Power::Read)]
    );

    // non-owner manager founds a ManagerMeta doc directly via [(Principal::Id(manager_meta), Edit)]
    let manager_doc = Founding::new()
        .rooted(vec![(Principal::Id(identifier(manager_meta)), Power::Edit)])
        .found(&hive, alice.device)
        .await
        .expect("a non-owner manager founds a ManagerMeta doc");

    // Frank alone listed one document and removed another. The roster is not of his generation, so
    // rotating him out has to leave both statements standing, signed by nobody but him.
    let roster = crate::hive::doc_id(open.verified_roster_source().await.unwrap());
    let mut taken_out = DrawerDocEntry::listed();
    taken_out
        .removals
        .insert("by-frank".into(), "2026-12-31T12:00:00Z".parse().unwrap());
    let by_frank = [(41, DrawerDocEntry::listed()), (42, taken_out)].map(|(target, entry)| {
        let target = big_cabinet_core::DocId::new([target; 32]).to_string();
        (
            DatumKey::from_text(DrawerDocEntry::ID, target).unwrap(),
            serde_json::to_value(entry).unwrap(),
        )
    });
    signed::edit(&hive, frank.device, &roster, by_frank.to_vec())
        .await
        .unwrap();
    let as_frank = OpenDrawer::open(&hive, frank).await.unwrap();
    assert!(as_frank.is_curator().await.unwrap());
    // Rotation must use the descriptor heads left by the previous rewrite on this handle.
    open.add_inventory("backup").await.unwrap();
    open.remove(frank_group, None).await.unwrap();

    let rotated = OpenDrawer::open(&hive, open.acting).await.unwrap();
    assert_eq!(
        rotated.descriptor().role(&RoleKind::ManagerMeta),
        Some(manager_meta),
        "ManagerMeta is non-rotating"
    );
    assert!(rotated.descriptor().inventory("backup").is_some());
    let version = hive.certificate_version().await;
    assert!(
        matches!(as_frank.is_curator().await, Err(DrawerError::Denied { .. })),
        "an old handle has no seat on retired authority"
    );
    let unlisted = (by_frank[0].0.clone(), by_frank[1].1.clone());
    assert!(
        signed::edit(&hive, frank.device, &roster, vec![unlisted])
            .await
            .is_err(),
        "a manager rotated out cannot write the roster"
    );
    assert!(
        matches!(
            as_alice.remove(bob_group, None).await,
            Err(DrawerError::Denied { .. })
        ),
        "a surviving manager must reopen the new generation too"
    );
    assert_eq!(hive.certificate_version().await, version);
    drop(as_frank);
    assert_eq!(
        crate::hive::doc_id(rotated.verified_roster_source().await.unwrap()),
        roster
    );
    for (key, stated) in by_frank {
        assert_eq!(
            signed::read_value(&hive, &roster, key).await.unwrap(),
            Some(stated),
            "what a rotated-out curator stated still counts"
        );
    }
    let new_members = rotated.descriptor().role(&RoleKind::Members).unwrap();
    assert_ne!(
        new_members, old_members,
        "the descriptor names the new generation"
    );
    assert!(power(&hive, &bob, open.descriptor().drawer).await >= Some(Power::Edit));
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
    let list =
        Identifier::from(crate::hive::document_id(&rotated.descriptor().member_list).unwrap());
    assert_eq!(hive.agent_access_on(frank_group, list).await, None);
    assert_eq!(
        hive.agent_access_on(alice_group, list).await,
        Some(Power::Edit)
    );
    // CipherMeta and MemberDocs stay where they were. Only the live generations reach it and its doc; managers
    // read the node as Admins of Members, and hold Edit on the doc alone.
    assert_eq!(
        rotated.role_node(RoleKind::CipherMeta).unwrap(),
        cipher_meta
    );
    assert_eq!(rotated.cipher_meta_doc(), Some(&cipher_doc));
    let new_curators = rotated.role_node(RoleKind::Curators).unwrap();
    let seats = [
        new_managers,
        new_members,
        new_curators,
        old_managers,
        old_members,
        old_curators,
    ]
    .map(identifier);
    assert_eq!(
        rotated.role_node(RoleKind::MemberDocs).unwrap(),
        member_docs
    );
    let [read, edit] = [Power::Read, Power::Edit].map(Some);
    for (node, live) in [
        (identifier(cipher_meta), [read, read, read]),
        (identifier(member_docs), [read, read, read]),
        (cipher_id, [edit, read, edit]),
        (list, [edit, read, read]),
    ] {
        let held = hive.standing(node, &seats).await;
        assert_eq!((&held[..3], &held[3..]), (&live[..], &[None; 3][..]));
    }
    assert_eq!(
        hive.standing(cipher_id, &[frank_group, alice_group, bob_group])
            .await,
        [None, Some(Power::Edit), Some(Power::Read)]
    );
    // Every named inventory (including one added before rotation) transfers its
    // Members/Curators Edit grants and cuts off the old generations.
    for name in ["main", "backup"] {
        let inv = rotated.descriptor().inventory(name).unwrap();
        let inv_id = Identifier::from(crate::hive::document_id(inv).unwrap());
        assert_eq!(
            hive.standing(inv_id, &seats).await,
            [
                Some(Power::Edit),
                Some(Power::Edit),
                Some(Power::Edit),
                None,
                None,
                None
            ],
            "inventory {name}"
        );
    }
    assert!(
        write_note(&hive, &cipher_doc, frank.device, "after removal")
            .await
            .is_err()
    );
    write_note(&hive, &cipher_doc, alice.device, "a survivor")
        .await
        .expect("a surviving manager still writes it");
    let former = entry(&rotated, frank.group).await;
    assert_eq!(former["role"], "memberManager");
    assert!(!former["removedAt"].is_null());
    let mut survivor = OpenDrawer::open(&hive, alice).await.unwrap();
    survivor
        .set_role(bob_group, AssignableRole::MemberRead, None)
        .await
        .unwrap();
    assert_eq!(entry(&survivor, bob.group).await["role"], "memberRead");
    survivor
        .set_role(bob_group, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    drop(survivor);
    // the ex-manager reads no metadata any more, so cannot even open the drawer
    assert!(OpenDrawer::open(&hive, frank).await.is_err());
    // and what he still administers reaches nothing live: revoking Bob from the new Members is
    // refused
    let mut attempt = MembershipBatch::new();
    attempt.revoke(bob_group, group(new_members), true);
    let mut plan = Plan::<_, Infallible>::new(&hive);
    plan.memberships(frank.steward, attempt);
    assert!(hive.write_docs(plan).await.is_err());
    assert!(power(&hive, &bob, open.descriptor().drawer).await >= Some(Power::Edit));
    drop((open, as_alice, rotated));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_founding_roster_blocks_rotation_even_if_the_real_pointer_is_added_later() {
    let (hive, who) = people(2).await;
    let reserved = Reserved::new(&hive);
    let owner = who[0].founder(&reserved);
    // Found the actual seeded source and its grants, but omit its ID from the first change.
    let mut source = None;
    let drawer = found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        |descriptor| {
            let mut unbound = descriptor.clone();
            source = unbound.roster.take();
            descriptor_doc::stage(&unbound)
        },
    )
    .await
    .unwrap()
    .drawer;
    let mut open = OpenDrawer::open(&hive, owner).await.unwrap();
    let (_, manager) = invitee(&hive, who[1], drawer).await;
    open.admit(manager, Grant::MemberManager).await.unwrap();
    assert_roster_rejected(&open, manager).await;

    let mut with_pointer = open.descriptor().clone();
    with_pointer.roster = Some(source.unwrap());
    open.commit_rewriting(Plan::new(&hive), with_pointer)
        .await
        .unwrap();
    assert_roster_rejected(&open, manager).await;
    drop(open);
    hive.shutdown().await;
}

async fn assert_cipher_rotation_refused(
    open: &OpenDrawer,
    manager: Identifier,
    original: &big_cabinet_core::DocId,
    case: &str,
) {
    let hive = open.hive();
    let mut current = OpenDrawer::open(hive, *open.acting()).await.unwrap();
    assert_eq!(current.descriptor(), open.descriptor(), "{case}");
    // The roster is still genuine. It is the independent grant on the original
    // member-only document that rotation must not silently leave behind.
    current.verified_roster_source().await.unwrap();
    let cipher_meta = Identifier::from(crate::hive::document_id(original).unwrap());
    let seats = [manager];
    let before = hive.standing(cipher_meta, &seats).await;
    assert_eq!(before, [Some(Power::Edit)], "{case}");
    let version = hive.certificate_version().await;
    // Rotation itself is what must refuse a substituted binding: `remove` checks seats first and
    // would report the substituted role node as a missing member before reaching this check.
    let result = current.rotate(manager, None, None).await;
    let after = hive.standing(cipher_meta, &seats).await;
    assert!(
        matches!(result, Err(DrawerError::NotADescriptor)),
        "{case}: rotation returned {result:?}; manager now holds {after:?}"
    );
    assert_eq!(hive.certificate_version().await, version, "{case}");
    assert_eq!(after, before, "{case}");
    let reopened = OpenDrawer::open(hive, *open.acting()).await.unwrap();
    assert_eq!(reopened.descriptor_heads, open.descriptor_heads, "{case}");
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_a_deleted_or_substituted_cipher_binding() {
    let (hive, who) = people(2).await;
    let (_, _, other) = founded_by(&hive, who[0]).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (_, manager) = invitee(&hive, who[1], drawer).await;
    open.admit(manager, Grant::MemberManager).await.unwrap();
    let original = open.cipher_meta_doc().unwrap().clone();
    let directory = open.descriptor().clone();
    let mut no_doc = directory.clone();
    no_doc.cipher_meta = None;
    let mut no_role = directory.clone();
    no_role
        .roles
        .retain(|entry| entry.role != RoleKind::CipherMeta);
    let mut neither = no_role.clone();
    neither.cipher_meta = None;
    let mut substituted = directory.clone();
    substituted.cipher_meta = other.cipher_meta_doc().cloned();
    let mut duplicate = directory.clone();
    duplicate.roles.push(
        directory
            .roles
            .iter()
            .find(|entry| entry.role == RoleKind::CipherMeta)
            .unwrap()
            .clone(),
    );
    let mut aliased = directory.clone();
    aliased
        .roles
        .iter_mut()
        .find(|entry| entry.role == RoleKind::Members)
        .unwrap()
        .node = open.role_node(RoleKind::Curators).unwrap();
    let replace = |kind| {
        let mut changed = directory.clone();
        let entry = changed
            .roles
            .iter_mut()
            .find(|entry| entry.role == kind)
            .unwrap();
        entry.node = other.role_node(kind).unwrap();
        changed
    };
    for (case, changed) in [
        ("deleted pointer", no_doc),
        ("deleted pointer and role", neither),
        ("deleted role", no_role),
        ("another document", substituted),
        ("duplicate role", duplicate),
        ("another role", replace(RoleKind::CipherMeta)),
        (
            "another managers generation",
            replace(RoleKind::MemberManagers),
        ),
        ("another members generation", replace(RoleKind::Members)),
        ("members role aliases curators", aliased),
    ] {
        open.commit_rewriting(Plan::new(&hive), changed)
            .await
            .unwrap();
        assert_cipher_rotation_refused(&open, manager, &original, case).await;
    }
    drop((other, open));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_winning_founding_pointer_does_not_resolve_a_concurrent_conflict() {
    use automerge::ActorId;
    let (hive, who) = people(1).await;
    let reserved = Reserved::new(&hive);
    let owner = who[0].founder(&reserved);
    found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        |original| {
            let mut doc = descriptor_doc::stage(original)?;
            let mut changed = original.clone();
            changed.cipher_meta = None;
            let mut tx = doc.transaction();
            descriptor_doc::write(&mut tx, &changed)?;
            tx.commit();
            let mut other = doc.fork();
            changed.cipher_meta = Some(original.member_list.clone());
            for (branch, actor, value) in [(&mut doc, 2u8, original), (&mut other, 1u8, &changed)] {
                branch.set_actor(ActorId::from([actor; 32]));
                let mut tx = branch.transaction();
                descriptor_doc::write(&mut tx, value)?;
                tx.commit();
            }
            doc.merge(&mut other).unwrap();
            assert_eq!(descriptor_doc::read(&doc)?.as_ref(), Some(original));
            Ok::<_, String>(doc)
        },
    )
    .await
    .unwrap();
    let open = OpenDrawer::open(&hive, owner).await.unwrap();
    assert!(open.descriptor().cipher_meta.is_some());
    assert!(
        open.cipher_meta_doc().is_none(),
        "trusted a conflicted winner"
    );
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_a_real_cipher_pointer_added_only_after_founding() {
    let (hive, who) = people(2).await;
    let reserved = Reserved::new(&hive);
    let owner = who[0].founder(&reserved);
    // Leave the role, physical document and grants intact; only the founding
    // descriptor omits the pointer. The current directory will look complete.
    let mut source = None;
    let drawer = found_drawer(
        &hive,
        reserved,
        &owner,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        |descriptor| {
            let mut unbound = descriptor.clone();
            source = unbound.cipher_meta.take();
            descriptor_doc::stage(&unbound)
        },
    )
    .await
    .unwrap()
    .drawer;
    let mut open = OpenDrawer::open(&hive, owner).await.unwrap();
    let (_, manager) = invitee(&hive, who[1], drawer).await;
    open.admit(manager, Grant::MemberManager).await.unwrap();
    let original = source.unwrap();
    let mut changed = open.descriptor().clone();
    changed.cipher_meta = Some(original.clone());
    open.commit_rewriting(Plan::new(&hive), changed)
        .await
        .unwrap();
    assert_cipher_rotation_refused(&open, manager, &original, "late pointer").await;
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_unknown_roles_without_changing_the_descriptor_or_standing() {
    let (hive, who) = people(2).await;
    let (drawer, owner, mut stale) = founded_by(&hive, who[0]).await;
    let (manager, manager_group) = invitee(&hive, who[1], drawer).await;
    stale
        .admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    let managers = stale.role_node(RoleKind::MemberManagers).unwrap();
    let manager_meta = stale.role_node(RoleKind::ManagerMeta).unwrap();

    // A newer build adds a role administered by the current generation of MemberManagers.
    let mut writer = OpenDrawer::open(&hive, owner).await.unwrap();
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
    let mut plan = Plan::new(&hive);
    plan.memberships(owner.steward, batch);
    writer.commit_rewriting(plan, before.clone()).await.unwrap();
    let mut current = OpenDrawer::open(&hive, owner).await.unwrap();
    assert_eq!(current.descriptor(), &before);
    assert_eq!(
        power(&hive, &manager, future_node).await,
        Some(Power::Admin)
    );

    assert!(matches!(
        current.remove(manager_group, None).await,
        Err(DrawerError::UnknownRotationRole(role)) if role == "futureManagers"
    ));
    assert_eq!(current.descriptor(), &before);
    // A handle opened before the new role arrived must not erase it with its older descriptor.
    assert!(matches!(
        stale.remove(manager_group, None).await,
        Err(DrawerError::Plan(PlanError::Refused {
            why: big_hive::document::Rejected::HeadsMoved { .. },
            ..
        }))
    ));

    let reopened = OpenDrawer::open(&hive, owner).await.unwrap();
    assert_eq!(reopened.descriptor(), &before);
    assert_eq!(
        power(&hive, &manager, manager_meta).await,
        Some(Power::Edit)
    );
    assert!(entry(&reopened, manager.group).await["removedAt"].is_null());
    drop((writer, current, stale, reopened));
    hive.shutdown().await;
}

/// A curator who becomes a member keeps their access and their place in the member list.
#[tokio::test(flavor = "multi_thread")]
async fn a_curator_becomes_a_member_and_back_in_one_step() {
    use big_cabinet_core::anchoring::MemberRole;

    let (hive, who) = people(2).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (alice, group) = invitee(&hive, who[1], drawer).await;
    // both seats at once, as the two separate grants leave somebody
    open.admit(group, Grant::MemberEdit).await.unwrap();
    open.admit(group, Grant::Curator).await.unwrap();
    let as_alice = OpenDrawer::open(&hive, alice).await.unwrap();
    assert!(as_alice.is_curator().await.unwrap());
    let seats = async |open: &OpenDrawer| {
        let mut seats = Vec::new();
        for role in [RoleKind::Members, RoleKind::Curators] {
            seats.push(power(&hive, &alice, open.role_node(role).unwrap()).await);
        }
        let row = open
            .list_members()
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.member == MemberId(alice.group))
            .unwrap();
        assert_eq!(row.removed_at, None);
        (seats, row.role)
    };
    open.set_role(group, AssignableRole::MemberRead, None)
        .await
        .unwrap();
    let as_member = (vec![Some(Power::Read), None], MemberRole::MemberRead);
    assert_eq!(seats(&open).await, as_member);
    assert!(!as_alice.is_curator().await.unwrap());

    // the same role again writes nothing
    let version = hive.certificate_version().await;
    open.set_role(group, AssignableRole::MemberRead, None)
        .await
        .unwrap();
    assert_eq!(hive.certificate_version().await, version);

    open.set_role(group, AssignableRole::Curator, None)
        .await
        .unwrap();
    let as_curator = (vec![None, Some(Power::Edit)], MemberRole::Curator);
    assert_eq!(seats(&open).await, as_curator);
    assert!(as_alice.is_curator().await.unwrap());
    drop((open, as_alice));
    hive.shutdown().await;
}

pub(in crate::keyline_drawers) async fn found_test_shard(
    hive: &Arc<Hive>,
    owner: Realm,
    open: &OpenDrawer,
    extra_editor: Option<Identifier>,
) -> (big_cabinet_core::DocId, DocumentId) {
    let owners = open.role_node(RoleKind::Owners).unwrap();
    let clear_meta = open.role_node(RoleKind::ClearMeta).unwrap();
    let curators = open.role_node(RoleKind::Curators).unwrap();
    let reserved = hive.reserve_doc();
    let doc = reserved.id();
    let id = crate::hive::doc_id(doc);
    let mut roots = vec![
        (Principal::Id(identifier(clear_meta)), Power::Read),
        (Principal::Id(identifier(owners)), Power::Edit),
    ];
    if let Some(extra) = extra_editor {
        roots.push((Principal::Id(extra), Power::Edit));
    }
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.found(
        owner.steward,
        Founding::new()
            .rooted(roots)
            .with_history(crate::hive::seeded_history())
            .reserved(&reserved)
            .into_new_doc(),
    )
    .expect("a seeded shard is storable");
    let mut batch = MembershipBatch::new();
    batch.add(identifier(curators), doc, Power::Edit);
    plan.memberships(owner.steward, batch);
    hive.write_docs(plan).await.unwrap();
    (id, doc)
}

pub(in crate::keyline_drawers) async fn link_test_shard(
    hive: &Arc<Hive>,
    writer: IndividualId,
    from: DocumentId,
    target: &big_cabinet_core::DocId,
) {
    use big_cabinet_core::DatumKey;
    use big_cabinet_core::datum::DatumMember;
    use big_cabinet_core::drawer::DrawerRosterShard;

    let key = DatumKey::from_text(DrawerRosterShard::ID, target.to_string())
        .expect("a valid shard link slot");
    let value = serde_json::to_value(DrawerRosterShard::link()).unwrap();
    let from_id = crate::hive::doc_id(from);
    crate::keyline_drawers::signed::edit(hive, writer, &from_id, vec![(key, value)])
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn chained_roster_shards_verify_deduplicate_diamonds_and_rotate_all_shards() {
    let (hive, who) = people(4).await;
    let (drawer, owner, mut open) = founded_by(&hive, who[0]).await;
    let (_manager, manager_group) = invitee(&hive, who[1], drawer).await;
    let (old_curator, old_curator_group) = invitee(&hive, who[2], drawer).await;
    let (new_curator, new_curator_group) = invitee(&hive, who[3], drawer).await;
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    open.admit(old_curator_group, Grant::Curator).await.unwrap();
    open.admit(new_curator_group, Grant::Curator).await.unwrap();
    let old_curators_node = open.role_node(RoleKind::Curators).unwrap();
    let root = open.verified_roster_source().await.unwrap();

    // Diamond: root -> a -> c, root -> b -> c
    let (id_a, doc_a) = found_test_shard(&hive, owner, &open, None).await;
    let (id_b, doc_b) = found_test_shard(&hive, owner, &open, None).await;
    let (id_c, doc_c) = found_test_shard(&hive, owner, &open, None).await;
    link_test_shard(&hive, old_curator.device, root, &id_a).await;
    link_test_shard(&hive, old_curator.device, root, &id_b).await;
    link_test_shard(&hive, old_curator.device, doc_a, &id_c).await;
    link_test_shard(&hive, old_curator.device, doc_b, &id_c).await;

    let chain = open.verified_roster_chain().await.unwrap();
    assert_eq!(chain.len(), 4, "diamond shard c is deduplicated");
    assert_eq!(chain[0], root);
    for doc in [root, doc_a, doc_b, doc_c] {
        assert!(chain.contains(&doc));
    }

    open.remove(manager_group, None).await.unwrap();
    let new_curators_node = open.role_node(RoleKind::Curators).unwrap();
    assert_ne!(new_curators_node, old_curators_node);

    // Every shard in the chain now grants Edit to new Curators and not old Curators.
    for doc in [root, doc_a, doc_b, doc_c] {
        assert_eq!(
            hive.standing(
                Identifier::from(doc),
                &[identifier(old_curators_node), identifier(new_curators_node)],
            )
            .await,
            [None, Some(Power::Edit)]
        );
        // Curators who stay can still write every shard through the new generation.
        let id = crate::hive::doc_id(doc);
        write_note(&hive, &id, old_curator.device, "post-rotation")
            .await
            .unwrap();
        write_note(&hive, &id, new_curator.device, "post-rotation-2")
            .await
            .unwrap();
    }
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chained_roster_shards_reject_cycles_depth_limits_reserved_docs_and_extra_editors() {
    // 1. Cycle: root -> a -> root
    {
        let (hive, who) = people(2).await;
        let (drawer, owner, mut open) = founded_by(&hive, who[0]).await;
        let (_, manager_group) = invitee(&hive, who[1], drawer).await;
        open.admit(manager_group, Grant::MemberManager)
            .await
            .unwrap();
        let root = open.verified_roster_source().await.unwrap();
        let root_id = crate::hive::doc_id(root);
        let (id_a, doc_a) = found_test_shard(&hive, owner, &open, None).await;
        link_test_shard(&hive, owner.device, root, &id_a).await;
        link_test_shard(&hive, owner.device, doc_a, &root_id).await;
        assert!(matches!(
            open.verified_roster_chain().await,
            Err(DrawerError::NotADescriptor)
        ));
        assert!(matches!(
            open.remove(manager_group, None).await,
            Err(DrawerError::NotADescriptor)
        ));
        drop(open);
        hive.shutdown().await;
    }

    // 2. Extra permanent editor root on a linked shard
    {
        let (hive, who) = people(2).await;
        let (drawer, owner, open) = founded_by(&hive, who[0]).await;
        let (_, extra) = invitee(&hive, who[1], drawer).await;
        let root = open.verified_roster_source().await.unwrap();
        let (bad_id, _) = found_test_shard(&hive, owner, &open, Some(extra)).await;
        link_test_shard(&hive, owner.device, root, &bad_id).await;
        assert!(matches!(
            open.verified_roster_chain().await,
            Err(DrawerError::NotADescriptor)
        ));
        drop(open);
        hive.shutdown().await;
    }

    // 3. Reserved doc collision (pointing a shard link at cipher_meta)
    {
        let (hive, who) = people(1).await;
        let (_, owner, open) = founded_by(&hive, who[0]).await;
        let root = open.verified_roster_source().await.unwrap();
        let cipher_meta = open.cipher_meta_doc().unwrap().clone();
        link_test_shard(&hive, owner.device, root, &cipher_meta).await;
        assert!(matches!(
            open.verified_roster_chain().await,
            Err(DrawerError::NotADescriptor)
        ));
        drop(open);
        hive.shutdown().await;
    }

    // 4. Hop limit exceeded (MAX_ROSTER_SHARD_DEPTH + 1)
    {
        let (hive, who) = people(1).await;
        let (_, owner, open) = founded_by(&hive, who[0]).await;
        let mut prev = open.verified_roster_source().await.unwrap();
        for _ in 0..=super::directory::MAX_ROSTER_SHARD_DEPTH {
            let (next_id, next_doc) = found_test_shard(&hive, owner, &open, None).await;
            link_test_shard(&hive, owner.device, prev, &next_id).await;
            prev = next_doc;
        }
        assert!(matches!(
            open.verified_roster_chain().await,
            Err(DrawerError::NotADescriptor)
        ));
        drop(open);
        hive.shutdown().await;
    }

    // 5. Missing/unfounded linked shard returns Absent
    {
        let (hive, who) = people(1).await;
        let (_, owner, open) = founded_by(&hive, who[0]).await;
        let root = open.verified_roster_source().await.unwrap();
        let missing = crate::hive::doc_id(hive.reserve_doc().id());
        link_test_shard(&hive, owner.device, root, &missing).await;
        assert!(matches!(
            open.verified_roster_chain().await,
            Err(DrawerError::Absent)
        ));
        // The ones there are to fetch are still asked for.
        let (there, shard) = found_test_shard(&hive, owner, &open, None).await;
        link_test_shard(&hive, owner.device, root, &there).await;
        assert_eq!(open.linked_rosters().await.unwrap(), [root, shard]);
        drop(open);
        hive.shutdown().await;
    }

    // 6. Unsigned raw map edit under rosterShard/<docId> is ignored (never followed as a link)
    {
        use big_cabinet_core::datum::DatumMember;

        let (hive, who) = people(1).await;
        let (_, owner, open) = founded_by(&hive, who[0]).await;
        let root = open.verified_roster_source().await.unwrap();
        let unlinked = crate::hive::doc_id(hive.reserve_doc().id());
        let handle = hive.get_doc(&root, OpenOptions::default()).await.unwrap();
        let key = format!(
            "{}/{unlinked}",
            big_cabinet_core::drawer::DrawerRosterShard::ID
        );
        handle
            .edit(
                owner.device,
                big_hive::DocEdit::plain(move |tx| {
                    use automerge::ReadDoc;
                    use automerge::transaction::Transactable;
                    let datums = match tx.get(automerge::ROOT, "datums").unwrap() {
                        Some((automerge::Value::Object(automerge::ObjType::Map), id)) => id,
                        _ => tx
                            .put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
                            .unwrap(),
                    };
                    let obj = tx
                        .put_object(&datums, key.as_str(), automerge::ObjType::Map)
                        .unwrap();
                    tx.put(&obj, "empty", true).unwrap();
                    Ok(())
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            open.verified_roster_chain().await.unwrap(),
            vec![root],
            "unsigned raw shard link must not be followed"
        );
        drop((handle, open));
        hive.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn roster_shard_links_ignore_empty_false_and_follow_true_or_absent() {
    use std::collections::BTreeSet;

    use big_cabinet_core::drawer::DrawerRosterShard;

    let (hive, who) = people(1).await;
    let (_, owner, open) = founded_by(&hive, who[0]).await;
    let root = open.verified_roster_source().await.unwrap();
    let root_id = crate::hive::doc_id(root);

    let (false_id, _false_doc) = found_test_shard(&hive, owner, &open, None).await;
    let (true_id, true_doc) = found_test_shard(&hive, owner, &open, None).await;
    let (empty_obj_id, empty_obj_doc) = found_test_shard(&hive, owner, &open, None).await;
    let key = |target: &big_cabinet_core::DocId| {
        DatumKey::from_text(DrawerRosterShard::ID, target.to_string())
            .expect("a valid shard link slot")
    };

    signed::edit(
        &hive,
        owner.device,
        &root_id,
        vec![
            (key(&false_id), serde_json::json!({"empty": false})),
            (key(&true_id), serde_json::json!({"empty": true})),
            (key(&empty_obj_id), serde_json::json!({})),
        ],
    )
    .await
    .unwrap();

    let expected = BTreeSet::from([root, true_doc, empty_obj_doc]);
    assert_eq!(
        BTreeSet::from_iter(open.verified_roster_chain().await.unwrap()),
        expected,
        "verified_roster_chain ignores empty: false and follows empty: true and {{}}"
    );
    assert_eq!(
        BTreeSet::from_iter(open.linked_rosters().await.unwrap()),
        expected,
        "linked_rosters ignores empty: false and follows empty: true and {{}}"
    );

    // Retracting a previously live link with `empty: false` drops it from both views.
    signed::edit(
        &hive,
        owner.device,
        &root_id,
        vec![(key(&true_id), serde_json::json!({"empty": false}))],
    )
    .await
    .unwrap();

    let retracted = BTreeSet::from([root, empty_obj_doc]);
    assert_eq!(
        BTreeSet::from_iter(open.verified_roster_chain().await.unwrap()),
        retracted
    );
    assert_eq!(
        BTreeSet::from_iter(open.linked_rosters().await.unwrap()),
        retracted
    );

    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rotation_refuses_extra_descriptor_or_inventory_editors() {
    let (hive, who) = people(3).await;
    let (drawer, owner, mut open) = founded_by(&hive, who[0]).await;
    let (_, manager_group) = invitee(&hive, who[1], drawer).await;
    let (_, stranger_group) = invitee(&hive, who[2], drawer).await;
    open.admit(manager_group, Grant::MemberManager)
        .await
        .unwrap();
    let main_inv = crate::hive::document_id(
        open.descriptor()
            .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
            .unwrap(),
    )
    .unwrap();

    // Extra direct editor on main inventory refuses rotation before submitting a plan.
    let mut batch = MembershipBatch::new();
    batch.add(stranger_group, main_inv, Power::Edit);
    let mut plan = Plan::<_, Infallible>::new(&hive);
    plan.memberships(owner.steward, batch);
    hive.write_docs(plan).await.unwrap();

    let version = hive.certificate_version().await;
    assert!(matches!(
        open.remove(manager_group, None).await,
        Err(DrawerError::NotADescriptor)
    ));
    assert_eq!(hive.certificate_version().await, version);
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rotating_managers_rotates_links_and_rejects_extra_meta_or_manager_meta_editors() {
    // 1. Links role rotates with MemberManagers so a removed manager loses Admin over Links.
    {
        let (hive, who) = people(3).await;
        let (drawer, owner, mut open) = founded_by(&hive, who[0]).await;
        let (_, _, parent_open) = founded_by(&hive, who[2]).await;
        let (manager, manager_group) = invitee(&hive, who[1], drawer).await;
        open.admit(manager_group, Grant::MemberManager)
            .await
            .unwrap();
        open.add_links_role().await.unwrap();
        let old_links = open.role_node(RoleKind::Links).unwrap();
        // The parent takes this drawer through its Links, as adding a child drawer grants it.
        let mut batch = MembershipBatch::new();
        batch.add(parent_open.node(), group(old_links), Power::Read);
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.memberships(owner.device, batch);
        hive.write_docs(plan).await.unwrap();
        assert_eq!(
            power(&hive, &manager, old_links).await,
            Some(Power::Admin),
            "manager administers Links before rotation"
        );

        open.remove(manager_group, None).await.unwrap();
        let new_links = open.role_node(RoleKind::Links).unwrap();
        assert_ne!(new_links, old_links);
        assert_eq!(
            hive.standing(open.node(), &[identifier(old_links), identifier(new_links)],)
                .await,
            [None, Some(Power::Edit)],
            "old Links loses Edit on drawer and new Links gains Edit"
        );
        assert_eq!(
            power(&hive, &manager, new_links).await,
            None,
            "removed manager holds no standing on new Links"
        );
        assert_eq!(
            hive.standing(identifier(new_links), &[parent_open.node()])
                .await,
            [Some(Power::Read)],
            "existing parent inclusion survives Links rotation"
        );
        drop((open, parent_open, owner));
        hive.shutdown().await;
    }

    // 2. Extra non-root Edit on ClearMeta or ManagerMeta refuses rotation before submitting a plan.
    for target_role in [RoleKind::ClearMeta, RoleKind::ManagerMeta] {
        let (hive, who) = people(3).await;
        let (drawer, owner, mut open) = founded_by(&hive, who[0]).await;
        let (_, manager_group) = invitee(&hive, who[1], drawer).await;
        let (_, stranger_group) = invitee(&hive, who[2], drawer).await;
        open.admit(manager_group, Grant::MemberManager)
            .await
            .unwrap();
        let role_id = group(open.role_node(target_role.clone()).unwrap());
        let mut batch = MembershipBatch::new();
        batch.add(stranger_group, role_id, Power::Edit);
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.memberships(owner.steward, batch);
        hive.write_docs(plan).await.unwrap();

        let version = hive.certificate_version().await;
        assert!(
            matches!(
                open.remove(manager_group, None).await,
                Err(DrawerError::NotADescriptor)
            ),
            "extra non-root Edit on {target_role:?} must refuse rotation"
        );
        assert_eq!(hive.certificate_version().await, version);
        drop(open);
        hive.shutdown().await;
    }
}

/// The new generation copies who is in the old one, so a removal that lands while the copy is made must
/// refuse it rather than be undone by it.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_during_a_rotation_is_not_undone() {
    let (hive, who) = people(4).await;
    let (drawer, _, mut open) = founded_by(&hive, who[0]).await;
    let (_, manager) = invitee(&hive, who[1], drawer).await;
    let (leaves, leaver) = invitee(&hive, who[2], drawer).await;
    let (stays, stayer) = invitee(&hive, who[3], drawer).await;
    open.admit(manager, Grant::MemberManager).await.unwrap();
    open.admit(leaver, Grant::MemberEdit).await.unwrap();
    open.admit(stayer, Grant::MemberEdit).await.unwrap();

    let read = hive.certificate_version().await;
    open.remove(leaver, None).await.unwrap();
    let members = open.role_node(RoleKind::Members).unwrap();
    assert!(matches!(
        open.rotate_at(read, manager, None, None).await,
        Err(DrawerError::Plan(PlanError::Membership { .. }))
    ));
    assert_eq!(open.role_node(RoleKind::Members).unwrap(), members);

    open.remove(manager, None).await.unwrap();
    assert_ne!(open.role_node(RoleKind::Members).unwrap(), members);
    let node = open.descriptor().drawer;
    assert_eq!(power(&hive, &leaves, node).await, None);
    assert_eq!(power(&hive, &stays, node).await, Some(Power::Edit));
    drop(open);
    hive.shutdown().await;
}

/// A member document founded with the given roots and history, as the substrate's container is.
async fn member_doc_shaped(
    hive: &Arc<Hive>,
    by: IndividualId,
    roots: Vec<(Principal, Power)>,
    content: Option<Automerge>,
) -> big_cabinet_core::DocId {
    let doc = hive
        .create_doc(
            by,
            NewDoc {
                roots: Some(roots),
                content: Some(content.unwrap_or_else(crate::hive::seeded_history)),
                ..Default::default()
            },
        )
        .await
        .expect("the document is founded");
    crate::hive::doc_id(doc)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_founders_member_document_binding_resolves() {
    let (hive, who) = people(1).await;
    let (_drawer, realm, open) = founded_by(&hive, who[0]).await;
    // The founder's row binds its own empty container, and the binding verifies end to end.
    let doc = open.member_doc(realm.group).await.unwrap();
    assert!(doc.is_some(), "the founder's row binds its member document");
    open.verify_member_doc(identifier(realm.group), &doc.unwrap())
        .await
        .unwrap();
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_binding_to_a_document_the_proxy_does_not_control_is_refused() {
    let (hive, who) = people(2).await;
    let (_drawer, realm, open) = founded_by(&hive, who[0]).await;
    let (_, other) = invitee(&hive, who[1], open.drawer()).await;
    let shared = identifier(open.role(RoleKind::Shared).unwrap());
    // The forger founds a document it genuinely controls (its own proxy is the only Edit root) and
    // offers it as the victim's member document. Only the forger reaches `other` at Edit, so it is
    // the forger that founds it. Control is what fails: the Edit root names the forger's proxy, not
    // the victim's, so the binding does not resolve.
    let forged = member_doc_shaped(
        &hive,
        who[1].steward,
        vec![
            (Principal::Id(other), Power::Edit),
            (Principal::Id(shared), Power::Read),
        ],
        None,
    )
    .await;
    assert!(matches!(
        open.verify_member_doc(identifier(realm.group), &forged)
            .await,
        Err(DrawerError::NotADescriptor)
    ));
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pre_staged_founding_is_not_the_participants_authorship() {
    let (hive, who) = people(2).await;
    let (_drawer, realm, open) = founded_by(&hive, who[0]).await;
    let shared = identifier(open.role(RoleKind::Shared).unwrap());
    let proxy = identifier(realm.group);
    // Keyhive refuses a founding rooted at a proxy the founder does not reach at Edit, so a forger
    // cannot even found a document rooted at the victim's proxy. The authorship rule is the
    // defense-in-depth for the founding that *is* allowed: the participant's steward founds the
    // container (control passes), but the content is pre-staged under a stranger's actor. Control
    // alone would pass; authorship — the founding author holds no Edit of the proxy — must refuse it.
    let reserved = hive.reserve_doc();
    let id = crate::hive::doc_id(reserved.id());
    let actor = crate::doc::gate::doc_actor(&Identifier::from(who[1].steward).to_bytes(), &id);
    let mut content = Automerge::new().with_actor(actor);
    {
        use automerge::ObjType;
        use automerge::ROOT;
        use automerge::transaction::Transactable;
        let mut tx = content.transaction();
        let datums = tx.put_object(ROOT, "datums", ObjType::Map).unwrap();
        tx.put(&datums, "org.example.daybook.profile/main", "forged")
            .unwrap();
        tx.commit();
    }
    let staged = hive
        .create_doc(
            who[0].steward,
            NewDoc {
                roots: Some(vec![
                    (Principal::Id(proxy), Power::Edit),
                    (Principal::Id(shared), Power::Read),
                ]),
                content: Some(content),
                reservation: Some(&reserved),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let staged = crate::hive::doc_id(staged);
    assert!(matches!(
        open.verify_member_doc(proxy, &staged).await,
        Err(DrawerError::NotADescriptor)
    ));
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_co_editors_member_document_binding_is_refused() {
    let (hive, who) = people(2).await;
    let (_drawer, realm, open) = founded_by(&hive, who[0]).await;
    let (_, other) = invitee(&hive, who[1], open.drawer()).await;
    let shared = identifier(open.role(RoleKind::Shared).unwrap());
    let proxy = identifier(realm.group);
    // A second Edit root beside the proxy's: the participant is no longer the sole writer.
    let co = member_doc_shaped(
        &hive,
        who[0].steward,
        vec![
            (Principal::Id(proxy), Power::Edit),
            (Principal::Id(shared), Power::Read),
            (Principal::Id(other), Power::Edit),
        ],
        None,
    )
    .await;
    assert!(matches!(
        open.verify_member_doc(proxy, &co).await,
        Err(DrawerError::NotADescriptor)
    ));
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_members_binding_stops_resolving() {
    let (hive, who) = people(2).await;
    let (_drawer, _realm, mut open) = founded_by(&hive, who[0]).await;
    let (_member_realm, member) = invitee(&hive, who[1], open.drawer()).await;
    open.admit(member, Grant::MemberRead).await.unwrap();
    let shared = identifier(open.role(RoleKind::Shared).unwrap());
    // The member founds its own empty container (only it reaches its proxy at Edit), as the
    // bid-supplied admission path does.
    let doc = member_doc_shaped(
        &hive,
        who[1].steward,
        vec![
            (Principal::Id(member), Power::Edit),
            (Principal::Id(shared), Power::Read),
        ],
        None,
    )
    .await;
    open.verify_member_doc(member, &doc).await.unwrap();
    open.remove(member, None).await.unwrap();
    // Standing is gone, so the binding stops resolving; the participant keeps its own document.
    assert!(matches!(
        open.verify_member_doc(member, &doc).await,
        Err(DrawerError::Absent)
    ));
    drop(open);
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_carries_the_member_document_but_does_not_read_it() {
    let (hive, who) = people(2).await;
    let (_drawer, realm, open) = founded_by(&hive, who[0]).await;
    let founder_doc = open.member_doc(realm.group).await.unwrap().unwrap();
    let (relay_realm, relay) = invitee(&hive, who[1], open.drawer()).await;
    open.add_relay(relay).await.unwrap();
    drop(open);
    let relay_open = OpenDrawer::open(&hive, relay_realm).await.unwrap();
    assert!(matches!(
        relay_open
            .verify_member_doc(identifier(realm.group), &founder_doc)
            .await,
        Err(DrawerError::Unreadable)
    ));
    drop(relay_open);
    hive.shutdown().await;
}
