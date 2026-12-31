use std::collections::BTreeMap;
use std::sync::Mutex;

use big_hive::Reach;

use super::*;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::test_hive::Person;
use crate::keyline_drawers::test_hive::people;

fn identifier(node: GroupKey) -> Identifier {
    Identifier::from_bytes(node.0).expect("a founded group's key is a valid key")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_founded_drawer_has_its_nodes_roles_descriptor_and_discovery_edge() {
    let (hive, who) = people(1).await;
    let reserved = Reserved::new(&hive);
    let founder = who[0].founder(&reserved);
    let stated = Mutex::new(None);
    let founded = found_drawer(
        &hive,
        reserved,
        &founder,
        NewDrawer {
            realm_default: true,
            accepts: DocKind::everything(),
        },
        |descriptor| {
            *stated.lock().unwrap() = Some(descriptor.clone());
            descriptor_doc::stage(descriptor)
        },
    )
    .await
    .expect("the drawer is founded");

    // the descriptor states exactly the nodes that were founded, and this drawer
    let descriptor = stated
        .into_inner()
        .unwrap()
        .expect("the content was asked for");
    assert_eq!(descriptor.drawer, founded.node);
    assert!(descriptor.realm_default);
    let roles: BTreeMap<_, _> = founded.roles.iter().cloned().collect();
    assert_eq!(roles.len(), RoleKind::FOUNDING.len());
    for role in RoleKind::FOUNDING {
        assert_eq!(descriptor.role(&role), Some(roles[&role]), "{role:?}");
    }

    let power =
        async |agent: Identifier, resource: Identifier| hive.agent_access_on(agent, resource).await;
    // the owner seat is the founder's realm group, never a key of the realm
    let me = identifier(founder.group);
    let drawer = identifier(descriptor.drawer);
    let doc = |id: &DocId| Identifier::from_bytes(id.to_bytes32().unwrap()).unwrap();
    let descriptor_doc = doc(&founded.drawer.doc());
    assert_ne!(drawer, descriptor_doc, "content has its own group");

    // each role holds its portfolio over the Drawer node
    let direct = hive.members_of(&[drawer], Reach::Direct).await;
    let direct = &direct[&drawer];
    assert_eq!(direct[&identifier(roles[&RoleKind::Owners])], Power::Edit);
    assert_eq!(direct[&identifier(roles[&RoleKind::Members])], Power::Edit);
    assert_eq!(direct[&identifier(roles[&RoleKind::Curators])], Power::Edit);
    assert_eq!(direct[&identifier(roles[&RoleKind::Relays])], Power::Relay);
    assert_eq!(direct[&descriptor_doc], Power::Relay, "the discovery edge");
    let clear_meta = identifier(roles[&RoleKind::ClearMeta]);
    let clear_meta_members = hive.members_of(&[clear_meta], Reach::Direct).await;
    let clear_meta_members = &clear_meta_members[&clear_meta];
    assert_eq!(
        clear_meta_members[&identifier(roles[&RoleKind::Owners])],
        Power::Edit
    );
    assert_eq!(
        clear_meta_members[&identifier(roles[&RoleKind::Members])],
        Power::Read
    );
    assert_eq!(
        clear_meta_members[&identifier(roles[&RoleKind::Relays])],
        Power::Read
    );

    let manager_meta = identifier(roles[&RoleKind::ManagerMeta]);
    let manager_meta_members = hive.members_of(&[manager_meta], Reach::Direct).await;
    let manager_meta_members = &manager_meta_members[&manager_meta];
    assert_eq!(
        manager_meta_members[&identifier(roles[&RoleKind::Owners])],
        Power::Edit
    );
    assert_eq!(
        manager_meta_members[&identifier(roles[&RoleKind::MemberManagers])],
        Power::Edit
    );
    assert!(!manager_meta_members.contains_key(&identifier(roles[&RoleKind::Members])));
    assert!(!manager_meta_members.contains_key(&identifier(roles[&RoleKind::Curators])));
    assert!(!manager_meta_members.contains_key(&identifier(roles[&RoleKind::Relays])));

    // exactly these: a grant to Relays or MemberManagers on the node would be a leak
    let cipher_meta = identifier(roles[&RoleKind::CipherMeta]);
    let cipher_meta_members = hive.members_of(&[cipher_meta], Reach::Direct).await;
    assert_eq!(
        cipher_meta_members[&cipher_meta],
        BTreeMap::from([
            (identifier(roles[&RoleKind::Owners]), Power::Edit),
            (identifier(roles[&RoleKind::Members]), Power::Read),
            (identifier(roles[&RoleKind::Curators]), Power::Read),
        ])
    );
    // the same for the node that says who is in the drawer
    let member_docs = identifier(roles[&RoleKind::MemberDocs]);
    let member_docs_members = hive.members_of(&[member_docs], Reach::Direct).await;
    assert_eq!(
        member_docs_members[&member_docs],
        cipher_meta_members[&cipher_meta]
    );
    // cipher_meta is rooted in CipherMeta at Read and Owners at Edit, with a revocable
    // Curators Edit grant (no direct MemberManagers grant, and nothing for Relays).
    let cipher_meta_doc = descriptor
        .cipher_meta
        .as_ref()
        .expect("the cipher metadata doc is named");
    let cipher_meta_doc = doc(cipher_meta_doc);
    let doc_members = hive.members_of(&[cipher_meta_doc], Reach::Direct).await;
    assert_eq!(
        doc_members[&cipher_meta_doc],
        BTreeMap::from([
            (cipher_meta, Power::Read),
            (identifier(roles[&RoleKind::Owners]), Power::Edit),
            (identifier(roles[&RoleKind::Curators]), Power::Edit),
        ])
    );

    // the founder's group is an owner: it administers every class below and writes the descriptor
    for role in [
        RoleKind::Owners,
        RoleKind::MemberManagers,
        RoleKind::Members,
    ] {
        assert_eq!(
            power(me, identifier(roles[&role])).await,
            Some(Power::Admin),
            "{role:?}"
        );
    }

    // the main blob inventory was founded with the drawer, named by the descriptor, rooted in
    // ClearMeta at Read and Owners at Edit, with revocable Edit grants to Members (Read members
    // attenuate to Read) and Curators.
    let main = descriptor
        .inventory(MAIN_INVENTORY)
        .expect("the main inventory is named");
    let main = doc(main);
    let members = identifier(roles[&RoleKind::Members]);
    let curators = identifier(roles[&RoleKind::Curators]);
    let relays = identifier(roles[&RoleKind::Relays]);
    let main_members = hive.members_of(&[main], Reach::Direct).await;
    assert_eq!(
        main_members[&main],
        BTreeMap::from([
            (clear_meta, Power::Read),
            (identifier(roles[&RoleKind::Owners]), Power::Edit),
            (members, Power::Edit),
            (curators, Power::Edit),
        ])
    );
    assert_eq!(power(relays, main).await, Some(Power::Read));

    // Only the two stable roles are roots: Owners at Edit and ClearMeta at Read. An otherwise
    // identical root grant to Curators would survive rotation, so check issuers and powers.
    let source = descriptor.roster.as_ref().expect("the roster is named");
    let roster = doc(source);
    let grants = hive.delegations_about(&[roster]).await;
    assert_eq!(grants[&roster].len(), 3);
    for (role, issuer, expected_power) in [
        (RoleKind::ClearMeta, roster, Power::Read),
        (RoleKind::Owners, roster, Power::Edit),
        (
            RoleKind::Curators,
            Identifier::from(founder.steward),
            Power::Edit,
        ),
    ] {
        assert!(grants[&roster].iter().any(|edge| {
            edge.issuer == issuer
                && edge.audience == identifier(roles[&role])
                && edge.power == expected_power
                && edge.conveys == Some(expected_power)
        }));
    }
    let marker = crate::keyline_drawers::invites::doc_ops::read_hydrated(&hive, source, |doc| {
        use crate::doc::gate::Gate;
        use crate::doc::gate::Verdict;
        use crate::keyline_drawers::invites::doc_ops::read_datum;

        let key = DatumKey::from_text(DrawerRoster::ID, "main").unwrap();
        assert!(matches!(
            Gate::new(doc, &doc.get_heads()).verify(&key),
            Verdict::Accepted {
                native: Some(_),
                ..
            }
        ));
        read_datum::<DrawerRoster>(doc, "main")
    })
    .await
    .unwrap()
    .expect("the roster has a first history");
    assert_eq!(marker, Some(DrawerRoster::inline()));

    // Admin over roles must stop at Edit on content and every document founded in the plan,
    // even for the steward who signed it.
    let founder_keys = [me, founder.steward.into(), founder.device.into()];
    for (name, subject) in [
        ("content group", drawer),
        ("descriptor", descriptor_doc),
        ("member list", doc(&descriptor.member_list)),
        ("roster", roster),
        ("manager metadata", doc(&descriptor.manager_meta)),
        ("cipher metadata", cipher_meta_doc),
        ("main inventory", main),
    ] {
        assert_eq!(
            hive.standing(subject, &founder_keys).await,
            [Some(Power::Edit); 3],
            "{name}: founder group, steward, device"
        );
    }

    // the certificates alone lead from the node to the descriptor, and back
    assert_eq!(
        descriptor_by_edge(&hive, drawer).await,
        Some(founded.drawer)
    );
    assert_eq!(drawer_node(&hive, founded.drawer).await, Some(drawer));
    hive.shutdown().await;
}

/// Somebody who knows a drawer's id can delegate a drawer of their own to its descriptor. The id still
/// leads to the node its own owners named, by the certificates alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_drawer_is_not_the_node_of_a_descriptor() {
    let (hive, who) = people(2).await;
    let [owner, stranger] = [&who[0], &who[1]];
    let found = async |founder: &Person| {
        let reserved = Reserved::new(&hive);
        let founder = founder.founder(&reserved);
        let new = NewDrawer {
            realm_default: true,
            accepts: DocKind::everything(),
        };
        found_drawer(&hive, reserved, &founder, new, descriptor_doc::stage)
            .await
            .expect("the drawer is founded")
    };
    let founded = found(owner).await;
    let node = identifier(founded.node);
    // A node that sorts first, so taking the first edge finds it.
    let foreign = loop {
        let foreign = identifier(found(stranger).await.node);
        if foreign.to_bytes() < node.to_bytes() {
            break foreign;
        }
    };
    let descriptor = crate::hive::document_id(&founded.drawer.doc()).unwrap();
    let mut named = MembershipBatch::new();
    named.add(descriptor, GroupId::from(foreign), Power::Relay);
    let mut plan = Plan::<_, Infallible>::new(&hive);
    plan.memberships(stranger.steward, named);
    hive.write_docs(plan).await.unwrap();
    assert_eq!(hive.supplies_into(descriptor.into()).await.len(), 2);

    assert_eq!(drawer_node(&hive, founded.drawer).await, Some(node));
    hive.shutdown().await;
}

/// Whoever reads a drawer can sign the same kind of edge the descriptor is found by, and name a
/// document of their own with it.
#[tokio::test(flavor = "multi_thread")]
async fn only_an_owner_names_the_descriptor() {
    let (hive, who) = people(2).await;
    let [owner, reader] = [&who[0], &who[1]];
    let reserved = Reserved::new(&hive);
    let founder = owner.founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &founder,
        NewDrawer {
            realm_default: true,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .expect("the drawer is founded");
    let node = identifier(founded.node);
    let (_, members) = founded
        .roles
        .iter()
        .find(|(role, _)| *role == RoleKind::Members)
        .unwrap();
    let sign = async |by, batch| {
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.memberships(by, batch);
        hive.write_docs(plan).await.unwrap();
    };
    let mut admit = MembershipBatch::new();
    let members = GroupId::from(identifier(*members));
    admit.add(reader.device, members, Power::Read);
    sign(owner.steward, admit).await;

    // The reader picks a key that sorts before the descriptor's, so taking the first edge finds it.
    let descriptor = founded.drawer.doc();
    let fake = loop {
        let fake = hive.reserve_doc();
        if Identifier::from(fake.id()).to_bytes() < descriptor.to_bytes32().unwrap() {
            break fake;
        }
    };
    let mut plan = Plan::<_, Infallible>::new(&hive);
    let history = crate::hive::seeded_history();
    let founding = Founding::new().with_history(history).reserved(&fake);
    plan.found(reader.device, founding.into_new_doc()).unwrap();
    hive.write_docs(plan).await.unwrap();
    let mut named = MembershipBatch::new();
    named.add(fake.id(), GroupId::from(node), Power::Relay);
    sign(reader.device, named).await;
    let direct = hive.members_of(&[node], Reach::Direct).await;
    let relayed = direct[&node]
        .values()
        .filter(|power| **power == Power::Relay);
    assert!(relayed.count() > 2, "the reader's edge is live");

    assert_eq!(descriptor_by_edge(&hive, node).await, Some(founded.drawer));
    hive.shutdown().await;
}
