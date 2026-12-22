use std::sync::Arc;

use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::NewDoc;
use keyhive_crypto::identifier::Identifier;

use super::HostError;
use super::KeylineDrawers;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::TestNode;
use crate::keyline_drawers::test_hive::node;

async fn service(test: &TestNode) -> KeylineDrawers {
    KeylineDrawers::open(
        &test.hive,
        test.db.clone(),
        crate::keyline_drawers::test_hive::index(&test.db).await,
        Arc::clone(&test.secrets),
        NODE,
        Arc::new(NoopInviteNetwork),
    )
    .await
    .unwrap()
}

/// A drawer founded by `test.people[founder]`, which this node is not in yet: its reference and
/// the founder opened on it.
async fn founded_by_a_person(test: &TestNode, founder: usize) -> (DrawerRef, OpenDrawer) {
    let reserved = Reserved::new(&test.hive);
    let realm = test.people[founder].founder(&reserved);
    let founded = found_drawer(
        &test.hive,
        reserved,
        &realm,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    let open = OpenDrawer::open(&test.hive, realm, founded.reference.clone())
        .await
        .unwrap();
    (founded.reference, open)
}

#[tokio::test(flavor = "multi_thread")]
async fn create_drawer_recovers_each_side_of_the_founding_commit() {
    use big_cabinet_core::dmeta::Uuid7;
    use big_cabinet_core::doc::CommandId;
    use big_cabinet_core::doc::DocsError;

    for (minted, committed) in [(false, false), (true, false), (true, true)] {
        let test = node(1).await;
        let drawers = service(&test).await;
        let actor = Uuid7::new();
        let command = CommandId::try_from("root.createDrawer".to_owned()).unwrap();
        let digest = [3; 32];
        let reserved = Reserved::new(&test.hive);
        let reference = DrawerRef {
            drawer: reserved.drawer(),
            descriptor: reserved.descriptor(),
        };
        let claim = async |who| {
            drawers
                .commands
                .claim_drawer(&command, digest, who, &reference)
                .await
        };
        claim(actor).await.unwrap();
        assert!(matches!(
            drawers
                .commands
                .replay_drawer(&command, digest, actor)
                .await,
            Err(DocsError::CommandInFlight { .. })
        ));
        assert!(matches!(
            claim(actor).await,
            Err(DocsError::CommandInFlight { .. })
        ));
        assert!(matches!(
            claim(Uuid7::new()).await,
            Err(DocsError::CommandReused { .. })
        ));
        if minted {
            let realm = drawers
                .realms
                .mint(
                    reference.drawer,
                    reserved.proxy(),
                    &reference.descriptor,
                    false,
                )
                .await
                .unwrap();
            if committed {
                super::Realms::register(&test.hive, &realm).await.unwrap();
                found_drawer(
                    &test.hive,
                    reserved,
                    &realm,
                    NewDrawer {
                        realm_default: false,
                        accepts: DocKind::everything(),
                    },
                    descriptor_doc::stage,
                )
                .await
                .unwrap();
            }
        }
        // No tracking or success row survived. Reopen on the durable store.
        drop(drawers);
        let reopened = service(&test).await;
        assert_eq!(
            reopened
                .realms
                .get(reference.drawer)
                .await
                .unwrap()
                .is_some(),
            committed
        );
        let replay = async || {
            reopened
                .create_once(command.clone(), actor, digest, DocKind::everything())
                .await
                .unwrap()
        };
        let actual = replay().await;
        assert_eq!(actual == reference, committed);
        assert_eq!(replay().await, actual);
        let views = reopened.list_drawers().await.unwrap();
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].drawer, actual);
        drop(reopened);
        test.hive.shutdown().await;
    }
}

fn group_id(group: GroupKey) -> Identifier {
    Identifier::from_bytes(group.0).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_drawer_is_created_once_as_the_realm_marked_default_and_found_again() {
    let test = node(1).await;
    let drawers = service(&test).await;
    let first = drawers.default_drawer().await.unwrap();
    assert_eq!(drawers.default_drawer().await.unwrap(), first, "stable");
    let entry = drawers
        .realms()
        .realm_entry(first.drawer)
        .await
        .unwrap()
        .unwrap();
    assert!(entry.realm_default, "the realm row says it is the default");
    assert_eq!(entry.reference(), first);
    let views = drawers.list_drawers().await.unwrap();
    assert_eq!(views.len(), 1);
    assert!(views[0].realm_default);
    assert_eq!(views[0].standing, Standing::Owner);
    let plain = drawers.create(DocKind::everything(), false).await.unwrap();
    assert_eq!(drawers.default_drawer().await.unwrap(), first);
    assert_ne!(
        drawers.realm(plain.drawer).await.unwrap().group,
        drawers.realm(first.drawer).await.unwrap().group,
        "one realm per drawer"
    );
    assert_eq!(drawers.list_drawers().await.unwrap().len(), 2);
    let stranger = DrawerRef {
        drawer: DrawerId::new(GroupKey([5; 32])),
        descriptor: first.descriptor.clone(),
    };
    assert!(matches!(
        drawers.get(stranger).await,
        Err(HostError::NoRealm(_))
    ));
    let again = service(&test).await;
    assert_eq!(again.default_drawer().await.unwrap(), first);
    drop((drawers, again));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_shows_the_standing_it_is_held_at_and_lapses_visibly_until_dismissed() {
    let test = node(1).await;
    let drawers = service(&test).await;
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let group = drawers
        .prepare_admission(reference.clone())
        .await
        .unwrap()
        .group;
    assert!(drawers.list_drawers().await.unwrap().is_empty());
    assert!(drawers.held_drawers().await.unwrap().is_empty());

    owner
        .add_member(group_id(group), MemberLevel::Read)
        .await
        .unwrap();
    let view = |views: Vec<DrawerView>| views.into_iter().next().unwrap().standing;
    assert_eq!(
        view(drawers.list_drawers().await.unwrap()),
        Standing::Member {
            level: MemberLevel::Read
        }
    );
    assert_eq!(
        drawers.held_drawers().await.unwrap(),
        vec![reference.clone()]
    );
    drawers.dismiss(reference.drawer).await.unwrap();
    assert_eq!(drawers.list_drawers().await.unwrap().len(), 1);

    owner.remove_member(group_id(group)).await.unwrap();
    let lapsed = view(drawers.list_drawers().await.unwrap());
    assert_eq!(lapsed, Standing::Lapsed);
    assert_eq!(
        view(drawers.list_drawers().await.unwrap()),
        lapsed,
        "kept, with its position"
    );
    assert!(drawers.held_drawers().await.unwrap().is_empty());
    drawers.dismiss(reference.drawer).await.unwrap();
    assert!(drawers.list_drawers().await.unwrap().is_empty());
    assert!(
        drawers
            .realms()
            .get(reference.drawer)
            .await
            .unwrap()
            .is_none(),
        "the realm was given up"
    );
    drop((owner, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn activation_requires_exact_grant_and_service_identity() {
    use crate::keyline_drawers::anchoring::Allowance;
    use crate::keyline_drawers::anchoring::Hosting;
    use crate::keyline_drawers::anchoring::Phase;
    use crate::keyline_drawers::anchoring::Store;
    use big_cabinet_core::anchoring::Limits;
    use big_cabinet_core::anchoring::RequestAnchoring;
    use keyline::power::Power;
    let test = node(2).await;
    let drawers = Arc::new(service(&test).await);
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let store = Store::new(test.db.clone());
    let limits = Limits {
        bytes: 1024,
        objects: 8,
        concurrent: 2,
    };
    store
        .configure(Allowance {
            id: [1; 16],
            principal: [2; 32],
            expires_at_ms: 200,
            reservation_ms: 30,
            slots: 1,
            capacity: limits,
            enabled: true,
        })
        .await
        .unwrap();
    let request = RequestAnchoring {
        allowance: [1; 16],
        request: [3; 16],
        reference: reference.clone(),
        introducer: Identifier::from(owner.acting().device).to_bytes(),
        expires_at_ms: 100,
        limits,
    };
    let row = store.reserve([2; 32], &request, 1).await.unwrap();
    let mut hosting = Hosting::new(Arc::clone(&drawers));
    let offer = hosting.offer(&row, 2).await.unwrap();
    let proxy = group_id(offer.group);
    let device = Identifier::from(offer.card.id());
    let routes = vec!["dnode:iroh:first".to_string()];
    assert!(hosting.reconcile(&row, &routes, 3).await.unwrap().is_none());
    assert!(
        drawers
            .realms()
            .get(reference.drawer)
            .await
            .unwrap()
            .is_none()
    );
    owner.add_member(proxy, MemberLevel::Read).await.unwrap();
    assert!(hosting.reconcile(&row, &routes, 4).await.is_err());
    owner.remove_member(proxy).await.unwrap();
    // A member cannot turn the exact same group proof into a relay grant.
    let stranger = test.people[1].invitee(&test.hive, reference.drawer).await;
    owner
        .add_member(group_id(stranger.group), MemberLevel::Read)
        .await
        .unwrap();
    let member = OpenDrawer::open(&test.hive, stranger, reference.clone())
        .await
        .unwrap();
    assert!(member.add_relay(proxy).await.is_err());
    drop(member);
    owner.add_relay(proxy).await.unwrap();
    // Even with a correct relay edge a separate membership that lets the
    // device read plaintext invalidates the offer.
    owner.add_member(device, MemberLevel::Read).await.unwrap();
    assert!(matches!(
        hosting.reconcile(&row, &routes, 4).await,
        Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    owner.remove_member(device).await.unwrap();
    let mut wrong = row.clone();
    wrong.request.reference.drawer = DrawerId::new(stranger.group);
    assert!(matches!(
        hosting.offer(&wrong, 4).await,
        Err(crate::keyline_drawers::anchoring::Error::Conflict)
    ));
    // Even an otherwise valid realm cannot substitute its device for the one in the signed proxy.
    let slot = crate::keyline_drawers::listing::sqlite::anchor_realm(
        &test.db,
        reference.drawer.node().0.to_vec(),
    )
    .await
    .unwrap()
    .unwrap();
    let forged = crate::keyline_drawers::realm::Realm {
        drawer: reference.drawer,
        group: offer.group,
        device: stranger.device,
        steward: crate::keyline_drawers::realm::individual_of(&slot.steward.unwrap()),
    };
    let substituted = OpenDrawer::open(&test.hive, forged, reference.clone())
        .await
        .unwrap();
    assert!(matches!(
        crate::keyline_drawers::anchoring::verify(&substituted).await,
        Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    drop(substituted);
    let preparing = store.prepare(&row, 5).await.unwrap();
    drop(hosting);
    let mut hosting = Hosting::new(Arc::clone(&drawers));
    let recovered = hosting.offer(&preparing, 6).await.unwrap();
    assert_eq!(offer.group, recovered.group);
    assert_eq!(offer.card.id(), recovered.card.id());
    let doc = hosting
        .reconcile(&preparing, &routes, 7)
        .await
        .unwrap()
        .unwrap();
    let active = store.status([2; 32], row.id, 8).await.unwrap();
    assert_eq!(active.phase, Phase::Active);
    assert_eq!(
        hosting
            .reconcile(&active, &["dnode:iroh:next".into()], 9)
            .await
            .unwrap(),
        Some(doc.clone())
    );
    let resource = Identifier::from(crate::hive::document_id(&doc).unwrap());
    let viewer = Identifier::from(owner.acting().device);
    assert_eq!(
        test.hive.agent_access_on(viewer, resource).await,
        Some(Power::Read)
    );
    assert_eq!(
        test.hive.agent_access_on(device, resource).await,
        Some(Power::Edit)
    );
    assert_eq!(
        test.hive
            .agent_access_on(device, group_id(reference.drawer.node()))
            .await,
        Some(Power::Relay)
    );
    let meta = Identifier::from(crate::hive::document_id(&reference.descriptor).unwrap());
    assert_eq!(
        test.hive.agent_access_on(device, meta).await,
        Some(Power::Read)
    );
    let custody = Identifier::from(crate::hive::document_id(owner.manager_meta_doc()).unwrap());
    assert_eq!(test.hive.agent_access_on(device, custody).await, None);
    let read_service = async || {
        crate::keyline_drawers::invites::doc_ops::read_hydrated(&test.hive, &doc, |history| {
            crate::keyline_drawers::invites::doc_ops::read_datum::<
                big_cabinet_core::anchoring::AnchorService,
            >(history, "main")
        })
        .await
        .unwrap()
        .flatten()
        .unwrap()
    };
    assert_eq!(read_service().await.routes, ["dnode:iroh:next"]);
    let mut owner = owner;
    assert!(
        owner
            .endorse_anchor(offer.group, reference.descriptor.clone(), 9)
            .await
            .is_err()
    );
    assert!(
        owner
            .endorse_anchor(stranger.group, doc.clone(), 9)
            .await
            .is_err()
    );
    assert!(
        owner
            .endorse_anchor(offer.group, doc.clone(), 100)
            .await
            .is_err()
    );
    owner
        .endorse_anchor(offer.group, doc.clone(), 9)
        .await
        .unwrap();
    let current = async |drawer: &OpenDrawer| drawer.anchor_contacts(9).await.unwrap();
    assert_eq!(current(&owner).await[0].routes, ["dnode:iroh:next"]);
    // Two concurrent endorsements can merge into duplicate list elements.
    // They must not create two demands with the same stable ID.
    let mut merged = owner.descriptor().clone();
    merged.anchors.push(merged.anchors[0].clone());
    owner.commit_rewriting(None, merged).await.unwrap();
    assert_eq!(current(&owner).await.len(), 1);
    // Shorter coverage must not truncate the longer agreement's public offer.
    store
        .configure(Allowance {
            id: [4; 16],
            principal: [5; 32],
            expires_at_ms: 200,
            reservation_ms: 30,
            slots: 1,
            capacity: limits,
            enabled: true,
        })
        .await
        .unwrap();
    let another = RequestAnchoring {
        allowance: [4; 16],
        expires_at_ms: 70,
        ..request.clone()
    };
    let second = store.reserve([5; 32], &another, 9).await.unwrap();
    assert_eq!(
        hosting.reconcile(&second, &routes, 9).await.unwrap(),
        Some(doc.clone())
    );
    assert_eq!(read_service().await.expires_at_ms, 100);
    assert_eq!(current(&owner).await[0].routes, routes);
    assert!(owner.anchor_contacts(100).await.unwrap().is_empty());
    owner.withdraw_anchor(offer.group).await.unwrap();
    assert!(current(&owner).await.is_empty());
    owner
        .endorse_anchor(offer.group, doc.clone(), 9)
        .await
        .unwrap();
    owner.remove_relay(proxy).await.unwrap();
    assert!(current(&owner).await.is_empty());
    assert!(matches!(
        hosting.reconcile(&active, &routes, 10).await,
        Ok(None) | Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    drop((hosting, owner, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_admission_is_followed_by_the_driver_once_the_group_is_admitted() {
    let test = node(1).await;
    let drawers = Arc::new(service(&test).await);
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let group = drawers
        .prepare_admission(reference.clone())
        .await
        .unwrap()
        .group;
    let mut moved = drawers.listing().subscribe();
    let mut batches = drawers.listing().subscribe_moves();
    drawers.follow_admitted().await.unwrap();
    assert!(
        !drawers
            .listing()
            .is_tracked(reference.drawer)
            .await
            .unwrap()
    );
    assert!(!moved.has_changed().unwrap());

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let driver = tokio::spawn(crate::keyline_drawers::follow::follow(
        Arc::clone(&drawers),
        Arc::clone(&test.hive),
        async move {
            stopped.await.expect("the test stops the driver");
        },
    ));
    owner
        .add_member(group_id(group), MemberLevel::Read)
        .await
        .unwrap();
    while !drawers
        .listing()
        .is_tracked(reference.drawer)
        .await
        .unwrap()
    {
        moved.changed().await.unwrap();
    }
    assert!(
        batches.recv().await.unwrap().is_empty(),
        "a drawer that lists nothing is announced by a batch that names no doc"
    );
    stop.send(()).unwrap();
    driver.await.unwrap().unwrap();
    drop((owner, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn adding_a_doc_is_owned_when_created_in_the_drawer_and_shared_when_it_exists_elsewhere() {
    let test = node(1).await;
    let drawers = service(&test).await;
    let hive = &test.hive;

    let (curated, owner) = founded_by_a_person(&test, 0).await;
    let group = drawers
        .prepare_admission(curated.clone())
        .await
        .unwrap()
        .group;
    owner.add_curator(group_id(group)).await.unwrap();
    owner
        .add_member(group_id(group), MemberLevel::Edit)
        .await
        .unwrap();
    let by_curator = drawers.create_owned(curated.clone()).await.unwrap();

    let device = drawers.realm(curated.drawer).await.unwrap().device;
    let elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let shared = drawers
        .add_doc(AddDoc {
            drawer: curated.clone(),
            doc: crate::hive::doc_id(elsewhere),
        })
        .await
        .unwrap();
    assert_eq!(shared.kind, EntryKind::Shared);
    let listed: Vec<_> = drawers
        .list_drawers()
        .await
        .unwrap()
        .remove(0)
        .docs
        .into_iter()
        .map(|doc| (doc.doc, doc.kind))
        .collect();
    assert!(listed.contains(&(by_curator, EntryKind::Owned)));
    assert!(listed.contains(&(shared.doc.clone(), EntryKind::Shared)));

    let (plain, owner_of_plain) = founded_by_a_person(&test, 0).await;
    let group = drawers
        .prepare_admission(plain.clone())
        .await
        .unwrap()
        .group;
    owner_of_plain
        .add_member(group_id(group), MemberLevel::Edit)
        .await
        .unwrap();
    // Even an editor must not supply a document before the curator check.
    let target = Identifier::from_bytes(plain.drawer.node().0).unwrap();
    let access = async || {
        hive.agent_access_on(target, Identifier::from(elsewhere))
            .await
    };
    assert_eq!(access().await, None);
    let by_member = drawers
        .add_doc(AddDoc {
            drawer: plain,
            doc: shared.doc.clone(),
        })
        .await;
    assert!(
        matches!(
            by_member,
            Err(HostError::Drawer(super::DrawerError::Denied {
                needs: big_cabinet_core::drawer::node::RoleKind::Curators,
            }))
        ),
        "{by_member:?}"
    );
    assert_eq!(access().await, None, "refusal leaves no supply behind");
    drop((owner, owner_of_plain, drawers));
    test.hive.shutdown().await;
}
