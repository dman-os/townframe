use std::sync::Arc;

use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use secret_utils_rs::SecretStore;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use sqlite_rs::SqliteRuntime;

use super::DrawersConfig;
use super::boot_host;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::node;

struct TestHost {
    hive: Arc<crate::hive::Hive>,
    people: Vec<crate::keyline_drawers::test_hive::Person>,
    service: super::Drawers,
    stop: service_utils_rs::StopToken,
    authority: crate::authority::Authority,
    authority_stop: service_utils_rs::StopToken,
}

async fn boot_test_host() -> TestHost {
    let test = node(1).await;
    let (hive, db, people) = (test.hive, test.db, test.people);
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    let secrets = SecretStore::boot_with_store(keyring).await.unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (authority, authority_stop) = crate::authority::boot(
        &secrets,
        "test-node",
        [7; 32],
        runtime.ephemeral(&[]).unwrap(),
    )
    .await
    .unwrap();
    let actor = authority
        .client
        .call(
            RequestContext::root(),
            OpenActor {
                parent: authority.root,
                path: "drawer-host".into(),
                rights: Rights::all(),
            },
        )
        .await
        .unwrap();
    let namespace = authority
        .service
        .open_namespace(actor.actor.actor_id)
        .await
        .unwrap();
    let (service, stop) = boot_host(DrawersConfig {
        hive: Arc::clone(&hive),
        index: crate::keyline_drawers::test_hive::index(&db).await,
        db,
        secrets: test.secrets,
        node: NODE.into(),
        authority: authority.client.clone(),
        namespace,
        invite_net: Arc::new(NoopInviteNetwork),
    })
    .await
    .unwrap();
    TestHost {
        hive,
        people,
        service,
        stop,
        authority,
        authority_stop,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_steward_lists_creates_and_administers_every_drawer() {
    let TestHost {
        hive,
        people,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let client = &service.client;
    let call = RequestContext::root;
    let first = client
        .call_with(
            call(),
            operator.metadata(),
            CreateDrawer {
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap();
    let second = client
        .call_with(
            call(),
            operator.metadata(),
            CreateDrawer {
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap();
    let steward = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope {
                    drawer_steward: true,
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let as_steward = Authorization::identity(steward);
    let listed = client
        .call_with(
            call(),
            as_steward.metadata(),
            ListDrawers {
                capability: Some(steward),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        listed
            .drawers
            .iter()
            .map(|view| view.drawer.drawer)
            .collect::<std::collections::BTreeSet<_>>(),
        [first.drawer, second.drawer].into()
    );

    let third = client
        .call_with(
            call(),
            as_steward.metadata(),
            CreateDrawer {
                capability: Some(steward),
                accepts: None,
            },
        )
        .await
        .unwrap();
    let bob = people[0].invitee(&hive, second.drawer).await;
    client
        .call_with(
            call(),
            as_steward.metadata(),
            ChangeMembers {
                capability: steward,
                drawer: second.clone(),
                change: MemberChange::AddMember {
                    who: bob.group,
                    level: MemberLevel::Edit,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .call_with(
                call(),
                as_steward.metadata(),
                ListDrawers {
                    capability: Some(steward),
                },
            )
            .await
            .unwrap()
            .drawers
            .len(),
        3
    );
    assert_ne!(third.drawer, first.drawer);
    assert_ne!(third.drawer, second.drawer);

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_service_acts_as_the_calls_individual_and_scoped_handles_only_narrow() {
    let TestHost {
        hive,
        people,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let client = &service.client;
    let call = RequestContext::root;
    let mint = async |drawers: Vec<DrawerId>, create: bool| {
        client
            .call_with(
                call(),
                operator.metadata(),
                MintHostCapability {
                    capability: None,
                    scope: HostScope {
                        drawers: drawers
                            .into_iter()
                            .map(|drawer| (drawer, DrawerAccess::Admin))
                            .collect(),
                        create,
                        drawer_steward: false,
                    },
                    rights: Rights::USE | Rights::NARROW,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id
    };

    let creator = mint(Vec::new(), true).await;
    let as_creator = Authorization::identity(creator);
    let default = client
        .call_with(
            call(),
            as_creator.metadata(),
            DefaultDrawer {
                capability: Some(creator),
            },
        )
        .await
        .unwrap();
    let again = client
        .call_with(
            call(),
            as_creator.metadata(),
            DefaultDrawer {
                capability: Some(creator),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        default, again,
        "the call's individual owns one default drawer"
    );
    let other = client
        .call_with(
            call(),
            as_creator.metadata(),
            CreateDrawer {
                capability: Some(creator),
                accepts: None,
            },
        )
        .await
        .unwrap();

    let everything = client
        .call_with(
            call(),
            operator.metadata(),
            ListDrawers { capability: None },
        )
        .await
        .unwrap();
    assert_eq!(everything.drawers.len(), 2);

    let handle = mint(vec![default.drawer], false).await;
    let as_handle = Authorization::identity(handle);
    let listed = client
        .call_with(
            call(),
            as_handle.metadata(),
            ListDrawers {
                capability: Some(handle),
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.drawers.len(), 1, "the other drawer is not in scope");
    assert_eq!(listed.drawers[0].standing, Standing::Owner);
    assert!(listed.drawers[0].realm_default);

    let bob_realm = people[0].invitee(&hive, default.drawer).await;
    let bob = bob_realm.group;
    client
        .call_with(
            call(),
            as_handle.metadata(),
            ChangeMembers {
                capability: handle,
                drawer: default.clone(),
                change: MemberChange::AddMember {
                    who: bob,
                    level: MemberLevel::Edit,
                },
            },
        )
        .await
        .unwrap();
    let power = hive
        .agent_access_on(
            Identifier::from_bytes(bob_realm.group.0).unwrap(),
            Identifier::from_bytes(default.drawer.node().0).unwrap(),
        )
        .await;
    assert!(power >= Some(Power::Edit));
    let added = client
        .call_with(
            call(),
            as_handle.metadata(),
            PutDoc {
                capability: handle,
                request: big_cabinet_core::drawer::views::AddDoc {
                    drawer: default.clone(),
                    doc: None,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!((added.kind, added.listed), (EntryKind::Owned, true));

    let denied = client
        .call_with(
            call(),
            as_handle.metadata(),
            ChangeMembers {
                capability: handle,
                drawer: other,
                change: MemberChange::RemoveMember { who: bob },
            },
        )
        .await;
    assert!(
        matches!(denied, Err(ClientError::Method(DrawersError::Denied))),
        "{denied:?}"
    );
    let created = client
        .call_with(
            call(),
            as_handle.metadata(),
            CreateDrawer {
                capability: Some(handle),
                accepts: None,
            },
        )
        .await;
    assert!(
        matches!(created, Err(ClientError::Method(DrawersError::Denied))),
        "{created:?}"
    );
    let wider = client
        .call_with(
            call(),
            as_handle.metadata(),
            MintHostCapability {
                capability: Some(handle),
                scope: HostScope {
                    drawers: Default::default(),
                    create: true,
                    drawer_steward: false,
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await;
    assert!(wider.is_err(), "{wider:?}");

    let reader = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope {
                    drawers: [(default.drawer, DrawerAccess::Read)].into(),
                    create: false,
                    drawer_steward: false,
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let as_reader = Authorization::identity(reader);
    let listed = client
        .call_with(
            call(),
            as_reader.metadata(),
            ListDrawers {
                capability: Some(reader),
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.drawers.len(), 1);
    let put = client
        .call_with(
            call(),
            as_reader.metadata(),
            PutDoc {
                capability: reader,
                request: big_cabinet_core::drawer::views::AddDoc {
                    drawer: default.clone(),
                    doc: None,
                },
            },
        )
        .await;
    assert!(
        matches!(put, Err(ClientError::Method(DrawersError::Denied))),
        "{put:?}"
    );
    let members = client
        .call_with(
            call(),
            as_reader.metadata(),
            ChangeMembers {
                capability: reader,
                drawer: default.clone(),
                change: MemberChange::RemoveMember { who: bob },
            },
        )
        .await;
    assert!(
        matches!(members, Err(ClientError::Method(DrawersError::Denied))),
        "{members:?}"
    );

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}
