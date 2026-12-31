use std::sync::Arc;

use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::ChangeText;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::KnownInviteGrantRole;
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

/// Direct and IRPC clients receive the enum, not just its Display text. Do not put
/// implementation diagnostics or even fragments of a malformed link in that enum.
#[test]
fn drawer_errors_keep_diagnostics_out_of_application_replies() {
    use big_cabinet_core::authority::AuthorityServiceError;

    use crate::keyline_drawers::invites::InviteHostError;

    let private = "internal path or invitation bytes";
    let drawer = DrawerId::new(big_cabinet_core::drawer::GroupKey([37; 32]));
    for (error, name) in [
        (
            InviteHostError::InvalidLink(private.into()),
            "InvalidInviteLink",
        ),
        (InviteHostError::Failed(private.into()), "Failed"),
        (InviteHostError::AmbiguousBid(drawer), "AmbiguousInviteBid"),
        (InviteHostError::NotFound(drawer), "InviteNotFound"),
        (InviteHostError::MotherUnavailable, "HostingUnavailable"),
    ] {
        let reply = super::host_error(error.into(), None);
        assert_eq!(serde_json::to_value(&reply).unwrap(), name);
        assert!(!reply.to_string().contains(private));
    }
    let failure = super::authority_error(ClientError::Method(AuthorityServiceError::Storage(
        private.into(),
    )));
    assert_eq!(
        serde_json::to_value(failure).unwrap(),
        "AuthorityUnavailable"
    );
    assert_eq!(
        super::authority_error(ClientError::Method(AuthorityServiceError::Escalation)),
        DrawersError::Denied
    );
}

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

/// A request names a drawer by id alone, so the node chooses the descriptor: the one its realm is
/// bound to, never a readable copy, which names the same drawer but won't follow future changes.
async fn assert_canonical_reference(service: &super::Drawers, drawer: DrawerId) {
    let mut reference = service.drawers.reference_of(drawer).await.unwrap();
    let open = service.drawers.get(reference.clone()).await.unwrap();
    let hive = open.hive();
    let copy = hive
        .create_doc(
            open.acting().steward,
            big_hive::NewDoc {
                content: Some(
                    crate::keyline_drawers::descriptor_doc::stage(open.descriptor()).unwrap(),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let canonical = std::mem::replace(&mut reference.descriptor, crate::hive::doc_id(copy));
    let before = hive.certificate_version().await;
    let copied = service.drawers.get(reference).await;
    assert!(
        matches!(
            copied,
            Err(super::HostError::Drawer(super::DrawerError::NotADescriptor))
        ),
        "{:?}",
        copied.err()
    );
    let by_id = service.drawers.open_drawer(drawer).await.unwrap();
    assert_eq!(by_id.reference().descriptor, canonical);
    assert_eq!(hive.certificate_version().await, before);
}

/// `handle` reaches `drawer`, in which this node holds no realm.
async fn assert_unknown_drawer(
    service: &super::Drawers,
    hive: &crate::hive::Hive,
    handle: big_cabinet_core::authority::CapId,
    drawer: DrawerId,
    doc: big_cabinet_core::DocId,
) {
    let auth = Authorization::identity(handle);
    let before = hive.certificate_version().await;
    let describe = service
        .client
        .call_with(
            RequestContext::root(),
            auth.metadata(),
            super::DescribeDrawer {
                capability: Some(handle),
                drawer,
            },
        )
        .await;
    let add = service
        .client
        .call_with(
            RequestContext::root(),
            auth.metadata(),
            PutDoc {
                capability: handle,
                request: big_cabinet_core::drawer::views::AddDoc { drawer, doc },
            },
        )
        .await;
    let entries = service
        .client
        .call_with(
            RequestContext::root(),
            auth.metadata(),
            super::ListEntries {
                drawer,
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .await;
    assert!(
        matches!(describe, Err(ClientError::Method(DrawersError::UnknownDrawer(d))) if d == drawer),
        "{describe:?}"
    );
    assert!(
        matches!(add, Err(ClientError::Method(DrawersError::UnknownDrawer(d))) if d == drawer),
        "{add:?}"
    );
    assert!(
        matches!(entries, Err(ClientError::Method(DrawersError::UnknownDrawer(d))) if d == drawer),
        "{entries:?}"
    );
    assert_eq!(hive.certificate_version().await, before);
}

async fn assert_add_after_delist(
    service: &super::Drawers,
    handle: big_cabinet_core::authority::CapId,
    drawer: DrawerId,
    doc: big_cabinet_core::DocId,
) {
    let client = &service.client;
    let auth = Authorization::identity(handle);
    let call = RequestContext::root;
    let put = async || {
        client
            .call_with(
                call(),
                auth.metadata(),
                PutDoc {
                    capability: handle,
                    request: big_cabinet_core::drawer::views::AddDoc {
                        drawer,
                        doc: doc.clone(),
                    },
                },
            )
            .await
            .unwrap()
    };
    let visible = async || {
        let views = client
            .call_with(
                call(),
                auth.metadata(),
                ListDrawers {
                    capability: Some(handle),
                },
            )
            .await
            .unwrap();
        let view = views
            .drawers
            .iter()
            .find(|view| view.drawer == drawer)
            .unwrap();
        view.docs
            .iter()
            .find(|entry| entry.doc == doc)
            .map(|entry| entry.kind)
    };
    let added = put().await;
    assert_eq!(added.doc, doc);
    assert_eq!(added.kind, EntryKind::Shared);
    assert_eq!(visible().await, Some(EntryKind::Shared));
    client
        .call_with(
            call(),
            auth.metadata(),
            super::ChangeListing {
                capability: handle,
                drawer,
                change: super::ListingChange::Delist { doc: doc.clone() },
            },
        )
        .await
        .unwrap();
    assert_eq!(visible().await, None);
    // The same request, without a special capability, verb or roster cursor.
    assert_eq!(put().await, added);
    assert_eq!(visible().await, Some(EntryKind::Shared));
}

async fn create_and_retry(
    service: &super::Drawers,
    creator: big_cabinet_core::authority::CapId,
    reminted: big_cabinet_core::authority::CapId,
) -> DrawerHandle {
    let create = async |handle, accepts| {
        service
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(handle).metadata(),
                CreateDrawer {
                    command: "other".to_owned().try_into().unwrap(),
                    capability: Some(handle),
                    accepts,
                },
            )
            .await
    };
    let original = create(creator, None).await.unwrap();
    assert_eq!(
        create(reminted, None).await.unwrap(),
        original,
        "a lost reply replays the same drawer through a fresh handle"
    );
    let mut explicit = big_cabinet_core::drawer::node::DocKind::everything();
    explicit.reverse();
    explicit.extend(explicit.clone());
    assert_eq!(create(reminted, Some(explicit)).await.unwrap(), original);
    assert!(matches!(
        create(reminted, Some(vec![])).await,
        Err(ClientError::Method(DrawersError::CommandReused { .. }))
    ));
    original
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
                command: CommandId::try_from("steward-first".to_owned()).unwrap(),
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
                command: CommandId::try_from("steward-second".to_owned()).unwrap(),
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
            .map(|view| view.drawer)
            .collect::<std::collections::BTreeSet<_>>(),
        [first.drawer, second.drawer].into()
    );

    let third = client
        .call_with(
            call(),
            as_steward.metadata(),
            CreateDrawer {
                command: CommandId::try_from("steward-third".to_owned()).unwrap(),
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
                drawer: second.drawer,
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
    let current_default = async || {
        client
            .call_with(
                call(),
                as_creator.metadata(),
                DefaultDrawer {
                    capability: Some(creator),
                },
            )
            .await
            .unwrap()
    };
    let default = current_default().await;
    let again = current_default().await;
    assert_eq!(
        default, again,
        "the call's individual owns one default drawer"
    );
    let other = create_and_retry(&service, creator, mint(Vec::new(), true).await).await;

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
                drawer: default.drawer,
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
    let device = service.drawers.realm(default.drawer).await.unwrap().device;
    let doc = crate::hive::doc_id(
        hive.create_doc(device, big_hive::NewDoc::default())
            .await
            .unwrap(),
    );
    assert_canonical_reference(&service, default.drawer).await;
    let stranger = DrawerId::new(big_cabinet_core::drawer::GroupKey([5; 32]));
    let reaches_stranger = mint(vec![stranger], false).await;
    assert_unknown_drawer(&service, &hive, reaches_stranger, stranger, doc.clone()).await;
    assert_add_after_delist(&service, handle, default.drawer, doc.clone()).await;

    let denied = client
        .call_with(
            call(),
            as_handle.metadata(),
            ChangeMembers {
                capability: handle,
                drawer: other.drawer,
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
                command: "other".to_owned().try_into().unwrap(),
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
                    drawer: default.drawer,
                    doc: doc.clone(),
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
                drawer: default.drawer,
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

#[tokio::test(flavor = "multi_thread")]
async fn list_members_joins_member_list_with_live_standing_and_retains_removed_entries() {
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

    let drawer = client
        .call_with(
            call(),
            operator.metadata(),
            DefaultDrawer { capability: None },
        )
        .await
        .unwrap();
    let admin = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope {
                    drawers: [(drawer.drawer, DrawerAccess::Admin)].into(),
                    create: false,
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let as_admin = Authorization::identity(admin);

    let owner = service.drawers.realm(drawer.drawer).await.unwrap().group;
    let editor = people[0].invitee(&hive, drawer.drawer).await.group;
    let relay = people[0].invitee(&hive, drawer.drawer).await.group;
    let manager = people[0].invitee(&hive, drawer.drawer).await.group;
    let curator = people[0].invitee(&hive, drawer.drawer).await.group;

    for change in [
        MemberChange::AddMember {
            who: editor,
            level: MemberLevel::Edit,
        },
        MemberChange::AddRelay { who: relay },
        MemberChange::AddMemberManager { who: manager },
        MemberChange::AddCurator { who: curator },
    ] {
        client
            .call_with(
                call(),
                as_admin.metadata(),
                ChangeMembers {
                    capability: admin,
                    drawer: drawer.drawer,
                    change,
                },
            )
            .await
            .unwrap();
    }

    let roster = client
        .call_with(
            call(),
            operator.metadata(),
            ListMembers {
                capability: None,
                drawer: drawer.drawer,
            },
        )
        .await
        .unwrap();
    assert_eq!(roster.drawer, drawer.drawer);
    let by_proxy = |proxy| {
        roster
            .members
            .iter()
            .find(|entry| entry.proxy == proxy)
            .expect("proxy present in roster")
    };
    assert_eq!(by_proxy(owner).standing, MemberStanding::Owner);
    assert_eq!(by_proxy(manager).standing, MemberStanding::MemberManager);
    assert_eq!(by_proxy(curator).standing, MemberStanding::Curator);
    assert_eq!(by_proxy(editor).standing, MemberStanding::MemberEdit);
    assert_eq!(by_proxy(relay).standing, MemberStanding::Relay);

    client
        .call_with(
            call(),
            as_admin.metadata(),
            ChangeMembers {
                capability: admin,
                drawer: drawer.drawer,
                change: MemberChange::RemoveMember { who: editor },
            },
        )
        .await
        .unwrap();
    let after = client
        .call_with(
            call(),
            operator.metadata(),
            ListMembers {
                capability: None,
                drawer: drawer.drawer,
            },
        )
        .await
        .unwrap();
    let removed = after
        .members
        .iter()
        .find(|entry| entry.proxy == editor)
        .expect("removed member retained in roster");
    assert_eq!(removed.standing, MemberStanding::None);
    assert!(removed.removed_at.is_some());

    let denied_cap = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope::default(),
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let denied = client
        .call_with(
            call(),
            Authorization::identity(denied_cap).metadata(),
            ListMembers {
                capability: Some(denied_cap),
                drawer: drawer.drawer,
            },
        )
        .await;
    assert!(
        matches!(denied, Err(ClientError::Method(DrawersError::Denied))),
        "{denied:?}"
    );

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// `listEntries` needs Read on the drawer: a handle whose scope does not name it is refused, while a
/// Read handle reads the (empty) snapshot through the wire.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_requires_read_and_reads_a_snapshot_for_a_read_handle() {
    let TestHost {
        hive,
        people: _,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let client = &service.client;
    let call = RequestContext::root;

    let drawer = client
        .call_with(
            call(),
            operator.metadata(),
            DefaultDrawer { capability: None },
        )
        .await
        .unwrap();

    // A handle whose scope names no drawer cannot read the listing.
    let empty = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope::default(),
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let denied = client
        .call_with(
            call(),
            Authorization::identity(empty).metadata(),
            super::ListEntries {
                drawer: drawer.drawer,
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .await;
    assert!(
        matches!(denied, Err(ClientError::Method(DrawersError::Denied))),
        "{denied:?}"
    );

    // A Read handle reads the snapshot. The default drawer's roster is empty here, so the page is a
    // complete, caught-up snapshot with no changes.
    let reader = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope {
                    drawers: [(drawer.drawer, DrawerAccess::Read)].into(),
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let page = client
        .call_with(
            call(),
            Authorization::identity(reader).metadata(),
            super::ListEntries {
                drawer: drawer.drawer,
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .await
        .unwrap();
    assert!(page.caught_up && page.complete);
    assert!(page.changes.is_empty());

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// End-to-end wire test for `createDoc`, `addEntry` (`Share::None`, same-drawer and cross-drawer
/// `Share::Grant`), `removeEntry` (never revokes access), idempotent replay, command reuse,
/// capability checks, and unknown-member refusal.
#[tokio::test(flavor = "multi_thread")]
async fn collection_writes_create_add_remove_readd_and_replay_cleanly() {
    use big_cabinet_core::doc::CommandId;
    use big_cabinet_core::drawer::Can;
    use big_cabinet_core::drawer::Item;
    use big_cabinet_core::drawer::Level;
    use big_cabinet_core::drawer::Share;
    use big_cabinet_core::drawer::views::EntryKind;

    let TestHost {
        hive,
        people: _,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let client = &service.client;
    let call = RequestContext::root;

    let drawer = client
        .call_with(
            call(),
            operator.metadata(),
            DefaultDrawer { capability: None },
        )
        .await
        .unwrap();
    let other = client
        .call_with(
            call(),
            operator.metadata(),
            CreateDrawer {
                capability: None,
                command: CommandId::try_from("cmd-other-drawer".to_owned()).unwrap(),
                accepts: None,
            },
        )
        .await
        .unwrap();

    // A Read-only handle is denied on writes.
    let reader = client
        .call_with(
            call(),
            operator.metadata(),
            MintHostCapability {
                capability: None,
                scope: HostScope {
                    drawers: [(drawer.drawer, DrawerAccess::Read)].into(),
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let denied = client
        .call_with(
            call(),
            Authorization::identity(reader).metadata(),
            super::CreateDoc {
                command: CommandId::try_from("cmd-denied-create".to_owned()).unwrap(),
                drawer: drawer.drawer,
                datums: Default::default(),
            },
        )
        .await;
    assert!(
        matches!(denied, Err(ClientError::Method(DrawersError::Denied))),
        "{denied:?}"
    );

    // CreateDoc creates and lists atomically, replays cleanly, and refuses command reuse.
    let create_cmd = CommandId::try_from("cmd-create-doc-1".to_owned()).unwrap();
    let created = client
        .call_with(
            call(),
            operator.metadata(),
            super::CreateDoc {
                command: create_cmd.clone(),
                drawer: drawer.drawer,
                datums: Default::default(),
            },
        )
        .await
        .unwrap();
    let replayed = client
        .call_with(
            call(),
            operator.metadata(),
            super::CreateDoc {
                command: create_cmd.clone(),
                drawer: drawer.drawer,
                datums: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(replayed, created);
    let reused = client
        .call_with(
            call(),
            operator.metadata(),
            super::CreateDoc {
                command: create_cmd,
                drawer: other.drawer,
                datums: Default::default(),
            },
        )
        .await;
    assert!(
        matches!(
            reused,
            Err(ClientError::Method(DrawersError::CommandReused { .. }))
        ),
        "{reused:?}"
    );

    // RemoveEntry inserts a removal occurrence without revoking access, and replays cleanly.
    let remove_cmd = CommandId::try_from("cmd-remove-doc-1".to_owned()).unwrap();
    let removed = client
        .call_with(
            call(),
            operator.metadata(),
            super::RemoveEntry {
                command: remove_cmd.clone(),
                drawer: drawer.drawer,
                item: Item::doc(created.doc.clone()),
            },
        )
        .await
        .unwrap();
    assert_eq!(removed.drawer_still_has, Can::Edit);
    let remove_replay = client
        .call_with(
            call(),
            operator.metadata(),
            super::RemoveEntry {
                command: remove_cmd,
                drawer: drawer.drawer,
                item: Item::doc(created.doc.clone()),
            },
        )
        .await
        .unwrap();
    assert_eq!(remove_replay, removed);

    // AddEntry re-adds with Share::None and preserves Owned origin; replays cleanly.
    let add_cmd = CommandId::try_from("cmd-add-doc-1".to_owned()).unwrap();
    let added = client
        .call_with(
            call(),
            operator.metadata(),
            super::AddEntry {
                command: add_cmd.clone(),
                drawer: drawer.drawer,
                item: Item::doc(created.doc.clone()),
                share: Share::none(),
            },
        )
        .await
        .unwrap();
    assert_eq!(added.share, None);
    assert_eq!(added.entry.origin, EntryKind::Owned);
    assert_eq!(added.entry.you_can, Can::Edit);
    let add_replay = client
        .call_with(
            call(),
            operator.metadata(),
            super::AddEntry {
                command: add_cmd,
                drawer: drawer.drawer,
                item: Item::doc(created.doc.clone()),
                share: Share::none(),
            },
        )
        .await
        .unwrap();
    assert_eq!(add_replay, added);

    // AddEntry with same-drawer Share::Grant returns a ShareId.
    let grant_added = client
        .call_with(
            call(),
            operator.metadata(),
            super::AddEntry {
                command: CommandId::try_from("cmd-add-grant-same".to_owned()).unwrap(),
                drawer: drawer.drawer,
                item: Item::doc(created.doc.clone()),
                share: Share::grant(Level::Read, drawer.drawer),
            },
        )
        .await
        .unwrap();
    assert!(grant_added.share.is_some());

    // AddEntry with unknown union member is refused as InvalidRequest.
    let unknown_item: Item =
        serde_json::from_value(serde_json::json!({ "$type": "org.example.future.item" })).unwrap();
    let invalid = client
        .call_with(
            call(),
            operator.metadata(),
            super::AddEntry {
                command: CommandId::try_from("cmd-add-unknown".to_owned()).unwrap(),
                drawer: drawer.drawer,
                item: unknown_item,
                share: Share::none(),
            },
        )
        .await;
    assert!(
        matches!(
            invalid,
            Err(ClientError::Method(DrawersError::InvalidRequest))
        ),
        "{invalid:?}"
    );

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// The member list and the documents it refers to are written by other people, so what one of them
/// got wrong costs that row or that detail, not the roster.
#[tokio::test(flavor = "multi_thread")]
async fn list_members_skips_malformed_rows_and_undecodable_details() {
    use automerge::ReadDoc;
    use automerge::transaction::Transactable;
    use big_cabinet_core::DatumKey;
    use big_cabinet_core::DatumReference;
    use big_cabinet_core::ReferenceDocId;
    use big_cabinet_core::anchoring::DrawerMember;
    use big_cabinet_core::anchoring::MemberRole;
    use big_cabinet_core::datum::DatumMember;
    use big_cabinet_core::drawer::GroupKey;
    use big_cabinet_core::profile::Profile;

    use crate::keyline_drawers::invites::doc_ops;

    let TestHost {
        hive,
        people,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let drawer = service
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            DefaultDrawer { capability: None },
        )
        .await
        .unwrap();
    let open = service.drawers.open_drawer(drawer.drawer).await.unwrap();
    let owner = open.acting().group;
    let named = people[0].invitee(&hive, drawer.drawer).await.group;
    let garbled = people[0].invitee(&hive, drawer.drawer).await.group;
    let undecodable_row = people[0].invitee(&hive, drawer.drawer).await.group;

    let readable = doc_ops::stage_datum(
        "main",
        &Profile {
            display_name: Some("Bob".into()),
            attestation: None,
            extra: Default::default(),
        },
    )
    .unwrap();
    let mut undecodable = automerge::AutoCommit::new();
    let datums = undecodable
        .put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
        .unwrap();
    undecodable
        .put(&datums, format!("{}/main", Profile::ID), "not a profile")
        .unwrap();
    let undecodable = automerge::Automerge::load(&undecodable.save()).unwrap();
    let mut profiles = vec![];
    for content in [readable, undecodable] {
        let doc = hive
            .create_doc(
                open.acting().steward,
                big_hive::NewDoc {
                    content: Some(content),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        profiles.push(DatumReference::new(
            ReferenceDocId::Concrete(crate::hive::doc_id(doc)),
            DatumKey::from_text(Profile::ID, "main").unwrap(),
        ));
    }
    let [readable, undecodable] = profiles.try_into().unwrap();
    // The right length and encoding for a key, but not a point on the curve.
    let off_curve = (0..=u8::MAX)
        .map(|byte| [byte; 32])
        .find(|bytes| Identifier::from_bytes(*bytes).is_err())
        .expect("about half of all encodings are not points");
    let rows = [
        (named.to_string(), Some(readable)),
        (garbled.to_string(), Some(undecodable)),
        ("not-a-key".to_owned(), None),
        (GroupKey(off_curve).to_string(), None),
    ];
    doc_ops::edit_hydrated(
        &hive,
        &open.descriptor().member_list,
        open.acting().device,
        move |tx| {
            rows.into_iter().try_for_each(|(slot, profile)| {
                let row = DrawerMember {
                    role: MemberRole::MemberRead,
                    profile,
                    identity: None,
                    removed_at: None,
                    extra: Default::default(),
                };
                doc_ops::write_datum(tx, &slot, &row)
            })?;
            let (_, datums) = tx
                .get(automerge::ROOT, "datums")
                .unwrap()
                .expect("the rows above are in it");
            tx.put(
                &datums,
                format!("{}/{undecodable_row}", DrawerMember::ID),
                "not a member",
            )
            .map_err(|error| error.to_string())
        },
    )
    .await
    .unwrap();

    let roster = service
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            ListMembers {
                capability: None,
                drawer: drawer.drawer,
            },
        )
        .await
        .unwrap();
    assert_eq!(roster.members.len(), 3, "{roster:?}");
    for (proxy, has_profile, display_name) in [
        (owner, false, None),
        (named, true, Some("Bob")),
        (garbled, true, None),
    ] {
        let entry = roster
            .members
            .iter()
            .find(|entry| entry.proxy == proxy)
            .expect("a valid row is listed");
        assert_eq!(entry.profile_ref.is_some(), has_profile, "{entry:?}");
        assert_eq!(entry.display_name.as_deref(), display_name, "{entry:?}");
    }

    drop(open);
    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owners_title_a_drawer_and_only_those_who_may_read_it_see_that() {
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
    let create = async |command: &str| {
        client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                CreateDrawer {
                    command: CommandId::try_from(command.to_owned()).unwrap(),
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .unwrap()
    };
    let titled = create("titled").await;
    let untitled = create("untitled").await;
    let handle = async |drawers| {
        client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                MintHostCapability {
                    capability: None,
                    scope: HostScope {
                        drawers,
                        ..Default::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id
    };
    let admin = handle([(titled.drawer, DrawerAccess::Admin)].into()).await;
    let writer = handle([(titled.drawer, DrawerAccess::Write)].into()).await;
    let elsewhere = handle([(untitled.drawer, DrawerAccess::Admin)].into()).await;

    let change = async |capability, title: Option<&str>, description: Option<&str>| {
        client
            .call_with(
                RequestContext::root(),
                Authorization::identity(capability).metadata(),
                ChangeText {
                    capability,
                    drawer: titled.drawer,
                    title: title.map(Into::into),
                    description: description.map(Into::into),
                    sensitive: false,
                },
            )
            .await
    };
    let titles = async |capability: big_cabinet_core::authority::CapId| {
        client
            .call_with(
                RequestContext::root(),
                Authorization::identity(capability).metadata(),
                ListDrawers {
                    capability: Some(capability),
                },
            )
            .await
            .unwrap()
            .drawers
            .into_iter()
            .map(|view| (view.drawer, view.title))
            .collect::<Vec<_>>()
    };
    let described = async || {
        let metadata = client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                super::DescribeDrawer {
                    capability: None,
                    drawer: titled.drawer,
                },
            )
            .await
            .unwrap();
        (metadata.title, metadata.description)
    };

    assert_eq!(titles(admin).await, [(titled.drawer, None)]);
    change(admin, Some("Kitchen"), Some("Quotes"))
        .await
        .unwrap();
    assert_eq!(
        titles(writer).await,
        [(titled.drawer, Some("Kitchen".into()))]
    );
    assert_eq!(titles(elsewhere).await, [(untitled.drawer, None)]);
    for refused in [writer, elsewhere] {
        let refused = change(refused, Some("Mine"), None).await;
        assert!(
            matches!(refused, Err(ClientError::Method(DrawersError::Denied))),
            "{refused:?}"
        );
    }

    // Rotating the managers rewrites the descriptor, which is the same document.
    let manager = people[0].invitee(&hive, titled.drawer).await.group;
    for change in [
        MemberChange::AddMemberManager { who: manager },
        MemberChange::RemoveMemberManager { who: manager },
    ] {
        client
            .call_with(
                RequestContext::root(),
                Authorization::identity(admin).metadata(),
                ChangeMembers {
                    capability: admin,
                    drawer: titled.drawer,
                    change,
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        described().await,
        (Some("Kitchen".into()), Some("Quotes".into()))
    );

    // An absent field is left alone, an empty one is removed, and the list shows the new title.
    change(admin, Some("Old kitchen"), None).await.unwrap();
    assert_eq!(
        titles(admin).await,
        [(titled.drawer, Some("Old kitchen".into()))]
    );
    change(admin, None, Some("")).await.unwrap();
    assert_eq!(described().await, (Some("Old kitchen".into()), None));

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// The descriptor is an ordinary document, so another editor may have written its texts.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_keeps_a_texts_media_type_and_replaces_a_malformed_one() {
    use automerge::ReadDoc;
    use automerge::transaction::Transactable;
    use big_cabinet_core::text::TextDatum;

    use crate::keyline_drawers::invites::doc_ops;
    use crate::keyline_drawers::titles::DrawerText;

    let TestHost {
        hive,
        service,
        stop,
        authority_stop,
        ..
    } = boot_test_host().await;
    let drawers = &service.drawers;
    let drawer = drawers.default_drawer().await.unwrap();
    let open = drawers.get(drawer.clone()).await.unwrap();
    doc_ops::edit_hydrated(&hive, &drawer.descriptor, open.acting().steward, |tx| {
        let markdown = TextDatum {
            mime: "text/markdown".into(),
            value: "*Quotes*".into(),
            extra: [("language".to_owned(), "en".into())].into_iter().collect(),
        };
        doc_ops::write_datum(tx, "description", &markdown)?;
        let (_, datums) = tx.get(automerge::ROOT, "datums").unwrap().unwrap();
        tx.put(&datums, "org.example.daybook.text/title", 7)
            .unwrap();
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        drawers.drawer_text(drawer.drawer).await.unwrap(),
        DrawerText {
            title: None,
            description: Some("*Quotes*".into()),
        }
    );

    let change = DrawerText {
        title: Some("Kitchen".into()),
        description: Some("*Plans*".into()),
    };
    drawers
        .change_text(drawer.drawer, change.clone(), false)
        .await
        .unwrap();
    assert_eq!(drawers.drawer_text(drawer.drawer).await.unwrap(), change);
    let stored = doc_ops::read_hydrated(&hive, &drawer.descriptor, |doc| {
        doc_ops::read_datum::<TextDatum>(doc, "description")
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(stored.mime, "text/markdown");
    assert_eq!(stored.extra["language"], "en");

    drop(open);
    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// What this node may do is cut down to the caller's own grant, and the roster says who this node
/// is in it.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_is_told_only_what_it_may_do_and_who_it_is() {
    let TestHost {
        hive,
        people: _,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let operator = Authorization::identity(authority.root);
    let client = &service.client;
    let drawer = client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            CreateDrawer {
                command: CommandId::try_from("mine".to_owned()).unwrap(),
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap()
        .drawer;
    let permitted = async |access: Option<DrawerAccess>| {
        let capability = match access {
            Some(access) => Some(
                client
                    .call_with(
                        RequestContext::root(),
                        operator.metadata(),
                        MintHostCapability {
                            capability: None,
                            scope: HostScope {
                                drawers: [(drawer, access)].into(),
                                ..Default::default()
                            },
                            rights: Rights::USE,
                            subject: None,
                        },
                    )
                    .await
                    .unwrap()
                    .capability_id,
            ),
            None => None,
        };
        let identity = Authorization::identity(capability.unwrap_or(authority.root));
        let listed = client
            .call_with(
                RequestContext::root(),
                identity.metadata(),
                ListDrawers { capability },
            )
            .await
            .unwrap()
            .drawers;
        assert_eq!(listed.len(), 1);
        listed[0].permitted.clone()
    };
    let owner = Permitted {
        edit: true,
        publish: true,
        grant: KnownInviteGrantRole::ALL.to_vec(),
        remove: KnownInviteGrantRole::ALL.to_vec(),
    };
    assert_eq!(permitted(None).await, owner);
    assert_eq!(permitted(Some(DrawerAccess::Admin)).await, owner);
    assert_eq!(
        permitted(Some(DrawerAccess::Write)).await,
        Permitted {
            edit: true,
            publish: true,
            ..Default::default()
        }
    );
    assert_eq!(
        permitted(Some(DrawerAccess::Read)).await,
        Permitted::default()
    );

    let roster = client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            ListMembers {
                capability: None,
                drawer,
            },
        )
        .await
        .unwrap();
    assert_eq!(roster.members.len(), 1);
    assert_eq!(roster.members[0].proxy, roster.you);

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

/// A private title lives on the member-only root, never on the relay-readable descriptor, and is
/// preferred over a public one while it can be read. A drawer without that root refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn a_sensitive_title_stays_off_the_descriptor_and_is_preferred() {
    use big_cabinet_core::drawer::node::DocKind;
    use big_cabinet_core::text::TextDatum;

    use crate::keyline_drawers::descriptor_doc;
    use crate::keyline_drawers::host::HostError;
    use crate::keyline_drawers::invites::doc_ops;
    use crate::keyline_drawers::titles::DrawerText;

    let TestHost {
        hive,
        service,
        stop,
        authority_stop,
        ..
    } = boot_test_host().await;
    let drawers = &service.drawers;
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let open = drawers.get(drawer.clone()).await.unwrap();
    let sensitive = open
        .sensitive_meta_doc()
        .expect("a new drawer has a member-only root")
        .clone();
    let descriptor = drawer.descriptor.clone();
    drop(open);

    let private = DrawerText {
        title: Some("Kitchen".into()),
        description: Some("Secret plans".into()),
    };
    drawers
        .change_text(drawer.drawer, private.clone(), true)
        .await
        .unwrap();

    // The text is on the member-only doc, and not on the descriptor a relay syncs.
    let on_sensitive = doc_ops::read_hydrated(&hive, &sensitive, |doc| {
        doc_ops::read_datum::<TextDatum>(doc, "title")
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(on_sensitive.value, "Kitchen");
    let on_descriptor = doc_ops::read_hydrated(&hive, &descriptor, |doc| {
        doc_ops::read_datum::<TextDatum>(doc, "title")
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        on_descriptor.is_none(),
        "a private title must not reach the descriptor"
    );
    assert_eq!(drawers.drawer_text(drawer.drawer).await.unwrap(), private);

    // A public title is kept separately, and the private one wins while it can be read.
    drawers
        .change_text(
            drawer.drawer,
            DrawerText {
                title: Some("Public name".into()),
                description: None,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        drawers.drawer_text(drawer.drawer).await.unwrap().title,
        Some("Kitchen".into())
    );

    // Removing the private title falls back to the public one.
    drawers
        .change_text(
            drawer.drawer,
            DrawerText {
                title: Some("".into()),
                description: Some("".into()),
            },
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        drawers.drawer_text(drawer.drawer).await.unwrap().title,
        Some("Public name".into())
    );

    // Deleting the binding must not redirect a private write to public storage.
    let open = drawers.get(drawer.clone()).await.unwrap();
    let mut stripped = open.descriptor().clone();
    stripped.sensitive_meta = None;
    doc_ops::edit_hydrated(&hive, &descriptor, open.acting().steward, move |tx| {
        descriptor_doc::write(tx, &stripped)
    })
    .await
    .unwrap();
    drop(open);
    let refused = drawers
        .change_text(
            drawer.drawer,
            DrawerText {
                title: Some("Mine".into()),
                description: None,
            },
            true,
        )
        .await;
    assert!(
        matches!(refused, Err(HostError::NoSensitiveRoot(_))),
        "{refused:?}"
    );
    let still_public = doc_ops::read_hydrated(&hive, &descriptor, |doc| {
        doc_ops::read_datum::<TextDatum>(doc, "title")
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(still_public.value, "Public name");

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}
