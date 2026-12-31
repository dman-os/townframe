use std::sync::Arc;

use big_cabinet_core::anchoring::MemberRole;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::RemoveMember;
use big_cabinet_core::drawer::service::SetRole;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::KnownInviteGrantRole as Grant;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::text::DESCRIPTION;
use big_cabinet_core::text::TITLE;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use secret_utils_rs::SecretStore;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use sqlite_rs::SqliteRuntime;

use super::DrawersConfig;
use super::boot_host;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::node;
use crate::keyline_drawers::test_hive::start_datum_worker;
use crate::keyline_drawers::test_hive::whole;
use crate::keyline_drawers::titles::tests::Docs;

/// Direct and IRPC clients receive the enum, not just its Display text. Do not put
/// implementation diagnostics or even fragments of a malformed link in that enum.
#[test]
fn drawer_errors_keep_diagnostics_out_of_application_replies() {
    use big_cabinet_core::authority::AuthorityServiceError;

    use crate::keyline_drawers::invites::InviteHostError;

    let private = "internal path or invitation bytes";
    let drawer = DrawerId::new([37; 32]);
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

pub(in crate::keyline_drawers) struct TestHost {
    pub(in crate::keyline_drawers) hive: Arc<crate::hive::Hive>,
    pub(in crate::keyline_drawers) people: Vec<crate::keyline_drawers::test_hive::Person>,
    pub(in crate::keyline_drawers) service: super::Drawers,
    pub(in crate::keyline_drawers) stop: service_utils_rs::StopToken,
    pub(in crate::keyline_drawers) authority: crate::authority::Authority,
    pub(in crate::keyline_drawers) authority_stop: service_utils_rs::StopToken,
}

pub(in crate::keyline_drawers) async fn boot_test_host() -> TestHost {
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
            list_doc("add-to-unknown", drawer, doc),
        )
        .await;
    let entries = service
        .client
        .call_with(RequestContext::root(), auth.metadata(), whole(drawer))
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

/// A document the drawer has no access to is shared into it, taken out and put back, all through
/// `handle`, whose scope is this drawer and nothing else.
async fn assert_scoped_add_remove_and_add_back(
    service: &super::Drawers,
    operator: &Authorization,
    handle: big_cabinet_core::authority::CapId,
    drawer: DrawerId,
    doc: big_cabinet_core::DocId,
) {
    let client = &service.client;
    let auth = Authorization::identity(handle);
    let call = RequestContext::root;
    let item = Item::doc(doc);
    let add = async |auth: &Authorization, command| {
        client
            .call_with(
                call(),
                auth.metadata(),
                super::AddEntry {
                    command: CommandId::try_from(String::from(command)).unwrap(),
                    drawer,
                    item: item.clone(),
                    share: Share::grant(Level::Edit, drawer),
                },
            )
            .await
    };
    let listed = async || {
        client
            .call_with(call(), auth.metadata(), whole(drawer))
            .await
            .unwrap()
            .changes
    };
    assert_eq!(listed().await, []);
    // The seat can edit the document, and the handle doesn't reach it through any drawer it names.
    let denied = add(&auth, "scoped-add").await;
    assert!(
        matches!(denied, Err(ClientError::Method(DrawersError::Denied))),
        "{denied:?}"
    );
    let added = add(operator, "operator-add").await.unwrap();
    assert_eq!(added.entry.item, item);
    assert_eq!(
        (added.entry.origin, added.entry.you_can),
        (EntryKind::Shared, Can::Edit)
    );
    assert_eq!(listed().await, [Change::put(added.entry.clone())]);
    let removed = client
        .call_with(
            call(),
            auth.metadata(),
            super::RemoveEntry {
                command: CommandId::try_from("scoped-remove".to_owned()).unwrap(),
                drawer,
                item: item.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(removed.drawer_still_has, Can::Edit);
    assert_eq!(listed().await, []);
    // The same request under a new command, without a special capability, verb or roster cursor.
    assert_eq!(add(&auth, "scoped-add-back").await.unwrap(), added);
    assert_eq!(listed().await, [Change::put(added.entry)]);
}

/// List `doc` in `drawer` without giving anyone access to it.
fn list_doc(command: &str, drawer: DrawerId, doc: big_cabinet_core::DocId) -> super::AddEntry {
    super::AddEntry {
        command: CommandId::try_from(command.to_owned()).unwrap(),
        drawer,
        item: Item::doc(doc),
        share: Share::none(),
    }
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
    admit(
        &service.drawers,
        second.drawer,
        bob.group,
        Grant::MemberRead,
    )
    .await;
    client
        .call_with(
            call(),
            as_steward.metadata(),
            set_role(
                "steward",
                second.drawer,
                bob.group,
                AssignableRole::MemberEdit,
            ),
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
    admit(&service.drawers, default.drawer, bob, Grant::MemberRead).await;
    client
        .call_with(
            call(),
            as_handle.metadata(),
            set_role("handle", default.drawer, bob, AssignableRole::MemberEdit),
        )
        .await
        .unwrap();
    let power = hive
        .agent_access_on(
            Identifier::from_bytes(bob_realm.group.0).unwrap(),
            service
                .drawers
                .node_of(default.drawer)
                .await
                .unwrap()
                .unwrap(),
        )
        .await;
    assert!(power >= Some(Power::Edit));
    let device = service.drawers.realm(default.drawer).await.unwrap().device;
    let doc = crate::hive::doc_id(
        hive.create_doc(device, big_hive::NewDoc::default())
            .await
            .unwrap(),
    );
    let stranger = DrawerId::new([5; 32]);
    let reaches_stranger = mint(vec![stranger], false).await;
    assert_unknown_drawer(&service, &hive, reaches_stranger, stranger, doc.clone()).await;
    let (worker, _tasks) = start_datum_worker(service.drawers.datum_set(), &hive).await;
    assert_scoped_add_remove_and_add_back(&service, &operator, handle, default.drawer, doc.clone())
        .await;

    let denied = client
        .call_with(
            call(),
            as_handle.metadata(),
            remove_member("elsewhere", other.drawer, bob),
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
            list_doc("add-as-reader", default.drawer, doc),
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
            remove_member("as-reader", default.drawer, bob),
        )
        .await;
    assert!(
        matches!(members, Err(ClientError::Method(DrawersError::Denied))),
        "{members:?}"
    );

    worker.stop().await;
    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}

async fn admit(drawers: &KeylineDrawers, drawer: DrawerId, who: GroupKey, role: Grant) {
    let open = drawers.open_drawer(drawer).await.unwrap();
    let who = Identifier::from_bytes(who.0).unwrap();
    open.admit(who, role).await.unwrap();
}

fn set_role(command: &str, drawer: DrawerId, who: GroupKey, role: AssignableRole) -> SetRole {
    SetRole {
        command: command.to_owned().try_into().unwrap(),
        drawer,
        member: MemberId(who),
        role,
    }
}

fn remove_member(command: &str, drawer: DrawerId, who: GroupKey) -> RemoveMember {
    RemoveMember {
        command: command.to_owned().try_into().unwrap(),
        drawer,
        member: MemberId(who),
    }
}

/// Somebody passes through every role and out, by the operator and by a handle on the drawer. A
/// repeated request does nothing more, even when somebody else has changed the same thing since.
#[tokio::test(flavor = "multi_thread")]
async fn a_members_role_is_set_and_taken_away_once() {
    let TestHost {
        hive,
        people,
        service,
        stop,
        authority,
        authority_stop,
    } = boot_test_host().await;
    let drawer = service.drawers.default_drawer().await.unwrap();
    let operator = Authorization::identity(authority.root).metadata();
    let member = people[0].invitee(&hive, drawer).await.group;
    let set = async |command: &str, role| {
        let request = set_role(command, drawer, member, role);
        let call = RequestContext::root();
        let client = &service.client;
        client.call_with(call, operator.clone(), request).await
    };
    let remove = async |command: &str, who| {
        let request = remove_member(command, drawer, who);
        let call = RequestContext::root();
        let client = &service.client;
        client.call_with(call, operator.clone(), request).await
    };
    // What the list says and what the graph does, which have to agree.
    let stands = async || {
        let row = service.drawers.list_members(drawer).await.unwrap();
        let row = row
            .into_iter()
            .find(|row| row.member == MemberId(member))
            .unwrap();
        (row.role, row.standing, row.removed_at.is_some())
    };
    let refused = |result: Result<(), ClientError<DrawersError>>| match result {
        Err(ClientError::Method(error)) => error,
        other => panic!("{other:?}"),
    };

    // Nobody gets in by being given a role.
    let outsider = refused(set("outsider", AssignableRole::Curator).await);
    assert_eq!(outsider, DrawersError::NotAMember(MemberId(member)));
    admit(&service.drawers, drawer, member, Grant::MemberRead).await;

    let as_role = [
        (
            AssignableRole::MemberManager,
            MemberRole::MemberManager,
            MemberStanding::MemberManager,
        ),
        (
            AssignableRole::MemberRead,
            MemberRole::MemberRead,
            MemberStanding::MemberRead,
        ),
        (
            AssignableRole::Curator,
            MemberRole::Curator,
            MemberStanding::Curator,
        ),
        (
            AssignableRole::MemberManager,
            MemberRole::MemberManager,
            MemberStanding::MemberManager,
        ),
        (
            AssignableRole::Curator,
            MemberRole::Curator,
            MemberStanding::Curator,
        ),
        (
            AssignableRole::MemberEdit,
            MemberRole::MemberEdit,
            MemberStanding::MemberEdit,
        ),
    ];
    for (step, (role, recorded, standing)) in as_role.into_iter().enumerate() {
        set(&format!("step-{step}"), role).await.unwrap();
        assert_eq!(stands().await, (recorded, standing, false), "step {step}");
    }

    // The first of those again, whose answer may have been lost.
    let version = hive.certificate_version().await;
    set("step-0", AssignableRole::MemberManager).await.unwrap();
    assert_eq!(hive.certificate_version().await, version);
    let other = refused(set("step-0", AssignableRole::MemberRead).await);
    assert!(
        matches!(other, DrawersError::CommandReused { .. }),
        "{other:?}"
    );
    // One with nothing to change is remembered too.
    set("same", AssignableRole::MemberEdit).await.unwrap();
    set("later", AssignableRole::MemberRead).await.unwrap();
    set("same", AssignableRole::MemberEdit).await.unwrap();
    let as_reader = (MemberRole::MemberRead, MemberStanding::MemberRead, false);
    assert_eq!(stands().await, as_reader);

    remove("remove", member).await.unwrap();
    let gone = (MemberRole::MemberRead, MemberStanding::None, true);
    assert_eq!(stands().await, gone);
    remove("remove", member).await.unwrap();
    let again = refused(remove("remove-again", member).await);
    assert_eq!(again, DrawersError::NotAMember(MemberId(member)));
    let owner = service.drawers.realm(drawer).await.unwrap().group;
    let owner = refused(remove("remove-owner", owner).await);
    assert!(matches!(owner, DrawersError::NotAMember(_)), "{owner:?}");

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

    for (who, role) in [
        (editor, Grant::MemberEdit),
        (manager, Grant::MemberManager),
        (curator, Grant::Curator),
    ] {
        admit(&service.drawers, drawer.drawer, who, role).await;
    }
    let open = service.drawers.open_drawer(drawer.drawer).await.unwrap();
    open.add_relay(Identifier::from_bytes(relay.0).unwrap())
        .await
        .unwrap();
    drop(open);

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
            .find(|entry| entry.member == MemberId(proxy))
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
            remove_member("editor", drawer.drawer, editor),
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
        .find(|entry| entry.member == MemberId(editor))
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
            whole(drawer.drawer),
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
            whole(drawer.drawer),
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
            .find(|entry| entry.member == MemberId(proxy))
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

    let descriptor = titled.drawer.doc();
    let docs = Docs::boot(&service.drawers).await;
    let change = async |texts: &[(&str, Option<&str>)]| {
        docs.write(titled.drawer, &descriptor, texts).await.unwrap();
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
    change(&[(TITLE, Some("Kitchen")), (DESCRIPTION, Some("Quotes"))]).await;
    assert_eq!(
        titles(writer).await,
        [(titled.drawer, Some("Kitchen".into()))]
    );
    assert_eq!(titles(elsewhere).await, [(untitled.drawer, None)]);
    // A grant to write what the drawer lists is not one to write what the drawer is.
    let lists = DocScope {
        drawers: [(
            titled.drawer.doc(),
            DrawerReach::all_kinds(DrawerAccess::Write),
        )]
        .into(),
        ..Default::default()
    };
    assert_eq!(
        docs.write_with(
            lists,
            titled.drawer,
            &descriptor,
            WriteMode::AtCurrent,
            &[(TITLE, Some("Mine"))],
        )
        .await,
        Err(DocsError::Denied)
    );

    // Rotating the managers rewrites the descriptor, which is the same document.
    let manager = people[0].invitee(&hive, titled.drawer).await.group;
    admit(
        &service.drawers,
        titled.drawer,
        manager,
        Grant::MemberManager,
    )
    .await;
    service
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(admin).metadata(),
            remove_member("manager", titled.drawer, manager),
        )
        .await
        .unwrap();
    assert_eq!(
        described().await,
        (Some("Kitchen".into()), Some("Quotes".into()))
    );

    // A text that isn't named is left alone, and the list shows the new title.
    change(&[(TITLE, Some("Old kitchen"))]).await;
    assert_eq!(
        titles(admin).await,
        [(titled.drawer, Some("Old kitchen".into()))]
    );
    change(&[(DESCRIPTION, None)]).await;
    assert_eq!(described().await, (Some("Old kitchen".into()), None));

    docs.stop().await;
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
    assert_eq!(roster.members[0].member, roster.you);

    drop(service);
    stop.stop().await;
    authority_stop.stop().await;
    hive.shutdown().await;
}
