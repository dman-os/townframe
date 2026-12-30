use std::sync::Arc;
use std::sync::OnceLock;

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
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::Notify;

use super::HostError;
use super::KeylineDrawers;
use super::Realm;
use super::RealmObserver;
use crate::hive::DocRealms;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::DrawerUse;
use crate::keyline_drawers::realm::keyring_name;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::TestNode;
use crate::keyline_drawers::test_hive::node;
use crate::keyline_drawers::titles::DrawerText;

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
        let before = test.hive.individuals();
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
            let reserved = reserved.record(&test.db).await.unwrap();
            let realm = drawers
                .realms
                .mint(
                    reference.drawer,
                    reserved.proxy(),
                    &reference.descriptor,
                    DrawerUse::Ordinary,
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
        if !committed {
            assert_eq!(
                test.hive.individuals(),
                before,
                "uncommitted realm registrations survived recovery"
            );
        }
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
        assert_eq!(views[0].drawer, actual.drawer);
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
    let text = drawers.drawer_text(first.drawer).await.unwrap();
    assert_eq!(text.title.as_deref(), Some("Main drawer"));
    assert!(text.description.is_some());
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

enum AfterRegistration {
    LoseDevice(Arc<secret_utils_rs::SecretStore>),
    Pause(Arc<Notify>),
}

struct FirstMint {
    realm: OnceLock<Realm>,
    action: AfterRegistration,
}

impl RealmObserver for FirstMint {
    fn minted<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if self.realm.set(*realm).is_err() {
                return;
            }
            match &self.action {
                AfterRegistration::LoseDevice(secrets) => {
                    let (service, name) =
                        keyring_name(NODE, "seed", "device", &realm.drawer.node().0);
                    assert!(secrets.delete_secret(service, &name).await.unwrap());
                }
                AfterRegistration::Pause(registered) => {
                    registered.notify_one();
                    std::future::pending::<()>().await;
                }
            }
        })
    }
    fn forgotten<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        assert_eq!(self.realm.get(), Some(realm));
        Box::pin(async {})
    }
    fn serve_individual(&self, _: IndividualId) -> BoxFuture<'_, ()> {
        unreachable!()
    }
    fn unserve_individual(&self, _: IndividualId) -> BoxFuture<'_, ()> {
        unreachable!()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_initial_signing_releases_both_hive_registrations() {
    use super::FoundError;

    // Simulate the keyring losing the device just after registration. The
    // descriptor seed is the first thing the device must sign.
    let test = node(1).await;
    let drawers = service(&test).await;
    let before = test.hive.individuals();
    let observer = Arc::new(FirstMint {
        realm: OnceLock::new(),
        action: AfterRegistration::LoseDevice(Arc::clone(&test.secrets)),
    });
    drawers
        .observe_realms(Arc::<FirstMint>::clone(&observer))
        .await
        .unwrap();
    assert!(matches!(
        drawers.default_drawer().await,
        Err(HostError::Found(FoundError::Content(_)))
    ));
    let lost = observer.realm.get().unwrap();
    assert!(drawers.realms.get(lost.drawer).await.unwrap().is_none());
    assert_eq!(test.hive.individuals(), before);
    assert!(!drawers.is_steward(lost.steward));
    let retry = drawers.default_drawer().await.unwrap();
    assert_ne!(retry.drawer, lost.drawer);
    assert_eq!(drawers.held_drawers().await.unwrap(), [retry]);
    drop(drawers);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_first_use_founds_one_default_and_one_system_drawer() {
    use crate::keyline_drawers::placement::Placement;

    let test = node(1).await;
    let drawers = Arc::new(service(&test).await);
    let lookup = async || {
        let default = drawers.default_drawer().await.unwrap();
        let system = Placement::system(Arc::clone(&drawers)).await.unwrap();
        [default, system.reference().clone()]
    };
    let (a, b, explicit) = tokio::join!(
        lookup(),
        lookup(),
        drawers.create(DocKind::everything(), true)
    );
    assert_eq!(a, b);
    assert_eq!(
        explicit.unwrap(),
        a[0],
        "explicit default bypassed first-use lookup"
    );
    assert_ne!(a[0], a[1]);
    assert_eq!(drawers.realm_entries().await.unwrap().len(), 2);
    drop(drawers);
    test.hive.shutdown().await;
}

async fn check_interrupted_creation(used_as: DrawerUse) {
    use crate::keyline_drawers::placement::Placement;

    let lookup = async |drawers: &Arc<KeylineDrawers>| match used_as {
        DrawerUse::Default => drawers.default_drawer().await.unwrap(),
        DrawerUse::System => Placement::system(Arc::clone(drawers))
            .await
            .unwrap()
            .reference()
            .clone(),
        DrawerUse::Ordinary => unreachable!(),
    };
    let test = node(1).await;
    let drawers = Arc::new(service(&test).await);
    let before = test.hive.individuals();
    let registered = Arc::new(Notify::new());
    let observer = Arc::new(FirstMint {
        realm: OnceLock::new(),
        action: AfterRegistration::Pause(Arc::clone(&registered)),
    });
    drawers
        .observe_realms(Arc::<FirstMint>::clone(&observer))
        .await
        .unwrap();

    // Drop the creation future inside minted, before signing. An ordinary
    // error would run the caller's cleanup instead of testing recovery.
    tokio::select! {
        () = registered.notified() => {},
        _ = lookup(&drawers) => panic!("creation finished without pausing"),
    }
    let interrupted = *observer.realm.get().unwrap();
    let during = test.hive.individuals();
    assert!(during.contains(&interrupted.steward));
    assert!(during.contains(&interrupted.device));
    assert!(drawers.is_steward(interrupted.steward));
    if used_as == DrawerUse::Default {
        assert!(matches!(
            drawers.default_drawer().await,
            Err(HostError::Drawer(super::DrawerError::Absent))
        ));
        assert_eq!(drawers.realm_entries().await.unwrap().len(), 1);
    }
    drop(drawers);

    if used_as == DrawerUse::System {
        // A cold start must not try to load the abandoned keys before it
        // can clean them up, even if the keyring lost one of them.
        test.hive.unregister_individual(interrupted.steward).await;
        test.hive.unregister_individual(interrupted.device).await;
        let (service, name) = keyring_name(NODE, "seed", "device", &interrupted.drawer.node().0);
        assert!(test.secrets.delete_secret(service, &name).await.unwrap());
    }
    let reopened = Arc::new(service(&test).await);
    assert_eq!(test.hive.individuals(), before, "unfinished registrations");
    assert!(!reopened.is_steward(interrupted.steward));
    assert!(reopened.realm_entries().await.unwrap().is_empty());
    // Look directly in the keyring: removing the index row alone would
    // already make Realms::seed and Realms::kek report unavailable.
    for role in ["steward", "device"] {
        for kind in ["seed", "kek"] {
            let (service, name) = keyring_name(NODE, kind, role, &interrupted.drawer.node().0);
            assert!(
                test.secrets
                    .get_secret(service, &name)
                    .await
                    .unwrap()
                    .is_none(),
                "orphaned {role} {kind}"
            );
        }
    }

    let retry = lookup(&reopened).await;
    assert_ne!(retry.drawer, interrupted.drawer);
    assert_eq!(lookup(&reopened).await, retry);
    assert_eq!(reopened.held_drawers().await.unwrap(), [retry]);
    drop(reopened);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_mint_does_not_let_recovery_overtake_the_keyring() {
    for teardown in [false, true] {
        check_cancelled_mint(teardown).await;
    }
}

async fn check_cancelled_mint(teardown: bool) {
    let test = node(1).await;
    let drawers = service(&test).await;
    let reserved = Reserved::new(&test.hive).record(&test.db).await.unwrap();
    let drawer = reserved.drawer();
    let (service, name) = keyring_name(NODE, "seed", "device", &drawer.node().0);
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let secrets = Arc::clone(&test.secrets);
    let key = name.clone();
    // A native keyring operation already dispatched to the blocking pool
    // finishes even when nobody is waiting for the original call.
    let write = async move {
        started.send(()).unwrap();
        resume.await.unwrap();
        secrets.set_secret(service, &key, &[1; 32]).await.unwrap();
    };
    tokio::select! {
        _ = crate::keyline_drawers::realm::mint::complete(drawer, write) => panic!("write should be blocked"),
        result = entered => result.unwrap(),
    }
    let mut recovery = Box::pin(async {
        if teardown {
            super::Realms::delete_all(&test.db, &test.secrets, NODE)
                .await
                .unwrap();
        } else {
            drawers.recover_drawers().await.unwrap();
        }
    });
    tokio::select! {
        () = &mut recovery => panic!("cleanup overtook the write: teardown={teardown}"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {},
    }
    release.send(()).unwrap();
    recovery.await;
    assert!(
        test.secrets
            .get_secret(service, &name)
            .await
            .unwrap()
            .is_none()
    );
    drop(drawers);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reopen_preserves_the_receipt_between_commit_and_directory_publication() {
    use big_cabinet_core::dmeta::Uuid7;
    use big_cabinet_core::doc::CommandId;

    use crate::keyline_drawers::listing::sqlite;

    let test = node(1).await;
    let drawers = service(&test).await;
    let command = CommandId::try_from("drawer.pendingPublication".to_owned()).unwrap();
    let actor = Uuid7::new();
    let digest = [7; 32];
    let reserved = Reserved::new(&test.hive).record(&test.db).await.unwrap();
    let drawer = reserved.drawer();
    let reference = DrawerRef {
        drawer,
        descriptor: reserved.descriptor(),
    };
    drawers
        .commands
        .claim_drawer(&command, digest, actor, &reference)
        .await
        .unwrap();
    let realm = drawers
        .realms
        .mint(
            drawer,
            reserved.proxy(),
            &reference.descriptor,
            DrawerUse::Ordinary,
        )
        .await
        .unwrap();
    // Model the boundary where the Hive transaction is durable but directory
    // lookup still hides its reserved descriptor. Neither a failed boot nor
    // a retry allocating a second identity is a valid outcome.
    sqlite::commit_local_founding(&test.db, drawer.node().0.to_vec())
        .await
        .unwrap();
    drop(drawers);
    let reopened = service(&test).await;
    assert_eq!(
        reopened
            .commands
            .replay_drawer(&command, digest, actor)
            .await
            .unwrap(),
        Some(reference)
    );
    assert_eq!(reopened.realm(drawer).await.unwrap(), realm);
    assert!(reopened.pending.lock().unwrap().contains_key(&drawer));
    drop(reopened);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_founding_that_lost_its_reservation_must_not_commit() {
    use crate::keyline_drawers::listing::sqlite;

    let test = node(1).await;
    let drawers = service(&test).await;
    let reserved = Reserved::new(&test.hive).record(&test.db).await.unwrap();
    let drawer = reserved.drawer();
    let descriptor = reserved.descriptor();
    let realm = drawers
        .realms
        .mint(drawer, reserved.proxy(), &descriptor, DrawerUse::Default)
        .await
        .unwrap();
    realm.register(&drawers).await.unwrap();
    // Simulate recovery winning the writer before the abandoned Hive plan.
    // Even with signing keys still available, the entire plan must roll back.
    sqlite::retire_local_foundings(&test.db).await.unwrap();
    let before = test.hive.certificate_version().await;
    let result = found_drawer(
        &test.hive,
        reserved,
        &realm,
        NewDrawer {
            realm_default: true,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await;
    assert!(
        matches!(
            result,
            Err(super::FoundError::Plan(
                big_hive::coordinator::PlanError::Rows(sqlite_rs::SqlError::NoRows)
            ))
        ),
        "{result:?}"
    );
    assert_eq!(test.hive.certificate_version().await, before);
    assert!(
        test.hive
            .doc_head_state(&crate::hive::document_id(&descriptor).unwrap())
            .await
            .is_none()
    );
    drop(drawers);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reopen_tracks_a_local_founding_committed_before_its_reply() {
    use crate::keyline_drawers::listing::sqlite;

    let test = node(1).await;
    let drawers = service(&test).await;
    let reserved = Reserved::new(&test.hive).record(&test.db).await.unwrap();
    let drawer = reserved.drawer();
    let descriptor = reserved.descriptor();
    let realm = drawers
        .realms
        .mint(drawer, reserved.proxy(), &descriptor, DrawerUse::Default)
        .await
        .unwrap();
    realm.register(&drawers).await.unwrap();
    let founded = found_drawer(
        &test.hive,
        reserved,
        &realm,
        NewDrawer {
            realm_default: true,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap();
    assert!(!drawers.listing.is_tracked(drawer).await.unwrap());
    drop(drawers);
    test.hive.unregister_individual(realm.device).await;
    test.hive.unregister_individual(realm.steward).await;

    let reopened = service(&test).await;
    assert!(reopened.listing.is_tracked(drawer).await.unwrap());
    assert_eq!(reopened.default_drawer().await.unwrap(), founded.reference);
    assert!(test.hive.individuals().contains(&realm.device));
    assert!(reopened.is_steward(realm.steward));
    assert!(sqlite::local_foundings(&test.db).await.unwrap().is_empty());
    drop(reopened);
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reopen_retires_an_interrupted_default_drawer_before_retry() {
    check_interrupted_creation(DrawerUse::Default).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reopen_retires_an_interrupted_system_drawer_before_retry() {
    check_interrupted_creation(DrawerUse::System).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn default_and_system_drawer_text_is_signed_at_founding_and_not_reseeded_on_reopen() {
    use std::convert::Infallible;

    use automerge::Automerge;
    use big_cabinet_core::DatumKey;
    use big_cabinet_core::datum::DatumMember;
    use big_cabinet_core::text::DESCRIPTION;
    use big_cabinet_core::text::TITLE;
    use big_cabinet_core::text::TextDatum;

    use crate::doc::ClaimHistoryResult;
    use crate::doc::HistoryBudget;
    use crate::doc::gate::Gate;
    use crate::doc::gate::Verdict;
    use crate::doc::reconstruct_current_claims;
    use crate::keyline_drawers::invites::doc_ops::read_datum;
    use crate::keyline_drawers::placement::Placement;
    use crate::keyline_drawers::signed;

    async fn lookup(drawers: &Arc<KeylineDrawers>) -> [DrawerRef; 2] {
        let default = drawers.default_drawer().await.unwrap();
        let system = Placement::system(Arc::clone(drawers)).await.unwrap();
        [default, system.reference().clone()]
    }

    let test = node(1).await;
    let drawers = Arc::new(service(&test).await);
    let references = lookup(&drawers).await;
    let expected = [
        (
            "Main drawer",
            "Made by this node for documents that were given no other drawer.",
        ),
        (
            "This node",
            "Cartridges, their settings and grants, and which are installed. Never shared.",
        ),
    ];
    let key = |slot: &'static str| DatumKey::from_text(TextDatum::ID, slot).unwrap();
    let mut cleared = Vec::new();
    for (reference, (title, description)) in references.iter().zip(expected) {
        let open = drawers.open_drawer(reference.drawer).await.unwrap();
        let roster = open.verified_roster_source().await.unwrap();
        assert_eq!(
            roster,
            crate::hive::document_id(open.descriptor().roster.as_ref().unwrap()).unwrap()
        );
        let device = open.acting().device;
        let descriptor = reference.descriptor.clone();
        read_hydrated(&test.hive, &reference.descriptor, move |doc| {
            // A signed follow-up edit would pass Gate too, but leave a crash window.
            let heads = doc.get_heads();
            let [founding] = heads.as_slice() else {
                panic!("expected one founding head for {title}")
            };
            assert!(
                doc.get_change_meta_by_hash(founding)
                    .unwrap()
                    .deps
                    .is_empty(),
                "{title} was edited after founding"
            );
            let gate = Gate::new(doc, &heads);
            for (slot, value) in [(TITLE, title), (DESCRIPTION, description)] {
                let verdict = gate.verify(&key(slot));
                let Verdict::Accepted {
                    native: Some(_),
                    datum_heads,
                    ..
                } = verdict
                else {
                    panic!("{title} {slot}: {verdict:?}")
                };
                assert_eq!(datum_heads, heads);
                let claims =
                    reconstruct_current_claims(doc, &key(slot), &heads, HistoryBudget::default())
                        .unwrap();
                let [entry] = claims.as_slice() else {
                    panic!("expected one founding signature")
                };
                let ClaimHistoryResult::Accepted(claim) = &entry.result else {
                    panic!("{entry:?}")
                };
                assert_eq!(claim.actor_public_key.as_bytes(), &device.to_bytes());
                assert_eq!(claim.claim.origin_document, descriptor);
                assert_eq!(
                    read_datum::<TextDatum>(doc, slot)?,
                    Some(TextDatum::plain(value))
                );
            }
            Ok(())
        })
        .await
        .unwrap()
        .expect("the founded descriptor is readable");

        let (handle, removal) = signed::prepare_as::<Infallible>(
            &test.hive,
            device,
            device,
            &reference.descriptor,
            vec![],
            [key(TITLE), key(DESCRIPTION)].into(),
        )
        .await
        .unwrap()
        .expect("the owner can remove both texts");
        handle.edit(device, removal).await.unwrap();
        cleared.push((roster, handle.read(Automerge::get_heads).await.unwrap()));
    }
    drop(drawers);

    let reopened = Arc::new(service(&test).await);
    assert_eq!(lookup(&reopened).await, references);
    for (reference, (roster, heads)) in references.iter().zip(cleared) {
        let open = reopened.open_drawer(reference.drawer).await.unwrap();
        assert_eq!(open.verified_roster_source().await.unwrap(), roster);
        read_hydrated(&test.hive, &reference.descriptor, move |doc| {
            assert_eq!(
                doc.get_heads(),
                heads,
                "reopening must not write the descriptor"
            );
            for slot in [TITLE, DESCRIPTION] {
                assert_eq!(read_datum::<TextDatum>(doc, slot)?, None);
            }
            Ok(())
        })
        .await
        .unwrap()
        .expect("the cleared descriptor is readable");
    }
    drop(reopened);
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
async fn a_rewritten_member_metadata_pointer_cannot_redirect_text_reads_or_writes() {
    use crate::keyline_drawers::invites::doc_ops::edit_hydrated;

    let test = node(1).await;
    let drawers = service(&test).await;
    let other = drawers.default_drawer().await.unwrap();
    let original = drawers.drawer_text(other.drawer).await.unwrap();
    assert!(original.title.is_some());
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let open = drawers.open_drawer(drawer.drawer).await.unwrap();
    let mut changed = open.descriptor().clone();
    changed.sensitive_meta = Some(other.descriptor.clone());
    edit_hydrated(
        &test.hive,
        &drawer.descriptor,
        open.acting().steward,
        move |tx| descriptor_doc::write(tx, &changed),
    )
    .await
    .unwrap();
    let text = drawers.drawer_text(drawer.drawer).await.unwrap();
    assert_eq!(
        text,
        DrawerText::default(),
        "borrowed another drawer's title"
    );
    let interests = drawers
        .metadata_interests(&mut Default::default())
        .await
        .unwrap();
    assert!(!interests.contains(&(open.acting().device, other.descriptor.clone())));
    assert!(interests.contains(&(open.acting().device, open.descriptor().member_list.clone())));
    let private = DrawerText {
        title: Some("Members only".into()),
        description: None,
    };
    assert!(
        drawers
            .change_text(drawer.drawer, private, true)
            .await
            .is_err()
    );
    assert_eq!(drawers.drawer_text(other.drawer).await.unwrap(), original);
    drop((open, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn drawer_text_follows_the_reading_realm_even_when_the_founder_shares_the_hive() {
    use big_cabinet_core::text::DESCRIPTION;
    use big_cabinet_core::text::TITLE;

    use super::plain_text;
    use crate::keyline_drawers::signed;

    let test = node(1).await;
    let drawers = service(&test).await;
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let sensitive = owner.sensitive_meta_doc().unwrap();
    for (doc, title, description) in [
        (&reference.descriptor, "Public", "Public description"),
        (sensitive, "Members", "Members description"),
    ] {
        signed::edit(
            &test.hive,
            owner.acting().device,
            doc,
            vec![
                plain_text(TITLE, title),
                plain_text(DESCRIPTION, description),
            ],
        )
        .await
        .unwrap();
    }
    let admission = drawers.prepare_admission(reference.clone()).await.unwrap();
    let proxy = group_id(admission.group);
    owner.add_member(proxy, MemberLevel::Read).await.unwrap();
    assert_eq!(
        drawers.held_drawers().await.unwrap(),
        vec![reference.clone()]
    );
    let reader = drawers.open_drawer(reference.drawer).await.unwrap();
    let private = crate::hive::document_id(sensitive).unwrap();
    assert!(reader.readable_by_realm(private).await);

    // Neither text changes. Try the previous standing's cached reading first,
    // then force a cold read. The founder can still read both documents.
    let check = async |expected: DrawerText| {
        assert_eq!(
            drawers.drawer_text(reference.drawer).await.unwrap(),
            expected
        );
        drawers.texts.forget(&reference.descriptor);
        assert_eq!(
            drawers.drawer_text(reference.drawer).await.unwrap(),
            expected
        );
    };
    check(DrawerText {
        title: Some("Members".into()),
        description: Some("Members description".into()),
    })
    .await;

    owner.add_relay(proxy).await.unwrap();
    owner.remove_member(proxy).await.unwrap();
    assert!(!reader.readable_by_realm(private).await);
    assert!(owner.readable_by_realm(private).await);
    check(DrawerText {
        title: Some("Public".into()),
        description: Some("Public description".into()),
    })
    .await;
    assert_eq!(
        drawers.list_drawers().await.unwrap()[0].standing,
        Standing::Relay
    );

    owner.remove_relay(proxy).await.unwrap();
    check(DrawerText::default()).await;
    assert_eq!(
        drawers.list_drawers().await.unwrap()[0].standing,
        Standing::Lapsed
    );
    owner.add_member(proxy, MemberLevel::Read).await.unwrap();
    check(DrawerText {
        title: Some("Members".into()),
        description: Some("Members description".into()),
    })
    .await;
    drop((reader, owner, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn activation_requires_exact_grant_and_service_identity() {
    use big_cabinet_core::anchoring::Limits;
    use big_cabinet_core::anchoring::RequestAnchoring;
    use keyline::power::Power;

    use crate::keyline_drawers::anchoring::Hosting;
    use crate::keyline_drawers::anchoring::Phase;
    use crate::keyline_drawers::anchoring::Store;
    let test = node(2).await;
    let drawers = Arc::new(service(&test).await);
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let store = Store::for_drawers(&drawers);
    let limits = Limits {
        bytes: 1024,
        objects: 8,
        concurrent: 2,
    };
    // Activation samples wall time after acquiring the configuration writer.
    // Use the same clock for reservations, retries and publication terms.
    let now = || jiff::Timestamp::now().as_millisecond();
    let expiry = now() + 600_000;
    let request = RequestAnchoring {
        request: [3; 16],
        reference: reference.clone(),
        introducer: Identifier::from(owner.acting().device).to_bytes(),
        expires_at_ms: expiry,
        limits,
    };
    let row = store.reserve([2; 32], &request, now()).await.unwrap();
    let mut hosting = Hosting::new(Arc::clone(&drawers));
    let offer = hosting.offer(&row, now()).await.unwrap();
    let row = store.bind(&row, offer.group, now()).await.unwrap();
    let proxy = group_id(offer.group);
    let device = Identifier::from(offer.card.id());
    let routes = vec!["dnode:iroh:first".to_string()];
    assert!(
        hosting
            .reconcile(&row, &routes, now(), expiry)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        drawers
            .realms()
            .get(reference.drawer)
            .await
            .unwrap()
            .is_none()
    );
    owner.add_member(proxy, MemberLevel::Read).await.unwrap();
    assert!(
        hosting
            .reconcile(&row, &routes, now(), expiry)
            .await
            .is_err()
    );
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
        hosting.reconcile(&row, &routes, now(), expiry).await,
        Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    owner.remove_member(device).await.unwrap();
    // So does one that reads only the metadata withheld from relays.
    let sensitive = crate::hive::document_id(owner.sensitive_meta_doc().unwrap()).unwrap();
    let signer = owner.acting().device;
    test.hive
        .grant_doc_access(signer, sensitive, device, Power::Read)
        .await
        .unwrap();
    assert!(matches!(
        hosting.reconcile(&row, &routes, now(), expiry).await,
        Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    test.hive
        .revoke_doc_access(signer, sensitive, device)
        .await
        .unwrap();
    let mut wrong = row.clone();
    wrong.request.reference.drawer = DrawerId::new(stranger.group);
    assert!(matches!(
        hosting.offer(&wrong, now()).await,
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
    // Retrying after a restart must reuse both the slot and its original proof.
    let preparing = row.clone();
    drop(hosting);
    let mut hosting = Hosting::new(Arc::clone(&drawers));
    let recovered = hosting.offer(&preparing, now()).await.unwrap();
    assert_eq!(offer.group, recovered.group);
    assert_eq!(offer.card.id(), recovered.card.id());
    let doc = hosting
        .reconcile(&preparing, &routes, now(), expiry)
        .await
        .unwrap()
        .unwrap();
    let active = store.status([2; 32], row.id, now()).await.unwrap();
    assert_eq!(active.phase, Phase::Active);
    assert_eq!(
        hosting
            .reconcile(&active, &["dnode:iroh:next".into()], now(), expiry)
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
    assert_eq!(
        test.hive.agent_access_on(device, sensitive.into()).await,
        None
    );
    // What the anchor pulls is what it was granted: the public metadata and never this doc.
    let (hosted, _) = hosting.history(&active, device, &doc).await.unwrap();
    assert!(
        hosted.contains(
            &crate::hive::document_id(&owner.descriptor().member_list)
                .unwrap()
                .to_bytes()
        )
    );
    assert!(!hosted.contains(&sensitive.to_bytes()));
    // A second requester can use the same request ID. It reuses the restricted
    // proxy, not the first caller's reservation or expiry.
    let another = RequestAnchoring {
        expires_at_ms: expiry - 60_000,
        ..request.clone()
    };
    let second = store.reserve([5; 32], &another, now()).await.unwrap();
    assert_eq!(second.realm, active.realm);
    let second = store.bind(&second, offer.group, now()).await.unwrap();
    assert_eq!(
        hosting
            .reconcile(&second, &routes, now(), expiry)
            .await
            .unwrap(),
        Some(doc.clone())
    );
    let second = store.status([5; 32], second.id, now()).await.unwrap();
    store.withdraw(&second, now()).await.unwrap();
    assert_eq!(
        store.status([2; 32], active.id, now()).await.unwrap(),
        active
    );
    let published_expiry = async || {
        crate::keyline_drawers::invites::doc_ops::read_hydrated(&test.hive, &doc, |history| {
            crate::keyline_drawers::invites::doc_ops::read_datum::<
                big_cabinet_core::anchoring::DrawerAnchor,
            >(history, "main")
        })
        .await
        .unwrap()
        .flatten()
        .unwrap()
        .expires_at
        .as_millisecond()
    };
    hosting.retire(second.realm, now()).await.unwrap();
    assert_eq!(published_expiry().await, expiry);
    owner.remove_relay(proxy).await.unwrap();
    assert!(matches!(
        hosting.reconcile(&active, &routes, now(), expiry).await,
        Ok(None) | Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    store.withdraw(&active, now()).await.unwrap();
    let retired = now();
    hosting.retire(active.realm, retired).await.unwrap();
    assert_eq!(published_expiry().await, retired);
    drop((hosting, owner, store, drawers));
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
    let by_curator = drawers
        .create_owned(curated.drawer, "What it is for")
        .await
        .unwrap();
    let text = read_hydrated(hive, &by_curator, |doc| Ok(DrawerText::read(doc)));
    assert_eq!(
        text.await.unwrap().unwrap().title.as_deref(),
        Some("What it is for")
    );

    let device = drawers.realm(curated.drawer).await.unwrap().device;
    let elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let shared = drawers
        .add_doc(AddDoc {
            drawer: curated.drawer,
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
            drawer: plain.drawer,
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
