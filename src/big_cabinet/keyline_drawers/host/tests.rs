use std::sync::Arc;
use std::sync::OnceLock;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DenyAction;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Entry;
use big_cabinet_core::drawer::EntryError;
use big_cabinet_core::drawer::EntryPage;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::ListEntries;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::NewDoc;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use tokio::sync::Notify;

use super::HostError;
use super::KeylineDrawers;
use super::Realm;
use super::RealmObserver;
use crate::authority::DomainAuthority;
use crate::hive::DocRealms;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::DrawerUse;
use crate::keyline_drawers::realm::keyring_name;
use crate::keyline_drawers::signed;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::TestNode;
use crate::keyline_drawers::test_hive::add_entry;
use crate::keyline_drawers::test_hive::doc_entry;
use crate::keyline_drawers::test_hive::node;
use crate::keyline_drawers::test_hive::remove_doc;
use crate::keyline_drawers::test_hive::roster_source;
use crate::keyline_drawers::test_hive::share_doc;
use crate::keyline_drawers::test_hive::start_datum_worker;
use crate::keyline_drawers::test_hive::whole;
use crate::keyline_drawers::test_hive::write_and_project;
use crate::keyline_drawers::titles::DrawerText;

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
        let drawers = test.drawers().await;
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
        let reopened = test.drawers().await;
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
    let drawers = test.drawers().await;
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
    let again = test.drawers().await;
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
    let drawers = test.drawers().await;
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
    let drawers = test.drawers().await;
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
    let drawers = test.drawers().await;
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
    let reopened = test.drawers().await;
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
    let drawers = test.drawers().await;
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

    use crate::keyline_drawers::followed::sqlite;

    let test = node(1).await;
    let drawers = test.drawers().await;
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
    let reopened = test.drawers().await;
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
    use crate::keyline_drawers::followed::sqlite;

    let test = node(1).await;
    let drawers = test.drawers().await;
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
    use crate::keyline_drawers::followed::sqlite;

    let test = node(1).await;
    let drawers = test.drawers().await;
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
    assert!(!drawers.followed.is_tracked(drawer).await.unwrap());
    drop(drawers);
    test.hive.unregister_individual(realm.device).await;
    test.hive.unregister_individual(realm.steward).await;

    let reopened = test.drawers().await;
    assert!(reopened.followed.is_tracked(drawer).await.unwrap());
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
    let drawers = test.drawers().await;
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

    let reopened = test.drawers().await;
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
    let drawers = test.drawers().await;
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
    let drawers = test.drawers().await;
    let other = drawers.default_drawer().await.unwrap();
    let original = drawers.drawer_text(other.drawer).await.unwrap();
    assert!(original.title.is_some());
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let open = drawers.open_drawer(drawer.drawer).await.unwrap();
    let mut changed = open.descriptor().clone();
    changed.cipher_meta = Some(other.descriptor.clone());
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
    let drawers = test.drawers().await;
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let cipher_meta = owner.cipher_meta_doc().unwrap();
    for (doc, title, description) in [
        (&reference.descriptor, "Public", "Public description"),
        (cipher_meta, "Members", "Members description"),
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
    let private = crate::hive::document_id(cipher_meta).unwrap();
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
    let drawers = test.drawers().await;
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
    let cipher_meta = crate::hive::document_id(owner.cipher_meta_doc().unwrap()).unwrap();
    let signer = owner.acting().device;
    test.hive
        .grant_doc_access(signer, cipher_meta, device, Power::Read)
        .await
        .unwrap();
    assert!(matches!(
        hosting.reconcile(&row, &routes, now(), expiry).await,
        Err(crate::keyline_drawers::anchoring::Error::Standing)
    ));
    test.hive
        .revoke_doc_access(signer, cipher_meta, device)
        .await
        .unwrap();
    let mut wrong = row.clone();
    wrong.request.reference.drawer = DrawerId::new(stranger.group);
    assert!(matches!(
        hosting.offer(&wrong, now()).await,
        Err(crate::keyline_drawers::anchoring::Error::Conflict)
    ));
    // Even an otherwise valid realm cannot substitute its device for the one in the signed proxy.
    let slot = crate::keyline_drawers::followed::sqlite::anchor_realm(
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
        test.hive.agent_access_on(device, cipher_meta.into()).await,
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
    assert!(!hosted.contains(&cipher_meta.to_bytes()));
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
    let drawers = test.drawers().await;
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let group = drawers
        .prepare_admission(reference.clone())
        .await
        .unwrap()
        .group;
    let mut moved = drawers.datum_set().subscribe_changes();
    let mut batches = drawers.datum_set().subscribe_moves();
    drawers.follow_admitted().await.unwrap();
    assert!(!drawers.followed.is_tracked(reference.drawer).await.unwrap());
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
    while !drawers.followed.is_tracked(reference.drawer).await.unwrap() {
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
    let drawers = test.drawers().await;
    let hive = &test.hive;
    let (worker, _tasks) = start_datum_worker(drawers.datum_set(), hive).await;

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

    roster_source(&drawers, curated.drawer).await;
    let device = drawers.realm(curated.drawer).await.unwrap().device;
    let elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let shared = crate::hive::doc_id(elsewhere);
    let added = share_doc(&drawers, curated.drawer, &shared).await.unwrap();
    assert_eq!(added.entry.item, Item::doc(shared.clone()));
    assert_eq!(added.entry.origin, EntryKind::Shared);
    let page = drawers
        .list_entries(&DomainAuthority::Operator, whole(curated.drawer))
        .await
        .unwrap();
    let mut listed: Vec<_> = puts(&page)
        .into_iter()
        .map(|entry| (entry.item.clone(), entry.origin))
        .collect();
    listed.sort_by_key(|(_, origin)| *origin == EntryKind::Shared);
    assert_eq!(
        listed,
        [
            (Item::doc(by_curator), EntryKind::Owned),
            (Item::doc(shared.clone()), EntryKind::Shared)
        ]
    );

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
    // The seat in the other drawer could sign this grant, and is not asked to.
    let by_member = add_entry(
        &drawers,
        plain.drawer,
        Item::doc(shared),
        Share::grant(Level::Edit, curated.drawer),
    )
    .await;
    refused_curation(by_member.unwrap_err());
    assert_eq!(access().await, None, "refusal leaves no supply behind");
    worker.stop().await;
    drop((owner, owner_of_plain, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_curator_stated_stands_after_they_lose_the_seat_and_they_state_no_more() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    let hive = &test.hive;
    let (worker, _tasks) = start_datum_worker(drawers.datum_set(), hive).await;
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let drawer = reference.drawer;
    let group = group_id(drawers.prepare_admission(reference).await.unwrap().group);
    owner.add_member(group, MemberLevel::Edit).await.unwrap();
    owner.add_curator(group).await.unwrap();
    roster_source(&drawers, drawer).await;

    let [kept, taken_out] = [
        drawers.create_owned(drawer, "Kept").await.unwrap(),
        drawers.create_owned(drawer, "Taken out").await.unwrap(),
    ];
    let device = drawers.realm(drawer).await.unwrap().device;
    let from_elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let from_elsewhere = crate::hive::doc_id(from_elsewhere);
    share_doc(&drawers, drawer, &from_elsewhere).await.unwrap();
    remove_doc(&drawers, drawer, &taken_out).await.unwrap();
    let listed = async || drawers.datum_set().listed(drawer).await.unwrap();
    let stated = std::collections::BTreeSet::from([kept.clone(), from_elsewhere]);
    assert_eq!(listed().await, stated);

    owner.remove_curator(group).await.unwrap();
    // The roster is projected again under the new standing before anything is read from it.
    let source = roster_source(&drawers, drawer).await;
    let entry = doc_entry(&DocId::new([42; 32]));
    let by = owner.acting().device;
    write_and_project(hive, drawers.datum_set(), &source, by, vec![entry]).await;
    let mut now = listed().await;
    assert!(now.remove(&DocId::new([42; 32])));
    assert_eq!(now, stated);

    // Still an editor of the drawer, which is not enough to add or remove.
    let before = read_hydrated(hive, &source, |doc| Ok(doc.get_heads()));
    let before = before.await.unwrap();
    let item = Item::doc(taken_out);
    refused_curation(
        add_entry(&drawers, drawer, item, Share::none())
            .await
            .unwrap_err(),
    );
    refused_curation(remove_doc(&drawers, drawer, &kept).await.unwrap_err());
    let after = read_hydrated(hive, &source, |doc| Ok(doc.get_heads()));
    assert_eq!(after.await.unwrap(), before);
    worker.stop().await;
    drop((owner, drawers));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_role_is_permitted_what_it_can_do() {
    use big_cabinet_core::invite::KnownInviteGrantRole as Role;

    let test = node(6).await;
    let drawers = test.drawers().await;
    let (reference, open) = founded_by_a_person(&test, 0).await;
    let drawer = reference.drawer;
    drawers.track(&open).await.unwrap();
    let permitted = async |realm: &Realm| {
        let who = group_id(realm.group);
        let followed = &drawers.followed;
        let standing = followed.standing(who, drawer).await.unwrap().unwrap();
        let permitted = followed.permitted(who, drawer, standing).await.unwrap();
        (
            permitted.edit,
            permitted.publish,
            permitted.grant,
            permitted.remove,
        )
    };
    let all = Role::ALL.to_vec();
    assert_eq!(
        permitted(open.acting()).await,
        (true, true, all.clone(), all)
    );
    let content = [Role::MemberRead, Role::MemberEdit, Role::Curator];
    for (person, role, edit, publish) in [
        (1, Role::MemberManager, true, true),
        (2, Role::Curator, true, true),
        (3, Role::MemberEdit, true, false),
        (4, Role::MemberRead, false, false),
        (5, Role::Relay, false, false),
    ] {
        let realm = test.people[person].invitee(&test.hive, drawer).await;
        let who = group_id(realm.group);
        match role {
            Role::MemberManager => open.add_member_manager(who).await,
            Role::Curator => open.add_curator(who).await,
            Role::MemberEdit => open.add_member(who, MemberLevel::Edit).await,
            Role::MemberRead => open.add_member(who, MemberLevel::Read).await,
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
    drop((open, drawers));
    test.hive.shutdown().await;
}

// --- listEntries snapshot reads -------------------------------------------------------------

/// The entries a snapshot page puts, in page order. A snapshot of current entries is all `Put`.
fn puts(page: &EntryPage) -> Vec<&Entry> {
    page.changes
        .iter()
        .map(|change| match change {
            Change::Put(put) => &put.entry,
            other => panic!("a snapshot of current entries is all puts: {other:?}"),
        })
        .collect()
}

/// Only a curator reviews removals or changes what a drawer lists.
fn refused_curation(error: HostError) {
    assert!(
        matches!(
            error,
            HostError::Entry(EntryError::Denied {
                action: DenyAction::Curate
            })
        ),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_entries_reads_the_roster_with_live_origin_and_you_can() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    let index = Arc::clone(drawers.datum_set());
    let hive = Arc::clone(&test.hive);
    let (worker_stop, _tasks) = start_datum_worker(&index, &hive).await;

    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let device = drawers.realm(drawer.drawer).await.unwrap().device;

    // An owned doc (rooted in the drawer), a shared doc (founded elsewhere, granted in), and a
    // child drawer added to this one.
    let owned = drawers.create_owned(drawer.drawer, "owned").await.unwrap();
    let elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let shared = crate::hive::doc_id(elsewhere);
    share_doc(&drawers, drawer.drawer, &shared).await.unwrap();
    let child = drawers.create(DocKind::everything(), false).await.unwrap();
    add_entry(
        &drawers,
        drawer.drawer,
        Item::drawer(child.drawer),
        Share::grant(Level::Edit, child.drawer),
    )
    .await
    .unwrap();

    // The operator acts as the realm device: live per-doc standing, and origin from the graph.
    let page = drawers
        .list_entries(&DomainAuthority::Operator, whole(drawer.drawer))
        .await
        .unwrap();
    assert!(page.caught_up && page.complete);
    assert!(page.through > 0);
    let entries = puts(&page);
    assert_eq!(entries.len(), 3);
    let by_item = |item: &Item| {
        entries
            .iter()
            .find(|entry| &entry.item == item)
            .unwrap_or_else(|| panic!("{item:?} is listed"))
    };
    let owned_entry = by_item(&Item::doc(owned.clone()));
    assert_eq!(owned_entry.origin, EntryKind::Owned);
    assert_eq!(owned_entry.you_can, Can::Edit);
    let shared_entry = by_item(&Item::doc(shared.clone()));
    assert_eq!(shared_entry.origin, EntryKind::Shared);
    assert_eq!(shared_entry.you_can, Can::Edit);
    let child_entry = by_item(&Item::drawer(child.drawer));
    assert_eq!(child_entry.origin, EntryKind::Shared);
    assert_eq!(child_entry.you_can, Can::Edit);
    assert!(entries.iter().all(|entry| entry.added_by.is_none()));
    // Targets are ordered ascending (a child item sorts by its node bytes as a doc id).
    let sort_key = |entry: &Entry| match &entry.item {
        Item::Doc(doc) => doc.doc.clone(),
        Item::Drawer(child) => DocId::new(child.drawer.node().0),
        other => panic!("unexpected item {other:?}"),
    };
    let keys: Vec<DocId> = entries.iter().map(|entry| sort_key(entry)).collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(
        keys, sorted,
        "entries are paged over targets sorted ascending"
    );

    // A scoped Read guest is attenuated to Read on every entry, whatever the node's standing.
    let scope = HostScope {
        drawers: [(drawer.drawer, DrawerAccess::Read)].into(),
        ..Default::default()
    };
    let page = drawers
        .list_entries(&DomainAuthority::Scoped(scope), whole(drawer.drawer))
        .await
        .unwrap();
    assert!(page.complete);
    for entry in puts(&page) {
        assert_eq!(entry.you_can, Can::Read, "{entry:?}");
    }

    worker_stop.stop().await;
    drop((hive, index, drawers));
    test.hive.shutdown().await;
}

/// A read-only member of a foreign drawer sees each entry at its live Read standing; when the
/// doc-level grant is revoked the entry stays listed but falls to `Can::None`.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_reports_read_only_standing_and_keeps_lost_access_at_none() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    let index = Arc::clone(drawers.datum_set());
    let hive = Arc::clone(&test.hive);
    let (worker_stop, _tasks) = start_datum_worker(&index, &hive).await;

    // A drawer founded by a person, which this node joins as a Read member.
    let (reference, owner) = founded_by_a_person(&test, 0).await;
    let owner_device = owner.acting().device;
    let doc = crate::hive::doc_id(
        hive.create_doc(owner_device, NewDoc::default())
            .await
            .unwrap(),
    );
    // The founder grants the doc to the drawer's Shared role at Read only.
    let document = crate::hive::document_id(&doc).unwrap();
    let shared = group_id(owner.role_node(RoleKind::Shared).unwrap());
    hive.grant_doc_access(owner_device, document, shared, Power::Read)
        .await
        .unwrap();
    let admission = drawers.prepare_admission(reference.clone()).await.unwrap();
    let proxy = group_id(admission.group);
    owner.add_member(proxy, MemberLevel::Read).await.unwrap();

    let source = roster_source(&drawers, reference.drawer).await;
    write_and_project(&hive, &index, &source, owner_device, vec![doc_entry(&doc)]).await;

    // The operator acts as this node's admitted realm device, which only reaches the doc at Read.
    let page = drawers
        .list_entries(&DomainAuthority::Operator, whole(reference.drawer))
        .await
        .unwrap();
    assert!(page.caught_up && page.complete);
    let entries = puts(&page);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].item, Item::doc(doc.clone()));
    assert_eq!(entries[0].you_can, Can::Read);
    assert_eq!(entries[0].origin, EntryKind::Shared);

    refused_curation(
        drawers
            .list_entries(
                &DomainAuthority::Operator,
                ListEntries {
                    removed: true,
                    ..whole(reference.drawer)
                },
            )
            .await
            .unwrap_err(),
    );
    let before = read_hydrated(&hive, &source, |doc| Ok(doc.get_heads()))
        .await
        .unwrap();
    let item = Item::doc(doc.clone());
    refused_curation(
        add_entry(&drawers, reference.drawer, item, Share::none())
            .await
            .unwrap_err(),
    );
    refused_curation(
        remove_doc(&drawers, reference.drawer, &doc)
            .await
            .unwrap_err(),
    );
    let after = read_hydrated(&hive, &source, |doc| Ok(doc.get_heads()))
        .await
        .unwrap();
    assert_eq!(after, before);

    // Revoke the Shared role's grant on the doc. The roster datum is untouched, so the entry stays
    // listed, but the live standing falls to None.
    hive.revoke_doc_access(owner_device, document, shared)
        .await
        .unwrap();
    let page = drawers
        .list_entries(&DomainAuthority::Operator, whole(reference.drawer))
        .await
        .unwrap();
    assert!(page.complete);
    let entries = puts(&page);
    assert_eq!(entries.len(), 1, "a lost-access entry stays listed");
    assert_eq!(entries[0].item, Item::doc(doc.clone()));
    assert_eq!(entries[0].you_can, Can::None);

    worker_stop.stop().await;
    drop((hive, index, drawers, owner));
    test.hive.shutdown().await;
}

/// Paging is deterministic: a `limit` smaller than the listing returns the first `limit` targets in
/// ascending order with `complete = false`, and repeating the call returns the same page.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_pages_deterministically_over_sorted_targets() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    // No worker runs: a founding projects its own entry, and nothing else moves the revision.
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    for title in ["a", "b", "c"] {
        drawers.create_owned(drawer.drawer, title).await.unwrap();
    }

    let full = drawers
        .list_entries(&DomainAuthority::Operator, whole(drawer.drawer))
        .await
        .unwrap();
    assert!(full.complete);
    assert_eq!(puts(&full).len(), 3);

    // A two-entry page covers the first two sorted targets and is not complete.
    let page = drawers
        .list_entries(
            &DomainAuthority::Operator,
            ListEntries {
                limit: 2,
                ..whole(drawer.drawer)
            },
        )
        .await
        .unwrap();
    assert!(!page.complete);
    assert!(page.caught_up);
    assert_eq!(page.through, full.through);
    let paged = puts(&page);
    assert_eq!(paged.len(), 2);
    let full_entries = puts(&full);
    assert_eq!(paged[0].item, full_entries[0].item);
    assert_eq!(paged[1].item, full_entries[1].item);

    // The interim snapshot always starts at the first target, so the same call repeats the page.
    let again = drawers
        .list_entries(
            &DomainAuthority::Operator,
            ListEntries {
                limit: 2,
                ..whole(drawer.drawer)
            },
        )
        .await
        .unwrap();
    assert_eq!(again.changes, page.changes);
    assert_eq!(again.through, page.through);
    assert!(!again.complete);

    drop(drawers);
    test.hive.shutdown().await;
}

/// The snapshot is read from the committed projection, so it survives closing and reopening the
/// service on the same database without the datum worker running.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_snapshot_survives_reopen() {
    let test = node(1).await;
    let hive = Arc::clone(&test.hive);
    let drawer_id;
    let expected;
    {
        let drawers = test.drawers().await;
        let index = Arc::clone(drawers.datum_set());
        let (worker_stop, _tasks) = start_datum_worker(&index, &hive).await;
        let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
        drawer_id = drawer.drawer;
        let device = drawers.realm(drawer.drawer).await.unwrap().device;
        drawers.create_owned(drawer.drawer, "kept").await.unwrap();
        let shared = hive.create_doc(device, NewDoc::default()).await.unwrap();
        share_doc(&drawers, drawer.drawer, &crate::hive::doc_id(shared))
            .await
            .unwrap();
        let page = drawers
            .list_entries(&DomainAuthority::Operator, whole(drawer.drawer))
            .await
            .unwrap();
        assert!(page.complete);
        assert_eq!(page.changes.len(), 2);
        expected = page.changes;
        worker_stop.stop().await;
        drop((index, drawers));
    }

    // Reopen on the same database. No worker runs, yet the committed projection still answers.
    let reopened = test.drawers().await;
    let page = reopened
        .list_entries(&DomainAuthority::Operator, whole(drawer_id))
        .await
        .unwrap();
    assert!(page.caught_up && page.complete);
    assert_eq!(page.changes, expected);
    drop(reopened);
    drop(hive);
    test.hive.shutdown().await;
}

/// An editorial removal takes an item out of the listing while any occurrence for it stands, and
/// putting it back means reversing the occurrences the add observed: one reversed of two is still
/// removed. Access is untouched either way — the removal states nothing about grants.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_omits_a_removed_target_until_every_occurrence_is_reversed() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    let index = Arc::clone(drawers.datum_set());
    let hive = Arc::clone(&test.hive);
    let (worker_stop, _tasks) = start_datum_worker(&index, &hive).await;

    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let device = drawers.realm(drawer.drawer).await.unwrap().device;
    let kept = drawers.create_owned(drawer.drawer, "kept").await.unwrap();
    let removed = drawers
        .create_owned(drawer.drawer, "removed")
        .await
        .unwrap();

    let source = roster_source(&drawers, drawer.drawer).await;
    let listed = async || {
        let page = drawers
            .list_entries(&DomainAuthority::Operator, whole(drawer.drawer))
            .await
            .unwrap();
        assert!(page.complete);
        puts(&page)
            .into_iter()
            .map(|entry| match &entry.item {
                Item::Doc(doc) => doc.doc.clone(),
                other => panic!("unexpected item {other:?}"),
            })
            .collect::<std::collections::BTreeSet<DocId>>()
    };
    assert_eq!(
        listed().await,
        std::collections::BTreeSet::from([kept.clone(), removed.clone()])
    );

    // Two curators remove the same target independently: each fresh key stands in `removals`.
    let at: jiff::Timestamp = "2026-12-31T12:00:00Z".parse().unwrap();
    let mut with_both = DrawerDocEntry::listed();
    with_both.removals.insert("first".into(), at);
    write_and_project(
        &hive,
        &index,
        &source,
        device,
        vec![(
            doc_entry(&removed).0,
            serde_json::to_value(&with_both).unwrap(),
        )],
    )
    .await;
    with_both.removals.insert("second".into(), at);
    write_and_project(
        &hive,
        &index,
        &source,
        device,
        vec![(
            doc_entry(&removed).0,
            serde_json::to_value(&with_both).unwrap(),
        )],
    )
    .await;
    assert_eq!(
        listed().await,
        std::collections::BTreeSet::from([kept.clone()])
    );

    // An add that observed only one key deletes that key; the other still removes the item.
    let mut only_second = DrawerDocEntry::listed();
    only_second.removals.insert("second".into(), at);
    write_and_project(
        &hive,
        &index,
        &source,
        device,
        vec![(
            doc_entry(&removed).0,
            serde_json::to_value(&only_second).unwrap(),
        )],
    )
    .await;
    assert_eq!(
        listed().await,
        std::collections::BTreeSet::from([kept.clone()])
    );

    // With every key deleted the entry stands again, and the grant never moved.
    write_and_project(&hive, &index, &source, device, vec![doc_entry(&removed)]).await;
    let page = drawers
        .list_entries(&DomainAuthority::Operator, whole(drawer.drawer))
        .await
        .unwrap();
    let entries = puts(&page);
    let back = entries
        .iter()
        .find(|entry| entry.item == Item::doc(removed.clone()))
        .expect("the reversed target is listed again");
    assert_eq!(back.you_can, Can::Edit);

    worker_stop.stop().await;
    drop((hive, index, drawers));
    test.hive.shutdown().await;
}

/// The drawer follower owns `big_cabinet_drawer_roster_docs`: linking a valid shard wakes it via
/// `roster_shards_moved`, the persisted mapping survives reopen with no follower or worker running,
/// and an invalid shard chain (cycle back to root) fails closed by clearing the drawer's rows.
#[tokio::test(flavor = "multi_thread")]
async fn list_entries_follows_shard_updates_survives_reopen_and_fails_closed() {
    use std::collections::BTreeSet;
    use std::convert::Infallible;
    use std::time::Duration;

    use big_cabinet_core::drawer::DrawerRosterShard;
    use big_hive::MembershipBatch;
    use big_hive::Plan;
    use big_hive::Principal;

    use crate::hive::Founding;

    let test = node(1).await;
    let hive = Arc::clone(&test.hive);
    let drawer_id;
    let root_id;
    let shard_id;
    let root_doc;
    let shard_doc;
    {
        let drawers = test.drawers().await;
        let index = Arc::clone(drawers.datum_set());
        let (worker_stop, _worker_tasks) = start_datum_worker(&index, &hive).await;
        let (follow_stop, follow_tasks) = service_utils_rs::StopToken::new();
        let follow_owner = follow_tasks.clone();
        let (follow_drawers, follow_hive) = (Arc::clone(&drawers), Arc::clone(&hive));
        follow_tasks
            .spawn(async move {
                crate::keyline_drawers::follow::follow(
                    follow_drawers,
                    follow_hive,
                    follow_owner.cancelled(),
                )
                .await
                .unwrap();
            })
            .unwrap();

        let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
        drawer_id = drawer.drawer;
        let realm = drawers.realm(drawer.drawer).await.unwrap();
        let open = drawers.open_drawer(drawer.drawer).await.unwrap();
        let owners = open.role_node(RoleKind::Owners).unwrap();
        let meta = open.role_node(RoleKind::ClearMeta).unwrap();
        let curators = open.role_node(RoleKind::Curators).unwrap();
        root_id = crate::hive::doc_id(open.verified_roster_source().await.unwrap());

        let root_owned = drawers.create_owned(drawer.drawer, "root").await.unwrap();
        // Listed by the shard alone, which no founding in the drawer does.
        let elsewhere = hive
            .create_doc(realm.device, NewDoc::default())
            .await
            .unwrap();
        let on_shard = crate::hive::doc_id(elsewhere);

        // Found a valid shard rooted under owners/meta with curators added as editors.
        let reserved = hive.reserve_doc();
        let shard_document = reserved.id();
        shard_id = crate::hive::doc_id(shard_document);
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.found(
            realm.steward,
            Founding::new()
                .rooted(vec![
                    (
                        Principal::Id(Identifier::from_bytes(meta.0).unwrap()),
                        Power::Read,
                    ),
                    (
                        Principal::Id(Identifier::from_bytes(owners.0).unwrap()),
                        Power::Edit,
                    ),
                ])
                .with_history(crate::hive::seeded_history())
                .reserved(&reserved)
                .into_new_doc(),
        )
        .expect("a seeded shard is storable");
        let mut batch = MembershipBatch::new();
        batch.add(
            Identifier::from_bytes(curators.0).unwrap(),
            shard_document,
            Power::Edit,
        );
        plan.memberships(realm.steward, batch);
        hive.write_docs(plan).await.unwrap();

        write_and_project(
            &hive,
            &index,
            &shard_id,
            realm.device,
            vec![doc_entry(&on_shard)],
        )
        .await;

        // Link the shard from the root roster doc; the datum worker bumps `roster_shards_moved`,
        // and the background follower must persist both docs in `big_cabinet_drawer_roster_docs`.
        let link_key = DatumKey::from_text(DrawerRosterShard::ID, shard_id.to_string()).unwrap();
        let link_value = serde_json::to_value(DrawerRosterShard::link()).unwrap();
        write_and_project(
            &hive,
            &index,
            &root_id,
            realm.device,
            vec![(link_key, link_value)],
        )
        .await;

        let expected_sources = BTreeSet::from([root_id.clone(), shard_id.clone()]);
        let mut changes = index.subscribe_changes();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current: BTreeSet<DocId> = index
                    .roster_docs(drawer_id)
                    .await
                    .unwrap()
                    .into_iter()
                    .collect();
                if current == expected_sources {
                    break;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .expect("follower persists linked shard in big_cabinet_drawer_roster_docs");

        // A curator elsewhere removes the shard's document by editing the shard. The write path
        // sees it there, and adding the document back takes the removal off the shard itself.
        let mut taken_out = DrawerDocEntry::listed();
        taken_out
            .removals
            .insert("elsewhere".into(), jiff::Timestamp::now());
        write_and_project(
            &hive,
            &index,
            &shard_id,
            realm.device,
            vec![(
                doc_entry(&on_shard).0,
                serde_json::to_value(&taken_out).unwrap(),
            )],
        )
        .await;
        let removed = drawers
            .list_entries(
                &DomainAuthority::Operator,
                ListEntries {
                    removed: true,
                    ..whole(drawer_id)
                },
            )
            .await
            .unwrap();
        assert_eq!(
            puts(&removed)
                .iter()
                .map(|entry| &entry.item)
                .collect::<Vec<_>>(),
            [&Item::doc(on_shard.clone())]
        );
        let item = Item::doc(on_shard.clone());
        add_entry(&drawers, drawer_id, item, Share::none())
            .await
            .unwrap();
        let (key, listed) = doc_entry(&on_shard);
        let stated = signed::read_value(&hive, &shard_id, key).await.unwrap();
        assert_eq!(stated, Some(listed));

        let page = drawers
            .list_entries(&DomainAuthority::Operator, whole(drawer_id))
            .await
            .unwrap();
        let items: BTreeSet<String> = puts(&page)
            .into_iter()
            .map(|entry| serde_json::to_string(&entry.item).unwrap())
            .collect();
        let expected: BTreeSet<String> =
            [Item::doc(root_owned.clone()), Item::doc(on_shard.clone())]
                .into_iter()
                .map(|item| serde_json::to_string(&item).unwrap())
                .collect();
        assert_eq!(items, expected);
        root_doc = root_owned;
        shard_doc = on_shard;

        follow_stop.stop().await;
        worker_stop.stop().await;
        drop((follow_tasks, index, drawers));
    }

    // Reopen with neither follower nor datum worker running: SQL still serves both docs.
    let reopened = test.drawers().await;
    let page = reopened
        .list_entries(&DomainAuthority::Operator, whole(drawer_id))
        .await
        .unwrap();
    let items: BTreeSet<String> = puts(&page)
        .into_iter()
        .map(|entry| serde_json::to_string(&entry.item).unwrap())
        .collect();
    let expected: BTreeSet<String> = [Item::doc(root_doc), Item::doc(shard_doc)]
        .into_iter()
        .map(|item| serde_json::to_string(&item).unwrap())
        .collect();
    assert_eq!(items, expected);

    // Introduce a cycle (shard -> root) and project it; `sync_roster_docs` must fail closed.
    let index = Arc::clone(reopened.datum_set());
    let (worker_stop, _worker_tasks) = start_datum_worker(&index, &hive).await;
    let realm = reopened.realm(drawer_id).await.unwrap();
    let cycle_key = DatumKey::from_text(DrawerRosterShard::ID, root_id.to_string()).unwrap();
    let cycle_value = serde_json::to_value(DrawerRosterShard::link()).unwrap();
    write_and_project(
        &hive,
        &index,
        &shard_id,
        realm.device,
        vec![(cycle_key, cycle_value)],
    )
    .await;

    crate::keyline_drawers::follow::sync_roster_docs(&reopened, &hive)
        .await
        .unwrap();
    assert!(index.roster_docs(drawer_id).await.unwrap().is_empty());
    let page = reopened
        .list_entries(&DomainAuthority::Operator, whole(drawer_id))
        .await
        .unwrap();
    assert!(page.changes.is_empty());

    worker_stop.stop().await;
    drop((index, reopened, hive));
    test.hive.shutdown().await;
}
