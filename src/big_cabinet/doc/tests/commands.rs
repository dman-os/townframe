//! The command ledger: replays, reuse, and what the boot pass settles after a crash.

use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::*;
use crate::doc::commands::Commands;
use crate::doc::commands::Detail;
use crate::doc::commands::Kind;
use crate::doc::commands::State;
use crate::keyline_drawers::access::KeylineAccess;
use crate::keyline_drawers::access::editor_fixture;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::OpenDrawer;

fn command(text: &str) -> CommandId {
    CommandId::try_from(text.to_owned()).unwrap()
}

async fn editor_node() -> (Node, Arc<KeylineDrawers>, OpenDrawer) {
    let (hive, acting, drawers, owner) = editor_fixture().await;
    // Replace the single-key test hive with one whose embedder can sign as realm devices.
    let mut node = Node::boot().await;
    node.crash_docs().await;
    node.datum_stop.take().unwrap().stop().await;
    node.hive.take().unwrap().shutdown().await;
    let access = KeylineAccess::new(Arc::clone(&hive), acting.clone(), Arc::clone(&drawers));
    node.hive = Some(TestHive {
        hive,
        who: acting.identity(),
        acting,
    });
    node.start_with(Arc::new(access), None).await.unwrap();
    (node, drawers, owner)
}

#[tokio::test(flavor = "multi_thread")]
async fn owned_create_requires_a_live_curator_and_replays_the_attested_founding() {
    let (node, drawers, owner) = editor_node().await;
    let hive = &node.hive().hive;
    let drawer = owner.reference().drawer;
    let id = DocId::new(drawer.node().0);
    let realm = drawers.realm(drawer).await.unwrap();
    let group = Identifier::from_bytes(realm.group.0).unwrap();
    let alice = node.writer("alice").await;
    let owned = format!("owned {id}");
    let explicit = DocScope {
        create: BTreeSet::from([owned.clone()]),
        ..DocScope::default()
    };
    let scope = |write| DocScope {
        drawers: BTreeMap::from([(
            id.clone(),
            DrawerReach {
                access: DrawerAccess::Write,
                read: DatumKinds::All,
                write,
            },
        )]),
        ..DocScope::default()
    };
    let capability = node
        .capability(&alice, scope(DatumKinds::All))
        .await
        .unwrap();
    let request = CreateDoc {
        capability,
        command: command("owned"),
        placement: owned.clone(),
        datums: BTreeMap::from([(key("main"), note("hello"))]),
    };
    let create =
        async |params: CreateDoc| op(node.client().call(RequestContext::root(), params).await);
    let ledger = Commands::open(node.sql.clone()).await.unwrap();
    let before = hive.doc_ids().len();
    assert_eq!(
        node.capability(&alice, explicit.clone()).await.unwrap_err(),
        DocsError::Denied
    );
    assert_eq!(create(request.clone()).await, Err(DocsError::Denied));
    assert!(ledger.get(&request.command).await.unwrap().is_none());
    assert_eq!(hive.doc_ids().len(), before);
    // An editor can grant native access without adding the document to the listing.
    let shared = create(CreateDoc {
        placement: format!("drawer {id}"),
        command: command("shared"),
        ..request.clone()
    })
    .await
    .unwrap();
    let document = crate::hive::document_id(&shared.doc_id).unwrap();
    let target = Identifier::from_bytes(drawer.node().0).unwrap();
    assert_eq!(
        hive.standing(document.into(), &[target]).await,
        [Some(Power::Edit)]
    );
    owner.attest(document).await.unwrap();
    drawers.listing().catch_up().await.unwrap();
    assert!(drawers.listing().entries(drawer).await.unwrap().is_empty());
    // The supplier's current standing, not the owner's independent signal, decides.
    owner.add_curator(group).await.unwrap();
    drawers.listing().catch_up().await.unwrap();
    let entries = drawers.listing().entries(drawer).await.unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.doc == shared.doc_id)
        .unwrap();
    assert_eq!(
        (entry.kind, entry.state),
        (EntryKind::Shared, EntryState::Listed)
    );
    assert_eq!(entry.signer, Identifier::from(realm.device));
    let only_text = DatumKinds::Only(BTreeSet::from([
        big_cabinet_core::DatumTag::new(TEXT_NOTE).unwrap()
    ]));
    let narrow = node
        .client()
        .call_with(
            RequestContext::root(),
            Authorization::identity(alice.capability).metadata(),
            MintDocCapability {
                capability: None,
                scope: scope(only_text),
                rights: Rights::USE | Rights::NARROW,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    // A bare create grant admits all kinds. A restricted reach cannot mint it.
    assert_eq!(
        op(node
            .client()
            .call_with(
                RequestContext::root(),
                Authorization {
                    authority: narrow,
                    signer: alice.capability
                }
                .metadata(),
                MintDocCapability {
                    capability: None,
                    scope: explicit.clone(),
                    rights: Rights::USE,
                    subject: None
                },
            )
            .await),
        Err(DocsError::Denied)
    );
    assert_eq!(
        create(CreateDoc {
            capability: narrow,
            ..request.clone()
        })
        .await,
        Err(DocsError::Denied)
    );
    assert_eq!(hive.doc_ids().len(), before + 1);

    let created = create(request.clone()).await.unwrap();
    assert_eq!(create(request.clone()).await.unwrap(), created);
    assert_eq!(hive.doc_ids().len(), before + 2);
    let read = node
        .read(&alice, &created.doc_id, At::Current, false)
        .await
        .unwrap();
    assert_eq!(
        accepted(&read.datums[&key("main")]),
        (&note("hello"), created.heads.as_slice())
    );
    let entries = drawers.listing().entries(drawer).await.unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.doc == created.doc_id)
        .unwrap();
    assert_eq!(
        (entry.kind, entry.state),
        (EntryKind::Owned, EntryState::Listed)
    );
    let doc = Identifier::from(crate::hive::document_id(&created.doc_id).unwrap());
    let root = Identifier::from_bytes(drawer.node().0).unwrap();
    let edges = hive.delegations_about(&[doc]).await.remove(&doc).unwrap();
    assert_eq!(edges.len(), 2, "one root and one attestation, no supply");
    assert!(edges.iter().all(|edge| edge.audience == root));
    assert!(
        edges
            .iter()
            .any(|edge| edge.issuer == doc && edge.conveys == Some(Power::Edit))
    );
    assert!(
        edges
            .iter()
            .any(|edge| edge.issuer == Identifier::from(realm.device))
    );

    let branch = BranchDoc {
        capability,
        command: command("branch"),
        doc_id: created.doc_id.clone(),
        at: At::Current,
        path: "test".into(),
        stealth: true,
        placement: owned,
    };
    assert_eq!(
        op(node.client().call(RequestContext::root(), branch).await),
        Err(DocsError::Denied)
    );
    let granted = node.capability(&alice, explicit).await.unwrap();
    owner.remove_curator(group).await.unwrap();
    drawers.listing().catch_up().await.unwrap();
    let entries = drawers.listing().entries(drawer).await.unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.doc == shared.doc_id)
        .unwrap();
    assert_eq!(entry.state, EntryState::Lapsed);
    assert_eq!(entry.signer, Identifier::from(realm.device));
    assert_eq!(
        hive.standing(document.into(), &[target]).await,
        [Some(Power::Edit)]
    );
    assert_eq!(
        create(CreateDoc {
            capability: granted,
            command: command("revoked"),
            ..request
        })
        .await,
        Err(DocsError::Denied)
    );
    assert_eq!(hive.doc_ids().len(), before + 2);
    node.hive().acting.unbind();
    drop((owner, drawers));
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owned_boot_recovery_waits_for_curation_and_attests_the_existing_root() {
    let (node, drawers, owner) = editor_node().await;
    let hive = &node.hive().hive;
    let before = hive.doc_ids().len();
    let drawer = owner.reference().drawer;
    let placement = format!("owned {}", DocId::new(drawer.node().0));
    let root = Identifier::from_bytes(drawer.node().0).unwrap();
    let realm = drawers.realm(drawer).await.unwrap();
    let group = Identifier::from_bytes(realm.group.0).unwrap();
    owner.add_curator(group).await.unwrap();
    let ledger = Commands::open(node.sql.clone()).await.unwrap();
    let alice = node.writer("alice").await;
    // Crash between founding and attestation. The boot pass must attest the existing
    // root, not supply it or create a second document.
    let interrupted = command("interrupted");
    let reservation = hive.reserve_doc();
    let pending = crate::hive::doc_id(reservation.id());
    ledger
        .begin(
            &interrupted,
            Kind::Create,
            [0; 32],
            alice.actor.actor_id,
            Some(&pending),
            Some(&placement),
            Some(&Detail::Create {
                owner_id: Some(alice.actor.actor_id),
            }),
        )
        .await
        .unwrap();
    crate::hive::Founding::new()
        .rooted(vec![(big_hive::Principal::Id(root), Power::Edit)])
        .reserved(&reservation)
        .found(hive, realm.device)
        .await
        .unwrap();
    owner.remove_curator(group).await.unwrap();
    node.docs.as_ref().unwrap().recover().await.unwrap();
    let waiting = ledger.get(&interrupted).await.unwrap().unwrap();
    assert_eq!(waiting.state, State::Committed);
    owner.add_curator(group).await.unwrap();
    node.docs.as_ref().unwrap().recover().await.unwrap();
    let row = ledger.get(&interrupted).await.unwrap().unwrap();
    assert_eq!(row.state, State::Done);
    assert!(
        drawers
            .listing()
            .entries(drawer)
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.doc == pending
                && entry.kind == EntryKind::Owned
                && entry.state == EntryState::Listed)
    );
    assert_eq!(hive.doc_ids().len(), before + 1);
    node.hive().acting.unbind();
    drop((owner, drawers));
    node.stop().await;
}

#[tokio::test]
async fn a_replayed_command_returns_its_receipt_without_acting_again() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let created = node
        .create(&alice, "create", [(key("main"), note("x"))])
        .await
        .unwrap();
    assert_eq!(
        node.create(&alice, "create", [(key("main"), note("x"))])
            .await
            .unwrap(),
        created
    );
    let capability = node
        .capability(
            &alice,
            DocScope {
                write: std::collections::BTreeMap::from([(
                    created.doc_id.clone(),
                    big_cabinet_core::doc::DatumKinds::All,
                )]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let write = || WriteDatums {
        drawer: big_cabinet_core::drawer::node::DrawerId::new(big_cabinet_core::drawer::GroupKey(
            [0; 32],
        )),
        command: Some(command("write")),
        doc_id: created.doc_id.clone(),
        mode: WriteMode::AtCurrent,
        set: datum_map(&[(&key("main"), note("y"))]),
        remove: BTreeSet::new(),
    };
    let first = op(node
        .client()
        .call_with(
            RequestContext::root(),
            Authorization::identity(capability).metadata(),
            write(),
        )
        .await)
    .unwrap();
    let again = op(node
        .client()
        .call_with(
            RequestContext::root(),
            Authorization::identity(capability).metadata(),
            write(),
        )
        .await)
    .unwrap();
    assert_eq!(again, first);
    let read = node
        .read(&alice, &created.doc_id, At::Current, false)
        .await
        .unwrap();
    assert_eq!(read.heads, first.heads, "the replay committed nothing");
    node.stop().await;
}

#[tokio::test]
async fn a_command_reused_for_another_request_is_refused() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    node.create(&alice, "create", [(key("main"), note("x"))])
        .await
        .unwrap();
    assert_eq!(
        node.create(&alice, "create", [(key("main"), note("other"))])
            .await
            .unwrap_err(),
        DocsError::CommandReused {
            command: command("create")
        }
    );
    node.stop().await;
}

#[tokio::test]
async fn a_refused_write_releases_its_command() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let created = node
        .create(&alice, "create", [(key("main"), note("x"))])
        .await
        .unwrap();
    let capability = node
        .capability(
            &alice,
            DocScope {
                write: std::collections::BTreeMap::from([(
                    created.doc_id.clone(),
                    big_cabinet_core::doc::DatumKinds::All,
                )]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let write = |heads: Vec<ChangeHash>| WriteDatums {
        drawer: big_cabinet_core::drawer::node::DrawerId::new(big_cabinet_core::drawer::GroupKey(
            [0; 32],
        )),
        command: Some(command("write")),
        doc_id: created.doc_id.clone(),
        mode: WriteMode::IfDocUnchanged { heads },
        set: datum_map(&[(&key("main"), note("y"))]),
        remove: BTreeSet::new(),
    };
    let stale = vec![ChangeHash([3; 32])];
    assert!(
        op(node
            .client()
            .call_with(
                RequestContext::root(),
                Authorization::identity(capability).metadata(),
                write(stale),
            )
            .await)
        .is_err()
    );
    let ledger = Commands::open(node.sql.clone()).await.unwrap();
    assert!(ledger.get(&command("write")).await.unwrap().is_none());
    node.stop().await;
}

#[tokio::test]
async fn the_boot_pass_settles_interrupted_writes_from_their_commit_message() {
    let mut node = Node::boot().await;
    let alice = node.writer("alice").await;
    let created = node
        .create(&alice, "create", [(key("main"), note("x"))])
        .await
        .unwrap();
    let document = &created.doc_id;
    let ledger = Commands::open(node.sql.clone()).await.unwrap();
    for name in ["committed", "lost"] {
        ledger
            .begin(
                &command(name),
                Kind::Write,
                [0; 32],
                alice.actor.actor_id,
                Some(document),
                None,
                None,
            )
            .await
            .unwrap();
    }
    let heads = node
        .sabotage(document, |doc| {
            let mut tx = doc.transaction();
            tx.put(automerge::ROOT, "touched", true).unwrap();
            tx.commit_with(CommitOptions::default().with_message("committed"));
        })
        .await;
    node.restart().await.unwrap();
    let settled = ledger.get(&command("committed")).await.unwrap().unwrap();
    assert_eq!((settled.state, settled.heads), (State::Done, heads));
    assert!(ledger.get(&command("lost")).await.unwrap().is_none());
    node.stop().await;
}

#[tokio::test]
async fn the_boot_pass_places_a_committed_create_and_abandons_an_uncommitted_one() {
    let mut node = Node::boot().await;
    let alice = node.writer("alice").await;
    let ledger = Commands::open(node.sql.clone()).await.unwrap();
    let reservation = node.hive().hive.reserve_doc();
    let committed = crate::hive::doc_id(reservation.id());
    let uncommitted = crate::hive::doc_id(node.hive().hive.reserve_doc().id());
    for (name, document) in [("committed", &committed), ("uncommitted", &uncommitted)] {
        ledger
            .begin(
                &command(name),
                Kind::Create,
                [0; 32],
                alice.actor.actor_id,
                None,
                Some(PLACEMENT),
                Some(&Detail::Create {
                    owner_id: Some(alice.actor.actor_id),
                }),
            )
            .await
            .unwrap();
        ledger.set_document(&command(name), document).await.unwrap();
    }
    let mut initial = Automerge::new();
    let mut tx = initial.transaction();
    tx.put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
        .unwrap();
    tx.commit();
    node.hive()
        .hive
        .create_doc(
            node.hive().who,
            big_hive::NewDoc {
                content: Some(initial),
                reservation: Some(&reservation),
                ..big_hive::NewDoc::default()
            },
        )
        .await
        .unwrap();
    node.restart().await.unwrap();
    let settled = ledger.get(&command("committed")).await.unwrap().unwrap();
    assert_eq!(settled.state, State::Done);
    assert!(ledger.get(&command("uncommitted")).await.unwrap().is_none());
    // Placement granted the creator access, so the document is readable now.
    let read = node
        .read(&alice, &committed, At::Current, false)
        .await
        .unwrap();
    assert_eq!(read.heads, settled.heads);
    node.stop().await;
}
