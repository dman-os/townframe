//! The command ledger: replays, reuse, and what the boot pass settles after a crash.

use super::super::commands::Commands;
use super::super::commands::Detail;
use super::super::commands::Kind;
use super::super::commands::State;
use super::*;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;

fn command(text: &str) -> CommandId {
    CommandId::try_from(text.to_owned()).unwrap()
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
        capability,
        command: Some(command("write")),
        doc_id: created.doc_id.clone(),
        mode: WriteMode::AtCurrent,
        set: datum_map(&[(&key("main"), note("y"))]),
        remove: BTreeSet::new(),
    };
    let first = op(node.client().call(RequestContext::root(), write()).await).unwrap();
    let again = op(node.client().call(RequestContext::root(), write()).await).unwrap();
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
        capability,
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
            .call(RequestContext::root(), write(stale))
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
