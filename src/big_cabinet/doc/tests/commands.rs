//! The command ledger: replays, reuse, and what the boot pass settles after a crash.

use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;

use super::*;
use crate::doc::commands::Commands;
use crate::doc::commands::Kind;
use crate::doc::commands::State;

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
                write: BTreeMap::from([(created.doc_id.clone(), DatumKinds::All)]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let write = || WriteDatums {
        drawer: DRAWER,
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
                write: BTreeMap::from([(created.doc_id.clone(), DatumKinds::All)]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let write = |heads: Vec<ChangeHash>| WriteDatums {
        drawer: DRAWER,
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
