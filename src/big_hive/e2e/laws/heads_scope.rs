//! The heads scope ([`crate::scope`]) at a whole hive, opened the production way: heads are
//! produced only for the documents in it, and moving it starts or stops the work. The old
//! runtime's equivalent was `set_automerge_frontier_group_scope` on a running repo
//! (`big_repo/lib.rs:615`), whose worker rescanned every document on a change.

use automerge::ROOT;
use automerge::transaction::Transactable;
use big_automata::part_store::PartStoreRead as _;
use big_automata_rpc_core::ObjKey;
use keyhive_core::principal::document::id::DocumentId;

use crate::Config;
use crate::GroupScope;
use crate::e2e::hub_keyhive::TestEmbedder;
use crate::e2e::nodes::Acting;
use crate::e2e::nodes::Node;
use crate::e2e::nodes::until;
use crate::executor::Frontier;

/// The heads the hive has published for `doc`, if any.
async fn published(hive: &Acting, doc: DocumentId) -> Option<Frontier> {
    let frontier = ObjKey::new(&[b"frontier/".as_slice(), &doc.to_bytes()].concat());
    let state = hive
        .automerge_heads_part_store()
        .obj_states(&[frontier])
        .await
        .unwrap()
        .remove(0)?;
    let (payload, _) = state.content?;
    Some(Frontier::from_payload(&payload))
}

/// The group parts the document's tree object is a member of.
async fn parts_of(
    hive: &Acting,
    doc: DocumentId,
) -> std::collections::BTreeSet<big_automata_rpc_core::PartKey> {
    hive.automerge_heads_part_store()
        .obj_states(&[ObjKey::new(&doc.to_bytes())])
        .await
        .unwrap()
        .remove(0)
        .expect("the document's object is in a part")
        .parts
}

/// Laws 1 to 3 of the scope. A hive whose scope admits nothing writes a document and hydrates
/// nothing for its heads (the write itself publishes none, and nothing catches the document up once
/// it is evicted). Widening the scope catches it up, and its heads are what the document holds;
/// narrowing retracts them; and a scope of the document's own group part keeps them.
#[tokio::test]
async fn heads_are_published_only_for_the_documents_in_the_scope_and_moving_it_starts_or_stops_the_work()
 {
    let embedder = TestEmbedder::new().await;
    // short idle times, so a document is evicted soon after its last handle drops
    let mut config = Config {
        automerge_heads_scope: GroupScope::nothing(),
        ..Node::config()
    };
    config.hub.document.machine.idle_ttl = std::time::Duration::from_millis(5);
    config.hub.hub.interest_grace = std::time::Duration::from_millis(5);
    let hive = Acting::open_with(&embedder, 1, config).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    {
        let handle = hive
            .get_doc(&doc)
            .await
            .unwrap()
            .into_ready(doc)
            .expect("the hive holds it");
        handle
            .edit(crate::DocEdit::plain(|tx| {
                tx.put(ROOT, "k", "v")?;
                Ok(())
            }))
            .await
            .expect("the write commits");
    }

    // out of the scope: the write published nothing, and once the document is evicted nothing
    // starts it again to catch it up, though its tree is ahead of its (absent) frontier
    hive.until_evicted().await;
    assert_eq!(published(&hive, doc).await, None);
    assert_eq!(hive.documents_running(), 0);

    // the scope takes every document in: the document is stale, so it is caught up and published
    hive.set_automerge_heads_scope(GroupScope::All);
    until("the document's heads are published", async || {
        published(&hive, doc).await.is_some()
    })
    .await;
    let heads = published(&hive, doc).await.expect("published");
    assert_eq!(heads.heads.len(), 1, "the one change the write made");

    // the scope narrows to nothing: what was published is retracted, and nothing starts again
    hive.set_automerge_heads_scope(GroupScope::nothing());
    until("the document's heads are retracted", async || {
        published(&hive, doc).await.is_none()
    })
    .await;
    hive.until_evicted().await;
    assert_eq!(hive.documents_running(), 0);

    // a scope of the document's own group parts admits it: it is caught up again
    hive.set_automerge_heads_scope(GroupScope::Parts(parts_of(&hive, doc).await));
    until("the document's heads are published again", async || {
        published(&hive, doc).await.is_some()
    })
    .await;
    assert_eq!(published(&hive, doc).await, Some(heads));

    hive.shutdown().await;
}
