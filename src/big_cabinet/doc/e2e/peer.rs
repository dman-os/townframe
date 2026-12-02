//! Two nodes linked over real iroh (`big_hive_iroh::testing::Peer`): what crosses between hives
//! under a cabinet's reads.

use super::*;
use big_hive_iroh::testing::Peer;
use big_hive_iroh::testing::until;
use keyline::power::Power;
use std::collections::BTreeSet;

impl Node {
    /// This node's hive served on an endpoint of its own, keyed by `endpoint_seed`.
    async fn serve(&self, endpoint_seed: u8) -> Peer<Database> {
        let hive = self.hive();
        let node = hive
            .hive
            .serve(hive.who)
            .await
            .expect("the node's individual serves");
        Peer::serve(Arc::clone(&hive.hive), node, endpoint_seed).await
    }
}

/// Whether the hive's own copy of `document` can be read now: false until its content has
/// arrived and its access with it.
async fn readable(node: &Node, document: &DocId) -> bool {
    let hive = node.hive();
    let handle = hive
        .hive
        .get_doc(
            hive.who,
            &crate::hive::document_id(document).unwrap(),
            big_hive::OpenOptions::default(),
        )
        .await
        .expect("the hive is not draining");
    handle.try_read(|doc| doc.get_heads()).await.is_ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn observation_fetches_remote_document_without_manual_document_sync() {
    utils_rs::testing::setup_tracing_once();
    let owner = Node::boot_with_seed(81).await;
    let reader = Node::boot_with_seed(82).await;
    let (owner_peer, reader_peer) = (owner.serve(181).await, reader.serve(182).await);
    // the link is the whole of the setup: no keyhive round and no document sync is driven by hand
    let connection = owner_peer.link(&reader_peer).await;
    let writer = owner.writer("owner").await;
    let created = owner
        .create(
            &writer,
            "remote",
            [(key("main"), note("fetched by observation"))],
        )
        .await
        .unwrap();
    let document = crate::hive::document_id(&created.doc_id).unwrap();
    owner
        .hive()
        .hive
        .grant_doc_access(owner.hive().who, document, reader_peer.id(), Power::Read)
        .await
        .unwrap();
    // the hive pulls a document only for someone who asked: nothing was asked yet
    assert!(
        reader
            .hive()
            .hive
            .interests(reader.hive().who)
            .borrow()
            .is_empty()
    );
    assert!(!readable(&reader, &created.doc_id).await);
    let principal = reader.writer("reader").await;
    reader
        .grant(
            &principal,
            LedgerAccess::object(AccessRequest::Read(&created.doc_id)),
        )
        .await;
    let capability = reader
        .capability(
            &principal,
            DocScope {
                read: DocScope::read_all([created.doc_id.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let mut poll =
        crate::test_poll::Poller::doc(reader.client(), capability, created.doc_id.clone());
    loop {
        let (doc_id, datum_key, _) = poll.next_datum().await;
        if doc_id == created.doc_id && datum_key == key("main") {
            break;
        }
    }
    assert!(readable(&reader, &created.doc_id).await);
    let expected = owner
        .read_one(&writer, &created.doc_id, At::Current, &key("main"))
        .await;
    assert_eq!(
        reader
            .read_one(&principal, &created.doc_id, At::Current, &key("main"))
            .await,
        expected,
    );
    // The author is read from the evidence that synced with the document: the reader's own actor
    // registry has never heard of the owner's writer.
    assert_eq!(
        super::authors::authors_of(&expected),
        [super::authors::author(&writer)]
    );
    // A poll holds the document's interest for its duration only: once the poll is over the
    // reader no longer demands the document from its peers.
    drop(poll);
    let reader_hive = Arc::clone(&reader.hive().hive);
    let acting = reader.hive().who;
    until("the reader's demand for the document lapses", async || {
        reader_hive.interests(acting).borrow().is_empty()
    })
    .await;
    drop(reader_hive);
    drop(connection);
    reader_peer.stop().await;
    owner_peer.stop().await;
    reader.stop().await;
    owner.stop().await;
}
