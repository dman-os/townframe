//! test2's `notifications.rs`, as behaviours (see the coverage ledger for the mapping): a
//! subscriber of a document hears each committed move of that document's heads exactly once, in
//! order, with the origin that moved them (law L18): [`Origin::Local`] for what the node itself
//! wrote and [`Origin::Remote`] for what a peer's write brought. There is no repo-wide listener;
//! the subscription is per document handle ([`BigDocHandle::subscribe`]), so a document's
//! subscriber never hears another document, and a write that changes nothing, a quiet
//! reconnection or a repeated delivery is silent.
//!
//! A test cannot wait for silence, so each states what it expects as the exact sequence of
//! events up to a write of its own whose arrival ends the wait: an event that should not be
//! there, or is there twice, shows as a mismatch with the next one expected.

use std::time::Duration;

use automerge::ChangeHash;
use automerge::ROOT;
use automerge::transaction::Transactable as _;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;
use tokio::sync::broadcast;

use super::super::content::read;
use super::super::hub_keyhive::Db;
use super::super::nodes::Node;
use super::super::nodes::link;
use super::super::nodes::until;
use super::write;
use crate::BigDocHandle;
use crate::document::Origin;
use crate::document::driver::Notified;

type Handle = BigDocHandle<Db>;

async fn handle(node: &Node, doc: DocumentId) -> Handle {
    node.get_doc(&doc).await.unwrap()
}

/// The heads of the handle's document now, sorted as a [`Notified`]'s are not promised to be.
async fn heads(handle: &Handle) -> Vec<ChangeHash> {
    let mut heads = handle
        .read(|doc| doc.get_heads())
        .await
        .expect("the node reads its own copy");
    heads.sort();
    heads
}

/// The next event, with its heads sorted.
async fn next(events: &mut broadcast::Receiver<Notified>) -> Notified {
    let mut event = tokio::time::timeout(Duration::from_secs(30), events.recv())
        .await
        .expect("an event that was due never came")
        .expect("the subscriber did not lag behind and the document is open");
    event.heads.sort();
    event
}

/// Write `key` through `handle` and return the heads the document stands at once it commits.
async fn put(handle: &Handle, key: &'static str) -> Vec<ChangeHash> {
    handle
        .edit(crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "value")))
        .await
        .expect("the write commits");
    heads(handle).await
}

/// Read events until the one that moved the document to `heads`, which marks the end of whatever
/// was in flight from before the subscriber looked (a document's arrival, a hydration): nothing
/// after it is.
async fn until_heard(events: &mut broadcast::Receiver<Notified>, heads: &[ChangeHash]) {
    while next(events).await.heads != heads {}
}

/// A node's own writes are heard once each, in the order they were committed, as `Local`, with
/// the heads the document stood at when each committed; a transaction that changes nothing is not
/// heard at all.
#[tokio::test]
async fn a_local_write_is_heard_once_in_order_as_local() {
    let a = Node::open(1).await;
    let doc = a.create_doc().await.unwrap();
    let handle = handle(&a, doc).await;
    let mut events = handle.subscribe().await;
    let started = put(&handle, "started").await;
    until_heard(&mut events, &started).await;

    let mut expected = Vec::new();
    for key in ["one", "two", "three"] {
        expected.push(put(&handle, key).await);
    }
    handle
        .edit(crate::DocEdit::plain(|_tx| Ok(())))
        .await
        .expect("an empty transaction commits");
    for key in ["four", "five"] {
        expected.push(put(&handle, key).await);
    }
    for heads in expected {
        let event = next(&mut events).await;
        assert_eq!(event.origin, Origin::Local);
        assert_eq!(event.heads, heads, "the next committed move, once");
    }
    drop(handle);
    a.shutdown().await;
}

/// What a peer writes is heard as `Remote`, with the heads that write left the document at; what
/// the node writes in turn is `Local`, and the peer hears that as `Remote` in its turn. One
/// subscriber per side hears each move once, in order.
#[tokio::test]
async fn each_side_hears_the_others_writes_as_remote_and_its_own_as_local() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    let ours = handle(&a, doc).await;
    put(&ours, "started").await;
    assert_eq!(read(&b, &doc, "started").await.as_deref(), Some("value"));
    let theirs = handle(&b, doc).await;
    let (mut a_events, mut b_events) = (ours.subscribe().await, theirs.subscribe().await);
    // what was in flight before the subscribers looked is over once this write is heard
    let primed = put(&ours, "primed").await;
    until_heard(&mut b_events, &primed).await;
    until_heard(&mut a_events, &primed).await;

    let first = put(&ours, "first").await;
    let heard = next(&mut b_events).await;
    assert_eq!((heard.origin, heard.heads), (Origin::Remote, first.clone()));
    let second = put(&ours, "second").await;
    let heard = next(&mut b_events).await;
    assert_eq!(
        (heard.origin, heard.heads),
        (Origin::Remote, second.clone()),
        "the second move once, not the first again"
    );

    let reply = put(&theirs, "reply").await;
    let heard = next(&mut b_events).await;
    assert_eq!((heard.origin, heard.heads), (Origin::Local, reply.clone()));
    // a heard its own two writes, then the peer's
    for (origin, heads) in [
        (Origin::Local, first),
        (Origin::Local, second),
        (Origin::Remote, reply),
    ] {
        let heard = next(&mut a_events).await;
        assert_eq!((heard.origin, heard.heads), (origin, heads));
    }
    drop((ours, theirs));
    a.shutdown().await;
    b.shutdown().await;
}

/// Writes that happen at the same time on both sides are each heard as the right origin, and
/// both sides end at the same heads.
#[tokio::test]
async fn concurrent_writes_are_heard_with_their_origins_and_end_at_the_same_heads() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    let ours = handle(&a, doc).await;
    put(&ours, "started").await;
    assert_eq!(read(&b, &doc, "started").await.as_deref(), Some("value"));
    let theirs = handle(&b, doc).await;
    let (mut a_events, mut b_events) = (ours.subscribe().await, theirs.subscribe().await);
    let primed = put(&ours, "primed").await;
    until_heard(&mut a_events, &primed).await;
    until_heard(&mut b_events, &primed).await;

    put(&ours, "from-a").await;
    put(&theirs, "from-b").await;
    // each side hears its own write and the other's, in either order, and no more
    for events in [&mut a_events, &mut b_events] {
        let mut heard = [next(events).await.origin, next(events).await.origin];
        heard.sort_by_key(|origin| *origin == Origin::Remote);
        assert_eq!(heard, [Origin::Local, Origin::Remote]);
    }
    assert_eq!(heads(&ours).await, heads(&theirs).await);
    drop((ours, theirs));
    a.shutdown().await;
    b.shutdown().await;
}

/// A subscriber hears its own document and no other.
#[tokio::test]
async fn a_subscriber_hears_its_document_and_no_other() {
    let a = Node::open(1).await;
    let (one, two) = (a.create_doc().await.unwrap(), a.create_doc().await.unwrap());
    let (first, second) = (handle(&a, one).await, handle(&a, two).await);
    let mut events = first.subscribe().await;

    put(&second, "elsewhere").await;
    put(&second, "elsewhere-again").await;
    let ours = put(&first, "ours").await;
    let heard = next(&mut events).await;
    assert_eq!(
        (heard.origin, heard.heads),
        (Origin::Local, ours),
        "the first thing it hears is its own document's write"
    );
    drop((first, second));
    a.shutdown().await;
}

/// A connection that is made again and has nothing new to bring is not announced: the next thing
/// the subscriber hears after it is the next real write, not a repeat of the last one.
#[tokio::test]
async fn a_resync_that_brings_nothing_is_not_heard() {
    let (mut a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    let ours = handle(&a, doc).await;
    put(&ours, "started").await;
    assert_eq!(read(&b, &doc, "started").await.as_deref(), Some("value"));
    let theirs = handle(&b, doc).await;
    let mut events = theirs.subscribe().await;
    let primed = put(&ours, "primed").await;
    until_heard(&mut events, &primed).await;

    let first = put(&ours, "first").await;
    let heard = next(&mut events).await;
    assert_eq!(heard.heads, first);
    // the writer restarts and the two connect again: the round and the pulls that follow find
    // nothing new
    drop(ours);
    a.restart().await;
    until("b hears that a left", async || {
        !b.node().has_session(a.local_peer_id())
    })
    .await;
    link(&a, &b).await;
    let ours = handle(&a, doc).await;
    let second = put(&ours, "second").await;
    let heard = next(&mut events).await;
    assert_eq!(
        (heard.origin, heard.heads),
        (Origin::Remote, second),
        "no repeat of the first write"
    );
    drop((ours, theirs));
    a.shutdown().await;
    b.shutdown().await;
}

/// A write that arrives while the node holds no handle on the document is not lost to a
/// subscriber that was never there: the next open reads it.
#[tokio::test]
async fn what_arrives_with_no_handle_held_is_read_on_the_next_open() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "before", "held").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "before").await.as_deref(), Some("held"));

    write(&a, doc, "while-no-handle", "arrived").await;
    assert_eq!(
        read(&b, &doc, "while-no-handle").await.as_deref(),
        Some("arrived")
    );
    a.shutdown().await;
    b.shutdown().await;
}
