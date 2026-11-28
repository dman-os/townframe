//! test2's `access_matrix.rs`, as behaviours (see the coverage ledger for the mapping): a peer
//! reads exactly what its standing allows (laws L1 and L2), whatever the way it came by the
//! standing (a direct grant, a group, a group of groups, a document that is a member
//! of the one read) and whether the standing and the content were made before or after the other
//! or while the two were not connected. A peer with no standing is told nothing of the document,
//! and a document that does not exist is refused exactly as one that does and is not its to read
//! (no existence oracle).

use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::peek;
use super::stored_anywhere;
use super::write;
use crate::DocLookup;
use crate::SyncDocError;
use crate::document::Rejected;

/// How `b` comes by its power over the document of `a` that is read.
#[derive(Debug, Clone, Copy)]
enum Standing {
    /// `a` grants `b` the document.
    Direct,
    /// `b` is a member of a group that governs the document.
    Group,
    /// `b` is a member of a group that is a member of the group that governs the document.
    NestedGroup,
    /// `b` is a member of a document that is a coparent of the document.
    DocumentMember,
}

/// What `a` writes: the document's content, which the standing is made before or after.
async fn content(a: &Node, doc: DocumentId) {
    write(a, doc, "title", "matrix").await;
}

/// `a` founds the document `b` reads, giving `b` `power` over it by way of `standing`, and
/// writes its content before or after.
async fn found(
    a: &Node,
    b: &Node,
    standing: Standing,
    power: Power,
    content_first: bool,
) -> DocumentId {
    let doc = match standing {
        Standing::Direct => a.create_doc().await.unwrap(),
        Standing::Group | Standing::NestedGroup => {
            let group = a.create_group_with_parents(vec![]).await.unwrap();
            // the document is governed by `group`, which `b` reaches by its own or an inner one
            let doc = a.create_doc_with_parents(vec![group.into()]).await.unwrap();
            if content_first {
                content(a, doc).await;
            }
            match standing {
                Standing::Group => a.add_member_to_group(b.local_peer_id(), group, power).await,
                _ => {
                    let inner = a.create_group_with_parents(vec![]).await.unwrap();
                    a.add_member_to_group(inner.into(), group, power)
                        .await
                        .unwrap();
                    a.add_member_to_group(b.local_peer_id(), inner, power).await
                }
            }
            .unwrap();
            if !content_first {
                content(a, doc).await;
            }
            return doc;
        }
        Standing::DocumentMember => {
            let source = a.create_doc().await.unwrap();
            // the source is a coparent of the target from its founding: a document added to an
            // existing one is a second delegation chain that may arrive concurrently with the
            // first (see test2's `tier2_document_as_member_cases`)
            let doc = a
                .create_doc_with_parents(vec![source.into()])
                .await
                .unwrap();
            if content_first {
                content(a, doc).await;
            }
            a.grant_doc_access(source, b.local_peer_id(), power)
                .await
                .unwrap();
            if !content_first {
                content(a, doc).await;
            }
            return doc;
        }
    };
    if content_first {
        content(a, doc).await;
    }
    a.grant_doc_access(doc, b.local_peer_id(), power)
        .await
        .unwrap();
    if !content_first {
        content(a, doc).await;
    }
    doc
}

/// `b` holds `power` over `doc` of `a` and exactly that: it reads the content, writes back if
/// and only if `power` is an editor's (what it writes reaches `a`, while what a reader writes
/// reaches `a`'s tree and is never applied: a direct reader's write appears once `a` grants it
/// `Edit`), and was told of nothing else `a` holds.
async fn standing_is_exactly_its_power(
    standing: Standing,
    power: Power,
    content_first: bool,
    connected_first: bool,
) {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    if connected_first {
        link(&a, &b).await;
    } else {
        introduce(&a, &b).await;
    }
    let doc = found(&a, &b, standing, power, content_first).await;
    let unrelated = a.create_doc().await.unwrap();
    write(&a, unrelated, "title", "not-b's").await;
    if !connected_first {
        link(&a, &b).await;
    }

    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("matrix"));
    // the standing reaches that document and no other
    assert!(
        matches!(b.get_doc(&unrelated).await.unwrap(), DocLookup::Missing),
        "b is not told of a document it holds nothing of"
    );

    if power.is_editor() {
        write(&b, doc, "note", "from-b").await;
        assert_eq!(read(&a, &doc, "note").await.as_deref(), Some("from-b"));
    } else {
        // keyhive lets a reader encrypt, so `b` writes and its commit reaches the owner's tree,
        // but the owner never applies a change whose author has never held `Edit`
        let before = a.doc_head_state(&doc).await.unwrap().loose_commits;
        write(&b, doc, "note", "from-b").await;
        until(
            "the owner holds b's commit and has caught up with its tree",
            async || {
                let state = a.doc_head_state(&doc).await.unwrap();
                state.loose_commits > before && state.frontier_rev >= state.tree_rev
            },
        )
        .await;
        assert_eq!(
            peek(&a, doc, "note").await,
            None,
            "the owner shows a write of a member who may only read"
        );
        // once the member is made an editor the write appears, with no sync asked for
        if matches!(standing, Standing::Direct) {
            a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
                .await
                .unwrap();
            assert_eq!(read(&a, &doc, "note").await.as_deref(), Some("from-b"));
        }
    }
    a.shutdown().await;
    b.shutdown().await;
}

utils_rs::table_tests! {
    standing_cases tokio,
    (standing, power, content_first, connected_first),
    {
        standing_is_exactly_its_power(standing, power, content_first, connected_first).await;
    },
    enable_tracing: false,
    multi_thread: false,
}

standing_cases! {
    direct_read_grant_then_content: (Standing::Direct, Power::Read, false, true),
    direct_read_content_then_grant: (Standing::Direct, Power::Read, true, true),
    direct_read_granted_while_apart: (Standing::Direct, Power::Read, true, false),
    direct_read_content_then_grant_while_apart: (Standing::Direct, Power::Read, false, false),
    direct_edit_grant_then_content: (Standing::Direct, Power::Edit, false, true),
    direct_edit_content_then_grant: (Standing::Direct, Power::Edit, true, true),
    direct_edit_granted_while_apart: (Standing::Direct, Power::Edit, true, false),
    direct_edit_content_then_grant_while_apart: (Standing::Direct, Power::Edit, false, false),
    direct_admin_grant_then_content: (Standing::Direct, Power::Admin, false, true),
    direct_admin_content_then_grant: (Standing::Direct, Power::Admin, true, true),
    direct_admin_granted_while_apart: (Standing::Direct, Power::Admin, true, false),
    direct_admin_content_then_grant_while_apart: (Standing::Direct, Power::Admin, false, false),
    group_read_before_content: (Standing::Group, Power::Read, false, true),
    group_read_after_content_while_apart: (Standing::Group, Power::Read, true, false),
    group_edit_before_content: (Standing::Group, Power::Edit, false, true),
    group_edit_after_content_while_apart: (Standing::Group, Power::Edit, true, false),
    nested_group_read_after_content: (Standing::NestedGroup, Power::Read, true, true),
    nested_group_edit_before_content_while_apart: (Standing::NestedGroup, Power::Edit, false, false),
    nested_group_edit_after_content: (Standing::NestedGroup, Power::Edit, true, true),
    document_member_read_before_content: (Standing::DocumentMember, Power::Read, false, true),
    document_member_read_after_content_while_apart: (Standing::DocumentMember, Power::Read, true, false),
    document_member_edit_before_content: (Standing::DocumentMember, Power::Edit, false, true),
    document_member_edit_after_content_while_apart: (Standing::DocumentMember, Power::Edit, true, false),
}

/// A peer with no standing is told nothing of the document: it holds no tree and no byte of the
/// content, whether the document was written before the two connected or after. Asking for the
/// document that exists answers exactly as asking for one that does not.
async fn a_stranger_learns_nothing(connected_first: bool) {
    const SECRET: &str = "the-stranger-must-not-learn-this";
    let (a, stranger) = (Node::open(1).await, Node::open(2).await);
    if connected_first {
        link(&a, &stranger).await;
    } else {
        introduce(&a, &stranger).await;
    }
    let held = a.create_doc().await.unwrap();
    write(&a, held, "title", SECRET).await;
    // what `a` does give the stranger, so that its connection is known to have carried a round
    let control = a.create_doc().await.unwrap();
    write(&a, control, "title", "control").await;
    a.grant_doc_access(control, stranger.local_peer_id(), Power::Read)
        .await
        .unwrap();
    if !connected_first {
        link(&a, &stranger).await;
    }
    assert_eq!(
        read(&stranger, &control, "title").await.as_deref(),
        Some("control")
    );
    write(&a, held, "later", SECRET).await;

    let absent = DocumentId::from(Identifier::from(&ed25519_dalek::SigningKey::from_bytes(
        &[9; 32],
    )));
    let (asked_held, asked_absent) = (
        stranger.get_doc(&held).await.unwrap(),
        stranger.get_doc(&absent).await.unwrap(),
    );
    assert!(matches!(asked_held, DocLookup::Missing));
    assert!(
        matches!(asked_absent, DocLookup::Missing),
        "a document that does not exist is refused exactly as one that is not the stranger's"
    );
    assert!(stranger.doc_head_state(&held).await.is_none());
    assert!(stranger.doc_head_state(&absent).await.is_none());
    assert_eq!(stranger.doc_ids(), vec![control]);
    assert!(!stored_anywhere(&stranger, SECRET.as_bytes()).await);

    // The checks above can pass before the owner's write has had a round to cross (the stranger
    // was connected before it), so here is a barrier that cannot: the stranger runs a keyhive
    // round with the owner and then **asks** for the owner's document and for one that does not
    // exist, which only returns once the ask was refused, and both are refused as the same kind
    // (old `tier9_missing_doc_sync_returns_unauthorized`: no existence oracle). A pull names a
    // document, so the ask registers its name with the stranger's hive (a refused ask leaves an
    // empty document it was asked about: no tree, no revision); after it the stranger still
    // holds nothing of what the owner wrote.
    stranger
        .node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("the stranger reconciles keyhive with the owner");
    let (stranger_node, owner_id) = (stranger.node(), a.local_peer_id());
    let refusal_held = stranger_node
        .sync_doc_with_peer(held, owner_id)
        .await
        .expect_err("a peer with no standing is refused");
    let refusal_absent = stranger_node
        .sync_doc_with_peer(absent, owner_id)
        .await
        .expect_err("a document that does not exist is refused");
    assert_eq!(
        std::mem::discriminant(&refusal_held),
        std::mem::discriminant(&refusal_absent),
        "{refusal_held:?} against {refusal_absent:?}"
    );
    assert!(
        matches!(
            refusal_held,
            SyncDocError::Policy { .. } | SyncDocError::Unauthorized | SyncDocError::NotFound
        ),
        "{refusal_held:?}"
    );
    for asked in [held, absent] {
        let state = stranger
            .doc_head_state(&asked)
            .await
            .expect("the ask named the document");
        assert_eq!(
            (state.loose_commits, state.fragments),
            (0, 0),
            "the refused ask brought no tree"
        );
        let handle = stranger.get_doc(&asked).await.unwrap().into_ready(asked);
        let read = handle
            .expect("the ask named the document")
            .with_document_read(|doc| doc.get_heads())
            .await;
        assert!(matches!(read, Err(Rejected::Unreadable)), "{asked:?}");
    }
    assert!(!stored_anywhere(&stranger, SECRET.as_bytes()).await);
    a.shutdown().await;
    stranger.shutdown().await;
}

#[tokio::test]
async fn a_stranger_connected_from_the_start_learns_nothing() {
    a_stranger_learns_nothing(true).await;
}

#[tokio::test]
async fn a_stranger_connected_after_the_content_learns_nothing() {
    a_stranger_learns_nothing(false).await;
}
