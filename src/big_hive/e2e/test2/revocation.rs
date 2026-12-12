//! test2's `revocation.rs`, as behaviours (see the coverage ledger for the mapping).
//!
//! One difference from `big_repo`, which these tests pin: a hive refuses every read and write of
//! a document its node may no longer read ([`Rejected::Unreadable`], Document law 8), where
//! `big_repo` let a revoked reader keep reading the plaintext it had already. What the revoked
//! reader holds is observed through [`BigHive::doc_head_state`]: its tree must not move past
//! the revocation.

use automerge::ReadDoc as _;
use big_automata_rpc_core::Rev;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::link;
use super::super::nodes::until;
use super::peek;
use super::write;
use crate::SyncDocError;
use crate::coordinator::PlanError;
use crate::document::Rejected;

/// Wait until `node`'s own keyhive says it holds `power` over `doc`, or nothing.
async fn until_access(node: &Node, doc: DocumentId, power: Option<Power>) {
    until("the node's keyhive reports its access", async || {
        node.agent_access_on(node.local_peer_id(), Identifier::from(doc))
            .await
            == power
    })
    .await;
}

/// A document of `owner` that `reader` has been given `power` over and has read `title` of, with
/// the two linked.
async fn shared(owner: &Node, reader: &Node, power: Power) -> DocumentId {
    link(owner, reader).await;
    let doc = owner
        .create_doc()
        .await
        .expect("the owner founds a document");
    write(owner, doc, "title", "before-revoke").await;
    owner
        .grant_doc_access(doc, reader.local_peer_id(), power)
        .await
        .expect("the owner grants the reader");
    assert_eq!(
        read(reader, &doc, "title").await.as_deref(),
        Some("before-revoke")
    );
    doc
}

/// Where `node`'s tree of `doc` stands: it moves when content arrives or is written.
async fn tree_rev(node: &Node, doc: DocumentId) -> Rev {
    node.doc_head_state(&doc)
        .await
        .expect("the node holds the document")
        .tree_rev
}

/// A write to `doc` through `node`, which is refused.
async fn refused_write(
    node: &Node,
    doc: DocumentId,
    key: &'static str,
) -> PlanError<std::convert::Infallible, std::convert::Infallible> {
    let handle = node.get_doc(&doc).await.unwrap();
    handle
        .edit(crate::DocEdit::plain(move |tx| {
            use automerge::transaction::Transactable as _;
            tx.put(automerge::ROOT, key, "write-after-revoke")
        }))
        .await
        .expect_err("the write is refused")
}

/// `asker` is refused when it pulls `doc` from `peer`: by its own policy once its keyhive knows it
/// holds nothing, or by the peer's if it does not know yet. The call returning is the barrier the
/// negative tests stand on: the round for this document ran, and it carried nothing.
async fn assert_refused(asker: &Node, peer: &Node, doc: DocumentId) {
    let refusal = asker
        .node()
        .sync_doc_with_peer(doc, peer.local_peer_id())
        .await
        .expect_err("the pull of a document its asker may not read is refused");
    assert!(
        matches!(
            refusal,
            SyncDocError::Policy { .. } | SyncDocError::Unauthorized
        ),
        "{refusal:?}"
    );
}

/// `node` may not read `doc`: the hive refuses.
async fn assert_unreadable(node: &Node, doc: DocumentId) {
    let handle = node.get_doc(&doc).await.unwrap();
    let read = handle
        .read(|doc| doc.get(automerge::ROOT, "title").is_ok())
        .await;
    assert!(
        matches!(read, Err(Rejected::Unreadable)),
        "the hive refuses to read a document its node may not read"
    );
}

/// The `retain` watermark of every revocation `node`'s Keyline holds about `doc`: the content
/// heads each revocation recorded for `doc`, sorted.
async fn retained_heads(node: &Node, doc: DocumentId) -> Vec<Option<Vec<[u8; 32]>>> {
    use future_form::Sendable;
    use keyhive_core::content::heads::ContentHeads;
    use keyline::certificate::Certificate;
    use keyline::contract::Keyline;
    use keyline::revocation::Revocation;

    let keyline =
        keyline_sqlite::SqliteKeyline::<ContentHeads<crate::cipher::Ref>, _>::new(node.db());
    Keyline::<Sendable>::closure(&keyline, Identifier::from(doc))
        .await
        .expect("the keyline reads")
        .value
        .into_iter()
        .filter_map(|certificate| match certificate {
            Certificate::Revocation(signed) => Some(signed),
            Certificate::Delegation(_) => None,
        })
        .map(|signed| {
            let revocation: Revocation<ContentHeads<crate::cipher::Ref>> = signed
                .encoded()
                .decode()
                .expect("a stored revocation decodes");
            revocation
                .retain
                .get(&Identifier::from(doc))
                .map(|heads| heads.as_slice().to_vec())
        })
        .collect()
}

/// A revocation records, for the document it is about, the content heads its signer holds of it:
/// keyhive's `retain` watermark, which a later reader of the content uses to tell what the
/// revoked member wrote after it. The heads are the hive's own applied heads, as published with
/// its last write, so a revocation after more writes carries the newer ones. (A hive that never
/// told keyhive its heads signed every revocation with an empty watermark, and nothing in
/// evaluation reads one, so nothing failed.)
#[tokio::test]
async fn a_revocation_records_the_heads_its_signer_holds_of_the_document() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let doc = shared(&a, &b, Power::Read).await;
    write(&a, doc, "later", "write").await;
    let mut current: Vec<[u8; 32]> = super::heads(&a, doc)
        .await
        .iter()
        .map(|head| head.0)
        .collect();
    current.sort();

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    let retained = retained_heads(&a, doc).await;
    assert_eq!(retained.len(), 1, "one revocation about the document");
    let mut recorded = retained[0]
        .clone()
        .expect("the revocation records the document's heads");
    recorded.sort();
    assert_eq!(recorded, current);
    a.shutdown().await;
    b.shutdown().await;
}

/// The owner writes after revoking a reader, and what it writes never reaches the reader's tree,
/// while the hive keeps delivering what the reader may read (a second document, granted after the
/// revocation, is the control that nothing was merely stalled).
#[tokio::test]
async fn what_is_written_after_a_revocation_never_reaches_the_revoked_reader() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let doc = shared(&a, &b, Power::Read).await;

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await,
        None,
        "the owner's own view drops the reader at once"
    );
    until_access(&b, doc, None).await;
    assert_unreadable(&b, doc).await;
    let held = tree_rev(&b, doc).await;

    write(&a, doc, "title", "post-revoke-secret").await;
    let control = a.create_doc().await.expect("a founds another document");
    write(&a, control, "title", "control").await;
    a.grant_doc_access(control, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b the other document");
    assert_eq!(
        read(&b, &control, "title").await.as_deref(),
        Some("control")
    );
    // a control document alone proves nothing about the one under test (wants are per object
    // and nothing orders them), so ask for the document itself: b's pull of it is refused by its
    // own policy, which is a round of the very document that was written after the revocation
    assert_refused(&b, &a, doc).await;

    assert_eq!(tree_rev(&b, doc).await, held, "nothing reached b's tree");
    assert_unreadable(&b, doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A revoked editor's write is refused; the refusal leaves nothing behind, across a restart too,
/// and the owner never hears of it. Before the revocation its write was delivered to the owner.
#[tokio::test]
async fn a_revoked_editors_write_is_refused_and_leaves_nothing() {
    let (a, mut b) = (Node::open(1).await, Node::open(2).await);
    let doc = shared(&a, &b, Power::Edit).await;

    write(&b, doc, "phase", "editor-writes").await;
    assert_eq!(
        read(&a, &doc, "phase").await.as_deref(),
        Some("editor-writes")
    );

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    until_access(&b, doc, None).await;
    let held = tree_rev(&b, doc).await;

    for key in ["ghost", "ghost2"] {
        let error = refused_write(&b, doc, key).await;
        assert!(
            matches!(error, PlanError::Denied { .. }),
            "the hive refuses a write of a document its node holds no Edit over, before it asks \
             whether the node can read it (old `big_repo`: \"local access is not writable\"): \
             {error:?}"
        );
    }
    assert_eq!(
        tree_rev(&b, doc).await,
        held,
        "a refused write commits nothing"
    );

    b.restart().await;
    assert_eq!(tree_rev(&b, doc).await, held, "nothing persisted");
    assert_unreadable(&b, doc).await;
    refused_write(&b, doc, "ghost3").await;
    assert_eq!(
        peek(&a, doc, "ghost").await,
        None,
        "the owner never heard of it"
    );
    assert_eq!(
        peek(&a, doc, "phase").await.as_deref(),
        Some("editor-writes")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A reader that was away when it was revoked (so its keyhive still says it may read) is refused
/// by the owner, which enforces its own keyhive: what the owner wrote since never reaches it, and
/// once it connects again it learns the revocation.
#[tokio::test]
async fn an_owner_refuses_a_revoked_reader_that_has_not_heard_of_it() {
    let (a, mut b) = (Node::open(1).await, Node::open(2).await);
    let doc = shared(&a, &b, Power::Read).await;

    b.restart().await;
    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    write(&a, doc, "title", "post-revoke-secret").await;
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await,
        Some(Power::Read),
        "b is stale: it was away"
    );
    let held = tree_rev(&b, doc).await;

    link(&a, &b).await;
    // b may still think it reads: its pull is refused by the owner (which enforces its own
    // keyhive) or, if the round already told it, by itself
    assert_refused(&b, &a, doc).await;
    until_access(&b, doc, None).await;
    assert_eq!(tree_rev(&b, doc).await, held, "the owner refused the pull");

    // the same hives still deliver what b may read
    let control = a.create_doc().await.expect("a founds another document");
    write(&a, control, "title", "control").await;
    a.grant_doc_access(control, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b the other document");
    assert_eq!(
        read(&b, &control, "title").await.as_deref(),
        Some("control")
    );
    assert_eq!(tree_rev(&b, doc).await, held);
    assert_unreadable(&b, doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A regrant of a document that did not change since gives the reader what it missed while it
/// was revoked: a rejection was not taken for "nothing to fetch".
#[tokio::test]
async fn a_regrant_brings_the_revoked_reader_what_it_missed() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let doc = shared(&a, &b, Power::Read).await;

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    until_access(&b, doc, None).await;
    let held = tree_rev(&b, doc).await;
    write(&a, doc, "missed", "while revoked").await;
    let control = a.create_doc().await.expect("a founds another document");
    write(&a, control, "title", "control").await;
    a.grant_doc_access(control, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b the other document");
    assert_eq!(
        read(&b, &control, "title").await.as_deref(),
        Some("control")
    );
    assert_refused(&b, &a, doc).await;
    assert_eq!(tree_rev(&b, doc).await, held, "b missed the write");

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b again");
    assert_eq!(
        read(&b, &doc, "missed").await.as_deref(),
        Some("while revoked")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A group removed from another group is no longer a member of it, nor reaches the documents the
/// outer group governs; removing it again changes nothing.
#[tokio::test]
async fn a_group_removed_from_a_group_loses_the_membership_and_what_it_governs() {
    let owner = Node::open(3).await;
    let outer = owner
        .create_group_with_parents(vec![])
        .await
        .expect("outer");
    let inner = owner
        .create_group_with_parents(vec![])
        .await
        .expect("inner");
    let doc = owner
        .create_doc_with_parents(vec![outer.into()])
        .await
        .expect("a document governed by the outer group");
    let (inner_id, outer_id, doc_id) = (
        Identifier::from(inner),
        Identifier::from(outer),
        Identifier::from(doc),
    );

    owner
        .add_member_to_group(inner_id, outer, Power::Read)
        .await
        .expect("inner joins outer");
    assert_eq!(
        owner.agent_access_on(inner_id, outer_id).await,
        Some(Power::Read)
    );
    assert_eq!(
        owner.agent_access_on(inner_id, doc_id).await,
        Some(Power::Read),
        "membership of the outer group reaches the document it governs"
    );

    owner
        .remove_member_from_group(inner_id, outer)
        .await
        .expect("inner leaves outer");
    assert_eq!(owner.agent_access_on(inner_id, outer_id).await, None);
    assert_eq!(owner.agent_access_on(inner_id, doc_id).await, None);

    owner
        .remove_member_from_group(inner_id, outer)
        .await
        .expect("removing a non-member is an empty update");
    owner.shutdown().await;
}

/// Every delegation about the document that the node's Keyline holds, as (subject, audience,
/// cited?), with the identifiers shortened for a log line. A re-grant that repeats a revoked
/// delegation cites the revocation it is issued past; one that cites nothing is a fresh edge the
/// old revocation still reaches (Keyline `add_member` cites the revocation of the delegation it
/// re-issues, `implementation.md`:580).
async fn delegations(node: &Node, doc: DocumentId) -> Vec<(String, String, bool)> {
    use future_form::Sendable;
    use keyhive_core::content::heads::ContentHeads;
    use keyline::certificate::Certificate;
    use keyline::contract::Keyline;
    use keyline::delegation::Delegation;

    fn short(id: Identifier) -> String {
        id.to_bytes()[..4]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    let keyline =
        keyline_sqlite::SqliteKeyline::<ContentHeads<crate::cipher::Ref>, _>::new(node.db());
    Keyline::<Sendable>::closure(&keyline, Identifier::from(doc))
        .await
        .expect("the keyline reads")
        .value
        .into_iter()
        .filter_map(|certificate| match certificate {
            Certificate::Delegation(signed) => {
                let delegation: Delegation = signed
                    .encoded()
                    .decode()
                    .expect("a stored delegation decodes");
                Some((
                    short(delegation.subject),
                    short(delegation.audience),
                    delegation.citation.is_some(),
                ))
            }
            Certificate::Revocation(_) => None,
        })
        .collect()
}

/// A member removed from a group is re-added at the same power. The re-add cites the removal, and
/// what the member wrote before the removal survives a restart: Keyline's `add_member` re-issues
/// the identical delegation past the revocation, and the admission exempts every revocation a
/// delegation to the same audience cites. The heavy canary stalls on writers whose content is
/// withheld after a re-grant; this pins the case where it must not be.
#[tokio::test]
async fn a_same_power_re_add_cites_the_removal_and_readmits_what_was_written_before() {
    let (mut owner, editor) = (Node::open(1).await, Node::open(2).await);
    link(&owner, &editor).await;
    let who = editor.local_peer_id();
    let group = owner.create_group_with_parents(vec![]).await.unwrap();
    owner
        .add_member_to_group(who, group, Power::Edit)
        .await
        .unwrap();
    let doc = owner
        .create_doc_with_parents(vec![group.into()])
        .await
        .unwrap();
    write(&owner, doc, "title", "base").await;
    assert_eq!(read(&editor, &doc, "title").await.as_deref(), Some("base"));
    super::until_power(&editor, who, doc, Some(Power::Edit)).await;
    write(&editor, doc, "edit", "seen").await;
    assert_eq!(read(&owner, &doc, "edit").await.as_deref(), Some("seen"));

    owner.remove_member_from_group(who, group).await.unwrap();
    owner
        .add_member_to_group(who, group, Power::Edit)
        .await
        .unwrap();
    let grants = delegations(&owner, doc).await;
    assert!(
        grants.iter().any(|(_, _, cited)| *cited),
        "the re-add cites the revocation it is issued past: {grants:?}"
    );

    owner.restart().await;
    assert_eq!(peek(&owner, doc, "title").await.as_deref(), Some("base"));
    assert_eq!(
        peek(&owner, doc, "edit").await.as_deref(),
        Some("seen"),
        "the editor's write before the removal survives a hydration after the heal"
    );
}

/// Reading a peer's edit makes it seen by the revoker even if this replica does not
/// publish frontiers. No local edit, restart or crash intervenes between read and revoke.
#[tokio::test]
async fn a_revocation_retains_a_remote_edit_its_signer_read_outside_the_heads_scope() {
    let owner = Node::open_with(
        1,
        crate::Config {
            automerge_heads_scope: crate::GroupScope::nothing(),
            ..Node::config()
        },
    )
    .await;
    let editor = Node::open(2).await;
    let doc = shared(&owner, &editor, Power::Edit).await;
    let before = super::heads(&owner, doc).await;
    write(&editor, doc, "incoming", "seen before revoke").await;
    assert_eq!(
        read(&owner, &doc, "incoming").await.as_deref(),
        Some("seen before revoke")
    );
    let seen = super::heads(&owner, doc).await;
    assert_ne!(seen, before);
    owner
        .revoke_doc_access(doc, editor.local_peer_id())
        .await
        .unwrap();
    let signed = retained_heads(&owner, doc).await;
    owner.shutdown().await;
    editor.shutdown().await;
    assert_eq!(
        signed,
        [Some(seen.iter().map(|head| head.0).collect())],
        "the signed revocation must cover the remote edit the owner read, not just its own last write ({before:?})"
    );
}

/// Diagnostic pair for the heavy run's earlier d15 history. The group governs a document
/// created *after* one member left it. That member gets Edit directly on the new document.
/// Does the older removal change materialization even if the document revocation retains all
/// three writes? This probes the open silent-watermark case; it is not a new admission rule.
#[tokio::test]
async fn compare_an_older_group_removal_with_the_same_document_history_without_it() {
    let mut views = Vec::new();
    for old_removal in [false, true] {
        let (mut owner, editor) = (Node::open(1).await, Node::open(2).await);
        link(&owner, &editor).await;
        let who = editor.local_peer_id();
        let group = owner.create_group_with_parents(vec![]).await.unwrap();
        if old_removal {
            owner
                .add_member_to_group(who, group, Power::Edit)
                .await
                .unwrap();
            owner.remove_member_from_group(who, group).await.unwrap();
        }
        let doc = owner
            .create_doc_with_parents(vec![group.into()])
            .await
            .unwrap();
        write(&owner, doc, "title", "base").await;
        owner.grant_doc_access(doc, who, Power::Edit).await.unwrap();
        assert_eq!(read(&editor, &doc, "title").await.as_deref(), Some("base"));
        super::until_power(&editor, who, doc, Some(Power::Edit)).await;
        write(&editor, doc, "edit", "seen").await;
        assert_eq!(read(&owner, &doc, "edit").await.as_deref(), Some("seen"));
        write(&owner, doc, "reply", "acknowledged").await;
        let last = super::heads(&owner, doc)
            .await
            .into_iter()
            .map(|h| h.0)
            .collect();
        owner.revoke_doc_access(doc, who).await.unwrap();
        let cuts = retained_heads(&owner, doc).await;
        assert!(
            cuts.contains(&Some(last)),
            "the new revocation retains the reply"
        );
        assert_eq!(
            cuts.contains(&None),
            old_removal,
            "only the older removal is silent"
        );
        // A fresh local hydration sees the signed certificate set; no peer or sleep is needed.
        owner.restart().await;
        assert_eq!(peek(&owner, doc, "title").await.as_deref(), Some("base"));
        views.push((
            peek(&owner, doc, "edit").await,
            peek(&owner, doc, "reply").await,
        ));
        owner.shutdown().await;
        editor.shutdown().await;
    }
    assert_eq!(views[0], (Some("seen".into()), Some("acknowledged".into())));
    assert_eq!(
        views[1], views[0],
        "only the group removal predating the document differed"
    );
}
