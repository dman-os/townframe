//! test2's `capability.rs`, as behaviours (see the coverage ledger for the mapping): what a
//! member of a document may do with the standing it holds, and what it may not. Positive
//! cases are the ways standing is passed on (a chain of groups, a document as a member of
//! another) and changed (downgrade, two paths, regrant); adversarial cases are a member that
//! asks for more than it holds, which must be refused, leave the keyhive exactly as it was, and
//! leave everyone's standing as it was. Every positive case is observed through the content a
//! peer reads, not only through the keyhive's own answer.
//!
//! Where the old tests drove a round to stand between two states, these use
//! [`BigHive::sync_keyhive_with_peer`](crate::BigHive::sync_keyhive_with_peer) and
//! [`Wire`], which cuts the transport so that two nodes are really apart.

use std::collections::BTreeSet;

use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::Wire;
use super::heads;
use super::peek;
use super::shared;
use super::try_write;
use super::until_converged;
use super::until_power;
use super::write;
use crate::SyncDocReceipt;
use crate::coordinator::PlanError;
use crate::keyhive_driver::MembershipError;

/// The events `node`'s keyhive would send each of `agents`: the keyhive state as far as a peer can
/// tell, which a refused operation must leave exactly as it was.
async fn keyhive_state(node: &Node, agents: &[Identifier]) -> Vec<BTreeSet<[u8; 32]>> {
    let mut state = Vec::new();
    for agent in agents {
        state.push(node.keyhive_events_for(*agent).await);
    }
    state
}

/// An editor downgraded to reader (a revocation and a grant of `Read`) keeps what it read and
/// what it wrote, and still holds the owner's work, which the owner's own pull of it (a
/// keyhive round and then a document round, whose receipt says the Document applied what the
/// round brought) leaves as it was.
///
/// That the downgraded editor's *next* write never reaches the owner (old
/// `tier6_downgrade_edit_to_read`) is
/// [`a_downgraded_editors_next_write_never_reaches_the_owner`]: the node refuses it itself.
#[tokio::test]
async fn a_downgraded_editor_keeps_the_past_and_the_owner_keeps_its_own() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "downgrade-base").await;
    write(&b, doc, "phase", "editor-writes").await;
    assert_eq!(
        read(&a, &doc, "phase").await.as_deref(),
        Some("editor-writes")
    );

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await,
        Some(Power::Read),
        "downgraded, not editor any more"
    );
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("downgrade-base")
    );
    assert_eq!(
        read(&b, &doc, "phase").await.as_deref(),
        Some("editor-writes")
    );

    a.node()
        .sync_keyhive_with_peer(b.local_peer_id())
        .await
        .unwrap();
    assert_eq!(
        a.node()
            .sync_doc_with_peer(doc, b.local_peer_id())
            .await
            .expect("a pulls from b"),
        SyncDocReceipt::Applied
    );
    assert_eq!(
        peek(&a, doc, "phase").await.as_deref(),
        Some("editor-writes")
    );
    assert_eq!(
        peek(&a, doc, "title").await.as_deref(),
        Some("downgrade-base")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// Access through a chain of groups (the document, a group that holds it, a group that is a
/// member of that group, and the user in the inner group) reaches the user: every link of the
/// chain holds the power, the owner's keyhive and the user's own say so, and the user reads what
/// was written before any of it existed.
#[tokio::test]
async fn access_through_a_chain_of_groups_reaches_the_member_and_every_link() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "deep-chain").await;

    let g1 = a.create_group_with_parents(vec![]).await.unwrap();
    let g2 = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, g1.into(), Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(g2.into(), g1, Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(b.local_peer_id(), g2, Power::Read)
        .await
        .unwrap();

    let resource = Identifier::from(doc);
    for (who, name) in [
        (b.local_peer_id(), "the user"),
        (Identifier::from(g1), "the outer group"),
        (Identifier::from(g2), "the inner group"),
    ] {
        assert_eq!(
            a.agent_access_on(who, resource).await,
            Some(Power::Read),
            "{name} reads the document through the chain"
        );
    }
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("deep-chain"));
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A document granted power over another is a member of it, and the power chains: document C is
/// a member of document B, which is a member of document A, so C holds `Read` over A. The
/// owner's keyhive answers for every hop, and the content of A is intact.
#[tokio::test]
async fn documents_as_members_pass_power_on_through_a_chain_of_documents() {
    let a = Node::open(1).await;
    let doc_a = a.create_doc().await.unwrap();
    write(&a, doc_a, "title", "doc-a-content").await;
    let doc_b = a.create_doc().await.unwrap();
    let doc_c = a.create_doc().await.unwrap();

    a.grant_doc_access(doc_a, doc_b.into(), Power::Read)
        .await
        .expect("document B is granted Read over document A");
    assert_eq!(
        a.agent_access_on(doc_b.into(), doc_a.into()).await,
        Some(Power::Read)
    );
    a.grant_doc_access(doc_b, doc_c.into(), Power::Read)
        .await
        .expect("document C is granted Read over document B");
    assert_eq!(
        a.agent_access_on(doc_c.into(), doc_b.into()).await,
        Some(Power::Read)
    );
    assert_eq!(
        a.agent_access_on(doc_c.into(), doc_a.into()).await,
        Some(Power::Read),
        "C reads A through B"
    );
    assert_eq!(
        a.agent_access_on(doc_a.into(), doc_c.into()).await,
        None,
        "the power does not run backwards"
    );
    assert_eq!(
        peek(&a, doc_a, "title").await.as_deref(),
        Some("doc-a-content")
    );
    a.shutdown().await;
}

/// A group that governs a document before it has any member, and a member added after the
/// keyhive has carried the group and the document to the peer: the member reads the document,
/// history included. Between the two rounds the peer knows the group and holds no power.
#[tokio::test]
async fn a_member_added_to_a_group_the_peer_already_knows_reads_the_document() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    let doc = a.create_doc_with_parents(vec![group.into()]).await.unwrap();
    write(&a, doc, "title", "delegate-before-define").await;
    a.grant_doc_access(doc, group.into(), Power::Read)
        .await
        .unwrap();

    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), doc.into()).await,
        None,
        "the group is known and has no member: b holds nothing yet"
    );

    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a again");
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read)
    );
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("delegate-before-define")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A reader holds three nodes' worth of standing: the owner, a reader, and a third node that
/// holds nothing. The reader's attempts to give the third node more than it holds, and to take
/// a member's standing away, are refused by keyhive, leave the keyhive exactly as it was
/// (every event each peer would be sent), and leave everyone's standing as it was.
#[tokio::test]
async fn a_reader_cannot_grant_or_revoke_what_it_does_not_hold() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&a, &c).await;
    let doc = shared(&a, &b, Power::Read, "escalation").await;
    // the reader learns the third node and its own power
    introduce(&b, &c).await;
    let everyone = [a.local_peer_id(), b.local_peer_id(), c.local_peer_id()];
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    let before = keyhive_state(&b, &everyone).await;

    let escalation = b
        .grant_doc_access(doc, c.local_peer_id(), Power::Edit)
        .await;
    assert_eq!(
        escalation,
        Err(MembershipError::Refused),
        "a reader cannot give Edit"
    );
    let revoking_the_owner = b.revoke_doc_access(doc, a.local_peer_id()).await;
    assert_eq!(
        revoking_the_owner,
        Err(MembershipError::Refused),
        "a reader cannot take the owner's standing away"
    );
    assert_eq!(
        keyhive_state(&b, &everyone).await,
        before,
        "a refused operation leaves nothing behind"
    );

    let resource = Identifier::from(doc);
    assert_eq!(a.agent_access_on(c.local_peer_id(), resource).await, None);
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), resource).await,
        Some(Power::Read)
    );
    assert_eq!(
        b.agent_access_on(a.local_peer_id(), resource).await,
        a.agent_access_on(a.local_peer_id(), resource).await,
        "the owner still holds what it held, in the reader's view too"
    );
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// One reader cannot revoke another: the refusal leaves the keyhive as it was, and both readers
/// still hold `Read` in the owner's keyhive and read the document.
#[tokio::test]
async fn a_reader_cannot_revoke_another_reader() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&a, &c).await;
    let doc = shared(&a, &b, Power::Read, "unauth-revoke").await;
    a.grant_doc_access(doc, c.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(
        read(&c, &doc, "title").await.as_deref(),
        Some("unauth-revoke")
    );
    until_power(&b, c.local_peer_id(), doc, Some(Power::Read)).await;
    // The standing projection can report Read while b is still receiving the owner's grant
    // chain for c. Snapshot only once b holds everything the owner holds for c, or legit
    // sync lands between the two snapshots and looks like the refused revoke wrote something.
    until(
        "b holds the owner's whole grant chain for c",
        async || {
            a.keyhive_events_for(c.local_peer_id())
                .await
                .is_subset(&b.keyhive_events_for(c.local_peer_id()).await)
        },
    )
    .await;
    let everyone = [a.local_peer_id(), b.local_peer_id(), c.local_peer_id()];
    let before = keyhive_state(&b, &everyone).await;

    assert_eq!(
        b.revoke_doc_access(doc, c.local_peer_id()).await,
        Err(MembershipError::Refused)
    );
    assert_eq!(keyhive_state(&b, &everyone).await, before);
    for reader in [&b, &c] {
        assert_eq!(
            a.agent_access_on(reader.local_peer_id(), doc.into()).await,
            Some(Power::Read)
        );
    }
    assert_eq!(
        read(&c, &doc, "title").await.as_deref(),
        Some("unauth-revoke")
    );
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// Granting the same power twice changes no one's standing and the reader still reads: the
/// second grant adds nothing the peer lacks once it is told of it (the set of events a peer is
/// sent only grows), and the owner's keyhive and the reader's agree.
#[tokio::test]
async fn granting_the_same_power_twice_changes_no_standing() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "dup-grant").await;
    let first = a.keyhive_events_for(b.local_peer_id()).await;

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a second grant is no error");
    let second = a.keyhive_events_for(b.local_peer_id()).await;
    assert!(first.is_subset(&second), "nothing was taken back");
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    assert!(second.is_subset(&b.keyhive_events_for(b.local_peer_id()).await));

    for node in [&a, &b] {
        assert_eq!(
            node.agent_access_on(b.local_peer_id(), doc.into()).await,
            Some(Power::Read)
        );
    }
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("dup-grant"));
    a.shutdown().await;
    b.shutdown().await;
}

/// Revoking an editor takes nothing already written away: the owner still reads what the editor
/// wrote before the revocation, from its own storage and with no connection, and so does the
/// editor's own tree (what is in it stays; what the hive lets it read is the revocation tests').
#[tokio::test]
async fn a_revocation_does_not_take_back_what_the_editor_wrote_before_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "pre-revoke-content").await;
    write(&b, doc, "phase", "pre-revoke").await;
    assert_eq!(read(&a, &doc, "phase").await.as_deref(), Some("pre-revoke"));
    let editor_tree = heads(&b, doc).await;

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    until_power(&b, b.local_peer_id(), doc, None).await;

    assert_eq!(
        peek(&a, doc, "phase").await.as_deref(),
        Some("pre-revoke"),
        "the owner still reads the editor's earlier content"
    );
    assert_eq!(
        peek(&a, doc, "title").await.as_deref(),
        Some("pre-revoke-content")
    );
    assert_eq!(
        heads(&a, doc).await,
        editor_tree,
        "the history the editor made is the owner's"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A revoked editor cannot write: the hive refuses it, and after the owner pulls (the receipt
/// says the Document applied what the pull brought) the owner shows nothing of it.
#[tokio::test]
async fn a_revoked_editors_refused_write_is_never_seen_by_the_owner() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "stale-proof").await;
    write(&b, doc, "phase", "before-revoke").await;
    assert_eq!(
        read(&a, &doc, "phase").await.as_deref(),
        Some("before-revoke")
    );

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    until_power(&b, b.local_peer_id(), doc, None).await;
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), doc.into()).await,
        None,
        "the revoked user has no effective access"
    );
    try_write(&b, doc, "status", "post-revoke-write")
        .await
        .expect_err("the hive refuses the write");

    // the owner pulls from no one it has revoked: its own policy refuses, before asking
    let refusal = a
        .node()
        .sync_doc_with_peer(doc, b.local_peer_id())
        .await
        .expect_err("a does not pull from a peer it revoked");
    assert!(
        matches!(refusal, crate::SyncDocError::Policy { .. }),
        "{refusal:?}"
    );
    assert_eq!(peek(&a, doc, "status").await, None);
    a.shutdown().await;
    b.shutdown().await;
}

/// A user with two paths to a document (a direct grant and a group) keeps access when one path
/// is revoked and loses it when the last is: through the keyhive, and through the content, which
/// the user reads while a path stands and which the owner stops sending when none does.
#[tokio::test]
async fn revoking_one_of_two_paths_leaves_the_other_and_revoking_both_ends_access() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "two-path").await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    a.grant_doc_access(doc, group.into(), Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("two-path"));

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read),
        "the group path stands"
    );
    // the group path stands, so b is still sent what the owner writes next
    write(&a, doc, "next", "still-read").await;
    assert_eq!(read(&b, &doc, "next").await.as_deref(), Some("still-read"));
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read)
    );

    a.revoke_doc_access(doc, group.into()).await.unwrap();
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        None,
        "no path stands"
    );
    until_power(&b, b.local_peer_id(), doc, None).await;
    let held = b.doc_head_state(&doc).await.unwrap().tree_rev;
    write(&a, doc, "last", "never-sent").await;
    assert_eq!(
        b.node()
            .sync_doc_with_peer(doc, a.local_peer_id())
            .await
            .map(|_| ())
            .map_err(|error| matches!(
                error,
                crate::SyncDocError::Unauthorized | crate::SyncDocError::Policy { .. }
            )),
        Err(true),
        "the owner refuses a pull of a document b holds no path to"
    );
    assert_eq!(b.doc_head_state(&doc).await.unwrap().tree_rev, held);
    a.shutdown().await;
    b.shutdown().await;
}

/// An editor revoked and then granted `Edit` again is an editor again, in a new epoch: what it
/// wrote before reads, what it writes after the regrant reaches the owner, and the owner's
/// keyhive reports `Edit` again.
#[tokio::test]
async fn a_regranted_editor_writes_again_and_what_it_wrote_before_still_reads() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "epoch-1").await;
    write(&b, doc, "note", "pre-revoke").await;
    assert_eq!(read(&a, &doc, "note").await.as_deref(), Some("pre-revoke"));

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    assert_eq!(a.agent_access_on(b.local_peer_id(), doc.into()).await, None);
    until_power(&b, b.local_peer_id(), doc, None).await;

    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Edit)).await;
    assert_eq!(read(&b, &doc, "note").await.as_deref(), Some("pre-revoke"));
    write(&b, doc, "phase", "epoch-2").await;
    assert_eq!(read(&a, &doc, "phase").await.as_deref(), Some("epoch-2"));
    assert_eq!(
        peek(&a, doc, "note").await.as_deref(),
        Some("pre-revoke"),
        "the earlier note is still there"
    );
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Edit)
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// An owner grants an editor `Edit` and an observer `Read`; the editor is apart from the owner
/// when the owner revokes it, so its view is stale. The observer is told by one side first and by
/// the other second, and every order ends with all three agreeing that the editor holds nothing:
/// the observer hears the grant from the editor's side (and holds the stale `Edit`) before it
/// hears the revocation from the owner, or the revocation first.
async fn grant_and_revocation_meet(owner_tells_first: bool) {
    let (owner, alice, observer) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    let mut owner_alice = Wire::open(&owner, &alice).await;
    introduce(&owner, &observer).await;
    introduce(&alice, &observer).await;
    let doc = owner.create_doc().await.unwrap();
    owner
        .grant_doc_access(doc, alice.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    owner
        .grant_doc_access(doc, observer.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&alice, observer.local_peer_id(), doc, Some(Power::Read)).await;
    until_power(&alice, alice.local_peer_id(), doc, Some(Power::Edit)).await;

    owner_alice.cut().await;
    owner
        .revoke_doc_access(doc, alice.local_peer_id())
        .await
        .unwrap();
    let alice_id = alice.local_peer_id();

    let _wires = if owner_tells_first {
        let from_owner = Wire::open(&owner, &observer).await;
        until_power(&observer, alice_id, doc, None).await;
        (from_owner, Wire::open(&alice, &observer).await)
    } else {
        let from_alice = Wire::open(&alice, &observer).await;
        until_power(&observer, alice_id, doc, Some(Power::Edit)).await;
        (Wire::open(&owner, &observer).await, from_alice)
    };
    for node in [&owner, &alice, &observer] {
        until_power(node, alice_id, doc, None).await;
    }
    owner.shutdown().await;
    alice.shutdown().await;
    observer.shutdown().await;
}

#[tokio::test]
async fn a_revocation_the_observer_hears_after_the_grant_converges() {
    grant_and_revocation_meet(false).await;
}

#[tokio::test]
async fn a_revocation_the_observer_hears_before_the_grant_converges() {
    grant_and_revocation_meet(true).await;
}

/// An offline editor's write, made while it still held `Edit` and before the owner's revocation
/// reached it, is **not** admitted by the owner afterwards: the owner pulls from no peer it holds
/// no standing for, so its own policy refuses the pull and the write stays on the editor (old
/// `tier6_offline_stale_write_after_revoke`, which pinned "current-access policy must not admit
/// the offline write"). What was synced before the partition stays. The old ignored counterpart,
/// `tier6_concurrent_offline_write_survives_revoke`, wants such a write admitted and is not met
/// either: it needs causal authorization of what a revoked member wrote concurrently.
#[tokio::test]
async fn an_offline_editors_write_after_its_revocation_is_not_admitted() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "offline-stale").await;
    wire.cut().await;
    write(&b, doc, "stale", "offline-write").await;
    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    wire.heal().await;
    until_power(&b, b.local_peer_id(), doc, None).await;

    let refusal = a
        .node()
        .sync_doc_with_peer(doc, b.local_peer_id())
        .await
        .expect_err("a does not pull from a peer it revoked");
    assert!(
        matches!(refusal, crate::SyncDocError::Policy { .. }),
        "{refusal:?}"
    );
    assert_eq!(peek(&a, doc, "stale").await, None);
    assert_eq!(
        peek(&a, doc, "title").await.as_deref(),
        Some("offline-stale")
    );
    wire.cut().await;
    a.shutdown().await;
    b.shutdown().await;
}

/// An editor writes `valid` (synced), goes offline and writes `stale` while it still holds
/// `Edit`, and the owner downgrades it to `Read` before they meet: the owner **withholds**
/// `stale`. The downgrade's revocation retains the heads the owner had applied (`valid`), and a
/// change by the revoked editor that does not precede them came after the revocation as far as
/// the revoker can tell: `stale` was written offline and unseen by the owner, which Keyline
/// cannot tell from a backdated or a post-revocation write (`threat_model.md`, T5). **The
/// whiteout is Keyline's semantics, not a choice of big_hive's** (ADR 070, decision 4): the
/// revoker is powerful, and the price of being conservative is that an admin's downgrade also
/// takes the writes it had not seen. This replaces the earlier pin, which admitted `stale`
/// because its author had held `Edit` (ADR 070's first rule, before the watermark was
/// enforced), and agrees with the old `tier6_offline_downgrade_stale_write_rejected` on the
/// outcome. The write is stored and relayed everywhere, never dropped: only what a replica
/// applies is cut, and the editor's own replica cuts it too (a rebuild from its storage once its
/// keyhive learns of the downgrade), so the two converge. The editor still reads everything
/// else.
#[tokio::test]
async fn an_offline_write_made_under_edit_is_withheld_by_a_downgrade_that_arrives_after_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "offline-downgrade").await;
    write(&b, doc, "valid", "pre-downgrade").await;
    assert_eq!(
        read(&a, &doc, "valid").await.as_deref(),
        Some("pre-downgrade")
    );
    wire.cut().await;
    write(&b, doc, "stale", "offline-write").await;
    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    wire.heal().await;
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;

    a.node()
        .sync_keyhive_with_peer(b.local_peer_id())
        .await
        .expect("a reconciles keyhive with b");
    assert_eq!(
        a.node()
            .sync_doc_with_peer(doc, b.local_peer_id())
            .await
            .expect("a pulls from b"),
        SyncDocReceipt::Applied
    );
    assert_eq!(
        peek(&a, doc, "stale").await,
        None,
        "the write is outside the downgrade's watermark"
    );
    assert_eq!(
        peek(&a, doc, "valid").await.as_deref(),
        Some("pre-downgrade")
    );
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("offline-downgrade")
    );
    assert_eq!(
        read(&b, &doc, "valid").await.as_deref(),
        Some("pre-downgrade")
    );
    until("the editor's own replica withholds it too", async || {
        peek(&b, doc, "stale").await.is_none()
    })
    .await;
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// The downgrade need not cut the editor off: the owner takes away the `Edit` that a group carried
/// and leaves a direct `Read` in place. ADR 070 decision 5 calls the author revoked all the same,
/// so a write it made offline before the removal (and that the owner had not seen) is withheld by
/// the owner and, once its keyhive learns of the removal, by the editor's own replica.
///
/// This is the route the four-editor stress run exercised, and it read differently from
/// [`an_offline_write_made_under_edit_is_withheld_by_a_downgrade_that_arrives_after_it`] in a way
/// that matters: the editor still holds a power, so "revoked" cannot be `agent_access_on(..) ==
/// None`. The stress model only withheld a writer that had lost *all* its power, and without this
/// test its opinion of the group route was the only one on record.
#[tokio::test]
async fn an_offline_write_under_a_groups_edit_is_withheld_when_the_group_drops_the_editor_to_read()
{
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let group = a
        .create_group_with_parents(vec![])
        .await
        .expect("the owner founds a group");
    let doc = a
        .create_doc_with_parents(vec![group.into()])
        .await
        .expect("a document the group governs");
    let b_id = b.local_peer_id();
    a.add_member_to_group(b_id, group, Power::Edit)
        .await
        .expect("the editor joins the group as an editor");
    a.grant_doc_access(doc, b_id, Power::Read)
        .await
        .expect("a direct read that survives the editor leaving the group");
    until_power(&b, b_id, doc, Some(Power::Edit)).await;
    write(&a, doc, "title", "group-downgrade").await;
    write(&b, doc, "valid", "pre-downgrade").await;
    assert_eq!(
        read(&a, &doc, "valid").await.as_deref(),
        Some("pre-downgrade"),
        "the write is inside the watermark the removal will carry"
    );

    wire.cut().await;
    write(&b, doc, "stale", "offline-write").await;
    a.remove_member_from_group(b_id, group)
        .await
        .expect("the editor leaves the group, keeping the direct read");
    wire.heal().await;
    until_power(&b, b_id, doc, Some(Power::Read)).await;
    assert!(
        b.agent_access_on(b_id, Identifier::from(doc))
            .await
            .is_some(),
        "still a reader: this is a downgrade, not a cut-off"
    );

    a.node()
        .sync_keyhive_with_peer(b_id)
        .await
        .expect("a reconciles keyhive with b");
    assert_eq!(
        a.node()
            .sync_doc_with_peer(doc, b_id)
            .await
            .expect("a pulls from b"),
        SyncDocReceipt::Applied
    );
    assert_eq!(
        peek(&a, doc, "stale").await,
        None,
        "the write is outside the removal's watermark"
    );
    assert_eq!(
        peek(&a, doc, "valid").await.as_deref(),
        Some("pre-downgrade")
    );
    until("the editor's own replica withholds it too", async || {
        peek(&b, doc, "stale").await.is_none()
    })
    .await;
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// old `tier6_downgrade_edit_to_read`: "post-downgrade write must not propagate to the owner".
/// The editor writes after it has learned of its downgrade, **with its node's local refusal
/// lifted** (old `big_repo` refused it there, `has_doc_write_access` in
/// `runtime2/doc_worker.rs`, and that was its only check: no author filter on remote commits).
/// This is the remote half: whatever reaches the owner's tree is not applied, because the revoked
/// editor's change does not precede the heads the downgrade retained.
#[tokio::test]
async fn a_downgraded_editors_next_write_never_reaches_the_owner_even_bypassing_the_local_refusal()
{
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "downgrade-base").await;
    write(&b, doc, "phase", "editor-writes").await;
    until_converged(&[&a, &b], doc).await;
    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    b.write_regardless_of_standing();
    write(&b, doc, "status", "downgraded-try-write").await;
    a.node()
        .sync_keyhive_with_peer(b.local_peer_id())
        .await
        .unwrap();
    assert_eq!(
        a.node()
            .sync_doc_with_peer(doc, b.local_peer_id())
            .await
            .unwrap(),
        SyncDocReceipt::Applied
    );
    assert_eq!(peek(&a, doc, "status").await, None);
    assert_eq!(
        peek(&a, doc, "phase").await.as_deref(),
        Some("editor-writes"),
        "what the editor wrote before the downgrade stands"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A reader that learns a group's membership before it has the document's content, and the
/// owner then writes more: the reader reads all of it, the content from before it was a member
/// and from after.
#[tokio::test]
async fn a_group_member_that_learned_the_membership_first_reads_all_the_history() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "pregrant", "before").await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, group.into(), Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    link(&a, &b).await;
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    assert_eq!(
        b.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read),
        "b holds the standing from the keyhive alone"
    );

    write(&a, doc, "postgrant", "after").await;
    assert_eq!(read(&b, &doc, "postgrant").await.as_deref(), Some("after"));
    assert_eq!(read(&b, &doc, "pregrant").await.as_deref(), Some("before"));
    assert_eq!(heads(&a, doc).await, heads(&b, doc).await);
    a.shutdown().await;
    b.shutdown().await;
}

/// A reader that holds `Read` through a chain of groups cannot escalate: its grant of `Edit`
/// to a third node is refused, a revocation it attempts changes nothing, the owner's view of
/// the reader is still `Read` and of the third node nothing, and the owner operates as before
/// (its next grant adds events).
#[tokio::test]
async fn a_reader_through_nested_groups_cannot_escalate() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&a, &c).await;
    link(&b, &c).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "no-escalation").await;
    let g1 = a.create_group_with_parents(vec![]).await.unwrap();
    let g2 = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, g1.into(), Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(g2.into(), g1, Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(b.local_peer_id(), g2, Power::Read)
        .await
        .unwrap();
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("no-escalation")
    );
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read)
    );

    assert_eq!(
        b.grant_doc_access(doc, c.local_peer_id(), Power::Edit)
            .await,
        Err(MembershipError::Refused)
    );
    assert_eq!(
        b.revoke_doc_access(doc, c.local_peer_id()).await,
        Err(MembershipError::Refused),
        "a reader's revocation of someone it never granted is refused too"
    );
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read)
    );
    assert_eq!(a.agent_access_on(c.local_peer_id(), doc.into()).await, None);

    let before = a.keyhive_events_for(c.local_peer_id()).await;
    a.grant_doc_access(doc, c.local_peer_id(), Power::Read)
        .await
        .expect("the owner operates as before");
    assert!(
        !a.keyhive_events_for(c.local_peer_id())
            .await
            .is_subset(&before),
        "the owner's grant adds events"
    );
    assert_eq!(
        read(&c, &doc, "title").await.as_deref(),
        Some("no-escalation")
    );
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// Two editors grant a third different powers over one document, `Edit` from one and `Read`
/// from the other: the third holds the strongest, `Edit`, in its own keyhive and in the owner's,
/// and reads the document.
#[tokio::test]
async fn conflicting_grants_through_different_peers_leave_the_strongest() {
    let (owner, alice, bob, charlie) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
        Node::open(4).await,
    );
    for (x, y) in [
        (&owner, &alice),
        (&owner, &bob),
        (&owner, &charlie),
        (&alice, &charlie),
        (&bob, &charlie),
    ] {
        link(x, y).await;
    }
    introduce(&alice, &bob).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "title", "conflict-test").await;
    for editor in [&alice, &bob] {
        owner
            .grant_doc_access(doc, editor.local_peer_id(), Power::Edit)
            .await
            .unwrap();
    }
    for editor in [&alice, &bob] {
        until_power(editor, editor.local_peer_id(), doc, Some(Power::Edit)).await;
    }

    alice
        .grant_doc_access(doc, charlie.local_peer_id(), Power::Edit)
        .await
        .expect("alice grants Edit");
    bob.grant_doc_access(doc, charlie.local_peer_id(), Power::Read)
        .await
        .expect("bob grants Read");
    for node in [&owner, &charlie] {
        until_power(node, charlie.local_peer_id(), doc, Some(Power::Edit)).await;
    }
    assert_eq!(
        read(&charlie, &doc, "title").await.as_deref(),
        Some("conflict-test")
    );
    until("the editors' views agree", async || {
        alice
            .agent_access_on(charlie.local_peer_id(), doc.into())
            .await
            == Some(Power::Edit)
            && bob
                .agent_access_on(charlie.local_peer_id(), doc.into())
                .await
                == Some(Power::Edit)
    })
    .await;
    owner.shutdown().await;
    alice.shutdown().await;
    bob.shutdown().await;
    charlie.shutdown().await;
}

/// old `tier6_downgrade_edit_to_read`: "post-downgrade write must not propagate to the owner".
/// The downgraded editor's next write is refused where it is made (see
/// [`a_node_that_holds_only_read_refuses_a_new_local_write`]), so there is nothing to propagate
/// and the owner pulls what is there and shows nothing of it. (A change authored regardless, by
/// an author that once held `Edit`, is the remote half:
/// [`a_downgraded_editors_next_write_never_reaches_the_owner_even_bypassing_the_local_refusal`].)
#[tokio::test]
async fn a_downgraded_editors_next_write_never_reaches_the_owner() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "downgrade-base").await;
    write(&b, doc, "phase", "editor-writes").await;
    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    let outcome = try_write(&b, doc, "status", "downgraded-try-write").await;
    assert!(
        matches!(outcome, Err(PlanError::Denied { .. })),
        "{outcome:?}"
    );
    a.node()
        .sync_keyhive_with_peer(b.local_peer_id())
        .await
        .unwrap();
    assert_eq!(
        a.node()
            .sync_doc_with_peer(doc, b.local_peer_id())
            .await
            .unwrap(),
        SyncDocReceipt::Applied
    );
    assert_eq!(peek(&a, doc, "status").await, None);
    a.shutdown().await;
    b.shutdown().await;
}

/// old `tier6_offline_downgrade_stale_write_rejected` (last step): "a node that has observed Read
/// access must reject a new local write before persisting it" (old `big_repo`:
/// `has_doc_write_access`, "local access is not writable"). The refusal is
/// [`PlanError::Denied`] and stores nothing, for a reader the node has observed being downgraded
/// and for one that was only ever a reader or a relay.
#[tokio::test]
async fn a_node_that_holds_only_read_refuses_a_new_local_write() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "downgrade-base").await;
    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    let kept = b.doc_head_state(&doc).await.unwrap();
    let outcome = try_write(&b, doc, "attempt", "post-downgrade").await;
    assert!(
        matches!(outcome, Err(PlanError::Denied { .. })),
        "{outcome:?}"
    );
    let after = b.doc_head_state(&doc).await.unwrap();
    assert_eq!(
        (after.tree_rev, after.loose_commits, after.fragments),
        (kept.tree_rev, kept.loose_commits, kept.fragments),
        "nothing stored"
    );
    assert_eq!(peek(&b, doc, "attempt").await, None);
    a.shutdown().await;
    b.shutdown().await;
}

/// A node that holds `Relay` (it may carry the ciphertext and cannot read it) or `Read` over a
/// document is refused a local write the same way, and an `Edit` holder's write lands.
#[tokio::test]
async fn a_relay_and_a_reader_are_refused_a_local_write_and_an_editor_is_not() {
    for (power, may_write) in [
        (Power::Relay, false),
        (Power::Read, false),
        (Power::Edit, true),
    ] {
        let (a, b) = (Node::open(1).await, Node::open(2).await);
        link(&a, &b).await;
        let doc = a.create_doc().await.unwrap();
        write(&a, doc, "title", "held").await;
        a.grant_doc_access(doc, b.local_peer_id(), power)
            .await
            .unwrap();
        until(
            &format!("b holds the document of its {power:?}"),
            async || {
                b.doc_head_state(&doc)
                    .await
                    .is_some_and(|state| state.tree_rev > 0)
            },
        )
        .await;
        let outcome = try_write(&b, doc, "from-b", "value").await;
        if may_write {
            outcome.expect("an editor writes");
        } else {
            assert!(
                matches!(outcome, Err(PlanError::Denied { .. })),
                "{power:?}: {outcome:?}"
            );
        }
        a.shutdown().await;
        b.shutdown().await;
    }
}
