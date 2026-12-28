//! A plan that changes who holds what ([`Plan::memberships`]): a whole role rotation commits with
//! the plan's document writes in one transaction, or none of it does, and the plan's writes are
//! encrypted under the epoch the rotation produced.

use std::sync::Arc;

use automerge::ROOT;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use crate::BigDocHandle;
use crate::BigHive;
use crate::CreateError;
use crate::DocEdit;
use crate::MembershipBatch;
use crate::NewDoc;
use crate::OpenOptions;
use crate::Plan;
use crate::Roots;
use crate::coordinator::PlanError;
use crate::tests::hub_keyhive::Db;
use crate::tests::multi_individual::hive_of;
use crate::tests::multi_individual::introduce;
use crate::tests::multi_individual::read;
use crate::tests::nodes::until;

async fn open(hive: &Arc<BigHive<Db>>, doc: DocumentId) -> BigDocHandle<Db> {
    hive.get_doc(&doc, OpenOptions::default())
        .await
        .expect("the hive runs")
}

fn put(key: &'static str, value: &'static str) -> DocEdit<()> {
    DocEdit::plain(move |tx| tx.put(ROOT, key, value))
}

/// A hive of `a` (the rotator) and `others`, which `a` has taken the cards of, with a document
/// `a` founded and an old role `a` made, whose members are `members`, holding the document at
/// `Edit`.
async fn scene(
    others: &[u8],
    members: &[usize],
) -> (Arc<BigHive<Db>>, Vec<IndividualId>, DocumentId, GroupId) {
    let seeds: Vec<u8> = std::iter::once(1).chain(others.iter().copied()).collect();
    let (hive, who) = hive_of(&seeds).await;
    for other in &who[1..] {
        introduce(&hive, who[0], *other).await;
    }
    let doc = hive.create_doc(who[0], NewDoc::default()).await.unwrap();
    let old = hive
        .create_group_with_parents(who[0], vec![])
        .await
        .unwrap();
    for member in members {
        hive.add_member_to_group(who[0], who[*member].into(), old, Power::Edit)
            .await
            .unwrap();
    }
    hive.grant_doc_access(who[0], doc, old.into(), Power::Edit)
        .await
        .unwrap();
    (hive, who, doc, old)
}

/// A role is minted, granted the document, given a new roster and the old role's grant revoked,
/// in one plan with an edit of the document. The rotation is all there: the new roster holds the
/// document, the member it dropped holds nothing, and the edit is read (the hive's individuals
/// share one machine of the document, so what one of them stands over it reads, whoever was
/// dropped: toward remotes the dropped member's key stops opening what the rotation wrote).
#[tokio::test]
async fn a_rotation_plan_commits_the_role_the_grants_the_roster_and_the_edit_together() {
    // a rotates; b and c are the old roster; b and d the new one
    let (hive, who, doc, old) = scene(&[2, 3, 4], &[1, 2]).await;
    let [a, b, c, d] = [who[0], who[1], who[2], who[3]];
    let ha = open(&hive, doc).await;
    ha.edit(a, put("k", "before")).await.unwrap();
    until("the hive reads the first write", async || {
        read(&hive, doc, "k").await.as_deref() == Some("before")
    })
    .await;

    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]), None);
    batch.add(role, doc, Power::Edit);
    batch.add(b, role, Power::Edit);
    batch.add(d, role, Power::Edit);
    batch.revoke(old, doc, true);
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "rotated"));
    plan.memberships(a, batch);
    let out = hive.write_docs(plan).await.expect("the rotation commits");
    let role = out.group(role);

    let powers = |agent: IndividualId| {
        let hive = Arc::clone(&hive);
        async move { hive.agent_access_on(agent.into(), doc.into()).await }
    };
    assert!(powers(b).await.is_some_and(|power| power >= Power::Edit));
    assert!(powers(d).await.is_some_and(|power| power >= Power::Edit));
    assert_eq!(powers(c).await, None, "the dropped member holds nothing");
    let members = hive
        .members_of(&[Identifier::from(role)], crate::Reach::Direct)
        .await;
    assert_eq!(
        members[&Identifier::from(role)].len(),
        3,
        "the new roster, and the rotator that founded the role"
    );

    assert_eq!(read(&hive, doc, "k").await.as_deref(), Some("rotated"));
    drop(ha);
    hive.shutdown().await;
}

/// Unlike a membership plan, an ordinary edit has no prefetched key material.
/// Looking up a sibling through the embedder must not nest a read snapshot.
#[tokio::test]
async fn an_ordinary_edit_adopts_sibling_keys_on_a_single_connection() {
    use crate::tests::hub_keyhive::TestEmbedder;
    use crate::tests::nodes::Node;

    let embedder = TestEmbedder::strict_with_db_keks().await;
    let [owner, writer] = [1, 2].map(|seed| embedder.individual(seed));
    let hive = BigHive::open(embedder, Node::config()).await;
    for who in [owner, writer] {
        hive.register_individual(who).await.unwrap();
    }
    introduce(&hive, owner, writer).await;
    let doc = hive.create_doc(owner, NewDoc::default()).await.unwrap();
    hive.grant_doc_access(owner, doc, writer.into(), Power::Edit)
        .await
        .unwrap();
    let handle = open(&hive, doc).await;
    handle.edit(writer, put("first", "sibling")).await.unwrap();
    handle.edit(owner, put("next", "owner")).await.unwrap();
    assert_eq!(read(&hive, doc, "first").await.as_deref(), Some("sibling"));
    assert_eq!(read(&hive, doc, "next").await.as_deref(), Some("owner"));
    drop(handle);
    hive.shutdown().await;
}

/// A sibling's write is the plan's predecessor. The embedder resolves sibling KEKs through a
/// database snapshot, which must not be opened while the membership plan owns the writer.
#[tokio::test]
async fn a_membership_plan_adopts_sibling_keys_on_a_single_connection() {
    use crate::tests::hub_keyhive::TestEmbedder;
    use crate::tests::nodes::Node;

    let embedder = TestEmbedder::strict_with_db_keks().await;
    assert!(!embedder.database().supports_concurrent_readers());
    let [owner, writer, invited] = [1, 2, 3].map(|seed| embedder.individual(seed));
    let hive = BigHive::open(embedder, Node::config()).await;
    for who in [owner, writer, invited] {
        hive.register_individual(who).await.unwrap();
    }
    introduce(&hive, owner, writer).await;
    introduce(&hive, owner, invited).await;
    let doc = hive.create_doc(owner, NewDoc::default()).await.unwrap();
    hive.grant_doc_access(owner, doc, writer.into(), Power::Edit)
        .await
        .unwrap();
    let handle = open(&hive, doc).await;
    handle.edit(writer, put("k", "sibling")).await.unwrap();

    let mut batch = MembershipBatch::new();
    batch.add(invited, doc, Power::Read);
    let mut plan = Plan::new(&hive);
    plan.edit(&handle, owner, put("k", "admitted"));
    plan.memberships(owner, batch);
    hive.write_docs(plan)
        .await
        .expect("the plan seals and commits");
    assert_eq!(read(&hive, doc, "k").await.as_deref(), Some("admitted"));
    assert_eq!(
        hive.agent_access_on(invited.into(), doc.into()).await,
        Some(Power::Read)
    );
    drop(handle);
    hive.shutdown().await;
}

/// A stale decision must not run. A current decision sees even uncommitted grants, and can
/// refuse them. Neither refusal leaves the grant or the plan's edit behind.
#[tokio::test]
async fn membership_annotations_guard_and_roll_back_the_plan() {
    use crate::tests::nodes::Node;
    use crate::tests::nodes::introduce;

    let (a, b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let stale = a.certificate_version().await;
    let doc = a.create_doc().await.unwrap();
    let held = open(&a, doc).await;
    held.edit(a.me, put("k", "before")).await.unwrap();
    let current = a.certificate_version().await;
    let who = b.local_peer_id();
    let subject = Identifier::from(doc);
    let root = a.delegations_about(&[subject]).await[&subject][0];
    let decided = Arc::new(std::sync::OnceLock::new());
    for version in [stale, current] {
        let decided = Arc::clone(&decided);
        let mut batch = MembershipBatch::new();
        batch.add(b.me, doc, Power::Read);
        batch.annotate_at(version, move |after| {
            let decided = Arc::clone(&decided);
            Box::pin(async move {
                assert_eq!(version, current, "a stale decision must not run");
                assert_eq!(after.standing(subject, &[who]).await, [Some(Power::Read)]);
                assert_eq!(after.conveys(root.id).await, Some(Power::Admin));
                decided.set(version).unwrap();
                None
            })
        });
        let mut plan = Plan::new(&a);
        plan.edit(&held, a.me, put("k", "never"));
        plan.memberships(a.me, batch);
        assert_eq!(
            a.write_docs(plan).await.err(),
            Some(PlanError::Membership { at: 1 })
        );
        assert_eq!(a.standing(doc.into(), &[who]).await, [None]);
        assert_eq!(read(&a, doc, "k").await.as_deref(), Some("before"));
        assert_eq!(a.certificate_version().await, current);
    }
    assert_eq!(decided.get(), Some(&current));
    drop(held);
    a.shutdown().await;
    b.shutdown().await;
}

/// A relay is visible to another curator through ordinary keyhive sync. That curator, without
/// Read or Admin on the document, can reverse the exact judgment; reissuing it is fresh.
#[tokio::test]
async fn membership_annotations_sync_cross_curator_reversals_without_plaintext() {
    use std::collections::BTreeSet;
    use std::convert::Infallible;

    use crate::certificates::Annotation;
    use crate::tests::nodes::Node;
    use crate::tests::nodes::link;

    async fn annotate(
        node: &Node,
        annotation: Annotation,
    ) -> Result<(), PlanError<Infallible, Infallible>> {
        let version = node.certificate_version().await;
        let mut batch = MembershipBatch::new();
        batch.annotate_at(version, move |_| {
            Box::pin(std::future::ready(Some(vec![annotation])))
        });
        let mut plan = Plan::<Db>::new(node);
        plan.memberships(node.me, batch);
        node.write_docs(plan).await.map(drop)
    }

    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let other = a.create_group_with_parents(vec![]).await.unwrap();
    let doc = a
        .create_doc_from(NewDoc {
            roots: Some(vec![
                (a.me.into(), Power::Admin),
                (other.into(), Power::Relay),
            ]),
            ..NewDoc::default()
        })
        .await
        .unwrap();
    super::write(&a, doc, "k", "private").await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    a.add_member_to_group(b.local_peer_id(), group, Power::Edit)
        .await
        .unwrap();
    let subject = Identifier::from(doc);
    let audience = Identifier::from(group);
    let root = a
        .supplies_into(other.into())
        .await
        .into_iter()
        .find(|d| d.subject == subject)
        .unwrap();
    let edit = a
        .supplies_into(b.local_peer_id())
        .await
        .into_iter()
        .find(|d| d.subject == audience)
        .unwrap();
    for target in [root.id, edit.id] {
        assert_eq!(
            annotate(&a, Annotation::Reverse { target }).await,
            Err(PlanError::Membership { at: 0 })
        );
    }
    let relay = Annotation::Relay { subject, audience };
    annotate(&a, relay).await.unwrap();
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .unwrap();
    let supplies = b.supplies_into(audience).await;
    let first = supplies.iter().find(|d| d.subject == subject).unwrap();
    assert_eq!(
        (first.issuer, first.power),
        (a.local_peer_id(), Power::Relay)
    );
    assert_eq!(
        b.standing(subject, &[b.local_peer_id()]).await,
        [Some(Power::Relay)]
    );
    until("the other curator holds ciphertext", async || {
        b.doc_head_state(&doc)
            .await
            .is_some_and(|state| state.tree_rev > 0)
    })
    .await;
    assert!(matches!(
        b.get_doc(&doc).await.unwrap().read(|_| ()).await,
        Err(crate::document::Rejected::Unreadable)
    ));
    assert_eq!(super::peek(&a, doc, "k").await.as_deref(), Some("private"));
    annotate(&b, Annotation::Reverse { target: first.id })
        .await
        .unwrap();
    a.node()
        .sync_keyhive_with_peer(b.local_peer_id())
        .await
        .unwrap();
    assert_eq!(
        a.revocation_signers(subject, audience).await[&first.id],
        BTreeSet::from([b.local_peer_id()])
    );
    annotate(&a, relay).await.unwrap();
    let issued = a.certificate_version().await;
    annotate(&a, relay).await.unwrap();
    assert_eq!(
        a.certificate_version().await,
        issued,
        "repeating the live issuance is idempotent"
    );
    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .unwrap();
    assert!(matches!(
        b.get_doc(&doc).await.unwrap().read(|_| ()).await,
        Err(crate::document::Rejected::Unreadable)
    ));
    assert!(
        b.supplies_into(audience)
            .await
            .iter()
            .any(|d| d.subject == subject && d.id != first.id && d.power == Power::Relay)
    );
    assert_eq!(
        b.standing(subject, &[b.local_peer_id()]).await,
        [Some(Power::Relay)]
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A step keyhive refuses in the middle of the batch undoes the whole plan: no group, no grants,
/// no document write. The refusal names the step.
#[tokio::test]
async fn a_refused_step_in_the_middle_rolls_the_whole_plan_back() {
    let (hive, who, doc, _) = scene(&[2, 3], &[]).await;
    let [a, b, c] = [who[0], who[1], who[2]];
    let ha = open(&hive, doc).await;
    ha.edit(a, put("k", "before")).await.unwrap();

    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]), None); // step 0
    batch.add(role, doc, Power::Edit); // 1
    batch.add(b, role, Power::Edit); // 2
    // c holds nothing over the document: there is nothing to revoke
    batch.revoke(c, doc, true); // 3, refused
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "never"));
    plan.memberships(a, batch);
    let refused = hive.write_docs(plan).await.err().expect("the plan refuses");
    assert_eq!(refused, PlanError::Membership { at: 3 });

    assert_eq!(
        hive.agent_access_on(b.into(), doc.into()).await,
        None,
        "the role and its grants were rolled back with the plan"
    );
    assert_eq!(read(&hive, doc, "k").await.as_deref(), Some("before"));

    // the hive is as it was: the same plan without the bad step commits
    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]), None);
    batch.add(role, doc, Power::Edit);
    batch.add(b, role, Power::Edit);
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "after"));
    plan.memberships(a, batch);
    hive.write_docs(plan).await.expect("the plan commits");
    assert!(
        hive.agent_access_on(b.into(), doc.into())
            .await
            .is_some_and(|power| power >= Power::Edit)
    );
    drop(ha);
    hive.shutdown().await;
}

/// A batch plan founds its document too: the role, the document that names it, the grant and the
/// roster are one commit, and the founded document is written in it.
#[tokio::test]
async fn a_batch_plan_founds_a_document_beside_the_role_that_holds_it() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    let anchor = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let ha = open(&hive, anchor).await;

    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "v"));
    let born = plan.found(a, NewDoc::default()).unwrap();
    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]), None);
    batch.add(role, born, Power::Edit);
    batch.add(b, role, Power::Edit);
    plan.memberships(a, batch);
    hive.write_docs(plan).await.expect("the plan commits");

    assert!(hive.doc_ids().contains(&born));
    assert!(
        hive.agent_access_on(b.into(), born.into())
            .await
            .is_some_and(|power| power >= Power::Edit)
    );
    drop(ha);
    hive.shutdown().await;
}

/// A document founded with a role at `Edit` and the founder at `Edit`, and nobody at `Admin`: the
/// founder writes it and the role's members read it.
#[tokio::test]
async fn a_document_founded_with_explicit_edit_roots_is_written_by_the_founder_and_read_by_the_role()
 {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    let role = hive.create_group_with_parents(a, vec![]).await.unwrap();
    hive.add_member_to_group(a, b.into(), role, Power::Edit)
        .await
        .unwrap();

    let doc = hive
        .create_doc(
            a,
            NewDoc {
                roots: Some(vec![
                    (a.into(), Power::Edit),
                    (Identifier::from(role).into(), Power::Edit),
                ]),
                ..NewDoc::default()
            },
        )
        .await
        .expect("the founder is a root audience at Edit");
    let ha = open(&hive, doc).await;
    ha.edit(a, put("k", "by the founder")).await.unwrap();
    until("the role's member reads it", async || {
        read(&hive, doc, "k").await.as_deref() == Some("by the founder")
    })
    .await;
    let members = hive
        .members_of(&[Identifier::from(doc)], crate::Reach::Direct)
        .await;
    assert!(
        members[&Identifier::from(doc)]
            .values()
            .all(|power| *power < Power::Admin),
        "nobody holds Admin"
    );
    drop(ha);
    hive.shutdown().await;
}

/// The founding rule (the keyhive fork's founder claim): a document's root edges name its founder,
/// and the founder may start its history when, through a root audience, it reaches the document at
/// `Edit` or above. So a member of a role at `Edit` founds a document rooted in the role, with no
/// root of its own and no admin of the role signing (ADR 073's realm proxies), and writes to it;
/// a member at `Read` cannot start the history, and keyhive refuses the founding, as a refusal of
/// the founding, for a document and for a plan, which then commits nothing.
#[tokio::test]
async fn a_founder_reaching_a_root_role_at_edit_founds_through_it_and_one_at_read_is_refused() {
    let (hive, who) = hive_of(&[1, 2, 3]).await;
    let [a, b, c] = [who[0], who[1], who[2]];
    introduce(&hive, b, a).await;
    introduce(&hive, b, c).await;
    // b administers the role; a is a member at Edit, c at Read
    let role = hive.create_group_with_parents(b, vec![]).await.unwrap();
    hive.add_member_to_group(b, a.into(), role, Power::Edit)
        .await
        .unwrap();
    hive.add_member_to_group(b, c.into(), role, Power::Read)
        .await
        .unwrap();
    let roots = || Some(vec![(Identifier::from(role).into(), Power::Edit)]);

    let founded = hive
        .create_doc(
            a,
            NewDoc {
                roots: roots(),
                ..NewDoc::default()
            },
        )
        .await
        .expect("an Edit member of the root role founds the document");
    let held = open(&hive, founded).await;
    held.edit(a, put("k", "by the founder"))
        .await
        .expect("the founder started the history, so it writes");
    drop(held);

    let refused = hive
        .create_doc(
            c,
            NewDoc {
                roots: roots(),
                ..NewDoc::default()
            },
        )
        .await;
    assert_eq!(
        refused,
        Err(CreateError::Refused),
        "a Read member cannot start the history"
    );

    let anchor = hive.create_doc(c, NewDoc::default()).await.unwrap();
    let hc = open(&hive, anchor).await;
    let mut plan = Plan::new(&hive);
    plan.edit(&hc, c, put("k", "v"));
    let born = plan
        .found(
            c,
            NewDoc {
                roots: roots(),
                ..NewDoc::default()
            },
        )
        .unwrap();
    assert_eq!(
        hive.write_docs(plan).await.err(),
        Some(PlanError::Founding { at: 0 })
    );
    assert!(!hive.doc_ids().contains(&born));
    assert_eq!(
        read(&hive, anchor, "k").await,
        None,
        "the edit went with it"
    );
    drop(hc);
    hive.shutdown().await;
}

/// The rotation's owner holds no standing in the new role except the one its founding in this very
/// batch gives it, and every change signed on that standing is accepted: the groups are founded
/// (and inserted) before the changes are checked and signed, so the changes see the foundings.
#[tokio::test]
async fn changes_signed_on_standing_from_a_group_the_same_batch_founds_are_accepted() {
    // a is the owner proxy; b and c are the old roster, b and d the survivors and newcomer
    let (hive, who, drawer, old) = scene(&[2, 3, 4], &[1, 2]).await;
    let [a, b, c, d] = [who[0], who[1], who[2], who[3]];
    let meta = hive.create_doc(a, NewDoc::default()).await.unwrap();
    hive.grant_doc_access(a, meta, old.into(), Power::Read)
        .await
        .unwrap();
    let ha = open(&hive, drawer).await;

    let mut batch = MembershipBatch::new();
    let members2 = batch.found_group(Roots::Explicit(vec![(a.into(), Power::Admin)]), None);
    batch.add(members2, drawer, Power::Edit);
    batch.add(members2, meta, Power::Read);
    // a signs these as an admin of Members2, which it is only because this batch founded it
    batch.add(b, members2, Power::Edit);
    batch.add(d, members2, Power::Read);
    batch.revoke(old, drawer, true);
    batch.revoke(old, meta, true);
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, a, put("k", "rotated"));
    plan.memberships(a, batch);
    hive.write_docs(plan)
        .await
        .expect("the survivors' adds are signed on the group the batch founded");

    let power = |agent: IndividualId, doc: DocumentId| {
        let hive = Arc::clone(&hive);
        async move { hive.agent_access_on(agent.into(), doc.into()).await }
    };
    assert!(power(b, drawer).await.is_some_and(|p| p >= Power::Edit));
    assert!(power(d, meta).await.is_some_and(|p| p >= Power::Read));
    assert_eq!(power(c, drawer).await, None);
    assert_eq!(power(c, meta).await, None);
    until("a survivor reads the plan's edit", async || {
        read(&hive, drawer, "k").await.as_deref() == Some("rotated")
    })
    .await;
    drop(ha);
    hive.shutdown().await;
}

/// A drawer is created in one plan and one transaction: groups whose roots name groups founded
/// earlier in the same batch (mixed with ids), grants between them, and the descriptor document
/// rooted on one of them and on the founding device at `Edit`. The roots are exactly the ones
/// listed: the running device is not added to the descriptor, and being listed at `Edit` is enough
/// to start its history.
#[tokio::test]
async fn a_drawer_is_created_in_one_plan_with_roots_naming_groups_founded_earlier() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [creator, manager] = [who[0], who[1]];
    introduce(&hive, creator, manager).await;
    let anchor = hive.create_doc(creator, NewDoc::default()).await.unwrap();
    let hanchor = open(&hive, anchor).await;

    let mut batch = MembershipBatch::new();
    let owners = batch.found_group(Roots::Explicit(vec![(creator.into(), Power::Admin)]), None);
    let drawer = batch.found_group(Roots::Explicit(vec![(owners.into(), Power::Edit)]), None);
    let meta = batch.found_group(Roots::Explicit(vec![(owners.into(), Power::Edit)]), None);
    let members = batch.found_group(Roots::Explicit(vec![(manager.into(), Power::Admin)]), None);
    // mixed: an id and a group founded earlier
    let relays = batch.found_group(
        Roots::Explicit(vec![
            (manager.into(), Power::Admin),
            (owners.into(), Power::Read),
        ]),
        None,
    );
    batch.add(members, drawer, Power::Edit);
    batch.add(members, meta, Power::Read);
    batch.add(relays, drawer, Power::Relay);
    batch.add(relays, meta, Power::Relay);

    let mut plan = Plan::new(&hive);
    plan.edit(&hanchor, creator, put("k", "v"));
    let descriptor = plan
        .found(
            creator,
            NewDoc {
                roots: Some(vec![
                    (meta.into(), Power::Edit),
                    (creator.into(), Power::Edit),
                ]),
                ..NewDoc::default()
            },
        )
        .expect("the descriptor is storable");
    plan.memberships(creator, batch);
    let out = hive.write_docs(plan).await.expect("the drawer commits");
    let [owners, drawer, meta, members] = [owners, drawer, meta, members].map(|g| out.group(g));

    let direct = |group: GroupId| {
        let hive = Arc::clone(&hive);
        async move {
            hive.members_of(&[Identifier::from(group)], crate::Reach::Direct)
                .await
                .remove(&Identifier::from(group))
                .unwrap()
        }
    };
    assert_eq!(
        direct(drawer).await.get(&Identifier::from(owners)),
        Some(&Power::Edit),
        "a root names the group founded earlier"
    );
    assert_eq!(
        direct(meta).await.get(&Identifier::from(owners)),
        Some(&Power::Edit)
    );
    assert!(
        direct(drawer)
            .await
            .contains_key(&Identifier::from(members))
    );

    // the descriptor's roots are exactly the two listed: the founding device is in because it is
    // listed, and nothing else is added
    let roots = hive
        .members_of(&[Identifier::from(descriptor)], crate::Reach::Direct)
        .await
        .remove(&Identifier::from(descriptor))
        .unwrap();
    assert_eq!(
        roots,
        [
            (Identifier::from(meta), Power::Edit),
            (Identifier::from(creator), Power::Edit)
        ]
        .into_iter()
        .collect(),
        "the roots are exactly the listed ones, with nobody at Admin"
    );
    let hd = open(&hive, descriptor).await;
    hd.edit(creator, put("title", "the drawer")).await.unwrap();
    until(
        "the manager reads it through Members and Meta",
        async || read(&hive, descriptor, "title").await.as_deref() == Some("the drawer"),
    )
    .await;

    // the blob inventory, rooted the same way, in a plan of its own, on the Meta that now exists
    let inventory = hive
        .create_doc(
            creator,
            NewDoc {
                roots: Some(vec![
                    (meta.into(), Power::Edit),
                    (creator.into(), Power::Edit),
                ]),
                ..NewDoc::default()
            },
        )
        .await
        .expect("the founding device at Edit starts the inventory's history");
    assert!(hive.doc_ids().contains(&inventory));
    drop((hanchor, hd));
    hive.shutdown().await;
}

/// A root naming a group a LATER step founds is a programming error, refused when it is built.
#[test]
#[should_panic(expected = "earlier step")]
fn a_root_naming_a_group_founded_later_is_refused_when_built() {
    let mut batch = MembershipBatch::new();
    batch.found_group(
        Roots::Explicit(vec![(crate::GroupRef(1).into(), Power::Edit)]),
        None,
    );
}

/// A plan with a membership batch is the runner's: the run encrypts its entries in the runner's
/// keyhive instance, so an entry by another individual is refused at write time (a programming
/// error), not sealed as the runner. Entries by the runner commit with the batch.
#[tokio::test]
async fn a_plan_with_a_membership_batch_refuses_entries_by_another_individual() {
    let (hive, who, d1, _) = scene(&[2], &[]).await;
    let [a, b] = [who[0], who[1]];
    let d2 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    for doc in [d1, d2] {
        hive.grant_doc_access(a, doc, b.into(), Power::Edit)
            .await
            .unwrap();
    }
    let (h1, h2) = (open(&hive, d1).await, open(&hive, d2).await);

    let batch = move || {
        let mut batch = MembershipBatch::new();
        let role = batch.found_group(Roots::Admins(vec![]), None);
        batch.add(role, d1, Power::Read);
        batch
    };

    // an entry by B in a batch A runs is refused, whichever is added first
    for batch_first in [false, true] {
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut plan = Plan::new(&hive);
            if batch_first {
                plan.memberships(a, batch());
            }
            plan.edit(&h1, a, put("by", "a"));
            plan.edit(&h2, b, put("by", "b"));
            if !batch_first {
                plan.memberships(a, batch());
            }
        }));
        assert!(refused.is_err(), "the run would seal B's entry as A");
    }

    // entries by the runner commit with it
    let mut plan = Plan::new(&hive);
    plan.edit(&h1, a, put("by", "a"));
    plan.edit(&h2, a, put("by", "a"));
    plan.memberships(a, batch());
    hive.write_docs(plan).await.expect("the plan commits");
    assert_eq!(read(&hive, d1, "by").await.as_deref(), Some("a"));
    assert_eq!(read(&hive, d2, "by").await.as_deref(), Some("a"));
    drop((h1, h2));
    hive.shutdown().await;
}
