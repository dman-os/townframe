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


use super::super::hub_keyhive::Db;
use super::super::multi_individual::hive_of;
use super::super::multi_individual::introduce;
use super::super::multi_individual::read;
use super::super::nodes::until;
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

async fn open(
    hive: &Arc<BigHive<Db>>,
    by: IndividualId,
    doc: DocumentId,
) -> BigDocHandle<Db> {
    hive.get_doc(by, &doc, OpenOptions::default())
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
) -> (
    Arc<BigHive<Db>>,
    Vec<IndividualId>,
    DocumentId,
    GroupId,
) {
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
/// in one plan with an edit of the document. The edit is readable by the new roster and not by the
/// member the rotation dropped, and the rotation is all there.
#[tokio::test]
async fn a_rotation_plan_commits_the_role_the_grants_the_roster_and_the_edit_together() {
    // a rotates; b and c are the old roster; b and d the new one
    let (hive, who, doc, old) = scene(&[2, 3, 4], &[1, 2]).await;
    let [a, b, c, d] = [who[0], who[1], who[2], who[3]];
    let ha = open(&hive, a, doc).await;
    ha.edit(put("k", "before")).await.unwrap();
    until("the old roster reads the first write", async || {
        read(&hive, b, doc, "k").await.as_deref() == Some("before")
            && read(&hive, c, doc, "k").await.as_deref() == Some("before")
    })
    .await;
    // c holds the document open: what it reads after its revocation is what it had
    let hc = open(&hive, c, doc).await;

    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]));
    batch.add(role, doc, Power::Edit);
    batch.add(b, role, Power::Edit);
    batch.add(d, role, Power::Edit);
    batch.revoke(old, doc, true);
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "rotated"));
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

    assert_eq!(read(&hive, a, doc, "k").await.as_deref(), Some("rotated"));
    until("the new roster reads the edit", async || {
        read(&hive, b, doc, "k").await.as_deref() == Some("rotated")
            && read(&hive, d, doc, "k").await.as_deref() == Some("rotated")
    })
    .await;
    let seen = hc
        .read(|doc| {
            use automerge::ReadDoc;
            doc.get(ROOT, "k")
                .unwrap()
                .map(|(value, _)| value.into_string().unwrap())
        })
        .await
        .ok()
        .flatten();
    // the document is unreadable to it now, or at most what it had read: never the plan's write
    assert_ne!(
        seen.as_deref(),
        Some("rotated"),
        "the revoked member cannot read what the rotation's plan wrote"
    );
    drop((ha, hc));
    hive.shutdown().await;
}

/// A step keyhive refuses in the middle of the batch undoes the whole plan: no group, no grants,
/// no document write. The refusal names the step.
#[tokio::test]
async fn a_refused_step_in_the_middle_rolls_the_whole_plan_back() {
    let (hive, who, doc, _) = scene(&[2, 3], &[]).await;
    let [a, b, c] = [who[0], who[1], who[2]];
    let ha = open(&hive, a, doc).await;
    ha.edit(put("k", "before")).await.unwrap();

    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![])); // step 0
    batch.add(role, doc, Power::Edit); // 1
    batch.add(b, role, Power::Edit); // 2
    // c holds nothing over the document: there is nothing to revoke
    batch.revoke(c, doc, true); // 3, refused
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "never"));
    plan.memberships(a, batch);
    let refused = hive.write_docs(plan).await.err().expect("the plan refuses");
    assert_eq!(refused, PlanError::Membership { at: 3 });

    assert_eq!(
        hive.agent_access_on(b.into(), doc.into()).await,
        None,
        "the role and its grants were rolled back with the plan"
    );
    assert_eq!(read(&hive, a, doc, "k").await.as_deref(), Some("before"));

    // the hive is as it was: the same plan without the bad step commits
    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]));
    batch.add(role, doc, Power::Edit);
    batch.add(b, role, Power::Edit);
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "after"));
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
    let ha = open(&hive, a, anchor).await;

    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "v"));
    let born = plan.found(a, NewDoc::default()).unwrap();
    let mut batch = MembershipBatch::new();
    let role = batch.found_group(Roots::Admins(vec![]));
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
                    (Identifier::from(role), Power::Edit),
                ]),
                ..NewDoc::default()
            },
        )
        .await
        .expect("the founder is a root audience at Edit");
    let ha = open(&hive, a, doc).await;
    ha.edit(put("k", "by the founder")).await.unwrap();
    until("the role's member reads it", async || {
        read(&hive, b, doc, "k").await.as_deref() == Some("by the founder")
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

/// A founder that reaches the document only through a role at `Edit`, as a member and not an
/// admin of the role, cannot start its history: keyhive refuses the founding, as a refusal of the
/// founding, for a document and for a plan.
#[tokio::test]
async fn a_founder_that_reaches_the_document_only_through_a_role_is_refused() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, b, a).await;
    // b administers the role; a is only a member of it
    let role = hive.create_group_with_parents(b, vec![]).await.unwrap();
    hive.add_member_to_group(b, a.into(), role, Power::Edit)
        .await
        .unwrap();
    let roots = || Some(vec![(Identifier::from(role), Power::Edit)]);

    let created = hive
        .create_doc(
            a,
            NewDoc {
                roots: roots(),
                ..NewDoc::default()
            },
        )
        .await;
    assert_eq!(created, Err(CreateError::Refused));

    let anchor = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let ha = open(&hive, a, anchor).await;
    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "v"));
    let born = plan
        .found(
            a,
            NewDoc {
                roots: roots(),
                ..NewDoc::default()
            },
        )
        .unwrap();
    assert_eq!(
        hive.write_docs(plan).await.err(),
        Some(PlanError::FoundingRefused)
    );
    assert!(!hive.doc_ids().contains(&born));
    assert_eq!(
        read(&hive, a, anchor, "k").await,
        None,
        "the edit went with it"
    );
    drop(ha);
    hive.shutdown().await;
}
