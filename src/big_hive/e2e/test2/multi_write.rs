//! A write of several documents ([`Plan`]) on a real hive: every entry commits, or none does,
//! each entry is written as its own view's individual, and plans over overlapping documents
//! never wait on each other, whatever order they name the documents in.

use std::sync::Arc;

use automerge::ROOT;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;
use sqlite_rs::Database;

use super::super::multi_individual::hive_of;
use super::super::multi_individual::introduce;
use super::super::multi_individual::read;
use crate::BigDocHandle;
use crate::BigHive;
use crate::DocEdit;
use crate::DocLookup;
use crate::NewDoc;
use crate::OpenOptions;
use crate::Plan;
use crate::coordinator::PlanError;
use crate::document::OpError;

async fn open(
    hive: &Arc<BigHive<Database>>,
    by: IndividualId,
    doc: DocumentId,
) -> BigDocHandle<Database> {
    let DocLookup::Ready(handle) = hive
        .get_doc(by, &doc, OpenOptions::default())
        .await
        .expect("the hive runs")
    else {
        panic!("the hive holds the document");
    };
    handle
}

fn put(key: &'static str, value: &'static str) -> DocEdit<()> {
    DocEdit::plain(move |tx| tx.put(ROOT, key, value))
}

#[tokio::test]
async fn a_plan_of_two_documents_commits_both() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let (d1, d2) = (
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
    );
    let (h1, h2) = (open(&hive, a, d1).await, open(&hive, a, d2).await);

    let mut plan = Plan::new(&hive);
    let one = plan.edit(&h1, DocEdit::plain(|tx| tx.put(ROOT, "k", "one")));
    let two = plan.edit(
        &h2,
        DocEdit::plain(|tx| {
            tx.put(ROOT, "k", "two")?;
            Ok(7_u8)
        }),
    );
    let mut out = hive.write_docs(plan).await.expect("the plan commits");
    out.take(one);
    assert_eq!(out.take(two), 7);

    assert_eq!(read(&hive, a, d1, "k").await.as_deref(), Some("one"));
    assert_eq!(read(&hive, a, d2, "k").await.as_deref(), Some("two"));
    drop((h1, h2));
    hive.shutdown().await;
}

#[tokio::test]
async fn a_plan_with_an_entry_that_fails_commits_none_of_them() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let (d1, d2) = (
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
    );
    let (h1, h2) = (open(&hive, a, d1).await, open(&hive, a, d2).await);

    let mut plan = Plan::<_, &'static str>::new(&hive);
    plan.edit(
        &h1,
        DocEdit::new(|tx| {
            tx.put(ROOT, "k", "one").map_err(OpError::Automerge)?;
            Ok(())
        }),
    );
    plan.edit(
        &h2,
        DocEdit::<(), &'static str>::new(|_| Err(OpError::Typed("no"))),
    );
    let refused = hive.write_docs(plan).await.err().expect("the plan fails");
    assert!(
        matches!(
            refused,
            PlanError::Refused {
                why: crate::document::Rejected::Aborted("no"),
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(
        read(&hive, a, d1, "k").await,
        None,
        "the entry that could have committed did not"
    );

    // and both documents are released: a later plan commits
    let mut plan = Plan::new(&hive);
    plan.edit(&h1, put("k", "one"));
    plan.edit(&h2, put("k", "two"));
    hive.write_docs(plan).await.expect("the plan commits");
    assert_eq!(read(&hive, a, d1, "k").await.as_deref(), Some("one"));
    drop((h1, h2));
    hive.shutdown().await;
}

#[tokio::test]
async fn an_entry_of_an_individual_that_may_not_write_refuses_the_whole_plan() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, c] = [who[0], who[1]];
    let (d1, d2) = (
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
    );
    let ha = open(&hive, a, d1).await;
    // c has a view of d2 and no standing in it
    let hc = open(&hive, c, d2).await;

    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("k", "a"));
    plan.edit(&hc, put("k", "c"));
    let refused = hive.write_docs(plan).await.err().expect("the plan fails");
    assert!(matches!(refused, PlanError::Denied { .. }), "{refused:?}");
    assert_eq!(read(&hive, a, d1, "k").await, None, "nothing was stored");
    assert_eq!(read(&hive, a, d2, "k").await, None, "nothing was stored");
    drop((ha, hc));
    hive.shutdown().await;
}

#[tokio::test]
async fn a_plan_may_carry_entries_of_two_individuals() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    introduce(&hive, b, a).await;
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let d2 = hive.create_doc(b, NewDoc::default()).await.unwrap();
    let (ha, hb) = (open(&hive, a, d1).await, open(&hive, b, d2).await);
    assert_ne!(ha.individual(), hb.individual());

    let mut plan = Plan::new(&hive);
    plan.edit(&ha, put("by", "a"));
    plan.edit(&hb, put("by", "b"));
    hive.write_docs(plan).await.expect("the plan commits");
    assert_eq!(read(&hive, a, d1, "by").await.as_deref(), Some("a"));
    assert_eq!(read(&hive, b, d2, "by").await.as_deref(), Some("b"));

    // each change is signed as its own view's individual: the actor is the view's
    async fn actors(handle: &BigDocHandle<Database>) -> Vec<automerge::ActorId> {
        handle
            .read(|doc| {
                doc.get_changes(&[])
                    .iter()
                    .map(|change| change.actor_id().clone())
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap()
    }
    let (of_a, of_b) = (actors(&ha).await, actors(&hb).await);
    assert_eq!(of_a.len(), 1);
    assert_eq!(of_b.len(), 1);
    assert_ne!(of_a, of_b);

    // and the individuals' later single writes still work (their sealed rows went to their own stores)
    ha.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "later", "a")))
        .await
        .unwrap();
    hb.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "later", "b")))
        .await
        .unwrap();
    drop((ha, hb));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_plans_over_the_same_documents_in_reversed_order_do_not_deadlock() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let (d1, d2) = (
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
        hive.create_doc(a, NewDoc::default()).await.unwrap(),
    );
    let (h1, h2) = (open(&hive, a, d1).await, open(&hive, a, d2).await);
    let (h1, h2) = (Arc::new(h1), Arc::new(h2));

    // each side names the documents in the opposite order, and they run against each other: a
    // lock taken in the order of the entries would deadlock here (a hang is the test's
    // failure; nextest's hard timeout reports it)
    const ROUNDS: usize = 25;
    let side = |first: Arc<BigDocHandle<Database>>,
                second: Arc<BigDocHandle<Database>>,
                key: &'static str| {
        let hive = Arc::clone(&hive);
        tokio::spawn(async move {
            for _ in 0..ROUNDS {
                let mut plan = Plan::new(&hive);
                plan.edit(&first, put(key, "x"));
                plan.edit(&second, put(key, "x"));
                hive.write_docs(plan).await.expect("the plan commits");
            }
        })
    };
    let (left, right) = (
        side(Arc::clone(&h1), Arc::clone(&h2), "left"),
        side(Arc::clone(&h2), Arc::clone(&h1), "right"),
    );
    left.await.unwrap();
    right.await.unwrap();

    for doc in [d1, d2] {
        assert_eq!(read(&hive, a, doc, "left").await.as_deref(), Some("x"));
        assert_eq!(read(&hive, a, doc, "right").await.as_deref(), Some("x"));
    }
    drop((h1, h2));
    hive.shutdown().await;
}

#[tokio::test]
async fn a_document_named_twice_in_a_plan_is_a_programming_error() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    let doc = hive.create_doc(a, NewDoc::default()).await.unwrap();
    hive.grant_doc_access(a, doc, b.into(), Power::Edit)
        .await
        .unwrap();
    let (ha, hb) = (open(&hive, a, doc).await, open(&hive, b, doc).await);
    let named_twice = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut plan = Plan::new(&hive);
        plan.edit(&ha, put("k", "a"));
        plan.edit(&hb, put("k", "b"));
    }));
    assert!(
        named_twice.is_err(),
        "two views of one document are one document"
    );
    drop((ha, hb));
    hive.shutdown().await;
}

/// A document is founded with a plan: its history, its admins and an edit of an existing document
/// commit together.
#[tokio::test]
async fn a_plan_founds_a_document_with_content_and_parents_beside_an_edit() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let h1 = open(&hive, a, d1).await;

    let mut history = automerge::Automerge::new();
    let mut tx = history.transaction();
    tx.put(ROOT, "born", "with this").unwrap();
    tx.commit();

    let mut plan = Plan::new(&hive);
    plan.edit(&h1, put("k", "edited"));
    let born = plan
        .found(
            a,
            NewDoc {
                // grant at birth: b is an admin from the founding's own root edges
                parents: vec![b.into()],
                content: Some(history),
                reservation: None,
            },
        )
        .expect("the history is storable");
    hive.write_docs(plan).await.expect("the plan commits");

    assert!(hive.doc_ids().contains(&born));
    assert_eq!(read(&hive, a, d1, "k").await.as_deref(), Some("edited"));
    assert_eq!(
        read(&hive, a, born, "born").await.as_deref(),
        Some("with this")
    );
    // b holds the document from its birth, through its own view
    let hb = open(&hive, b, born).await;
    hb.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "from_b", "1")))
        .await
        .unwrap();
    super::super::nodes::until("a reads what b wrote in the founded document", async || {
        read(&hive, a, born, "from_b").await.as_deref() == Some("1")
    })
    .await;
    drop((h1, hb));
    hive.shutdown().await;
}

/// A plan whose edit fails founds nothing, and its reservation founds the document afterwards.
#[tokio::test]
async fn a_plan_whose_edit_fails_does_not_found_its_document() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let h1 = open(&hive, a, d1).await;
    let reservation = hive.reserve_doc();
    let born = reservation.id();

    let mut plan = Plan::<_, &'static str>::new(&hive);
    plan.edit(
        &h1,
        DocEdit::<(), &'static str>::new(|_| Err(OpError::Typed("no"))),
    );
    plan.found(
        a,
        NewDoc {
            reservation: Some(reservation.clone()),
            ..NewDoc::default()
        },
    )
    .unwrap();
    assert!(hive.write_docs(plan).await.is_err());
    assert!(!hive.doc_ids().contains(&born), "nothing was founded");

    // the same reservation founds it with a plan that commits
    let mut plan = Plan::new(&hive);
    plan.edit(&h1, put("k", "edited"));
    plan.found(
        a,
        NewDoc {
            reservation: Some(reservation.clone()),
            ..NewDoc::default()
        },
    )
    .unwrap();
    hive.write_docs(plan).await.expect("the plan commits");
    assert!(hive.doc_ids().contains(&born));

    // and once founded, the reservation is spent
    let mut plan = Plan::new(&hive);
    plan.edit(&h1, put("k", "again"));
    plan.found(
        a,
        NewDoc {
            reservation: Some(reservation),
            ..NewDoc::default()
        },
    )
    .unwrap();
    assert!(matches!(
        hive.write_docs(plan).await.err(),
        Some(PlanError::AlreadyFounded)
    ));
    assert_eq!(read(&hive, a, d1, "k").await.as_deref(), Some("edited"));
    drop(h1);
    hive.shutdown().await;
}

/// A membership change of an edited document races a plan that founds a document. When the change
/// lands between the plan's encryption and its commit, the founding's locked run finds the
/// document's epoch moved inside its transaction and the plan is encrypted again; that window is
/// too narrow to hit on demand (the stale check itself is pinned by
/// `executor::suite::epoch`), so this pins what must hold however each race falls: the plan
/// answers, and its founding stands with its edit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_founding_plan_whose_edited_document_moves_epoch_is_encrypted_again() {
    const ROUNDS: usize = 12;
    let seeds: Vec<u8> = (1..=(ROUNDS as u8 + 1)).collect();
    let (hive, who) = hive_of(&seeds).await;
    let a = who[0];
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let h1 = Arc::new(open(&hive, a, d1).await);
    for other in &who[1..] {
        introduce(&hive, a, *other).await;
    }
    for (round, other) in who[1..].iter().enumerate() {
        let grant = {
            let hive = Arc::clone(&hive);
            let other = *other;
            tokio::spawn(async move {
                hive.grant_doc_access(a, d1, other.into(), Power::Read)
                    .await
                    .unwrap();
            })
        };
        let mut plan = Plan::new(&hive);
        plan.edit(
            &h1,
            DocEdit::plain(move |tx| tx.put(ROOT, "round", round as i64)),
        );
        let born = plan.found(a, NewDoc::default()).unwrap();
        hive.write_docs(plan).await.expect("the plan commits");
        grant.await.unwrap();
        assert!(hive.doc_ids().contains(&born));
    }
    drop(h1);
    hive.shutdown().await;
}

/// A plan whose founding keyhive refuses (a parent nobody knows) answers the shared leaf
/// `Refused`, as `create_doc` does (`CreateError::Refused`), and not `Failed`: the caller retries
/// a failure and corrects a refusal. Nothing of the plan is stored: its edit is not either.
#[tokio::test]
async fn a_plan_whose_founding_is_refused_answers_refused_and_stores_nothing() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let h1 = open(&hive, a, d1).await;
    let stranger = keyhive_crypto::identifier::Identifier::from(
        &ed25519_dalek::SigningKey::from_bytes(&[93; 32]),
    );

    let mut plan = Plan::new(&hive);
    plan.edit(&h1, put("k", "edited"));
    let born = plan
        .found(
            a,
            NewDoc {
                parents: vec![stranger],
                ..NewDoc::default()
            },
        )
        .unwrap();
    assert!(matches!(
        hive.write_docs(plan).await.err(),
        Some(PlanError::FoundingRefused)
    ));
    assert!(!hive.doc_ids().contains(&born), "nothing was founded");
    assert_eq!(
        read(&hive, a, d1, "k").await,
        None,
        "the edit did not commit"
    );
    drop(h1);
    hive.shutdown().await;
}

/// The error of a plan's rows is given back as it was, and aborts the plan with its founding:
/// the document is not founded and the edit is not committed.
#[tokio::test]
async fn a_plans_rows_that_fail_give_their_error_back_and_found_nothing() {
    let (hive, who) = hive_of(&[1]).await;
    let a = who[0];
    let d1 = hive.create_doc(a, NewDoc::default()).await.unwrap();
    let h1 = open(&hive, a, d1).await;

    for founding in [false, true] {
        let mut plan = Plan::<_, &'static str>::new(&hive);
        plan.edit(
            &h1,
            DocEdit::<(), &'static str>::new(|tx| {
                tx.put(ROOT, "k", "edited").map_err(OpError::Automerge)
            }),
        );
        let born = founding.then(|| plan.found(a, NewDoc::default()).unwrap());
        plan.with_rows(|_| Box::pin(async { Err("the caller's own") }));
        assert_eq!(
            hive.write_docs(plan).await.err(),
            Some(PlanError::Rows("the caller's own")),
            "founding: {founding}"
        );
        assert_eq!(read(&hive, a, d1, "k").await, None, "founding: {founding}");
        if let Some(born) = born {
            assert!(!hive.doc_ids().contains(&born), "nothing was founded");
        }
    }
    drop(h1);
    hive.shutdown().await;
}
