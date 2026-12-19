//! What a write may ask of the live document and what it answers with: the heads it expects
//! ([`DocEdit::if_heads`]), the heads it leaves ([`Edited`]) and the refusal of an absent document
//! ([`DocEdit::refuse_absent`]).

use automerge::ROOT;
use automerge::transaction::Transactable;
use ed25519_dalek::SigningKey;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;

use super::super::nodes::Node;
use crate::DocEdit;
use crate::Plan;
use crate::coordinator::PlanError;
use crate::document::Rejected;

fn put(key: &'static str, value: &'static str) -> DocEdit<()> {
    DocEdit::plain(move |tx| tx.put(ROOT, key, value))
}

/// Of writes that all expect the heads the document had when they were made, one commits and every
/// other is refused with the heads it found, which are the winner's. The check is the machine's,
/// so the writes cannot both pass it, however they interleave.
///
/// Why missed: the cabinet's `IfDocUnchanged` was checked under its own document lock; the facade
/// had no precondition on the live heads, and a closure sees only its transaction's heads, so a
/// caller had no way to ask for one.
#[tokio::test]
async fn edits_expecting_the_same_heads_commit_exactly_one() {
    const WRITERS: usize = 8;
    let a = Node::open(1).await;
    let doc = a.create_doc().await.unwrap();
    let handle = a.get_doc(&doc).await.unwrap();
    handle.edit(put("seed", "x")).await.unwrap();
    let expected = handle.read(|d| d.get_heads()).await.unwrap();

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let (handle, expected) = (a.get_doc(&doc).await.unwrap(), expected.clone());
        writers.spawn(async move {
            let key: &'static str = Box::leak(format!("w{writer}").into_boxed_str());
            handle.edit(put(key, "v").if_heads(expected)).await
        });
    }
    let mut won = Vec::new();
    let mut refused = Vec::new();
    while let Some(answer) = writers.join_next().await {
        match answer.unwrap() {
            Ok(edited) => won.push(edited),
            Err(PlanError::Refused {
                why: Rejected::HeadsMoved { live },
                ..
            }) => refused.push(live),
            Err(other) => panic!("a write expecting heads: {other:?}"),
        }
    }
    assert_eq!(won.len(), 1, "exactly one write passes the precondition");
    assert_eq!(refused.len(), WRITERS - 1);
    let live = handle.read(|d| d.get_heads()).await.unwrap();
    assert_eq!(won[0].heads, live, "the winner's heads are the document's");
    assert!(
        refused.iter().all(|found| *found == live),
        "a refused write is told the heads the winner left"
    );
    let written = handle
        .read(|d| {
            use automerge::ReadDoc;
            d.keys(ROOT).count()
        })
        .await
        .unwrap();
    assert_eq!(
        written, 2,
        "the seed and the winner's key, nothing of the losers"
    );

    // the heads it now has are the ones a write may expect, and a stale set is refused
    assert!(
        handle
            .edit(put("again", "v").if_heads(live.clone()))
            .await
            .is_ok()
    );
    assert!(matches!(
        handle.edit(put("late", "v").if_heads(live.clone())).await,
        Err(PlanError::Refused {
            why: Rejected::HeadsMoved { .. },
            ..
        })
    ));
    drop(handle);
    a.shutdown().await;
}

/// `edit` answers the closure's value with the document's heads after the commit, which are the
/// document's heads and not the heads it had before; and a plan names them per entry.
#[tokio::test]
async fn an_edit_answers_the_heads_it_left() {
    let a = Node::open(1).await;
    let doc = a.create_doc().await.unwrap();
    let handle = a.get_doc(&doc).await.unwrap();
    let before = handle.read(|d| d.get_heads()).await.unwrap();

    let edited = handle
        .edit(DocEdit::plain(|tx| {
            tx.put(ROOT, "k", "v")?;
            Ok(7_u8)
        }))
        .await
        .unwrap();
    assert_eq!(edited.value, 7);
    assert_ne!(edited.heads, before);
    assert_eq!(edited.heads, handle.read(|d| d.get_heads()).await.unwrap());

    // an edit that changes nothing leaves the heads it found
    let unchanged = handle.edit(DocEdit::plain(|_| Ok(()))).await.unwrap();
    assert_eq!(unchanged.heads, edited.heads);

    let mut plan = Plan::new(&a);
    let slot = plan.edit(&handle, a.me, put("p", "v"));
    let mut outputs = a.write_docs(plan).await.unwrap();
    let planned = outputs.heads(&slot).to_vec();
    outputs.take(slot);
    assert_eq!(planned, handle.read(|d| d.get_heads()).await.unwrap());
    assert_ne!(planned, edited.heads);
    drop(handle);
    a.shutdown().await;
}

/// A write that refuses absence answers a document the hive does not hold at once, where the
/// default waits for it; for a document it holds it is the write it always was.
#[tokio::test]
async fn an_edit_that_refuses_absence_answers_an_absent_document_at_once() {
    let a = Node::open(1).await;
    let unknown = DocumentId::from(Identifier::from(&SigningKey::from_bytes(&[77; 32])));
    let absent = a.get_doc(&unknown).await.unwrap();
    assert_eq!(
        absent.edit(put("k", "v").refuse_absent()).await,
        Err(PlanError::Absent(unknown))
    );

    let doc = a.create_doc().await.unwrap();
    let held = a.get_doc(&doc).await.unwrap();
    assert!(held.edit(put("k", "v").refuse_absent()).await.is_ok());
    drop((absent, held));
    a.shutdown().await;
}
