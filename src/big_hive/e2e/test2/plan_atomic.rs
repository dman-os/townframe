//! A plan of several documents survives a crash at any write of its transaction: after the
//! hive restarts, a reader sees all of the plan or none of it. Run on real hives over a database
//! whose n-th write statement can be made to fail, which outlives the hives opened on it.

use automerge::ROOT;
use automerge::transaction::Transactable;

use super::founding::Shaky;
use super::founding::settled;
use crate::DocEdit;
use crate::DocLookup;
use crate::NewDoc;
use crate::OpenOptions;
use crate::Plan;
use keyhive_core::principal::document::id::DocumentId;

type Hive = crate::BigHive<crate::executor::suite::flaky::Flaky>;

async fn value(
    hive: &std::sync::Arc<Hive>,
    me: keyhive_core::principal::individual::id::IndividualId,
    doc: DocumentId,
) -> Option<String> {
    let DocLookup::Ready(handle) = hive
        .get_doc(me, &doc, OpenOptions::default())
        .await
        .unwrap()
    else {
        panic!("the hive holds the document");
    };
    handle
        .with_document_read(|doc| {
            use automerge::ReadDoc;
            doc.get(ROOT, "k")
                .unwrap()
                .map(|(value, _)| value.into_string().unwrap())
        })
        .await
        .expect("reads")
}

/// Run a plan that puts `k` into each of `docs` on a task of its own. Whether it answered before
/// the armed write was reached; if the write was reached first, the hive is crashed there (every
/// loop dropped where it stands, as a dying process leaves them).
async fn run(
    hive: &std::sync::Arc<Hive>,
    control: &crate::executor::suite::flaky::Control,
    me: keyhive_core::principal::individual::id::IndividualId,
    docs: [DocumentId; 2],
) -> bool {
    let task = {
        let hive = std::sync::Arc::clone(hive);
        tokio::spawn(async move {
            let mut handles = Vec::new();
            for doc in docs {
                let DocLookup::Ready(handle) = hive
                    .get_doc(me, &doc, OpenOptions::default())
                    .await
                    .unwrap()
                else {
                    panic!("the hive holds the document");
                };
                handles.push(handle);
            }
            let mut plan = Plan::new(&hive);
            for handle in &handles {
                plan.edit(handle, DocEdit::plain(|tx| tx.put(ROOT, "k", "v")));
            }
            hive.write_docs(plan).await.expect("the plan commits");
        })
    };
    tokio::select! {
        done = task => {
            done.expect("a plan that no write broke commits");
            true
        }
        () = control.reached.notified() => {
            hive.crash();
            // the dropped loops are released when the runtime next schedules them
            tokio::task::yield_now().await;
            false
        }
    }
}

/// A crash between any two writes of a plan's transaction leaves none of it, and a plan that
/// committed leaves all of it.
#[tokio::test]
async fn a_plan_that_dies_at_any_write_leaves_all_of_it_or_none() {
    use crate::executor::suite::dump;
    use crate::executor::suite::flaky::Break;

    let embedder = Shaky::new().await;
    let me = embedder.individual();
    let control = std::sync::Arc::clone(&embedder.db.control);

    // how many statements the plan writes
    let total = {
        let hive = settled(&embedder).await;
        let docs = [
            hive.create_doc(me, NewDoc::default()).await.unwrap(),
            hive.create_doc(me, NewDoc::default()).await.unwrap(),
        ];
        control.disarm();
        assert!(run(&hive, &control, me, docs).await);
        control.writes()
    };
    assert!(total > 4, "a plan of two documents writes many statements");

    let embedder = Shaky::new().await;
    let control = std::sync::Arc::clone(&embedder.db.control);
    let mut died_before_the_commit = 0;
    for at in 0..total {
        let hive = settled(&embedder).await;
        let docs = [
            hive.create_doc(me, NewDoc::default()).await.unwrap(),
            hive.create_doc(me, NewDoc::default()).await.unwrap(),
        ];
        let before = dump(&embedder.db.inner).await;
        control.arm(at, Break::Hang);
        let answered = run(&hive, &control, me, docs).await;
        control.disarm();
        let stored = dump(&embedder.db.inner).await;
        drop(hive);

        // after a restart a reader sees the whole plan or none of it
        let hive = settled(&embedder).await;
        let seen = [
            value(&hive, me, docs[0]).await,
            value(&hive, me, docs[1]).await,
        ];
        drop(hive);
        let all = [Some("v".to_owned()), Some("v".to_owned())];
        if answered {
            assert_eq!(seen, all);
        } else if seen == [None, None] {
            // (a death in the loops that react to a commit finds the plan committed, below)
            assert!(
                stored == before,
                "nothing of the plan is left by a death at write {at} of {total}"
            );
            died_before_the_commit += 1;
        } else {
            assert_eq!(
                seen, all,
                "a plan is never partly committed (write {at} of {total})"
            );
        }
    }
    assert!(
        died_before_the_commit > total / 4,
        "most writes of the plan are the transaction's own: {died_before_the_commit} of {total}"
    );
}

/// The same law for a plan that also founds a document with content: at any write of its
/// transaction, after a restart the document exists with all of its content exactly when the
/// edit of the other document landed.
#[tokio::test]
async fn a_plan_that_founds_and_dies_at_any_write_founds_with_its_edit_or_not_at_all() {
    use crate::executor::suite::dump;
    use crate::executor::suite::flaky::Break;

    let history = super::founding::forked_history();
    let heads = super::founding::sorted_heads(&history);

    /// Run the plan, answering whether it did before the armed write was reached.
    async fn run(
        hive: &std::sync::Arc<Hive>,
        control: &crate::executor::suite::flaky::Control,
        me: keyhive_core::principal::individual::id::IndividualId,
        doc: DocumentId,
        born: crate::DocReservation,
        history: automerge::Automerge,
    ) -> bool {
        let task = {
            let hive = std::sync::Arc::clone(hive);
            tokio::spawn(async move {
                let DocLookup::Ready(handle) = hive
                    .get_doc(me, &doc, OpenOptions::default())
                    .await
                    .unwrap()
                else {
                    panic!("the hive holds the document");
                };
                let mut plan = Plan::new(&hive);
                plan.edit(&handle, DocEdit::plain(|tx| tx.put(ROOT, "k", "v")));
                plan.found(
                    me,
                    NewDoc {
                        content: Some(history),
                        reservation: Some(born),
                        ..NewDoc::default()
                    },
                )
                .unwrap();
                hive.write_docs(plan).await.expect("the plan commits");
            })
        };
        tokio::select! {
            done = task => {
                done.expect("a plan that no write broke commits");
                true
            }
            () = control.reached.notified() => {
                hive.crash();
                tokio::task::yield_now().await;
                false
            }
        }
    }

    let embedder = Shaky::new().await;
    let me = embedder.individual();
    let control = std::sync::Arc::clone(&embedder.db.control);
    let total = {
        let hive = settled(&embedder).await;
        let doc = hive.create_doc(me, NewDoc::default()).await.unwrap();
        control.disarm();
        assert!(
            run(
                &hive,
                &control,
                me,
                doc,
                hive.reserve_doc(),
                history.clone()
            )
            .await
        );
        control.writes()
    };
    assert!(total > 10, "a founding with content writes many statements");

    let embedder = Shaky::new().await;
    let control = std::sync::Arc::clone(&embedder.db.control);
    let mut died_before_the_commit = 0;
    for at in 0..total {
        let hive = settled(&embedder).await;
        let doc = hive.create_doc(me, NewDoc::default()).await.unwrap();
        let before = dump(&embedder.db.inner).await;
        let born = hive.reserve_doc();
        control.arm(at, Break::Hang);
        let answered = run(&hive, &control, me, doc, born.clone(), history.clone()).await;
        control.disarm();
        let stored = dump(&embedder.db.inner).await;
        drop(hive);

        let hive = settled(&embedder).await;
        let edited = value(&hive, me, doc).await.is_some();
        let founded = hive.doc_ids().contains(&born.id());
        assert_eq!(
            edited, founded,
            "the edit and the founding stand or fall together (write {at} of {total})"
        );
        if founded {
            let DocLookup::Ready(handle) = hive
                .get_doc(me, &born.id(), OpenOptions::default())
                .await
                .unwrap()
            else {
                panic!("the hive holds what it founded");
            };
            let mut got = handle
                .with_document_read(|doc| doc.get_heads())
                .await
                .expect("the founded document reads");
            got.sort();
            assert_eq!(got, heads, "all of the content (write {at} of {total})");
        } else {
            assert!(!answered, "a plan that answered founded");
            assert!(
                stored == before,
                "nothing of the plan is left by a death at write {at} of {total}"
            );
            died_before_the_commit += 1;
        }
        drop(hive);
    }
    assert!(
        died_before_the_commit > total / 4,
        "most writes of the plan are the transaction's own: {died_before_the_commit} of {total}"
    );
}
