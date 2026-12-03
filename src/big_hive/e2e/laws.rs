//! The driver laws: every command runs once, every outcome reports once, a cancelled call still
//! reports, and a parked document wakes when its keys arrive.
//!
//! A call reported twice, or a call id issued twice, panics the loop (`Aborts::finish` and
//! `Aborts::track`), so a run that completes is also a check of those two; what the tests below
//! add is what the stand-ins can count.

use super::*;
use crate::document::NotYet;
use crate::document::Rejected;
use crate::hub::Notice;

mod heads_scope;

#[test]
// Fake cipher: needs a stale epoch at a chosen write (`bump_epoch_after_next_encryption`), and
// counts the encryptions the stale one adds.
fn every_call_runs_once_and_reports_once() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;

        // a write, a stale write, a write whose commit fails, a write whose commit is undecided
        doc.write(handle, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        world.cipher.bump_epoch_after_next_encryption(0);
        doc.write(handle, fixture_individual(), put("b", "2"))
            .await
            .unwrap();
        world.backend.fail_next(Fail::Before);
        assert_eq!(
            doc.write(handle, fixture_individual(), put("c", "3")).await,
            Err(Rejected::Failed)
        );
        world.backend.fail_next(Fail::After);
        assert_eq!(
            doc.write(handle, fixture_individual(), put("d", "4")).await,
            Err(Rejected::Failed)
        );
        doc.write(handle, fixture_individual(), put("e", "5"))
            .await
            .unwrap();

        // every encryption was committed exactly once (the stale one wrote nothing, but it ran);
        // every hydration ran once: the first, and one after each of the two failed commits
        let encryptions = world.cipher.encryptions_of(0);
        assert_eq!(encryptions, 6);
        assert_eq!(world.backend.commits.load(Ordering::SeqCst), encryptions);
        assert_eq!(world.backend.reads.load(Ordering::SeqCst), 3);
        // the commits that landed: a, b, the undecided d, e
        assert_eq!(world.commits(0).await.len(), 4);
        for key in ["a", "b", "d", "e"] {
            assert!(doc.read(handle, get(key)).await.unwrap().is_some(), "{key}");
        }
        assert_eq!(doc.read(handle, get("c")).await.unwrap(), None);

        doc.close(handle);
        drop(doc);
        // (`finish` checks that every encryption was settled once)
        world.finish().await;
    });
}

#[test]
fn a_cancelled_call_stops_and_still_reports() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        // the hydration is held in the backend
        let release = world.backend.hold_next_read();
        let handle = doc.open().await;

        // losing access cancels what is being read: the call's future is dropped...
        doc.send(Input::Notice(Notice {
            readable: Some(false),
            epoch: Some(0),
            ..Notice::default()
        }));
        world.backend.cancelled.notified().await;
        drop(release);

        // ...and the machine heard `Cancelled`, which freed the slot: when access returns it
        // hydrates again and serves a read
        doc.send(Input::Notice(Notice {
            readable: Some(true),
            epoch: Some(0),
            ..Notice::default()
        }));
        assert_eq!(doc.read(handle, get("k")).await.unwrap(), None);
        assert_eq!(world.backend.reads.load(Ordering::SeqCst), 2);

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs content whose key has not arrived and then does (`withheld`).
fn a_parked_document_wakes_when_its_keys_arrive() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("k", "v"))
            .await
            .unwrap();
        doc.close(handle);
        world.stop(0, doc).await;

        // the content is there, the key is not
        world.cipher.withheld.lock().unwrap().insert(0);
        let doc = world.start(0).await;
        let handle = doc.open().await;
        let read = doc.read(handle, get("k"));
        let keys_arrive = async {
            world
                .statuses
                .clone()
                .wait_for(|all| all.get(&0).is_some_and(|status| status.parked()))
                .await
                .unwrap();
            world.cipher.withheld.lock().unwrap().clear();
            doc.send(Input::Notice(Notice {
                readable: Some(true),
                epoch: Some(0),
                ..Notice::default()
            }));
        };
        let (read, ()) = futures::join!(read, keys_arrive);
        assert_eq!(read.unwrap().as_deref(), Some("v"));

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A caller that stops waiting for its handle (its future dropped after the request was sent)
/// leaves the machine an open handle nobody will close, which keeps the document from ever being
/// evictable, and so a draining Hub from ever being drained. The loop closes a handle whose
/// caller is gone.
#[test]
fn a_handle_opened_for_a_caller_that_stopped_waiting_is_closed() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        {
            let open = std::pin::pin!(doc.open());
            // the request is sent on the first poll; the answer is not awaited
            assert!(futures::poll!(open).is_pending());
        }
        // a handle opened and closed after it: the loop has taken the first request (inputs are
        // in order) and the reply found nobody
        let handle = doc.open().await;
        let mut statuses = world.statuses.clone();
        statuses
            .wait_for(|all| all.get(&0).is_some_and(|status| !status.evictable))
            .await
            .unwrap();
        doc.close(handle);
        // with nothing held the document is evictable
        statuses
            .wait_for(|all| all.get(&0).is_some_and(|status| status.evictable))
            .await
            .unwrap();
        drop(doc);
        world.finish().await;
    });
}

/// The live document's heads and a digest of its saved bytes, as one string: what a read that
/// commits nothing must leave alone.
fn fingerprint() -> crate::document::ReadOp<Out> {
    Box::new(|doc| {
        let heads: Vec<String> = doc.get_heads().iter().map(ToString::to_string).collect();
        let saved = doc.save();
        Some(format!(
            "{}|{}|{}",
            heads.join(","),
            saved.len(),
            saved.iter().map(|byte| u64::from(*byte)).sum::<u64>()
        ))
    })
}

fn heads_of(fingerprint: &str) -> Vec<automerge::ChangeHash> {
    fingerprint
        .split('|')
        .next()
        .unwrap()
        .split(',')
        .map(|hash| hash.parse().expect("a change hash"))
        .collect()
}

/// A read that does not wait answers a document that cannot be read now at once, with what it is
/// doing, and is served once it can: parked until the keys arrive, and hydrating until the storage
/// answers.
#[test]
// Fake cipher: needs content whose key has not arrived and then does (`withheld`).
fn a_read_that_does_not_wait_is_refused_while_the_document_is_parked_or_hydrating() {
    local(async {
        let mut world = World::new().await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("k", "v"))
            .await
            .unwrap();
        doc.close(handle);
        world.stop(0, doc).await;

        // hydrating: the storage read is held
        world.cipher.withheld.lock().unwrap().insert(0);
        let release = world.backend.hold_next_read();
        let doc = world.start(0).await;
        let handle = doc.open().await;
        assert_eq!(
            doc.try_read(handle, get("k")).await,
            Err(Rejected::NotYet(NotYet::Hydrating))
        );
        release
            .send(())
            .expect("the hydration waits for the release");

        // parked: the content is there, the key is not
        world
            .statuses
            .clone()
            .wait_for(|all| all.get(&0).is_some_and(|status| status.parked()))
            .await
            .unwrap();
        assert_eq!(
            doc.try_read(handle, get("k")).await,
            Err(Rejected::NotYet(NotYet::Parked))
        );
        // the refusal did not queue the read: nothing is left to be answered after the keys
        world.cipher.withheld.lock().unwrap().clear();
        doc.send(Input::Notice(Notice {
            readable: Some(true),
            epoch: Some(0),
            ..Notice::default()
        }));
        assert_eq!(
            doc.read(handle, get("k")).await.unwrap().as_deref(),
            Some("v")
        );
        assert_eq!(
            doc.try_read(handle, get("k")).await.unwrap().as_deref(),
            Some("v")
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}

/// A read at heads sees the document as it was, and commits nothing: whatever the closure writes
/// to its transaction is rolled back, so the live document's heads and saved bytes, its
/// storage and its later writes are what they would have been had the read never run.
#[test]
fn a_read_at_heads_sees_the_past_and_nothing_it_does_survives() {
    local(async {
        let mut world = World::real(&[0]).await;
        let doc = world.start(0).await;
        let handle = doc.open().await;
        doc.write(handle, fixture_individual(), put("a", "1"))
            .await
            .unwrap();
        let past = heads_of(&doc.read(handle, fingerprint()).await.unwrap().unwrap());
        doc.write(handle, fixture_individual(), put("a", "2"))
            .await
            .unwrap();
        let before = doc.read(handle, fingerprint()).await.unwrap().unwrap();
        let commits = world.commits(0).await.len();

        let seen = doc
            .read_at(
                handle,
                past.clone(),
                Box::new(|tx| {
                    use automerge::ReadDoc;
                    use automerge::transaction::Transactable;
                    let seen = tx
                        .get(automerge::ROOT, "a")
                        .unwrap()
                        .map(|(value, _)| value.as_str().unwrap().to_owned());
                    // scribbles: a new key, an overwritten one, a nested object
                    tx.put(automerge::ROOT, "scribble", "x").unwrap();
                    tx.put(automerge::ROOT, "a", "scribbled").unwrap();
                    tx.put_object(automerge::ROOT, "m", automerge::ObjType::Map)
                        .unwrap();
                    seen
                }),
                true,
            )
            .await
            .unwrap();
        assert_eq!(seen.as_deref(), Some("1"), "the document as of the heads");

        assert_eq!(
            doc.read(handle, fingerprint()).await.unwrap().unwrap(),
            before,
            "heads and saved bytes are untouched"
        );
        assert_eq!(doc.read(handle, get("scribble")).await.unwrap(), None);
        assert_eq!(
            doc.read(handle, get("a")).await.unwrap().as_deref(),
            Some("2")
        );
        assert_eq!(
            world.commits(0).await.len(),
            commits,
            "nothing was committed"
        );

        // a read at the current heads is the same read, and later writes carry on
        let now = heads_of(&before);
        let seen = doc
            .read_at(
                handle,
                now,
                Box::new(|tx| {
                    use automerge::ReadDoc;
                    tx.get(automerge::ROOT, "a")
                        .unwrap()
                        .map(|(value, _)| value.as_str().unwrap().to_owned())
                }),
                false,
            )
            .await
            .unwrap();
        assert_eq!(seen.as_deref(), Some("2"));
        doc.write(handle, fixture_individual(), put("b", "3"))
            .await
            .unwrap();
        assert_eq!(
            doc.read(handle, get("b")).await.unwrap().as_deref(),
            Some("3")
        );
        assert_eq!(doc.read(handle, get("scribble")).await.unwrap(), None);

        // heads the document does not hold: refused, and the closure never runs
        let unheld = automerge::Automerge::new()
            .transact::<_, _, automerge::AutomergeError>(|tx| {
                use automerge::transaction::Transactable;
                tx.put(automerge::ROOT, "other", "doc")?;
                Ok(())
            })
            .unwrap()
            .hash
            .unwrap();
        assert_eq!(
            doc.read_at(
                handle,
                vec![unheld],
                Box::new(|_| panic!("the closure must not run")),
                true
            )
            .await,
            Err(Rejected::UnknownHeads(vec![unheld]))
        );

        doc.close(handle);
        drop(doc);
        world.finish().await;
    });
}
