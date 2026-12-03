//! The driver laws: every command runs once, every outcome reports once, a cancelled call still
//! reports, and a parked document wakes when its keys arrive.
//!
//! A call reported twice, or a call id issued twice, panics the loop (`Aborts::finish` and
//! `Aborts::track`), so a run that completes is also a check of those two; what the tests below
//! add is what the stand-ins can count.

use super::*;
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
        doc.write(handle, put("a", "1")).await.unwrap();
        world.cipher.bump_epoch_after_next_encryption(0);
        doc.write(handle, put("b", "2")).await.unwrap();
        world.backend.fail_next(Fail::Before);
        assert_eq!(
            doc.write(handle, put("c", "3")).await,
            Err(Rejected::Failed)
        );
        world.backend.fail_next(Fail::After);
        assert_eq!(
            doc.write(handle, put("d", "4")).await,
            Err(Rejected::Failed)
        );
        doc.write(handle, put("e", "5")).await.unwrap();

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
        doc.write(handle, put("k", "v")).await.unwrap();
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
