//! What the loop promises on top of the machine's laws, with every call really run: each
//! locked operation's transaction ends once, keyhive calls and the exclusive lock never overlap,
//! the hub is told of a committed event only when its session may see it, and a prekey shortfall
//! is refilled through the locked path.

use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::future::join_all;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use sedimentree_core::loose_commit::id::CommitId;

use super::world::Author;
use super::world::DOC;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::executor::suite::fresh_db;
use crate::keyhive_boundary::Config as BoundaryConfig;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::Notice;

const SOURCE: u64 = 7;

fn count(trace: &[&str], step: &str) -> usize {
    trace.iter().filter(|seen| **seen == step).count()
}

#[tokio::test]
async fn the_hub_is_told_only_what_a_session_may_see_and_never_its_own_events() {
    let world = World::on(fresh_db().await).await;
    let Scene {
        founder,
        doc,
        events,
    } = world.founded().await;
    let (third, stranger) = (peer().await, peer().await);
    let (intro3, intro4) = (introduction(&third).await, introduction(&stranger).await);
    driven(&world, quick(), async |handle, notices| {
        // the founder's connection, a reader-to-be's and a stranger's
        handle.session_opened(SOURCE, founder.id().into());
        handle.session_opened(1, third.id().into());
        handle.session_opened(2, stranger.id().into());
        handle.name_doc(DOC, doc).await;
        handle.ingest(SOURCE, &events).await.unwrap();
        handle.ingest(SOURCE, &intro3).await.unwrap();
        handle.ingest(SOURCE, &intro4).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // the founder's events brought the document's operations (its epoch moved), and the
        // two introductions only prekeys (no document moved)
        let Notice::EpochMoved { docs } = notices.recv().await.unwrap() else {
            panic!("the first thing the hub hears is the document's epoch moving");
        };
        assert_eq!(docs, [DOC]);
        assert!(
            notices.try_recv().is_err(),
            "what the founder's own connection sent is not sent back, and nobody else may see it yet"
        );

        handle
            .membership(Membership::Add {
                who: third.id().into(),
                resource: MemberedId::DocumentId(doc),
                can: Power::Read,
            })
            .await
            .unwrap();
        let mut told = std::collections::BTreeSet::new();
        let mut moved = None;
        for _ in 0..3 {
            match notices.recv().await.unwrap() {
                Notice::Notify { session, events } => {
                    assert!(!events.is_empty());
                    told.insert(session);
                }
                Notice::EpochMoved { docs } => {
                    assert!(moved.replace(docs).is_none(), "one move per commit");
                }
                Notice::Barrier(_) => unreachable!("nobody asked for one"),
            }
        }
        assert_eq!(
            moved,
            Some(vec![DOC]),
            "the addition moved the document's epoch and its readers"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            told,
            [SOURCE, 1].into(),
            "the founder (an admin) and the new reader are told; the stranger is not"
        );
        assert!(notices.try_recv().is_err(), "each is told once");
    })
    .await;
}

/// The barrier behind `sync_keyhive_with_peer` (the Hub "has been told"): a [`Notice::Barrier`] is
/// sent behind every notice that was sent before the request, so a reader that answers it has
/// handed on the commit's [`Notice::EpochMoved`] that an ingest answered before the request. Missed
/// before because nothing could ask whether the notice pump had caught up with a commit: the
/// notice follows the commit by a task hop.
#[tokio::test]
async fn a_barrier_comes_behind_the_epoch_move_of_every_commit_that_was_answered_before_it() {
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    driven(&world, quick(), async |handle, notices| {
        handle.name_doc(DOC, doc).await;
        handle.session_opened(SOURCE, peer().await.id().into());
        // the ingest is answered once it committed, and its move is already on the channel
        handle.ingest(SOURCE, &events).await.unwrap();
        let (barrier, seen) = futures::join!(handle.notices_handed_on(), async {
            let mut before = Vec::new();
            loop {
                match notices.recv().await.unwrap() {
                    Notice::Barrier(reply) => {
                        reply.send(()).unwrap();
                        return before;
                    }
                    other => before.push(other),
                }
            }
        });
        let () = barrier;
        assert!(
            seen.iter()
                .any(|notice| matches!(notice, Notice::EpochMoved { docs } if docs == &[DOC])),
            "the move of the commit answered before the barrier was asked for came before it: {seen:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn every_transaction_ends_once_and_a_refusal_always_reopens() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let add = Membership::Add {
        who: third.id().into(),
        resource: MemberedId::DocumentId(scene.doc),
        can: Power::Read,
    };
    let trace = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        handle.ingest(SOURCE, &scene.events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        for refuse in [false, true, false, true, true, false] {
            world.hive.refuse_runs.store(refuse, Ordering::SeqCst);
            let answer = handle.membership(add).await;
            assert_eq!(answer.is_err(), refuse);
        }
        world.hive.trace.lock().unwrap().clone()
    })
    .await
    .0;
    // (the first transaction is the refill the machine runs at start, the prekeys being below its
    // floor)
    assert_eq!(
        count(&trace, "begin"),
        count(&trace, "commit") + count(&trace, "rollback"),
        "every transaction ends once: {trace:?}"
    );
    assert_eq!(
        count(&trace, "rollback"),
        3,
        "the three refused operations: {trace:?}"
    );
    assert_eq!(
        count(&trace, "reopen"),
        3,
        "each rollback is followed by a reopen: {trace:?}"
    );
}

#[tokio::test]
async fn keyhive_calls_and_locked_operations_never_overlap_under_load() {
    let world = World::on(fresh_db().await).await;
    let scene = world.founded().await;
    let third = peer().await;
    let intro = introduction(&third).await;
    let resource = MemberedId::DocumentId(scene.doc);
    let (answers, exit) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        handle.ingest(SOURCE, &scene.events).await.unwrap();
        handle.ingest(SOURCE, &intro).await.unwrap();
        // The hive panics if a keyhive call starts under the exclusive lock or the lock is taken
        // with a call in flight, so finishing is the check.
        let mut encryptions = Vec::new();
        for n in 0..6 {
            let change = Author::new().change(&format!("k{n}"));
            encryptions.push(handle.prepare_encrypt(DOC, vec![change]));
        }
        let decryptions = (0..3)
            .map(|_| {
                handle.decrypt(
                    DOC,
                    vec![Sealed {
                        kind: Kind::Commit,
                        head: CommitId::new([0; 32]),
                        parents: Default::default(),
                        blob: vec![0; 4],
                    }],
                )
            })
            .collect::<Vec<_>>();
        let changes = [
            Membership::Add {
                who: third.id().into(),
                resource,
                can: Power::Edit,
            },
            Membership::Revoke {
                who: third.id().into(),
                resource,
                retain_others: false,
            },
            Membership::Add {
                who: third.id().into(),
                resource,
                can: Power::Read,
            },
        ];
        handle.evict(DOC);
        let locked = join_all(changes.map(|change| handle.membership(change)));
        let (encrypted, decrypted, locked) =
            futures::join!(join_all(encryptions), join_all(decryptions), locked);
        for change in encrypted.iter().flatten() {
            handle.settle(change.token, false);
        }
        (encrypted.len(), decrypted, locked)
    })
    .await;
    assert_eq!(answers.0, 6);
    assert!(answers.1.iter().all(|outcome| *outcome == Err(Refused)));
    assert!(answers.2.iter().all(Result::is_ok));
    assert!(matches!(exit, crate::keyhive_driver::Exit::Closed));
    assert_eq!(world.hive.shared_calls.load(Ordering::SeqCst), 0);
}

/// Law 9 of the driver skeleton (`big_automata::kit::calls`), for this loop: an inline await of
/// the loop never starves a pooled call that holds the lock it needs. Evicting a document waits
/// for keyhive's loading lock, which a pooled hydration of another document holds across its
/// store reads. The loop ran that wait inline, so an eviction asked while a hydration was in
/// flight waited for a call nobody polled. Missed because no test asked for an eviction beside
/// a hydration of another document: they evicted the document they had just used.
#[tokio::test]
async fn law_9_an_eviction_does_not_starve_a_hydration_that_holds_the_loading_lock() {
    use keyhive_core::principal::document::id::DocumentId;
    use keyhive_crypto::identifier::Identifier;

    const OTHER: crate::coordinator::DocId = DOC + 1;
    let world = World::on(fresh_db().await).await;
    let Scene { doc, events, .. } = world.founded().await;
    let other = peer().await;
    let sealed = || {
        vec![Sealed {
            kind: Kind::Commit,
            head: CommitId::new([0; 32]),
            parents: Default::default(),
            blob: vec![0; 4],
        }]
    };
    let (_, exit) = driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, doc).await;
        handle
            .name_doc(OTHER, DocumentId::from(Identifier::from(other.id())))
            .await;
        handle.ingest(SOURCE, &events).await.unwrap();
        // the first document is loaded: an eviction of it is a command of the machine
        assert_eq!(handle.decrypt(DOC, sealed()).await, Err(Refused));
        // an eviction asked while another document's hydration is in flight
        let (decrypted, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            futures::join!(handle.decrypt(OTHER, sealed()), async {
                handle.evict(DOC);
            })
        })
        .await
        .expect("an eviction waited for a hydration that nobody polled");
        assert_eq!(decrypted, Err(Refused));
        // the loop is alive: it answers
        assert_eq!(handle.decrypt(DOC, sealed()).await, Err(Refused));
    })
    .await;
    assert!(matches!(exit, crate::keyhive_driver::Exit::Closed));
}

#[tokio::test]
async fn a_prekey_shortfall_is_refilled_in_a_locked_operation() {
    let mut world = World::on(fresh_db().await).await;
    let have = world.hive.prekeys(world.us).await.unwrap();
    let floor = have + 3;
    let config = BoundaryConfig {
        prekey_floor: floor,
        ..quick()
    };
    driven(&world, config, async |handle, _| {
        // the individual's machine starts with its first use (here a read of its card), which
        // reads how many prekeys it has
        handle
            .serve(crate::keyhive_boundary::ServeRequest::ContactCard)
            .await
            .unwrap();
        // each refill adds a prekey and is a locked operation of its own until the floor is
        // restored, and the loop ends with the handle, so wait for the last one to commit
        // (the trace is read, not the keyhive: a read of the keyhive is a shared call, which the
        // test would make outside the machine's lock while a refill holds it)
        loop {
            let (runs, commits) = {
                let trace = world.hive.trace.lock().unwrap();
                (count(&trace, "run"), count(&trace, "commit"))
            };
            if runs == commits && runs >= floor - have {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        world.hive.prekeys(world.us).await.unwrap() >= floor,
        "the refills restored the floor"
    );
    world.restart().await;
    assert!(
        world.hive.prekeys(world.us).await.unwrap() >= floor,
        "the refill was committed: an instance opened from the store has the prekeys"
    );
}
