//! Tests of [`Hub`], by hand: one named test per law, each on the smallest case that shows it.
//! The laws are in the [parent module](super); the simulation in [`super::sim`] is where they
//! meet the real Document and Write coordinator machines, faults and disorder.

use std::collections::BTreeMap;

use crate::document::tests::writer;
use big_automata::sessions::interest::Tier;

use super::*;

type H = Hub<u8, u8>;

fn hub() -> H {
    hub_with(Config {
        catch_up: 2,
        window: 2,
        ..Config::default()
    })
}

fn hub_with(config: Config) -> H {
    Hub::new(
        config,
        Boot {
            cursor: 0,
            nonce: [7; 16],
        },
    )
}

fn flush(hub: &mut H, now: Instant) -> Vec<Command<u8, u8>> {
    let mut out = vec![];
    hub.flush(now, &mut out);
    out
}

fn settled(consumed: u64, catching_up: bool, parked: bool, evictable: bool) -> Report {
    Report::Status(Status {
        consumed,
        catching_up,
        blocked: parked.then(|| Arc::from([ContentRef([7; 32])])),
        evictable,
    })
}

fn stale(doc: DocId, rev: Rev) -> FeedRow {
    FeedRow {
        doc,
        rev,
        frontier_rev: 0,
        epoch_behind: false,
        readable: true,
        heads: true,
    }
}

fn starts(out: &[Command<u8, u8>]) -> Vec<(DocId, u64)> {
    out.iter()
        .filter_map(|c| match c {
            Command::StartDocument {
                doc, generation, ..
            } => Some((*doc, *generation)),
            _ => None,
        })
        .collect()
}

#[test]
fn law_1_one_document_per_id_and_a_new_generation_for_each_start() {
    let now = Instant::now();
    let mut h = hub();
    h.demand(1).unwrap();
    h.demand(1).unwrap();
    let [(_, g1)] = starts(&flush(&mut h, now))[..] else {
        panic!("one machine for two demands")
    };
    h.undemand(1);
    h.undemand(1);
    h.reported(1, g1, settled(0, false, false, true));
    h.reported(1, g1, Report::Evictable);
    assert_eq!(
        flush(&mut h, now),
        vec![Command::StopDocument {
            doc: 1,
            generation: g1
        }]
    );
    // wanted while the stop is out: nothing starts until the driver says the machine is gone
    h.demand(1).unwrap();
    assert!(starts(&flush(&mut h, now)).is_empty());
    h.reported(1, g1, Report::Stopped);
    let [(_, g2)] = starts(&flush(&mut h, now))[..] else {
        panic!("a successor starts once the machine is gone")
    };
    assert!(g2 > g1, "a later start is a later generation");
}

#[test]
fn law_2_stop_only_when_evictable_unwanted_and_granted() {
    let now = Instant::now();
    let mut h = hub();
    h.demand(1).unwrap();
    let [(_, g)] = starts(&flush(&mut h, now))[..] else {
        panic!()
    };
    // evictable and past its TTL, but a handle is held
    h.reported(1, g, settled(0, false, false, true));
    h.reported(1, g, Report::Evictable);
    assert!(flush(&mut h, now).is_empty());
    h.undemand(1);
    assert_eq!(
        flush(&mut h, now),
        vec![Command::StopDocument {
            doc: 1,
            generation: g
        }]
    );
    // the machine was busy when the request reached it: it runs on, and is not trusted until it
    // reports again
    h.reported(1, g, Report::StopRefused);
    assert_eq!(h.doc(1).generation, Some(g));
    h.reported(1, g, Report::Evictable);
    assert!(flush(&mut h, now).is_empty(), "no status since the refusal");
    h.reported(1, g, settled(0, false, false, true));
    h.reported(1, g, Report::Evictable);
    assert_eq!(
        flush(&mut h, now),
        vec![Command::StopDocument {
            doc: 1,
            generation: g
        }]
    );
    // a status that is out of date (a notice is unconsumed) is not trusted
    h.reported(1, g, Report::Stopped);
    h.demand(2).unwrap();
    let [(_, g)] = starts(&flush(&mut h, now))[..] else {
        panic!()
    };
    h.reported(2, g, settled(0, false, false, true));
    h.reported(2, g, Report::Evictable);
    h.interest_acquired(Subject::Doc {
        by: [0; 32],
        doc: 2,
    })
    .unwrap();
    h.interest_released(Subject::Doc {
        by: [0; 32],
        doc: 2,
    });
    h.undemand(2);
    assert!(
        flush(&mut h, now)
            .iter()
            .all(|c| !matches!(c, Command::StopDocument { .. })),
        "the machine has not yet consumed the notice that may make it busy"
    );
}

#[test]
fn law_3_a_stale_readable_document_is_started_and_caught_up() {
    let now = Instant::now();
    let mut h = hub();
    h.feed(stale(1, 5));
    let out = flush(&mut h, now);
    let [(doc, g)] = starts(&out)[..] else {
        panic!("{out:?}")
    };
    assert_eq!(doc, 1);
    assert_eq!(h.doc(1).catch, Some(Catch::Running));
    assert_eq!(h.doc(1).unsettled, Some(5));
    // still catching up: nothing ends
    h.reported(1, g, settled(0, true, false, false));
    assert_eq!(h.doc(1).catch, Some(Catch::Running));
    h.reported(1, g, settled(0, false, false, true));
    assert_eq!(h.doc(1).catch, None);
    assert!(
        flush(&mut h, now).is_empty(),
        "the feed is not complete through 5"
    );
    h.feed_complete(5);
    assert_eq!(flush(&mut h, now), vec![Command::SaveCursor { rev: 5 }]);
    // a row that is not stale starts nothing
    h.feed(FeedRow {
        doc: 2,
        rev: 6,
        frontier_rev: 6,
        epoch_behind: false,
        readable: true,
        heads: true,
    });
    h.feed(FeedRow {
        doc: 3,
        rev: 7,
        frontier_rev: 0,
        epoch_behind: false,
        readable: false,
        heads: true,
    });
    h.feed_complete(7);
    assert_eq!(
        flush(&mut h, now),
        vec![Command::SaveCursor { rev: 7 }],
        "rows with nothing to do only move the cursor"
    );
}

#[test]
fn law_6_catch_up_is_bounded_and_queued_documents_start_as_slots_free() {
    let now = Instant::now();
    let mut h = hub();
    for doc in 1..=3 {
        h.feed(stale(doc, doc));
    }
    let out = flush(&mut h, now);
    let started = starts(&out);
    assert_eq!(started.len(), 2);
    assert_eq!(h.catching_up(), 2);
    assert_eq!(h.doc(3).catch, Some(Catch::Queued));
    let (first, g) = started[0];
    h.reported(first, g, settled(0, false, false, true));
    let out = flush(&mut h, now);
    assert_eq!(
        starts(&out).iter().map(|s| s.0).collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(h.catching_up(), 2);
}

#[test]
fn law_4_a_parked_document_wakes_on_its_epoch_move_and_not_before() {
    let now = Instant::now();
    let mut h = hub();
    h.feed(stale(1, 5));
    let [(_, g)] = starts(&flush(&mut h, now))[..] else {
        panic!()
    };
    h.reported(1, g, settled(0, false, true, true));
    assert_eq!(h.doc(1).catch, Some(Catch::Parked));
    // a parked document holds no slot, and its row's mark settled
    assert_eq!(h.catching_up(), 0);
    assert_eq!(h.doc(1).unsettled, None);
    h.epoch_moved(EpochMove {
        doc: 1,
        readable: true,
        epoch: 0,
        frontier_epoch: 0,
        heads: true,
        tree_rev: 5,
        frontier_rev: 0,
    });
    assert_eq!(h.doc(1).catch, Some(Catch::Queued));
    let out = flush(&mut h, now);
    assert_eq!(h.doc(1).catch, Some(Catch::Running), "{out:?}");
    // the document stopped being readable: it leaves catch-up
    h.epoch_moved(EpochMove {
        doc: 1,
        readable: false,
        epoch: 0,
        frontier_epoch: 0,
        heads: true,
        tree_rev: 5,
        frontier_rev: 0,
    });
    assert_eq!(h.doc(1).catch, None);
}

#[test]
fn law_15_a_document_out_of_the_heads_scope_is_never_caught_up_and_the_scope_moving_starts_or_stops_it()
 {
    let now = Instant::now();
    let mut h = hub();
    // stale and readable, but out of the scope: nothing is started and nothing is owed
    h.feed(FeedRow {
        doc: 1,
        rev: 3,
        frontier_rev: 0,
        epoch_behind: false,
        readable: true,
        heads: false,
    });
    assert!(starts(&flush(&mut h, now)).is_empty());
    assert_eq!(h.doc(1).catch, None);
    assert_eq!(h.catching_up(), 0);

    // the scope widens to take it in: it is stale, so it is caught up
    h.epoch_moved(EpochMove {
        doc: 1,
        epoch: 0,
        frontier_epoch: 0,
        readable: true,
        heads: true,
        tree_rev: 3,
        frontier_rev: 0,
    });
    let out = flush(&mut h, now);
    let [(1, generation)] = starts(&out)[..] else {
        panic!("the document that entered the scope starts: {out:?}")
    };
    assert_eq!(h.doc(1).catch, Some(Catch::Running));

    // the scope narrows again: the pursuit ends and the running Document is told
    h.epoch_moved(EpochMove {
        doc: 1,
        epoch: 0,
        frontier_epoch: 0,
        readable: true,
        heads: false,
        tree_rev: 3,
        frontier_rev: 0,
    });
    assert_eq!(h.doc(1).catch, None);
    assert_eq!(h.catching_up(), 0);
    let told: Vec<_> = flush(&mut h, now)
        .into_iter()
        .filter_map(|command| match command {
            Command::ToDocument {
                doc: 1,
                generation: g,
                input: ToDoc::Notice(notice),
            } if g == generation => notice.heads,
            _ => None,
        })
        .collect();
    // (the first move reached no running Document: the one it started reads the catalog itself)
    assert_eq!(
        told,
        vec![false],
        "the running Document is told it left the scope"
    );

    // a later row of the document, still out of the scope, owes it nothing either
    h.feed(FeedRow {
        doc: 1,
        rev: 4,
        frontier_rev: 0,
        epoch_behind: false,
        readable: true,
        heads: false,
    });
    assert_eq!(h.doc(1).catch, None);
}

#[test]
fn law_5_a_keyhive_epoch_starts_nothing() {
    let now = Instant::now();
    let mut h = hub();
    // a document nobody holds, and one that is not stale
    h.epoch_moved(EpochMove {
        epoch: 0,
        frontier_epoch: 0,
        doc: 1,
        readable: true,
        heads: true,
        tree_rev: 5,
        frontier_rev: 5,
    });
    assert!(flush(&mut h, now).is_empty());
    assert_eq!(h.doc(1).generation, None);
}

#[test]
fn law_7_the_cursor_waits_for_the_oldest_unsettled_row() {
    let now = Instant::now();
    let mut h = hub();
    h.feed(stale(1, 1));
    h.feed(FeedRow {
        doc: 2,
        rev: 2,
        frontier_rev: 2,
        epoch_behind: false,
        readable: true,
        heads: true,
    });
    let out = flush(&mut h, now);
    assert!(
        out.iter().all(|c| !matches!(c, Command::SaveCursor { .. })),
        "row 2 is settled but row 1 is not: {out:?}"
    );
    h.feed_complete(2);
    assert!(flush(&mut h, now).is_empty(), "row 1 is still unsettled");
    let g = h.doc(1).generation.unwrap();
    h.reported(1, g, settled(0, false, false, true));
    assert_eq!(flush(&mut h, now), vec![Command::SaveCursor { rev: 2 }]);
    // the rows of one revision arrive one by one: the cursor waits for the revision to complete
    h.feed(FeedRow {
        doc: 4,
        rev: 3,
        frontier_rev: 3,
        epoch_behind: false,
        readable: true,
        heads: true,
    });
    assert!(flush(&mut h, now).is_empty());
    h.feed(FeedRow {
        doc: 5,
        rev: 3,
        frontier_rev: 3,
        epoch_behind: false,
        readable: true,
        heads: true,
    });
    h.feed_complete(3);
    assert_eq!(flush(&mut h, now), vec![Command::SaveCursor { rev: 3 }]);
    assert_eq!(h.saved_cursor(), 3);
}

#[test]
fn law_8_notices_coalesce_inside_the_window() {
    let now = Instant::now();
    let mut h = hub_with(Config {
        window: 1,
        ..Config::default()
    });
    h.demand(1).unwrap();
    let g = h.doc(1).generation.unwrap();
    flush(&mut h, now);
    for rev in 1..=3 {
        h.feed(stale(1, rev));
    }
    h.interest_acquired(Subject::Doc {
        by: [0; 32],
        doc: 1,
    })
    .unwrap();
    let sent = flush(&mut h, now)
        .into_iter()
        .filter(|c| matches!(c, Command::ToDocument { .. }))
        .count();
    assert_eq!(sent, 1, "one notice fits the window");
    assert_eq!(h.doc(1).in_flight, 1);
    // it consumes the first: the rest goes as one notice, with the latest of everything
    h.reported(1, g, settled(1, true, false, false));
    let out = flush(&mut h, now);
    let notices: Vec<_> = out
        .iter()
        .filter_map(|c| match c {
            Command::ToDocument {
                input: ToDoc::Notice(notice),
                ..
            } => Some(*notice),
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        vec![Notice {
            tree: Some(3),
            readable: None,
            epoch: None,
            heads: None,
            acquired: 1,
            released: 0,
        }]
    );
}

#[test]
fn law_9_rounds_coalesce_defer_and_resolve_once() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, Some(10));
    h.keyhive_wanted(&1, &0, Some(11));
    h.keyhive_wanted(&1, &0, None);
    h.keyhive_wanted(&1, &0, Some(12));
    let out = flush(&mut h, now);
    let [Command::StartRound { call, .. }] = out
        .iter()
        .filter(|c| matches!(c, Command::StartRound { .. }))
        .cloned()
        .collect::<Vec<_>>()[..]
    else {
        panic!("one round for the peer: {out:?}")
    };
    // the round completes ahead of the admitted head: it is deferred, nobody is told yet
    h.round_done(Instant::now(), call, RoundResult::Done(5));
    assert!(matches!(
        h.round_of(&1, &0),
        Some(rounds::RoundState::Deferred { .. })
    ));
    assert!(
        flush(&mut h, now)
            .iter()
            .all(|c| !matches!(c, Command::RoundResolved { .. }))
    );
    h.admission_advanced(5);
    let out = flush(&mut h, now);
    let resolved: Vec<_> = out
        .iter()
        .filter_map(|c| match c {
            Command::RoundResolved { waiter, end } => Some((*waiter, *end)),
            _ => None,
        })
        .collect();
    assert_eq!(
        resolved,
        vec![(10, RoundEnd::Reconciled)],
        "only the admitted waiter; the rest wait for the next round"
    );
    assert_eq!(
        out.iter()
            .filter(|c| matches!(c, Command::StartRound { .. }))
            .count(),
        1,
        "one follow-up round for everything that arrived meanwhile"
    );
}

/// The resolutions of `out`, in order.
fn resolutions(out: &[Command<u8, u8>]) -> Vec<(Waiter, RoundEnd)> {
    out.iter()
        .filter_map(|c| match c {
            Command::RoundResolved { waiter, end } => Some((*waiter, *end)),
            _ => None,
        })
        .collect()
}

fn rounds_started(out: &[Command<u8, u8>]) -> Vec<CallId> {
    out.iter()
        .filter_map(|c| match c {
            Command::StartRound { call, .. } => Some(*call),
            _ => None,
        })
        .collect()
}

/// Law 9b. The old `KeyhiveSyncWaiterGuard`: a waiter that gave up is forgotten, and the
/// follow-up round that the wants that arrived during a round ask for starts only if somebody
/// who still waits, or a notification, asks for it. The round in flight is not aborted. Missed
/// before because the Hub had no way to say that a caller left: a dropped `reconcile` kept its
/// waiter in the queue, and the round that followed ran for nobody.
#[test]
fn law_9b_a_cancelled_waiter_starts_no_round_and_is_never_resolved() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, Some(10));
    let [first] = rounds_started(&flush(&mut h, now))[..] else {
        panic!("one round");
    };
    // 11 queues for the next round and gives up; 10 (admitted) gives up too, mid-round
    h.keyhive_wanted(&1, &0, Some(11));
    h.keyhive_cancelled(11);
    h.keyhive_cancelled(10);
    h.round_done(Instant::now(), first, RoundResult::Done(0));
    let out = flush(&mut h, now);
    assert_eq!(resolutions(&out), vec![], "nobody waits: {out:?}");
    assert!(
        rounds_started(&out).is_empty(),
        "and no round starts for nobody"
    );
    assert_eq!(h.round_of(&1, &0), Some(rounds::RoundState::Idle));

    // a waiter that gave up beside one that did not, and a notification: one round, for them
    h.keyhive_wanted(&1, &0, Some(20));
    let [second] = rounds_started(&flush(&mut h, now))[..] else {
        panic!("one round");
    };
    h.keyhive_wanted(&1, &0, Some(21));
    h.keyhive_wanted(&1, &0, Some(22));
    h.keyhive_wanted(&1, &0, None);
    h.keyhive_cancelled(21);
    h.round_done(Instant::now(), second, RoundResult::Done(0));
    let out = flush(&mut h, now);
    assert_eq!(resolutions(&out), vec![(20, RoundEnd::Reconciled)]);
    let [third] = rounds_started(&out)[..] else {
        panic!("one follow-up round for 22 and the notification: {out:?}");
    };
    h.round_done(Instant::now(), third, RoundResult::Done(0));
    assert_eq!(
        resolutions(&flush(&mut h, now)),
        vec![(22, RoundEnd::Reconciled)],
        "21 gave up and is not resolved"
    );
    // a cancel of a waiter that was already resolved changes nothing
    h.keyhive_cancelled(22);
}

/// A round that outlives `Config::slow_round` is reported once (old `report_unresolved_keyhive_round`,
/// `hub.rs:3480`), and keeps running: no deadline, nobody resolved. The next round is reported
/// afresh. Missed before because nothing reported a stuck round at all, so a round that never
/// answered kept every waiter of the peer waiting with no line in the log.
#[test]
fn a_round_that_outlives_the_slow_threshold_is_reported_once_and_runs_on() {
    let slow = Duration::from_secs(60);
    let mut h = hub_with(Config {
        slow_round: slow,
        ..Config::default()
    });
    let t0 = Instant::now();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, Some(1));
    let slow_reports = |out: &[Command<u8, u8>]| {
        out.iter()
            .filter(|c| matches!(c, Command::RoundSlow { .. }))
            .count()
    };
    let [call] = rounds_started(&flush(&mut h, t0))[..] else {
        panic!("one round");
    };
    assert_eq!(
        h.next_due(),
        Some(t0 + slow),
        "the Hub asks to be woken when the round turns slow"
    );
    assert_eq!(
        slow_reports(&flush(&mut h, t0 + slow - Duration::from_secs(1))),
        0
    );
    let out = flush(&mut h, t0 + slow);
    assert!(
        out.iter().any(|c| matches!(
            c,
            Command::RoundSlow { call: c, admitted: 1, waiting: 0, .. } if *c == call
        )),
        "{out:?}"
    );
    assert_eq!(
        slow_reports(&flush(&mut h, t0 + slow * 5)),
        0,
        "once per round"
    );
    assert!(
        resolutions(&flush(&mut h, t0 + slow * 5)).is_empty(),
        "nobody is resolved by it"
    );
    // the round still completes and resolves its waiter
    h.round_done(Instant::now(), call, RoundResult::Done(0));
    assert_eq!(
        resolutions(&flush(&mut h, t0 + slow * 6)),
        vec![(1, RoundEnd::Reconciled)]
    );
    // the next round has its own clock
    h.keyhive_wanted(&1, &0, Some(2));
    let [_next] = rounds_started(&flush(&mut h, t0 + slow * 7))[..] else {
        panic!("one round");
    };
    assert_eq!(slow_reports(&flush(&mut h, t0 + slow * 7 + slow)), 1);
}

/// Every way a wait for a round ends is its own [`RoundEnd`], so a caller can tell what to do.
#[test]
fn a_wait_for_a_round_ends_typed() {
    let now = Instant::now();
    let mut h = hub();
    // not connected
    h.keyhive_wanted(&1, &0, Some(1));
    assert_eq!(
        resolutions(&flush(&mut h, now)),
        vec![(1, RoundEnd::NotConnected)]
    );
    h.peer_connected(1, 0, 1);
    // a round that failed, and why
    h.keyhive_wanted(&1, &0, Some(2));
    let [call] = rounds_started(&flush(&mut h, now))[..] else {
        panic!("one round");
    };
    h.round_done(
        Instant::now(),
        call,
        RoundResult::Failed(RoundFailure::NoContactCard),
    );
    assert_eq!(
        resolutions(&flush(&mut h, now)),
        vec![(2, RoundEnd::Failed(RoundFailure::NoContactCard))]
    );
    // the connection lost while a round waited
    h.keyhive_wanted(&1, &0, Some(3));
    flush(&mut h, now);
    h.peer_disconnected(&1, &0, 1);
    assert_eq!(
        resolutions(&flush(&mut h, now)),
        vec![(3, RoundEnd::PeerLost)]
    );
    // draining
    h.drain();
    h.keyhive_wanted(&1, &0, Some(4));
    assert_eq!(
        resolutions(&flush(&mut h, now)),
        vec![(4, RoundEnd::Draining)]
    );
}

#[test]
fn law_10_draining_ends_when_nothing_is_in_flight_and_says_so_once() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, Some(1));
    h.demand(1).unwrap();
    let g = h.doc(1).generation.unwrap();
    let out = flush(&mut h, now);
    let call = out
        .iter()
        .find_map(|c| match c {
            Command::StartRound { call, .. } => Some(*call),
            _ => None,
        })
        .unwrap();
    let dial = out
        .iter()
        .find_map(|c| match c {
            Command::Dial { call, .. } => Some(*call),
            _ => None,
        })
        .expect("the default session is dialed");
    h.drain();
    assert_eq!(h.demand(2), Err(Draining));
    let out = flush(&mut h, now);
    assert!(out.contains(&Command::CancelRound { call }));
    assert!(out.contains(&Command::RoundResolved {
        waiter: 1,
        end: RoundEnd::Draining
    }));
    assert!(
        !h.drained(),
        "the round, the dial and the machine are still out"
    );
    h.round_done(Instant::now(), call, RoundResult::Cancelled);
    h.dialed(now, dial, false);
    h.undemand(1);
    assert!(
        flush(&mut h, now)
            .iter()
            .all(|c| !matches!(c, Command::Drained))
    );
    h.reported(1, g, settled(0, false, false, true));
    let out = flush(&mut h, now);
    assert!(
        out.contains(&Command::StopDocument {
            doc: 1,
            generation: g
        }),
        "{out:?}"
    );
    assert!(
        !out.contains(&Command::Drained),
        "the stop is not yet answered"
    );
    h.reported(1, g, Report::Stopped);
    let out = flush(&mut h, now);
    assert!(out.contains(&Command::Drained));
    assert!(h.drained());
    assert!(flush(&mut h, now).is_empty(), "once");
}

#[test]
fn law_11_routes_follow_standing_through_the_wiring() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.interest_acquired(Subject::Doc {
        by: [0; 32],
        doc: 7,
    })
    .unwrap();
    let eligible: BTreeMap<(u8, u8), Tier> = [((1, 0), Tier::Default)].into();
    h.standing(
        Subject::Doc {
            by: [0; 32],
            doc: 7,
        },
        eligible,
    );
    let out = flush(&mut h, now);
    let call = out
        .iter()
        .find_map(|c| match c {
            Command::Dial { call, .. } => Some(*call),
            _ => None,
        })
        .expect("the default session is dialed");
    h.dialed(now, call, true);
    let out = flush(&mut h, now);
    assert!(
        out.contains(&Command::AddRoute {
            subject: Subject::Doc {
                by: [0; 32],
                doc: 7
            },
            peer: 1,
            principal: 0
        }),
        "{out:?}"
    );
    h.standing(
        Subject::Doc {
            by: [0; 32],
            doc: 7,
        },
        BTreeMap::new(),
    );
    let out = flush(&mut h, now);
    assert!(
        out.contains(&Command::RemoveRoute {
            subject: Subject::Doc {
                by: [0; 32],
                doc: 7
            },
            peer: 1,
            principal: 0
        }),
        "{out:?}"
    );
}

/// A document is wanted by two individuals of the node: each owner's interest is a subject of its
/// own, routed over the sessions that stand for that owner, so one owner's standing never
/// replaces the other's (`standing` is a full replacement per subject), while the one Document
/// machine is demanded by both and is kept for as long as either holds its lease.
#[test]
fn law_11_two_owners_of_one_document_are_two_interests_each_routed_by_its_own_standing() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.peer_connected(1, 1, 2);
    let first = Subject::Doc {
        by: [1; 32],
        doc: 7,
    };
    let second = Subject::Doc {
        by: [2; 32],
        doc: 7,
    };
    h.interest_acquired(first).unwrap();
    h.interest_acquired(second).unwrap();
    assert_eq!(h.doc(7).demand, 2, "both owners demand the one document");
    h.standing(first, [((1, 0), Tier::Default)].into());
    h.standing(second, [((1, 1), Tier::Default)].into());
    let out = flush(&mut h, now);
    assert_eq!(starts(&out).len(), 1, "one machine serves both owners");
    let dials: Vec<_> = out
        .iter()
        .filter_map(|command| match command {
            Command::Dial { call, .. } => Some(*call),
            _ => None,
        })
        .collect();
    assert_eq!(dials.len(), 2, "each owner's session is dialed: {out:?}");
    for call in dials {
        h.dialed(now, call, true);
    }
    flush(&mut h, now);
    assert_eq!(h.routed(&first), vec![(1, 0)]);
    assert_eq!(h.routed(&second), vec![(1, 1)]);

    // the first owner loses its standing: only its route goes
    h.standing(first, BTreeMap::new());
    let out = flush(&mut h, now);
    assert!(out.contains(&Command::RemoveRoute {
        subject: first,
        peer: 1,
        principal: 0
    }));
    assert!(
        !out.iter().any(
            |command| matches!(command, Command::RemoveRoute { subject, .. } if *subject == second)
        ),
        "{out:?}"
    );
    assert_eq!(h.routed(&second), vec![(1, 1)]);

    // and releasing its lease leaves the document demanded by the second
    h.interest_released(first);
    assert_eq!(h.doc(7).demand, 1);
    assert!(
        flush(&mut h, now)
            .iter()
            .all(|command| !matches!(command, Command::StopDocument { .. })),
        "the second owner still wants the document"
    );
    assert_eq!(h.routed(&second), vec![(1, 1)]);
}

/// Law 17: an interest in a document is routed to the sessions that stand over it whether the
/// Hub holds a view of the document or only names it by its keyhive id, and the route is the
/// lease's: it is withdrawn once the lease has been dropped for the grace, and only that
/// subject's. A session that is lost takes its routes with it silently, and the interest routes
/// again once the session opens (the node asks its peer for the object again).
#[test]
fn law_17_a_document_interest_is_routed_withdrawn_with_its_lease_and_routed_again_after_a_lost_session()
 {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    let absent = Subject::Absent {
        by: [0; 32],
        doc: [9; 32],
    };
    let held = Subject::Doc {
        by: [0; 32],
        doc: 7,
    };
    for subject in [absent, held] {
        h.interest_acquired(subject).unwrap();
        h.standing(subject, [((1, 0), Tier::Default)].into());
    }
    let dial = |out: &[Command<u8, u8>]| {
        out.iter()
            .find_map(|c| match c {
                Command::Dial { call, .. } => Some(*call),
                _ => None,
            })
            .expect("the default session is dialed")
    };
    let routes = |out: &[Command<u8, u8>], subject| {
        (
            out.contains(&Command::AddRoute {
                subject,
                peer: 1,
                principal: 0,
            }),
            out.contains(&Command::RemoveRoute {
                subject,
                peer: 1,
                principal: 0,
            }),
        )
    };
    let out = flush(&mut h, now);
    h.dialed(now, dial(&out), true);
    let out = flush(&mut h, now);
    for subject in [absent, held] {
        assert_eq!(routes(&out, subject), (true, false), "{subject:?}: {out:?}");
        assert_eq!(h.routed(&subject), vec![(1, 0)]);
    }

    // the session is lost: its routes are gone, with no removal told, and both are added again
    // when the session is
    h.session_lost(now, 1, 0);
    for subject in [absent, held] {
        assert!(h.routed(&subject).is_empty());
    }
    // (the dial waits out its backoff)
    let reopened = now + std::time::Duration::from_secs(3600);
    let out = flush(&mut h, reopened);
    h.dialed(reopened, dial(&out), true);
    let out = flush(&mut h, reopened);
    for subject in [absent, held] {
        assert_eq!(routes(&out, subject), (true, false), "{subject:?}: {out:?}");
    }

    // dropping one lease withdraws that subject's route once the grace has passed, not before
    h.interest_released(absent);
    let grace = Config::default().interest_grace;
    let out = flush(&mut h, reopened);
    assert_eq!(routes(&out, absent), (false, false), "{out:?}");
    let out = flush(
        &mut h,
        reopened + grace + std::time::Duration::from_millis(1),
    );
    assert_eq!(routes(&out, absent), (false, true), "{out:?}");
    assert_eq!(routes(&out, held), (false, false), "{out:?}");
    assert_eq!(h.routed(&held), vec![(1, 0)]);
}

/// Law 16: a lease on a subject that is not a document has no machine behind it. It is routed on
/// the sessions its owner's standing names and only those (two owners of one group are two
/// subjects), it starts no Document and notifies none, it is released like any lease, and a
/// draining Hub refuses it.
#[test]
fn law_16_a_group_or_a_part_is_a_subject_without_a_machine_owned_by_one_individual() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    let mine = Subject::Group {
        by: [0; 32],
        group: [9; 32],
    };
    let yours = Subject::Group {
        by: [1; 32],
        group: [9; 32],
    };
    let part = Subject::Part {
        by: [0; 32],
        part: [4; 32],
    };
    for subject in [mine, yours, part] {
        h.interest_acquired(subject).unwrap();
    }
    h.standing(mine, [((1, 0), Tier::Default)].into());
    h.standing(part, [((1, 0), Tier::Default)].into());
    let out = flush(&mut h, now);
    let call = out
        .iter()
        .find_map(|c| match c {
            Command::Dial { call, .. } => Some(*call),
            _ => None,
        })
        .expect("a subject with an eligible session needs it");
    assert!(
        !out.iter().any(|c| matches!(
            c,
            Command::StartDocument { .. } | Command::ToDocument { .. }
        )),
        "no machine stands behind a group or a part: {out:?}"
    );
    h.dialed(now, call, true);
    let out = flush(&mut h, now);
    let routed = |subject| {
        out.contains(&Command::AddRoute {
            subject,
            peer: 1,
            principal: 0,
        })
    };
    assert!(routed(mine) && routed(part), "{out:?}");
    assert!(
        !routed(yours),
        "another individual's lease of the group is not routed by ours: {out:?}"
    );
    assert_eq!(h.routed(&mine), vec![(1, 0)]);
    assert!(h.routed(&yours).is_empty());

    h.interest_released(part);
    h.drain();
    assert!(
        h.interest_acquired(Subject::Part {
            by: [0; 32],
            part: [5; 32],
        })
        .is_err(),
        "a draining Hub holds no new interest"
    );
}

/// A base actor of the shape big_cabinet uses: a 32-byte node key, then a 16-byte tag of the
/// document and the individual that writes it.
fn cabinet_base(doc: DocId, by: IndividualId) -> automerge::ActorId {
    let mut bytes = vec![0x4e; 32];
    bytes.extend(doc.to_be_bytes());
    bytes.extend(&by.as_bytes()[..crate::hub::ACTOR_TAG - 8]);
    automerge::ActorId::from(bytes)
}

/// The two individuals that write the documents of these tests.
fn alice() -> IndividualId {
    writer(0)
}

fn bruno() -> IndividualId {
    writer(1)
}

fn assigned(commands: Vec<Command<u8, u8>>) -> Vec<automerge::ActorId> {
    commands
        .into_iter()
        .filter_map(|command| match command {
            Command::ToDocument {
                input: ToDoc::ActorAssigned { actor, .. },
                ..
            } => Some(actor),
            _ => None,
        })
        .collect()
}

/// The actor each started machine takes `by` under.
/// The one actor the Hub assigned in `commands`.
fn assigned_once(commands: Vec<Command<u8, u8>>) -> automerge::ActorId {
    let mut actors = assigned(commands);
    assert_eq!(actors.len(), 1, "one request, one actor");
    actors.pop().expect("one actor")
}

fn started(commands: &[Command<u8, u8>], by: IndividualId) -> Vec<automerge::ActorId> {
    commands
        .iter()
        .filter_map(|command| match command {
            Command::StartDocument { actors, .. } => Some(actors.of(by)),
            _ => None,
        })
        .collect()
}

/// Document `doc`, demanded once, is idle and unwanted, and has consumed `consumed` messages: stop it.
fn evict(h: &mut H, doc: DocId, generation: u64, consumed: u64, now: Instant) {
    h.undemand(doc);
    h.reported(doc, generation, settled(consumed, false, false, true));
    h.reported(doc, generation, Report::Evictable);
    assert!(flush(h, now).contains(&Command::StopDocument { doc, generation }));
    h.reported(doc, generation, Report::Stopped);
    flush(h, now);
}

#[test]
fn law_12_a_machine_starts_under_the_embedders_base_actor_every_time() {
    let now = Instant::now();
    let mut h = hub_with(Config {
        actor_base: Some(crate::hub::ActorBase::new(cabinet_base)),
        ..Config::default()
    });
    h.demand(1).unwrap();
    h.demand(2).unwrap();
    let first = flush(&mut h, now);
    assert_eq!(
        started(&first, alice()),
        vec![cabinet_base(1, alice()), cabinet_base(2, alice())]
    );
    assert_eq!(
        started(&first, bruno()),
        vec![cabinet_base(1, bruno()), cabinet_base(2, bruno())],
        "every writer of a document has a base of its own"
    );

    // document 1 stops and is demanded again: the same actor, not a new one
    let g1 = h.doc(1).generation.unwrap();
    evict(&mut h, 1, g1, 0, now);
    h.demand(1).unwrap();
    assert_eq!(
        started(&flush(&mut h, now), alice()),
        vec![cabinet_base(1, alice())]
    );
}

#[test]
fn law_12_an_undecided_commit_derives_a_new_actor_that_keeps_the_claim_and_later_machines_keep_it()
{
    let now = Instant::now();
    let mut h = hub_with(Config {
        actor_base: Some(crate::hub::ActorBase::new(cabinet_base)),
        ..Config::default()
    });
    h.demand(1).unwrap();
    flush(&mut h, now);
    let g1 = h.doc(1).generation.unwrap();
    let mut derived = vec![];
    for call in [9, 10] {
        h.reported(1, g1, Report::NeedsActor { call, by: alice() });
        derived.extend(assigned(flush(&mut h, now)));
    }
    assert_eq!(derived.len(), 2);
    let base = cabinet_base(1, alice());
    for actor in &derived {
        assert_ne!(actor, &base);
        let (actor, base) = (actor.to_bytes(), base.to_bytes());
        assert_eq!(actor.len(), base.len());
        let claim = base.len() - crate::hub::ACTOR_TAG;
        assert_eq!(actor[..claim], base[..claim], "the node key survives");
    }
    assert_ne!(derived[0], derived[1], "every request is another actor");

    // the undecided commit may still land under the base: the next machine does not use it
    evict(&mut h, 1, g1, 2, now);
    h.demand(1).unwrap();
    assert_eq!(
        started(&flush(&mut h, now), alice()),
        vec![derived[1].clone()]
    );

    // another document is untouched, and a restarted Hub (another nonce) derives other actors
    h.demand(2).unwrap();
    assert_eq!(
        started(&flush(&mut h, now), alice()),
        vec![cabinet_base(2, alice())]
    );
    let mut other = Hub::<u8, u8>::new(
        Config {
            actor_base: Some(crate::hub::ActorBase::new(cabinet_base)),
            ..Config::default()
        },
        Boot {
            cursor: 0,
            nonce: [8; 16],
        },
    );
    other.demand(1).unwrap();
    assert_eq!(
        started(&flush(&mut other, now), alice()),
        vec![cabinet_base(1, alice())]
    );
    let g = other.doc(1).generation.unwrap();
    other.reported(
        1,
        g,
        Report::NeedsActor {
            call: 9,
            by: alice(),
        },
    );
    assert!(!derived.contains(&assigned(flush(&mut other, now))[0]));
}

/// Law 12 is per (document, individual): an undecided commit by one writer derives an actor for
/// that writer alone. The other writer's base is untouched, and so is the first's on another
/// document; a machine started afterwards keeps the derived actor of the first and the base of the
/// other.
#[test]
fn law_12_actors_are_per_writer() {
    let now = Instant::now();
    let config = || Config {
        actor_base: Some(crate::hub::ActorBase::new(cabinet_base)),
        ..Config::default()
    };
    let mut h = hub_with(config());
    h.demand(1).unwrap();
    h.demand(2).unwrap();
    flush(&mut h, now);
    let g1 = h.doc(1).generation.unwrap();

    h.reported(
        1,
        g1,
        Report::NeedsActor {
            call: 9,
            by: alice(),
        },
    );
    let derived_alice = assigned_once(flush(&mut h, now));
    assert_ne!(derived_alice, cabinet_base(1, alice()));
    assert_ne!(
        derived_alice,
        cabinet_base(1, bruno()),
        "an actor derived for one writer is no other writer's"
    );
    h.reported(
        1,
        g1,
        Report::NeedsActor {
            call: 10,
            by: bruno(),
        },
    );
    let derived_bruno = assigned_once(flush(&mut h, now));
    assert_ne!(derived_bruno, derived_alice);
    assert_ne!(derived_bruno, cabinet_base(1, bruno()));

    // the next machine of the document keeps both derivations
    evict(&mut h, 1, g1, 2, now);
    h.demand(1).unwrap();
    let restarted = flush(&mut h, now);
    assert_eq!(started(&restarted, alice()), vec![derived_alice.clone()]);
    assert_eq!(started(&restarted, bruno()), vec![derived_bruno.clone()]);

    // one writer's derivation moves no other document's actors
    let g2 = h.doc(2).generation.unwrap();
    evict(&mut h, 2, g2, 0, now);
    h.demand(2).unwrap();
    let other = flush(&mut h, now);
    assert_eq!(started(&other, alice()), vec![cabinet_base(2, alice())]);
    assert_eq!(started(&other, bruno()), vec![cabinet_base(2, bruno())]);

    // a derivation for one writer alone leaves the other's base in place
    let mut h = hub_with(config());
    h.demand(1).unwrap();
    flush(&mut h, now);
    let g = h.doc(1).generation.unwrap();
    h.reported(
        1,
        g,
        Report::NeedsActor {
            call: 9,
            by: alice(),
        },
    );
    let derived = assigned_once(flush(&mut h, now));
    evict(&mut h, 1, g, 1, now);
    h.demand(1).unwrap();
    let again = flush(&mut h, now);
    assert_eq!(started(&again, alice()), vec![derived]);
    assert_eq!(
        started(&again, bruno()),
        vec![cabinet_base(1, bruno())],
        "the other writer starts under its base"
    );
}

#[test]
fn law_12_without_a_base_every_document_has_an_actor_of_this_process() {
    let now = Instant::now();
    let mut h = hub();
    h.demand(1).unwrap();
    h.demand(2).unwrap();
    let here = started(&flush(&mut h, now), alice());
    assert_ne!(here[0], here[1]);
    let mut other = Hub::<u8, u8>::new(
        Config::default(),
        Boot {
            cursor: 0,
            nonce: [8; 16],
        },
    );
    other.demand(1).unwrap();
    let there = started(&flush(&mut other, now), alice());
    assert_ne!(
        there[0], here[0],
        "a restarted Hub writes under another actor"
    );
}

#[test]
fn availability_tells_missing_pending_parked_and_ready() {
    let now = Instant::now();
    let mut h = hub();
    // nothing of it is held here, whatever the Hub is doing about it
    assert_eq!(h.availability(1, false), Availability::Missing);
    // held and nothing owed: ready
    assert_eq!(h.availability(1, true), Availability::Ready);

    // a machine that has not reported is not known to be ready
    h.demand(1).unwrap();
    let [(_, g)] = starts(&flush(&mut h, now))[..] else {
        panic!()
    };
    assert_eq!(h.availability(1, true), Availability::Pending);
    h.reported(1, g, settled(0, false, false, false));
    assert_eq!(h.availability(1, true), Availability::Ready);
    h.reported(1, g, settled(0, true, false, false));
    assert_eq!(h.availability(1, true), Availability::Pending);
    h.reported(1, g, settled(0, false, true, false));
    assert_eq!(h.availability(1, true), Availability::Parked);
    // and it says what is blocked, as the receipt of a sync names it (D-3): what the machine
    // last said, and nothing for a document that is not parked
    assert_eq!(&*h.blocked(1), &[ContentRef([7; 32])]);
    assert!(h.blocked(2).is_empty());
    h.reported(1, g, settled(0, false, false, false));
    assert!(h.blocked(1).is_empty());

    // a catch-up the Hub owes is pending whatever the machine says,
    h.feed(stale(2, 5));
    assert_eq!(h.availability(2, true), Availability::Pending);
    assert_eq!(h.availability(2, false), Availability::Missing);
}

/// P9: one peer connected as two of our principals has two rounds, two default sessions, and
/// loses one without the other.
#[test]
fn p9_a_peer_connected_as_two_principals_has_independent_rounds_and_sessions() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.peer_connected(1, 1, 2);
    h.keyhive_wanted(&1, &0, Some(10));
    h.keyhive_wanted(&1, &1, Some(11));
    let out = flush(&mut h, now);
    let rounds: Vec<_> = out
        .iter()
        .filter_map(|c| match c {
            Command::StartRound {
                call,
                peer,
                principal,
            } => Some((*call, *peer, *principal)),
            _ => None,
        })
        .collect();
    assert_eq!(rounds.len(), 2, "a round per connection: {out:?}");
    assert!(rounds.iter().any(|(_, p, l)| (*p, *l) == (1, 0)));
    assert!(rounds.iter().any(|(_, p, l)| (*p, *l) == (1, 1)));
    let dials = out
        .iter()
        .filter(|c| matches!(c, Command::Dial { .. }))
        .count();
    assert_eq!(dials, 2, "a default session per connection: {out:?}");

    // the connection as principal 0 goes: its round is cancelled and its waiter resolved, and
    // the other connection's round runs on
    h.peer_disconnected(&1, &0, 1);
    assert_eq!(h.round_of(&1, &0), None);
    assert!(matches!(
        h.round_of(&1, &1),
        Some(rounds::RoundState::Active { .. })
    ));
    let out = flush(&mut h, now);
    assert!(
        out.iter().any(|c| matches!(
            c,
            Command::RoundResolved {
                waiter: 10,
                end: RoundEnd::PeerLost
            }
        )),
        "{out:?}"
    );
    assert!(
        !out.iter()
            .any(|c| matches!(c, Command::RoundResolved { waiter: 11, .. })),
        "the other connection's waiter is not resolved: {out:?}"
    );
}

/// A connection of a peer ends while another stands and a round is in flight: the round may have
/// gone out over the connection that ended, where nothing answers it or fails it, so it is
/// stopped and run again once the stop is reported, with the waiters it held and the demand
/// queued behind it. Before this the round hung for good and the peer ran no round again (the
/// notice of the next grant only set the queued flag of a round that never ended).
#[test]
fn law_14_a_round_in_flight_is_run_again_when_one_of_two_connections_ends() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.peer_connected(1, 0, 2);
    h.keyhive_wanted(&1, &0, Some(10));
    let out = flush(&mut h, now);
    let first = out
        .iter()
        .find_map(|c| match c {
            Command::StartRound { call, .. } => Some(*call),
            _ => None,
        })
        .expect("the want starts a round");
    h.keyhive_wanted(&1, &0, Some(11));
    h.keyhive_wanted(&1, &0, None);

    // the older connection ends: the round is told to stop, and no second one starts beside it
    h.peer_disconnected(&1, &0, 1);
    let out = flush(&mut h, now);
    assert!(
        out.contains(&Command::CancelRound { call: first }),
        "{out:?}"
    );
    assert!(
        !out.iter().any(|c| matches!(c, Command::StartRound { .. })),
        "one round of a peer at a time: {out:?}"
    );

    // the stop is reported: a round runs in its place for everyone who waited, nobody resolved
    h.round_done(Instant::now(), first, RoundResult::Cancelled);
    let out = flush(&mut h, now);
    let second = out
        .iter()
        .find_map(|c| match c {
            Command::StartRound { call, .. } => Some(*call),
            _ => None,
        })
        .expect("a round replaces the stopped one");
    assert!(
        !out.iter()
            .any(|c| matches!(c, Command::RoundResolved { .. })),
        "{out:?}"
    );
    h.round_done(Instant::now(), second, RoundResult::Done(0));
    let out = flush(&mut h, now);
    for waiter in [10, 11] {
        assert!(
            out.contains(&Command::RoundResolved {
                waiter,
                end: RoundEnd::Reconciled
            }),
            "waiter {waiter}: {out:?}"
        );
    }
}

/// The end of a connection the Hub never held, or of the peer's last, restarts nothing: the first
/// changes nothing, and the second takes the peer and its round down.
#[test]
fn law_14_a_round_is_not_run_again_for_a_connection_that_was_not_standing_or_was_the_last() {
    let now = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, Some(10));
    let out = flush(&mut h, now);
    assert!(out.iter().any(|c| matches!(c, Command::StartRound { .. })));
    h.peer_disconnected(&1, &0, 99);
    assert!(
        !flush(&mut h, now)
            .iter()
            .any(|c| matches!(c, Command::CancelRound { .. }))
    );
    h.peer_disconnected(&1, &0, 1);
    let out = flush(&mut h, now);
    assert!(
        out.iter().any(|c| matches!(
            c,
            Command::RoundResolved {
                waiter: 10,
                end: RoundEnd::PeerLost
            }
        )),
        "{out:?}"
    );
    assert!(!out.iter().any(|c| matches!(c, Command::StartRound { .. })));
}

/// Law 9c. A round that failed is run again by the Hub on a backoff, with nobody waiting: the
/// notification that the failed round swallowed is not lost. The delay is the session backoff,
/// doubled by each failure in a row and capped, and a round that reconciles resets it. A
/// notification that arrives meanwhile starts the round at once (it is fresh news), and a failure
/// then counts toward the next delay all the same.
#[test]
fn law_9c_a_failed_round_is_retried_on_a_growing_backoff_without_a_waiter() {
    let t0 = Instant::now();
    let base = Config::default().sessions.backoff;
    let max = Config::default().sessions.max_backoff;
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, None);
    let [mut call] = rounds_started(&flush(&mut h, t0))[..] else {
        panic!("one round");
    };
    // a notification during the round, and then the round fails: only the retry answers it
    h.keyhive_wanted(&1, &0, None);
    let mut at = t0;
    let mut delay = base;
    for _ in 0..12 {
        h.round_done(at, call, RoundResult::Failed(RoundFailure::PeerFailed));
        // armed at the flush after the failure
        assert!(rounds_started(&flush(&mut h, at)).is_empty());
        assert_eq!(h.rounds_next_due(), Some(at + delay));
        // not before it is due
        assert!(rounds_started(&flush(&mut h, at + delay - Duration::from_millis(1))).is_empty());
        at += delay;
        let [next] = rounds_started(&flush(&mut h, at))[..] else {
            panic!("the retry starts one round at {delay:?}");
        };
        call = next;
        delay = (delay * 2).min(max);
    }
    assert_eq!(delay, max, "the delay reached its cap");
    // a round that reconciles resets the backoff
    h.round_done(at, call, RoundResult::Done(0));
    assert!(rounds_started(&flush(&mut h, at)).is_empty());
    assert_eq!(h.rounds_next_due(), None);
    h.keyhive_wanted(&1, &0, None);
    let [call] = rounds_started(&flush(&mut h, at))[..] else {
        panic!("one round");
    };
    h.round_done(at, call, RoundResult::Failed(RoundFailure::PeerFailed));
    flush(&mut h, at);
    assert_eq!(h.rounds_next_due(), Some(at + base));
    // a waiter does not wait out the backoff (nor does a notification)
    h.keyhive_wanted(&1, &0, Some(7));
    let [call] = rounds_started(&flush(&mut h, at))[..] else {
        panic!("the waiter starts a round");
    };
    assert_eq!(h.rounds_next_due(), Some(at + base));
    h.round_done(at, call, RoundResult::Failed(RoundFailure::PeerFailed));
    assert_eq!(
        resolutions(&flush(&mut h, at)),
        vec![(7, RoundEnd::Failed(RoundFailure::PeerFailed))]
    );
    // the retry task stood meanwhile, so the failure of the waiter's round does not reset it
    assert_eq!(h.rounds_next_due(), Some(at + base));
    // and a round that reconciles drops it
    h.keyhive_wanted(&1, &0, Some(8));
    let [call] = rounds_started(&flush(&mut h, at))[..] else {
        panic!("the waiter starts a round");
    };
    h.round_done(at, call, RoundResult::Done(0));
    flush(&mut h, at);
    assert_eq!(h.rounds_next_due(), None);
}

/// A retry pending when the peer's last connection ends, or the Hub drains, starts nothing.
#[test]
fn a_pending_retry_does_not_outlive_the_connection_or_the_hub() {
    let t0 = Instant::now();
    let mut h = hub();
    for peer in [1, 2] {
        h.peer_connected(peer, 0, 1);
        h.keyhive_wanted(&peer, &0, None);
    }
    let calls = rounds_started(&flush(&mut h, t0));
    for call in calls {
        h.round_done(t0, call, RoundResult::Failed(RoundFailure::PeerFailed));
    }
    flush(&mut h, t0);
    assert!(h.rounds_next_due().is_some());
    h.peer_disconnected(&1, &0, 1);
    h.drain();
    let later = t0 + Duration::from_secs(3600);
    assert!(rounds_started(&flush(&mut h, later)).is_empty());
    assert_eq!(h.rounds_next_due(), None);
}

/// A round that failed for want of the peer's contact card is not retried on a backoff, since no
/// backoff supplies a card; the card's receipt (a notification of the peer) starts the round. A
/// retry task that an earlier failure left is dropped with it.
#[test]
fn a_round_with_no_contact_card_waits_for_the_card_and_not_for_a_backoff() {
    let t0 = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.keyhive_wanted(&1, &0, None);
    let [call] = rounds_started(&flush(&mut h, t0))[..] else {
        panic!("one round");
    };
    h.round_done(t0, call, RoundResult::Failed(RoundFailure::NoContactCard));
    flush(&mut h, t0);
    assert_eq!(h.retries.next_due(), None, "no retry is owed");
    assert!(rounds_started(&flush(&mut h, t0 + Duration::from_secs(3600))).is_empty());

    // the card arrives
    h.keyhive_wanted(&1, &0, None);
    let [call] = rounds_started(&flush(&mut h, t0 + Duration::from_secs(3600)))[..] else {
        panic!("the card starts the round");
    };

    // a failure that left a retry task behind, and then a missing card: the task goes
    h.round_done(t0, call, RoundResult::Failed(RoundFailure::PeerFailed));
    assert!(h.retries.next_due().is_some());
    h.keyhive_wanted(&1, &0, None);
    let [call] = rounds_started(&flush(&mut h, t0))[..] else {
        panic!("one round");
    };
    h.round_done(t0, call, RoundResult::Failed(RoundFailure::NoContactCard));
    assert_eq!(h.retries.next_due(), None);
}

/// **Routed** (audit 142, F2): a peer connected as every principal of a hive has a session as
/// each, and a hive of more connections than the caps has them all. The caps bound the sessions
/// the Hub dials on need; a default is the connection the embedder made, so it takes no slot.
///
/// Why the models missed it: they had one identity per peer, and the first extension to several
/// (`p9_a_peer_connected_as_two_principals_...`, and the sessions sim) used two, which is the
/// default per-peer cap, so a cap that counted defaults was never reached.
#[test]
fn a_peer_connected_as_every_principal_of_a_hive_has_a_session_as_each() {
    let config = Config::default();
    let (per_peer, total) = (config.sessions.per_peer, config.sessions.total);
    let mut h = hub_with(config);
    let now = Instant::now();
    let principals = u8::try_from(per_peer + 1).unwrap();
    for principal in 0..principals {
        h.peer_connected(1, principal, u64::from(principal) + 1);
    }
    let dialed = |out: &[Command<u8, u8>]| {
        let mut dialed: Vec<_> = out
            .iter()
            .filter_map(|c| match c {
                Command::Dial {
                    peer, principal, ..
                } => Some((*peer, *principal)),
                _ => None,
            })
            .collect();
        dialed.sort();
        dialed
    };
    assert_eq!(
        dialed(&flush(&mut h, now)),
        (0..principals).map(|p| (1, p)).collect::<Vec<_>>(),
        "a session per principal the peer is connected as"
    );

    // more connections than the total
    let mut h = hub_with(Config::default());
    let peers = u8::try_from(total / 2 + 1).unwrap();
    for peer in 0..peers {
        for principal in 0..2 {
            h.peer_connected(
                peer,
                principal,
                u64::from(peer) * 2 + u64::from(principal) + 1,
            );
        }
    }
    assert_eq!(
        dialed(&flush(&mut h, now)).len(),
        usize::from(peers) * 2,
        "every default is dialed, past the total"
    );
}

#[test]
fn a_card_received_before_the_missing_card_result_still_restarts_the_round() {
    let t0 = Instant::now();
    let mut h = hub();
    h.peer_connected(1, 0, 1);
    h.peer_connected(1, 1, 2);
    h.keyhive_wanted(&1, &1, None);
    let [call]: [_; 1] = rounds_started(&flush(&mut h, t0)).try_into().unwrap();

    // The sibling read "unknown" before the card committed, but its result arrived later.
    h.card_received(&1);
    assert!(rounds_started(&flush(&mut h, t0)).is_empty());
    h.round_done(t0, call, RoundResult::Failed(RoundFailure::NoContactCard));
    let [resumed]: [_; 1] = rounds_started(&flush(&mut h, t0))
        .try_into()
        .expect("the already received card starts a new round for the sibling");
    assert_ne!(resumed, call);
}

/// **Card fan-out** (audit 142, F6): the contact card of a peer is the hive's, so taking it as one
/// individual starts the round of every principal the peer is connected as that failed for want
/// of it, and no round of one that did not.
///
/// Why the models missed it: a missing card made a round wait for the card only since the card was
/// made the retry's replacement, and the test of that
/// (`a_round_with_no_contact_card_waits_for_the_card_and_not_for_a_backoff`) has one principal; the
/// stress introduces cards pairwise, so each individual takes its own copy and no sibling is left
/// waiting on another's.
#[test]
fn a_card_taken_as_one_principal_starts_the_rounds_of_the_peer_that_wait_for_it() {
    let t0 = Instant::now();
    let mut h = hub();
    for principal in 0..3 {
        h.peer_connected(1, principal, u64::from(principal) + 1);
    }
    h.keyhive_wanted(&1, &0, None);
    h.keyhive_wanted(&1, &1, None);
    let calls = rounds_started(&flush(&mut h, t0));
    assert_eq!(
        calls.len(),
        2,
        "a round for each of the two principals asked"
    );
    for call in calls {
        h.round_done(t0, call, RoundResult::Failed(RoundFailure::NoContactCard));
    }
    flush(&mut h, t0);

    // the card is taken (as whichever individual)
    h.card_received(&1);
    let started = flush(&mut h, t0);
    let mut principals: Vec<_> = started
        .iter()
        .filter_map(|c| match c {
            Command::StartRound { principal, .. } => Some(*principal),
            _ => None,
        })
        .collect();
    principals.sort();
    assert_eq!(
        principals,
        vec![0, 1],
        "both rounds that waited start, and the one that never ran does not"
    );
}
