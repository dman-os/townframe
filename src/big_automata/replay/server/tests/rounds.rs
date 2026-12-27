//! A round's resolution and mapping over the memory store, run the way the responder runs it.

use std::collections::BTreeSet;

use super::*;
use crate::part_store::laws;
use crate::part_store::laws::add;
use crate::part_store::laws::grant;
use crate::part_store::laws::remove;
use crate::part_store::laws::revoke;
use crate::part_store::laws::set;
use crate::part_store::oracle::PartWrite;

struct Fixture {
    store: NamespacedMemoryStore,
    server: ReplayServer,
    round: Round,
    read: AuthorizedPage,
    page: SessionPage,
}

impl Fixture {
    /// A store and a session of `principal(0)` holding `targets`.
    fn new(targets: &[(TargetId, Route)]) -> Self {
        let mut server = ReplayServer::default();
        let open = update(session(1), 0, targets, &[]);
        server
            .update(&principal(0), &open, at(0), admit_all)
            .unwrap();
        Self {
            store: crate::part_store::laws::memory_store(),
            server,
            round: default(),
            read: default(),
            page: SessionPage {
                events: default(),
                verdicts: default(),
            },
        }
    }

    /// One transaction of the laws' writes; the head after it. A policy write alone stamps no
    /// rev and the head stays where it was.
    fn commit(&self, writes: Vec<PartWrite>) -> Rev {
        let mut tx = self.store.begin();
        for write in writes {
            block_on(laws::stage(&self.store, &mut tx, write)).unwrap();
        }
        tx.commit();
        block_on(PartStoreServe::latest_rev(&self.store)).unwrap()
    }

    /// The responder's sequence for one round, as [`Round`] documents it, without a hold.
    fn serve(&mut self, targets: &[(TargetId, Rev)], limit: u32) -> &SessionPage {
        let mut request = round(session(1), targets);
        request.limit = limit;
        self.serve_request(&request)
    }

    /// [`Fixture::serve`] from cursors, which may be inside a revision.
    fn serve_from(&mut self, targets: &[(TargetId, Cursor<LogKey>)], limit: u32) -> &SessionPage {
        let mut request = round(session(1), &[]);
        request.targets = targets
            .iter()
            .map(|(target, cursor)| TargetCursor {
                target: *target,
                cursor: cursor.clone(),
            })
            .collect();
        request.limit = limit;
        self.serve_request(&request)
    }

    fn serve_request(&mut self, request: &PageSession) -> &SessionPage {
        self.server
            .resolve_round(&principal(0), request, at(1), &mut self.round)
            .unwrap();
        let until = block_on(PartStoreServe::latest_rev(&self.store)).unwrap();
        block_on(PartStoreServe::read_authorized(
            &self.store,
            &principal(0),
            self.round.routes(),
            &self.round.after_within(until),
            until,
            self.round.limits(),
            &mut self.read,
        ))
        .unwrap();
        self.round.answer(&mut self.read, until, &mut self.page);
        &self.page
    }
}

fn changed(rev: Rev, index: u8, targets: &[TargetId], value: u8) -> PageEvent {
    PageEvent::Changed {
        rev,
        obj_key: obj(index),
        targets: targets.to_vec(),
        payload: payload(value),
    }
}

fn removed(rev: Rev, index: u8, target: TargetId) -> PageEvent {
    PageEvent::Removed {
        rev,
        obj_key: obj(index),
        target,
    }
}

fn events(resume: Rev, drained: bool) -> Verdict {
    Verdict::Events {
        resume: Cursor::whole(resume),
        drained,
    }
}

#[test]
fn law_7_verdicts_follow_current_access_and_refusals_carry_no_rows() {
    let mut fixture = Fixture::new(&[(1, part_route(1)), (2, part_route(2)), (3, obj_route(2))]);
    let rev = fixture.commit(vec![
        grant(&[(1, 0)]),
        set(&[(1, 10)]),
        add(&[(1, 1)]),
        set(&[(2, 20)]),
        add(&[(2, 2)]),
    ]);
    let page = fixture.serve(&[(1, 0), (2, 0), (3, 0)], 100);
    assert_eq!(page.events, [changed(rev, 1, &[1], 10)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(rev, true)
            },
            TargetVerdict {
                target: 2,
                verdict: Verdict::Refused
            },
            TargetVerdict {
                target: 3,
                verdict: Verdict::Refused
            }
        ]
    );

    // Access taken away is gone for the backlog too: the rows the client never read stay
    // unread, and its cursor stays put.
    let revoked = fixture.commit(vec![revoke(&[(1, 0)]), grant(&[(2, 0)])]);
    let page = fixture.serve(&[(1, 0), (2, 0), (3, 0)], 100);
    assert_eq!(page.events, [changed(rev, 2, &[2, 3], 20)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: Verdict::Refused
            },
            TargetVerdict {
                target: 2,
                verdict: events(revoked, true)
            },
            TargetVerdict {
                target: 3,
                verdict: events(revoked, true)
            }
        ]
    );
}

#[test]
fn law_12_object_targets_carry_content_and_part_targets_carry_removals() {
    let mut fixture = Fixture::new(&[(1, part_route(1)), (2, obj_route(1))]);
    let rev = fixture.commit(vec![
        grant(&[(1, 0)]),
        grant(&[(2, 0)]),
        set(&[(1, 10)]),
        add(&[(1, 1)]),
        add(&[(1, 2)]),
    ]);
    // One object's rows of one revision are one event, naming every target they reach.
    let page = fixture.serve(&[(1, 0), (2, 0)], 100);
    assert_eq!(page.events, [changed(rev, 1, &[1, 2], 10)]);

    let gone = fixture.commit(vec![remove(&[(1, 1)])]);
    let page = fixture.serve(&[(1, rev), (2, rev)], 100);
    assert_eq!(page.events, [removed(gone, 1, 1)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(gone, true)
            },
            TargetVerdict {
                target: 2,
                verdict: events(gone, true)
            },
        ]
    );

    let edited = fixture.commit(vec![set(&[(1, 11)])]);
    let page = fixture.serve(&[(1, gone), (2, gone)], 100);
    assert_eq!(page.events, [changed(edited, 1, &[2], 11)]);
}

#[test]
fn law_8_and_10_resume_is_progress_never_below_the_cursor() {
    let mut fixture = Fixture::new(&[(1, part_route(1)), (2, part_route(2))]);
    let first = fixture.commit(vec![grant(&[(1, 0)]), set(&[(1, 10)]), add(&[(1, 1)])]);
    let second = fixture.commit(vec![set(&[(2, 20)]), add(&[(2, 1)])]);
    let last = fixture.commit(vec![grant(&[(2, 0)]), set(&[(3, 30)]), add(&[(3, 2)])]);

    // A page of one row stops after the first revision. The second target's cursor is past
    // that, so it resumes from its own cursor, not the page's progress.
    let page = fixture.serve(&[(1, 0), (2, second)], 1);
    assert_eq!(page.events, [changed(first, 1, &[1], 10)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(first, false)
            },
            TargetVerdict {
                target: 2,
                verdict: events(second, false)
            },
        ]
    );

    let page = fixture.serve(&[(1, first), (2, second)], 1);
    assert_eq!(page.events, [changed(second, 2, &[1], 20)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(second, false)
            },
            TargetVerdict {
                target: 2,
                verdict: events(second, false)
            },
        ]
    );

    let page = fixture.serve(&[(1, second), (2, second)], 100);
    assert_eq!(page.events, [changed(last, 3, &[2], 30)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(last, true)
            },
            TargetVerdict {
                target: 2,
                verdict: events(last, true)
            },
        ]
    );
}

#[test]
fn law_11_a_removal_of_a_membership_added_after_the_cursor_is_delivered() {
    let mut fixture = Fixture::new(&[(1, part_route(1))]);
    let before = fixture.commit(vec![grant(&[(1, 0)])]);
    let live = fixture.commit(vec![set(&[(1, 10)]), add(&[(1, 1)])]);
    let gone = fixture.commit(vec![remove(&[(1, 1)])]);
    let page = fixture.serve(&[(1, before)], 100);
    assert_eq!(page.events, [removed(gone, 1, 1)]);
    assert_eq!(
        page.verdicts,
        [TargetVerdict {
            target: 1,
            verdict: events(gone, true)
        }]
    );
    let page = fixture.serve(&[(1, live)], 100);
    assert_eq!(page.events, [removed(gone, 1, 1)]);
}

/// The read starts at the round's lowest cursor, so it hands out rows a target with a higher
/// cursor already has; the mapping keeps them from that target.
#[test]
fn a_row_reaches_only_the_targets_whose_cursor_is_below_it() {
    let mut fixture = Fixture::new(&[(1, part_route(1)), (2, obj_route(1))]);
    let rev = fixture.commit(vec![grant(&[(1, 0)]), set(&[(1, 10)]), add(&[(1, 1)])]);
    let page = fixture.serve(&[(1, 0), (2, rev)], 100);
    assert_eq!(page.events, [changed(rev, 1, &[1], 10)]);
    assert_eq!(
        page.verdicts,
        [
            TargetVerdict {
                target: 1,
                verdict: events(rev, true)
            },
            TargetVerdict {
                target: 2,
                verdict: events(rev, true)
            },
        ]
    );
}

/// Law 14: a revision ten times the page limit is ten rounds, each within the limit, and the
/// target resumes each from the cursor the last one answered, inside the revision.
#[test]
fn law_14_a_revision_over_the_limit_continues_across_rounds() {
    const LIMIT: u32 = 3;
    let mut fixture = Fixture::new(&[(1, part_route(1))]);
    let objs: Vec<u8> = (0..10 * LIMIT as u8).collect();
    let members: Vec<(u8, u8)> = objs.iter().map(|obj| (*obj, 1)).collect();
    let values: Vec<(u8, u8)> = objs.iter().map(|obj| (*obj, 7)).collect();
    let rev = fixture.commit(vec![grant(&[(1, 0)]), set(&values), add(&members)]);

    let mut cursor = Cursor::whole(0);
    let mut rounds = 0;
    let mut seen = BTreeSet::new();
    loop {
        let page = fixture.serve_from(&[(1, cursor.clone())], LIMIT);
        assert!(
            page.events.len() <= LIMIT as usize,
            "a round over its limit"
        );
        for event in &page.events {
            let PageEvent::Changed {
                rev: at, obj_key, ..
            } = event
            else {
                panic!("a removal in a revision of members");
            };
            assert_eq!(*at, rev);
            assert!(seen.insert(obj_key.clone()), "{obj_key} delivered twice");
        }
        rounds += 1;
        let Verdict::Events { resume, drained } = page.verdicts[0].verdict.clone() else {
            panic!("a readable part answers events");
        };
        assert!(resume > cursor, "a round that makes no progress");
        cursor = resume;
        if drained {
            break;
        }
        // inside the revision until its last round
        assert!(cursor.key.is_some());
    }
    assert_eq!((rounds, seen.len()), (10, objs.len()));
    assert_eq!(cursor, Cursor::whole(rev));
}
