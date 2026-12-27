use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerRef;

use super::*;

fn active(caller: u8, realm: u8, expiry: i64) -> Enrollment {
    Enrollment {
        id: [1; 16],
        caller: [caller; 32],
        realm: [realm; 16],
        phase: Phase::Active,
        deadline: expiry,
        version: 2,
        request: RequestAnchoring {
            request: [1; 16],
            reference: DrawerRef {
                drawer: GroupKey([realm; 32]).into(),
                descriptor: DocId::new([4; 32]),
            },
            introducer: [caller; 32],
            expires_at_ms: expiry,
            limits: Limits {
                bytes: 100,
                objects: 5,
                concurrent: 1,
            },
        },
    }
}

#[test]
fn discovery_has_no_selectors_or_enrollment_fields() {
    use big_cabinet_core::anchoring::DiscoverHostedDevices;
    use big_cabinet_core::anchoring::HostedDevices;
    use serde_json::json;

    assert_eq!(
        serde_json::to_value(DiscoverHostedDevices { wait_ms: 7 }).unwrap(),
        json!({"wait_ms": 7})
    );
    let old = serde_json::from_value::<DiscoverHostedDevices>(json!({}));
    assert_eq!(old.unwrap(), DiscoverHostedDevices { wait_ms: 0 });
    for selector in ["caller", "principal", "drawer", "id"] {
        let input = json!({"wait_ms": 7, (selector): "not a selector"});
        assert!(serde_json::from_value::<DiscoverHostedDevices>(input).is_err());
    }
    let empty = HostedDevices { cards: vec![] };
    assert_eq!(serde_json::to_value(empty).unwrap(), json!({"cards": []}));
}

#[test]
fn withdrawal_only_releases_its_callers_reason_and_deadline() {
    let mut book = Agreements::default();
    let mut a = active(1, 7, 90);
    let b = active(2, 7, 40);
    book.apply(key(&a), Some(a.clone()));
    book.apply(key(&b), Some(b.clone()));
    assert_eq!(book.term(&b), 90);
    assert_eq!(book.take_dirty(), BTreeSet::from([[7; 16]]));
    book.apply(key(&b), Some(b.clone()));
    assert!(book.take_dirty().is_empty(), "replay must be inert");
    a.phase = Phase::Withdrawn;
    book.apply(key(&a), Some(a.clone()));
    assert_eq!(book.term(&b), 40);
    assert_eq!(book.group(b.realm), vec![b.clone()]);
    assert_eq!(book.next(), Some((40, key(&b))));
    book.apply(key(&b), None);
    assert!(book.group(b.realm).is_empty());
    assert_eq!(book.next(), None);
}

#[test]
fn cold_replay_of_a_withdrawal_still_retires_the_last_publication() {
    let mut book = Agreements::default();
    let mut ended = active(1, 7, 90);
    ended.phase = Phase::Withdrawn;
    book.apply(key(&ended), Some(ended.clone()));
    assert_eq!(book.take_dirty(), BTreeSet::from([ended.realm]));
    assert!(book.group(ended.realm).is_empty());
    assert_eq!(book.next(), None);
}

#[test]
fn pending_terms_do_not_extend_other_announcements_and_moves_invalidate_both_realms() {
    let mut book = Agreements::default();
    let a = active(1, 7, 50);
    let mut b = active(2, 7, 120);
    b.phase = Phase::Reserved;
    b.deadline = 15;
    book.apply(key(&a), Some(a.clone()));
    book.apply(key(&b), Some(b.clone()));
    assert_eq!(book.term(&a), 50);
    assert_eq!(book.term(&b), 120);
    assert_eq!(book.next(), Some((15, key(&b))));
    book.take_dirty();
    let moved = active(2, 8, 120);
    book.apply(key(&b), Some(moved.clone()));
    assert_eq!(book.take_dirty(), BTreeSet::from([[7; 16], [8; 16]]));
    assert_eq!(book.next(), Some((50, key(&a))));
    assert_eq!(book.group(a.realm), vec![a]);
    assert_eq!(book.group(moved.realm), vec![moved]);
}

#[test]
fn activation_supersedes_the_reservation_timer_and_expiry_only_dirties_its_realm() {
    let mut book = Agreements::default();
    let mut reservation = active(1, 7, 150);
    reservation.phase = Phase::Reserved;
    reservation.deadline = 25;
    let mut other = active(2, 8, 50);
    book.apply(key(&reservation), Some(reservation.clone()));
    book.apply(key(&other), Some(other.clone()));
    book.take_dirty();
    book.apply(key(&reservation), Some(active(1, 7, 150)));
    assert_eq!(book.next(), Some((50, key(&other))));
    assert_eq!(book.take_dirty(), BTreeSet::from([[7; 16]]));
    other.phase = Phase::Expired;
    book.apply(key(&other), Some(other));
    assert_eq!(book.next(), Some((150, key(&reservation))));
    assert_eq!(book.take_dirty(), BTreeSet::from([[8; 16]]));
}

#[test]
fn over_object_limit_on_replay_can_only_authorize_reads() {
    let mut row = active(1, 7, 50);
    row.request.limits.objects = 2;
    let verified = BTreeSet::from([[4; 32], [5; 32], [6; 32]]);
    let coverage = Coverage::verified(
        &row,
        DocId::new([5; 32]),
        verified.clone(),
        DocId::new([6; 32]),
    );
    assert!(matches!(coverage, Coverage::Held(_)));
    assert_eq!(coverage.outcome(&row, false), Outcome::Blocked);
    assert_eq!(coverage.reason(&row).unwrap().objects, verified);
}

#[test]
fn exhausted_budget_reports_blocked_without_retracting_authorized_history() {
    let row = active(1, 7, 50);
    let held = BTreeSet::from([[4; 32], [5; 32]]);
    let coverage = Coverage::Active {
        service: DocId::new([5; 32]),
        objects: held.clone(),
        main: DocId::new([6; 32]),
    };
    assert_eq!(coverage.outcome(&row, true), Outcome::Blocked);
    let source = Source {
        peer: [9; 32],
        session: 1,
        incoming: true,
        standing: held.clone(),
    };
    let mut plan = InboundPlan::default();
    let reason = coverage.reason(&row).unwrap();
    let changes = plan.reconcile(30, &[reason], &[source]);
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].selected, held);
    assert!(Coverage::Denied.reason(&row).is_none());
    assert_eq!(plan.reconcile(31, &[], &[])[0].selected, BTreeSet::new());
}
