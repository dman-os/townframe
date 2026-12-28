use super::*;

fn ts(millis: i64) -> Timestamp {
    Timestamp::from_millisecond(millis).unwrap()
}

fn contact(tag: u8) -> Contact {
    Contact {
        addresses: vec![
            big_cabinet_core::dnode::DnodeAddress::iroh(format!("node-{tag}.local")).unwrap(),
        ],
        card: vec![tag],
    }
}

fn demand(id: &str, tag: u8) -> Demand {
    Demand {
        discover_devices: false,
        id: id.to_owned(),
        local: GroupKey([tag; 32]),
        contact: contact(tag),
        expires_at: None,
    }
}

fn policy() -> DialerPolicy {
    DialerPolicy {
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(1000),
    }
}

#[test]
fn a_full_attempt_window_leaves_the_rest_ready() {
    let mut dialer = Dialer::new(DialerPolicy::default());
    dialer.reconcile(vec![demand("first", 1), demand("second", 2)], ts(0));
    let first = dialer.flush_up_to(ts(0), 1);
    assert_eq!(first.len(), 1);
    assert!(dialer.flush_up_to(ts(0), 0).is_empty());
    let second = dialer.flush_up_to(ts(0), 1);
    assert_eq!(second.len(), 1);
    assert_ne!(first[0].id, second[0].id);
}

#[test]
fn scoped_updates_do_not_erase_another_owners_reasons() {
    let now = ts(1000);
    let mut dialer = Dialer::new(DialerPolicy::default());
    let changes = Updates::default();
    changes.replace("host".into(), Some(demand("host", 1)));
    changes.replace("host".into(), Some(demand("host", 2)));
    changes.drain(&mut dialer, now);
    dialer.reconcile(vec![demand("invite", 2)], now);
    let attempts = dialer.flush(now);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].contact, demand("host", 2).contact);
    changes.replace("host".into(), None);
    changes.drain(&mut dialer, now);
    assert!(!dialer.complete("host", attempts[0].incarnation, now, true));
    assert!(dialer.complete("invite", attempts[1].incarnation, now, true));
}

#[test]
fn a_new_demand_is_due_once_and_an_unchanged_reconcile_emits_nothing() {
    let mut dialer = Dialer::new(policy());
    let now = ts(1_000);
    dialer.reconcile(vec![demand("a", 1)], now);
    let attempts = dialer.flush(now);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].id, "a");
    assert_eq!(attempts[0].incarnation, 1);
    assert!(dialer.flush(now).is_empty(), "dialing emits no duplicate");
    dialer.reconcile(vec![demand("a", 1)], ts(1_001));
    assert!(
        dialer.flush(ts(1_001)).is_empty(),
        "an unchanged demand stays in flight"
    );
    assert_eq!(dialer.next_deadline(now), None);
    assert!(dialer.dialing("a"));
}

#[test]
fn failed_attempts_back_off_exponentially_without_busy_retry() {
    let mut dialer = Dialer::new(policy());
    let now = ts(1_000);
    dialer.reconcile(vec![demand("a", 1)], now);
    let first = dialer.flush(now).pop().unwrap();

    assert!(dialer.complete("a", first.incarnation, now, false));
    assert_eq!(dialer.next_deadline(now), Some(ts(1_100)));
    assert!(dialer.flush(ts(1_099)).is_empty());
    let second = dialer.flush(ts(1_100)).pop().unwrap();
    assert_eq!(second.incarnation, first.incarnation);

    assert!(dialer.complete("a", second.incarnation, ts(1_100), false));
    assert_eq!(dialer.next_deadline(ts(1_100)), Some(ts(1_300)));
    assert!(dialer.flush(ts(1_299)).is_empty());
    let third = dialer.flush(ts(1_300)).pop().unwrap();
    assert!(dialer.complete("a", third.incarnation, ts(1_300), false));
    assert_eq!(dialer.next_deadline(ts(1_300)), Some(ts(1_700)));
    let fourth = dialer.flush(ts(1_700)).pop().unwrap();
    assert!(dialer.complete("a", fourth.incarnation, ts(1_700), false));
    assert_eq!(dialer.next_deadline(ts(1_700)), Some(ts(2_500)));
    let fifth = dialer.flush(ts(2_500)).pop().unwrap();
    // The cap clamps successive failures, and time is injected throughout.
    assert!(dialer.complete("a", fifth.incarnation, ts(2_500), false));
    assert_eq!(dialer.next_deadline(ts(2_500)), Some(ts(3_500)));
}

#[test]
fn a_connection_is_a_path_not_completion_and_checks_again_after_the_watch_cap() {
    let mut dialer = Dialer::new(policy());
    let now = ts(10_000);
    dialer.reconcile(vec![demand("a", 1)], now);
    let attempt = dialer.flush(now).pop().unwrap();
    assert!(dialer.complete("a", attempt.incarnation, now, true));
    assert_eq!(dialer.next_deadline(now), Some(ts(11_000)));
    assert!(dialer.flush(ts(10_999)).is_empty());
    assert_eq!(dialer.flush(ts(11_000)).len(), 1);
    assert!(dialer.flush(ts(11_000)).is_empty(), "no duplicate attempt");
}

#[test]
fn a_lost_session_is_redialed_after_a_backoff_and_a_flapping_one_ever_later() {
    let mut dialer = Dialer::new(policy());
    dialer.reconcile(vec![demand("a", 1), demand("b", 2)], ts(0));
    for attempt in dialer.flush(ts(0)) {
        assert!(dialer.complete(&attempt.id, attempt.incarnation, ts(0), true));
    }
    // Only the demand on that pair moves, and only once per session.
    dialer.disconnected(GroupKey([1; 32]), &[2], ts(10));
    assert_eq!(dialer.next_deadline(ts(10)), Some(ts(1_000)));
    dialer.disconnected(GroupKey([1; 32]), &[1], ts(10));
    dialer.disconnected(GroupKey([1; 32]), &[1], ts(20));
    assert_eq!(dialer.next_deadline(ts(20)), Some(ts(110)));

    // Accepted and hung up on again: the wait doubles instead of starting over.
    let again = dialer.flush(ts(110)).pop().unwrap();
    assert_eq!(again.id, "a");
    assert!(dialer.complete("a", again.incarnation, ts(110), true));
    dialer.disconnected(GroupKey([1; 32]), &[1], ts(110));
    assert_eq!(dialer.next_deadline(ts(110)), Some(ts(310)));

    // A session that holds until its check clears the count.
    let steady = dialer.flush(ts(310)).pop().unwrap();
    assert!(dialer.complete("a", steady.incarnation, ts(310), true));
    for check in dialer.flush(ts(1_310)) {
        assert!(dialer.complete(&check.id, check.incarnation, ts(1_310), true));
    }
    dialer.disconnected(GroupKey([1; 32]), &[1], ts(1_400));
    assert_eq!(dialer.next_deadline(ts(1_400)), Some(ts(1_500)));
}

#[test]
fn removing_and_re_adding_the_same_reason_keeps_its_backoff_and_failures() {
    let mut dialer = Dialer::new(policy());
    let now = ts(1_000);
    dialer.reconcile(vec![demand("a", 1)], now);
    let first = dialer.flush(now).pop().unwrap();
    assert!(dialer.complete("a", first.incarnation, now, false));

    dialer.reconcile(vec![], ts(1_050));
    dialer.reconcile(vec![demand("a", 1)], ts(1_050));
    assert!(
        dialer.flush(ts(1_050)).is_empty(),
        "re-adding before the due time cannot bypass the backoff"
    );
    assert_eq!(dialer.next_deadline(ts(1_050)), Some(ts(1_100)));
    let retry = dialer.flush(ts(1_100)).pop().unwrap();
    // The failure count survived too: the next delay is the second step, 200ms.
    assert!(dialer.complete("a", retry.incarnation, ts(1_100), false));
    assert_eq!(dialer.next_deadline(ts(1_100)), Some(ts(1_300)));
}

#[test]
fn replacing_a_contact_bumps_its_incarnation_and_ignores_the_old_outcome() {
    let mut dialer = Dialer::new(policy());
    let now = ts(1_000);
    dialer.reconcile(vec![demand("a", 1)], now);
    let old = dialer.flush(now).pop().unwrap();
    dialer.reconcile(vec![demand("a", 2)], ts(1_001));
    let new = dialer.flush(ts(1_001)).pop().unwrap();
    assert_ne!(old.incarnation, new.incarnation);
    assert!(!dialer.complete("a", old.incarnation, ts(1_002), true));
    assert!(
        dialer.dialing("a"),
        "the stale success cannot retire the new attempt state"
    );
    assert!(dialer.complete("a", new.incarnation, ts(1_002), false));
    assert_eq!(dialer.next_deadline(ts(1_002)), Some(ts(1_102)));
}

#[test]
fn an_expired_demand_never_dials_and_its_withdrawal_releases_the_entries() {
    let mut dialer = Dialer::new(policy());
    let mut expiring = demand("a", 1);
    expiring.expires_at = Some(ts(1_500));
    let now = ts(1_000);
    dialer.reconcile(vec![expiring], now);
    let attempt = dialer.flush(now).pop().unwrap();
    assert!(dialer.complete("a", attempt.incarnation, now, false));
    assert_eq!(dialer.next_deadline(now), Some(ts(1_100)));
    assert!(dialer.flush(ts(1_100)).len() == 1);
    // Beyond expiry, nothing is emitted or considered due.
    assert!(dialer.flush(ts(1_600)).is_empty());
    assert_eq!(dialer.next_deadline(ts(1_600)), None);
}
