use super::*;

fn subject(byte: u8) -> Identifier {
    Identifier::from_bytes(
        ed25519_dalek::SigningKey::from_bytes(&[byte; 32])
            .verifying_key()
            .to_bytes(),
    )
    .unwrap()
}

#[test]
fn reordered_hints_collapse_and_retarget_only_the_current_dependencies() {
    let mut schedule = Schedule::default();
    let a = ([1; 32], [5; 16]);
    let b = ([2; 32], [5; 16]);
    let old = subject(1);
    let next = subject(2);
    let common = subject(3);
    schedule.track(a, vec![old.to_bytes(), common.to_bytes()]);
    schedule.track(b, vec![common.to_bytes()]);
    schedule.wake(next);
    assert!(schedule.ready.is_empty());
    schedule.running.insert(a);
    for _ in 0..100 {
        schedule.wake(old);
    }
    assert_eq!(schedule.ready, BTreeSet::from([a]));
    assert!(
        schedule
            .ready
            .difference(&schedule.running)
            .next()
            .is_none()
    );
    schedule.track(a, vec![next.to_bytes()]);
    schedule.finish(a, false, Some(20));
    assert_eq!(schedule.ready.pop_first(), Some(a), "a second pass is owed");
    schedule.wake(old);
    assert!(schedule.ready.is_empty());
    schedule.wake(common);
    assert_eq!(schedule.ready.pop_first(), Some(b));
    schedule.track(a, vec![]);
    schedule.wake(next);
    assert!(schedule.ready.is_empty());
    assert_eq!(schedule.affected.len(), 1);
}

#[test]
fn one_deadline_per_agreement_and_no_retry_past_term() {
    let mut schedule = Schedule::default();
    let key = ([1; 32], [5; 16]);
    schedule.running.insert(key);
    schedule.finish(key, true, Some(1));
    assert_eq!(schedule.due, BTreeSet::from([(1, key)]));
    schedule.running.insert(key);
    schedule.finish(key, false, Some(5));
    assert_eq!(schedule.due, BTreeSet::from([(5, key)]));
    assert!(schedule.failures.is_empty());
    schedule.running.insert(key);
    schedule.finish(key, false, None);
    assert!(schedule.due.is_empty());
    assert!(schedule.deadlines.is_empty());
}
