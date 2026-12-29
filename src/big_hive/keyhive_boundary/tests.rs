//! One named test per law of the [parent module](super), each a short script of the simulation's
//! rig. The rig's oracle checks every law at every command, so a script also fails if it breaks
//! a law it was not written for.

use std::time::Duration;

use super::sim::Sim;
use super::*;

/// Run a membership change (or an ingest from `slot`) to its commit, every call ok.
fn run_locked(sim: &mut Sim, slot: Option<usize>) -> Ticket {
    let ticket = sim.locked(slot);
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0), "{kind} is in flight");
    }
    ticket
}

/// An encryption of `doc` to the point where it is prepared and waits for its commit.
fn prepared(sim: &mut Sim, doc: u64) {
    sim.encrypt(doc);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("encrypt", 0));
}

/// Let the debounce run out and answer every eligibility query.
fn notify_round(sim: &mut Sim) {
    sim.advance(Duration::from_secs(2));
    sim.complete_all("eligible");
}

#[test]
fn law_1_a_preparation_is_applied_only_when_its_commit_landed() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    // the commit failed: it is dropped, and nothing is applied
    sim.settle(0, 1);
    assert!(sim.kinds().is_empty());
    assert!(sim.log.iter().any(|c| c.starts_with("DropEncrypt")));
    assert!(!sim.log.iter().any(|c| c.starts_with("ApplyEncrypt")));
    // the commit landed but the answer was lost: dropped too
    prepared(&mut sim, 0);
    sim.settle(0, 2);
    assert!(sim.kinds().is_empty());
    // the commit landed: applied
    prepared(&mut sim, 0);
    sim.settle(0, 0);
    assert_eq!(sim.kinds(), ["apply"]);
    sim.complete_all("apply");
    sim.quiesce();
}

#[test]
fn a_refused_encryption_is_answered_failed_and_holds_nothing() {
    let mut sim = Sim::new(1, None);
    sim.encrypt(0);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("encrypt", 1));
    assert!(sim.log.iter().any(|c| c.contains("Failed")));
    assert_eq!(sim.prepared_count(), 0);
    sim.quiesce();
}

#[test]
fn encryptions_of_different_documents_run_at_once() {
    let mut sim = Sim::new(1, None);
    sim.encrypt(0);
    sim.encrypt(1);
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["hydrate", "hydrate"], "documents 0 and 1");
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["encrypt", "encrypt", "encrypt"]);
    sim.complete_all("encrypt");
    for _ in 0..3 {
        sim.settle(0, 0);
    }
    sim.quiesce();
}

#[test]
fn law_2_a_locked_operation_commits_all_its_rows() {
    let mut sim = Sim::new(1, None);
    let ticket = run_locked(&mut sim, None);
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert!(
        sim.log.iter().position(|c| c.starts_with("AcquireLock"))
            < sim.log.iter().position(|c| c.starts_with("Begin")),
        "the lock is taken before the transaction"
    );
    sim.quiesce();
}

#[test]
fn law_2_a_refused_run_rolls_back_and_reopens_before_anything_else() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.settle(0, 0);
    sim.complete_all("apply");
    assert_eq!(sim.m.docs.len(), 1, "document 0 is loaded");
    let ticket = sim.locked(None);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("run", 1));
    assert_eq!(sim.kinds(), ["rollback"]);
    // an encryption asked for meanwhile waits: no keyhive call before the reopen
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["rollback"]);
    assert!(sim.complete_kind("rollback", 0));
    assert_eq!(sim.kinds(), ["reopen"]);
    assert!(sim.complete_kind("reopen", 0));
    assert_eq!(sim.reply(ticket), Some(&Err(Refused)));
    // the new instance holds nothing, so the document is hydrated again
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn law_2_a_refused_commit_also_rolls_back_and_reopens() {
    let mut sim = Sim::new(1, None);
    let ticket = sim.locked(None);
    for kind in ["lock", "begin", "run"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("commit", 1));
    assert!(sim.complete_kind("rollback", 0));
    assert!(sim.complete_kind("reopen", 0));
    assert_eq!(sim.reply(ticket), Some(&Err(Refused)));
    sim.quiesce();
}

#[test]
fn law_3_locked_operations_run_one_at_a_time_in_order() {
    let mut sim = Sim::new(1, None);
    let first = sim.locked(None);
    let second = sim.locked(None);
    assert_eq!(sim.kinds(), ["lock"]);
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert_eq!(sim.reply(first), Some(&Ok(())));
    assert_eq!(sim.reply(second), None);
    assert_eq!(sim.kinds(), ["lock"]);
    sim.quiesce();
    assert_eq!(sim.reply(second), Some(&Ok(())));
}

#[test]
fn law_4_only_eligible_sessions_are_told() {
    let mut sim = Sim::new(1, None);
    let (a, b) = (sim.connect(0).unwrap(), sim.connect(1).unwrap());
    let event = sim.fresh_event();
    // Keyline: session b may not see this class of event
    sim.set_standing(1, event % sim::CLASSES, false);
    sim.report_next(vec![(event, None)]);
    run_locked(&mut sim, None);
    notify_round(&mut sim);
    assert_eq!(sim.notified(a), [event]);
    assert!(sim.notified(b).is_empty());
    sim.quiesce();
}

#[test]
fn law_4_an_event_never_goes_back_to_its_source() {
    let mut sim = Sim::new(1, None);
    let (a, b) = (sim.connect(0).unwrap(), sim.connect(1).unwrap());
    let event = sim.fresh_event();
    sim.report_next(vec![(event, Some(a))]);
    run_locked(&mut sim, Some(0));
    notify_round(&mut sim);
    assert!(sim.notified(a).is_empty());
    assert_eq!(sim.notified(b), [event]);
    sim.quiesce();
}

#[test]
fn law_4_a_session_that_lost_standing_before_the_answer_is_not_told() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    let event = sim.fresh_event();
    sim.report_next(vec![(event, None)]);
    run_locked(&mut sim, None);
    // asked at send time, not at commit time
    sim.set_standing(0, event % sim::CLASSES, false);
    notify_round(&mut sim);
    assert!(sim.notified(a).is_empty());
    sim.quiesce();
}

#[test]
fn law_4_each_event_reaches_a_session_once() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    let event = sim.fresh_event();
    sim.report_next(vec![(event, None)]);
    run_locked(&mut sim, None);
    notify_round(&mut sim);
    notify_round(&mut sim);
    assert_eq!(sim.notified(a), [event]);
    assert!(sim.m.is_idle());
}

#[test]
fn law_4_a_reconnect_is_a_new_session_and_a_closed_one_hears_nothing() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    let event = sim.fresh_event();
    sim.report_next(vec![(event, None)]);
    run_locked(&mut sim, None);
    sim.advance(Duration::from_secs(2));
    assert_eq!(sim.kinds(), ["eligible"]);
    // closing cancels the query; whatever it answers is ignored
    sim.disconnect(0);
    sim.complete_all("eligible");
    assert!(sim.notified(a).is_empty());
    let again = sim.connect(0).unwrap();
    assert_ne!(a, again);
    assert!(
        sim.m.is_idle(),
        "events before the connection are not replayed"
    );
}

/// A driver holds a machine's commands back while a sibling individual has the keyhive lock, and
/// goes on reporting outcomes meanwhile. It forgets a call once it reported it, so a cancel that
/// waited must not go out after that.
#[test]
fn law_4_a_cancel_not_yet_taken_is_withdrawn_when_its_query_ends() {
    let mut machine = KeyhiveBoundary::new(Config::default());
    let start = Instant::now();
    let later = start + Config::default().max_delay;
    let mut out = vec![];
    machine.session_opened(7);
    machine.told_by_sibling(&[1]);
    machine.flush(start, &mut out);
    machine.flush(later, &mut out);
    let [Command::Eligible { call, .. }] = out[..] else {
        panic!("the debounce ran out and only the session is asked about: {out:?}");
    };
    out.clear();

    machine.session_closed(7);
    machine.eligible(call, Ended::Done(BTreeSet::from([1])));
    machine.flush(later, &mut out);
    assert!(out.is_empty(), "{out:?}");
}

#[test]
fn law_4_events_inside_the_debounce_share_one_query() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    let (e1, e2) = (sim.fresh_event(), sim.fresh_event());
    sim.report_next(vec![(e1, None)]);
    run_locked(&mut sim, None);
    sim.advance(Duration::from_millis(50));
    sim.report_next(vec![(e2, None)]);
    run_locked(&mut sim, None);
    sim.advance(Duration::from_millis(50));
    assert!(
        sim.kinds().is_empty(),
        "the debounce restarted with the second event"
    );
    sim.advance(Duration::from_millis(100));
    assert_eq!(sim.kinds(), ["eligible"]);
    sim.complete_all("eligible");
    assert_eq!(sim.notified(a), [e1, e2]);
}

#[test]
fn law_4_a_steady_stream_is_still_asked_about_within_the_maximum_delay() {
    let mut sim = Sim::new(1, None);
    sim.connect(0).unwrap();
    let max = Config::default().max_delay;
    for _ in 0..12 {
        let event = sim.fresh_event();
        sim.report_next(vec![(event, None)]);
        run_locked(&mut sim, None);
        sim.advance(Duration::from_millis(90));
    }
    assert!(
        sim.kinds().contains(&"eligible"),
        "a stream that never pauses for {max:?} is asked about anyway"
    );
    sim.quiesce();
}

#[test]
fn an_encryptions_events_are_told_once_it_is_applied() {
    // a rotation's CGKA op rides the commit of the change
    let mut told = false;
    for seed in 0..64u64 {
        let mut sim = Sim::new(seed, None);
        let a = sim.connect(0).unwrap();
        prepared(&mut sim, 0);
        sim.settle(0, 0);
        sim.complete_all("apply");
        notify_round(&mut sim);
        told |= !sim.notified(a).is_empty();
        sim.quiesce();
    }
    assert!(told, "some seed's encryption carried an event");
}

#[test]
fn law_5_a_document_is_hydrated_before_it_is_used_and_again_after_an_eviction() {
    let mut sim = Sim::new(1, None);
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["encrypt"]);
    sim.complete_all("encrypt");
    // the hub saw another process move the version: evicted once nothing prepared refers to it
    sim.evict(0);
    assert!(!sim.log.iter().any(|c| c.starts_with("Evict")));
    sim.settle(0, 0);
    sim.complete_all("apply");
    assert!(sim.log.iter().any(|c| c.starts_with("Evict")));
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn law_5_an_eviction_during_a_hydration_hydrates_again() {
    let mut sim = Sim::new(1, None);
    sim.encrypt(0);
    sim.evict(0);
    assert_eq!(sim.kinds(), ["hydrate"]);
    assert!(sim.complete_kind("hydrate", 0));
    // what it read may be stale: evicted, and loaded afresh for the request
    assert!(sim.log.iter().any(|c| c.starts_with("Evict")));
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn law_6_low_prekeys_are_refilled_by_a_locked_operation_of_their_own() {
    let mut sim = Sim::new(1, None);
    sim.prekeys(3);
    assert_eq!(sim.kinds(), ["lock"]);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(
        sim.log
            .iter()
            .any(|c| c.starts_with("Run") && c.contains("refill: true")),
        "the run refills"
    );
    sim.quiesce();
}

#[test]
fn law_6_a_queued_operation_carries_the_refill() {
    let mut sim = Sim::new(1, None);
    let ticket = sim.locked(None);
    sim.prekeys(2);
    run_locked_tail(&mut sim);
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert!(
        sim.kinds().is_empty(),
        "no operation of its own: the queued one restored the floor"
    );
    sim.quiesce();
}

/// The steps after the lock was requested.
fn run_locked_tail(sim: &mut Sim) {
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0));
    }
}

#[test]
fn law_7_a_store_failure_traps_and_nothing_follows() {
    let mut sim = Sim::new(1, None);
    sim.connect(0).unwrap();
    sim.encrypt(0);
    sim.encrypt(1);
    assert!(sim.complete_kind("hydrate", 2));
    assert!(sim.m.is_trapped());
    assert!(sim.log.last().unwrap().starts_with("Trap"));
    let issued = sim.log.len();
    sim.complete_all("hydrate");
    sim.locked(None);
    sim.encrypt(2);
    sim.advance(Duration::from_secs(5));
    assert_eq!(sim.log.len(), issued, "no command follows a trap");
    assert_eq!(sim.m.next_due(), None);
    sim.quiesce();
}

#[test]
fn law_7_a_store_failure_inside_a_locked_operation_traps_without_a_rollback() {
    let mut sim = Sim::new(1, None);
    sim.locked(None);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("run", 2));
    assert!(sim.log.last().unwrap().starts_with("Trap"));
    assert!(!sim.log.iter().any(|c| c.starts_with("Rollback")));
}

/// Refuse the refill-bearing operation that is next to run, all the way through the reopen.
fn refuse_refill(sim: &mut Sim) {
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("run", 1));
    assert!(sim.complete_kind("rollback", 0));
    assert!(sim.complete_kind("reopen", 0));
}

#[test]
fn law_8_a_refused_refill_is_retried_on_a_growing_backoff() {
    let mut sim = Sim::new(1, None);
    let config = Config::default();
    sim.prekeys(1);
    refuse_refill(&mut sim);
    assert!(sim.kinds().is_empty(), "the retry waits for its deadline");
    let first = sim.m.next_due().expect("a retry deadline");
    sim.advance(config.refill_backoff_min / 2);
    assert!(sim.kinds().is_empty());
    sim.tick();
    assert_eq!(sim.kinds(), ["lock"], "the retry runs at the deadline");
    // refused again: the wait doubles
    let before = sim.m.next_due();
    assert_eq!(before, None);
    refuse_refill(&mut sim);
    let second = sim.m.next_due().expect("a second deadline");
    assert!(
        second - first >= config.refill_backoff_min * 2,
        "the second wait is twice the first"
    );
    sim.tick();
    // and a refill that succeeds resets it
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert_eq!(sim.m.next_due(), None);
    sim.quiesce();
}

#[test]
fn law_8_the_backoff_is_capped() {
    let mut sim = Sim::new(1, None);
    let config = Config::default();
    sim.prekeys(1);
    for _ in 0..12 {
        refuse_refill(&mut sim);
        sim.tick();
    }
    refuse_refill(&mut sim);
    let due = sim.m.next_due().expect("a deadline");
    let wait = due - sim.now();
    assert!(wait <= config.refill_backoff_max, "{wait:?}");
    sim.quiesce();
}

#[test]
fn law_8_an_operation_before_the_deadline_carries_the_refill_and_resets_the_backoff() {
    let mut sim = Sim::new(1, None);
    sim.prekeys(1);
    refuse_refill(&mut sim);
    assert!(sim.m.next_due().is_some());
    let ticket = run_locked(&mut sim, None);
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert_eq!(
        sim.m.next_due(),
        None,
        "the floor is back, so no retry is due"
    );
    sim.quiesce();
}

#[test]
fn decryption_hydrates_first_and_answers_the_caller() {
    let mut sim = Sim::new(1, None);
    sim.decrypt(1);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["decrypt"]);
    sim.complete_all("decrypt");
    assert!(sim.log.iter().any(|c| c.starts_with("Decrypted")));
    // loaded now: the next one goes straight out
    sim.decrypt(1);
    assert_eq!(sim.kinds(), ["decrypt"]);
    sim.quiesce();
}

#[test]
fn a_refused_decryption_is_answered_failed() {
    let mut sim = Sim::new(1, None);
    sim.decrypt(0);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("decrypt", 1));
    assert!(
        sim.log
            .iter()
            .any(|c| c.starts_with("Decrypted") && c.contains("Failed"))
    );
    sim.quiesce();
}

#[test]
fn law_3_a_decryption_in_flight_holds_the_lock_off_and_a_locked_operation_holds_decryptions_back() {
    let mut sim = Sim::new(1, None);
    sim.decrypt(0);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["decrypt"]);
    let ticket = sim.locked(None);
    assert_eq!(
        sim.kinds(),
        ["decrypt"],
        "the lock waits for the decryption"
    );
    // another decryption asked for meanwhile waits behind the locked operation
    sim.decrypt(0);
    assert_eq!(sim.kinds(), ["decrypt"]);
    sim.complete_all("decrypt");
    assert_eq!(sim.kinds(), ["lock"]);
    sim.complete_all("lock");
    assert_eq!(sim.kinds(), ["begin"]);
    sim.complete_all("begin");
    sim.decrypt(0);
    assert_eq!(sim.kinds(), ["run"], "nothing starts during the operation");
    sim.complete_all("run");
    sim.complete_all("commit");
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    sim.quiesce();
}

#[test]
fn law_7_a_store_failure_in_a_decryption_traps() {
    let mut sim = Sim::new(1, None);
    sim.decrypt(0);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("decrypt", 2));
    assert!(sim.m.is_trapped());
}

#[test]
fn law_3_an_encryption_in_flight_holds_the_lock_off_and_the_lock_holds_new_ones_back() {
    let mut sim = Sim::new(1, None);
    sim.encrypt(0);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["encrypt"]);
    let ticket = sim.locked(None);
    assert_eq!(sim.kinds(), ["encrypt"], "the lock waits for the call");
    sim.encrypt(1);
    assert_eq!(
        sim.kinds(),
        ["encrypt"],
        "a new one waits behind the operation"
    );
    sim.complete_all("encrypt");
    assert_eq!(sim.kinds(), ["lock"]);
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert_eq!(
        sim.kinds().len(),
        1,
        "the held encryption starts after the release"
    );
    sim.quiesce();
}

#[test]
fn law_3_a_prepared_encryption_waiting_for_its_commit_does_not_hold_the_lock() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    let ticket = sim.locked(None);
    assert_eq!(
        sim.kinds(),
        ["lock"],
        "nothing is in flight, so the lock is taken"
    );
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    sim.quiesce();
}

#[test]
fn law_3_a_settlement_during_a_locked_operation_applies_after_it() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.locked(None);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    // the commit landed meanwhile; keyhive is busy, so the apply waits for the release
    sim.settle(0, 0);
    assert_eq!(sim.kinds(), ["run"]);
    assert!(sim.complete_kind("run", 0));
    assert!(sim.complete_kind("commit", 0));
    assert_eq!(sim.kinds(), ["apply"]);
    sim.quiesce();
}

#[test]
fn law_10_a_documents_next_encryption_waits_for_the_apply_of_the_one_before() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    // the first change's commit landed, and the document's next change is asked for at once
    sim.settle(0, 0);
    sim.encrypt(0);
    assert_eq!(
        sim.kinds(),
        ["apply"],
        "the encryption is held behind the apply"
    );
    // another document is not held back
    sim.encrypt(1);
    assert_eq!(sim.kinds(), ["apply", "hydrate"]);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["apply", "encrypt"]);
    // the apply is answered, and the held encryption goes
    assert!(sim.complete_kind("apply", 0));
    assert_eq!(sim.kinds(), ["encrypt", "encrypt"]);
    sim.complete_all("encrypt");
    sim.settle(0, 0);
    sim.settle(0, 0);
    sim.complete_all("apply");
    sim.quiesce();
}

#[test]
fn a_refused_apply_releases_the_held_encryption_after_the_document_is_reloaded() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.settle(0, 0);
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["apply"]);
    // a locked operation ran since the commit: the apply is refused and the document evicted
    assert!(sim.complete_kind("apply", 1));
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn the_epoch_the_encryption_was_made_under_travels_with_its_answer() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    assert!(sim.log.iter().any(|c| c.contains("epoch: 0")));
    // a membership change touching document 0 moves its epoch
    sim.report_hydrating(vec![0]);
    run_locked(&mut sim, None);
    assert_eq!(sim.epoch(0), 1);
    prepared(&mut sim, 0);
    assert!(sim.log.iter().any(|c| c.contains("epoch: 1")));
    sim.quiesce();
}

#[test]
fn an_encryption_made_before_a_membership_change_is_stale_at_its_commit() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.report_hydrating(vec![0]);
    run_locked(&mut sim, None);
    // the commit executor sees the epoch moved and fails the plan: dropped, never applied
    sim.settle(0, 0);
    assert!(sim.kinds().is_empty());
    assert!(!sim.log.iter().any(|c| c.starts_with("ApplyEncrypt")));
    assert!(sim.log.iter().any(|c| c.starts_with("DropEncrypt")));
    sim.quiesce();
}

#[test]
fn a_stale_apply_evicts_the_document_so_keyhive_reloads_it() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.settle(0, 0);
    // a locked operation ran between the commit and the apply: the apply is refused
    assert_eq!(sim.kinds(), ["apply"]);
    assert!(sim.complete_kind("apply", 1));
    assert!(sim.log.iter().any(|c| c.starts_with("Evict")));
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn law_2_a_preparation_made_before_a_reopen_is_not_applied_after_it() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    let ticket = sim.locked(None);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("run", 1));
    assert!(sim.complete_kind("rollback", 0));
    assert!(sim.complete_kind("reopen", 0));
    assert_eq!(sim.reply(ticket), Some(&Err(Refused)));
    // the commit landed all the same: the preparation died with the old instance
    sim.settle(0, 0);
    assert!(!sim.log.iter().any(|c| c.starts_with("ApplyEncrypt")));
    sim.quiesce();
}

#[test]
fn a_serve_needs_no_hydration_and_is_answered_to_its_asker() {
    let mut sim = Sim::new(1, None);
    let ask = sim.serve();
    assert_eq!(sim.kinds(), ["serve"], "a serve names no document");
    assert!(sim.complete_kind("serve", 0));
    assert!(sim.m.docs.is_empty(), "serving loads nothing");
    assert!(
        sim.log
            .iter()
            .any(|c| c.starts_with(&format!("Served {{ call: {ask}, outcome: Done"))),
        "{:?}",
        sim.log
    );
    sim.quiesce();
}

#[test]
fn a_refused_serve_is_answered_failed_and_a_store_failure_traps() {
    let mut sim = Sim::new(1, None);
    sim.serve();
    assert!(sim.complete_kind("serve", 1));
    assert!(
        sim.log
            .iter()
            .any(|c| c.starts_with("Served") && c.contains("Failed"))
    );
    sim.serve();
    assert!(sim.complete_kind("serve", 2));
    assert!(sim.m.is_trapped());
}

#[test]
fn law_3_a_serve_in_flight_holds_the_lock_off_and_a_locked_operation_holds_serves_back() {
    let mut sim = Sim::new(1, None);
    sim.serve();
    let ticket = sim.locked(None);
    assert_eq!(sim.kinds(), ["serve"], "the lock waits for the serve");
    assert!(sim.complete_kind("serve", 0));
    assert_eq!(sim.kinds(), ["lock"]);
    // a serve asked for meanwhile waits for the operation
    sim.serve();
    assert_eq!(sim.kinds(), ["lock"]);
    for kind in ["lock", "begin", "run", "commit"] {
        assert!(sim.complete_kind(kind, 0), "{kind}");
    }
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert_eq!(
        sim.kinds(),
        ["serve"],
        "the held serve goes out after the release"
    );
    sim.quiesce();
}

#[test]
fn law_3_serves_run_beside_encryptions() {
    let mut sim = Sim::new(1, None);
    prepared(&mut sim, 0);
    sim.serve();
    sim.serve();
    assert_eq!(sim.kinds(), ["serve", "serve"]);
    sim.settle(0, 1);
    sim.quiesce();
}

#[test]
fn law_12_a_session_holds_a_card_only_once_its_card_operation_committed() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    assert!(!sim.m.has_card(a));
    let ticket = sim.card(0).unwrap();
    for kind in ["lock", "begin", "run"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(!sim.m.has_card(a), "not before the commit");
    assert!(sim.complete_kind("commit", 0));
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert!(sim.m.has_card(a));
    // a closed session's card is forgotten, and a reconnect starts without one
    sim.disconnect(0);
    assert!(!sim.m.has_card(a));
    let b = sim.connect(0).unwrap();
    assert!(!sim.m.has_card(b));
    sim.quiesce();
}

#[test]
fn law_12_a_refused_card_operation_leaves_the_session_without_one() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    let ticket = sim.card(0).unwrap();
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0));
    }
    assert!(sim.complete_kind("run", 1));
    sim.complete_all("rollback");
    sim.complete_all("reopen");
    assert_eq!(sim.reply(ticket), Some(&Err(Refused)));
    assert!(!sim.m.has_card(a));
    sim.quiesce();
}

#[test]
fn a_card_whose_session_closed_while_it_waited_is_taken_but_not_held() {
    let mut sim = Sim::new(1, None);
    let a = sim.connect(0).unwrap();
    sim.locked(None);
    sim.card(0).unwrap();
    sim.disconnect(0);
    sim.quiesce();
    assert!(!sim.m.has_card(a));
}

#[test]
fn law_13_a_founded_document_is_held_loaded_once_its_founding_commits() {
    let mut sim = Sim::new(1, None);
    let ticket = sim.found(0);
    for kind in ["lock", "begin", "run"] {
        assert!(sim.complete_kind(kind, 0), "{kind}");
    }
    assert!(sim.complete_kind("commit", 0));
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    assert_eq!(sim.m.docs.get(&0), Some(&Load::Loaded));
    // the first encryption needs no hydration: keyhive holds the document it just founded
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["encrypt"]);
    sim.complete_all("encrypt");
    sim.settle(0, 1);
    sim.quiesce();
}

#[test]
fn law_13_a_refused_founding_leaves_the_document_to_be_hydrated() {
    let mut sim = Sim::new(1, None);
    let ticket = sim.found(0);
    for kind in ["lock", "begin"] {
        assert!(sim.complete_kind(kind, 0), "{kind}");
    }
    assert!(sim.complete_kind("run", 1));
    sim.complete_all("rollback");
    sim.complete_all("reopen");
    assert_eq!(sim.reply(ticket), Some(&Err(Refused)));
    assert!(sim.m.docs.is_empty());
    sim.encrypt(0);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.quiesce();
}

#[test]
fn an_epoch_key_read_hydrates_first_and_answers_the_caller() {
    let mut sim = Sim::new(1, None);
    sim.epoch_key(1, false);
    assert_eq!(sim.kinds(), ["hydrate"]);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["epoch_key"]);
    sim.complete_all("epoch_key");
    assert!(sim.log.iter().any(|c| c.starts_with("EpochKeyed")));
    // loaded now: the next one, for a named epoch, goes straight out
    sim.epoch_key(1, true);
    assert_eq!(sim.kinds(), ["epoch_key"]);
    sim.quiesce();
}

#[test]
fn a_refused_epoch_key_read_is_answered_failed() {
    let mut sim = Sim::new(1, None);
    sim.epoch_key(0, false);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("epoch_key", 1));
    assert!(
        sim.log
            .iter()
            .any(|c| c.starts_with("EpochKeyed") && c.contains("Failed"))
    );
    sim.quiesce();
}

#[test]
fn law_3_an_epoch_key_read_in_flight_holds_the_lock_off_and_a_locked_operation_holds_reads_back() {
    let mut sim = Sim::new(1, None);
    sim.epoch_key(0, false);
    sim.complete_all("hydrate");
    assert_eq!(sim.kinds(), ["epoch_key"]);
    let ticket = sim.locked(None);
    assert_eq!(sim.kinds(), ["epoch_key"], "the lock waits for the read");
    sim.epoch_key(0, true);
    assert_eq!(sim.kinds(), ["epoch_key"]);
    sim.complete_all("epoch_key");
    assert_eq!(sim.kinds(), ["lock"]);
    sim.complete_all("lock");
    sim.complete_all("begin");
    sim.epoch_key(0, false);
    assert_eq!(sim.kinds(), ["run"], "nothing starts during the operation");
    sim.complete_all("run");
    sim.complete_all("commit");
    assert_eq!(sim.reply(ticket), Some(&Ok(())));
    sim.quiesce();
}

#[test]
fn law_7_a_store_failure_in_an_epoch_key_read_traps() {
    let mut sim = Sim::new(1, None);
    sim.epoch_key(0, false);
    sim.complete_all("hydrate");
    assert!(sim.complete_kind("epoch_key", 2));
    assert!(sim.m.is_trapped());
}
