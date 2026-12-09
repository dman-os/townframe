//! One test per law of the replay machine, numbered as the [module](crate::replay) numbers
//! them.

use super::*;

#[test]
fn law_1_replay_answers_from_the_journal() {
    let journal = vec![
        entry(run("charge"), value("7")),
        entry(sleep(), value("null")),
        entry(signal("nudge"), StepOutcome::TimedOut),
        entry(promise("approval"), terminal("declined")),
    ];
    let mut machine = attempt(journal.clone());
    for (index, recorded) in journal.into_iter().enumerate() {
        assert_eq!(machine.cursor(), index as StepIndex);
        assert_eq!(
            machine.enter(recorded.meta),
            Entered::Replayed(recorded.outcome)
        );
        assert_eq!(machine.take_yield(), None, "a replayed step yields nothing");
        assert_eq!(machine.take_settled(), None);
    }
    assert_eq!(machine.cursor(), 4);
    assert!(!machine.is_ended());
}

#[test]
fn law_2_a_fork_ends_the_attempt() {
    // Another name at a recorded step.
    let mut machine = attempt(vec![entry(run("charge"), value("7"))]);
    assert_eq!(machine.enter(run("refund")), Entered::Ended);
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Faulted(Fault::Diverged {
            step: 0,
            expected: run("charge"),
            found: run("refund"),
        }))
    );
    assert!(machine.is_ended());
    assert_eq!(machine.cursor(), 0, "the forked step was not passed");

    // Another kind, later in the journal, with the same name.
    let mut machine = attempt(vec![
        entry(run("charge"), value("7")),
        entry(signal("approval"), value("true")),
    ]);
    assert_eq!(machine.enter(run("charge")), Entered::Replayed(value("7")));
    assert_eq!(machine.enter(promise("approval")), Entered::Ended);
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Faulted(Fault::Diverged {
            step: 1,
            expected: signal("approval"),
            found: promise("approval"),
        }))
    );

    // A name where none is recorded.
    let mut machine = attempt(vec![entry(sleep(), value("null"))]);
    assert_eq!(
        machine.enter(meta(StepKind::Sleep, Some("nap"))),
        Entered::Ended
    );
    assert!(machine.is_ended());
}

#[test]
fn law_3_fresh_steps_are_numbered_by_the_journal() {
    let mut machine = attempt(vec![
        entry(run("a"), value("1")),
        entry(run("b"), value("2")),
    ]);
    assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
    assert_eq!(machine.enter(run("b")), Entered::Replayed(value("2")));

    assert_eq!(machine.enter(run("c")), Entered::Fresh);
    assert_eq!(machine.cursor(), 2, "the step in flight is the cursor");
    machine.ran(value("3"));
    assert_eq!(
        answer(&mut machine, 10, value("null")),
        Yield::Completed {
            step: 2,
            meta: run("c"),
            outcome: value("3"),
        }
    );
    assert_eq!(machine.take_settled(), Some(Settled::Committed));

    assert_eq!(machine.enter(sleep()), Entered::Fresh);
    machine.wait(Wait::Timer { duration_ms: 500 });
    assert_eq!(
        answer(&mut machine, 20, value("null")),
        Yield::Wait {
            step: 3,
            meta: sleep(),
            wait: Wait::Timer { duration_ms: 500 },
        }
    );
    assert_eq!(
        machine.take_settled(),
        Some(Settled::Resolved(value("null")))
    );

    assert_eq!(machine.enter(signal("nudge")), Entered::Fresh);
    machine.wait(Wait::Signal {
        timeout_ms: Some(30),
    });
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Wait {
            step: 4,
            meta: signal("nudge"),
            wait: Wait::Signal {
                timeout_ms: Some(30)
            },
        })
    );
}

#[test]
fn law_4_durability_before_visibility() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(machine.take_settled(), None, "not reported yet");
    machine.ran(value("1"));
    assert_eq!(machine.take_settled(), None, "reported, not yet yielded");
    let yielded = machine.take_yield();
    assert!(matches!(yielded, Some(Yield::Completed { step: 0, .. })));
    assert_eq!(machine.take_settled(), None, "yielded, not yet recorded");
    assert_eq!(machine.cursor(), 0);
    machine.resumed(at(5), Resume::Committed { step: 0 });
    assert_eq!(machine.cursor(), 0, "the wflow has not taken it yet");
    assert_eq!(machine.take_settled(), Some(Settled::Committed));
    assert_eq!(machine.take_settled(), None, "handed over once");
    assert_eq!(machine.cursor(), 1);

    // A wait settles with the partition's outcome, whichever it is.
    for resolution in [value("\"go\""), StepOutcome::TimedOut, terminal("rejected")] {
        let mut machine = attempt(vec![]);
        assert_eq!(machine.enter(promise("approval")), Entered::Fresh);
        machine.wait(Wait::Promise { timeout_ms: None });
        assert_eq!(machine.take_settled(), None);
        answer(&mut machine, 5, resolution.clone());
        assert_eq!(machine.take_settled(), Some(Settled::Resolved(resolution)));
        assert_eq!(machine.take_settled(), None);
    }
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_resume_for_another_step_panics() {
    let mut machine = attempt(vec![]);
    commit_run(&mut machine, "a", value("1"), 5);
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    machine.ran(value("2"));
    machine.take_yield();
    machine.resumed(at(6), Resume::Committed { step: 0 });
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_commit_does_not_answer_a_wait() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(sleep()), Entered::Fresh);
    machine.wait(Wait::Timer { duration_ms: 1 });
    machine.take_yield();
    machine.resumed(at(5), Resume::Committed { step: 0 });
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_resolution_does_not_answer_a_completion() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.ran(value("1"));
    machine.take_yield();
    machine.resumed(
        at(5),
        Resume::Resolved {
            step: 0,
            outcome: value("1"),
        },
    );
}

#[test]
#[should_panic(expected = "is still pending")]
fn law_4_a_resume_before_the_yield_is_taken_panics() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.ran(value("1"));
    machine.resumed(at(5), Resume::Committed { step: 0 });
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_resume_with_nothing_in_flight_panics() {
    let mut machine = attempt(vec![]);
    machine.resumed(at(5), Resume::Committed { step: 0 });
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_second_resume_panics() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.ran(value("1"));
    answer(&mut machine, 5, value("null"));
    machine.resumed(at(6), Resume::Committed { step: 0 });
}

#[test]
#[should_panic(expected = "does not answer the yield in flight")]
fn law_4_a_resume_after_the_end_panics() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.ran(value("1"));
    machine.take_yield();
    machine.failed("gone".into());
    machine.take_yield();
    machine.resumed(at(5), Resume::Committed { step: 0 });
}

#[test]
fn law_5_without_a_policy_a_failed_run_is_the_partitions_to_retry() {
    let mut machine = ReplayMachine::new(
        at(0),
        vec![entry(run("a"), value("1"))],
        failures(9, 90_000),
    );
    assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(50), "the network is down".into(), None),
        RunFailed::Ended
    );
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Failed {
            at: 1,
            error: "the network is down".into(),
            retry_after_ms: None,
        })
    );
    assert!(machine.is_ended());
    assert_eq!(machine.take_settled(), None);
}

#[test]
fn law_6_a_policy_decides_from_the_failures_since_progress() {
    // One failure before this attempt: this is the second, and the delay has doubled once.
    let mut machine = ReplayMachine::new(at(0), vec![], failures(1, 500));
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(250), "down".into(), Some(&policy(Some(3), None))),
        RunFailed::Ended
    );
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Failed {
            at: 0,
            error: "down".into(),
            retry_after_ms: Some(200),
        })
    );
    assert!(machine.is_ended());

    // Two before: this is the third of three, and the error becomes the step's outcome, which
    // settles like any other.
    let mut machine = ReplayMachine::new(at(0), vec![], failures(2, 500));
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(250), "down".into(), Some(&policy(Some(3), None))),
        RunFailed::GaveUp
    );
    assert!(!machine.is_ended());
    assert_eq!(
        machine.take_settled(),
        None,
        "the failure is not recorded yet"
    );
    assert_eq!(
        answer(&mut machine, 300, value("null")),
        Yield::Completed {
            step: 0,
            meta: run("a"),
            outcome: terminal("down"),
        }
    );
    assert_eq!(machine.take_settled(), Some(Settled::Committed));
    assert_eq!(machine.cursor(), 1);

    // The loop's duration is the partition's plus this attempt's: 500ms + 499ms is within a
    // second, 500ms + 500ms is not.
    for (failed_at_ms, gave_up) in [(499, false), (500, true)] {
        let mut machine = ReplayMachine::new(at(0), vec![], failures(1, 500));
        assert_eq!(machine.enter(run("a")), Entered::Fresh);
        let answered = machine.run_failed(
            at(failed_at_ms),
            "down".into(),
            Some(&policy(None, Some(1000))),
        );
        let expected = if gave_up {
            RunFailed::GaveUp
        } else {
            RunFailed::Ended
        };
        assert_eq!(answered, expected, "failed at {failed_at_ms}ms");
    }
}

#[test]
fn law_7_progress_resets_the_retry_loop() {
    // Far past both bounds at the start: without progress the next failure gives up.
    let exhausted = failures(50, 3_600_000);
    let bounded = policy(Some(3), Some(1000));
    let mut machine = ReplayMachine::new(at(0), vec![], exhausted);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(10), "down".into(), Some(&bounded)),
        RunFailed::GaveUp
    );

    // A step committed at 400ms: the run after it is on its first failure, 300ms into a new
    // loop.
    let mut machine = ReplayMachine::new(at(0), vec![], exhausted);
    commit_run(&mut machine, "a", value("1"), 400);
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(700), "down".into(), Some(&bounded)),
        RunFailed::Ended
    );
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Failed {
            at: 1,
            error: "down".into(),
            retry_after_ms: Some(100),
        })
    );

    // The new loop is timed from the resume, not from the attempt's start: a second past the
    // resume is past the bound.
    let mut machine = ReplayMachine::new(at(0), vec![], exhausted);
    commit_run(&mut machine, "a", value("1"), 400);
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(1399), "down".into(), Some(&bounded)),
        RunFailed::Ended
    );
    let mut machine = ReplayMachine::new(at(0), vec![], exhausted);
    commit_run(&mut machine, "a", value("1"), 400);
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(1400), "down".into(), Some(&bounded)),
        RunFailed::GaveUp
    );

    // A resolved wait is progress too. A replayed step is not: it was recorded before the
    // failures were counted.
    let mut machine = ReplayMachine::new(at(0), vec![], exhausted);
    assert_eq!(machine.enter(sleep()), Entered::Fresh);
    machine.wait(Wait::Timer { duration_ms: 1 });
    answer(&mut machine, 400, value("null"));
    assert!(machine.take_settled().is_some());
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(700), "down".into(), Some(&bounded)),
        RunFailed::Ended
    );
    let mut machine = ReplayMachine::new(at(0), vec![entry(run("a"), value("1"))], exhausted);
    assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(10), "down".into(), Some(&bounded)),
        RunFailed::GaveUp
    );
}

#[test]
fn law_8_the_wflows_return_is_checked_against_the_journal() {
    let journal = vec![entry(run("a"), value("1")), entry(run("b"), value("2"))];

    // The whole journal replayed, and one fresh step after it.
    let mut machine = attempt(journal.clone());
    assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
    assert_eq!(machine.enter(run("b")), Entered::Replayed(value("2")));
    commit_run(&mut machine, "c", value("3"), 5);
    machine.returned(Ok("\"done\"".into()));
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Finished {
            steps: 3,
            result: Ok("\"done\"".into()),
        })
    );
    assert!(machine.is_ended());

    // A terminal failure is a result like a value is.
    let mut machine = attempt(vec![]);
    machine.returned(Err(TerminalError::new("declined")));
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Finished {
            steps: 0,
            result: Err(TerminalError::new("declined")),
        })
    );

    // Returning short of the journal is a fork, whatever is returned.
    for result in [Ok("1".to_owned()), Err(TerminalError::new("declined"))] {
        let mut machine = attempt(journal.clone());
        assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
        machine.returned(result);
        assert_eq!(
            machine.take_yield(),
            Some(Yield::Faulted(Fault::Truncated {
                steps: 1,
                recorded: 2,
            }))
        );
        assert!(machine.is_ended());
    }

    // Failing short of it is a plain failure.
    let mut machine = attempt(journal);
    assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
    machine.failed("out of memory".into());
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Failed {
            at: 1,
            error: "out of memory".into(),
            retry_after_ms: None,
        })
    );
    assert!(machine.is_ended());
}

/// A machine with step 1 fresh and in flight, in each of the four states that is: entered,
/// proposed, parked and answered.
fn in_flight() -> Vec<(&'static str, ReplayMachine)> {
    let base = || {
        let mut machine = attempt(vec![entry(run("a"), value("1"))]);
        assert_eq!(machine.enter(run("a")), Entered::Replayed(value("1")));
        machine
    };
    let mut entered = base();
    assert_eq!(entered.enter(run("b")), Entered::Fresh);
    let mut proposed = base();
    assert_eq!(proposed.enter(run("b")), Entered::Fresh);
    proposed.ran(value("2"));
    proposed.take_yield();
    let mut parked = base();
    assert_eq!(parked.enter(sleep()), Entered::Fresh);
    parked.wait(Wait::Timer { duration_ms: 1 });
    parked.take_yield();
    let mut answered = base();
    assert_eq!(answered.enter(run("b")), Entered::Fresh);
    answered.ran(value("2"));
    answer(&mut answered, 5, value("null"));
    vec![
        ("entered", entered),
        ("proposed", proposed),
        ("parked", parked),
        ("answered", answered),
    ]
}

#[test]
fn law_9_steps_are_sequential() {
    let abandoned = Some(Yield::Faulted(Fault::Abandoned { step: 1 }));
    for (state, mut machine) in in_flight() {
        assert_eq!(machine.enter(run("c")), Entered::Ended, "{state}");
        assert_eq!(machine.take_yield(), abandoned, "{state}");
        assert!(machine.is_ended(), "{state}");
        assert_eq!(machine.take_settled(), None, "{state}");
    }
    for (state, mut machine) in in_flight() {
        machine.returned(Ok("1".into()));
        assert_eq!(machine.take_yield(), abandoned, "{state}");
        assert!(machine.is_ended(), "{state}");
    }
    for (state, mut machine) in in_flight() {
        machine.failed("gone".into());
        assert_eq!(
            machine.take_yield(),
            Some(Yield::Failed {
                at: 1,
                error: "gone".into(),
                retry_after_ms: None,
            }),
            "{state}"
        );
    }
}

#[test]
fn law_10_one_end() {
    // Each way of ending, and what is left afterwards: nothing.
    type End = fn(&mut ReplayMachine);
    let ends: [(&str, End); 5] = [
        ("diverged", |machine| {
            machine.enter(run("other"));
        }),
        ("failed", |machine| machine.failed("gone".into())),
        ("truncated", |machine| machine.returned(Ok("1".into()))),
        ("finished", |machine| {
            machine.enter(run("a"));
            machine.returned(Ok("1".into()));
        }),
        ("run failed", |machine| {
            machine.enter(run("a"));
            machine.enter(run("b"));
            machine.run_failed(at(5), "down".into(), None);
        }),
    ];
    for (how, end) in ends {
        let mut machine = attempt(vec![entry(run("a"), value("1"))]);
        end(&mut machine);
        assert!(machine.is_ended(), "{how}");
        let first = machine.take_yield().expect("an end is yielded");
        assert!(first.ends_session(), "{how}: {first:?}");
        let cursor = machine.cursor();

        assert_eq!(machine.enter(run("a")), Entered::Ended, "{how}");
        machine.returned(Ok("2".into()));
        machine.failed("again".into());
        assert_eq!(machine.take_settled(), None, "{how}");
        assert_eq!(machine.take_yield(), None, "{how}: the first end stands");
        assert_eq!(machine.cursor(), cursor, "{how}");
    }

    // The end replaces a yield nobody took: the outcome it carried is not recorded, and the
    // partition hears only of the end.
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.ran(value("1"));
    assert_eq!(machine.enter(run("b")), Entered::Ended);
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Faulted(Fault::Abandoned { step: 0 }))
    );
    assert_eq!(machine.take_yield(), None);

    // The first end is the one yielded, even untaken.
    let mut machine = attempt(vec![entry(run("a"), value("1"))]);
    assert_eq!(machine.enter(run("other")), Entered::Ended);
    machine.failed("later".into());
    machine.panicked("trap after end".into());
    machine.returned(Ok("1".into()));
    assert!(matches!(
        machine.take_yield(),
        Some(Yield::Faulted(Fault::Diverged { step: 0, .. }))
    ));

    // A guest trap or import-order violation ends with Fault::Panicked and reports active_step_kind.
    let mut machine = attempt(vec![]);
    assert_eq!(machine.active_step_kind(), None);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(machine.active_step_kind(), Some(StepKind::Run));
    machine.panicked("wasm trap: unreachable".into());
    assert!(machine.is_ended());
    assert_eq!(machine.active_step_kind(), None);
    assert_eq!(
        machine.take_yield(),
        Some(Yield::Faulted(Fault::Panicked {
            message: "wasm trap: unreachable".into(),
        }))
    );
    machine.panicked("second trap ignored".into());
    assert_eq!(machine.take_yield(), None);
}

#[test]
fn law_11_one_yield_at_a_time() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.take_yield(), None, "nothing happened yet");
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(machine.take_yield(), None, "entering a step says nothing");
    machine.ran(value("1"));
    assert!(machine.take_yield().is_some());
    assert_eq!(machine.take_yield(), None, "handed over once");
    machine.resumed(at(5), Resume::Committed { step: 0 });
    assert_eq!(machine.take_yield(), None, "a resume says nothing");
    assert_eq!(machine.take_settled(), Some(Settled::Committed));
    assert_eq!(machine.take_yield(), None);
    machine.returned(Ok("1".into()));
    assert!(machine.take_yield().is_some());
    assert_eq!(machine.take_yield(), None);
}

#[test]
fn law_12_time() {
    // A failure dated before the attempt's start adds nothing to the loop: 999ms stays under
    // the second's bound.
    let mut machine = ReplayMachine::new(at(5000), vec![], failures(1, 999));
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(100), "down".into(), Some(&policy(None, Some(1000)))),
        RunFailed::Ended
    );

    // And one dated before the last resume adds nothing to the loop that started there.
    let mut machine = ReplayMachine::new(at(0), vec![], failures(0, 0));
    commit_run(&mut machine, "a", value("1"), 5000);
    assert_eq!(machine.enter(run("b")), Entered::Fresh);
    assert_eq!(
        machine.run_failed(at(100), "down".into(), Some(&policy(None, Some(1)))),
        RunFailed::Ended
    );
}

#[test]
#[should_panic(expected = "no Run step is active")]
fn reporting_a_run_between_steps_panics() {
    let mut machine = attempt(vec![]);
    machine.ran(value("1"));
}

#[test]
#[should_panic(expected = "no Sleep step is active")]
fn parking_a_run_on_a_timer_panics() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(run("a")), Entered::Fresh);
    machine.wait(Wait::Timer { duration_ms: 1 });
}

#[test]
#[should_panic(expected = "no run step is active")]
fn failing_a_run_that_is_a_wait_panics() {
    let mut machine = attempt(vec![]);
    assert_eq!(machine.enter(sleep()), Entered::Fresh);
    machine.run_failed(at(5), "down".into(), None);
}
