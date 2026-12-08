// -*- mode: Bluespec; -*-
//
// Quint/TLC model of `PartitionMachine` (`src/wflow_core/partition/machine.rs`) for one job key.
//
// Models the complete durable job lifecycle: key-only idempotency & monotonic incarnations,
// authority epoch & lease generation fencing, sequential steps, durable waits (timer, signal,
// promise) with immediate resolution, bounded retry + pause/resume, handler-unavailable & fault
// pausing without burning retries, cooperative cancellation ("stopped before replaced"), and
// receipt retention + pruning.
module partition {
  const MAX_EPOCHS: int
  const MAX_INCARNATIONS: int
  const MAX_GEN: int
  const MAX_STEPS: int
  const MAX_ATTEMPTS: int

  // Mutants (false in valid configurations):
  // Skip authority_epoch fencing check on RecordStep.
  const IGNORE_EPOCH_FENCE: bool
  // Charge a retry attempt when a lease is revoked (crash treated as failure).
  const BURN_RETRY_ON_REVOKE: bool

  type S = {
    epoch: int,
    // "absent" | "runnable" | "running" | "waiting" | "retry" | "paused" | "cancelling" | "receipt"
    phase: str,
    // 0 when never admitted, else 1..MAX_INCARNATIONS
    incarnation: int,
    // 0 when no active lease, else 1..MAX_EPOCHS / 1..MAX_GEN
    leaseEpoch: int,
    leaseGen: int,
    lastGen: int,
    steps: int,
    retries: int,
    // "none" | "timer" | "signal" | "promise"
    waitKind: str,
    signalQueued: bool,
    signalSeen: bool,
    promiseResolved: bool,
    // whether the current timer / retry / receipt retention deadline has been reached
    due: bool,
  }

  // `a` = epoch (or wait kind code), `b` = generation (or step)
  type Event = { kind: str, a: int, b: int }
  type Outcome = { decision: str, detail: str }
  type X = { s: S, o: Outcome }

  val INIT_S: S = {
    epoch: 1,
    phase: "absent",
    incarnation: 0,
    leaseEpoch: 0,
    leaseGen: 0,
    lastGen: 0,
    steps: 0,
    retries: 0,
    waitKind: "none",
    signalQueued: false,
    signalSeen: false,
    promiseResolved: false,
    due: false,
  }

  val NO_EVENT: Event = { kind: "none", a: 0, b: 0 }
  val NO_OUT: Outcome = { decision: "none", detail: "" }

  pure def commit(s: S, tr: str): X = { s: s, o: { decision: "Commit", detail: tr } }
  pure def noop(s: S, r: str): X = { s: s, o: { decision: "Noop", detail: r } }
  pure def reject(s: S, r: str): X = { s: s, o: { decision: "Reject", detail: r } }

  pure def isLive(p: str): bool =
    p != "absent" and p != "receipt"

  pure def settle(s: S): S = {
    ...s,
    phase: "receipt",
    leaseEpoch: 0,
    leaseGen: 0,
    lastGen: 0,
    steps: 0,
    retries: 0,
    waitKind: "none",
    signalQueued: false,
    signalSeen: false,
    promiseResolved: false,
    due: false,
  }

  pure def leaseMatches(s: S, e: int, g: int, checkEpoch: bool): bool =
    s.leaseGen > 0 and s.leaseGen == g and s.leaseEpoch == e and (not(checkEpoch) or e == s.epoch)

  pure def stepEvent(s: S, ev: Event): X = {
    if (ev.kind == "bump_epoch") {
      commit({ ...s, epoch: s.epoch + 1 }, "EpochBumped")
    } else if (ev.kind == "advance_time") {
      commit({ ...s, due: true }, "TimeAdvanced")
    } else if (ev.kind == "submit") {
      if (s.phase != "absent") {
        noop(s, "AlreadyExists")
      } else {
        commit({
          ...s,
          phase: "runnable",
          incarnation: s.incarnation + 1,
          leaseEpoch: 0,
          leaseGen: 0,
          lastGen: 0,
          steps: 0,
          retries: 0,
          waitKind: "none",
          signalQueued: false,
          signalSeen: false,
          promiseResolved: false,
          due: false,
        }, "Admitted")
      }
    } else if (ev.kind == "grant_lease") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase != "runnable") reject(s, "InvalidPhase")
      else {
        val g = s.lastGen + 1
        commit({ ...s, phase: "running", leaseEpoch: s.epoch, leaseGen: g, lastGen: g }, "LeaseGranted")
      }
    } else if (ev.kind == "record_step") {
      val e = ev.a
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, e, g, not(IGNORE_EPOCH_FENCE)))) reject(s, "StaleLease")
      else if (s.phase != "running") reject(s, "InvalidPhase")
      else commit({ ...s, steps: s.steps + 1, retries: 0 }, "StepRecorded")
    } else if (ev.kind == "register_wait") {
      // a = 0 timer, 1 signal, 2 promise; b = generation (epoch = s.epoch)
      val wk = if (ev.a == 0) "timer" else if (ev.a == 1) "signal" else "promise"
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, s.epoch, g, true))) reject(s, "StaleLease")
      else if (s.phase == "waiting") {
        if (s.waitKind == wk) noop(s, "WaitAlreadyRegistered")
        else reject(s, "InvalidPhase")
      }
      else if (s.phase != "running") reject(s, "InvalidPhase")
      else if (wk == "signal" and s.signalQueued) {
        commit({ ...s, steps: s.steps + 1, retries: 0, signalQueued: false }, "WaitResolved")
      } else if (wk == "promise" and s.promiseResolved) {
        commit({ ...s, steps: s.steps + 1, retries: 0 }, "WaitResolved")
      } else {
        commit({ ...s, phase: "waiting", waitKind: wk, due: false }, "WaitRegistered")
      }
    } else if (ev.kind == "fire_deadline") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase != "waiting") reject(s, "InvalidPhase")
      else if (s.waitKind != "timer" or not(s.due)) reject(s, "DeadlineNotDue")
      else {
        val nextPhase = if (s.leaseGen > 0) "running" else "runnable"
        commit({ ...s, phase: nextPhase, waitKind: "none", steps: s.steps + 1, retries: 0, due: false }, "WaitResolved")
      }
    } else if (ev.kind == "send_signal") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase == "cancelling") reject(s, "InvalidPhase")
      else if (s.signalSeen) noop(s, "DuplicateSignal")
      else if (s.phase == "waiting" and s.waitKind == "signal") {
        val nextPhase = if (s.leaseGen > 0) "running" else "runnable"
        commit({
          ...s,
          phase: nextPhase,
          waitKind: "none",
          steps: s.steps + 1,
          retries: 0,
          signalSeen: true,
          due: false,
        }, "WaitResolved")
      } else {
        commit({ ...s, signalQueued: true, signalSeen: true }, "SignalQueued")
      }
    } else if (ev.kind == "resolve_promise") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase == "cancelling") reject(s, "InvalidPhase")
      else if (s.promiseResolved) noop(s, "PromiseAlreadyResolved")
      else if (s.phase == "waiting" and s.waitKind == "promise") {
        val nextPhase = if (s.leaseGen > 0) "running" else "runnable"
        commit({
          ...s,
          phase: nextPhase,
          waitKind: "none",
          steps: s.steps + 1,
          retries: 0,
          promiseResolved: true,
          due: false,
        }, "WaitResolved")
      } else {
        commit({ ...s, promiseResolved: true }, "PromiseRecorded")
      }
    } else if (ev.kind == "attempt_failed") {
      val e = ev.a
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, e, g, true))) reject(s, "StaleLease")
      else if (s.phase != "running") reject(s, "InvalidPhase")
      else {
        val attempts = s.retries + 1
        if (attempts >= MAX_ATTEMPTS) {
          commit({ ...s, phase: "paused", leaseEpoch: 0, leaseGen: 0, retries: attempts, due: false }, "Paused")
        } else {
          commit({ ...s, phase: "retry", leaseEpoch: 0, leaseGen: 0, retries: attempts, due: false }, "RetryScheduled")
        }
      }
    } else if (ev.kind == "fire_retry") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase != "retry") reject(s, "InvalidPhase")
      else if (not(s.due)) reject(s, "DeadlineNotDue")
      else commit({ ...s, phase: "runnable", due: false }, "RetryFired")
    } else if (ev.kind == "attempt_finished") {
      val e = ev.a
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, e, g, true))) reject(s, "StaleLease")
      else if (s.phase != "running") reject(s, "InvalidPhase")
      else commit(settle(s), "Settled")
    } else if (ev.kind == "handler_unavailable") {
      val e = ev.a
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, e, g, true))) reject(s, "StaleLease")
      else if (s.phase != "running") reject(s, "InvalidPhase")
      else commit({ ...s, phase: "paused", leaseEpoch: 0, leaseGen: 0, due: false }, "Paused")
    } else if (ev.kind == "revoke_lease") {
      val e = ev.a
      val g = ev.b
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (not(leaseMatches(s, e, g, true))) reject(s, "StaleLease")
      else if (s.phase == "running") {
        val nextRetries = if (BURN_RETRY_ON_REVOKE) s.retries + 1 else s.retries
        commit({ ...s, phase: "runnable", leaseEpoch: 0, leaseGen: 0, retries: nextRetries }, "LeaseRevoked")
      } else if (s.phase == "waiting") {
        commit({ ...s, leaseEpoch: 0, leaseGen: 0 }, "LeaseRevoked")
      } else if (s.phase == "cancelling") {
        commit(settle(s), "Settled")
      } else {
        reject(s, "InvalidPhase")
      }
    } else if (ev.kind == "recover_stale") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.leaseGen == 0 or s.leaseEpoch == s.epoch) reject(s, "InvalidPhase")
      else if (s.phase == "running") {
        commit({ ...s, phase: "runnable", leaseEpoch: 0, leaseGen: 0 }, "LeaseRevoked")
      } else if (s.phase == "waiting") {
        commit({ ...s, leaseEpoch: 0, leaseGen: 0 }, "LeaseRevoked")
      } else if (s.phase == "cancelling") {
        commit(settle(s), "Settled")
      } else {
        reject(s, "InvalidPhase")
      }
    } else if (ev.kind == "cancel") {
      if (s.phase == "receipt") noop(s, "AlreadySettled")
      else if (s.phase == "absent") reject(s, "UnknownJob")
      else if (s.phase == "cancelling") noop(s, "AlreadyCancelling")
      else if (s.leaseGen > 0) commit({ ...s, phase: "cancelling", waitKind: "none", due: false }, "CancelRequested")
      else commit(settle(s), "Settled")
    } else if (ev.kind == "resume") {
      if (not(isLive(s.phase))) reject(s, "UnknownJob")
      else if (s.phase != "paused") reject(s, "InvalidPhase")
      else commit({ ...s, phase: "runnable", retries: 0, due: false }, "Resumed")
    } else if (ev.kind == "prune") {
      if (s.phase != "receipt") reject(s, "UnknownJob")
      else if (not(s.due)) reject(s, "RetentionNotExpired")
      else commit({ ...s, phase: "absent", due: false }, "Pruned")
    } else {
      reject(s, "InvalidPhase")
    }
  }

  var st: S
  var prevSt: S
  var lastEvent: Event
  var lastOut: Outcome

  action init = all {
    st' = INIT_S,
    prevSt' = INIT_S,
    lastEvent' = NO_EVENT,
    lastOut' = NO_OUT,
  }

  action fire(ev: Event): bool = {
    val res = stepEvent(st, ev)
    all {
      prevSt' = st,
      st' = res.s,
      lastEvent' = ev,
      lastOut' = res.o,
    }
  }

  action anyStep = any {
    all { st.epoch < MAX_EPOCHS, fire({ kind: "bump_epoch", a: 0, b: 0 }) },
    all {
      not(st.due),
      (st.phase == "waiting" and st.waitKind == "timer") or st.phase == "retry" or st.phase == "receipt",
      fire({ kind: "advance_time", a: 0, b: 0 }),
    },
    all {
      st.phase == "absent" implies st.incarnation < MAX_INCARNATIONS,
      fire({ kind: "submit", a: 0, b: 0 }),
    },
    all {
      st.lastGen < MAX_GEN,
      fire({ kind: "grant_lease", a: 0, b: 0 }),
    },
    all {
      st.steps < MAX_STEPS,
      nondet e = oneOf(1.to(st.epoch))
      nondet g = oneOf(if (st.lastGen == 0) Set(1) else 1.to(st.lastGen))
      fire({ kind: "record_step", a: e, b: g }),
    },
    all {
      st.steps < MAX_STEPS,
      nondet wk = oneOf(Set(0, 1, 2))
      nondet g = oneOf(if (st.lastGen == 0) Set(1) else 1.to(st.lastGen))
      fire({ kind: "register_wait", a: wk, b: g }),
    },
    fire({ kind: "fire_deadline", a: 0, b: 0 }),
    fire({ kind: "send_signal", a: 0, b: 0 }),
    fire({ kind: "resolve_promise", a: 0, b: 0 }),
    all {
      nondet e = oneOf(1.to(st.epoch))
      nondet g = oneOf(if (st.lastGen == 0) Set(1) else 1.to(st.lastGen))
      any {
        fire({ kind: "attempt_failed", a: e, b: g }),
        fire({ kind: "attempt_finished", a: e, b: g }),
        fire({ kind: "handler_unavailable", a: e, b: g }),
        fire({ kind: "revoke_lease", a: e, b: g }),
      },
    },
    fire({ kind: "fire_retry", a: 0, b: 0 }),
    fire({ kind: "recover_stale", a: 0, b: 0 }),
    fire({ kind: "cancel", a: 0, b: 0 }),
    fire({ kind: "resume", a: 0, b: 0 }),
    fire({ kind: "prune", a: 0, b: 0 }),
  }

  // ---- Safety invariants ----

  val sShape: bool = and {
    (st.phase == "running" or st.phase == "cancelling") implies st.leaseGen > 0,
    (st.phase == "runnable" or st.phase == "retry" or st.phase == "paused" or st.phase == "absent" or st.phase == "receipt") implies st.leaseGen == 0,
    (st.leaseGen == 0) == (st.leaseEpoch == 0),
    (st.phase == "waiting") == (st.waitKind != "none"),
    st.retries >= 0 and st.retries <= MAX_ATTEMPTS,
    st.steps >= 0 and st.steps <= MAX_STEPS,
    st.incarnation >= 0 and st.incarnation <= MAX_INCARNATIONS,
  }

  // Law 3: No attempt command commits with a stale epoch or stale generation.
  val sEpochAndLeaseFencing: bool =
    (lastEvent.kind == "record_step" and (lastEvent.a != prevSt.epoch or lastEvent.b != prevSt.leaseGen or prevSt.leaseEpoch != prevSt.epoch)) implies
      (lastOut.decision != "Commit")

  // Law 9: Revoking a lease preserves a live job's retry count.
  // Revoking a cancelling job settles it into a receipt, which has no retry counter.
  val sCrashIsNotFailure: bool =
    (lastEvent.kind == "revoke_lease" and isLive(st.phase)) implies (st.retries == prevSt.retries)

  // Law 12: Cancelling blocks step/finish progress.
  val sCancellingBlocksProgress: bool =
    (prevSt.phase == "cancelling" and (lastEvent.kind == "record_step" or lastEvent.kind == "attempt_finished")) implies
      (lastOut.decision != "Commit")

  // Law 13: Prune never removes an unexpired receipt.
  val sPruneGated: bool =
    (lastEvent.kind == "prune" and prevSt.phase == "receipt" and not(prevSt.due)) implies
      (st.phase == "receipt" and lastOut.decision == "Reject")

  val safety: bool = and {
    sShape,
    sEpochAndLeaseFencing,
    sCrashIsNotFailure,
    sCancellingBlocksProgress,
    sPruneGated,
  }
}

module graphPartition {
  import partition(
    MAX_EPOCHS = 2,
    MAX_INCARNATIONS = 2,
    MAX_GEN = 2,
    MAX_STEPS = 1,
    MAX_ATTEMPTS = 2,
    IGNORE_EPOCH_FENCE = false,
    BURN_RETRY_ON_REVOKE = false,
  ).*
}

module mutantIgnoreEpochFence {
  import partition(
    MAX_EPOCHS = 2,
    MAX_INCARNATIONS = 2,
    MAX_GEN = 2,
    MAX_STEPS = 1,
    MAX_ATTEMPTS = 2,
    IGNORE_EPOCH_FENCE = true,
    BURN_RETRY_ON_REVOKE = false,
  ).*
}

module mutantBurnRetryOnRevoke {
  import partition(
    MAX_EPOCHS = 2,
    MAX_INCARNATIONS = 2,
    MAX_GEN = 2,
    MAX_STEPS = 1,
    MAX_ATTEMPTS = 2,
    IGNORE_EPOCH_FENCE = false,
    BURN_RETRY_ON_REVOKE = true,
  ).*
}
