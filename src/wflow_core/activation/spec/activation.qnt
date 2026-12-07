// -*- mode: Bluespec; -*-
//
// Quint/TLC model of `ActivationMachine` (`src/wflow_core/activation.rs`) for one job key.
//
// Models the full slot lifecycle (`gone`, `spawning`, `running`, `parked`, `draining` with optional
// queued `pending` grant), lease fencing for stale events, spawn error classification
// (`rejected` vs `unavailable` with streak), warm wait parking/waking, unexpected session loss,
// and cooperative drain completion ("stopped before replaced").
//
// Every step folds the event and emitted actions into `(node, event) -> (actions, node')` so
// `activation.py` exports the full reachable graph for `activation/tests/conformance.rs`.
module activation {
  const MAX_GEN: int
  // Mutants (false in valid configurations):
  // Spawn a newly granted lease immediately while an older lease is still draining.
  const REPLACE_WHILE_DRAINING: bool
  // Accept `SessionStopped` even when its lease does not match the active slot.
  const IGNORE_LEASE_FENCE: bool

  type S = {
    // "gone" | "spawning" | "running" | "parked" | "draining"
    phase: str,
    // 0 when gone, else 1..MAX_GEN
    lease: int,
    // 0 or 1 when parked, else 0
    step: int,
    // 0 when no pending grant during draining, else 1..MAX_GEN
    pending: int,
    // consecutive unavailable spawn failures
    streak: int,
    // next fresh lease generation to issue (1..MAX_GEN+1)
    nextGen: int,
  }

  type Event = { kind: str, lease: int, step: int }
  type Act = { kind: str, lease: int, step: int, streak: int }
  type X = { s: S, a: List[Act] }

  val INIT_S: S = {
    phase: "gone",
    lease: 0,
    step: 0,
    pending: 0,
    streak: 0,
    nextGen: 1,
  }

  val NO_EVENT: Event = { kind: "none", lease: 0, step: 0 }

  pure def act(kind: str, lease: int, step: int, streak: int): Act =
    { kind: kind, lease: lease, step: step, streak: streak }

  pure def finishDrain(s: S, prefix: List[Act]): X = {
    val withClear = prefix.append(act("ClearAbortTimeout", 0, 0, 0))
    if (s.pending > 0) {
      {
        s: { ...s, phase: "spawning", lease: s.pending, step: 0, pending: 0 },
        a: withClear.append(act("Spawn", s.pending, 0, 0)),
      }
    } else {
      {
        s: { ...s, phase: "gone", lease: 0, step: 0, pending: 0 },
        a: withClear,
      }
    }
  }

  pure def stepEvent(s: S, ev: Event): X = {
    if (ev.kind == "grant") {
      val l = ev.lease
      val sNext = { ...s, nextGen: if (l >= s.nextGen) l + 1 else s.nextGen }
      if (s.phase == "gone") {
        {
          s: { ...sNext, phase: "spawning", lease: l, step: 0, pending: 0 },
          a: List(act("Spawn", l, 0, 0)),
        }
      } else if (s.phase == "draining") {
        if (s.lease == l) {
          { s: sNext, a: List() }
        } else if (REPLACE_WHILE_DRAINING) {
          {
            s: { ...sNext, phase: "spawning", lease: l, step: 0, pending: 0 },
            a: List(act("Spawn", l, 0, 0)),
          }
        } else {
          { s: { ...sNext, pending: l }, a: List() }
        }
      } else if (s.lease == l) {
        { s: sNext, a: List() }
      } else {
        val base = if (s.phase == "parked") List(act("ClearInactivity", 0, 0, 0)) else List()
        {
          s: { ...sNext, phase: "draining", lease: s.lease, step: 0, pending: l },
          a: base
            .append(act("Abort", s.lease, 0, 0))
            .append(act("ArmAbortTimeout", s.lease, 0, 0)),
        }
      }
    } else if (ev.kind == "spawn_ok") {
      if (s.phase == "spawning" and s.lease == ev.lease) {
        {
          s: { ...s, phase: "running", step: 0, streak: 0 },
          a: List(act("PollSession", ev.lease, 0, 0)),
        }
      } else if (s.phase == "draining" and s.lease == ev.lease) {
        finishDrain(s, List(act("DropSession", ev.lease, 0, 0)))
      } else {
        { s: s, a: List(act("DropSession", ev.lease, 0, 0)) }
      }
    } else if (ev.kind == "spawn_rejected") {
      if (s.phase == "spawning" and s.lease == ev.lease) {
        {
          s: { ...s, phase: "gone", lease: 0, step: 0, pending: 0, streak: 0 },
          a: List(act("ReportHandlerUnavailable", ev.lease, 0, 0)),
        }
      } else if (s.phase == "draining" and s.lease == ev.lease) {
        finishDrain(s, List())
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "spawn_unavail") {
      if (s.phase == "spawning" and s.lease == ev.lease) {
        val nextStreak = s.streak + 1
        {
          s: { ...s, phase: "gone", lease: 0, step: 0, pending: 0, streak: nextStreak },
          a: List(act("RevokeAndBackoff", ev.lease, 0, nextStreak)),
        }
      } else if (s.phase == "draining" and s.lease == ev.lease) {
        finishDrain(s, List())
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "park") {
      if (s.phase == "running" and s.lease == ev.lease) {
        {
          s: { ...s, phase: "parked", step: ev.step },
          a: List(act("ArmInactivity", ev.lease, 0, 0)),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "wait_resolved") {
      if (s.phase == "parked" and s.lease == ev.lease and s.step == ev.step) {
        {
          s: { ...s, phase: "running", step: 0 },
          a: List(act("ClearInactivity", 0, 0, 0), act("ResumeSession", ev.lease, ev.step, 0)),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "drain") {
      if (s.phase == "draining") {
        if (s.lease != ev.lease and s.pending == ev.lease) {
          { s: { ...s, pending: 0 }, a: List() }
        } else {
          { s: s, a: List() }
        }
      } else if (s.phase != "gone" and s.lease == ev.lease) {
        val base = if (s.phase == "parked") List(act("ClearInactivity", 0, 0, 0)) else List()
        {
          s: { ...s, phase: "draining", step: 0, pending: 0 },
          a: base
            .append(act("Abort", ev.lease, 0, 0))
            .append(act("ArmAbortTimeout", ev.lease, 0, 0)),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "stopped") {
      if (s.phase == "draining" and (s.lease == ev.lease or IGNORE_LEASE_FENCE)) {
        finishDrain(s, List())
      } else if (s.phase == "running" and (s.lease == ev.lease or IGNORE_LEASE_FENCE)) {
        {
          s: { ...s, phase: "gone", lease: 0, step: 0, pending: 0 },
          a: List(act("RevokeLease", s.lease, 0, 0)),
        }
      } else if (s.phase == "parked" and (s.lease == ev.lease or IGNORE_LEASE_FENCE)) {
        {
          s: { ...s, phase: "gone", lease: 0, step: 0, pending: 0 },
          a: List(act("ClearInactivity", 0, 0, 0), act("RevokeLease", s.lease, 0, 0)),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "abort_timeout") {
      if (s.phase == "draining" and s.lease == ev.lease) {
        finishDrain(s, List(act("ForceDrop", ev.lease, 0, 0)))
      } else {
        { s: s, a: List() }
      }
    } else {
      { s: s, a: List() }
    }
  }

  var st: S
  var prevSt: S
  var lastEvent: Event
  var lastActs: List[Act]

  action init = all {
    st' = INIT_S,
    prevSt' = INIT_S,
    lastEvent' = NO_EVENT,
    lastActs' = List(),
  }

  action fire(ev: Event): bool = {
    val res = stepEvent(st, ev)
    all {
      prevSt' = st,
      st' = res.s,
      lastEvent' = ev,
      lastActs' = res.a,
    }
  }

  pure def issuedLeases(s: S): Set[int] =
    if (s.nextGen <= 1) Set() else 1.to(s.nextGen - 1)

  action anyStep = any {
    all {
      st.nextGen <= MAX_GEN,
      fire({ kind: "grant", lease: st.nextGen, step: 0 }),
    },
    all {
      issuedLeases(st).size() > 0,
      nondet l = oneOf(issuedLeases(st))
      any {
        fire({ kind: "spawn_ok", lease: l, step: 0 }),
        fire({ kind: "spawn_rejected", lease: l, step: 0 }),
        fire({ kind: "spawn_unavail", lease: l, step: 0 }),
        fire({ kind: "park", lease: l, step: 0 }),
        fire({ kind: "park", lease: l, step: 1 }),
        fire({ kind: "wait_resolved", lease: l, step: 0 }),
        fire({ kind: "wait_resolved", lease: l, step: 1 }),
        fire({ kind: "drain", lease: l, step: 0 }),
        fire({ kind: "stopped", lease: l, step: 0 }),
        fire({ kind: "abort_timeout", lease: l, step: 0 }),
      },
    },
  }

  // ---- Safety invariants ----

  val sSingleSlot: bool = and {
    (st.phase == "gone") == (st.lease == 0),
    st.pending != 0 implies (st.phase == "draining" and st.pending != st.lease),
    st.step != 0 implies st.phase == "parked",
    st.streak >= 0,
    st.streak <= MAX_GEN,
  }

  // Law 1: Granting while draining must never emit Spawn immediately.
  val sStoppedBeforeReplaced: bool =
    (prevSt.phase == "draining" and lastEvent.kind == "grant") implies
      (st.phase == "draining" and st.lease == prevSt.lease and lastActs.length() == 0)

  // Law 2: Stale stopped/drain/failed/park/resolve never mutates the active slot.
  val sLeaseFencing: bool =
    (lastEvent.kind == "stopped" and lastEvent.lease != prevSt.lease) implies
      (st == prevSt and lastActs.length() == 0)

  // Law 4: Successful spawn resets streak.
  val sBackoffReset: bool =
    (lastEvent.kind == "spawn_ok" and prevSt.phase == "spawning" and prevSt.lease == lastEvent.lease) implies
      (st.streak == 0 and st.phase == "running")

  val safety: bool = and {
    sSingleSlot,
    sStoppedBeforeReplaced,
    sLeaseFencing,
    sBackoffReset,
  }
}

module graphActivation {
  import activation(
    MAX_GEN = 3,
    REPLACE_WHILE_DRAINING = false,
    IGNORE_LEASE_FENCE = false,
  ).*
}

module mutantReplaceWhileDraining {
  import activation(
    MAX_GEN = 3,
    REPLACE_WHILE_DRAINING = true,
    IGNORE_LEASE_FENCE = false,
  ).*
}

module mutantIgnoreLeaseFence {
  import activation(
    MAX_GEN = 3,
    REPLACE_WHILE_DRAINING = false,
    IGNORE_LEASE_FENCE = true,
  ).*
}
