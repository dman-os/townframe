// -*- mode: Bluespec; -*-
//
// Quint/TLC model of `CompactorMachine` (`src/wflow_core/compactor.rs`):
// snapshot upload -> monotonic pointer commit -> snapshot GC + bounded log trimming,
// with concurrent appends, shutdown flush, and non-spinning failure backoff.
module compactor {
  const MAX_LSN: int
  const SNAP_EVERY: int
  const MAX_DIRTY_AGE: int
  const TRIM_PAGE: int
  const RETRY_BACKOFF: int
  const MAX_FAILS: int

  // Mutants (false in valid configurations):
  // Trim through `frontier` instead of `archived` (deletes un-snapshotted log entries!).
  const TRIM_THROUGH_FRONTIER: bool
  // Advance `archived` on upload instead of waiting for pointer commit!
  const ADVANCE_ON_UPLOAD: bool

  type S = {
    clock: int,
    frontier: int,
    archived: int,
    trimmed: int,
    // -1 for None, else >= 0
    firstDirtyAt: int,
    // "idle" | "uploading" | "committing"
    snapPhase: str,
    // 0 when idle
    cutLsn: int,
    // 0 for None, else target LSN
    trimInFlight: int,
    // -1 for None, else monotonic ms
    snapBackoffUntil: int,
    trimBackoffUntil: int,
    flushRequested: bool,
    failsLeft: int,
  }

  type Event = { kind: str, arg: int }
  type Act = { kind: str, lsn: int }
  type X = { s: S, a: List[Act] }

  val INIT_S: S = {
    clock: 1,
    frontier: 0,
    archived: 0,
    trimmed: 0,
    firstDirtyAt: -1,
    snapPhase: "idle",
    cutLsn: 0,
    trimInFlight: 0,
    snapBackoffUntil: -1,
    trimBackoffUntil: -1,
    flushRequested: false,
    failsLeft: MAX_FAILS,
  }

  val NO_EVENT: Event = { kind: "none", arg: 0 }

  pure def imax(a: int, b: int): int = if (a > b) a else b
  pure def imin(a: int, b: int): int = if (a < b) a else b

  pure def nextDeadline(s: S): int = {
    val dirty = s.frontier - s.archived
    val snapDue =
      if (s.snapPhase == "idle" and dirty > 0) {
        if (s.flushRequested or dirty >= SNAP_EVERY) {
          if (s.snapBackoffUntil >= 0) s.snapBackoffUntil else 0
        } else if (s.firstDirtyAt >= 0) {
          val age = s.firstDirtyAt + MAX_DIRTY_AGE
          if (s.snapBackoffUntil >= 0) imax(age, s.snapBackoffUntil) else age
        } else {
          -1
        }
      } else {
        -1
      }
    val trimDue =
      if (s.trimInFlight == 0 and s.trimmed < s.archived) {
        if (s.trimBackoffUntil >= 0) s.trimBackoffUntil else 0
      } else {
        -1
      }
    if (snapDue >= 0 and trimDue >= 0) imin(snapDue, trimDue)
    else if (snapDue >= 0) snapDue
    else trimDue
  }

  pure def stepEvent(s: S, ev: Event): X = {
    if (ev.kind == "append") {
      val nextFrontier = imax(s.frontier, ev.arg)
      val nextDirty =
        if (nextFrontier > s.archived and s.firstDirtyAt < 0) s.clock
        else s.firstDirtyAt
      { s: { ...s, frontier: nextFrontier, firstDirtyAt: nextDirty }, a: List() }
    } else if (ev.kind == "request_flush") {
      val req = if (s.frontier > s.archived) true else s.flushRequested
      { s: { ...s, flushRequested: req }, a: List() }
    } else if (ev.kind == "tick") {
      { s: { ...s, clock: ev.arg }, a: List() }
    } else if (ev.kind == "poll") {
      val dirty = s.frontier - s.archived
      val firstDirty = if (dirty > 0 and s.firstDirtyAt < 0) s.clock else s.firstDirtyAt
      val snapBackoffClear = s.snapBackoffUntil < 0 or s.clock >= s.snapBackoffUntil
      val ageDue = firstDirty >= 0 and (s.clock - firstDirty) >= MAX_DIRTY_AGE
      val countDue = dirty >= SNAP_EVERY
      val doSnap =
        s.snapPhase == "idle" and dirty > 0 and snapBackoffClear and
          (s.flushRequested or countDue or ageDue)
      val s1 =
        if (doSnap) { ...s, firstDirtyAt: firstDirty, snapPhase: "uploading", cutLsn: s.frontier }
        else { ...s, firstDirtyAt: firstDirty }
      val a1 = if (doSnap) List({ kind: "UploadSnapshot", lsn: s.frontier }) else List()

      val trimLimit = if (TRIM_THROUGH_FRONTIER) s1.frontier else s1.archived
      val trimBackoffClear = s1.trimBackoffUntil < 0 or s1.clock >= s1.trimBackoffUntil
      val doTrim = s1.trimInFlight == 0 and s1.trimmed < trimLimit and trimBackoffClear
      val s2 = if (doTrim) { ...s1, trimInFlight: trimLimit } else s1
      val a2 = if (doTrim) a1.append({ kind: "TrimLog", lsn: trimLimit }) else a1
      { s: s2, a: a2 }
    } else if (ev.kind == "upload_ok") {
      if (s.snapPhase == "uploading" and s.cutLsn == ev.arg) {
        val nextArch = if (ADVANCE_ON_UPLOAD) imax(s.archived, ev.arg) else s.archived
        {
          s: { ...s, snapPhase: "committing", archived: nextArch },
          a: List({ kind: "CommitPointer", lsn: ev.arg }),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "upload_fail") {
      if (s.snapPhase == "uploading" and s.cutLsn == ev.arg) {
        {
          s: {
            ...s,
            snapPhase: "idle",
            cutLsn: 0,
            snapBackoffUntil: s.clock + RETRY_BACKOFF,
            failsLeft: s.failsLeft - 1,
          },
          a: List(),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "commit_ok") {
      if (s.snapPhase == "committing" and s.cutLsn == ev.arg) {
        val nextArch = imax(s.archived, ev.arg)
        val stillDirty = s.frontier > nextArch
        {
          s: {
            ...s,
            snapPhase: "idle",
            cutLsn: 0,
            archived: nextArch,
            snapBackoffUntil: -1,
            firstDirtyAt: if (stillDirty) s.clock else -1,
            flushRequested: if (stillDirty) s.flushRequested else false,
          },
          a: List({ kind: "GcSnapshotsOlderThan", lsn: nextArch }),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "commit_fail") {
      if (s.snapPhase == "committing" and s.cutLsn == ev.arg) {
        {
          s: {
            ...s,
            snapPhase: "idle",
            cutLsn: 0,
            snapBackoffUntil: s.clock + RETRY_BACKOFF,
            failsLeft: s.failsLeft - 1,
          },
          a: List(),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "trim_ok") {
      if (s.trimInFlight > 0) {
        val clamped = imin(ev.arg, s.archived)
        {
          s: {
            ...s,
            trimInFlight: 0,
            trimBackoffUntil: -1,
            trimmed: imax(s.trimmed, clamped),
          },
          a: List(),
        }
      } else {
        { s: s, a: List() }
      }
    } else if (ev.kind == "trim_fail") {
      if (s.trimInFlight > 0) {
        {
          s: {
            ...s,
            trimInFlight: 0,
            trimBackoffUntil: s.clock + RETRY_BACKOFF,
            failsLeft: s.failsLeft - 1,
          },
          a: List(),
        }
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

  action anyStep = any {
    all {
      st.frontier < MAX_LSN,
      fire({ kind: "append", arg: st.frontier + 1 }),
    },
    all {
      st.frontier > st.archived,
      not(st.flushRequested),
      fire({ kind: "request_flush", arg: 0 }),
    },
    fire({ kind: "poll", arg: 0 }),
    all {
      nextDeadline(st) > st.clock,
      fire({ kind: "tick", arg: nextDeadline(st) }),
    },
    all {
      st.snapPhase == "uploading",
      any {
        fire({ kind: "upload_ok", arg: st.cutLsn }),
        all { st.cutLsn > 1, fire({ kind: "upload_ok", arg: st.cutLsn - 1 }) },
        all { st.failsLeft > 0, fire({ kind: "upload_fail", arg: st.cutLsn }) },
      },
    },
    all {
      st.snapPhase == "committing",
      any {
        fire({ kind: "commit_ok", arg: st.cutLsn }),
        all { st.cutLsn > 1, fire({ kind: "commit_ok", arg: st.cutLsn - 1 }) },
        all { st.failsLeft > 0, fire({ kind: "commit_fail", arg: st.cutLsn }) },
      },
    },
    all {
      st.trimInFlight > 0,
      any {
        fire({ kind: "trim_ok", arg: imin(st.trimmed + TRIM_PAGE, st.trimInFlight) }),
        all { st.failsLeft > 0, fire({ kind: "trim_fail", arg: 0 }) },
      },
    },
  }

  // ---- Safety invariants ----

  // Law 1: trimmed <= archived <= frontier at all times.
  val sOrder: bool = and {
    0 <= st.trimmed,
    st.trimmed <= st.archived,
    st.archived <= st.frontier,
    st.frontier <= MAX_LSN,
  }

  // Law 1b: TrimLog never targets an LSN above archived.
  val sNeverTrimUnarchived: bool =
    lastActs.foldl(true, (ok, a) => ok and (a.kind != "TrimLog" or a.lsn <= st.archived))

  // Law 2: Upload alone never advances archived; only commit_ok does.
  val sPointerFollowsUpload: bool =
    (lastEvent.kind == "upload_ok") implies (st.archived == prevSt.archived)

  // Law 3: GC never runs above archived.
  val sGcSafe: bool =
    lastActs.foldl(true, (ok, a) => ok and (a.kind != "GcSnapshotsOlderThan" or a.lsn == st.archived))

  val safety: bool = and {
    sOrder,
    sNeverTrimUnarchived,
    sPointerFollowsUpload,
    sGcSafe,
  }
}

module graphCompactor {
  import compactor(
    MAX_LSN = 3,
    SNAP_EVERY = 2,
    MAX_DIRTY_AGE = 10,
    TRIM_PAGE = 1,
    RETRY_BACKOFF = 5,
    MAX_FAILS = 1,
    TRIM_THROUGH_FRONTIER = false,
    ADVANCE_ON_UPLOAD = false,
  ).*
}

module mutantTrimThroughFrontier {
  import compactor(
    MAX_LSN = 3,
    SNAP_EVERY = 2,
    MAX_DIRTY_AGE = 10,
    TRIM_PAGE = 1,
    RETRY_BACKOFF = 5,
    MAX_FAILS = 1,
    TRIM_THROUGH_FRONTIER = true,
    ADVANCE_ON_UPLOAD = false,
  ).*
}

module mutantAdvanceOnUpload {
  import compactor(
    MAX_LSN = 3,
    SNAP_EVERY = 2,
    MAX_DIRTY_AGE = 10,
    TRIM_PAGE = 1,
    RETRY_BACKOFF = 5,
    MAX_FAILS = 1,
    TRIM_THROUGH_FRONTIER = false,
    ADVANCE_ON_UPLOAD = true,
  ).*
}
