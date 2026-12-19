// -*- mode: Bluespec; -*-
//
// The walker of `src/big_automata/kit/walk.rs` (ADR 071) over one source, together with the
// environment that drives it: the source that appends items and answers a read with a page
// that ends anywhere the contract allows, the driver that completes jobs in any order, fails a
// read or a job, commits or fails the one write, and persists the position, and a crash that
// rebuilds the machine from the stored position. Every input of the Rust machine is a free
// event, and the model folds the flush that follows an input into the same step, so an edge is
// `(node, event) -> (commands, node')`. `walk/tests/conformance.rs` replays every edge of the
// exported graph against the real machine. `README.md` has the run instructions, the
// abstractions and the results.
//
// The machine's state, as the module docs of `walk.rs` name it:
//   `issued` (pages are absorbed through here), `durable` (the position), the read (none, out,
//   delayed in a backoff), `owed` (one slot per absorbed page the position has not passed, with
//   the keys whose jobs have not settled it), and per key a stage (idle, queued, out, delayed,
//   held, writing) with the hint it runs and the one hint that waits behind it.
// The world: `n` items in the source (item `i` at position `i`; see `keyOf` for its key),
//   the position `stored` that the consumer holds durably, and the batch in the driver's hands.
module walk {
  const KEYS: int
  const ITEMS: int
  const WINDOW: int
  const MAXJOBS: int
  // jobs in one batch
  const BATCH: int
  // failures (of a read or a job) the run may have in all, and crashes
  const FAILS: int
  const CRASHES: int
  // Mutants: each turns off one behaviour the machine has.
  // The position moves over the first ready slot even behind one that is not.
  const SKIP_UNSETTLED: bool
  // A hint that finds a pending hint replaces it.
  const DROP_MERGED: bool

  type Hint = { from: int, through: int, marks: Set[int] }
  type KeyS = { stage: str, hint: Hint, pend: bool, ph: Hint }
  type S = {
    n: int,
    issued: int,
    durable: int,
    stored: int,
    // the position the outstanding batch will reach (0 for none)
    breach: int,
    read: str,
    owed: int -> Set[int],
    ks: int -> KeyS,
    // run tasks the driver was not given for lack of a job slot
    spawn: List[int],
    // keys with a pending hint and no stage
    startable: List[int],
    writing: List[int],
    failsLeft: int,
    crashesLeft: int,
  }
  type Event = { kind: str, a: int }
  type Cmd = { kind: str, a: int, b: int, c: int, set: Set[int] }
  type X = { s: S, c: Set[Cmd] }

  pure def imax(a: int, b: int): int = if (a > b) a else b
  pure def imin(a: int, b: int): int = if (a < b) a else b

  // Item 2 touches key 1, every other item key 0: one key is hit often enough for its hints to
  // merge, and the other is there for jobs to run beside it.
  pure def keyOf(i: int): int = if (i == 2) 1 else 0
  pure def jobsOf(a: int, b: int): Set[int] = (a + 1).to(b).map(i => keyOf(i))

  val NOHINT: Hint = { from: 0, through: 0, marks: Set() }
  val IDLE: KeyS = { stage: "idle", hint: NOHINT, pend: false, ph: NOHINT }
  val NOE: Event = { kind: "none", a: 0 }

  pure def mergeH(a: Hint, b: Hint): Hint =
    { from: imin(a.from, b.from), through: imax(a.through, b.through), marks: a.marks.union(b.marks) }

  pure def fresh(from: int, n: int, failsLeft: int, crashesLeft: int): S = {
    n: n, issued: from, durable: from, stored: from, breach: 0, read: "none", owed: Map(),
    ks: 0.to(KEYS - 1).mapBy(k => IDLE), spawn: List(), startable: List(), writing: List(),
    failsLeft: failsLeft, crashesLeft: crashesLeft,
  }

  // A hint for `k`: it runs when the key is idle, else it merges into the key's pending hint.
  pure def addHint(s: S, k: int, h: Hint): S = {
    val key = s.ks.get(k)
    if (key.pend) {
      if (DROP_MERGED) { ...s, ks: s.ks.set(k, { ...key, ph: h }) }
      else { ...s, ks: s.ks.set(k, { ...key, ph: mergeH(key.ph, h) }) }
    } else {
      { ...s, ks: s.ks.set(k, { ...key, pend: true, ph: h }),
        startable: if (key.stage == "idle") s.startable.append(k) else s.startable }
    }
  }

  // The position over the contiguous prefix of ready slots, which are then no longer awaited.
  pure def advance(s: S): S = {
    val r = range(1, ITEMS + 1).foldl({ d: s.durable, stop: false }, (acc, p) =>
      if (acc.stop or not(s.owed.keys().contains(p))) acc
      else if (s.owed.get(p).size() == 0) { d: p, stop: false }
      else if (SKIP_UNSETTLED) { d: acc.d, stop: false }
      else { d: acc.d, stop: true })
    { ...s, durable: imax(s.durable, r.d),
      owed: s.owed.keys().filter(p => p > r.d).mapBy(p => s.owed.get(p)) }
  }

  // The page of `(issued, t]` is absorbed: a slot, and a hint for each key the page touches.
  pure def absorb(s: S, t: int): S = {
    val jobs = jobsOf(s.issued, t)
    val h = { from: s.issued, through: t, marks: Set(t) }
    val s1 = { ...s, issued: t, read: "none", owed: s.owed.put(t, jobs) }
    advance(range(0, KEYS).foldl(s1, (acc, k) => if (jobs.contains(k)) addHint(acc, k, h) else acc))
  }

  // The key's job settled: it no longer owes its slots.
  pure def settleKey(s: S, k: int): S = {
    val marks = s.ks.get(k).hint.marks
    advance({ ...s, owed: s.owed.keys().mapBy(p =>
      if (marks.contains(p)) s.owed.get(p).exclude(Set(k)) else s.owed.get(p)) })
  }

  pure def stageOf(s: S, k: int): str = s.ks.get(k).stage
  pure def outCount(s: S): int = 0.to(KEYS - 1).filter(k => stageOf(s, k) == "out").size()
  pure def readCmd(after: int): Cmd = { kind: "Read", a: after, b: 0, c: 0, set: Set() }
  pure def runCmd(k: int, h: Hint): Cmd = { kind: "Run", a: k, b: h.from, c: h.through, set: Set() }

  // The commands owed after an input: the read if the window has room, the jobs of keys that
  // are ready, up to MAXJOBS.
  pure def flush(s0: S): X = {
    val wantRead = s0.read == "none" and s0.issued < s0.n and s0.owed.keys().size() < WINDOW
    val s1 = if (wantRead) { ...s0, read: "out" } else s0
    val c1: Set[Cmd] = if (wantRead) Set(readCmd(s0.issued)) else Set()
    val s2 = s1.startable.foldl(s1, (acc, k) => {
      val key = acc.ks.get(k)
      { ...acc, ks: acc.ks.set(k, { ...key, stage: "queued", hint: key.ph, pend: false, ph: NOHINT }),
        spawn: acc.spawn.append(k) }
    })
    val s3 = { ...s2, startable: List() }
    val r = s3.spawn.foldl({ ks: s3.ks, left: List(), out: outCount(s3), c: c1 }, (acc, k) =>
      if (acc.out < MAXJOBS) {
        val key = acc.ks.get(k)
        { ks: acc.ks.set(k, { ...key, stage: "out" }), left: acc.left, out: acc.out + 1,
          c: acc.c.union(Set(runCmd(k, key.hint))) }
      } else {
        { ks: acc.ks, left: acc.left.append(k), out: acc.out, c: acc.c }
      })
    { s: { ...s3, ks: r.ks, spawn: r.left }, c: r.c }
  }

  // Held jobs by their oldest slot, then key: the order of a batch.
  pure def heldOrder(s: S): List[int] =
    range(1, ITEMS + 1).foldl(List(), (acc, p) =>
      range(0, KEYS).foldl(acc, (a, k) => {
        val key = s.ks.get(k)
        if (key.stage == "held" and key.hint.marks.fold(ITEMS + 1, (m, x) => imin(m, x)) == p) a.append(k)
        else a
      }))

  pure def isEnabled(s: S, e: Event): bool = {
    if (e.kind == "append") s.n < ITEMS
    else if (e.kind == "page") s.read == "out" and e.a > s.issued and e.a <= s.n
    else if (e.kind == "read_failed") s.read == "out" and s.failsLeft > 0
    else if (e.kind == "due") s.read == "delayed" or 0.to(KEYS - 1).exists(k => stageOf(s, k) == "delayed")
    else if (e.kind == "job_done") stageOf(s, e.a) == "out"
    else if (e.kind == "job_failed") stageOf(s, e.a) == "out" and s.failsLeft > 0
    else if (e.kind == "next_batch") s.writing.length() == 0 and heldOrder(s).length() > 0
    else if (e.kind == "settled" or e.kind == "batch_failed") s.writing.length() > 0
    else if (e.kind == "persist") s.durable > s.stored
    else if (e.kind == "crash") s.crashesLeft > 0
    else false
  }

  pure def fire(s: S, e: Event): X = {
    if (e.kind == "append") flush({ ...s, n: s.n + 1 })
    else if (e.kind == "page") flush(absorb(s, e.a))
    else if (e.kind == "read_failed") flush({ ...s, read: "delayed", failsLeft: s.failsLeft - 1 })
    else if (e.kind == "due") {
      // the backoff ends: the read is asked again, the job goes back in line
      val s1 = { ...s, read: if (s.read == "delayed") "none" else s.read }
      val s2 = range(0, KEYS).foldl(s1, (acc, k) =>
        if (stageOf(acc, k) == "delayed")
          { ...acc, ks: acc.ks.set(k, { ...acc.ks.get(k), stage: "queued" }), spawn: acc.spawn.append(k) }
        else acc)
      flush(s2)
    }
    else if (e.kind == "job_done") flush({ ...s, ks: s.ks.set(e.a, { ...s.ks.get(e.a), stage: "held" }) })
    else if (e.kind == "job_failed")
      flush({ ...s, ks: s.ks.set(e.a, { ...s.ks.get(e.a), stage: "delayed" }), failsLeft: s.failsLeft - 1 })
    else if (e.kind == "next_batch") {
      val order = heldOrder(s)
      val taken = order.slice(0, imin(BATCH, order.length()))
      val sim = taken.foldl(s, (acc, k) => settleKey(acc, k))
      val reach = if (sim.durable > s.durable) sim.durable else 0
      val s1 = taken.foldl(s, (acc, k) =>
        { ...acc, ks: acc.ks.set(k, { ...acc.ks.get(k), stage: "writing" }) })
      { s: { ...s1, writing: taken, breach: reach },
        c: Set({ kind: "Batch", a: 0, b: reach, c: 0, set: taken.indices().map(i => taken[i]) }) }
    }
    else if (e.kind == "settled") {
      val s1 = s.writing.foldl(s, (acc, k) => {
        val a1 = settleKey(acc, k)
        val key = a1.ks.get(k)
        val idle = { ...key, stage: "idle", hint: NOHINT }
        { ...a1, ks: a1.ks.set(k, idle), startable: if (key.pend) a1.startable.append(k) else a1.startable }
      })
      flush({ ...s1, writing: List(), stored: imax(s1.stored, s.breach), breach: 0 })
    }
    else if (e.kind == "batch_failed") {
      val s1 = s.writing.foldl(s, (acc, k) =>
        { ...acc, ks: acc.ks.set(k, { ...acc.ks.get(k), stage: "held" }) })
      flush({ ...s1, writing: List(), breach: 0 })
    }
    else if (e.kind == "persist") flush({ ...s, stored: s.durable })
    else if (e.kind == "crash") flush(fresh(s.stored, s.n, s.failsLeft, s.crashesLeft - 1))
    else { s: s, c: Set() }
  }

  val EVENTS: Set[Event] = Set(
    { kind: "append", a: 0 }, { kind: "read_failed", a: 0 }, { kind: "due", a: 0 },
    { kind: "next_batch", a: 0 }, { kind: "settled", a: 0 }, { kind: "batch_failed", a: 0 },
    { kind: "persist", a: 0 }, { kind: "crash", a: 0 },
  ).union(1.to(ITEMS).map(t => { kind: "page", a: t }))
   .union(0.to(KEYS - 1).map(k => { kind: "job_done", a: k }))
   .union(0.to(KEYS - 1).map(k => { kind: "job_failed", a: k }))

  // ---- the transition system ----

  var st: S
  var lastEvent: Event
  var lastCmds: Set[Cmd]

  val vars = (st, lastEvent, lastCmds)

  action init = all {
    st' = fresh(0, 0, FAILS, CRASHES),
    lastEvent' = NOE,
    lastCmds' = Set(),
  }

  action fireEvent(e: Event): bool = {
    val x = fire(st, e)
    all {
      isEnabled(st, e),
      st' = x.s,
      lastEvent' = e,
      lastCmds' = x.c,
    }
  }

  action anyStep = {
    nondet e = EVENTS.oneOf()
    fireEvent(e)
  }

  // ---- laws: safety ----

  // The position never passes a slot that is owed: nothing awaited is at or below it, and every
  // awaited slot with a job owed is above it.
  val sPosition = st.owed.keys().forall(p => p > st.durable)

  // A slot is owed exactly the keys whose running, held or pending hint holds it: a hint is never
  // dropped (a slot nobody owes would pass unsettled work), and a settled one never lingers.
  val sOwedExact = st.owed.keys().forall(p =>
    st.owed.get(p) == 0.to(KEYS - 1).filter(k => {
      val key = st.ks.get(k)
      (key.stage != "idle" and key.hint.marks.contains(p)) or (key.pend and key.ph.marks.contains(p))
    }))

  // Every slot a key holds a hint for is still awaited and owes that key: the position never
  // passed a slot with work behind it.
  val sMarksOwed = 0.to(KEYS - 1).forall(k => {
    val key = st.ks.get(k)
    val held = (if (key.stage != "idle") key.hint.marks else Set()).union(if (key.pend) key.ph.marks else Set())
    held.forall(p => st.owed.keys().contains(p) and st.owed.get(p).contains(k))
  })

  // One job per key, in order: a key that is not idle holds one hint, and a waiting hint is
  // either behind a stage or the key is first in line to start it.
  val sOrder = and {
    0.to(KEYS - 1).forall(k => {
      val key = st.ks.get(k)
      and {
        key.stage == "idle" implies (key.hint == NOHINT),
        (key.pend and key.stage == "idle") implies st.startable.indices().exists(i => st.startable[i] == k),
        (key.stage == "idle" and not(key.pend)) implies not(st.startable.indices().exists(i => st.startable[i] == k)),
      }
    }),
    st.startable.indices().forall(i => st.startable.indices().forall(j => (st.startable[i] == st.startable[j]) implies i == j)),
  }

  // The bounds: pages awaiting, jobs running, the one batch.
  val sBounds = and {
    st.owed.keys().size() <= WINDOW,
    outCount(st) <= MAXJOBS,
    st.writing.length() <= BATCH,
    st.writing.indices().forall(i => stageOf(st, st.writing[i]) == "writing"),
    0.to(KEYS - 1).forall(k => (stageOf(st, k) == "writing") implies st.writing.indices().exists(i => st.writing[i] == k)),
    (st.writing.length() == 0) implies (st.breach == 0),
  }

  // The positions: stored behind the position behind what was read behind the source.
  val sOrderOfPositions = and {
    st.stored <= st.durable,
    st.durable <= st.issued,
    st.issued <= st.n,
  }

  // The machine is caught up when the position is at the head and nothing is owed.
  val caughtUp = and {
    st.durable == st.n,
    st.read == "none",
    st.writing.length() == 0,
    0.to(KEYS - 1).forall(k => stageOf(st, k) == "idle" and not(st.ks.get(k).pend)),
  }

  // `caughtUp` holds exactly when no awaited slot, key, read or write is left and the head is
  // reached (the Rust `caught_up` is the same predicate).
  val sCaught = caughtUp == and {
    st.issued == st.n,
    st.owed.keys().size() == 0,
    st.read == "none",
    st.writing.length() == 0,
    0.to(KEYS - 1).forall(k => stageOf(st, k) == "idle" and not(st.ks.get(k).pend)),
  }

  // No deadlock: a machine that is not caught up has a way to go on: a read out or in a
  // backoff, a read it may ask for, a job out or in a backoff, a job that may start or is held
  // for a write, a write out.
  val sNotStuck = caughtUp or or {
    st.read != "none",
    st.writing.length() > 0,
    0.to(KEYS - 1).exists(k => stageOf(st, k) == "out" or stageOf(st, k) == "delayed" or stageOf(st, k) == "held"),
    st.issued < st.n and st.owed.keys().size() < WINDOW,
    st.spawn.length() > 0 and outCount(st) < MAXJOBS,
  }

  val safety = and { sPosition, sOwedExact, sMarksOwed, sOrder, sBounds, sOrderOfPositions, sCaught, sNotStuck }
}

// The conformance graph: two keys (items touch key 0, 1, 0), pages of up to a window of two, one
// job at a time, two-job batches, one failure and one crash.
module graphWalk {
  import walk(KEYS = 2,
              ITEMS = 4,
              WINDOW = 3,
              MAXJOBS = 1,
              BATCH = 2,
              FAILS = 1,
              CRASHES = 1,
              SKIP_UNSETTLED = false,
              DROP_MERGED = false).*
}

// The safety run: a longer source and two failures, with concurrent jobs.
module check {
  import walk(KEYS = 2,
              ITEMS = 4,
              WINDOW = 2,
              MAXJOBS = 2,
              BATCH = 2,
              FAILS = 2,
              CRASHES = 1,
              SKIP_UNSETTLED = false,
              DROP_MERGED = false).*
}

module mutantSkipUnsettled {
  import walk(KEYS = 2,
              ITEMS = 3,
              WINDOW = 2,
              MAXJOBS = 1,
              BATCH = 2,
              FAILS = 1,
              CRASHES = 1,
              SKIP_UNSETTLED = true,
              DROP_MERGED = false).*
}

module mutantDropMerged {
  import walk(KEYS = 2,
              ITEMS = 4,
              WINDOW = 3,
              MAXJOBS = 1,
              BATCH = 2,
              FAILS = 1,
              CRASHES = 1,
              SKIP_UNSETTLED = false,
              DROP_MERGED = true).*
}
