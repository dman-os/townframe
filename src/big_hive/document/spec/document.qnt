// -*- mode: Bluespec; -*-
//
// The Document machine of `src/big_hive/document.rs` (and `document/`) for one document,
// together with the environment that drives it: the driver that answers its calls, the Hub that
// forwards the change feed and the epoch moves and asks it to stop, the handles that read and
// write, and the world (the tree, the keys, the epoch). Every input of the Rust machine is a free
// event of the model, and the model folds the flush that follows an input into the same step
// (`pump`), so an edge of the model is `(node, event) -> (commands, node')`.
// `document/tests/conformance.rs` replays every edge of the exported graphs against the real machine.
// `README.md` has the run instructions, the abstractions, the fairness assumptions and the results.
//
// The machine part of a state, as the module docs of `document.rs` name it:
//   phase (cold, hyd, live, parked), remote (up, behind, applying, blocked) inside live,
//   frontier (cur, stale, pub), writes (idle, enc, com) with the write in flight (`wb`) and the
//   queue, the waiting read, the handle and the interest, the heads last told, the cancelled calls
//   the driver has yet to report, the backoff, the call out for a fresh actor and readability.
// The world part: the tree (the list of revisions, each the set of changes one commit landed: a
//   remote change or a whole write or burst; a revision number is its index plus one), the keys, the
//   published frontier revision, the epoch, and what the Hub has been told.
// Not modelled: a change's actor and sequence number, and what the backend withholds. So the
//   machine's second reason to ask for another actor (a read gives it a change of its own actor
//   that the document does not apply, because it waits behind a withheld change or a missing key:
//   `retire_actor`, law 12 of the Hub) has no edge here, and neither had the case it guards:
//   a write that repeats a sequence number once a change of the actor is withheld. It is pinned by
//   `tests::authors::a_write_after_a_late_revocation_withheld_the_documents_own_change_repeats_no_sequence_number`.
// The key snapshot of a read call in flight (`hsnap`, `dsnap`) is the world's keys when the call
//   was issued: a read answers under the keys it began with, however long ago (the race of a key
//   that arrives mid-read).
module document {
  // The remote changes, committed by other nodes: ids 0..R-1. Their keys arrive on their own.
  const REMOTES: Set[int]
  // The local changes (a write is one, an ingested burst is several, all made, encrypted and
  // committed as one batch) that may be asked for in all, and the longest burst.
  const NLOCAL: int
  const BURST: int
  // The individuals that write the document: writers 0..WRITERS-1. One machine serves them all,
  // each under an actor of its own (Hub law 12 is per document and individual), so a write names
  // its writer and so do the commands that leave for the cipher (`Prepare`) and the Hub
  // (`NewActor`). A writer is nothing else to the model: the tree, the keys and the epoch are the
  // document's.
  const WRITERS: int
  // How many requests may wait in the queue at once.
  const QCAP: int
  // The machine's `max_stale_retries`.
  const STALE_MAX: int
  // Membership changes the world may make in all (each moves the epoch).
  const MEMBERS: int
  // Whether a membership change may revoke readability, and a later one grant it again.
  const TOGGLE_READABLE: bool
  // Whether a Hub interest lease exists.
  const INTEREST: bool
  // Whether calls may fail (a failed write is forgotten, a failed read backs off).
  const FAILS: bool
  // Whether a commit may report failure although it landed.
  const UNDECIDED: bool
  // Whether the ghost variables are tracked: the violations, the Notify subscriber, the tickets owed.
  const GHOSTS: bool
  // Whether the driver reports a cancelled call at once (the model then never holds a cancelled
  // call the driver has yet to report), and whether a stop request waits in the mailbox until the
  // driver answers it (otherwise the request and its answer are one step).
  const ATOMIC_CANCEL: bool
  const STOP_QUEUED: bool
  // Mutants. Each turns off one behaviour the machine has, to show a property depends on it.
  // An epoch move cancels the read in flight (law 6).
  const EPOCH_CANCELS_READ: bool
  // An epoch move sends a parked document back to cold (law 6).
  const EPOCH_UNPARKS: bool
  // A committed batch lands only its first change (a commit per change would leave a prefix), so a
  // burst is no longer all or nothing (law 14).
  const PARTIAL_BATCH: bool
  // A stop the machine cannot grant is refused (answered); false makes it wait for evictable.
  const STOP_REFUSES: bool
  // A hydration tells the handles when it ends on other heads than the ones last announced (law 9).
  const HYDRATE_NOTIFIES: bool
  // A remote change applied during a write does not tell anybody (law 1).
  const QUIET_DURING_WRITE: bool
  // The queue is served first in, first out (law 2).
  const FIFO: bool
  // Reads wait while a write is in flight (laws 1 and 3).
  const READS_WAIT_FOR_WRITE: bool

  pure val LBASE: int = REMOTES.size()
  pure val LIDS: Set[int] = LBASE.to(LBASE + NLOCAL - 1)

  // The write in flight: the changes of one batch, in the order they were made (a closure's is one).
  type Built = { tk: int, by: int, ids: List[int], row: int, ingest: bool, attempts: int }
  type Item = { tk: int, by: int, ingest: bool, ids: List[int] }
  type Cmd = { kind: str, a: int, b: int, c: int, w: int, set: Set[int], s: str }
  type Event = { kind: str, a: int, w: int, res: str }

  type S = {
    // ---- the machine ----
    phase: str,
    // the content a parked or blocked document waits on
    missing: Set[int],
    remote: str,
    // the live document's changes (those of the heads), uncommitted ones included
    applied: Set[int],
    appliedRev: int,
    known: int,
    frev: int,
    frontier: str,
    pubRev: int,
    pubHeads: Set[int],
    writes: str,
    wb: Built,
    queue: List[Item],
    reads: bool,
    h: bool,
    interest: bool,
    told: Set[int],
    stopping: int,
    backoff: bool,
    aw: bool,
    // the applied revision the checkpoint question was last asked at, -1 for none (the question
    // is answered in the step that asks it: see "Checkpoints" in README.md)
    cov: int,
    // a keyhive move left the document readable and its audit has not been asked yet; the audit
    // in flight; the live document is to be thrown away and hydrated again (a revocation ruled
    // out a change it applied)
    aud: bool,
    audIn: bool,
    rebuild: bool,
    readable: bool,
    stopped: bool,
    // ---- the world ----
    // the revisions of the tree, in order: a remote change or a whole batch is one revision
    tree: List[Set[int]],
    keys: Set[int],
    wfrev: int,
    epoch: int,
    encEp: int,
    hsnap: Set[int],
    dsnap: Set[int],
    hubKeys: Set[int],
    hubEpoch: int,
    rd: bool,
    nextId: int,
    membersLeft: int,
    stopReq: bool,
    // ---- ghosts ----
    bad: Set[str],
    heard: Set[int],
    hasHeard: bool,
    acked: Set[int],
    owed: Set[int],
    unsettled: int,
    // ghosts of law 16: the keyhive moves a readable document was told of, and how many of them
    // the audit asked has covered
    moves: int,
    asked: int,
  }
  type X = { s: S, c: Set[Cmd] }

  pure val NOB: Built = { tk: -1, by: -1, ids: List(), row: -1, ingest: false, attempts: 0 }
  pure val NOC: Cmd = { kind: "", a: -1, b: -1, c: -1, w: -1, set: Set(), s: "" }
  pure val NOE: Event = { kind: "init", a: -1, w: -1, res: "" }

  pure val INIT: S = {
    phase: "cold", missing: Set(), remote: "-", applied: Set(), appliedRev: 0, known: 0, frev: 0,
    frontier: "cur", pubRev: 0, pubHeads: Set(), writes: "idle", wb: NOB, queue: List(),
    reads: false, h: false, interest: false, told: Set(), stopping: 0, backoff: false, aw: false,
    cov: -1, aud: false, audIn: false, rebuild: false, readable: true, stopped: false,
    tree: List(), keys: Set(), wfrev: 0, epoch: 0, encEp: 0, hsnap: Set(), dsnap: Set(),
    hubKeys: Set(), hubEpoch: 0, rd: true, nextId: LBASE, membersLeft: MEMBERS,
    stopReq: false,
    bad: Set(), heard: Set(), hasHeard: false, acked: Set(), owed: Set(), unsettled: 0, moves: 0, asked: 0,
  }

  // ---- helpers ----

  pure def max2(a: int, b: int): int = if (a > b) a else b
  pure def cmd(kind: str): Cmd = { ...NOC, kind: kind }
  pure def emit(x: X, c: Cmd): X = { s: x.s, c: x.c.union(Set(c)) }
  pure def upd(x: X, s: S): X = { s: s, c: x.c }
  // Records a violation of the law `name` when `broken` (ghosts only).
  pure def check(x: X, name: str, broken: bool): X =
    if (GHOSTS and broken) upd(x, { ...x.s, bad: x.s.bad.union(Set(name)) }) else x

  pure def listSet(l: List[int]): Set[int] = l.indices().map(i => l.nth(i))
  pure def treeSet(t: List[Set[int]]): Set[int] = t.indices().map(i => t.nth(i)).flatten()
  pure def prefixSet(t: List[Set[int]], r: int): Set[int] = t.indices().filter(i => i < r).map(i => t.nth(i)).flatten()
  pure def isRemote(c: int): bool = REMOTES.contains(c)
  pure def keyedIn(c: int, snap: Set[int]): bool = not(isRemote(c)) or snap.contains(c)
  pure def blockedIn(t: List[Set[int]], snap: Set[int]): Set[int] =
    treeSet(t).filter(c => not(keyedIn(c, snap)))

  // ---- what the machine knows of itself ----

  pure def hasCatchUp(s: S): bool =
    if (not(s.readable)) false
    else if (s.phase == "cold") s.frontier == "stale"
    else if (s.phase == "hyd") true
    else if (s.phase == "parked") false
    else if (s.rebuild or s.remote == "behind" or s.remote == "applying") true
    else if (s.remote == "up") s.frontier == "stale"
    else false

  pure def wanted(s: S): bool =
    s.readable and (s.h or s.interest or s.queue.length() > 0 or s.reads or s.frontier == "stale")

  // `cover_due`: the checkpoint question is worth asking. The heads scope is not modelled (every
  // document is in it), and the writes are never held for a plan.
  pure def coverDue(s: S): bool =
    s.phase == "live" and s.readable and s.remote == "up" and s.writes == "idle" and s.cov != s.appliedRev

  // `audit_pending`: a keyhive move is still to be audited, and the document is live (one that is
  // not applied nothing, and what it hydrates next is judged afresh).
  pure def audPending(s: S): bool = s.aud and s.phase == "live"

  pure def evictable(s: S): bool =
    not(s.h) and not(s.interest) and s.writes == "idle" and s.queue.length() == 0 and not(s.reads)
      and s.stopping == 0 and not(s.aw) and s.frontier != "pub" and s.phase != "hyd"
      and not(hasCatchUp(s)) and not(coverDue(s))
      and not(s.audIn) and not(audPending(s))

  // ---- the machine's transitions ----

  pure val CANCEL: Cmd = cmd("Cancel")

  // `go_cold`: throw the live document away. A decryption in flight is cancelled.
  pure def goCold(x: X): X = {
    val s = x.s
    val cancel = s.phase == "live" and s.remote == "applying"
    val x1 = upd(x, { ...s, phase: "cold", missing: Set(), remote: "-", applied: Set(),
      rebuild: false,
      appliedRev: 0, dsnap: Set(), stopping: s.stopping + (if (cancel and not(ATOMIC_CANCEL)) 1 else 0),
      // The audit debt outlives the live document, even with matching counters.
      frontier: if ((s.rebuild or s.known > s.frev) and s.frontier == "cur") "stale" else s.frontier })
    if (cancel) emit(x1, CANCEL) else x1
  }

  // `cancel_reading`: a hydration or decryption in flight is cancelled, and will be asked again.
  pure def cancelReading(x: X): X = {
    val s = x.s
    if (s.phase == "hyd") emit(upd(x, { ...s, phase: "cold", hsnap: Set(), stopping: s.stopping + (if (ATOMIC_CANCEL) 0 else 1) }), CANCEL)
    else if (s.phase == "live" and s.remote == "applying")
      emit(upd(x, { ...s, remote: "behind", dsnap: Set(), stopping: s.stopping + (if (ATOMIC_CANCEL) 0 else 1) }), CANCEL)
    else x
  }

  // A hydration, decryption or publication failed: the clock arms the backoff at the flush.
  pure def failed(s: S): S = { ...s, backoff: true }

  // An answer to a write: a closure's is a Reply, an ingest's is Ingested.
  pure def answer(x: X, tk: int, ingest: bool, res: str): X = {
    val c = { ...cmd(if (ingest) "Ingested" else "Reply"), a: tk, s: res }
    val x1 = emit(x, c)
    upd(x1, { ...x1.s, owed: x1.s.owed.exclude(Set(tk)) })
  }

  // `end_write`: a write of the queue ended with `res`; its ticket is answered, once.
  pure def endWrite(x: X, b: Built, res: str): X = {
    val x1 = check(x, "law3_ack", res == "ok" and not(listSet(b.ids).subseteq(treeSet(x.s.tree))))
    val x2 = answer(x1, b.tk, b.ingest, res)
    if (res == "ok") upd(x2, { ...x2.s, acked: x2.s.acked.union(listSet(b.ids)) }) else x2
  }

  // `forget_write`: a write by `by` ended without a commit; the live document with its change is
  // thrown away. After a commit that may have landed the machine asks for another actor for `by`
  // alone. (One request is out at a time, and no write can end while one is: the call blocks the
  // hydration, so the document has no live document to write on.)
  pure def forgetWrite(x: X, undecided: bool, by: int): X = {
    val x1 = goCold(x)
    if (undecided and not(x1.s.aw)) emit(upd(x1, { ...x1.s, aw: true }), { ...cmd("NewActor"), w: by }) else x1
  }

  // `land`: the change in the live document is committed.
  pure def land(x: X, row: int, rev: int, prior: int): X = {
    val s = x.s
    val wrote = row == prior
    val gapFree = prior == s.appliedRev
    val known1 = max2(s.known, rev)
    val applied1 = if (gapFree) max2(s.appliedRev, rev) else s.appliedRev
    val remote1 = if ((s.remote == "up" or s.remote == "blocked") and known1 > applied1) "behind" else s.remote
    val frev1 = if (wrote) rev else s.frev
    val frontier1 = if (wrote) { if (applied1 == rev) "cur" else "stale" }
                    else if (s.frontier == "cur") "stale" else s.frontier
    val s1 = { ...s, known: known1, appliedRev: applied1, remote: remote1, frev: frev1,
               frontier: frontier1, told: s.applied }
    val n = { ...cmd("Notify"), s: "local", set: s.applied }
    emit(check(upd(x, s1), "law1_notify", not(s.applied.subseteq(treeSet(s.tree)))), n)
  }

  // `committed` with the outcome decided by the world (`res`: done, stale or fail) and the
  // revision the commit drew.
  pure def committed(x: X, res: str, rev: int, prior: int): X = {
    val s = x.s
    val b = s.wb
    val idle = { ...s, writes: "idle", wb: NOB }
    if (res == "stale") {
      val x1 = emit(upd(x, idle), { ...cmd("Settle"), s: "dropped" })
      if (b.attempts >= STALE_MAX)
        endWrite(forgetWrite(x1, false, b.by), b, "stale")
      else {
        val x2 = emit(upd(x1, { ...x1.s, writes: "enc", wb: { ...b, attempts: b.attempts + 1 } }),
                      { ...cmd("Prepare"), w: b.by, set: listSet(b.ids) })
        x2
      }
    } else if (res == "done") {
      val x1 = emit(upd(x, idle), { ...cmd("Settle"), s: "applied" })
      endWrite(land(x1, b.row, rev, prior), b, "ok")
    } else {
      val x1 = emit(upd(x, idle), { ...cmd("Settle"), s: "dropped" })
      endWrite(forgetWrite(x1, true, b.by), b, "failed")
    }
  }

  // `encrypted`: the one preparation of the whole batch is done, failed, or refused by keyhive
  // (`denied`: the writer may not write, which a retry does not change).
  pure def encrypted(x: X, res: str): X = {
    val s = x.s
    val b = s.wb
    val idle = { ...s, writes: "idle", wb: NOB }
    if (res == "done") {
      val x1 = upd(x, { ...s, writes: "com" })
      emit(x1, { ...cmd("Commit"), set: listSet(b.ids), b: b.row, c: s.encEp })
    } else endWrite(forgetWrite(upd(x, idle), false, b.by), b, if (res == "denied") "denied" else "failed")
  }

  // A hydration serves what it can read and blocks on the rest, as a live read does (`decrypted`).
  // It parks only when nothing is readable at all: there is nothing to serve.
  pure def hydrated(x: X, done: bool): X = {
    val s = x.s
    if (not(done)) upd(x, { ...failed(s), phase: "cold", hsnap: Set() })
    else {
      val blocked = blockedIn(s.tree, s.hsnap)
      val found = treeSet(s.tree).filter(c => keyedIn(c, s.hsnap))
      val rev = s.tree.length()
      if (blocked.size() > 0 and found.size() == 0)
        upd(x, { ...s, phase: "parked", missing: blocked, hsnap: Set() })
      else {
        val known1 = max2(s.known, rev)
        val frev1 = max2(s.frev, s.wfrev)
        val frontier1 = if (frev1 >= rev and found == prefixSet(s.tree, s.wfrev)) "cur" else "stale"
        val remote1 = if (known1 > rev) "behind" else if (blocked.size() > 0) "blocked" else "up"
        val tell = HYDRATE_NOTIFIES and s.h and found != s.told
        val s1 = { ...s, phase: "live", missing: if (remote1 == "blocked") blocked else Set(), remote: remote1,
                   applied: found, appliedRev: rev, known: known1, frev: frev1, frontier: frontier1, hsnap: Set(),
                   told: if (tell) found else s.told }
        if (tell) emit(upd(x, s1), { ...cmd("Notify"), s: "remote", set: found }) else upd(x, s1)
      }
    }
  }

  pure def decrypted(x: X, done: bool): X = {
    val s = x.s
    if (not(done)) upd(x, { ...failed(s), remote: "behind", dsnap: Set() })
    else if (blockedIn(s.tree, s.dsnap).size() > 0 and s.writes == "idle"
             and s.applied.union(treeSet(s.tree).filter(c => keyedIn(c, s.dsnap))).size() == 0) {
      // the same rule as a hydration's: a document that has read nothing parks, it does not serve
      // an empty document a write could fork
      val x1 = goCold(upd(x, { ...s, remote: "behind" }))
      upd(x1, { ...x1.s, phase: "parked", missing: blockedIn(s.tree, s.dsnap) })
    } else {
      val found = treeSet(s.tree).filter(c => not(s.applied.contains(c)) and keyedIn(c, s.dsnap))
      val blocked = blockedIn(s.tree, s.dsnap)
      val rev = s.tree.length()
      val before = s.applied
      val applied1 = s.applied.union(found)
      val known1 = max2(s.known, rev)
      val remote1 = if (known1 > rev) "behind" else if (blocked.size() > 0) "blocked" else "up"
      val moved = applied1 != before
      val frontier1 = if (s.frontier == "cur" and (moved or rev > s.frev)) "stale" else s.frontier
      val quiet = QUIET_DURING_WRITE and s.writes != "idle"
      val tell = moved and not(quiet)
      val s1 = { ...s, applied: applied1, appliedRev: rev, known: known1, remote: remote1,
                 missing: if (remote1 == "blocked") blocked else Set(), frontier: frontier1,
                 dsnap: Set(), told: if (tell) applied1 else s.told }
      val x1 = upd(x, s1)
      if (tell) emit(check(x1, "law1_notify", not(applied1.subseteq(treeSet(s.tree)))),
                     { ...cmd("Notify"), s: "remote", set: applied1 })
      else x1
    }
  }

  pure def published(x: X, done: bool): X = {
    val s = x.s
    if (done) {
      val unchanged = s.phase == "live" and s.appliedRev == s.pubRev and s.applied == s.pubHeads
      upd(x, { ...s, frev: s.pubRev, frontier: if (unchanged) "cur" else "stale", pubHeads: Set(), pubRev: 0 })
    } else upd(x, { ...failed(s), frontier: "stale", pubHeads: Set(), pubRev: 0 })
  }

  // `refuse_waiting`: unreadable, nothing waiting can ever be served.
  pure def refuseWaiting(x: X): X = {
    val s = x.s
    val x1 = if (s.reads) emit(x, { ...cmd("Reply"), a: -1, s: "unreadable" }) else x
    val x2 = upd(x1, { ...s, reads: false, queue: List() })
    s.queue.foldl(x2, (acc, q) => answer(acc, q.tk, q.ingest, "unreadable"))
  }

  // `drop_live_when_idle`
  pure def dropLiveWhenIdle(x: X): X = {
    val s = x.s
    if (s.phase == "live" and s.writes == "idle" and s.remote != "applying" and s.frontier != "pub")
      goCold(x)
    else x
  }

  // `serve_reads`
  pure def serveReads(x: X): X = {
    val s = x.s
    val may = s.writes == "idle" or not(READS_WAIT_FOR_WRITE)
    if (s.reads and may) {
      val seen = s.applied
      val x1 = check(x, "law1_read", not(seen.subseteq(treeSet(s.tree))))
      val x2 = check(x1, "law3_read", not(s.acked.subseteq(seen)))
      emit(upd(x2, { ...x2.s, reads: false }), { ...cmd("Reply"), a: -1, s: "read", set: seen })
    } else x
  }

  // `start_write`: the front of the queue is made on the live document (every change of a burst,
  // in order) and sent to be encrypted as one batch.
  pure def startWrite(x: X): X = {
    val s = x.s
    val qi = if (FIFO) 0 else s.queue.length() - 1
    val it = s.queue.nth(qi)
    val rest = if (FIFO) s.queue.tail() else s.queue.slice(0, qi)
    val c = it.ids.head()
    val row = if (s.remote == "up") s.appliedRev else -1
    val b = { tk: it.tk, by: it.by, ids: it.ids, row: row, ingest: it.ingest, attempts: 0 }
    val locals = treeSet(s.tree).filter(t => not(isRemote(t)))
    val x1 = check(x, "law2_fifo", rest.indices().exists(i => rest.nth(i).ids.head() < c))
    val x2 = check(x1, "law2_base", not(locals.subseteq(s.applied)))
    val x3 = upd(x2, { ...x2.s, queue: rest, applied: s.applied.union(listSet(it.ids)), writes: "enc", wb: b })
    emit(x3, { ...cmd("Prepare"), w: it.by, set: listSet(it.ids) })
  }

  // `step_pipeline` on a live document.
  pure def stepPipeline(x: X): X = {
    val s = x.s
    val writing = s.writes != "idle"
    val publishing = s.frontier == "pub"
    val behind = s.remote == "behind"
    val applying = s.remote == "applying"
    val upToDate = s.remote == "up"
    val stale = s.frontier == "stale"
    val x1 = if (behind and not(applying) and s.readable and not(s.backoff)) {
      val x0 = check(x, "law8", not(s.readable))
      emit(upd(x0, { ...x0.s, remote: "applying", dsnap: s.keys }), { ...cmd("Decrypt"), a: s.known, set: s.applied })
    } else x
    if (not(writing) and not(publishing) and s.queue.length() > 0) startWrite(x1)
    else {
      val idle = not(writing) and s.queue.length() == 0
      if (idle and upToDate and stale and not(publishing) and not(s.backoff))
        emit(upd(x1, { ...x1.s, frontier: "pub", pubRev: s.appliedRev, pubHeads: s.applied }),
             { ...cmd("Publish"), a: s.appliedRev, set: s.applied })
      else x1
    }
  }

  // `start_cover`: ask the checkpoint question once per applied revision and per epoch move. The
  // driver answers it (`covered`) in the same step; the question changes nothing the model has.
  pure def coverStep(x: X): X =
    if (coverDue(x.s)) emit(upd(x, { ...x.s, cov: x.s.appliedRev }), cmd("Cover")) else x

  // `start_audit`: ask whether the Keyline now rules out something the live document applied, once
  // per keyhive move. The question stays out until the driver answers (`aud_ans`).
  pure def auditStep(x: X): X =
    if (audPending(x.s) and not(x.s.audIn)) emit(upd(x, { ...x.s, aud: false, audIn: true, asked: x.s.moves }), cmd("Audit")) else x

  // `flush`: start what the inputs made possible.
  pure def pump(x: X): X = {
    val x1r = if (not(x.s.readable)) dropLiveWhenIdle(refuseWaiting(x)) else x
    // the live document is rebuilt from storage once no write holds it
    val x1 = if (x1r.s.phase == "live" and x1r.s.rebuild and x1r.s.writes == "idle") goCold(x1r) else x1r
    val s = x1.s
    if (s.phase == "cold") {
      if (wanted(s) and s.frontier != "pub" and not(s.backoff) and not(s.aw))
        emit(check(upd(x1, { ...s, phase: "hyd", hsnap: s.keys }), "law8", not(s.readable)), cmd("Hydrate"))
      else x1
    } else if (s.phase == "hyd" or s.phase == "parked") x1
    else auditStep(coverStep(stepPipeline(serveReads(x1))))
  }

  // ---- the environment: events ----

  pure val UNREADABLE_ARGS: Set[int] = if (TOGGLE_READABLE) Set(0, 1) else Set(1)

  pure def ev(k: str, a: int, r: str): Event = { kind: k, a: a, w: -1, res: r }
  pure val WIDS: Set[int] = 0.to(WRITERS - 1)
  pure def results(k: str, rs: Set[str]): Set[Event] = rs.map(r => ev(k, -1, r))

  pure val EVENTS: Set[Event] = {
    val failRes: Set[str] = if (FAILS) Set("fail") else Set()
    Set(ev("open", -1, ""), ev("drop", -1, ""), ev("req_read", -1, ""),
        ev("feed", -1, ""), ev("epoch", -1, ""), ev("cancel_report", -1, ""), ev("actor", -1, ""),
        ev("tick", -1, ""), ev("stop_req", -1, ""), ev("stop_ans", -1, "refuse"),
        ev("stop_ans", -1, "ask"), ev("none", -1, ""))
      .union(if (INTEREST) Set(ev("acq", -1, ""), ev("rel", -1, "")) else Set())
      .union(WIDS.map(w => { ...ev("req_write", -1, ""), w: w }))
      .union(1.to(BURST).map(k => WIDS.map(w => { ...ev("req_ingest", k, ""), w: w })).flatten())
      .union(REMOTES.map(r => ev("remote_commit", r, "")))
      .union(REMOTES.map(r => ev("key", r, "")))
      .union(UNREADABLE_ARGS.map(a => ev("member", a, "")))
      .union(results("hyd", Set("done").union(failRes)))
      .union(results("dec", Set("done").union(failRes)))
      .union(results("enc", Set("done").union(failRes).union(if (FAILS) Set("denied") else Set())))
      .union(results("com", Set("done", "stale").union(failRes).union(if (FAILS and UNDECIDED) Set("failLanded") else Set())))
      .union(results("pub", Set("done").union(failRes)))
      .union(results("aud_ans", Set("clean", "retracted")))
  }

  // Whether the event can fire: the model's guards. An answer to a call that is not out is not an
  // event (the Rust machine would ignore it, and the driver never sends one).
  pure def isEnabled(s: S, e: Event): bool = {
    val k = e.kind
    if (s.stopped) k == "none"
    else if (k == "none") false
    else if (k == "open") not(s.h)
    else if (k == "drop") s.h
    else if (k == "acq") not(s.interest)
    else if (k == "rel") s.interest
    else if (k == "req_write") s.h and s.queue.length() < QCAP and s.nextId < LBASE + NLOCAL
    else if (k == "req_ingest") s.queue.length() < QCAP and s.nextId + e.a <= LBASE + NLOCAL
    else if (k == "req_read") s.h and not(s.reads)
    else if (k == "feed") s.known < s.tree.length()
    else if (k == "epoch") s.hubKeys != s.keys or s.hubEpoch != s.epoch
    else if (k == "remote_commit") not(treeSet(s.tree).contains(e.a))
    else if (k == "key") not(s.keys.contains(e.a))
    else if (k == "member") s.membersLeft > 0 and (e.a == 1 or s.rd)
    else if (k == "hyd") s.phase == "hyd"
    else if (k == "dec") s.phase == "live" and s.remote == "applying"
    else if (k == "enc") s.writes == "enc"
    else if (k == "com") s.writes == "com" and (
      if (e.res == "done") s.encEp == s.epoch
      else if (e.res == "stale") s.encEp != s.epoch
      else true)
    else if (k == "pub") s.frontier == "pub"
    else if (k == "cancel_report") s.stopping > 0
    else if (k == "actor") s.aw
    else if (k == "tick") s.backoff
    else if (k == "aud_ans") s.audIn
    else if (k == "stop_req") STOP_QUEUED and not(s.stopReq)
    else if (k == "stop_ans")
      (s.stopReq or not(STOP_QUEUED)) and (if (e.res == "ask") (STOP_REFUSES or evictable(s)) else (STOP_REFUSES and evictable(s)))
    else false
  }

  pure def fire(s: S, e: Event): X = {
    val k = e.kind
    val x0 = { s: s, c: Set() }
    if (k == "none") x0
    else if (k == "open") pump(upd(x0, { ...s, h: true, hasHeard: GHOSTS and s.phase == "live" and s.writes == "idle",
                                          heard: if (GHOSTS and s.phase == "live" and s.writes == "idle") s.applied else Set() }))
    // `handle_dropped`: the read the handle asked for, if it still waits, is refused with it
    else if (k == "drop") {
      val x1 = if (s.reads) emit(x0, { ...cmd("Reply"), a: -1, s: "stale_handle" }) else x0
      pump(upd(x1, { ...s, h: false, reads: false }))
    }
    else if (k == "acq") pump(upd(x0, { ...s, interest: true }))
    else if (k == "rel") pump(upd(x0, { ...s, interest: false }))
    else if (k == "req_write") {
      val id = s.nextId
      pump(upd(x0, { ...s, nextId: id + 1, queue: s.queue.append({ tk: id, by: e.w, ingest: false, ids: List(id) }),
                       owed: if (GHOSTS) s.owed.union(Set(id)) else s.owed }))
    }
    else if (k == "req_ingest") {
      val id = s.nextId
      pump(upd(x0, { ...s, nextId: id + e.a,
                       queue: s.queue.append({ tk: id, by: e.w, ingest: true, ids: range(id, id + e.a) }),
                       owed: if (GHOSTS) s.owed.union(Set(id)) else s.owed }))
    }
    else if (k == "req_read") pump(upd(x0, { ...s, reads: true }))
    else if (k == "feed") {
      val rev = s.tree.length()
      // The Hub reports the tree's newest revision when the machine does not know it yet (an older
      // or repeated one changes nothing: `tree_changed` returns).
      val remote1 = if (s.phase == "live" and (s.remote == "up" or s.remote == "blocked")) "behind" else s.remote
      // New content may carry the key of what a parked document lacks (a write's envelope lists the
      // key of each predecessor it names), so a parked document reads again, as a blocked live one
      // does. Parked had no wake but the epoch move, which that key does not make.
      val parked = s.phase == "parked"
      pump(upd(x0, { ...s, known: rev, remote: remote1, frontier: if (s.frontier == "cur") "stale" else s.frontier,
                       phase: if (parked) "cold" else s.phase, missing: if (parked) Set() else s.missing }))
    }
    else if (k == "epoch") {
      // (a membership change alters the checkpoint rule's answer with no commit: ask again)
      val s1 = { ...s, hubKeys: s.keys, hubEpoch: s.epoch, readable: s.rd, cov: -1 }
      if (not(s.rd)) pump(cancelReading(upd(x0, s1)))
      else {
        val x1 = upd(x0, { ...s1, backoff: false, aud: true, moves: s.moves + (if (GHOSTS) 1 else 0) })
        val x2 = if (EPOCH_CANCELS_READ) cancelReading(x1) else x1
        val s2 = x2.s
        val x3 = if (s2.phase == "parked" and EPOCH_UNPARKS) upd(x2, { ...s2, phase: "cold", missing: Set() })
                 else if (s2.phase == "live" and s2.remote == "blocked") upd(x2, { ...s2, remote: "behind", missing: Set() })
                 else x2
        pump(x3)
      }
    }
    else if (k == "remote_commit") x0.upd({ ...s, tree: s.tree.append(Set(e.a)) })
    else if (k == "key") x0.upd({ ...s, keys: s.keys.union(Set(e.a)) })
    else if (k == "member") x0.upd({ ...s, epoch: s.epoch + 1, membersLeft: s.membersLeft - 1, rd: e.a == 1 })
    else if (k == "hyd") pump(hydrated(x0, e.res == "done"))
    else if (k == "dec") pump(decrypted(x0, e.res == "done"))
    else if (k == "enc") {
      val x1 = encrypted(upd(x0, { ...s, encEp: if (e.res == "done") s.epoch else s.encEp }), e.res)
      pump(x1)
    }
    else if (k == "com") {
      val ids = s.wb.ids
      val prior = s.tree.length()
      val lands = e.res == "done" or e.res == "failLanded"
      // The batch is one commit, one transaction: all of its changes land as one revision, or none
      // does (law 14). The mutant lands the first change only.
      val landed = if (PARTIAL_BATCH) Set(ids.head()) else listSet(ids)
      val tree1 = if (lands) s.tree.append(landed) else s.tree
      val wfrev1 = if (lands and s.wb.row == prior) prior + 1 else s.wfrev
      val x0a = check(upd(x0, { ...s, tree: tree1, wfrev: wfrev1 }), "law14_atomic",
                      lands and not(listSet(ids).subseteq(treeSet(tree1))))
      val x1 = check(x0a, "law2_order",
                     lands and treeSet(s.tree).exists(t => not(isRemote(t)) and t > ids.head()))
      pump(committed(x1, if (e.res == "failLanded") "fail" else e.res, prior + 1, prior))
    }
    else if (k == "pub") {
      val done = e.res == "done"
      val x1 = check(upd(x0, { ...s, wfrev: if (done) s.pubRev else s.wfrev }), "law5_pub",
                     done and s.pubHeads != prefixSet(s.tree, s.pubRev))
      pump(published(x1, done))
    }
    else if (k == "cancel_report") pump(upd(x0, { ...s, stopping: s.stopping - 1 }))
    else if (k == "actor") pump(upd(x0, { ...s, aw: false }))
    else if (k == "tick") pump(upd(x0, { ...s, backoff: false }))
    // An audit may outlast a failed write's live document. Its row still needs checking.
    else if (k == "aud_ans") {
      val retract = e.res == "retracted"
      val live = s.phase == "live"
      pump(upd(x0, { ...s, audIn: false, rebuild: s.rebuild or (retract and live),
        frontier: if (retract and not(live) and s.frontier == "cur") "stale" else s.frontier }))
    }
    else if (k == "stop_req") x0.upd({ ...s, stopReq: true })
    else {
      // stop_ans: the driver grants a stop only if the machine is evictable and nothing waits
      // in its mailbox (`ask` is the Hub's request reaching an empty mailbox).
      val grant = e.res == "ask" and evictable(s)
      if (grant) {
        val x1 = check(emit(upd(x0, { ...s, stopReq: false, stopped: true }), cmd("Stopped")), "law7_stop",
                       not(s.applied.subseteq(treeSet(s.tree))))
        x1
      } else emit(upd(x0, { ...s, stopReq: false }), cmd("StopRefused"))
    }
  }

  // ---- the transition system ----

  var st: S
  var lastEvent: Event
  var lastCmds: Set[Cmd]

  val vars = (st, lastEvent, lastCmds)

  action init = all {
    st' = INIT,
    lastEvent' = NOE,
    lastCmds' = Set(),
  }

  // The ghosts of the step: the heads the Notify subscriber knows (law 9), the preparations not
  // yet settled, and Notify's effect on what the subscriber heard.
  pure def withGhosts(x: X, e: Event): S = {
    if (not(GHOSTS)) x.s
    else {
      val notes = x.c.filter(c => c.kind == "Notify")
      val heard1 = if (x.s.h and notes.size() > 0) notes.fold(x.s.heard, (acc, c) => c.set) else x.s.heard
      val has1 = x.s.hasHeard or (x.s.h and notes.size() > 0)
      val prepares = if (x.c.exists(c => c.kind == "Prepare")) 1 else 0
      // a failed encryption prepared nothing, so there is nothing to settle
      val settles = if (x.c.exists(c => c.kind == "Settle") or (e.kind == "enc" and e.res != "done")) 1 else 0
      { ...x.s, heard: if (x.s.h) heard1 else Set(), hasHeard: has1 and x.s.h,
        unsettled: x.s.unsettled + prepares - settles }
    }
  }

  action fireEvent(e: Event): bool = {
    val x = fire(st, e)
    all {
      isEnabled(st, e),
      st' = withGhosts(x, e),
      lastEvent' = e,
      lastCmds' = x.c,
    }
  }

  action anyStep = {
    nondet e = EVENTS.oneOf()
    fireEvent(e)
  }

  // ---- laws: safety ----

  // The ghost flags: no step broke a law the step itself shows.
  val noViolation = st.bad.size() == 0

  // Law 1 (state part): the live document holds an uncommitted change only while a write is in flight.
  val s1Uncommitted = st.phase == "live" implies
    (st.applied.subseteq(treeSet(st.tree)) or st.writes == "enc" or st.writes == "com")

  // Law 5: frontier_rev <= applied_rev <= known_rev; a current frontier is at the applied revision;
  // a readable document is not left with a stale frontier and nothing in flight.
  val s5Order = st.phase == "live" implies (st.frev <= st.appliedRev and st.appliedRev <= st.known)
  val s5Current = (st.phase == "live" and st.frontier == "cur") implies st.frev == st.appliedRev
  val s5NotAhead = st.frev <= st.wfrev and st.wfrev <= st.tree.length()
  val s5Quiet = (st.phase == "live" and st.remote == "up" and st.writes == "idle"
                 and st.queue.length() == 0 and not(st.backoff) and st.frontier != "pub")
                implies st.frontier == "cur"

  // Law 6: a parked or blocked document waits on content whose key the Hub has not announced, and
  // a read in flight began after the last announcement, so no key arrival is lost. (An unreadable
  // document stays parked through an epoch move: the grant that makes it readable is the next one.)
  val s6Parked = (st.readable and (st.phase == "parked" or (st.phase == "live" and st.remote == "blocked"))) implies
    (st.missing.size() > 0 and st.missing.intersect(st.hubKeys).size() == 0)
  val s6FreshCalls = and {
    st.phase == "hyd" implies st.hubKeys.subseteq(st.hsnap),
    (st.phase == "live" and st.remote == "applying") implies st.hubKeys.subseteq(st.dsnap),
  }
  val s6 = and { s6Parked, s6FreshCalls }

  // Law 7: an evictable machine holds nothing uncommitted.
  val s7 = evictable(st) implies (st.phase != "live" or st.applied.subseteq(treeSet(st.tree)))

  // Law 9: whenever a handle is open, the document is live and no write is in flight, what the
  // subscriber was last told is the document's heads.
  val s9 = (GHOSTS and st.h and st.hasHeard and st.phase == "live" and st.writes == "idle") implies
    st.heard == st.applied

  // The next change's encryption is prepared only after the previous one's key was applied: at most
  // one preparation is unsettled, and it is exactly the write in flight.
  val sKeyOrder = GHOSTS implies (st.unsettled == (if (st.writes == "enc" or st.writes == "com") 1 else 0))

  // Structural: the queue is in submission order.
  val sQueueOrdered = st.queue.indices().forall(i => i == 0 or
    st.queue.nth(i - 1).ids.head() < st.queue.nth(i).ids.head())

  // Law 15 (checkpoint trigger): a document that is live, readable, up to date and holds no write
  // has asked the checkpoint question about the revision it applied, and never about a later one.
  val s15 = and {
    (st.phase == "live" and st.readable and st.remote == "up" and st.writes == "idle") implies
      st.cov == st.appliedRev,
    st.cov <= st.tree.length(),
  }

  // Law 16 (audit trigger): a live document has asked about every keyhive move it saw, and only a
  // live one is rebuilt.
  val s16 = and {
    (st.phase == "live" and not(st.audIn)) implies not(st.aud),
    st.rebuild implies st.phase == "live",
    st.phase == "hyd" implies st.frontier != "pub",
    (st.phase == "cold" and st.readable and st.frontier == "stale") implies (st.aw or st.backoff),
    // a keyhive move is never missed: a live document with no audit out has asked since the last
    GHOSTS implies ((st.phase == "live" and not(st.audIn)) implies st.asked == st.moves),
  }

  val safety = and { noViolation, s1Uncommitted, s5Order, s5Current, s5NotAhead, s5Quiet, s6, s7, s9, sKeyOrder, sQueueOrdered, s15, s16 }

  // ---- fairness and liveness ----

  pure def ofKinds(ks: Set[str]): Set[Event] = EVENTS.filter(e => ks.contains(e.kind))
  action fireFrom(es: Set[Event]): bool = {
    nondet e = es.oneOf()
    fireEvent(e)
  }

  // Failures of the driver's calls do not go on for ever: a retried call is eventually answered.
  temporal failuresStop = eventually(always(lastEvent.res != "fail" and lastEvent.res != "failLanded"))

  // Every answer, delivery and report the environment owes is weakly fair, family by family. The
  // requests (handles, writes, ingests, reads, interest, stop requests), the remote commits and the
  // membership changes are the environment's free choices and carry none.
  temporal fairness = and {
    weakFair(fireFrom(ofKinds(Set("hyd"))), vars),
    weakFair(fireFrom(ofKinds(Set("dec"))), vars),
    weakFair(fireFrom(ofKinds(Set("enc"))), vars),
    weakFair(fireFrom(ofKinds(Set("com"))), vars),
    weakFair(fireFrom(ofKinds(Set("pub"))), vars),
    weakFair(fireFrom(ofKinds(Set("cancel_report"))), vars),
    weakFair(fireFrom(ofKinds(Set("actor"))), vars),
    weakFair(fireFrom(ofKinds(Set("tick"))), vars),
    weakFair(fireFrom(ofKinds(Set("feed"))), vars),
    weakFair(fireFrom(ofKinds(Set("aud_ans"))), vars),
    weakFair(fireFrom(ofKinds(Set("epoch"))), vars),
    weakFair(fireFrom(ofKinds(Set("stop_ans"))), vars),
    failuresStop,
  }

  // Keys of content in the tree eventually arrive (keyhive's pull completes).
  temporal keysArrive = weakFair(fireFrom(ofKinds(Set("key"))), vars)

  // A readable parked or blocked document whose keys have all arrived does not stay so (unless the Hub
  // stopped the machine meanwhile: a document is hydrated afresh by the next one).
  val parkedKeyed = (st.phase == "parked" or (st.phase == "live" and st.remote == "blocked"))
                    and st.missing.subseteq(st.keys) and st.readable and not(st.stopped)
  temporal liveParkWakesHolds = always(parkedKeyed implies eventually(not(parkedKeyed)))
  // Every read is eventually answered, every write too.
  temporal liveReadHolds = always(st.reads implies eventually(not(st.reads)))
  temporal liveWriteHolds = LIDS.forall(t => always(st.owed.contains(t) implies eventually(not(st.owed.contains(t)))))
  // A stop is eventually answered (granted or refused).
  temporal liveStopHolds = always(st.stopReq implies eventually(not(st.stopReq)))

  // Waking a parked document needs only the Hub's epoch moves to be delivered; a stop request
  // needs only the driver's answer.
  temporal fairEpoch = weakFair(fireFrom(ofKinds(Set("epoch"))), vars)
  temporal fairStop = weakFair(fireFrom(ofKinds(Set("stop_ans"))), vars)

  temporal liveParkWakes = fairEpoch implies liveParkWakesHolds
  temporal liveRead = (fairness and keysArrive) implies liveReadHolds
  temporal liveWrite = (fairness and keysArrive) implies liveWriteHolds
  temporal liveStop = fairStop implies liveStopHolds
}

// The conformance graph of parking and waking: a remote change whose key arrives late, a handle
// and an interest, a membership change that revokes and grants readability. No local writes.
module graphPark {
  import document(REMOTES = Set(0),
                  NLOCAL = 0,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = false,
                  ATOMIC_CANCEL = true,
                  STOP_QUEUED = false,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The conformance graph of the write flow: two writes, or a burst of two changes, prepared,
// committed and applied one at a time, with failures and a membership change that makes a commit
// stale. No remote content.
module graphWrite {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = false,
                  ATOMIC_CANCEL = true,
                  STOP_QUEUED = false,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The conformance graph of two writers of one document: a write by each, one machine, an actor
// per writer. A failed commit by one writer asks for another actor for that writer alone (the
// `NewActor` command names it), and the other writer's write is prepared as itself. Nothing else
// moves (no remote content, no membership change, no readability toggle), so the graph is the
// actor flow and the queue's order of writers.
module graphWriters {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 1,
                  WRITERS = 2,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 0,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = false,
                  ATOMIC_CANCEL = true,
                  STOP_QUEUED = false,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The safety configuration of two writers, with the ghosts: two writes by two writers and an
// undecided commit, so every law holds with the writer named on the queue, the write in flight
// and the commands.
module checkWriters {
  import document(REMOTES = Set(0),
                  NLOCAL = 2,
                  BURST = 1,
                  WRITERS = 2,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = true,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The safety configuration, with the ghosts: a remote change, two local ones (a burst of two or
// two writes), a membership change that revokes and grants readability, and an undecided commit.
// (The interest lease is covered by `livePark`, whose safety run is cheap.)
module check {
  import document(REMOTES = Set(0),
                  NLOCAL = 3,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = true,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The liveness configuration of the write flow, with the ghost of the tickets owed.
module liveWrite {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The liveness configuration of parking: one remote change whose key arrives late, a write, an
// interest lease and a membership change that revokes and grants readability.
module livePark {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The conformance graph of a remote change meeting a write: content applied during a write, a
// failed write forgotten and hydrated again (law 9).
module graphMixed {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 0,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = false,
                  ATOMIC_CANCEL = true,
                  STOP_QUEUED = false,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The conformance graph with the driver's reports of cancelled calls and the stop request as steps
// of their own.
module graphCancel {
  import document(REMOTES = Set(0),
                  NLOCAL = 0,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = false,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// An epoch move leaves the read in flight alone.
module mutantNoCancel {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = false,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// An epoch move does not send a parked document back to cold.
module mutantParkedStays {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = false,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// A burst lands only its first change.
module mutantPartialBatch {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = true,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// A stop the machine cannot grant is not refused but waits.
module mutantStopWaits {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = false,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// A hydration does not tell the handles.
module mutantNoHydrateNotify {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = false,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// Remote content applied during a write notifies at once.
module mutantNotifyDuringWrite {
  import document(REMOTES = Set(0),
                  NLOCAL = 1,
                  BURST = 1,
                  WRITERS = 1,
                  QCAP = 1,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = true,
                  INTEREST = true,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = false,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = true).*
}

// The queue is served last in, first out.
module mutantLifo {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = false,
                  READS_WAIT_FOR_WRITE = true).*
}

// Reads are served while a write is in flight.
module mutantReadsDuringWrite {
  import document(REMOTES = Set(),
                  NLOCAL = 2,
                  BURST = 2,
                  WRITERS = 1,
                  QCAP = 2,
                  STALE_MAX = 1,
                  MEMBERS = 1,
                  TOGGLE_READABLE = false,
                  INTEREST = false,
                  FAILS = true,
                  UNDECIDED = false,
                  GHOSTS = true,
                  ATOMIC_CANCEL = false,
                  STOP_QUEUED = true,
                  EPOCH_CANCELS_READ = true,
                  EPOCH_UNPARKS = true,
                  PARTIAL_BATCH = false,
                  STOP_REFUSES = true,
                  HYDRATE_NOTIFIES = true,
                  QUIET_DURING_WRITE = true,
                  FIFO = true,
                  READS_WAIT_FOR_WRITE = false).*
}
