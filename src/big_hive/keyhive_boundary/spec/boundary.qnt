// -*- mode: Bluespec; -*-
//
// The Keyhive boundary machine of `src/big_hive/keyhive_boundary.rs` (and `keyhive_boundary/`)
// together with the environment that drives it: the keyhive call driver, the commit executor
// and the hub. Every input of the Rust machine is a free event of the model; every input is
// followed by `flush`, which the model folds into the same step (`advance`). `README.md`
// has the run instructions, the abstractions and the results.
//
// One edge of the model is `(node, event) -> (commands, node')`: the Rust machine given that
// input and then flushed emits exactly those commands and lands in a state that projects to
// node'. `keyhive_boundary/conformance.rs` replays the whole exported graph against the real
// machine (the same arrangement as `big_automata/replay/spec/server.qnt`).
//
// The machine part of a state (what the Rust machine holds):
//   trapped, docs (none/loading/loaded), evictWanted, enc (one request slot per concurrent
//   encryption: free, held, encrypting, prepared, applyWanted, applying; lost), dec (one
//   decryption slot), queued (locked operations waiting) and act (the locked operation in
//   flight and its phase).
// The environment part (what the driver, the store and the hub hold, which decides which
// answers are possible): epoch (the store's per-document key epoch), ep (the epoch a
// prepared encryption carries), landed (its plan's commit landed), stale (a locked operation
// committed since it was prepared, so keyhive refuses to apply it), left (the locked
// operations the environment may still ask for), pendBump (the documents the operation in
// flight moves the epoch of, when it commits).
//
// Left out (see README.md): peers, Eligible/Notify (laws 4), the prekey floor and refill
// (laws 6, 8), the clock. Contention never reaches the machine.
module boundary {
  // Documents, concurrent encryption request slots (a slot is reused after its token ends),
  // and how many locked operations the environment may ask for in all. The epoch of a document
  // moves only when a locked operation commits, so it never passes MAX_LOCKED.
  const DOCS: Set[int]
  const SLOTS: Set[int]
  const MAX_LOCKED: int
  // Whether there is a decryption slot. It stands for any read of a loaded document that changes
  // none of keyhive: a decryption or an epoch-key read (`Command::EpochKey`), which the machine
  // treats alike, so `conformance.rs` replays the slot's events as either.
  const DECRYPT: bool
  // Whether the commit executor refuses a plan whose epoch has moved. false is a mutant that
  // shows `s2NoStaleLand` is sensitive to it.
  const EXECUTOR_CHECKS_EPOCH: bool
  // Whether keyhive refuses to apply a preparation after a locked operation committed since.
  // false is a mutant that shows `s2NoStaleApply` is sensitive to it.
  const APPLY_REFUSES_STALE: bool
  // Whether the ghost variables (`dirty`, `s2Land`, `s2Apply`) are tracked. The conformance
  // graph leaves them out: they are not state of the Rust machine.
  const GHOSTS: bool
  // Whether a queued locked operation stops new shared work from starting, as `advance` does
  // (`exclusive_pending`). false is a mutant that shows `liveLockedStarts` (L2) is sensitive to
  // it: a stream of encryptions then starves the locked operation.
  const QUEUED_BLOCKS_SHARED: bool
  // Whether a landed rotation makes the key derivable again. false is a mutant: every encryption
  // then rotates, and encryptions of one document prepared together make each other stale for
  // ever (`liveStalesStop`).
  const ROTATION_CLEARS: bool
  // 0, or the modulus the epochs wrap at. Only the `mutantRotationNeverClears` mutant sets it, so
  // that its endless rotations stay a finite graph (equality of epochs is all the model reads).
  const EPOCH_WRAP: int
  // Whether an encryption waits for the applies of its document (law 10). false is a mutant that
  // shows `s6EncryptAfterApply` is sensitive to it.
  const ENCRYPT_WAITS_APPLY: bool
  // Whether there is a serve slot: a peer round's read of our keyhive, a shared-lock call that names
  // no document (law 3, law 11).
  const SERVE: bool
  // Whether a queued or running locked operation holds a serve back. false is a mutant that shows
  // `s3NoCallDuringLocked` is sensitive to it.
  const SERVE_WAITS_LOCK: bool
  // Whether locked operations may be a peer's contact card (law 12). The model has one session,
  // open from the start; the machine holds its card (`has_card`) once a card operation commits.
  const CARD: bool
  // Whether the card is recorded when its operation commits. false is a mutant that records it
  // when the run ends, so a refused commit leaves a card the store does not hold, which
  // `s7CardOnlyCommitted` catches.
  const CARD_ON_COMMIT: bool
  // Whether locked operations may found a document (law 13): the operation names the document, and
  // once it commits the document is loaded in the keyhive instance.
  const FOUND: bool
  // Whether the machine holds the founded document loaded once the founding commits. false is a
  // mutant that shows `s8FoundedLoaded` is sensitive to it.
  const FOUND_LOADS: bool

  pure def moved(e: int): int = if (EPOCH_WRAP > 0) (e + 1) % EPOCH_WRAP else e + 1

  type Tok = { phase: str, doc: int, lost: bool }
  type Dec = { phase: str, doc: int }
  type Event = {
    kind: str,
    slot: int,
    doc: int,
    res: str,
    ok: bool,
    hyd: Set[int],
    bump: Set[int],
  }
  type Cmd = { kind: str, slot: int, doc: int, epoch: int, arg: str }

  type M = {
    trapped: bool,
    docs: int -> str,
    evictWanted: Set[int],
    enc: int -> Tok,
    dec: Dec,
    // The serve slot: free, held (asked for, not issued) or out.
    srv: str,
    queued: int,
    // The queued operation is a contact card; the operation in flight is one; the session's
    // card is held.
    qcard: bool,
    acard: bool,
    card: bool,
    // The document the queued, and the running, operation founds (-1: it founds none).
    qf: int,
    af: int,
    act: str,
  }
  type Env = {
    epoch: int -> int,
    ep: int -> int,
    landed: int -> bool,
    stale: int -> bool,
    // The documents whose key the machine cannot derive: a committed membership operation sets
    // it (for the documents it moves the epoch of), a landed rotation clears it. An encryption
    // answered while it is set carries a rotation (`rot`), and a landed rotation moves its
    // document's epoch (BeeKEM rotates on write only when the member cannot derive the root
    // secret; keyhive_sqlite bumps the epoch on every CGKA op).
    underiv: Set[int],
    rot: int -> bool,
    // Ghost: the last step was a plan reported not applied because its epoch had moved.
    lastStale: bool,
    left: int,
    pendBump: Set[int],
    dirty: Set[int],
    s2Land: bool,
    s2Apply: bool,
    // Ghost: a card operation committed (the store holds the card).
    cardLanded: bool,
  }
  type R = { m: M, env: Env, cmds: Set[Cmd] }

  pure val FREE_TOK: Tok = { phase: "free", doc: 0, lost: false }
  pure val FREE_DEC: Dec = { phase: "free", doc: 0 }
  pure val NO_CMD: Cmd = { kind: "", slot: 0, doc: 0, epoch: 0, arg: "" }
  pure val NO_EVENT: Event =
    { kind: "init", slot: 0, doc: 0, res: "", ok: false, hyd: Set(), bump: Set() }

  pure def cmd(kind: str): Cmd = { ...NO_CMD, kind: kind }
  pure def cmdSlot(kind: str, slot: int): Cmd = { ...NO_CMD, kind: kind, slot: slot }
  pure def cmdDoc(kind: str, doc: int): Cmd = { ...NO_CMD, kind: kind, doc: doc }

  pure def initM: M = {
    trapped: false,
    docs: DOCS.mapBy(_ => "none"),
    evictWanted: Set(),
    enc: SLOTS.mapBy(_ => FREE_TOK),
    dec: FREE_DEC,
    srv: "free",
    queued: 0,
    qcard: false,
    acard: false,
    card: false,
    qf: -1,
    af: -1,
    act: "none",
  }
  pure def initEnv: Env = {
    epoch: DOCS.mapBy(_ => 0),
    ep: SLOTS.mapBy(_ => 0),
    landed: SLOTS.mapBy(_ => false),
    stale: SLOTS.mapBy(_ => false),
    left: MAX_LOCKED,
    pendBump: Set(),
    underiv: Set(),
    rot: SLOTS.mapBy(_ => false),
    lastStale: false,
    dirty: Set(),
    s2Land: false,
    s2Apply: false,
    cardLanded: false,
  }

  // ---- the machine's policy: `policy.rs` ----

  // How many calls hold the shared lock: encryptions and applies out, a decryption out, a
  // hydration out. A prepared encryption waiting for its commit is not one.
  pure def shared(m: M): int =
    SLOTS.filter(r => m.enc.get(r).phase == "encrypting" or m.enc.get(r).phase == "applying").size()
      + (if (m.dec.phase == "out") 1 else 0)
      + (if (m.srv == "out") 1 else 0)
      + DOCS.filter(d => m.docs.get(d) == "loading").size()

  // Law 10: a preparation of the document is settled as applied and its apply has not ended
  // (`awaiting_apply`): it waits for the lock to be free, or `ApplyEncrypt` is out.
  pure def awaitingApply(m: M, d: int): bool =
    SLOTS.exists(r => m.enc.get(r).doc == d
      and (m.enc.get(r).phase == "applyWanted" or m.enc.get(r).phase == "applying"))

  // Something that is not lost and refers to the document: a token of it, or a decryption out.
  pure def busy(m: M, d: int): bool =
    SLOTS.exists(r => {
      val t = m.enc.get(r)
      t.doc == d and not(t.lost)
        and (t.phase == "encrypting" or t.phase == "prepared"
          or t.phase == "applyWanted" or t.phase == "applying")
    }) or (m.dec.phase == "out" and m.dec.doc == d)

  // `evict_idle`: evict the documents the hub said moved when nothing refers to them; a loading
  // one is evicted when its hydration ends.
  pure def evictIdle(m: M): (M, Set[Cmd]) = {
    val evicted = m.evictWanted.filter(d => m.docs.get(d) == "loaded" and not(busy(m, d)))
    val kept = m.evictWanted.filter(d =>
      m.docs.get(d) == "loading" or (m.docs.get(d) == "loaded" and busy(m, d)))
    ({ ...m, evictWanted: kept,
        docs: DOCS.mapBy(d => if (evicted.contains(d)) "none" else m.docs.get(d)) },
     evicted.map(d => cmdDoc("Evict", d)))
  }

  // The document is loaded and not about to be evicted.
  pure def ready(m: M, d: int): bool =
    m.docs.get(d) == "loaded" and not(m.evictWanted.contains(d))

  // `issue_shared`: apply what is settled as applied, then hydrate what the held requests
  // need and issue those whose document is loaded and not about to be evicted.
  pure def issueShared(m: M): (M, Set[Cmd]) = {
    val applies = SLOTS.filter(r => m.enc.get(r).phase == "applyWanted")
    val encIssued = SLOTS.filter(r => m.enc.get(r).phase == "held" and ready(m, m.enc.get(r).doc)
      and not(ENCRYPT_WAITS_APPLY and awaitingApply(m, m.enc.get(r).doc)))
    val decIssued = m.dec.phase == "held" and ready(m, m.dec.doc)
    val heldDocs = SLOTS.filter(r => m.enc.get(r).phase == "held").map(r => m.enc.get(r).doc)
      .union(if (m.dec.phase == "held") Set(m.dec.doc) else Set())
    val hydrating = heldDocs.filter(d => m.docs.get(d) == "none")
    val enc2 = SLOTS.mapBy(r => {
      val t = m.enc.get(r)
      if (applies.contains(r)) { ...t, phase: "applying" }
      else if (encIssued.contains(r)) { ...t, phase: "encrypting" }
      else t
    })
    ({ ...m,
       enc: enc2,
       dec: if (decIssued) { ...m.dec, phase: "out" } else m.dec,
       docs: DOCS.mapBy(d => if (hydrating.contains(d)) "loading" else m.docs.get(d)) },
     applies.map(r => cmdSlot("ApplyEncrypt", r))
       .union(encIssued.map(r => { ...cmdSlot("Encrypt", r), doc: m.enc.get(r).doc }))
       .union(if (decIssued) Set(cmdDoc("Decrypt", m.dec.doc)) else Set())
       .union(hydrating.map(d => cmdDoc("Hydrate", d))))
  }

  // `advance`, run by every `flush`.
  pure def advance(m0: M): (M, Set[Cmd]) = {
    val e = if (m0.act == "none") evictIdle(m0) else (m0, Set())
    val m1 = e._1
    val exclusivePending = m1.act != "none" or (QUEUED_BLOCKS_SHARED and m1.queued > 0)
    val i = if (not(exclusivePending)) issueShared(m1) else (m1, Set())
    // `issue_serving`: a held serve goes out, naming no document, unless a locked operation is queued
    // or running.
    val srvIssued = i._1.srv == "held" and (not(exclusivePending) or not(SERVE_WAITS_LOCK))
    val m2 = { ...i._1, srv: if (srvIssued) "out" else i._1.srv }
    val startsLocked = m2.act == "none" and m2.queued > 0 and shared(m2) == 0
    val m3 = if (startsLocked) { ...m2, act: "locking", queued: m2.queued - 1,
                                  qcard: false, acard: m2.qcard, qf: -1, af: m2.qf } else m2
    (m3, e._2.union(i._2).union(if (srvIssued) Set(cmd("Serve")) else Set())
          .union(if (startsLocked) Set(cmd("AcquireLock")) else Set()))
  }

  // A trap clears what was pending, leaves a machine that emits nothing and ignores every
  // input, and resets everything else: a trapped state is one node.
  pure def trapped(step: str): R =
    { m: { ...initM, trapped: true }, env: initEnv,
      cmds: Set({ ...cmd("Trap"), arg: step }) }

  pure def freeSlot(m: M, env: Env, r: int): (M, Env) =
    ({ ...m, enc: m.enc.set(r, FREE_TOK) },
     { ...env, ep: env.ep.set(r, 0), landed: env.landed.set(r, false),
       stale: env.stale.set(r, false), rot: env.rot.set(r, false) })

  // `roll_back`: a failure after keyhive may have changed its memory.
  pure def rollBack(m: M, env: Env): R =
    { m: { ...m, act: "rollingBack" }, env: { ...env, pendBump: Set() },
      cmds: Set(cmd("Rollback")) }

  // ---- the environment's choices ----

  pure val ANSWERS = Set("done", "refused", "fail")

  pure def event(kind: str): Event = { ...NO_EVENT, kind: kind }

  pure val EVENTS: Set[Event] =
    SLOTS.map(r => DOCS.map(d => { ...event("req_enc"), slot: r, doc: d })).flatten()
      .union(if (DECRYPT) DOCS.map(d => { ...event("req_dec"), doc: d }) else Set())
      .union(Set(event("req_locked")))
      .union(if (CARD) Set(event("req_card")) else Set())
      .union(if (FOUND) DOCS.map(d => { ...event("req_found"), doc: d }) else Set())
      .union(DOCS.map(d => Set("done", "fail").map(x => { ...event("hydrate"), doc: d, res: x })).flatten())
      .union(SLOTS.map(r => ANSWERS.map(x => { ...event("encrypt"), slot: r, res: x })).flatten())
      .union(if (DECRYPT) ANSWERS.map(x => { ...event("decrypt"), res: x }) else Set())
      .union(if (SERVE) Set(event("req_srv")) else Set())
      .union(if (SERVE) ANSWERS.map(x => { ...event("srv"), res: x }) else Set())
      .union(SLOTS.map(r => ANSWERS.map(x => { ...event("apply"), slot: r, res: x })).flatten())
      .union(Set(event("lock")))
      .union(Set("done", "fail").map(x => { ...event("begin"), res: x }))
      .union(DOCS.powerset().map(h => DOCS.powerset().map(b =>
        { ...event("run"), res: "done", hyd: h, bump: b })).flatten())
      .union(Set("refused", "fail").map(x => { ...event("run"), res: x }))
      .union(ANSWERS.map(x => { ...event("commit"), res: x }))
      .union(Set("done", "fail").map(x => { ...event("rollback"), res: x }))
      .union(Set("done", "fail").map(x => { ...event("reopen"), res: x }))
      .union(Set(event("lost")))
      .union(SLOTS.map(r => { ...event("land"), slot: r }))
      .union(SLOTS.map(r => Set(true, false).map(x => { ...event("settle"), slot: r, ok: x })).flatten())
      .union(DOCS.map(d => { ...event("evict"), doc: d }))

  // Whether the machine does not run an operation at the moment: an answer to a call that is
  // not out is not an event (the Rust machine panics on one), and a trapped machine takes no
  // answers and only ignores requests.
  pure def isEnabled(m: M, env: Env, e: Event): bool =
    if (m.trapped) {
      e.kind == "req_enc" or e.kind == "req_dec" or e.kind == "req_srv" or e.kind == "req_locked"
        or e.kind == "req_card" or e.kind == "req_found"
    } else if (e.kind == "req_enc") { m.enc.get(e.slot).phase == "free" }
    else if (e.kind == "req_dec") { m.dec.phase == "free" }
    else if (e.kind == "req_srv") { m.srv == "free" }
    else if (e.kind == "req_locked") { env.left > 0 and m.queued == 0 }
    else if (e.kind == "req_card") { env.left > 0 and m.queued == 0 }
    else if (e.kind == "req_found") { env.left > 0 and m.queued == 0 }
    else if (e.kind == "hydrate") { m.docs.get(e.doc) == "loading" }
    else if (e.kind == "encrypt") { m.enc.get(e.slot).phase == "encrypting" }
    else if (e.kind == "decrypt") { m.dec.phase == "out" }
    else if (e.kind == "srv") { m.srv == "out" }
    else if (e.kind == "apply") {
      m.enc.get(e.slot).phase == "applying"
        and (e.res != "done" or not(APPLY_REFUSES_STALE) or not(env.stale.get(e.slot)))
    }
    else if (e.kind == "lock") { m.act == "locking" }
    else if (e.kind == "begin") { m.act == "beginning" }
    else if (e.kind == "run") { m.act == "running" }
    else if (e.kind == "commit") { m.act == "committing" }
    else if (e.kind == "rollback") { m.act == "rollingBack" }
    else if (e.kind == "reopen") { m.act == "reopening" }
    // `instance_lost`: the instance was replaced by another machine's failed locked operation, or
    // closed because it was idle. The driver does that only when no keyhive call of this machine is
    // out, and a locked operation of this machine may be waiting for the lock but has not begun.
    else if (e.kind == "lost") { (m.act == "none" or m.act == "locking") and shared(m) == 0 }
    else if (e.kind == "land") {
      // The commit executor: refused when the epoch moved, and no plan lands while a locked
      // operation holds the write transaction (a commit waits for it).
      val t = m.enc.get(e.slot)
      t.phase == "prepared" and not(env.landed.get(e.slot))
        and (not(EXECUTOR_CHECKS_EPOCH) or env.epoch.get(t.doc) == env.ep.get(e.slot))
        and m.act != "running" and m.act != "committing" and m.act != "rollingBack"
    }
    else if (e.kind == "settle") {
      // Reported as applied exactly when the commit landed.
      m.enc.get(e.slot).phase == "prepared" and e.ok == env.landed.get(e.slot)
    }
    else if (e.kind == "evict") {
      // The hub tells the machine of every document it moved; the machine ignores an unloaded
      // one, and a repeat changes nothing.
      m.docs.get(e.doc) != "none" and not(m.evictWanted.contains(e.doc))
    }
    else false

  // One input of the Rust machine and its flush. The results are the machine, the environment
  // and the commands emitted.
  pure def step(m: M, env: Env, e: Event): R = {
    val k = e.kind
    if (m.trapped) {
      { m: m, env: env, cmds: Set() }
    } else if (k == "req_enc") {
      val m1 = { ...m, enc: m.enc.set(e.slot, { phase: "held", doc: e.doc, lost: false }) }
      val a = advance(m1)
      { m: a._1, env: env, cmds: a._2 }
    } else if (k == "req_dec") {
      val a = advance({ ...m, dec: { phase: "held", doc: e.doc } })
      { m: a._1, env: env, cmds: a._2 }
    } else if (k == "req_srv") {
      val a = advance({ ...m, srv: "held" })
      { m: a._1, env: env, cmds: a._2 }
    } else if (k == "req_found") {
      val a = advance({ ...m, queued: m.queued + 1, qf: e.doc })
      { m: a._1, env: { ...env, left: env.left - 1 }, cmds: a._2 }
    } else if (k == "req_card") {
      val a = advance({ ...m, queued: m.queued + 1, qcard: true })
      { m: a._1, env: { ...env, left: env.left - 1 }, cmds: a._2 }
    } else if (k == "req_locked") {
      val a = advance({ ...m, queued: m.queued + 1 })
      { m: a._1, env: { ...env, left: env.left - 1 }, cmds: a._2 }
    } else if (k == "hydrate") {
      if (e.res == "fail") trapped("Hydrate")
      else {
        val moved = m.evictWanted.contains(e.doc)
        // It read rows another process has moved since: start over.
        val m1 = { ...m, docs: m.docs.set(e.doc, if (moved) "none" else "loaded"),
                   evictWanted: m.evictWanted.exclude(Set(e.doc)) }
        val a = advance(m1)
        { m: a._1, env: env, cmds: a._2.union(if (moved) Set(cmdDoc("Evict", e.doc)) else Set()) }
      }
    } else if (k == "encrypt") {
      val t = m.enc.get(e.slot)
      if (e.res == "fail") trapped("Encrypt")
      else if (e.res == "refused") {
        val f = freeSlot(m, env, e.slot)
        val a = advance(f._1)
        { m: a._1, env: f._2,
          cmds: a._2.union(Set({ ...cmdSlot("Encrypted", e.slot), arg: "failed" })) }
      } else {
        val m1 = { ...m, enc: m.enc.set(e.slot, { ...t, phase: "prepared" }) }
        val a = advance(m1)
        val ep = env.epoch.get(t.doc)
        { m: a._1, env: { ...env, ep: env.ep.set(e.slot, ep),
                       rot: env.rot.set(e.slot, env.underiv.contains(t.doc)) },
          cmds: a._2.union(Set({ ...cmdSlot("Encrypted", e.slot), epoch: ep, arg: "done" })) }
      }
    } else if (k == "decrypt") {
      if (e.res == "fail") trapped("Decrypt")
      else {
        val a = advance({ ...m, dec: FREE_DEC })
        { m: a._1, env: env,
          cmds: a._2.union(Set({ ...cmd("Decrypted"), arg: if (e.res == "done") "done" else "failed" })) }
      }
    } else if (k == "srv") {
      if (e.res == "fail") trapped("Serve")
      else {
        val a = advance({ ...m, srv: "free" })
        { m: a._1, env: env,
          cmds: a._2.union(Set({ ...cmd("Served"), arg: if (e.res == "done") "done" else "failed" })) }
      }
    } else if (k == "apply") {
      if (e.res == "fail") trapped("Apply")
      else {
        val t = m.enc.get(e.slot)
        val f = freeSlot(m, env, e.slot)
        val refusedLoaded = e.res == "refused" and m.docs.get(t.doc) != "none"
        // The preparation is stale: keyhive's memory of the document is, so reload it.
        val m1 = { ...f._1,
                   evictWanted: if (refusedLoaded) f._1.evictWanted.union(Set(t.doc))
                                else f._1.evictWanted }
        val a = advance(m1)
        { m: a._1,
          env: { ...f._2,
                 dirty: if (GHOSTS and refusedLoaded) f._2.dirty.union(Set(t.doc)) else f._2.dirty,
                 s2Apply: env.s2Apply or (GHOSTS and e.res == "done" and env.stale.get(e.slot)) },
          cmds: a._2 }
      }
    } else if (k == "lock") {
      { m: { ...m, act: "beginning" }, env: env, cmds: Set(cmd("Begin")) }
    } else if (k == "begin") {
      if (e.res == "fail") trapped("Begin")
      else { m: { ...m, act: "running" }, env: env, cmds: Set(cmd("Run")) }
    } else if (k == "run") {
      if (e.res == "fail") trapped("Run")
      else if (e.res == "refused") rollBack(m, env)
      else {
        { m: { ...m, act: "committing",
               card: m.card or (m.acard and not(CARD_ON_COMMIT)),
               docs: DOCS.mapBy(d =>
                 if (e.hyd.contains(d) or (FOUND_LOADS and m.af == d)) "loaded" else m.docs.get(d)) },
          env: { ...env, pendBump: e.bump }, cmds: Set(cmd("Commit")) }
      }
    } else if (k == "commit") {
      if (e.res == "fail") trapped("Commit")
      else if (e.res == "refused") rollBack(m, env)
      else {
        val a = advance({ ...m, act: "none", acard: false, af: -1, card: m.card or m.acard })
        { m: a._1,
          env: { ...env,
                 cardLanded: env.cardLanded or (GHOSTS and m.acard),
                 epoch: DOCS.mapBy(d => if (env.pendBump.contains(d)) moved(env.epoch.get(d)) else env.epoch.get(d)),
                 pendBump: Set(),
                 underiv: env.underiv.union(env.pendBump),
                 // keyhive ran a locked operation since each preparation not yet applied.
                 stale: SLOTS.mapBy(r =>
                   env.stale.get(r)
                     or m.enc.get(r).phase == "prepared" or m.enc.get(r).phase == "applyWanted") },
          cmds: a._2.union(Set(cmd("ReleaseLock"),
            if (m.af >= 0) { ...cmdDoc("Reply", m.af), arg: "found" }
            else { ...cmd("Reply"), arg: "ok" })) }
      }
    } else if (k == "rollback") {
      if (e.res == "fail") trapped("Rollback")
      else { m: { ...m, act: "reopening" }, env: env, cmds: Set(cmd("Reopen")) }
    } else if (k == "reopen") {
      if (e.res == "fail") trapped("Reopen")
      else {
        // The new instance holds nothing: preparations made on the old one are lost, and
        // settled ones waiting to be applied are dropped (their events are durable).
        val applyWanted = SLOTS.filter(r => m.enc.get(r).phase == "applyWanted")
        val enc1 = SLOTS.mapBy(r => {
          val t = m.enc.get(r)
          if (t.phase == "prepared") { ...t, lost: true }
          else if (t.phase == "applyWanted") FREE_TOK
          else t
        })
        val a = advance({ ...m, act: "none", acard: false, af: -1, enc: enc1, docs: DOCS.mapBy(_ => "none"),
                          evictWanted: Set() })
        { m: a._1,
          env: { ...env,
                 ep: SLOTS.mapBy(r => if (applyWanted.contains(r)) 0 else env.ep.get(r)),
                 landed: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.landed.get(r)),
                 stale: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.stale.get(r)),
                 rot: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.rot.get(r)) },
          cmds: a._2.union(Set(cmd("ReleaseLock"), { ...cmd("Reply"), arg: "refused" })) }
      }
    } else if (k == "lost") {
      // What a reopen does to the machine's memory of the instance, with no operation ending:
      // the preparations made on the old instance are lost, settled ones waiting to be applied
      // are dropped (their events are durable), and no document is loaded.
      val applyWanted = SLOTS.filter(r => m.enc.get(r).phase == "applyWanted")
      val enc1 = SLOTS.mapBy(r => {
        val t = m.enc.get(r)
        if (t.phase == "prepared") { ...t, lost: true }
        else if (t.phase == "applyWanted") FREE_TOK
        else t
      })
      val a = advance({ ...m, enc: enc1, docs: DOCS.mapBy(_ => "none"), evictWanted: Set() })
      { m: a._1,
        env: { ...env,
               ep: SLOTS.mapBy(r => if (applyWanted.contains(r)) 0 else env.ep.get(r)),
               landed: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.landed.get(r)),
               stale: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.stale.get(r)),
               rot: SLOTS.mapBy(r => if (applyWanted.contains(r)) false else env.rot.get(r)) },
        cmds: a._2 }
    } else if (k == "land") {
      val t = m.enc.get(e.slot)
      { m: m,
        env: { ...env, landed: env.landed.set(e.slot, true),
               // A landed rotation moves the epoch and, unless the mutant, makes the key derivable.
               epoch: DOCS.mapBy(d =>
                 if (env.rot.get(e.slot) and d == t.doc) moved(env.epoch.get(d)) else env.epoch.get(d)),
               underiv: if (env.rot.get(e.slot) and ROTATION_CLEARS) env.underiv.exclude(Set(t.doc))
                        else env.underiv,
               s2Land: env.s2Land or (GHOSTS and env.epoch.get(t.doc) != env.ep.get(e.slot)) },
        cmds: Set() }
    } else if (k == "settle") {
      val t = m.enc.get(e.slot)
      if (t.lost) {
        // The instance it was prepared on is gone: nothing to apply, or to drop.
        val f = freeSlot(m, env, e.slot)
        val a = advance(f._1)
        { m: a._1, env: f._2, cmds: a._2 }
      } else if (e.ok) {
        val a = advance({ ...m, enc: m.enc.set(e.slot, { ...t, phase: "applyWanted" }) })
        { m: a._1, env: env, cmds: a._2 }
      } else {
        // A dropped preparation that carried CGKA operations (`rot`) leaves keyhive's memory
        // possibly behind the rows (the machine cannot tell a commit that did not land from one
        // whose answer was lost: law 14), so its document is read again. The model's commits
        // are never lost, so here the reload is the conservative one.
        val f = freeSlot(m, env, e.slot)
        val reload = env.rot.get(e.slot) and m.docs.get(t.doc) != "none"
        val m1 = { ...f._1,
                   evictWanted: if (reload) f._1.evictWanted.union(Set(t.doc))
                                else f._1.evictWanted }
        val a = advance(m1)
        { m: a._1,
          env: { ...f._2,
                 dirty: if (GHOSTS and reload) f._2.dirty.union(Set(t.doc)) else f._2.dirty },
          cmds: a._2.union(Set(cmdSlot("DropEncrypt", e.slot))) }
      }
    } else {
      // evict
      val a = advance({ ...m, evictWanted: m.evictWanted.union(Set(e.doc)) })
      { m: a._1, env: env, cmds: a._2 }
    }
  }

  // ---- the transition system ----

  var mach: M
  var envr: Env
  var lastEvent: Event
  var lastCmds: Set[Cmd]

  val vars = (mach, envr, lastEvent, lastCmds)

  action init = all {
    mach' = initM,
    envr' = initEnv,
    lastEvent' = NO_EVENT,
    lastCmds' = Set(),
  }

  // The result of firing `e`, with the dirty ghost cleared for every document that left the
  // instance (evicted, or the instance reopened or trapped).
  action fire(e: Event): bool = {
    val r = step(mach, envr, e)
    all {
      isEnabled(mach, envr, e),
      mach' = r.m,
      envr' = { ...r.env,
               lastStale: GHOSTS and e.kind == "settle" and not(e.ok) and not(mach.trapped)
                 and envr.epoch.get(mach.enc.get(e.slot).doc) != envr.ep.get(e.slot),
               dirty: r.env.dirty.filter(d =>
        e.kind != "reopen" and e.kind != "lost" and r.m.docs.get(d) != "none" and not(r.cmds.exists(c => c.kind == "Evict" and c.doc == d))) },
      lastEvent' = e,
      lastCmds' = r.cmds,
    }
  }

  action fireFrom(es: Set[Event]): bool = {
    nondet e = es.oneOf()
    fire(e)
  }

  // Clears the `lastStale` ghost, so a run that ends quiet does not end with it set. It changes
  // nothing the machine or the graph see.
  action clearStale = all {
    envr.lastStale,
    mach' = mach,
    envr' = { ...envr, lastStale: false },
    lastEvent' = lastEvent,
    lastCmds' = lastCmds,
  }

  action anyStep = any { fireFrom(EVENTS), clearStale }

  // ---- laws ----

  // S1: nothing is applied unless its commit landed. A token waits to apply or applies only
  // when its plan's commit landed and it is not lost to a reopen, and a dropped one is only
  // dropped.
  val s1AppliedOnlyLanded = SLOTS.forall(r => {
    val t = mach.enc.get(r)
    (t.phase == "applyWanted" or t.phase == "applying") implies (envr.landed.get(r) and not(t.lost))
  })
  val s1ApplyCommands = lastCmds.forall(c =>
    c.kind == "ApplyEncrypt" implies (envr.landed.get(c.slot) and not(mach.enc.get(c.slot).lost)))
  val s1DropOnlyUnlanded = lastCmds.forall(c =>
    c.kind == "DropEncrypt" implies not(envr.landed.get(c.slot)))
  val s1 = and { s1AppliedOnlyLanded, s1ApplyCommands, s1DropOnlyUnlanded }

  // S2: a key prepared before a locked operation that moves the epoch never lands after it
  // (the commit executor refuses it), an apply after an intervening locked operation never
  // succeeds (keyhive refuses it), and the machine answers a refused apply by evicting the
  // document. A dropped preparation that carried a rotation has its document read again too (law
  // 14: its commit may have landed), which the same `dirty` ghost tracks.
  val s2NoStaleLand = not(envr.s2Land)
  val s2NoStaleApply = not(envr.s2Apply)
  val s2RefusedApplyEvicts = envr.dirty.forall(d => mach.docs.get(d) == "none" or mach.evictWanted.contains(d))
  // The epoch an encryption reports is the epoch it was made under, and no token carries one
  // from the future.
  val s2EpochNotAhead = SLOTS.forall(r =>
    mach.enc.get(r).phase == "prepared" implies envr.ep.get(r) <= envr.epoch.get(mach.enc.get(r).doc))
  val s2 = and { s2NoStaleLand, s2NoStaleApply, s2RefusedApplyEvicts, s2EpochNotAhead }

  // S3: no keyhive call runs while a locked operation is in flight (from the moment it
  // starts), a locked operation starts only with no call in flight, and the machine issues
  // no call while one waits.
  val s3NoCallDuringLocked = mach.act != "none" implies shared(mach) == 0
  val s3LockStartsIdle = lastCmds.forall(c => c.kind == "AcquireLock" implies shared(mach) == 0)
  val s3NoCallWhileQueued = lastCmds.forall(c =>
    (c.kind == "Hydrate" or c.kind == "Encrypt" or c.kind == "Decrypt" or c.kind == "Serve"
      or c.kind == "ApplyEncrypt")
      implies (mach.act == "none" and mach.queued == 0))
  // Locked operations run one at a time, in a phase their commands name.
  val s3 = and { s3NoCallDuringLocked, s3LockStartsIdle, s3NoCallWhileQueued }

  // S6 (law 10): an encryption is not issued for a document while a preparation of it waits to be
  // applied or its apply is out. Read after the edge: an apply issued by the same flush is out.
  val s6EncryptAfterApply = lastCmds.forall(c =>
    c.kind == "Encrypt" implies not(awaitingApply(mach, c.doc)))
  val s6 = s6EncryptAfterApply

  // S4 (state part): a token is exactly one of the phases, only a prepared one is ever lost,
  // and a token is settled once: it is `prepared` until it is settled and never again after
  // (a settled one is `applyWanted`, `applying` or gone).
  val s4TokensWellFormed = SLOTS.forall(r => {
    val t = mach.enc.get(r)
    and {
      t.lost implies t.phase == "prepared",
      (t.phase == "free") implies (t == FREE_TOK and not(envr.landed.get(r)) and envr.ep.get(r) == 0
                                   and not(envr.rot.get(r))
                                   and not(envr.stale.get(r))),
      // an encryption carries an epoch only once it is answered
      (t.phase == "held" or t.phase == "encrypting") implies not(envr.landed.get(r)),
    }
  })
  val s4 = s4TokensWellFormed

  // S5: after a trap nothing further runs: the machine only ever emits the trap itself, and
  // the machine is as the trap left it.
  val s5AfterTrap = mach.trapped implies
    and {
      lastCmds.forall(c => c.kind == "Trap"),
      mach == { ...initM, trapped: true },
    }
  val s5 = s5AfterTrap
  temporal s5Forever = always(mach.trapped implies always(mach.trapped))

  // S7 (law 12): the session's card is held only if a card operation committed (ghost
  // `cardLanded`).
  val s7CardOnlyCommitted = not(GHOSTS) or (mach.card implies envr.cardLanded)
  val s7 = s7CardOnlyCommitted

  // S8 (law 13): when a founding is answered, its document is loaded (or the same flush evicts it,
  // a hub move that was already wanted).
  val s8FoundedLoaded = lastCmds.forall(c =>
    (c.kind == "Reply" and c.arg == "found") implies
      (mach.docs.get(c.doc) == "loaded" or lastCmds.exists(e => e.kind == "Evict" and e.doc == c.doc)))
  val s8 = s8FoundedLoaded

  // Safety, all of the above.
  val safety = and { s1, s2, s3, s4, s5, s6, s7, s8 }

  // ---- fairness and liveness ----

  // Each environment step that answers something in flight or moves a preparation on is
  // weakly fair, family by family. Requests, hub evictions and the locked operation requests
  // are the environment's free choices and carry no fairness.
  pure def ofKinds(ks: Set[str]): Set[Event] = EVENTS.filter(e => ks.contains(e.kind))

  def families: Set[Set[Event]] = {
    SLOTS.map(r => EVENTS.filter(e =>
      e.slot == r and (e.kind == "encrypt" or e.kind == "apply" or e.kind == "land"
                       or e.kind == "settle")))
      .union(DOCS.map(d => EVENTS.filter(e => e.kind == "hydrate" and e.doc == d)))
      .union(Set(ofKinds(Set("decrypt"))))
      .union(Set(ofKinds(Set("srv"))))
      .union(Set(ofKinds(Set("lock", "begin", "run", "commit", "rollback", "reopen"))))
  }
  // The hub eventually stops evicting. Without this the hub can evict a document each time it
  // finishes loading and no request for it is ever answered (`liveEncrypt` and `liveDecrypt`
  // fail with that lasso: README.md). A hub evicts only when another process moved the
  // document, so a finite number of times, which the replay model's budgets also assume.
  temporal hubSettles = eventually(always(lastEvent.kind != "evict"))
  // The instance is lost finitely often: a closed idle instance is closed once it has been idle,
  // and a sibling's failed operation is a failure, which the model's budget of locked operations
  // bounds. Without this an instance lost after every hydration answers no request.
  temporal lostSettles = eventually(always(lastEvent.kind != "lost"))

  temporal fairness = and {
    families.forall(es => weakFair(fireFrom(es), vars)),
    weakFair(clearStale, vars),
    hubSettles,
    lostSettles,
  }

  // L1: every request is eventually answered, or the boundary is trapped. An encryption is
  // answered by `Encrypted`, a decryption by `Decrypted`, a locked operation by `Reply`.
  temporal liveEncryptHolds = SLOTS.forall(r =>
    always((mach.enc.get(r).phase == "held" or mach.enc.get(r).phase == "encrypting") implies
      eventually(mach.trapped or (mach.enc.get(r).phase != "held" and mach.enc.get(r).phase != "encrypting"))))
  temporal liveDecryptHolds =
    always((mach.dec.phase == "held" or mach.dec.phase == "out") implies
      eventually(mach.trapped or mach.dec.phase == "free"))
  temporal liveServeHolds =
    always((mach.srv == "held" or mach.srv == "out") implies
      eventually(mach.trapped or mach.srv == "free"))
  temporal liveLockedRepliedHolds =
    always((mach.queued > 0 or mach.act != "none") implies
      eventually(mach.trapped or (mach.queued == 0 and mach.act == "none")))
  // L2: a locked operation requested starts, however many encryptions are asked for.
  temporal liveLockedStartsHolds =
    always(mach.queued > 0 implies eventually(mach.trapped or mach.queued == 0))
  // S4 (liveness part): every prepared token ends: applied or dropped (or lost, which is
  // dropped by the reopen), its slot free again.
  temporal liveTokensEndHolds = SLOTS.forall(r =>
    always((mach.enc.get(r).phase == "prepared" or mach.enc.get(r).phase == "applyWanted"
            or mach.enc.get(r).phase == "applying") implies
      eventually(mach.trapped or mach.enc.get(r).phase == "free")))
  // An evicted document is eventually evicted: the hub's request is honoured.
  temporal liveEvictsHonouredHolds = DOCS.forall(d =>
    always(mach.evictWanted.contains(d) implies eventually(mach.trapped or not(mach.evictWanted.contains(d)))))

  // Each property under the fairness assumption: what a TLC run is asked to check.
  temporal liveEncrypt = fairness implies liveEncryptHolds
  temporal liveDecrypt = fairness implies liveDecryptHolds
  temporal liveServe = fairness implies liveServeHolds
  temporal liveLockedReplied = fairness implies liveLockedRepliedHolds
  temporal liveLockedStarts = fairness implies liveLockedStartsHolds
  temporal liveTokensEnd = fairness implies liveTokensEndHolds
  temporal liveEvictsHonoured = fairness implies liveEvictsHonouredHolds

  // Rotation retries end: plans made stale by another plan's rotation (or a membership change)
  // stop. A rotation happens only while the key is underivable, which only a membership
  // operation sets and a landed rotation clears, so there are finitely many.
  temporal liveStalesStop = fairness implies eventually(always(not(envr.lastStale)))
}

// The configurations. `check` is the one TLC verifies; `live` is smaller, for the liveness
// runs; `graph` is the conformance graph's, without ghosts.
module check {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 2, DECRYPT = true,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// The liveness configuration: one locked operation and one encryption slot more than it needs
// to show an encryption racing it, so the liveness runs finish.
module live {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = true,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// The conformance graphs' configurations, exported by `boundary.py`: two encryptions at once
// (no decryption), and one encryption beside a decryption.
module graph {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// Mutants: each turns off one thing the model assumes of its environment, to show the
// property that depends on it fails without it.
module mutantNoEpochCheck {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = false, APPLY_REFUSES_STALE = true, GHOSTS = true, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}
module mutantApplyAfterRevoke {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = false, GHOSTS = true, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

module graphDecrypt {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = true,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false, QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

module mutantQueuedDoesNotBlock {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = false, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// The rotation liveness run: `live` with the ghosts, which `lastStale` needs.
module liveStale {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

module mutantRotationNeverClears {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = false, EPOCH_WRAP = 4, ENCRYPT_WAITS_APPLY = true,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// Law 10's mutant: an encryption is issued while an apply of its document is pending or out.
module mutantEncryptBeforeApply {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = false,
                  SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// Serves (law 3, law 11): a peer round's read of our keyhive is a shared-lock call of its own. `checkServe` is the
// safety run with a serve slot and the ghosts; `graphServe` is its conformance graph, an
// encryption beside a serve and a locked operation, exported as `serve.graph.json`.
module checkServe {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 2, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = true, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

module graphServe {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = true, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// The serve liveness run: every serve is answered.
module liveServe {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = true, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// Law 3's serve mutant: a serve is issued while a locked operation is queued or running.
module mutantServeDuringLocked {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = true, SERVE_WAITS_LOCK = false,
                  CARD = false, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

// Contact cards (law 12): `checkCard` is the safety run with card operations and the ghosts;
// `graphLocked` is the conformance graph of the locked operations' kinds, `locked.graph.json`.
module checkCard {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 2, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = true, CARD_ON_COMMIT = true,
                  FOUND = false, FOUND_LOADS = true).*
}

module graphLocked {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = true, CARD_ON_COMMIT = true,
                  FOUND = true, FOUND_LOADS = true).*
}

// Law 12's mutant: the card is recorded when the run ends, not when the commit lands.
module mutantCardBeforeCommit {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = true, CARD_ON_COMMIT = false,
                  FOUND = false, FOUND_LOADS = true).*
}

// Founding (law 13): `checkFound` is the safety run with founding operations and the ghosts (the
// conformance graph of the locked operations' kinds, `graphLocked`, has them too).
module checkFound {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0, 1), MAX_LOCKED = 2, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = true,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true, FOUND = true, FOUND_LOADS = true).*
}

// Law 13's mutant: the machine does not hold the founded document loaded once it commits.
module mutantFoundNotLoaded {
  import boundary(DOCS = Set(0, 1), SLOTS = Set(0), MAX_LOCKED = 1, DECRYPT = false,
                  EXECUTOR_CHECKS_EPOCH = true, APPLY_REFUSES_STALE = true, GHOSTS = false,
                  QUEUED_BLOCKS_SHARED = true, ROTATION_CLEARS = true, EPOCH_WRAP = 0,
                  ENCRYPT_WAITS_APPLY = true, SERVE = false, SERVE_WAITS_LOCK = true,
                  CARD = false, CARD_ON_COMMIT = true, FOUND = true, FOUND_LOADS = false).*
}
