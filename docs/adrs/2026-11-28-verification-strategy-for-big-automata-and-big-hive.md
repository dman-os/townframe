---
status: accepted
date: 2026-11-28
alias: ADR 069
related: [big-automata-machines-and-drivers, big-hive-architecture-from-runtime2, big-hive-storage-and-the-write-model]
---

# Verification: tests share their author's blind spots, so each layer checks what the others cannot

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-17 and 2026-11-27. This records the decisions a future reader needs, not the mechanics of each test
(those are in the crates' `//!` docs).

**Evidence:** [`docs/scratch/adr-evidence/069.md`](../scratch/adr-evidence/069.md).

**Related:** [ADR 062](2026-11-28-big-automata-machines-and-drivers.md) (machines built to be simulated),
[ADR 064](2026-11-28-big-hive-architecture-from-runtime2.md), [ADR 065](2026-11-28-big-hive-storage-and-the-write-model.md).

## Context

big_automata and big_hive are mostly sans-IO machines, so most tests can be fast, deterministic and thorough. Within one day, big_hive's machine suites were green while four real
bugs lived in it, found by other means:

- commit parents were the tree's heads instead of the change's dependencies (a real keyhive refuses a parent whose key we do not hold; the test cipher did not);
- an ingest of several changes joined their bytes into one buffer and parsed it as one change (the only multi-change generator in the sims always produced a list of exactly one);
- compression was dropped (the inventory of what `big_repo` did listed behaviours, not encodings);
- a machine never stated its notification contract, so its author and its test's author assumed different ones.

Later: a landed commit could become permanently undecryptable; an e2e file was never declared in `e2e.rs`, so its tests had never compiled while a lane reported "failed first, passes after".

The common cause is not a missing test, it is that **each component was checked against fakes, generators and documents written from that component's own point of view**, so they share its blind spots:
the fake is more forgiving than the real dependency, the generator produces only the shapes the author pictured, and the inventory lists behaviour, not encodings.

## Decision

### 1. Each machine has laws, a naive oracle, a simulation and planted bugs; interacting machines have formal models

- A machine's laws are written down, checked against a naive oracle (for a document: the list of committed changes and what a reader should see), and exercised by a whole-machine simulation that
  schedules crashes, reordering and clock jumps. **Planted bugs** (`Plant::*`) show that a law fails when its behaviour is broken, so a green run means the check can see.
- Interacting machines get a **Quint model checked with TLC** (Apalache only where symbolic depth is needed) and conformance of the Rust machine against the full graph of the model; Kani for small self-contained
  pieces; proptest for APIs; a bespoke simulator for liveness. Shared tooling lives in a dev-only crate. Chosen 2026-11-17 and first applied to the watermark machine with both Quint and Kani to compare them.
- **This, over** hand-written example tests alone: they only cover what someone thought of, and a machine that returns commands cannot be tested by running it.

### 2. A fake that is more lenient than the real dependency is a defect, and a conformance suite keeps them equal

- A fake that stands in for a real component (the test cipher for keyhive) enforces the real component's rules (it parses exactly one change and checks its hash and dependencies; it refuses a parent it never sealed or
  opened), and one **conformance suite runs against both** the fake and the real handle, so the two cannot drift. A divergence the suite finds is either a fake bug or a real bug, and the latter is fixed
  where it lives (a divergence found this way exposed the data-loss hazard of ADR 065 §6).
- Revised 2026-11-28: driver e2e tests run on the **real** keyhive by default and keep the fake only where a fault must be injected (a stale epoch at a chosen moment, withheld keys, a forced denial, hand-sealed remote trees), each with a comment naming the fault (`9f451a1a`). The conformance suite gained rule 10a for causal decrypt and learned keys (`f991efa9`, `21198fae`), and the GAP4 scenario with a checkpoint step passes with the real and the fake cipher agreeing (`214c289c`). The same pattern kept finding bugs the fakes hid: a fixture that never folded a commit into a fragment missed that a held head was read as missing (`cc16edf8`); fixtures whose connections nothing held across polls missed an inline-await deadlock (`36d9f36d`). Each fix now records why the tests missed it.
- **This, over** fakes validated only by the tests that use them: a fake that is wrong makes every test using it wrong in the same direction.

### 3. The missing class: real components composed, driven by generated inputs, against an oracle

- Hand-picked inputs with fake neighbours (unit tests) and generated inputs with fake neighbours (machine simulations) both exist; so do real components with hand-picked inputs (e2e). **Real components with generated
  inputs, compared against a simple model**, did not, and every bug of the Context lived in that empty corner. Such a test drives the real Document driver, the translator, a real keyhive handle, the sedimentree store and SQLite with
  proptest-generated operations (local writes, ingests of 0, 1 and many changes, remote commits with keys withheld and later released, subscriptions at random points, restarts) and compares against a plain automerge document fed
  the same changes.
- **Structural rules** checked after every run beat example tests: the stored commit graph equals automerge's change graph one-to-one, a fresh node reads exactly the oracle's state, every subscriber heard every move of the
  heads, each stored blob is no larger than the compressed change plus padding. **Generators cover every size the type allows** (empty, one, many); the type of an encryption request carries one change, not an untyped byte vector,
  so "N changes passed as one" is unrepresentable.
- **A replacement inventory lists encodings** (compression, padding, size classes), not only behaviour: each either has a test or a written decision to drop it.

### 4. End-to-end tests touch only the public API

- An e2e test may not name a test rig, an internal input, a fake, a peer keyhive or raw SQL; if it has to, it is a driver test. About thirty tests stay driver tests (machine laws, fault injection, driver contracts); the rest
  move onto the public facade. **Why:** the first audit found that big_hive had no hive object, so every test wired the Hub (nine arguments) and the keyhive driver (eight) itself, and that forced fake catalogs, hand-written
  membership rows, a test transport that skipped the handshake and manual keyhive rounds: no e2e test met the bar. The operator: "e2e is important because we can get blinded and spend too much time on testing simple pieces
  when some things are easy to catch with running the full thing."
- The bar for finishing big_hive is **two hives, through `BigHive` only**: A creates and writes, A grants B, B connects with no manual round and reads A's history from before the grant, a revocation stops B pulling, later writes
  follow live. A green stress run is the key signal.
- Revised 2026-11-28: the scene exists. `e2e/two_hives.rs` has crossing grants, a revocation and a restart over two hives of two individuals, and a seeded random run of writes, cut links and restarts (`e63b091a`); laws 1 (no key, endpoint or actor shared across individuals), 8 (one peer reaching two individuals of a hive, one connection lost) and 9 (a concurrent burst from two individuals) are e2e tests; `e2e/costs.rs` pins heap per individual and the cost of a cold open. The seeded run is one run, not a sweep (a heavy test holds the machine's lease).

### 5. The old end-to-end suite is ported for behaviour, not mechanically

- test2 (about 13k lines of tests over real iroh and subduction) holds six months of found behaviour. It is **not** ported by script or through a compatibility harness: it drives every round by hand and asserts states between
  rounds that big_hive, which syncs from notifications, no longer has; a mechanical port inherits its blind spots and its habit. Instead a **coverage ledger** records, for every test2 test, the behaviour in one line and what covers
  it (an existing test, a new test, a law for the multi-hive simulation, or "dropped" with a reason). A test that checks something weaker does not count as coverage. A test that asserted a between-rounds state is restated as the
  behaviour it protected ("a revoked peer never reads content written after the revoke"), or becomes a simulation law.
- Test seams such as `wait_for_quiescence` are not ported: a public condition replaces each (revised 2026-11-28: `BigHive::sync_doc_with_peer`, returning a `SyncDocReceipt`, and `sync_keyhive_with_peer`, ADR 064 decision 9). Each new test must fail when its behaviour is broken, and must actually run.
- Revised 2026-11-28: the parity lane ran (`b6fb7e84`, `df7ab9e9`, `ba59373c`, `cb090271`, `7b4e4a64`, `03d82136`). After it the ledger (`docs/scratch/test2-coverage.md`) has 91 of its 112 rows covered by native tests, through the public API, and the port ledger's tests section records the lane's drops and its findings (`a3a8c0a8`). The numbers of the first count (108 rows, 16 dropped) are history. A "dropped" row is still a decision in a table: the port ledger's facade review found three behaviours marked dropped that were built (F28, F42, F43, in `facade/sync.rs`), so a drop is rechecked against the code before it is believed.

### 6. Check that tests run: run them by name

- Running a named test and getting "0 tests run" is a finding. The undeclared e2e file was caught this way. Acceptance of a lane's tests is by re-running them by name, not by its report.

### 7. Benchmarks gate on deterministic counts

- CI gates on instruction counts and allocations (valgrind); configuration sweeps run in simulated time; wall clock is exploration only. The Discord-scale benchmark (members, documents, churn) reports counts, not time.

## Consequences

- Test code is a design surface, not an afterthought: strict fakes, conformance suites, oracles and planted bugs are maintained like production code.
- The fast machine suites are necessary and insufficient; the whole-stack generated test and the two-hive e2e are where integration bugs are expected to be found.
- Behavioural parity with test2 is a ledger, which can be wrong; a "covered" row means a specific test, not a feeling.
- The simulations and models take build time and, for Quint, a serialised port (Apalache binds a fixed port).

## Deferred

- The multi-hive generative simulation (the home of interleaving laws and the relay-observer laws of ADR 067).
- Whether the "Test code" section of AGENTS.md should carry the strict-fake, full-range-generator and structural-rule bullets (the lead offered; unanswered).
- Performance and complexity gates for the stress suites (the old suite has none).

## Review notes

These are critique, not decisions.

- **The conformance suite can only be as strict as its scripts.** Running the same scripts against the fake and the real handle catches drift between them on those scripts; a behaviour no script exercises still diverges unseen.
  The generator that produces the scripts has the same blind-spot risk as before, one level up.
- **Coverage-ledger "dropped" rows are a decision hidden in a table.** Sixteen behaviours were dropped with a reason each; there is no review step that revisits them.
- **"Public API only" can hide the very seam it should test.** The public facade gains conditions ("settled", "synced") built for the tests; if they are wrong, every e2e test waits on a wrong condition. They are public so
  they are exercised by users too, but no test checks the conditions against ground truth.
- **Planted bugs prove a law can fail, not that the law is the right law.** A law that is wrong but monotone with the bug passes planting.
- **The cost.** The operator called eight hours of progress unsatisfying on 2026-11-27 and the lead's own answer was that "too much of the time went to tests and models". This ADR argues the bug record justifies it; the argument is the bugs found, and there is no estimate of
  bugs the same effort would have found elsewhere.
