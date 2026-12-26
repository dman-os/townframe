# Keyline Drawer Listing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Status: Scratch, 2026-12-08. This is a design/implementation map for review, not yet an execution-ready plan. Resolve the two design gates below and split the three phases into separate execution plans before starting.
Owner: the nodules lane.
Updated: 2026-12-08
Scope: drawer listing, moderation cutoffs and role succession on Keyline; the implementation map for ADR 079.

**Goal:** Make drawer listing a Keyline-derived public judgment with add/delist/add-again semantics, and preserve observed moderation decisions atomically when a curator leaves.

**Architecture:** Keep access supplies, listing judgments, and retention separate. A shared drawer-moderation evaluator interprets attestations, delistings, and target-hash reversals over Keyline certificates; the SQLite listing remains a rebuildable projection of that evaluator. Curator removal uses one certificate-head cutoff and one local `Plan`, with no automatic adoption of late-arriving decisions.

**Tech Stack:** Rust, Keyline/Keyhive, `big_hive::Plan` and `MembershipBatch`, SQLite projections, Tokio/nextest, existing `big_node` relay e2e harness.

**Spec:** [ADR 079](../adrs/2026-12-08-keyline-drawer-listing-and-removal.md), especially §§2–4 and 8. ADR 079 is proposed; this scratch plan does not claim its target behavior exists.

## Global Constraints

- Access, listing, and retention are independent; delisting never revokes document access, and ordinary writes use Edit standing rather than listing membership.
- Public actions are **create**, **add**, **delist**, **stop sharing**, **remove curator**, and **remove manager**. There is no public “relist” verb and no generic drawer “admin” role name.
- A product add requires current curator-or-higher standing and combines any needed supply with a positive attestation. A stranger's supply alone never lists a document.
- Owned roots are not automatically listed: owned documents still require attestations.
- Dynamic document supplies go to `Shared`, never to rotatable membership roles.
- Supplementary `Sensitive` metadata is optional and never decides the public listing or relay retention.
- Concurrent manager-rotation reconciliation/healing is deferred. Do not add generation union, automatic reconciliation, or a new healing protocol in this work.
- Cross-drawer adds requiring two signers must fail before any write until multi-signer membership plans are proven; never publish a partial add.
- Keep the PR #538 write-authority CI fix and the ADR edits out of the redesign commits.
- Use in-crate test modules and the existing `big_node` e2e harness, not Cargo integration-test directories. Run Rust builds/tests on mothership-alpha; use nextest and clippy rather than plain `cargo test`/`cargo check`.

## Review Focus

- **A listing-only curator has no document standing:** the document should list only with independent access evidence, while the attestation itself conveys no plaintext; Task 2 pins this.
- **A malformed or stale target hash:** a reversal must affect only its exact delisting certificate and must never revoke a content supply; Tasks 1 and 3 pin this.
- **An unseen concurrent delisting:** adding must not erase a delisting absent from the adder's cutoff; Task 3 pins this.
- **Several devices/realms lose standing through one removed membership:** carry-forward must use post-removal standing, not `issuer == removed` or a single remembered device; Task 5 pins this after Design Gate B.
- **A peer sees only a prefix, duplicates, or a different order:** final listing must still converge without treating local lapsed rows as shared truth; Task 6 pins this.

## Design Gates Before Execution

### Gate A: judgment validity versus native liveness

The proposed exact rule is:

1. **Access evidence** uses native Keyline liveness: an owned root, or a live supply into `Shared` with an appropriate access ceiling.
2. **Attestations and delistings are judgments, not access evidence.** Their signer must have current curator-or-higher standing, but the judgment does not require `Delegated::conveys` to be non-`None`; a curator may moderate without standing over the document.
3. Attestations name the Drawer node at `Relay`, not `Read`. Delistings name the Delisted node at `Relay`. `Relay` can still convey ciphertext; tests must prove it conveys no plaintext.
4. A delisting reversal is a signed `Revocation` targeting exact observed delisting delegation hashes. Any well-signed revocation is admitted to Keyline, but the drawer evaluator—not native Admin-reach semantics—decides whether its issuer currently has curator standing and therefore whether it reverses the listing judgment. Its `retain` map is empty.
5. A fresh delisting after an add uses `Delegation::reissue(citation)` so it has a new hash. Citation supplies freshness, not ordering.

**Review decision:** confirm this rule and amend ADR 079 where its current “live delegation” wording would incorrectly exclude a listing-only curator. If judgment certificates must instead be natively live, specify how a curator without document standing can moderate before writing code.

### Gate B: one-cutoff post-removal dependency evaluation

`remove_curator(who)` receives a realm/group identifier, while listing certificates are signed by devices. Matching `issuer == who`, reading only the current projection's last signer, or enumerating one device is insufficient. A shared supply can also depend indirectly on the removed membership.

The implementation must compute, at one certificate-head cutoff, both:

- every decision issuer that loses curator standing because of this removal; and
- which access evidence remains live without that membership.

**Recommended direction:** evaluate the hypothetical post-removal graph inside the same locked operation that commits the removal and carry-forward. Do not approximate this with a pre-removal issuer comparison or a whole-database in-memory scan. If the current Keyline/Keyhive substrate cannot answer that hypothetical atomically, stop and align on the minimal substrate API before implementing carry-forward. Phases 1 and 3 do not depend on resolving this gate; Phase 2 does.

## Phase Boundaries

- **Phase 1 — listing certificates and add/delist:** Tasks 1–3. Independently useful and testable; no removal carry-forward.
- **Phase 2 — atomic curator-removal carry-forward:** Tasks 4–5. Starts only after Gate B and Phase 1 are approved.
- **Phase 3 — distributed equivalence and measurements:** Tasks 6–7. Can be prepared independently, but its assertions follow the final Phase 1/2 semantics.

Each phase should become its own execution plan and PR stack section. The task commits below are logical review gates, not instructions to push.

---

### Task 1: Targeted moderation-certificate substrate

**Files:**
- Modify: `src/big_hive/facade/plan.rs`
- Modify: `src/big_hive/facade/certificates.rs`
- Modify: `src/big_hive/keyhive_driver/codec/batch.rs`
- Modify: `src/big_hive/keyhive_driver/hive/ops.rs`
- Modify: `src/keyline_sqlite/store.rs` and a focused SQL query under `src/keyline_sqlite/sqlite/queries/`
- Test: `src/big_hive/e2e/test2/plan_memberships.rs`, `src/big_hive/keyhive_driver/codec/batch.rs`, `src/keyline_sqlite/suite/`

**Interfaces:**
- Produces: `MembershipBatch::revoke_delegations(&mut self, targets: &[Digest<Delegation>]) -> &mut Self`, emitting `Revocation::new(target)` with empty retention watermarks in the same locked plan.
- Produces: `MembershipBatch::add_cited(&mut self, who: impl Into<Principal>, resource: impl Into<Resource>, can: Power, citation: Digest<RevocationId>) -> &mut Self`.
- Produces: `Revoked { id: Digest<RevocationId>, issuer: Identifier, revoke: Digest<Delegation> }` and `BigHive::revocations_about(&self, subjects: &[Identifier]) -> BTreeMap<Identifier, Vec<Revoked>>`, using one batched indexed query rather than per-certificate reads.

- [ ] **Step 1: Write failing substrate tests.** Cover batch codec round-trip, cited delegation freshness, storage and readback of an inert revocation signed without Admin reach, and exact target isolation: a reversal of a Delisted delegation does not revoke a supply about the same document.
- [ ] **Step 2: Run the focused tests and confirm the missing interface/behavior fails.**
  Run: `cargo nextest run -p big_hive -p keyline_sqlite revocation`
- [ ] **Step 3: Implement the batch steps, codec, locked signing/insertion, and batched revocation read.** Keep all certificates in the plan's existing transaction; do not commit per certificate or bypass the keyhive lock. Regenerate SQL with `cargo x sql gen` if the query generator covers the new query.
- [ ] **Step 4: Run focused tests, then clippy.**
  Run: `cargo nextest run -p big_hive -p keyline_sqlite revocation`
  Run: `cargo clippy --all-targets --all-features -p big_hive -p keyline_sqlite`
  Expected: PASS; no warnings.
- [ ] **Step 5: Commit the substrate independently.**
  `git commit -m "feat(big_hive): carry targeted listing reversals in plans"`

### Task 2: One moderation evaluator and no-plaintext listing signals

**Files:**
- Create: `src/big_cabinet/keyline_drawers/moderation.rs`
- Modify: `src/big_cabinet/keyline_drawers.rs`, `listing.rs`, `members.rs`
- Test: inline tests in `moderation.rs` and the existing `listing.rs` test module

**Interfaces:**
- Produces: `ListingFacts { rooted: bool, supplied: bool, attestations: Vec<Delegated>, delistings: Vec<Delegated>, reversals: Vec<Revoked> }`.
- Produces: `moderation::judge(facts: &ListingFacts, is_curator: impl Fn(Identifier) -> bool) -> Verdict`, the sole implementation of listing/delisting/reversal semantics.
- Produces: `ListingFacts::read(hive, drawer_nodes, doc)`, shared by projection and removal-cutoff code so their interpretations cannot drift.

- [ ] **Step 1: Write failing evaluator tests.** Pin stranger-supply-without-attestation, owned-root-without-attestation, attestation plus independent supply, listing-only curator with `conveys == None`, current-versus-former curator, exact observed reversal, unrelated reversal, duplicate certificates, and lowest-signer deterministic selection.
- [ ] **Step 2: Write failing access tests.** Show `attest` and `delist` use `Relay`, do not add Read/Edit standing, and do not make an otherwise inaccessible document readable.
- [ ] **Step 3: Run the new tests and confirm failure before implementation.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::`
- [ ] **Step 4: Implement the shared evaluator and switch `Listing::judge`, `OpenDrawer::attest`, and `OpenDrawer::delist` to it.** A supply into `Shared` is access evidence only, no longer an implicit attestation. Reissue a repeated delisting with the applicable revocation citation.
- [ ] **Step 5: Run drawer tests and clippy.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::`
  Run: `cargo clippy --all-targets --all-features -p big_cabinet`
- [ ] **Step 6: Commit.**
  `git commit -m "feat(big_cabinet): derive listings with moderation judgments"`

### Task 3: Add, delist, and add again as one product action

**Files:**
- Modify: `src/big_cabinet/keyline_drawers/members.rs`, `host.rs`, `access.rs`
- Test: `src/big_cabinet/keyline_drawers/host/tests.rs`, `listing.rs`, `access.rs`

**Interfaces:**
- Produces: an `OpenDrawer` add-batch builder that returns the required supply (if absent), attestation, and reversals of every observed currently applicable delisting in one `MembershipBatch`.
- Produces: `OpenDrawer::stop_sharing(&self, doc: DocumentId, by: IndividualId) -> Result<(), DrawerError>`, revoking only the supplies `by` can cut, and a host entry point taking the drawer reference and `DocId`.
- Produces: a typed host refusal for an add that needs a second membership signer. No new public “relist” API.

- [ ] **Step 1: Write failing host tests.** Cover delist → add → listed, delist → add → fresh delist → delisted, two curators reversing one another, an unseen concurrent delisting remaining effective, duplicate add idempotence, non-curator refusal, and no partial write when a second signer would be required. Also cover stop-sharing withdrawing only the signer's supply: an independently supplied/attested entry remains, while an entry with no remaining access evidence becomes unlisted without changing document authority elsewhere.
- [ ] **Step 2: Run the host tests and confirm add-after-delist fails.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::host::tests`
- [ ] **Step 3: Implement one-plan add for creation and existing documents.** Creation uses `Plan::found` plus the same membership batch. Existing-document add reuses qualifying live supply/access evidence, adds only missing certificates, and reverses exact observed delisting hashes. Check multi-signer support before calling `write_docs`.
- [ ] **Step 4: Keep placement, stop-sharing, and writes aligned.** Placement calls the same add path; stop-sharing targets supplies only and never substitutes for delisting; `writes_in` continues to ask Edit standing and does not gain a listing gate.
- [ ] **Step 5: Run host/listing/access tests and clippy.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::`
  Run: `cargo clippy --all-targets --all-features -p big_cabinet`
- [ ] **Step 6: Commit.**
  `git commit -m "feat(big_cabinet): make drawer add reverse observed delistings"`

### Task 4: Certificate-head guard for an atomic removal cutoff

**Files:**
- Modify: `src/big_hive/facade/plan.rs`, `src/big_hive/keyhive_driver/codec/batch.rs`, `src/big_hive/keyhive_driver/hive/ops.rs`, `src/big_hive/coordinator.rs`
- Test: `src/big_hive/e2e/test2/plan_memberships.rs`

**Interfaces:**
- Produces: `MembershipBatch::if_certificate_head(&mut self, expected: u64) -> &mut Self`.
- Produces: `PlanError::MembershipCutoff { expected: u64, actual: u64 }`; no membership step or document write commits on this error.

- [ ] **Step 1: Write a failing race test.** Take a cutoff, insert a certificate before the locked batch starts, and assert the plan fails with the observed head and changes nothing. Include an unchanged-head success case.
- [ ] **Step 2: Run the race test and confirm the old batch commits stale input.**
  Run: `cargo nextest run -p big_hive membership_cutoff`
- [ ] **Step 3: Implement the guard under the exclusive keyhive lock before any batch step.** Verify all local certificate ingestion paths use the same lock; otherwise move the check into the shared commit transaction rather than claiming atomicity.
- [ ] **Step 4: Run plan tests and clippy.**
  Run: `cargo nextest run -p big_hive plan_memberships`
  Run: `cargo clippy --all-targets --all-features -p big_hive`
- [ ] **Step 5: Commit.**
  `git commit -m "feat(big_hive): guard membership batches by certificate cutoff"`

### Task 5: Carry observed decisions forward during curator/manager removal

**Files:**
- Modify: `src/big_cabinet/keyline_drawers/moderation.rs`, `members.rs`, `listing.rs`
- Test: `src/big_cabinet/keyline_drawers/members/tests.rs`, `listing.rs`

**Interfaces:**
- Consumes: Task 1 certificate operations, Task 2 `ListingFacts`, Task 4 cutoff guard.
- Produces: `RemovalCutoff { head: u64, carry: Vec<CarryDecision> }` and one internal helper that appends `CarryDecision::{Attest, Delist, Reverse}` to the removal/rotation batch under the surviving acting curator.
- Produces: `DrawerError::MembershipCutoff`, allowing the caller to reopen and retry with a fresh snapshot.

- [ ] **Step 1: First land the Gate B design test without implementation.** Use two devices whose standing passes through the removed realm, plus a second curator with an independent route; prove the cutoff identifies exactly the decisions that lapse.
- [ ] **Step 2: Add failing seen/unseen tests.** Cover seen delisting carried, unseen delisting not adopted, seen reversal carried, unseen reversal not cancelling a carried delisting, delist → add → delist, surviving and withdrawn supplies, same-identity re-admission, and two removals with different observed sets.
- [ ] **Step 3: Add failing atomicity tests.** A cutoff mismatch or refused membership step leaves removal, descriptor, and every carry-forward certificate uncommitted. Manager removal includes carry-forward in the existing `commit_rewriting` plan.
- [ ] **Step 4: Run the focused tests and confirm current removal lapses observed decisions.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::members::tests`
- [ ] **Step 5: Implement Gate B's approved post-removal evaluation and carry-forward.** Re-sign each still-relevant new decision once, skip decisions with surviving equivalent support, preserve reversals as well as delistings, and never rescue a shared add solely through the departed seat's authority.
- [ ] **Step 6: Run removal, rotation, listing, and clippy checks.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::`
  Run: `cargo clippy --all-targets --all-features -p big_cabinet`
- [ ] **Step 7: Commit.**
  `git commit -m "feat(big_cabinet): carry moderation through curator removal"`

### Task 6: Delivery-order convergence and relay/member equivalence

**Files:**
- Modify: `src/big_cabinet/keyline_drawers/listing.rs` tests and `src/big_node/e2e/relay.rs`
- Modify only if needed: the existing certificate-delivery test harness; no production fallback path

**Interfaces:**
- Consumes: the final Task 2/5 judgment and carry-forward behavior.
- Produces: no new public API; a reusable test-only certificate-prefix delivery helper.

- [ ] **Step 1: Write failing permutation tests.** For the same delegation/revocation set, deliver each certificate alone, reversed, duplicated, and as removal-before-carry-forward prefixes; assert identical final entries after `catch_up`/`resync`.
- [ ] **Step 2: Write the relay equivalence test.** A relay holding only its legitimately delivered descriptor/certificate closure derives the same listed/delisted documents as a member without reading `Sensitive`; retained ciphertext for a delisted document does not make it listed.
- [ ] **Step 3: Run the tests and classify failures by missing delivery versus incorrect judgment.** Do not weaken a test to accept a transient remote prefix as the final state.
- [ ] **Step 4: Implement only the required projection/hint fixes.** Ensure revocations re-judge their target drawer/document even when native Keyline considers them inert and even if the revocation arrived before the listing had a row.
- [ ] **Step 5: Run the focused suites on mothership-alpha.**
  Run: `cargo nextest run -p big_cabinet keyline_drawers::listing`
  Run: `cargo nextest run -p big_node e2e::relay`
- [ ] **Step 6: Commit.**
  `git commit -m "test(drawers): verify listing convergence at relays"`

### Task 7: Measure growth and close the implementation documentation

**Files:**
- Modify: `docs/adrs/2026-12-08-keyline-drawer-listing-and-removal.md` only to record the approved Gate A/B encoding and implemented status
- Modify: the appropriate existing costs/benchmark harness after loading the `benchmarking` and `perf-investigation` skills
- Modify: crate/module docs that still describe Read attestations or supply-only listing

**Interfaces:**
- Produces: measured certificate/reach growth, carry-forward batch size, projection time, and relay memory/storage; no compaction work unless measurements justify a separately reviewed plan.

- [ ] **Step 1: Add representative workloads.** Vary documents, curators/devices, observed delistings/reversals, removals, and coordinated rotations; record the exact seed and input sizes.
- [ ] **Step 2: Run measurements on mothership-alpha and save the report beside the plan or link the generated bench report.** Include before/after numbers and the measurement method.
- [ ] **Step 3: Run final targeted verification.**
  Run: `cargo nextest run -p big_cabinet -p big_hive -p big_node keyline_drawers`
  Run: `cargo clippy --all-targets --all-features -p big_cabinet -p big_hive -p big_node`
  Run: `cargo x guardrails lint` and `cargo x guardrails api --all --check`
- [ ] **Step 4: Update ADR/module documentation and the execution plans with any approved semantic corrections.** Do not mark concurrent rotation healing, automatic owned inclusion, generic multi-signer add, or sensitive moderation UI as completed.
- [ ] **Step 5: Commit documentation and measurements separately from code.**
  `git commit -m "docs(adr079): record drawer listing implementation results"`

## Explicitly Deferred / Separate Work

- Generic concurrent manager-rotation reconciliation and healing.
- Automatic inclusion of every drawer-owned root.
- Multi-key cross-drawer atomic add beyond an explicit pre-write refusal.
- Sensitive moderation metadata UI/schema and any full Automerge-roster fallback.
- Device retirement, invite/rotation follow-up, eviction policy, and compaction beyond regression coverage needed by these tasks.
- The existing relay/sim delegation-delivery diagnosis and the bounded PR #538 CI patch.
