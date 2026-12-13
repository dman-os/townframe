# intxt MVP ledger — live work on webnodes

Status: Active. Operator decisions, proposed implementation and evidence are distinguished below.
Owner: intxt implements the product; claytxt marshals the MVP integration; nodules owns Cabinet and node contracts.
Updated: 2026-12-13
Scope: The first intxt delivery on the drawer MVP. Continues D1–D101 from `8e6700d2:docs/scratch/intxt-ledger.md`. Read this before the November handoff.

## What the first user should be able to do

Start work in a checkout, associate it with an intxt and see the next change on a phone while the agent is still working. A reviewer with access to the work need not have access to the session or tool output. Correct a mistake in the recorded history without losing the conversation about the work. Demonstrate what happens to the original bytes, not just what the page shows.

## Decisions — operator, 2026-12-12

- **D102 — Produce real intxts first; review them in the webnode micro.** The browser can participate now. Use the integrated daytxt shell and the same review micro as desktop. Keep the standalone read-only server viewer for opening a link without booting a node; the old Dioxus hydration bug is not a prerequisite for dogfooding. This changes the priority and browser assumption in D86/D94/D100, not the requirement for both surfaces. Retain D95: share the presentation model and show gaps rather than failing the page.
- **D103 — One root drawer, not necessarily one drawer in total** (refines D1/D63). A root reader gets the index, not automatic plaintext access to every layer. Sessions and tool outputs are examples of independently granted layers. A child may be carried at Relay without granting Read; reading it requires an explicit grant. Related intxts can reuse a layer. Whether *every* layer should be a drawer is open. A reference between intxts must not silently confer membership.
- **D104 — Private originals, live sharing** (D29/D35/D47). The machine's private capture drawer owns the originals, including work captured before an intxt exists. Explicitly associate selected work with an intxt; subsequent changes to that work stream immediately to its intended audience. No mandatory final publish step. Unassociated work stays private. Tool output remains separable from conversation. Including a whole existing document can disclose its past and future: for a narrower selection, publish only that selection in a separate document. Never share the entire capture drawer to share one session.
- **D105 — Mutable history is a product property.** A user can revise past work, not just append a correction. Redaction is an MVP demonstration, including accidental large binaries as well as secrets. The aim is to stop ordinary replication and indefinite storage of obsolete material; no promise to recall plaintext already delivered. Preserve logical references where possible, including review anchors. A common editing vocabulary across recordings, Git ranges and other histories is later work. Keep pre-capture secret handling (D63); a later edit isn't a substitute.
- **D106 — Cabinet presents collections.** intxt should add, enumerate, share and remove documents and relate drawers. Cabinet owns grants, listing, signing, synchronization and the storage engine. A product operation needs a meaningful result (e.g. visible, pending, denied), not a recipe for reconciling two authority writes. Raise missing semantics with nodules rather than recreate them in intxt. Keep the intxt body (ordering, grouping and narrative) separate from collection membership.
- **D107 — Identity above drawer authority (direction, not a wire design).** Keep a separate realm proxy per drawer. A person can intentionally link proxies to an identity such as an AT Protocol DID through an identity document available to the intended readers. Reusing one document across related drawers is an option, not automatic global correlation. Admission is a candidate point to submit or accept a binding for a member who cannot write a document. Keep the claimed person, the actor attributed on a write and access rights distinct. Verification, selective disclosure, custody and updates belong to the general identity layer. An unverified claim must not grant access. Do not gate the first intxt on this layer.
- **D108 — Optimize for review.** The operator is open to simple merges. Start a clean integration line and recover intxt-owned work in small topical changes. Do not replay old copies of node and Clay, or expose their entire history as an intxt review. Keep the original branches until their useful work has been accounted for. Coordinate the submission base and any merges with the marshal before publishing.

## Decisions — operator, 2026-12-13

- **D109 — Capture before organization** (refines D96/D104). Capture starts immediately in explicitly enabled locations, before an intxt, task or other durable work identity exists. People and agents need not supply the right structure while busy, uncertain or short of context. Later, select already captured material and associate it with one or more intxts; that is when a stable, addressable composition entry emerges. Do not require a universal `Work`, `Task` or `Change` object at observation time. D96's no-retroactive-backfill rule means do not reconstruct activity that was never captured; it does not prohibit associating past captured activity. An association must say what, if anything, it follows. Do not let a broad query silently publish unrelated future activity.
- **D110 — Body is a polymorphic, recursive composition vocabulary.** A Body can be a drawer's entry point or a document's body. A Body can reference other Bodies, including a `main` entry point, alongside domain-specific subjects. The target's vocabulary gives it meaning; no universal `Layer` or `context/intxt` wrapper is required. A Body reference is neither collection membership, distribution, authority nor activation. Exact drawer/document reference and discovery encodings remain open.
- **D111 — Cartridges remain; contextual application authority is a separate, later design.** A permanently installed, host-modifying application (the browser-extension/Chrome case) still needs cartridge-like packaging, provenance, permissions and lifecycle, built on the general information and application descriptions rather than replacing them. A contextual application's initial security domain is the drawer in which it is being used; deny arbitrary fetch/`#net` by default. It may request additional permissions, including browser-like facilities such as camera or microphone. Whether and how it may access beyond its context drawer remains an explicit security design question, not an implication of a Body reference or application recommendation. Remember node decisions for the particular application in the particular drawer, not for a "class of drawers". Do not block the first intxt association, handoff or unprivileged review on this model. See [Opening an intxt](intxt-context-and-composition.md).

## Starting points and first cut

**Host update (operator, 2026-12-12):** `mothership-alpha` is the only remaining mothership. Worktrees on the retired host were pushed and evacuated. Recover from Git refs, not old scratch paths. Do not use the old `mothership` remote for builds or backups; verify the destination with the marshal before pushing. A mirror on alpha is not implied by the existence of an old mirror ref.

| Source | Use |
|---|---|
| `integration/claytxt-drawer-mvp-54436865` at `54436865d86281381046d347742038aca56b6f61` | Proposed local integration base. Node-157 plus the demonstrated shell, Lab and fixes. Not `integration/webnode`, not the old layer-43 checkout. Ask the marshal about later node fixes and the review base. |
| `stack/intxt-58-transcript-gaps` at `e72467dd` | Native vocabulary, capture, nodule, CLI and old review micro. Port by concern. The old `src/intxt_nodule/lib.rs` create path and `src/intxt_core/client.rs` sharing code assume the removed protocol. |
| `stack/intxt-38-docs-viewer` at `8e6700d2`; `stack/intxt-57-app-structure` at `1b610a07` | Decision history and accepted page structure; the mock's look was rejected. Refer to the November ADRs by title as well as number: the integration line reuses numbers. |
| `feat/intxt-web` at `05d2380e`; `wip/intxt/fullstack` at `580c979f` | Recover feed, session summaries, gap handling and view model. Keep host transport out of shared code. SSR navigation remains unfinished; no need to port that server into the micro. |

Proposed cuts, in order. Each should be reviewable without unrelated infrastructure churn:

1. **Create and reopen one intxt natively.** Start with a failing in-crate round trip. Create the root and an owned index with a marker, title, description and ordered body. Reopen through a fresh client and discover the index without a GitHub PR or a configured list of IDs. Check retry after partial creation does not duplicate the root or index. Keep the product marker and pointer off the relay-readable descriptor (tightens D70). Prove a plain non-intxt drawer is ignored and missing content is not mistaken for an empty index.
2. **Produce work.** Restore the minimum install, `new`, `list`, `show`, association and recording paths. Observe an actual edit and commit, then another after reconnect. Start using this on the next layer; no retroactive backfill (D96). Preserve a private unrelated session as a negative control.
3. **Consume through the micro.** Use normal per-drawer consent, live host-provided handles and authorized node methods. No `doc_cap`/`blob_cap` in guest config, operator bridge or blanket Lab steward grant for reading. Demonstrate native producer → fresh browser member → reload → next live change. Check a real patch, not only note text. Distinguish waiting for admission, missing consent, denial, content not here yet, empty and access ended. A local save is not evidence of delivery.
4. **Prove selective access and redaction** using the scenario below. Then iterate on review ergonomics with real work: discussions, related work, guides, live sessions and diffs. Keep standalone SSR and the D98/D99 forge and capture changes in scope later; don't make them dependencies of first use.

### First handoff: create → discover → reopen

Port the intent of these two tests from `e72467dd:src/intxt_nodule/e2e.rs`, not their old storage assumptions:

- `create_intxt_writes_the_index_document_and_points_at_it`: invert the descriptor assertion. Verify discovery via the owned index marker from another client, and verify title, description and empty order there. Check the descriptor contains **no** intxt data. A member-supplied lookalike must not silently replace the canonical index; settle how Cabinet identifies the author's choice when multiple candidates appear.
- `create_intxt_under_one_idempotency_key_creates_one_drawer`: same request key → same root and index; different key → different root even for identical titles. Add a lost-reply case between founding the drawer and writing the index. Do not infer retry safety from a completed-call cache.

The old `src/intxt_core/generic.rs` identifies an intxt with `dtxt:doc:<drawer id>`. Do not cast the new drawer key to a document ID for this purpose. Separate the stable external name, the currently selected content document, and the invite granting a route to membership. The exact reference encoding and canonical index rule are open. Review the old PR block, CLI short IDs, comment targets and viewer routes together before freezing either.

## What the integration actually does (source inspection at 54436865)

Paths here refer to that commit. Design context: ADRs 066, 067, 075 and 077, plus the draft `docs/adrs/073-drawers-on-keyline.md` in nodules' `drawers-design` worktree, especially §§3, 5–7 and 9. Use the shipped invite flow over the older draft ticket sketch. The December 12 release notes in `src/daytxt_web/gui/bench/README.md` report 18 Chromium cases passing, including three-origin notes. They do not prove mixed native/web intxt or attachment delivery.

- **Identity and privacy.** `src/big_cabinet_core/drawer/node.rs`: `DrawerRef` pairs a drawer key with a separate descriptor document. A document ID is not a drawer ID. Meta can be read by relays; keep private metadata and content out of it. Do not rely on an endpoint key as a person or claim transport unlinkability (ADR 075). Audit exported host paths, actor URLs, session/worktree identifiers and locator hints. Reusing a document may correlate drawers even when its payload is encrypted; avoid publishing unrelated proxy bindings.
- **Ownership.** `src/big_cabinet/keyline_drawers/access.rs` and `host.rs::add_doc`: creating via the docs service with placement supplies a shared doc. `PutDoc` without an existing doc creates an owned one; supplying an existing doc preserves its source. The old create command carried a deduplication key; the new `CreateDrawer` request doesn't. Ask Cabinet how to express owned creation with initial data and safe retry, not how to emulate its internals.
- **Why listing exists.** A document can root itself in a drawer. This is not an endorsement from the collection. `host.rs::add_doc`, `members.rs::attest` and `listing.rs` check the signer's *current* curator standing. For owned docs a curator attests separately. For shared docs the qualifying supply itself can count; when the supplier is a different device the destination curator can also attest. An ordinary member's contribution can be reachable but not listed. Lapsed is not the same as delisted. This explains the implementation, not a second protocol for intxt to drive.
- **What delisting does.** `host.rs::list_drawers` omits delisted entries. `listing/sqlite/queries/visible_drawers_with_doc.sql` excludes them on updates too. In `follow.rs`, `everything` and `moved` release the drawer follower's document interest when no held drawer still lists it. `src/big_hive/facade/interest.rs` documents the grace period, other leases and indexed parts. `src/big_blobs/drawers.rs` mirrors the visible documents and queues changed ones. This supports the operator's expectation about ordinary following. It is **not** evidence of physical deletion, an end to all routes or loss of standing. `access.rs` tests that delisting can leave access intact. Measure each property separately.
- **Two gaps to confirm.** In `src/big_cabinet_core/drawer/{service,views}.rs`, child inclusion takes `MemberLevel` (Read/Edit), not Relay. Don't substitute Read for a restricted link. A separate reference to an independently invited drawer is possible if the relationship may be disclosed. `ListingChange::Delist` is not a withdrawal of supply; no separate withdrawal operation was evident on this surface. Confirm the collection contract and intended retention behavior before relying on either.
- **Cross-drawer test worth pinning.** `follow.rs` keeps one interest per document, taken as a particular drawer device. If A and B list the same doc, removing A while B stays visible can leave an existing interest in place. Test a later edit through B after A loses access, including after reload. This is a question, not a diagnosed sync failure.

## Redaction demo — acceptance and unresolved contracts

Use disposable data and fresh profiles. Never put actual secrets, invite links or session text in traces. Use a synthetic marker and an identifiable large attachment. Record which nodes actually received which revision, plus object/byte counts, not content.

1. Associate work with A. Share the selected session with A's restricted layer and a second intxt B; leave unrelated material only in capture. Confirm a root-only reader sees useful work but not session plaintext. Confirm a separately admitted reader observes the marker live. Keep an online authorized control.
2. Replace the affected document with a **clean reconstruction**, not a merge carrying the offending history (old P2). Omit affected pack objects and derived copies. Repoint the entry, comments, anchors and other declared references, or show an explicit unresolved target; do not silently attach comments to different work. Stop publishing the old stream into A. Resume with another live edit. Exercise interruption and retry. A historical fork is only safe if its retained history is clean.
3. Check A's current view and references, reload an existing peer, then admit a fresh ordinary reader. Measure whether normal replication carries the retired doc or blob after interests settle. Separately test known-ID access, historical pins and other sync routes. Report whether old bytes remain accessible, retained, or reclaimed and by whom. A hidden row is not a storage measurement.
4. Verify B continues to receive what its independent grant permits. Removing from A must not destroy B's original or the private source. Repeat after releasing the last legitimate reference and measure retention again. A global purge of private originals is a different action from redacting A. Neither can undo a prior plaintext disclosure.

### What nodules confirmed about redaction (2026-12-12)

- **Delisting is not revocation.** A delisted owned document stays readable to the drawer's members, and a member admitted later can read it too.
- **Synced ciphertext stays.** `big_hive` does not delete what a peer already holds (P11/P14). Redaction can promise "no new access", not "the bytes are gone".
- **So originals are never owned by an intxt drawer.** The capture drawer owns them and supplies them to the intxt drawer; withdrawing that supply is the redaction. Capture and intxt are two realm identities, so the supply crosses them.
- **Still missing on the Cabinet side:** withdraw-supply and attestation narrowing (nodules `#563`, ADR 079), and `IncludeLevel` widened to `relay | read | edit`. `OpenDrawer::attest` still writes a `Read` delegation. There is no identity-document work.

The demo above cannot be accepted until withdraw-supply and attestation narrowing land.

## Native implementation evidence (2026-12-12)

`integration/intxt-mvp` starts at the exact `54436865` release. `cargo nextest run -p intxt_nodule native_index_roundtrip` passed against a real in-memory node. The node publishes, installs **and enables** the record-only nodule before writing (installation alone returned `UnknownSchema`). The native producer uses an owned document and one explicit-drawer write. A fresh caller lists drawers and opens the index with a read-only Docs grant, without an index ID. The test lists all descriptor keys, checks a shared copy does not identify its destination as an intxt and checks access outside the grant is refused. This tests two clients on one node, not peer replication.

`DocScope.drawers` and `Predicate::InDrawer` encode the drawer **key** in a `DocId` slot, as in Lab. Passing the descriptor for this scope yielded `Denied`. Only use that encoding at the Docs boundary; do not use it as a document reference.

### Retry gate — single attempt until Cabinet replays

A successful allocation followed by a dropped HTTP response is reproducible on the release base. `wip/intxt/cabinet-allocation-repro` at `99e2a6b85` on `origin` is a **failing** test commit on top of `bd89fe0d6`, separate from the integration tip. Nodules asked for it to stay intact as evidence. On that branch run:

```sh
cargo nextest run -p intxt_nodule --no-fail-fast -E 'test(allocation::)'
```

- `lost_allocation_reply_create_drawer`: one new drawer before replay; **two** after a fresh caller repeats the same request and `Idempotency-Key` on the same node.
- `lost_allocation_reply_put_doc`: one owned document before replay; **two** after replay with a freshly minted handle and the same drawer, `doc: None` and header.
- `idempotency_key_reopens_one_intxt`: two distinct keys with the same title correctly create two roots. Repeating the first key via the native sequence leaves **three** roots: `WriteDatums` refuses `CommandReused` because both allocations have already run again and the write targets another document.

`src/big_cabinet/keyline_drawers/host_service.rs` passes the add request to `host.rs::add_doc`, which founds a new document for `None`; there is no allocation command in either request. The integration tip does **not** replay. It makes one attempt and reports an indeterminate allocation (`Error::AllocationUnknown`); a partial root, possibly with an unmarked document, can remain. Neither is a published intxt. No client-side ledger, title lookup or blind cleanup.

#### Contract settled with nodules (2026-12-12)

Nodules implements all of it in `big_cabinet`; intxt changes nothing there.

- **Ledger key.** `command_id` stays the node-local primary key. The actor is checked on replay: a different actor, operation or request under the same id gets `CommandReused`. A fresh capability for the same actor replays. The seven-day window stays.
- **`CreateDrawer`** gets a required body field `command: CommandId` and still returns `DrawerRef`. The ledger gains the new kind by migration and stores what rebuilds the original `DrawerRef`. There is no `Idempotency-Key` mapping, no 400 case and no generic response cache.
- **`CreateDoc`** gains an explicit owned-drawer placement that roots the document in the drawer at founding and takes initial datums. It reuses the existing reservation, signing, replay and boot recovery, and recovery must keep the document owned. The existing `drawer <id>` placement stays shared.
- **intxt's create** becomes two calls: `CreateDrawer` under `<key>.createDrawer`, then owned `CreateDoc` with the index datums under `<key>.createDoc`, returning `WriteReceipt`. `PutDoc` is left for sharing existing documents and the separate `WriteDatums` goes away.
- **Tests.** Nodules covers conflicting inputs, cross-actor reuse, concurrent retries and restart recovery. When the API lands, intxt adapts the lost-`PutDoc` test to owned `CreateDoc`, keeping the fresh-capability retry and the single allocation, and keeps the whole-intxt replay guarantees. The `EntryKind::Owned` assertion moves to `ListDrawers`, because the receipt will not say it (below).

#### Nodules' answers: authority for the owned placement, and what the receipt says (2026-12-12)

**Authority for owned creation.** Use `MintDocCapability`, not a host handle. `scope.create` can name the exact placement `owned <drawer id>`. Alternatively, `scope.drawers` can grant Write on that drawer with a non-empty set of writable datum kinds; only those kinds may be supplied. The node's realm must be a current curator (including a member manager or owner) on every call, including replay. Minting a handle that names the placement checks this too. A plain Write member can still use `drawer <id>` but cannot create owned documents. `BranchDoc` refuses `owned`.

**Receipt versus current state.** A successful original owned create roots the document in the drawer, obtains the local curator's attestation and lists it as owned before returning. No extra listing read is needed to establish that outcome. `WriteReceipt` stays `{ docId, heads }`: replay returns the original receipt unchanged for seven days, not evidence of current listing. Use `ListDrawers` for current state, including the ownership and listing assertions in the replay tests. The new contract also removes `AddedDoc.listed` for `PutDoc`.

What that forces on intxt when the API lands:

- `Native::create` mints a document capability naming `owned <drawer id>` for the drawer it has just made and calls `CreateDoc` with the index datums; the realm that made the drawer owns it, so the curator check holds. `Error::NotListed` and the `added.listed` check go: the typed placement is the guarantee and the receipt carries nothing to verify. A replayed receipt's `heads` are the heads of the original call, so nothing reads them as current state.
- **Curatorship bounds where intxt can own documents.** A drawer in which this node's realm is only a Write member takes no owned document from it. That agrees with the redaction rule that originals are shared into an intxt drawer, never owned by it: only a drawer this node's realm curates (the intxt's own root, and a capture drawer it makes) can hold documents intxt creates as owned.
- **The replay bound.** intxt retries a command id only inside the invocation that minted it, well inside the seven-day window; an unknown outcome is never retried days later under the same id, and the next invocation mints a new id, so it makes a new intxt rather than a second copy of the lost one (the lost one is found with `day intxt ls`).

Until the new Cabinet API is integrated, intxt's create stays a single attempt.

### Produce cut — install, create, list from the CLI (2026-12-12)

- **Install.** `intxt_nodule::Native::install` publishes intxt's records through the node's cartridge registry as `<node publisher>/intxt`, installs it and enables it (the version is described below). It replaces the example-signed test fixture. It repeats the publish, install and enable sequence of `clay_node::operator::install_package`; that duplication is worth one shared operation on the nodules side.
- **Create** refuses with `Error::NotInstalled` before it allocates anything, so a missing install leaves no partial root.
- **`day intxt install | new | ls | show`.** An intxt is named by its root drawer's id as `day drawers ls` prints it, and any prefix naming one intxt is accepted. That text form is the command line's, not a frozen reference encoding.
- **Evidence.** `e2e::library::an_intxt_made_in_process_is_found_over_the_socket` makes an intxt while the command holds the node, then finds it without its id over the socket of a server that booted the same directory again. `e2e/intxt/index.md` runs the commands as separate processes. Both are one node; neither is peer replication.

### Work vocabulary and the records' version (2026-12-12)

- **Recovered.** `intxt_core::work` and `intxt_core::capture` come from `e72467dd` unchanged in shape: 23 work datums and the batch a capture hook hands the recorder. Nothing writes them yet. `intxt_capture` is ported (below); the recorder is the next slice, and the annotation vocabulary after it.
- **The version follows the records.** `Native::install` published under the fixed label `0.1.0` and skipped any node that already had an install, so a node that installed the index's three records would never have got the work records. The version is now `0.1.<patch>+<build>` with the build taken from the Lexicons and sidecars, as November's `intxt_core::cartridge` did. `install` moves a node on another build to this one, and create refuses until it has. Tests: `install_moves_a_node_from_an_earlier_builds_records`, `install_after_a_lost_reply_publishes_the_records_once`.

### Capture adapter ported, with consent (2026-12-12)

- **Ported as is** from `e72467dd`, minus `anchor` (it needs the annotation vocabulary), `pack` and `revisions` (the packaging cut): the worktree observer (`identity`, `snapshot`, `observe`, `git`, `git_hooks`) and the session paths (`acp`, `hook`, `transcript`, `host`). They land in one commit because the host is what calls `identity::locate`/`identify` and `Git::keep`: without it the observer's first half has no caller and the matrix check, which compiles the library with warnings denied, fails.
- **Consent.** Nothing is written into a clone until `host::enable` is run for one of its worktrees: it mints the ids, creates `<git dir>/intxt/` and installs capture's `post-rewrite` hook. An invocation looks at a worktree only when `<git dir>/intxt/enabled` is there, so a session that touches a second worktree observes it only once that one is enabled too. `host::disable` removes the marker and capture's hook (unless another worktree of the clone is enabled) and keeps the ids and the state, so enabling again continues the same worktree. A `post-rewrite` hook that is not capture's is never overwritten, chained or removed. `prepare` and `prepare_acp` install nothing.
- **Harnesses.** `agy acp` (Antigravity 1.5.16) is on this machine and serves ACP over stdio, so the live path is the ACP recorder behind a stdio proxy. Claude Code is installed but has no access here, so `hook` and `transcript` cannot be validated live and stay unwired; they come along because `host.rs` is shared.
- **jj.** In a colocated jj repository every commit's reflog message is `export from jj`, which `git::classify` reads as a ref move, and jj never runs `post-rewrite`: amend and rebase are not told apart. `WorktreeOp.jj` is never filled.
- **The hook's command** is `day intxt capture git-rewrite <amend|rebase>` (below). The hook is installed only by an explicit `enable`, and capture treats a hook that is not its own as the operator's.
- **Naming.** The operator is considering `swarmtxt` for the developer-facing product and CLI, the CLI changing behaviour by the name it is invoked under, while intxts stay the deliverables. Undecided; nothing is named that yet.
- **Evidence.** 72 tests in `intxt_capture`; clippy clean; `guardrails lint`, `api --all --check`, `doctor` and `check-matrix --package intxt_capture` clean.

### Recorder and the capture/record CLI (2026-12-13)

- **Recorder.** `intxt_core::client::Recorder` (November's, on current Cabinet) writes a batch into the capture drawer: operator authority (`capability: None` mints), documents placed `drawer <id>` (shared, not owned), command-keyed `CreateDoc`/`WriteDatums` so a replay writes nothing new. Three real-node tests in `intxt_nodule/e2e/record.rs`: batch→datums + replay, continuation appends to the op log, cause backfill.
- **CLI.** `day intxt capture enable|disable|status|git-rewrite` and `day intxt record acp|pause|resume`. `capture enable` is local and boots no node; the consent commands act on the current worktree. `git-rewrite` reads git's `post-rewrite` stdin and records through the recorder; `record acp -- <agent>` is a transparent stdio proxy. The capture drawer and machine are remembered in `<node dir>/intxt/capture.json`; pause is a marker file. Output is stderr-only under `--verbose` so a hook never feeds the agent.
- **Ordering bug found live and fixed.** The proxy's two pumps first forwarded then teed, so the `session/new` response could be teed *after* the `session/prompt` that depends on it, and the recorder stopped with "a prompt for unknown session". Teeing each chunk **before** forwarding fixes it: a peer answers only what it was forwarded, so a message is teed before anything sent in answer to it. Regression test `a_waiting_client_is_recorded_in_order` drives `proxy()` with a fake agent and a waiting client.
- **Live validation.** Against a real node: enable/status/disable/re-enable, an amend through the real hook records ops, pause/resume, consent (nothing before enable), foreign hook untouched. Against real `agy acp`: a prompt turn recorded (`agentSession`, `promptTurn`, the edit op) with the session unaffected.
- **Blackbox.** `e2e/intxt/capture.md` and `capture-consent.md` run the real binary and real git hooks; the sandbox now puts the `day` bin dir on `PATH` so the hook resolves `day`. `intxt_cases` and the ordering test pass.
- **Socket path.** A node socket named by a 64-char id needs a short `XDG_RUNTIME_DIR`; `$TMPDIR` here is too long (>100-byte `sun_path`). Live runs used the real `/run/user/1000`; the blackbox sandbox uses a short `/tmp` dir.

### Private inventory and ordinary Git capture (2026-12-14)

- `day intxt capture recent [--limit N] [--json]` uses the remembered local capture drawer. It works outside a checkout, reads no turns or file objects, and creates no capture drawer. Worktree/sequence selectors survive further capture. The two limits are independent: operations are recent by recorded observation; session headers have no timestamp.
- The first ordinary commit after enable is recorded by `post-commit`. Enable takes a local comparison baseline without booting a node. Repeating enable keeps an existing cursor, or establishes one for legacy consent that has never observed a worktree. Re-enabling after disable keeps prior recorded sequences and skips the disabled interval. Both hooks respect per-worktree consent even though Git shares them across linked worktrees. An amend's `post-commit` provides the move and its later `post-rewrite` supplies the rewrite link.
- This does not watch files continuously or interpret work as a task. Do not supply the original log. `clean_projection_can_stay_owned_elsewhere_and_readable_in_the_intxt` verifies that a new clean doc can remain owned by its source drawer and be listed shared in the intxt. On the same real node, an intxt-only read handle sees the current and earlier projection heads but gets `Denied` for the known worktree, op-log, clone, repo and session IDs. This does not prove peer bootstrap, withdrawal or transport.
- Verification: 95 targeted tests passed, including real Git blackbox, legacy consent without a cursor and the projection probe. CLI reference and API snapshots checked; guardrails lint and doctor passed; focused clippy reported two existing ACP test warnings.

### Fixed retrospective association (2026-12-14)

- `day intxt associate <intxt> <selector> --repo <label> [--base <full-oid>] [--result <text>]` reads the exact numeric op slot through the private capture handle. It checks the recorded tip and base in the matching enabled clone, not the caller’s checkout or current `HEAD`. A normal one-parent commit defaults to its parent; other eligible Git moves need an explicit ancestor. The label is supplied deliberately; a reader needs independent access to the Git objects.
- The intxt owns its index. An independently owned clean projection document holds the range and optional result; the intxt lists it as shared. Each selection allocates a fresh source drawer for this local round trip. The Body points to stable, unpinned occurrence addresses, while the authored result pins the prior accepted version of the range. Association does not copy private capture links, local paths, raw refs, transcripts, packs or blobs.
- The Body append compares the heads it was read at. A successful supply followed by a conflicting append can leave a listed clean projection without a Body entry; it does not overwrite the concurrent author’s order. Allocation is still single-attempt; command-keyed datum writes are retried only with the same payload.
- Verified on one node: an intxt-only handle reads the clean projection at current and historical heads, but is denied reads of known private worktree, log, clone, repository and session IDs. The CLI blackbox and concurrent Body-edit test passed in the 98-test targeted run. This slice does not add withdrawal, `--follow`, or peer bootstrap.

### day_node holder under load (2026-12-12)

Running day_cli's suite beside intxt's on a loaded machine surfaced two failures in tests this work did not touch. Both were in `day_node::NodeDir::find_or_hold` and are fixed in `ef5d4f5a3`, each with a test that failed first.

- The connect deadline wrapped this process's own boot, so a slow boot was cancelled at 60 s and reported as "stayed held by another process". The deadline now bounds only the waits on another process.
- A client whose connection sat in the backlog of a holder closing its listener got `Connection reset by peer` on its probe request and failed, because only a failed connect counted as a leaving holder.

`in_process_cases` and `serve_cases` then passed in 131 s and 137 s, over nextest's default 120 s kill, so the blackbox directories have the `long_test` budget in `.config/nextest.toml`.

A third failure stayed after those: `parallel_commands_all_succeed` hit the 60 s `CONNECT_DEADLINE`. The error now names the wait it cut short (`13e665cfd`), and it read "another process did not serve its socket": a command waiting on a holder that was still booting. The test takes 5 s alone, 30 s beside the other blackbox tests and 55-78 s beside the day_cli and intxt suites. `.config/nextest.toml` now runs at most three blackbox tests at once; the same run then passed 51 of 51. Whether 60 s is the right deadline for a person's machine under load is the node owner's call.

**Open, not intxt's to fix: the secret store is chosen per process.** One run failed five blackbox tests at once with "the identity key of node … is not in the keyring" straight after `node init`. `secret_utils_rs::store::platform_store` tries the Secret Service, then a systemd-credentials directory, then the kernel keyring, and takes the first that answers. `gnome-keyring-daemon` was not running and was activated by that run (its start time is the run's first second). The processes that asked during activation fell back and wrote node identities under `~/.local/share/secret_utils_rs/credentials`, which was created in the same second; later processes got the Secret Service and found nothing. A node's seed can therefore land in a store the next command does not look in. Four test seeds remain in that directory. Raise with whoever owns `secret_utils_rs`.

## Coordination before submission

- **Nodules:** clarify collection-level add/remove guarantees, owned-create retry, Relay-only child links, retention and the two-drawer case. Prefer Cabinet-level contract tests over product code that understands Keyline.
- **Claytxt / MVP marshal:** confirm integration and submission bases; the per-process secret store above and the 60 s connect deadline need an owner; settle how a bundled review micro gets schema availability, per-drawer consent and scoped byte reads. Keep the three-node canary. Identify who owns the native-to-web invite and attachment path. Do not treat note sync as attachment proof.
