# intxt MVP ledger — live work on webnodes

Status: Active. Operator decisions, proposed implementation and evidence are distinguished below.
Owner: intxt implements the product; claytxt marshals the MVP integration; nodules owns Cabinet and node contracts.
Updated: 2026-12-24
Scope: The first intxt delivery on the drawer MVP. Continues D1–D101 from `8e6700d2:docs/scratch/intxt-ledger.md`. Read this before the November handoff.

## Thursday 2026-12-24 — review one real agent session

**Acceptance:** A reviewer opens a shared link in a fresh browser, accepts the intended access, and can answer “why did this change?” from the original request, the agent's response, a relevant tool result and the actual committed diff. They can check the records themselves. No CLI, checkout, forge account or write permission required of the reviewer. This replaces the next [forge reader](intxt-forge-mvp.md) milestone for this week, not the longer-term product goals below.

### What Thursday must communicate — ledger audit, 2026-12-24

The ledger records the acceptance test (above) and D112–D117, but not a separate audience-takeaway list. The goals implicit in those decisions are:

1. A real agent change can be reviewed from the request, the agent's stated purpose, a relevant result and the committed diff — not from the final patch alone (acceptance; D112, D114, D117).
2. Capture is broad, publication is selective, and absence is explained: private capture is not shared, and withheld material is named as withheld (D116).
3. Stated intent is the agent's own account during the work, not inferred hunk authorship or causality (D114, D117; gate 4).
4. The published records can be inspected directly (View source; gate 4).
5. A reviewer needs no CLI, checkout, forge account or write permission; access is read-only and scoped (acceptance; D112).
6. Claytxt's platform demonstration is separate (D112); intxt only has to arrive through it legibly.
7. Thursday is a proof of the *idea* for a technical audience, not a technological proof of concept or a handoff of the CLI: one prepared intxt, opened from a shared link, browsed read-only (operator rough copy, pasted 2026-12-24). Forge interaction and cross-repo composition are explicitly not the point; the code can stay where it is.
8. The deeper claim is malleability: intxt is an open, shared vocabulary over JSON records, and the shipped reader is only one projection of it. The intended beat is *same data, two views* — a rich view and a generic/source view of the same records, unchanged.
9. Sync (peer-to-peer with encrypted relay backups) belongs to the claytxt/nodules demonstration; the intxt lane should not spend Thursday re-proving the platform. Git backed by drawers is a stated direction to mention, not something to demonstrate.

Standing against those goals, from the 2026-12-24 rehearsal screenshots:

| Goal | Standing | Evidence |
|---|---|---|
| 1. Answer “why?” | **Partial** | The request, decision and failing test are present, but the opening screen is tool rows for a withheld listing and a file read; the decision sits below routine inspection with no stronger hierarchy. |
| 2. Selective publication | **Met in data, weak on screen** | The dump audit is clean and withheld parts are labelled, but the label appears inside a mundane tool row rather than in the intxt's opening summary. |
| 3. Intent without attribution | **Met** | Intent lines head their steps; nothing claims a turn caused a final hunk. |
| 4. Inspect records | **Met** | View source shows the same 9 records; it is a raw JSON wall, acceptable after the story, not as the story. |
| 5. No CLI/checkout/forge/write | **Met for sessions** | The rehearsed path works read-only; the dead **Pull requests** control (“Node unavailable” on this build) undermines the claim. |
| 6. Arrive legibly through claytxt | **Partial** | Link → admission → grants works on one machine, but the reader opens inside Layout chrome, grants are identified by drawer id, and a resize returns it to the list. |
| 7. Prepared showcase, read-only | **Met in substance** | One real prepared intxt opens from a link with no CLI, checkout or forge account; the Layout/panel chrome around it still reads as a product shell rather than a showcase. |
| 8. Same data, two views | **Partial** | Rich reader and View source exist, but source is a JSON wall: it proves inspectability, not yet that another projection can be built over the same records. |
| 9. Sync / Git-on-drawers | **Not an intxt-lane claim** | Local same-machine sync only is proved; encrypted relay backup on audience devices and Git-on-drawers remain claytxt/nodules or future work and should be mentioned only as such. |

Phone diffs are the clearest failure under goal 1: at 420 px wide the changed lines are clipped at the card edge, so the actual committed change cannot be read on the device the long-term goal names (below). Desktop diffs are legible.

**Highest-impact reader work, in order:** (a) make the opening screen the intxt's story — title, request, stated intents, decision, evidence, committed change — with routine tools collapsed to timeline rows and provenance metadata (session id, model, tokens, working directory) moved to details; drop the duplicate **All** tab in favour of one scroll with jump links; (b) make compact diffs readable (wrap or otherwise fit the changed line, with the exact patch still in View source); (c) state publication at the top (“published excerpt, N parts withheld, private capture not shared”); (d) remove dead ends from the demo path (forge control on builds without the service, drawer id as the only grant label); (e) make the second view a real projection, not only raw JSON — e.g. the same records as a timeline or generic record cards — so the malleability claim (goal 8) is shown, not asserted. A purpose-grouped guide (D113) is distinctive but comes after the story is legible without it.

**Demo sequence:** hook on the familiar gap (a PR shows what changed, not why an agent changed it) → the prepared intxt itself → request → agent's stated intents and decision → evidence (failing test, edits, passing run, commit) → committed diff, with Git left where it is → selective publication (what was withheld, and that absence is labelled) → same records in a second view, then View source → one-sentence coda on sync/Git-on-drawers as claytxt/nodules territory and a stated direction. Forge browsing, cross-repo composition, grants plumbing and panel chrome stay out of the narrative.

### Decisions — operator, 2026-12-20

- **D112 — Sessions first.** Prepare one real intxt with our own tools. Ship a read-only Daytxt micro for Thursday, not an editor. Keep the existing capture UX. Show the session, commits, changes, supporting evidence and the published JSON. Claytxt's separate demonstration covers platform novelty. No new forge workflow, sync showcase, comments or approval flow here.
- **D113 — A guide reorganizes the diff.** An optional, unstable experiment: put actual hunks from different files together by purpose. Prose and links alone do not qualify. A guide author can group hunks without claiming which turn caused them. Cut guides rather than block session review.
- **D114 — Capture purpose during work.** Preserve the structure the agent already expresses, at minimal token and interaction cost. A section need not be a task. It can be related to a request or task later. Do not require a second agent to reconstruct the session. The mechanism, attribution quality and cost are unproved; none gates Thursday.
- **D115 — Section structure is hierarchical and open.** Sections may contain subsections as the worker finds useful. Do not prescribe a fixed hierarchy, cadence or shape: give the agent a concise statement of intent and let each agent or model choose its own usage, then experiment and correct abuse through observation. The encoder should accept whatever nesting a worker chooses. Not a Thursday gate.

### Open work, ordered by risk — intxt proposal, not completed proofs

Start 1 and 2 immediately and in parallel. Use the same small, safe example across the gates. Record the revision, reproduction steps and observed result here as each passes, not private content or invite credentials.

**1. Get material before it disappears (intxt, Dec 20).**

- [x] Build this checkout's `day` (`cargo build -p day_cli --bin day`), put its directory on the producer's PATH for Git hooks, and use a dedicated node and consented checkout. `day intxt install`, `day intxt capture enable`, then launch the agent **from an ACP client** through `day intxt record acp -- agy acp`. Git hooks alone do not capture this conversation. `day intxt new` can happen after capture.
- [x] Record a real request, edit, failing or diagnostic result, fix and test. Inspect actual `promptTurn` values for ordered messages, calls and available output/diffs; `capture recent --json` only inventories headers and operations. Verify the recorded Git base/tip. If using a prior export, first check for actual tool events; mark excerpts and omissions. A text-only shakeout cannot supply missing calls or causes. Do not build a universal importer.

**2. Prove the cold reader before building screens (intxt with claytxt and nodules, Dec 20–21).**

- [x] Ask claytxt for the integration revision, link → admission → open-intxt route and reload behavior. Ask nodules how to make the native record schemas readable on a fresh webnode and read a supplied document and patch under a single drawer grant. These are requests, not confirmed dependencies delivered by either lane.
- [x] Create a native intxt with a safe turn and a small fixed comparison. Try it from a fresh browser through the **actual micro**, first denied, then admitted and granted read access, then reloaded. Check title, turn, tool result and exact patch bytes against the producer. Deny a known unrelated document and writes. Host operator reads, Lab's broad grants and successful note sync are not substitutes.
- [x] Resolve the data path first. At `5a30c5f06` the [micro manifest](../../src/micro_intxt_manifest/lib.rs) requests only forge methods; native [record installation](../../src/intxt_nodule/lib.rs) is separate. Exercise scoped drawer and datum reads using the [Clay tests](../../src/clay_node/e2e/scoped_drawers.rs) as precedent. Separate membership, micro consent, schema availability and bytes still arriving when diagnosing failures. Escalate a missing host contract immediately with a minimal reproducer.

**3. Publish only the selected work (intxt, Dec 20–21, feeds gate 2).**

- [x] Extend [association](../../src/intxt_nodule/association.rs) beyond external Git ranges and results. `SessionEntry` is [declared](../../src/intxt_core/lib.rs), not a publication path. Reuse the clean projection and ordered Body. Make a fixed, separately supplied excerpt with public identifiers and local references remapped. Explicitly select outputs and patches. Audit the serialized records, including paths, extra fields and references, **before the first shared write**. Never publish the private original and filter in the UI.
- [x] Verify a reader cannot see a private control turn, local paths, unselected output or subsequent private edits, including through View source or earlier shared heads. Prove both native scoped reopening and the independent browser read in gate 2.
- [x] Supply one pinned patch and commit metadata. `associate` today sends IDs, not bytes. Try the [existing patch reference](../../src/intxt_core/work/entry.rs) with a scoped blob read first. If that path is unavailable, test a separate bounded, explicitly experimental text artifact for a small public diff; don't overload the blob field or silently truncate. Measure a representative turn and patch through the guest, not just a toy note.

**4. Finish the reader (intxt, Dec 21–22).**

- [x] Show original requests and replies in order, expandable tool activity and evidence, available intermediate edits distinct from the committed diff, commit/file navigation and View source for the same published records. Preserve the reviewer's place between views. Label authored links as such; show missing records as gaps, not empty success. No inference of final hunk authorship. The direct route to a turn is deferred (below).
- [x] Prove one real patch renders in the web guest early. The committed patch renders through `pierre_diffs_dioxus::FileDiffView` in the guest (Unified by default, Split optional), with per-file filter chips when a commit touches several files. **Guide (experimental)** is cut for Thursday (D113).

**5. Rehearse the published example (Dec 23).**

- [x] Freeze the selected material and rehearse the audience link from a clean profile. Done on 2026-12-24 after merging claytxt's Thursday drawers (below): the link, admission by a native operator, grants, reading, reload and a return visit all pass on one machine over a loopback relay. A second machine or a public relay is not covered.

### Thursday progress evidence (2026-12-20, uncommitted)

**Real material.** One real ACP-captured turn in the disposable `example/slugify` checkout: request to fix `slugify`, seven ordered tool calls (list, read, failing `node --test`, edit, passing `node --test`, commit), agent reply and commit `e900685d0cc42b049c162557811ff5bf89bc99c3` with a one-line patch. The private capture document remains private; nothing from it is copied into this ledger.

**Selective publication.** `day intxt associate-session` reads one private session under the capture handle, requires explicit `--turn` and `--output` / `--diff` selections, remaps the private working directory and session id, audits the serialized public values against private markers, and publishes only a validated `SessionExcerpt` plus optional commit metadata and an inline `text/x-diff` blob. Oversized outputs, diffs and patches over `MAX_EXCERPT_TEXT_OCTETS` (512 KiB) are refused by unit test rather than truncated. The published intxt “Fix slugify edge cases” has a fresh separately owned projection document; the private capture drawer is never shared or copied.

**Cold browser proof against the real micro.** On `mothership-alpha`, a fresh headless Chromium profile booted the real `daytxt_web` shell and node worker, joined the Lab invite over the loopback relay, and the native operator admitted the pending bid. Observed sequence:

1. Before any `dayframe.intxt` grant, Sessions showed **Not granted yet**.
2. Granting only the three Cabinet read methods still showed **Not granted yet** and listed no intxt.
3. Granting read on the one published intxt drawer listed “Fix slugify edge cases”; opening it showed the request, agent reply, failing and passing tool results, commit metadata, per-file patch section with the exact fixed line, public cwd `repository`, and no private path or capture id.
4. Expandable tool details hide and restore the tool result; the committed patch hides and restores its `slugify.mjs` section; authored links appear only as labeled text (the label `` `slugify` `` in backticks followed by `→ file://repository/slugify.mjs#L1-L3`) with no anchor to open.
5. View source showed 9 accepted public records: `org.example.intxt`, `title`, `body`, `work.sessionEntry`, `work.agentSession`, `work.promptTurn/turn-1`, `work.gitCommitEntry`, `daybook.blob` and `work.gitCommit/e900685…`; no private cwd or private capture id appeared in the JSON.
6. Switching to Changes and back kept the open intxt, View source and collapsed detail in place.
7. A page reload returned a cold shell with the same grants and reopened the same intxt and 9 source records.

The browser proof ended `PROOF_OK` with no page errors. The temporary proof script ran from the remote worktree and is not part of the tree.

**Local verification.** `cargo nextest run -p intxt_capture -p micro_intxt` 114 passed; `cargo nextest run -p intxt_nodule --lib` 17 passed (including the scoped session e2e that denies known private capture ids and the oversized-output/patch refusal test); `micro_intxt_manifest --features authoring` 2 passed; targeted clippy on the six touched crates exited 0 with only the existing `day_cli` large-enum warning; `cargo x guardrails lint`, `api --all --check` and `doctor` passed. ACP plan updates preserve each live plan change in event order as `Window::Plan` and are covered by `plan_switches_inside_one_turn_keep_their_event_order`.

### What a recording says about each step (2026-12-22, uncommitted)

The first reading of our own published session could not answer "what command was that?" or "what did you leave out?". The survey behind the shapes is [intxt-lexicon-research.md](intxt-lexicon-research.md), with the records drawn out.

- **D116 — Recorded in full, published by choice, absence explained.** A tool call records its name and its input (as JSON text, since a tool's input has no schema of ours). `associate-session --input <turn>:<tool>` publishes one, as `--output` and `--diff` do. What the original had and the author did not select is listed in `withheld` on the session, turn or call; what the tool never reported is not. The marker says that something existed, not what or how large. A turn's `seq` keeps its private value, so a gap in it shows where a turn is missing.
- **A title can leak its input.** `agy` titles a shell call with the command. A title that repeats a withheld input is replaced by the tool's name and marked too. The home directory is remapped to `~` and joins the audit markers.
- **D117 — Intent lines carry D114.** The agent writes `Intent: …` on a line of its own in its normal reply; both recorders move it into a message of kind `intent`, and the reader makes it the heading of what follows. `day intxt record intents >> AGENTS.md` prints the request. Text was chosen over a command or a tool because every harness already delivers it in order with the tool calls, and nothing has to be installed or permitted. Flat for now: D115's nesting is open.
- **Model and tokens per turn**, in ACP's draft meaning (input includes cached). ACP sessions record the model only: agents fill the draft usage inconsistently (`agy` leaves cached input out).
- **Trial (2026-12-22).** `agy acp` 1.5.16 fixing a small duration parser, recorded through `day intxt record acp` in a repository whose `AGENTS.md` holds the instruction: 24 seconds, 6 tool calls all with name and input, 3 intent lines at the right places (look, change, verify). Each says *what* clearly; the *why* is thin ("so I can see the current contract"). The task left little to decide, so this is not evidence either way about harder work. Published with one input, one output and one diff selected: the rest reads as withheld, and no private path, session id or turn id is in the published document. The trial is what showed that message ids still carried the private turn id, and that `record intents` refused to run without a node; both are fixed.
- **Two recorder faults fixed.** A reply to any client request the recorder does not follow (`session/set_mode`, `authenticate`) ended the recording. `agy` gives parallel tool calls one shared id, so the second replaced the first; the later one is now recorded as `<id>.<seq>`.

### Operator call (2026-12-22) — freeze data for Thursday, improve the reader UI

- **Schema, capture and selective publication are frozen for Thursday.** The data path covers what a reviewer needs to answer "why did this change?"; post-Thursday schema items (`text` datum, shared diff states, permission decisions, comments, identity) stay deferred.
- **Fixing Cabinet's `any`/`unknown` datum** (round-trip test, float/`$`-key/integer limits) is worth doing on the nodules lane after Thursday; tool inputs stay JSON text and do not block on it.
- **Next value for this lane:** improve the `micro_intxt` reader UI — real diff viewer (`pierre_diffs_dioxus::FileDiffView`), rendered Markdown messages with inert authored links, calmer hierarchy and default density aligned with the claytxt design language, and file/diff navigation — then re-record and freeze the Thursday demo intxt, prove it cold in the browser, run the Gate 5 clean-profile rehearsal, and commit the stack.

**Remaining gaps / cuts.**

- **Guide (experimental): cut for Thursday (D113).** No guide renderer was built; the immutable patch renders in file order through the reader. Revisit only if the hunk-grouping experiment can show actual hunks from different files by purpose without blocking session review.
- **Direct route to a specific turn:** the direct route to an intxt root is now implemented through the generic shell document opener (below); a deep link to a particular turn within the intxt remains open for the next slice.
- **Cold audience link: fixed by the claytxt merge (2026-12-24).** On 2026-12-23 a native issuer never listed a browser's bid. With `2ab7b5ce1` merged it does, and `day` admits the browser in about 3 s.
- **Peer/withdrawal coverage:** this proves native producer → relay → fresh browser reader and scoped denial of private capture ids on one node pair; it does not prove withdrawal-after-share or historical-head retention.

### Thursday demo material and rehearsal (2026-12-24, `integration/intxt-claytxt-thursday`)

**Merges.** `98bdf2631` merges the first claytxt Thursday drawers; `669153378` merges `origin/demo/claytxt-thursday` at `5e47da557` (the botanical look, Cabinet, People as a drawer tab). `demo/intxt-pre-claytxt` keeps the tree from before the first merge. Publication founds the excerpt whole in one command-keyed call and shares it into the intxt, so its records name each other through `self`.

**Material: Cap Retry-After waits at maxDelayMs.** A disposable two-file repository (`retry-after.mjs` and its test), recorded through `day intxt record acp -- agy acp` with `day intxt record intents >> AGENTS.md`. The request asks for a decision: honour or cap a `Retry-After` above `maxDelayMs`. One turn, ten tool calls, four intent lines. The agent added a test and saw it fail (`3600000 !== 30000`), changed the source, ran everything and committed both files (`13fe267`). Published by explicit `--turn`, `--input`, `--output` and `--diff` into drawer `zBoATEfdhvVSv15n1EFRrok1ZgccWxVZnJHyvVW3soV6P` (index `zGbMXgvuG6hcWxqzK21w6i5xJuQr37hqNYqA8bciqKKDi`); the inspection calls stay withheld and say so (13 withheld markers across the dump's withheld lists). A dump audit found no private session or turn id, working directory, capture drawer id or absolute path. The material of the earlier rehearsal was lost with its session's temporary directory; this replaces it.

**Reader.** The panel opens on the shared intxts and mounts the forge browser only when **Pull requests** is pressed. The list says these are ordinary Cabinet documents in drawers shared with the reader, read on this device; an open intxt names its drawer, its sharing (read-only) and its record count. View source opens with the documents behind the page — each document with its datum keys — above the raw records as served. Turns count from one with a time to the minute in UTC. Diffs follow the shell's colour scheme.

**Rehearsal.** The site built from this tree with its loopback relay, a native producer on that relay, headless Chromium. A first visit (new profile, new invite) and a return visit both pass with no page error, including an offline refresh of the open intxt and a resize across the compact breakpoint (the reader reopened itself from its list); step results are in [intxt-evidence/browser-proof.json](intxt-evidence/browser-proof.json), with screenshots beside it.

1. The invite leaves the address bar (the `?enable=all` query survives), the preview shows the title and summary, and nothing is sent before **Request to join**.
2. The native operator admits the request in seconds, and the drawer arrives as **Can read** without a refresh.
3. The reviewer grants Intxt its three reads and the one drawer. **Grant everything it declares** is not that: it adds the forge's reads and leaves the drawer out.
4. The intxt is listed and opens with no record missing. Both committed files lay out at 1280 and 420 px wide with no overlapping row and no sideways page scroll. View source holds 9 records and no absolute path.
5. With the browser context offline, refreshing the open intxt still answers from this device's node. A reload, and a second visit in the same profile, reopen it with no new invite or grant.

**Known rough edges.**

- Node access lists drawers by id only, and a fresh node lists its own beside the joined one. The reviewer has to be told which to grant.
- Crossing the shell's compact breakpoint (a resize, perhaps a phone's rotation) puts the reader back on its list; the rehearsal reopens it. The cause is not confirmed; a remount of the panel is the likely one.
- At phone width the committed diff's long lines are clipped at the card edge. The exact patch is in View source, but the diff itself cannot be read there yet.
- A site built without `BIG_NDK_TS_RUNTIME` ships no forge service, so **Pull requests** answers *Node unavailable*. The rehearsed site is such a build, and `src/daytxt_web/e2e/intxt.spec.ts` has passed there only up to that point.

### Generic document opener and addressed intxt view (2026-12-24, `db7a50682`)

**Operator direction.** Claytxt owns the final build; Intxt stays a guest like Themes. The main shell (`daytxt_core`, router, tools) contains no Intxt names, schemas or dependencies. For Thursday, skip host-brokered reads, chunked callbacks and permission delegation: the guest keeps its existing Node access grants and reads records through its own node calls, while the shell passes only document/datum coordinates.

**Generic seam.** `micro_shell_manifest::documents` defines `Openers` (`Opener { title, view }`, keyed by datum tag), `OpenedDocument { document, datum }`, and the generic tool contract `org.example.dayframe.documents.open.v1` contributed by `dayframe.documents` (view `document`). The shell manifest declares the collection; the generic `dayframe.documents` micro contributes the **Document** panel, reads openers optionally, matches the address datum tag to an opener, shows **Open with {title}**, and mounts the provider's `PresentationSlot` inside the shell's `PanelPage`/`AppBar`. The addressed view therefore does not draw a second app bar.

**Intxt side.** `micro_intxt_manifest` registers view `document`, contributes the opener keyed by `org.example.intxt`, contributes its panel to the shell's `panels` collection as **Intxts** in the sidebar, and bumps its package to version 4; its document-input schema is `org.example.dayframe.intxt.documentInputs`. The reader opens directly from the passed coordinates (`ReaderState::opening(summary)`), loads title, description and records itself, and when addressed suppresses the drawer listing chrome while keeping its reader controls. The web e2e helper now opens intxt through the sidebar's **Intxts** destination.

**Fresh rehearsal.** [documents-opener-proof.json](intxt-evidence/documents-opener-proof.json) records the run and screenshots: `documents-opener.png`, `addressed-story.png`, `addressed-failure.png` and `addressed-phone.png`. Built from `db7a50682` and served through the arena preview proxy (`http://turn17-a--8ad3a67c.localhost:6767`) against the loopback relay, with a fresh disposable retry-after demo node and a fresh browser context. Invite preview/join/admission, grant all declared + drawer, direct intxt URL → **Open with Intxt** → addressed story all pass; assertions confirm title and failing output visible, one shell app-bar `Intxt` title, no listing chrome, reload/reopen and phone viewport; `errors: []`. The invite token is not committed.

**Known rough edges for this path.** The Intxt package still needs `?enable=all`; **Grant everything it declares** still does not grant the demo drawer (the rehearsal grants that drawer by id); the direct route addresses an intxt root, not a specific turn; the rehearsal uses a loopback relay on one machine. The site build has no `BIG_NDK_TS_RUNTIME`, so **Pull requests** remains unavailable on this build.

### Why this changed — separate experiment, not a Thursday dependency

Recover `8e6700d2:docs/fdrs/010-why-this-change.md` and `8e6700d2:docs/scratch/intxt-fencing-experiments.md` (D73–D75). A **fence** marks a span of session events. Keep *purpose* (what for) distinct from *stage* (research, implementation, verification). Neither a span nor a guide is evidence that a particular edit survived into a final hunk.

**First information loss to test:** the [ACP recorder](../../src/intxt_capture/acp.rs) replaces `session.plan` on each update and emits the latest plan at a boundary; [recording](../../src/intxt_core/client/record.rs) writes `plan/main`. Two task switches inside one turn can disappear before storage. Document history cannot recover an update never written. Preserve a consented example of the source events early if available.

- [ ] Replay a single turn with an A → B → A switch interleaved with tool starts and completions. Compare the captured sequence to the source. Test a call finishing after a switch, no active item and several active items. Preserve uncertainty; don't relabel earlier calls from the final plan.
- [ ] First try observing existing plan changes in event order (no extra agent work). Compare with an optional, effect-free section marker only on purpose changes when plans are absent or ambiguous. Allow later links to the verbatim request; no per-call explanations. Measure missed/wrong boundaries, unassigned calls, extra tokens, tool round trips and manual corrections against a small human-labelled sample. Stage inference alone cannot tell us purpose.

**Decision record policy (proposal):** keep the demo cuts and results here. Update the feature design after the experiment. Write an ADR before making durable cross-client promises about event identity/order across resume, correction and provenance of spans, or stable hunk anchors across rewrites. If gate 2 needs a new authority or distribution contract, settle it with its owning lane before implementing it. Don't freeze a demo encoding as architecture.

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

Integrated with the drawer hosting merge: `Native::create` keys both allocations by the command it is given, and sharing a document across drawers first includes the target drawer in the source at Read, because Cabinet lets only the target realm sign its listing.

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

### Explicit Git continuation (2026-12-14)

- `day intxt associate … --follow refs/heads/<name>` opts that occurrence into all future direct commits on one named branch in the selected, enabled worktree, regardless of subject. Start from a current recorded ordinary commit. Association without the flag stays fixed. `day intxt unfollow <intxt> <entry>` stops this node submitting future updates to that occurrence; it does not retract past writes, cancel already submitted writes or revoke access.
- Follow is per destination and occurrence. The node keeps the binding and checkpoint in a private local file. A recorded move must be the next event on the named branch’s reflog and a one-parent commit whose actual parent is the published tip. A checkout or unrelated branch does not advance the range. Reflog loss, merges, rewrites, resets, a changed consent interval or lost projection authority require a new selection. A reset back to the same SHA is not proof of continuity.
- Private capture commits before follow runs. An update compares the existing range and document heads, changes only the tip and checkpoints only after a write receipt or a read of the exact expected successor. The stable entry can move within Body; the authored result remains pinned to the original accepted heads. Follow is driven by capture observations, not a filesystem watcher or a background synchronization promise.
- Dogfood on a disposable node and checkout: associated the first captured revision of an operator runbook (`e05cd04a`) from outside the checkout, then saw the follow-up edit (`f30adab7`) at the same entry address and the same fixed result. After `unfollow` and a node restart, another runbook commit (`4c91a1ac`) appeared in private capture but not the projection; the result still matched. The 98-test targeted suite also passed, covering exact log replay across shards, a lost write reply, an unchanged nested Body and scoped denial of known private documents after continuation. This verifies the local operator round trip; independent-node handoff and webnode review remain separate milestones.

### day_node holder under load (2026-12-12)

Running day_cli's suite beside intxt's on a loaded machine surfaced two failures in tests this work did not touch. Both were in `day_node::NodeDir::find_or_hold` and are fixed in `ef5d4f5a3`, each with a test that failed first.

- The connect deadline wrapped this process's own boot, so a slow boot was cancelled at 60 s and reported as "stayed held by another process". The deadline now bounds only the waits on another process.
- A client whose connection sat in the backlog of a holder closing its listener got `Connection reset by peer` on its probe request and failed, because only a failed connect counted as a leaving holder.

`in_process_cases` and `serve_cases` then passed in 131 s and 137 s, over nextest's default 120 s kill, so the blackbox directories have the `long_test` budget in `.config/nextest.toml`.

A third failure stayed after those: `parallel_commands_all_succeed` hit the 60 s `CONNECT_DEADLINE`. The error now names the wait it cut short (`13e665cfd`), and it read "another process did not serve its socket": a command waiting on a holder that was still booting. The test takes 5 s alone, 30 s beside the other blackbox tests and 55-78 s beside the day_cli and intxt suites. `.config/nextest.toml` now runs at most three blackbox tests at once; the same run then passed 51 of 51. Whether 60 s is the right deadline for a person's machine under load is the node owner's call.

**Open, not intxt's to fix: the secret store is chosen per process.** One run failed five blackbox tests at once with "the identity key of node … is not in the keyring" straight after `node init`. `secret_utils_rs::store::platform_store` tries the Secret Service, then a systemd-credentials directory, then the kernel keyring, and takes the first that answers. `gnome-keyring-daemon` was not running and was activated by that run (its start time is the run's first second). The processes that asked during activation fell back and wrote node identities under `~/.local/share/secret_utils_rs/credentials`, which was created in the same second; later processes got the Secret Service and found nothing. A node's seed can therefore land in a store the next command does not look in. Four test seeds remain in that directory. Raise with whoever owns `secret_utils_rs`.

## Coordination before submission

- **Nodules:** integrate the agreed owned-create and replay API when available. Track withdrawal of supply, attestation narrowing, Relay-only child links and the two-drawer case. Prefer Cabinet-level contract tests over product code that understands Keyline.
- **Claytxt / MVP marshal:** confirm integration and submission bases; the per-process secret store above and the 60 s connect deadline need an owner; settle how a bundled review micro gets schema availability, per-drawer consent and scoped byte reads. Keep the three-node canary. Identify who owns the native-to-web invite and attachment path. Do not treat note sync as attachment proof.
