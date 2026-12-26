# PR marshal ledger

Status: active
Owner: nodules lane (PR marshal for every lane)
Updated: 2026-12-20
Scope: what lands on main, in what order, and what the operator reviews next, across all lanes' stacks

## Role (operator, 2026-11-25)

- The nodules lane is the PR marshal. It lands reviewed PRs, keeps every lane's stacks in shape, and tells the operator what is next up for review across all stacks, not only its own.
- Stack discipline it enforces on every lane:
  - each lane's work is a native GitHub stack (`gh stack`), not just PRs chained by base branch;
  - PRs are drafts by default (drafts skip CI since #105);
  - only cut points, a PR meant to merge together with everything below it, are un-drafted and greened.
- The operator reviews; the marshal merges. The operator's review mark is a PR number: everything at or below it in a stack is reviewed.

## Decisions

- **M1 (2026-11-25):** the operator reviewed the node stack through #199 (node-55). Land #105–#199 on main. Then land claytxt's three CI cuts, #384 → #385 → #386 (facet port, legacy crates out of the workspace, mltools out).

- **M2 (2026-11-25):** ignore PRs from lanes that aren't active: #47, #50, #52, #54–#62, #85, #117, #216. Leave them as they are; don't close them, chase them or queue them for review.
- **M3 (2026-11-25):** next review is node #233–#252 (node-56…76). #233 directly follows #199; the PR numbers in between belong to other lanes.

- **M4 (2026-11-25):** nothing reaches main before the operator reviews it. Lanes don't rebase or green ahead of review; drafts may sit for weeks. Flow: the operator names a section → the owning lane greens that section's tip → the marshal merges. This supersedes the earlier advice to intxt to rebase after #252 lands: it rebases only once its section is named.

- **M5 (2026-11-25):** ADR 056 (#395): mother and twin between nodes; member and anchor per drawer (an `anchors` datum, ADR 019's DrawerHome renamed DrawerAnchor); pin dropped. A grant does not change mirroring policy: ADR 052 §2 step 4 is dropped (relayed by claytxt), so drawer mirroring is not built in the micros nodule.

- **M6 (2026-11-25):** building ADR 056 (topology, anchors, peer policy) and the grant/invite system (invite tickets, `day peers add-card`) waits until the automata lane delivers keyline, i.e. the upstream keyhive/keyline move. The nodules lane builds it afterwards, along with the topology experiments harness.

- **M7 (2026-11-26):** the #114 header move goes to automata's cut A: a `nodule_wire` contract crate with the six header names and a typed `GuestAuthority`; service_core_rs keeps only generic named request metadata. The wire is unchanged.
- **M8 (2026-11-26):** dpaths is the focus. Slots use ADR 035's Go string-literal escaping (decided in the 2026-10-14 session; URL encoding was only a leaning in #47's FDR). The last dpaths working session was atuin 01a12c3170da7a6ebba4b41f1c08dbaa (2026-10-11/12).

## How to land a stack (learned 2026-11-25)

- A PR that belongs to a native GitHub stack can't be merged per PR: `PUT /pulls/{n}/merge` answers 403, "use the asynchronous merge endpoint".
- Use `PUT /repos/dman-os/townframe/pulls/{n}/merge-async` with `merge_method=squash` (and `sha=<head>`), then poll `GET .../merge-async/{uuid}`.
  - Merging a mid-stack PR merges every open PR below it, one squash commit per PR.
  - It refuses if any of those PRs is a draft, so un-draft the range first (`gh pr ready`). Un-drafting starts CI on each one.
- After a merge, GitHub rebases the PRs above it onto the new main and retargets the next one to main. The PR records can lag their branch refs for minutes, and a merge sent while a PR record still shows its pre-rebase head fails with "merge conflict". Wait until every PR's `head.sha` equals its branch ref, then merge.
- `gh stack merge <pr>` failed twice with "This merge could not be completed", yet one of those attempts did land #105 (af0f9a42); the async merge that followed added an empty duplicate commit (b36cfc3d, same tree). Use the async endpoint alone.
- The laptop's network to GitHub is unreliable: run `gh` on mothership with `GH_TOKEN=$(gh auth token -u dman-os)`. The active account there is Yohe-Am; don't switch it.
- **Never move a stacked PR's branch to commit that has nothing over its base.** GitHub then closes the PR and refuses to reopen it ("no new commits"), and a closed PR can't be removed from its native stack. That wedged stack #101 on 2026-11-25 (#112, replaced by #399).
- **A PR record stuck on an old head** (pushes dropped during a GitHub incident): push the branch back to the head GitHub has on record, then forward to the real tip. Each push is then processed. Moving the branch back one commit (`tip^`) is the dangerous variant above.
- **Closing and reopening a PR to resync it** fails once the branch has moved ("force-pushed or recreated"). Reopening needs the branch at the PR's recorded head.
- **When a native stack is wedged:** `gh stack unstack <n>` (merged PRs stay stacked), land one PR at a time with the normal merge endpoint (scratch `land2.sh`: rebase onto the new main, tree check before and after), then `gh stack link` the rest as a fresh stack.
- **Un-drafting for a landing starts full CI on every PR in the range** (`ready_for_review`). Cancel those runs as soon as the PRs merge. On 2026-11-25 the 46 un-drafted node PRs held the repo's runners for 3 hours (184 runs), and #386 sat queued behind them.
- **A run whose jobs never get a runner** (queued for hours, no runner assigned, while GitHub reports Actions operational) is cleared by cancelling it and starting `gh run rerun`. Check first that stale runs aren't holding the runners.
- Verify every landing by tree: each squash commit's tree must equal its layer's reviewed branch tree.

## Landing log

| When (UTC) | What | Main after | Notes |
|---|---|---|---|
| 2026-11-25 ~16:00 | #105 node-09 ci-drafts | af0f9a42 (+ empty b36cfc3d) | tree == reviewed tree |
| 2026-11-25 ~19:00 | #106–#199 (node-10…55), one squash per PR | ee20c626 | every step tree-checked; main tree a36abd5e == reviewed #199. #112 was closed by GitHub (see pitfalls); its change landed inside #113's squash. #399 was a replacement that GitHub marked "merged" into node-15 (a no-op). Stack #101 unstacked; the rest re-linked as **stack #408** (#233 → #352, 38 PRs). |
| 2026-11-26 | #423 mbx 1.30.0 → 1.31.0 (claytxt; flake.nix + flake.lock only) | 44f575a6 | operator OK'd it once CI was green |
| 2026-11-26 | #422 iroh-blobs fork on upstream 0.104.1 + bao-tree 0.17 | 5fea6f19 | big_blobs 189/189. The blob_discovery flake didn't reproduce in 20/20 runs (main and #422) once alpha had disk; seen only while alpha's disk was full. |
| 2026-11-26 | #384 → #385 → #386, claytxt's CI cuts (rebased onto 5fea6f19, plus clippy fixes and a pruned Cargo.lock) | 3623e2af, 81c4451d, fff2be53 | tree-checked per PR |
| 2026-12-19 | #164 → #538, stack 612, 85 squashes | 6a2266820 | #164 first, GitHub rebased 16, marshal restacked 68. Final delta from the reviewed tip: checks.yml only (retain main's dispatch fixes). 84 direct LGTMs including #538; #359 via #540. |

## Queue — 2026-12-20

- **First: protect unpublished work.** [Recovery inventory and demo dependencies](2026-12-20-recovery-and-intxt.md). Preserve the 13 local documentation commits above node-186, including ADRs 080–082, separately from browser network code. No resets, pruning or force pushes over original branches. Recover ADRs 072 and 073 by document, not by merging entire old branches. Reconcile 079 and the numbering collisions. P3N scanned: 98 more readable worktrees; see the inventory for the Cabinet, Clay, automata and workflow handoffs. The temporary archive does not preserve entire repositories.
- **Thursday 2026-12-24 goal (operator):** a usable link into private, editable shared content. Invite, admit, sync live, then retrieve an edit made while the reader was away **after the writer is gone**. Preserve browser state across reopening. First admission with the issuer offline is a separate scope decision. Neither GitHub nor capture is a release gate. Defer wflow review to later weeks. Keep the tested intxt integration intact. Use M4 on elected sections only; no blanket restack, merge or publication authorized.
- **Trunk:** the two runs on `6a2266820` both failed extended seeds 46/56/70 and timed out on 48/52 and heavy relay. PR checks omit extended seeds. Keep concrete fixes, test model changes and diagnostics separate. Do not infer that any one pending PR fixes them all.
- **Landing discipline:** both ready-for-review and subsequent synchronization can start new jobs. For 612 the second sweep compared PR numbers to head branches. Capture head refs and run IDs, cancel only the landing's PR runs, and verify queued and executing runs after the last restack. Never cancel trunk or unrelated work. Refresh reviews after a landing, including pending-at-first-read threads.
- **Deferred by the operator:** `Send + 'static`, closure APIs and Hive readability (#444/#448/#489/#494/#496/#517/#608); handle recovery (#505); migration/backcompat (#509); simulation fidelity (#508); cartridge lifecycle (#536). Revisit drawer architecture next week (#474/#476/#484): concurrent listing/delisting, revocation and role succession, including whether to return to Automerge rosters. Not a decision to switch. Keep #538's writing-drawer preference and invite doc-service questions with that discussion. A reproducible correctness failure is distinct from a wholesale redesign.
- **Small follow-ups, not one completeness stack:** CI coverage and Clippy split (#538/#502), remove generated Apalache logs (#510), dev profile (#494), validate #460 against current worker outputs, recover relevant #459/#480/#481 cases, check #477 scoped parity (CLI listing and dump already exist), reconcile #364 and #451–456 against current code; no OPFS catch-up from #488. See [review catalog](2026-12-19-stack-612-review-findings.md) §§3, 5.3, 11–12.

## Qualification and submission

**2026-12-20, marshal proposal.** Dialing first. [Runtime ledger](nodule-runtime-ledger.md#dialing-first-operator-2026-12-20) holds the technical decisions and test gaps. Claytxt owns deployment and platform Lab, intxt the review product and share experience, nodules node/sync qualification and PR ordering, automata production readiness. The P3N Keyline evaluation comparison is ours to coordinate, not a prerequisite to replay old automata work. Multi-tab is high priority if capacity permits; second public origin and presence are stretch. No other nodules showcase required.

**2026-12-20, operator alignment.** Use the pinned Forge MVP below as the common development starting point this week. The operator will coordinate that with the lanes; verify each handoff rather than assuming all worktrees have moved. Thursday's demo does not require landing on `main`. The large Claytxt review is a separate track; return to the concrete review cuts with the operator later. No blanket restack or workflow review this week.

**One tested combination, not another submission branch.** Keep `integration/intxt-forge-mvp` at `5a30c5f0658c3e99d476e00a0e8675797f66de83` (tree `8fdae8e791ff3e45903a12b636ab4c670c35e083`) as comparison zero. It already includes `54436865d` (Drawers) and `26a350706` (Clay contracts). Do not overlay those histories again or assume #604 is equivalent. The root checkouts differed (`4807c01fd` Clay, `5a30c5f06` intxt); peers and realm_dials matched bytewise, the site assembler, worker, shell and Drawers spec did not. Recheck at handoff.

1. Ask each owner for a preserved source SHA, its actual base and ordered delta not already present. Distinguish equivalent ports from new work. No dirty working tree as a release input. Marshal composes a disposable local qualification ref from the comparison point, applying only nominated node, Clay and intxt deltas in dependency order. Resolve overlaps once with owners (especially shell, manifests, worker, lockfiles); record resolutions. Never submit that ref, push directly to an integration branch, use it as a PR base, or reset the originals.
2. Record the exact resulting commit/tree, build flags and pins, artifact digests, hosting-node build, non-secret deployment configuration, browser versions, test evidence and previous working artifact. Run the Drawers canary, then real intxt link → bid → admission → edit → restart → reconnect and the missed-edit test through the candidate. Claytxt deploys the **same** qualified assets and checks the public origin with us. A changed tree or deployment config requires renewed evidence; a previous Lab run doesn't qualify intxt. This is not permission to deploy.
3. Map every accepted delta back to its owning review layer, including integration fixes. When moving the candidate to a new main, compare trees and rerun affected scenarios. A squash changes ancestry: `7a1309d0b` differs from `6a2266820` only in checks.yml; do not replay 612 or undo main's dispatch behavior. Preserve legitimate Daytxt CI changes separately.

**Submission order, subject to M4.** Refreshed 245 open GitHub PRs; all heads matched live refs. These are base links, not proof of native stack membership, approval, or a reason to green a draft. One linear draft stack per lane when submitted, rooted on `main`, small topical layers. Preserve existing reviews/refs until replacement coverage is recorded. No closing, retargeting, rebasing or ready-state changes on this proposal alone.

| Review section | Disposition |
|---|---|
| **Recommend first: #545 → #552 → #553 → #554** | SQLite resume order, separate tracing, applied heads, relay removals. Four PRs from main; elect #554 as the cut, then reconcile against squash main and green the tip. Not a claim to fix all trunk stress failures. |
| Node bridge and dialing | Next compare #557 against `fbbd6a087` / `044a23e3d`, account for `2582a8146` and `33de69f82`. Extract `cc9583759` and `4839cb7c8` once with the required fixtures; separate invite timeout, guest port and steward changes from `12a054116..4839cb7c8`. Build the planner, interrupted invites, hosting and progress as distinct review units on that foundation. Don't fork a second dialer on main. |
| Node diagnostics and docs | #542–544 is separate; #556 sits below #557, #558–562 continue through diagnostics/models and #563 docs. Don't ready #563 to land docs. Keep model changes and instrumentation separate; recover selected ADRs and ledger deltas in docs layers, preserving the unpublished node-186 range first. |
| Claytxt | #254 currently starts on intxt #321. The base walk to #604 is 156 PRs (36 intxt through #321, 120 Claytxt on that path; not every open Claytxt PR). Prepare a host-only cut on main once its actual node prerequisites land; reconcile tested Drawers and micro contracts with #435 and #582–604. Don't require the historical recorder as a submission dependency. |
| Intxt | Keep #123 through #409 as port inventory, not the release train. Map the selectively ported native work to its old reviews; separate the web product, composition and integration fixes. No automatic retirement of old PRs. Submit after the host APIs land. |
| Browser network, forge and wflow | #576–580 starts on `base/diag-heavy-lost-write-net`; extract the five layers without its diagnostic base. #564–570 follows #550; if needed before wflow, isolate the guest/forge section and required clock/packaging fixes. Don't pull #546–550 or all #571–575 forward for that. Wflow review deferred. |

**Re-cut check (2026-12-20).** GitHub reports #545 `CONFLICTING` against main. Its parent is the pre-squash `7a1309d0b`. I applied each `git diff --binary <commit>^ <commit>` in `git rev-list --reverse 7a1309d0b..4839cb7c8` order to a temporary export of main's affected files. At #554 (`12a054116`, four patches) all 21 changed paths matched the old cut; through the realm bridge (`4839cb7c8`, 14 patches) all 84 matched. Main's checks.yml stayed intact. That establishes content portability, not a rebase, build or test. Use the old-tip boundary explicitly, never an unrestricted replay back to the common ancestor.

**Clay side tips:** 134 open `stack/claytxt-*` heads, 120 on #604's path. Account for the other 14 by comparing the paths #380 → #397 → #414, #394 → #400 → #412, #394 → #401 → #429, #411 → #419 → #420 → #421 → #426, #417 → #424 and #417 → #432 → #433 → #438. These are PR-base edges; the tip tree may already contain equivalent work. Don't duplicate it or discard a side tip just because it isn't a PR ancestor.

## Historical queue (November; superseded)

1. #106–#199 (node-10 … node-55): un-drafted; waiting for GitHub's PR heads to catch up with the rebased branches, then async merge #199.
2. #384 → #385 → #386: rebase onto the new main. #384 fails clippy at `src/clay_rt_wcmp_wasmi/tests.rs:345` (`useless_conversion`: drop `.into()`), and the same failure carries up to #385 and #386.
2a. On the next restack, take intxt's 8f3464bd (on #310): `[builds.wasm32-wasip3]` with `default_features = false` in `src/big_blobs_core/guardrails.toml` (check-matrix on alpha passes; `check-matrix` takes `--package` and `--target`, not `--manifest-path`).
2b. Review follow-ups from #105–#199 (operator's comments; checked against node-102 on 2026-11-25), a follow-up layer on the node stack:
   - done on the stack: the local_state rename and dropping Kv (#112), the inline SQL out of the datum_ref tests (#106), the listener doc comment (#113), the headers catalog (#114);
   - to do: move the `x-nodule-*` headers out of `service_core_rs` (#114); rewrite the "person's nouns" doc at `big_cartridges_core/protocol/installs.rs:57` (#182, "unreadable slop"); a `node.json` setting for the blobs ownership window (#107); sweep "operation" → "method" in the grant docs (#108); eradicate non-domain NSIDs, node half (#108); a guardrail against inline SQL in Rust strings (#106); manifests for every cartridge in the repo (#170);
   - design questions back to the operator: #198 (`#net` covers only ipnet; permission iroh per p2p app?), #106 (steelman content-hashed datums), #107 (local file URLs / presigned reads for blobs; ADR 051 materialize).
3. Audit of every lane's stacks (native stack membership, drafts, red cut points): in progress.
4. Tell the operator what is next for review across all stacks.

## Lane audit (2026-11-25)

| Lane | Open | Native stack | Shape | Ready PRs |
|---|---|---|---|---|
| node | 84 | 3439256 (#101) | linear to node-94; then fans out (node-95..102 hang off node-94) | #199 (landing), #337 (CI re-running after rebase) |
| intxt | 53 + #310 | 3796684, all 53 | linear #123 → #388; #310 forks off intxt-34 (#290), outside the stack | none |
| claytxt | 82 | **none** | one chain #254 → #393, rooted on **intxt-37 (#321)**, not main | #344 (green) |
| automata | 19 | 3692939 has only #164–#188 (6) | #200–#291 base-chained on #188; 5 children fan out from #291 (#328–#331, #341 → #359) | none |
| old distributed-tasks | 8 | 1812399 | #54 → #62, 26 behind main | #54–#62 ready, no CI on their heads |
| singletons | #47 #50 #52 #85 #117 #173 #216 | — | on main | #47 #52 #85 (red E2E) #117 (4 red) #173 #216 ("CI only, do not merge") |

- claytxt (2026-11-25): it handed #384–#386 to the marshal. It will wait for intxt-01…37 to land instead of cutting onto main (its root depends on intxt's node-76 fixups), then `gh stack link 254 … tip` in one pass. #344 stays its cut point.

- **Critical path (verified 2026-11-25 with `git cherry`):** aa0fcdcc..intxt-37 holds 238 commits that are node-09…76 at their pre-rebase SHAs, plus 158 of intxt's own. Order: node #233–#252 (node-56…76) lands → intxt rebases intxt-01…37 onto main and greens #321 (its cut point) → #321 lands → claytxt links its stack and lands #344. intxt hosts its web viewer on the fixture until #381 (node-97) is on main.

- automata (2026-11-25): one linear native stack, #166 (164…205, 215, 291, 331, 328, 330, 329, 341, 359); the former siblings are chained by merge commits. Its cut point will be posted once #341 is green. Coming: an operator-approved service rework (drop Transport::Irpc; `protocol!` macro; wire renames blobs.put/read/stat → putBlob/readBlob/statBlob, dispatch.mintCapability → mintDispatchCapability; long_poll; iroh admission fix). Marshal's advice: land it after the critical path; the irpc removal and the iroh fix may be cut ahead on their own.
- automata (update, same day): no early irpc cut. Removing irpc gives 18 conflicts against node-102 (service_utils_rs/host.rs, service_client_native_rs/transport.rs), so both its cut points, A (irpc removal and the iroh admission fix) and B (macro and renames), wait for the marshal's ping after the critical path. The renames also include `blobs.mintCapability` → `mintBlobsCapability`. Cut A also fixes `service_client_core_rs/xrpc.rs` `decode_response`, which parses every response to a `Value` before decoding it (on main since #84).
- **Own violation:** the node stack fans out at node-94 (#352): node-95/102, node-96/97, node-98, node-99, node-100 and node-101 are siblings. Linearize it when restacking after #199.

Violations to chase:
- claytxt: no native stack, and its root sits on intxt's branch, so claytxt's cut point #344 can't land before intxt-01…37 do.
- automata: 13 PRs outside its native stack; five siblings fan out from #291, which a stack can't hold.
- Ready but not a green cut point: #47, #52, #54–#62 (no CI recorded), #85 and #117 (red), #216 (CI-only tip; should be a draft).
- Candidates to close (ask the operator): #50 (sketch/willow, 2026-09), #52 (likely superseded by #55–#62), #47 (dpaths, 2026-10), #85 (premise "land ahead of #84" is gone). #173 is subsumed by #151 (node-32 carries the same test fix): close it once #151 lands.

## Handoff (2026-11-26 night)

- **main = fff2be53.** Landed today:
  - #105–#199;
  - #423 mbx 1.31.0;
  - #422 iroh-blobs 0.104.1;
  - #384–#386.
- **Next review: node #233–#252** (stack #408), because it unblocks intxt #321 and claytxt #344.
- **Drafts of ours waiting on review:**
  - #395: ADR 056, ledgers;
  - #413: review follow-ups;
  - #418: the stale-ciphertext fix. Its hang test needs the 0.104 pin, which reaches it when its section rebases.
  - #431: the drawer-membership lost-wakeup fix, verified by claytxt (0/14 hung, against 6/20 before).
  - stack/node-108-dpath: the Dpath type and the dpath datum. Its lane may still be finishing; see its PR.
- **Next build:**
  - `day import` on top of node-108 (the plan is in the nodule ledger);
  - root-cause two big_node failures that also fail on base node-97: `an_installed_cartridge_is_ready_after_a_restart_with_its_settings_intact` and `disk_reopen_recovers_identity_drawers_documents_commands_and_index_cursor`.
- **With other lanes:**
  - automata: the x-nodule header move (cut A, a `nodule_wire` crate) after the critical path; keyline/big_repo is next in its order.
  - claytxt: mbx's live-target gc and rmeta faults are still open upstream.

## Open questions for the operator

- The empty duplicate commit b36cfc3d on main: leave it (harmless) or rewrite main?
