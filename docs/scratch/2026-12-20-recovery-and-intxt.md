# Recovery inventory and intxt release dependencies

Status: Read-only source inventory including P3N. Owner comparisons and durable backups outstanding. Release recommendations for discussion, not permission to ship.
Owner: nodules / PR marshal
Updated: 2026-12-20
Scope: Townframe worktrees, unpublished decision records, and dependencies of `integration/intxt-forge-mvp` after stack 612.

## Protect before rebasing

The current trunk is `6a2266820`. **Do not reset node-186 to its remote.** `git diff --stat b0d64e587..818ec8d66` is 13 local commits, six documentation files, including three accepted directions for the network. Their common checkout and its disposable worktrees are not independent backups. Preserve that range on a separate recovery ref before resubmitting the five browser network PRs. Also preserve unstaged files; a branch alone does not capture them.

| Record | Evidence / source to recover | Disposition |
|---|---|---|
| ADR 072, consumer-device secrets | `origin/stack/automata-138-secrets-adr` at `a4c484922`, `docs/adrs/072-secrets-on-consumer-devices.md`, blob `b6cee8235`. No PR found for that head. | Published, not on main. Proposed, not implemented. #461 is a separate keyring scratch design **depending on** 072/073. |
| ADR 073, drawers on Keyline | #457 `origin/docs/drawers-on-keyline` at `9c74f6640`, ADR blob `3433198f4`. #563 `1ab888200` has `c5d494bbe`. | Prefer #457's copy: #563 lacks the ten-line Dec 3 implementation notes. Compare both scratch ledgers and explainers too; the #457 ledger includes later test-port notes. ADR 077 on main already cites 073. |
| ADR 078, workflows | #550 `docs/adrs/078-wflow-runtime-architecture.md`, plus alternate `docs/adrs/078-portable-durable-workflow-runtime.md` on Alpha in `build/worktrees/wflow-05`, blob `db725bb84`. | Diff the alternate draft, plan and browser recovery spec before disposal. Reserve this number for wflow. |
| ADR 079, listings/removal | #563 `36a97982c` also amends ADR 022 and includes the Dec 8 plan. | The untracked **078** in nodules is the earlier numbering of this document. Compared both: ADR differences are number/link, plan also differs in metadata. Don't land duplicate 078, or pull in the diagnostic parent of #563. |
| ADR 056 amendment, 080 anchors, 081 dialing, 082 observation | `townframe-nodules` `818ec8d6655011ce498eccd767e1cf630a13c243`; blobs `e3c10fa9f`, `4410a50f4`, `ee1e03537`, `22742ffcb`. Same range updates `docs/scratch/{private-observation-ledger,nodule-runtime-ledger}.md`. | Not reachable from any current origin head/tag. Keep the decisions and their evidence together; apply only the ledger deltas to current main. 080/081/082 are not claims of implementation. |
| intxt | `origin/stack/intxt-57-app-structure`: ADRs 036, 039–041, 052 and FDRs 006–008, 010. #321 already contains those FDRs. | Reconcile identifiers, especially ADR 039 (browser runtime), ADR 052 (micros) and FDR 006 (shell grammar) on main. The application branch is not a substitute for these records. |
| Clay | ADRs 054/055/057–059 on `26a350706`; #582 starts the newer review section. | Include docs in the review cut. The modified 059 seen in local Clay has a blob reachable on GitHub. |

### What was searched

- Initial snapshot: 79 valid local worktrees under `/mnt/n1p3/repos`, plus 18 directories with broken `.git` pointers (checked the on-disk Markdown separately). Included `.worktrees`, `.claude`, `.agent-duel` incl. retained trash, sibling integration and standalone worktrees. Excluded unrelated `site`, Git internals and dependency/build caches. Generation directories are live: some disappeared and new ones appeared after enumeration.
- Alpha via `dman-os@mothership-alpha`: 39 Townframe trees under `~/repos`, 54 additional registered under `~/build/worktrees` and `~/scratch`, plus `~/build/worktrees/wflow-pr2-DUtiJS/tree`. **173 readable worktrees overall**. No edits in other checkouts.
- Compared working ADR/FDR blobs and branch/worktree commit IDs to `git rev-list --objects` on all 659 live GitHub head/tag entries; all the tips were available locally. Compared tracked/staged changes and non-ignored untracked names separately. Also checked documentation history in the main clone roots and inventoried stashes. This is not a search of every reflog, deleted or ignored file, nor proof of loss: rebase and squash change IDs, and an older blob in GitHub history need not be present at a branch tip.
- **50 trees reported changes or untracked paths**, including nested checkouts, copies and generated output. 35 worktree heads (17 distinct commits) and 320 distinct local branch tips were not reachable by exact ID on GitHub. These sets overlap. Seven distinct stash IDs. Not 320 missing features. Among the 173 trees, 18 distinct working decision-record blobs lacked an exact match; all ADR, no FDR. Broken gitfiles are outside that count.

### Mounted P3N follow-up (2026-12-20)

Searched `/run/media/asdf/p3N/repos/{townframe*,worktrees}` including hidden directories. Rechecked the 659 origin entries: identical to the first snapshot. The 99 gitfiles/directories yielded 98 readable worktrees across 15 common Git directories, including all eight expected siblings; one broken `.trash/generation-13-b-*` pointer. Outside those 98, the registrations pointed at nine arena backing repos and seven `/tmp` scratch directory skeletons containing no files. Four previously broken N1P3 intxt copies now point at P3N; HEAD patches matched their originals byte for byte. Don't count them twice or use them as backups. Fourteen other N1P3 pointers remain broken.

| Measure | P3N | Combined snapshot (deduplicated by ID where applicable) |
|---|---:|---:|
| Readable worktrees / reporting changes | 98 / 16 | 271 / 66 |
| Distinct unmatched HEAD commits / branch tips | 31 / 55 | 48 / 375 |
| Distinct stash IDs | 4 | 8 |
| Distinct unmatched working ADR/FDR blobs | 5 / 0 | 23 / 0 |

13 of P3N's 62 distinct unmatched HEAD, branch and stash commits already have an exact *tree* on origin. Of the 26 distinct unmatched decision blobs across P3N working files and branch/HEAD/stash history, 24 are historical (three also checked out); two are working edits. The five checked-out versions are the known old Cabinet records from the intxt copies, **not five additional decisions**. Other historical variants: Dayframe/Clay ADRs 010, 014, 015 and FDR 005; browser guest ADR 018; plugs/nodules 023/027; relay 038 and topology 056. Compare by title, not number. No new 07x/08x decisions found on this disk.

| Where (under `repos/`) | Disposition |
|---|---|
| `townframe-p3N-2` | No small flake fix needed: `$PWD/target/debug/` from the SQLite generations is already in main's `src/nix/devshells.nix`. `b495b5ad6` is marked superseded. `c8e92afec`'s relay ingest investigation has a published blob (`4ac76d4ec`); historical evidence, not a verdict on this release. Compare old grants work `633d56e3d` before retiring. |
| `townframe-p3N-3/.agent-duel/worktrees/4b194b98a0f36300` | Cabinet owner: `generation-30-a` and `31-a` have 8 and 16 tracked changes; `31-b` is a committed 16-file schema/history experiment `e87e97ae2`. Review together, not as live intxt implementation. Root stashes `1fcacbe6a`, `e97411e6d`, `ed9baa87d` are SQLx, toolchain and macro doc comments. |
| `townframe-p3N-4` | Clay: all 48 changed and eight untracked files in `generation-33-a` matched origin blobs individually. Not proof the combination shipped. Check `cv-first`'s `wkg.lock`, demo `pr84.diff` and six `.claude/scratch` research notes separately. `townframe-p3N/docs/scratch/WEB_PLATFORM.md` is Dayframe working notes. |
| `townframe-p3N-6/.claude/worktrees` | Nodules (node/sync marshal; coordinate production readiness with automata): **preserve `keyline-eval` with its index and untracked SQL** (13 tracked changes including two staged deletions, ten new queries; seven nondeleted files without blob matches). Insert-time disputed-subject evaluation, not a small fix. `agent-a27c88562d58e2abb` at `abc4f999d` has long-poll instrumentation and SQLite stress changes; separate experiments from corrections. |
| `townframe-p3N-5` and `worktrees/townframe-p3N-5` | Workflow owner, later: ten pi branches, `recovery/daybook-admission{,-initial}`, `6e1bbc0ba`, untracked transactional Subduction shakeout and `townframe-p3N/docs/scratch/wflow-transactional-scope.md`. Do not publish raw session history. |

Temporary `p3n-recovery.tar.gz` in the session temp directory contains the 26 decision variants by blob ID, tracked patches and the separate staged patch, selected untracked source/scratch files and inventories including `p3n-tips.tsv`. Not a Git bundle; excludes build debris and environment captures. Keep the originals until the owners have durable copies.

### Other places to preserve, not blindly restore

- Alpha `~/build/worktrees/arena-0f256722-2b-{arrivals,hydrate}`: distinct copies of ADRs 033, 063, 064, 066–069 and earlier 074–076. The first seven have working edits, the last three have divergent names or blobs. Compare to final 074–076 before deciding if any wording is missing. Alpha `wflow-05` has the alternate 078 noted above. Together these account for 13 distinct variants; the other five are nodules 056/078/080–082.
- Previously broken local intxt `.agent-duel/worktrees/4b194b98a0f36300/generation-{30-a,31-a,31-b}` contain historical 007 branch identity, three 015 document-write variants, 016 facet schema and wiki edits. Compare with modern 034, 020 and 021; do not reuse the old numbers. Also compare `claytxt-mvp-drawer-steward`'s nodule ledger. The old ADR 038 relay-alpha historical blobs are not a missing ADR: main already has the anchor wording.
- Compare local `townframe-nodules/.claude/worktrees/cgka-ladder` and its Alpha counterpart before disposing of either: authority and attestation SQL changes. Also `townframe-automata/.worktrees/wt-multi-doc`, `worktrees/{blob-stall,hydrate-stall}`, nodules `.worktrees/{blobs-in-hive,converge}`, Clay `4807c01fd`, and Alpha `pr538-*`, `node149-*`, `diag-heavy.*`, `history-evidence.*/diag`. Check for equivalent landed fixes, separate diagnostics. The 2,722 untracked paths at the local intxt root are all under `.claude`, not a new application diff.
- Local intxt `integration/intxt-mvp` at `d8f7850b6` is not the remote `a860ece34`. Compared to `f1a468eef` on the forge branch the intxt sources and CLI match; the intxt scratch delta is one line explaining the preservation merge versus linear replay. Alpha's untracked scratch walker, facade, group-parts and simulation drafts each have a matching GitHub blob.
- Temporary session evidence: `recovery-candidates.tsv` (per-path names, local refs and IDs), `week-{local,alpha}-uniques.tar.gz` (selected unmatched Markdown), and `nodules-080-082.bundle` (verified incremental bundle over `b0d64e587`). These are **temporary**, not a published or durable backup. Original branches and working files were not rewritten.

## Thursday: distinguish the demo from the merge graph

Verified `origin/integration/intxt-forge-mvp` = `5a30c5f06` on GitHub and in the local intxt checkout. Pin this as the comparison point, not necessarily the last build intxt will make. The published application is a **branch**, not a PR or a deployed site. Its ancestry includes the old reviewed `7a1309d0b` (tree differs from the landing only in `checks.yml`). Do not replay 612's entire pre-squash history on trunk.

```text
PR bases today (base -> dependent; ranges follow branch links, not PR number order)
main -> intxt #123 ... #321 -> Clay #254 ... #435 -> #582 ... #604
                      └----> later intxt capture / CLI drafts
main -> #545 -> #552 -> #553 -> #554 -> diagnostics -> #557 -> ... -> #563
main -> wflow #546–550 -> QuickJS + forges #564–570 -> probes / KV #571–575
base/diag-heavy-lost-write-net (23 commits above old tip) -> browser #net #576–580

What the integration actually contains (not all are run-time requirements)
7a1309d0b -> #545 / #552–554 (12a054116)
  -> invite timeout + MessagePort + steward + realm redial (4839cb7c8)
  + Clay and Daytxt host, scoped grants and Drawers tests
  + later fixes incl. equivalents of #557 -> 54436865d
  -> Clay live mounts, parts, slots and input contracts -> 26a350706
  -> 28 native intxt / docs / CLI commits through f1a468eef
  -> 9 network commits b430d3ba4..e4a3edebe inclusive (node-182..186)
  -> 7 QuickJS/NDK/forge commits 0d072771d..fa9b1a47b inclusive
  -> clock, build, install, transport and app integration -> 5a30c5f06
```

### Proposed review units, not a blanket rebase

1. **Node foundation:** #545 cursor fix, #552 tracing separately, #553 applied heads and #554 relay removals. Compare #557 with `fbbd6a087` / `044a23e3d` and account for `2582a8146` (sibling snapshots) and `33de69f82` (inventory authority). Do not require all diagnostic/model changes as prerequisites. The three roots #542/#545/#546 reported conflicts against new main.
2. **Host bridge:** reconcile `12a054116..4839cb7c8` including `2eb504fa3`, `29e87a254`, `38c9677e9`, `cc9583759`, `4839cb7c8`; portable egress and Keyline host port `17b8dd0b8`, `c48df949c`. This is work not captured by reading just the node PR numbers. For Clay compare the tested integration, not just #604: #582–584 kit/ADRs, #585–590 host and consent, #591–593 regression proof, #594–598 mounts and parts, #599–603 input and recovery, #604 handoff. The 134 Clay PRs include #582–604, not 134 plus 23. #321 is a *submission* dependency of #254; re-cutting host changes can avoid importing the whole recorder first.
3. **Two independent review sections:** nodules #576–580 browser `#net` without dragging in every diagnostic parent; automata #564–570 QuickJS/NDK/forges without requiring the new wflow implementation for browsing. In the present native stack, #550 must land first unless the section is re-cut. For the guest port preserve the existing denial on absent authority and browser constraints. Extract the clock resolution (`c35e2fb04`, also inside #575); not all of KV.
4. **Integration-only work:** `8277e610f`, `f4cb9b717`, `b200c03d9` package/runtime fixes, `c89f36125` verified service installation without grants, `4d950b056` fixtures, `248445fdd` decoded HTTP body framing, `e778c6998` app/host, `5a30c5f06` test split. Review the actual delta with intxt. No direct capture requirement in the browser micro; prove any reduced build before dropping history. Preserve the existing pinned build as a comparison. Rebase only copies of elected sections; one reviewed and tested tip per cut.

### Interactive sharing is the release criterion

The operator wants a link into editable private context, not a GitHub tour. Source inspection at `5a30c5f06`, not a new run:

- **intxt:** `/mnt/n1p3/repos/townframe-intxt` and `8ad3a67cb8599f4a/generation-{1-b,2-a,2-b}` at this snapshot all had that HEAD, no tracked delta or untracked `src/docs/x` work. `docs/scratch/intxt-mvp-ledger.md` D102–108 chooses a clean drawer/webnode line with selective ports from the old stack through #409 (`e72467ddf`). Don't close the old PRs on this evidence. Native install/create/reopen, consented Git/ACP recording, retrospective range selection and explicit continuation survived (`7e4640c13`, `cfd2d87ad`, `373e14659`, `ce01a197b`). The ledger's 98-test evidence is one-node. `src/micro_intxt_manifest/lib.rs` declares only two forge reads, no drawer writes. Intxt still needs a shared view, not another recorder.
- **Link and admission:** `src/big_cabinet_core/invite/link.rs` encodes an HTTPS URL fragment. `src/micro_lab/drawers.rs` requests a bare token (`base_url: None`); `src/daytxt_web/e2e/drawers.spec.ts:751` pastes it, with broad Lab grants. Test actual link opening from a clean profile, scoped consent, explicit approval, bidirectional edits, reload and revocation with an online control. Exercise concurrent opens before projecting one QR code: the existing shared-reader tests open sequentially. Keep tokens out of logs. ADR 077 separates an introduction from a grant; a storage relay can't approve a new member.
- **Hosting:** `src/big_node/e2e/relay.rs` checks denied reads for a relay, but the phone test waits for the phone to read **before** stopping dev. `realms.rs` tests live members with the owner away. `harness.rs` supplies contacts and dials manually (`PrepareAdmission`, group proof, `AddRelay`, `dial_realms`). `KnownInviteGrantRole` has no Relay option. Neither `day node init --relay` nor a global ticket enrolls a drawer replica or introduces it to each admitted device. `day_node::PeerSettings` passes bootstrap/loopback/port, not `PeersConfig.relays`; browser peers require a relay URL. Verify the native route and secure browser transport together before committing to hosting.
- **Dialing:** the Dec 15 shakeout (turns 1218–1236) and ADRs 080–082 separate optional hosting, current authority, scoped contact and local policy. `cc9583759` / `4839cb7c8` give the peers actor pair-keyed sessions, redial/backoff and forgetting; `invite_net.rs` remembers *successful* dials. This is not durable pending work before first contact, a placement commitment or a receipt. The restart case in `src/big_node/e2e/invites.rs` writes **after** restarting Bob. Private observation hints concern inactive watches, not proof of storage or a prerequisite for live sync.
- **Missing proof:** admit B while A is online. Close B. Make a new, unpredictable edit on A. Confirm an authorized ciphertext-only replica has the required version and dependencies, not merely a connection, local `Synced` or scanned cursor. Stop A. Restart the replica with its persistent volume. Reopen B; it must obtain that exact edit without A or manual test connections. Reverse the handoff. Include an isolated private document and denied replica read; `Meta` is relay-readable. Exercise offline edits across restart and pending status when the replica is unavailable. First-time admission with the issuer gone remains a separate product decision.
- **Public origin:** stable HTTPS, correct worker/Wasm assets, persistent non-ephemeral storage, real HTTPS/WSS Iroh relay and CSP, no test bridge or local fixture dependency. Verify actual phone and desktop, reopen in the same profile, bounded enrollment/storage and a declared retention/reset policy. Do not imply identity recovery after clearing site data, traffic unlinkability or permanent backup. No public deployment or mixed native/web asynchronous test verified yet.

### Optional forge path — not a Thursday prerequisite

- **Read-only public PRs:** the Rust micro calls two granted methods through dispatch. Only the installed QuickJS `forges` service gets browser GET to `api.github.com:443`. No drawer or peer is needed for that read. `x/daytxt-site.ts` emits `{}` in `fixture.json`; `src/big_node_web/node.rs` can boot without peers. Test that exact configuration: the development server normally injects a local relay, so its passing tests do **not** establish standalone hosting. Don't serve the fixture or test bridge as production infrastructure.
- **Build and host:** require `BIG_NDK_TS_RUNTIME` when running `deno run -A x/daytxt-web.ts --build` in the pinned shell with frozen dependencies; otherwise the build can omit the service. Verify the release site includes the intxt package, worker, core guest, nonempty `services/index.json` and matching service manifest/component. Publish the assembled site together on a stable HTTPS origin with correct Wasm/JS MIME, worker/script CSP, GitHub-only external API access and actual JSON responses for the manifests and `fixture.json`. Avoid mixed asset generations; keep the previous build for rollback. No embedded token. Verify the public repository and quota with an anonymous client, especially on shared Wi-Fi.
- **Missing combined proof:** `src/forges_nodule/README.md` records a live read from the operator port on an ephemeral worker. `src/daytxt_web/e2e/intxt.spec.ts` exercises the actual phone-sized shell but intercepts GitHub. Neither proves a visitor can do both together. On fresh desktop and phone profiles, use the public URL: deny → grant the two method reads → grant service network → list and open a current PR → compare its revision to GitHub → refresh after a push → reload → withdraw either grant independently. Check OPFS/Web Locks, browser compatibility, network/quota errors and an empty repo. A refusal must not look like an empty list. The observed `browse.rs` shows body, refs, counts and checks, not a rendered file diff. If promising diffs, add and verify an actual hunk on the pinned head.
