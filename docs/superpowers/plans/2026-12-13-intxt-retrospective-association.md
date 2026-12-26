# Retrospective intxt association implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Find a real change after doing the work, select it without a document ID, and let an intxt-only reader follow that change while a result about its first revision stays fixed.

**Architecture:** The private recorder already assigns per-worktree sequence numbers. Use those numbers to select observations; assign reader-facing addresses only on association. Write a clean Git range description and an authored result, not a copy of an op log. Resolve live sources locally and keep those bindings out of the index.

**Tech Stack:** Rust, Git, Cabinet XRPC, real `TestNode` clients, `day` blackbox tests, nextest in `nix develop`.

**Spec:** [Organize after the work](../../scratch/intxt-context-and-composition.md#first-experiment-organize-after-the-work), [MVP ledger D104 and D109–D111](../../scratch/intxt-mvp-ledger.md).

## Global constraints

- Only an explicitly enabled worktree can be observed. No task, title, intxt or remote required at capture time. Do not reconstruct earlier work. Use disposable enabled clones in tests, not this checkout.
- Preserve both Git histories and the allocation repro. Do not change Cabinet, assume retryable allocation or treat delisting as withdrawal. Do not supply capture documents. No broad source query becomes a follow rule.
- No shared refs to private docs, identifiers, paths, remote URLs, reflog prose, transcripts or tool output. External Git objects require independent repository access. No packs, application lifecycle, browser or agent protocol in this cut.
- Work from the preservation merge of `342c6a545` and `a860ece34`. Run Cargo via `env -u CARGO_TARGET_DIR nix develop -c ...`. Commit by task; refresh changed crate API snapshots and `cargo x cli docs --bless` when interfaces change.
- Before every blackbox run, run `cargo build -p day_cli` in the same dev shell. Nextest builds the test harness but not `target/debug/day`; `src/day_cli/e2e.rs::day_bin` rejects missing or stale binaries before exercising the CLI.

## Review focus

1. The first ordinary commit after consent must be discoverable, without manufacturing earlier operations.
2. Pagination across op 255/256 must neither skip nor repeat records; a missing log is a gap, not an empty page.
3. An observation must still name the same operation after more activity and in a different current directory.
4. A checkout, reset, discontinuity or another branch must never become a silent live update.
5. A reader who knows private document IDs must still be denied; check old public heads, not just the latest rendered text.

---

### Task 1: Private recent activity from existing captures

**Files:** `src/intxt_core/client.rs`, new `src/intxt_core/client/recent.rs`, `src/intxt_nodule/{lib.rs,e2e/record.rs}`, `src/day_cli/cmds/intxt/capture.rs`, `src/day_cli/e2e/intxt/{capture,capture-consent}.md`, `docs/cli/day.md`.

**Interface:** `day intxt capture recent [--limit N] [--json]` defaults to 20, accepts 1–100. `Native::recent(&self, capture: DrawerId, limit: u32) -> Result<Vec<Activity>, Error>` returns only local summaries. A Git row has a stable `<worktree-uuid>:<seq>` selector, observation time, checkout label, kind, optional ref and from/to, and file counts. Session headers are a separate section with harness and optional title: `AgentSession` has no timestamp; don't fetch `PromptTurn` to guess one. No inferred test runs.

- [ ] Extend the real rewrite blackbox test before intxt creation. Assert missing capture state prints `[]` in JSON and does not create `intxt/capture.json`, a drawer or a Git marker. After recording, read from outside the repo. `recent_crosses_log_boundary` records 257 ops then checks `assert_eq!(seqs, [256, 255, 254])`, a subsequent op doesn't change selector 255, and denied/missing log reads surface as errors. Put a second worktree and a session with private tool text in the test.
- [ ] Run `cargo nextest run -p day_cli -p intxt_nodule -E 'test(intxt_cases) | test(recent_)'`; expect unknown command or missing API before implementation.
- [ ] Factor read-only loading of `<node dir>/intxt/capture.json` out of `capture_node`. Only NotFound means no capture; malformed state is an error. Use the capture drawer alone, non-transitive, read-only, with `Worktree`, `WorktreeOp`, `AgentSession` kinds. Poll only the two `main` headers to `caught_up` and fold removals/leaves. No general `Native::list` of every drawer or polling all operations.
- [ ] Load each worktree's last log keys via `ListDatums` without authors, numeric slots not string order. Batch exact tail keys with `ReadDatums` at the listed heads; walk prior shards only to fill the per-source limit. Merge the newest sequence windows by observation time with stable source/seq ties, cap output, and describe it as recent recorded activity, not a total chronological history. Mark unavailable data explicitly. Escape control characters in terminal output. Verify the request set excludes prompt turns, blobs and unneeded log shards.
- [ ] Repeat the failing commands and `cargo x cli docs`; expect PASS. Commit the inventory, tests and generated references.

### Task 2: An ordinary Git commit is an observation

**Files:** `src/intxt_capture/{host.rs,git.rs,git_hooks.rs}`, `src/day_cli/cmds/intxt/capture.rs`, `src/day_cli/e2e/intxt/{capture,capture-consent}.md` and existing in-crate hook tests.

**Interface:** `day intxt capture git-commit` is the managed post-commit hook target. Use `host::prepare_import(&worktree, &[])` for a fresh observation with no imported history and existing `record_prepared`. It is not a publish command.

- [ ] `first_commit_after_enable` creates a prior commit, enables twice, makes one normal commit and checks one new move from the baseline to that commit in `recent`. Amend it; assert one amend op and its rewrite link, not two moves. `foreign_post_commit` checks preservation, status reporting and removal of only owned hooks; a disabled sibling must not record. Run `cargo nextest run -p intxt_capture -p day_cli -E 'test(hook) | test(intxt_cases) | test(first_commit_after_enable)'` before changes; expect missing ordinary move.
- [ ] Establish the Git cursor locally on the disabled→enabled transition, without booting a node, resetting sequence numbers or importing reflog history. Preserve the first observation's repository and ref initialization. Re-enabling an already enabled worktree must not move the cursor. Keep disabled intervals out of future moves. Handle `post-commit` independently of `post-rewrite`, with the same foreign-hook and last-enabled-worktree rules. Check pause and enabled status before opening the node. Verify an amend's later rewrite-only batch is not discarded as a duplicate.
- [ ] Repeat tests, including the existing pause/resume expectations and ACP ordering test. Commit hook coverage with updated CLI docs. Record the boundaries: no filesystem watcher, no claim to observe every shell mutation.

### Task 3: Stable range and pinned result, no private links

**Files:** `src/intxt_core/{work/entry.rs,work.rs,lib.rs,tests.rs}`, new `src/intxt_nodule/{association.rs,e2e/association.rs}`, `src/intxt_nodule/{lib.rs,e2e.rs}`, `src/day_cli/cmds/intxt.rs`, new `src/day_cli/cmds/intxt/associate.rs`.

**Interface:** `day intxt associate <intxt> <selector> --repo <public-label> [--base <full-oid>] [--result <text>]` is fixed by default. For a normal one-parent commit, default to its parent so the user can simply copy a selector from `recent`. For anything ambiguous require an explicit base. The caller supplies the shareable repository label and result, never an automatically copied private URL or transcript. `Native::associate(&self, root: &DrawerView, selection: Selection, command: CommandId) -> Result<DatumReference, Error>` consumes a validated selection. `show` resolves the new Body entries in order and marks Git bytes external.

- [ ] `association_is_retrospective` records a selected and unrelated move in one log, then creates an intxt, resolves the earlier selector after another op, and adds a result. Assert two stable Body references, the original base and tip and no pack. Reject an unknown worktree, ambiguous prefix, missing op, non-Git edit, accidental checkout or invalid base without writing. `stale_body_does_not_overwrite` races a reorder against append. Run `cargo nextest run -p intxt_nodule -p intxt_core -E 'test(association) | test(stale_body)'`; expect missing interface.
- [ ] Resolve the exact worktree ID and numeric slot under the capture-only handle, not via a row number, current directory or fresh `HEAD`. Check base ancestry against the selected tip in the explicitly enabled matching clone. Use Git's full object IDs. Never infer a public remote from the clone. Present the selected range as a range, not a promise all its commits are related.
- [ ] Change `GitCommitEntry` to allow an external range without a pack and name a clean repository reference. Key by occurrence, not mutable tip. Declare an independently addressable result with authored text and fixed revision. Use `DatumPin` at accepted heads when citing a mutable datum; never embed heads in `Body.order`. Register declarations in `UNIVERSE`, exercise admission and storage round trips, and test installing over the old record build.
- [ ] Keep the public index limited to deliberate composition metadata. Put only the public repo description, entry references and order there; any separately supplied content must originate outside the intxt. Use `WriteMode::IfDocUnchanged` against the exact Body read for append. A rejected write must not replace another writer's order. Retry the same command within its invocation without introducing a second occurrence. Preserve unknown fields. No original or raw capture link, even transiently.
- [ ] Through real Cabinet calls verify clean source ownership and destination listing before exposing supply. If the required ownership/supply contract is unavailable, keep the inventory functional, pin the missing contract with nodules and stop before enabling sharing. Do not replace it with a grant to the capture drawer or an intxt-owned original. Repeat targeted tests; commit tested projection and reader together.

### Task 4: Explicit, bounded continuation and disclosure proof

**Files:** `src/day_cli/cmds/intxt/{associate.rs,capture.rs}`, `src/intxt_nodule/{association.rs,e2e/association.rs}`, `src/day_cli/e2e/intxt/association.md`, `docs/scratch/intxt-mvp-ledger.md`.

**Interface:** `--follow refs/heads/<name>` explicitly follows direct new commits on this enabled worktree/ref only. Without the flag the entry stays fixed. `day intxt unfollow <intxt> <entry>` ends future publication, not prior access. Store per-destination bindings in the node's private `intxt` directory, never the single worktree `intxt` field.

- [ ] `association_follows_only_contiguous_commits` interleaves a private edit, another branch, a direct successor and a reset. Check only the direct successor advances the selected entry, the result stays fixed and the entry address survives nested Body grouping. Test two destinations and unfollow one. Run `cargo nextest run -p intxt_nodule -p day_cli -E 'test(association) | test(intxt_cases)'` before implementation; expect no continuation.
- [ ] Require the initial selection to match the named ref's current captured and local tip. Display the scope: all future direct commits there, regardless of subject. Record the destination, entry, worktree ID, exact ref, last processed sequence and expected tip under a lock with atomic replacement. Never follow a query. On each successful `record_prepared`, process pending recorded ops in order; match the worktree, full ref, previous tip and single-parent commit. Never infer a successor from checkout `to`, HEAD alone or a synthetic move. Pause and report discontinuities, rewrites, merges and gaps for explicit reselection.
- [ ] Keep a failed destination independent of successful private capture. Checkpoint only confirmed updates; reconcile a lost reply against the expected entry/tip before advancing. Test interruption between write and cursor update, a changed destination and a fresh process. Neither duplicate Body entries nor rewind a newer tip. Stop on lost authority.
- [ ] `association_reader_is_bounded` uses a fresh root-only handle with no capture reach. Check accepted values and previous public heads, listed docs and blob references. Attempt direct reads of known private session, op log, repository and clone IDs: require denial. Repeat after restart; prove the reader still sees the successor and the original result. Record whether this is one node or a separately admitted peer. Do not claim revocation or network delivery from a local result.
- [ ] Run `cargo nextest run -p intxt_core -p intxt_capture -p intxt_nodule -p day_cli -E 'not package(day_cli) | test(intxt)'`, `cargo clippy --all-targets --all-features -p intxt_core -p intxt_capture -p intxt_nodule -p day_cli`, `cargo x cli docs`, `cargo x guardrails lint`, `cargo x guardrails api --all --check` and `cargo x guardrails doctor`. Commit continuation and evidence only after observing the outcomes.
