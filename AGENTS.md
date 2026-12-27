./README.md
./CONTRIBUTING.md

> [!INFO]
>
> Don't be lazy with solutions, you're better than that.

## Breaking changes

- If the requested change requires changing interfaces, break and change the interfaces instead of trying to shim around this.
- These kinds of shims break abstraction boundaries and make it confusing to read at a later point.
- If indeed the change affets a large number of sites, either ask the user for directions or always assume that changing them is required.

## Error handling

- Most errors are programming errors and should crash the program.
  - These include cases like:
    - Unhandled branches which is why `todo!()` or `unimplemented!()` exists.
    - Unexpected JSON shapes which unless we're working with unvalidated external inputs, the expected shape is usually apparent and it's fruitless to pollute the code with a million checks and attempt to recover the program. It should crash, it's an invariant!.
- Finding yourself needing to catch a million error types deep in the stack? That's code smell. Re-asses.
- Errors that should be handled include those downstream of:
  - Network errors
  - User input validation
- A well constructed program should rarely permit errors by using type state elimination of error paths.
  - External errors ought to be handled at the edges of the system.
  - Invariants should be assumed to hold and consumers of these invariants should trust them and shouldn't guard against them.
  - Essentially, we want our programs to be correct in construction and not taped together till they work.
- Don't swallow errors with empty catch statements or catch-and-log unless explcitly told to do so.
  - This is especially critical in Kotlin or UI code. 
    - If an error occurs that can't be handled, it should crash the program or show a toast if it's not critical. 
  - It's very hard to imagine cases where this is not true.
  - Unless a tokio task is expected to fail and has a channel for reporting failures, the last handler should call `.unwrap` on any unexpected errors at the end.
    - Think a pattern like `let fut = async {/*body*/ eyre::Ok(()) }; tokio::spawn(async { fut.await.unwrap() })`
    - We have a panic handler that will bring down the whole process when tasks panic.
    - This ensures that we don't hide task failures until the join handler is seen at shutdown and so and so.
  - Another case where this is critical, don't ignore channel send errors in Rust.
    - Unless channel closure is a signal itself to the task to close, shutdown order should ascertain channels are always open.
    - Shutdown order is to be reverse of construction of order which means the entity that constructs the channel will always close after it's child.
    - Concealing channel errors hides lifecycle and liveness issues that are hard to diagnose in an actor-based program like this.
    - The only good exception is broadcast channels that support 0..N listeners. A broadcast channel can be re-opened and thus failure to send is not an invariant break.
- Never add `skip` to tests unless asked to, they obscure broken tests for reviewers.

## Checks

> [!INFO]
>
> Don't be lazy with solutions, you really are better than that.

<!--FIXME: rewrite this in CONTRIBUTING.md -->
- Android and the Kotlin tools (the SDK/NDK, its JDKs, ktlint, bundletool and the Android Rust targets) are not in the default dev shell; `nix develop .#android` has them.
- Source-only checks (nixfmt/statix/deadnix, rustfmt on every `.rs` file, deno fmt/lint/check of `x/`, biome, JSON/TOML/YAML validity) are hermetic Nix checks: run `nix flake check`, fix formatting with `nix fmt`. New files are invisible to the flake until tracked.
- The legacy daybook stack (`./src/daybook_*`, `./src/plug_*`, and the Kotlin app `./src/daybook_compose`) stays in the tree but is out of the Cargo workspaces and off the validation path: don't build, type check or lint it as part of a change. It stays until its remaining claytxt concerns are settled; `./x/check-dayb.ts` still type checks the Kotlin app when asked.
- xtask groups its subcommands: `cargo x sql check|gen|migrate`, `cargo x guardrails lint|api|doctor|check-matrix|plan|overlap|bless|...`.
- Prefer `cargo clippy --all-targets --all-features -p myCrate` over `cargo check`.
- When working with rust, in addition to `cargo clippy`, small tests can be used to validate ideas.
- Run `cargo x guardrails lint` (and `cargo x guardrails api --all --check`, `cargo x guardrails doctor`) to verify module/symbol budgets, crate-local `guardrails.toml` dependency & exemption policies, migration-history identities, documentation links/metadata, and public-API contracts.
- Use `cargo x guardrails plan <files...>` to compute affected consumer crates, and `cargo x guardrails overlap` to inspect symbol/migration/API interference across sibling worktrees.
- Run `cargo x guardrails check-matrix` to compile every crate against its declared `[builds.<target>]` contract in `guardrails.toml` (native, `wasm32-wasip3`, `wasm32-unknown-unknown`); `--dry-run` prints the commands. Wasm guests live in the `src/wasm_utils_rs/Cargo.toml` workspace, so pass `--manifest-path src/wasm_utils_rs/Cargo.toml` for guest builds and keep all three lockfiles in sync (root, `src/wasm_utils_rs`, and the single-crate `src/btress_sysadmin` workspace; seed guest locks from the root one).
- Cargo runs through mbx (mr-boxington), pinned in `src/nix/mbx.nix` (its release binary, never built from source). The dev shell puts its Cargo shim first on `PATH`, so plain `cargo` already goes through it. mbx restores compiler outputs from one machine-wide store, so a fresh worktree builds warm. It also makes concurrent builds of the same compilation wait for one result, and admits every build on the machine against one CPU and memory budget. Each workspace root (the root, `src/wasm_utils_rs`, `src/btress_sysadmin`) gets a managed target: `target` is a symlink into the mbx cache that mbx prunes itself.
  - Leave `CARGO_TARGET_DIR` unset: setting it opts the checkout out of managed targets, and `cargo x guardrails doctor` reports it. `nix develop` keeps whatever the parent shell exported, so a terminal or agent session started before the switch still carries it: start a fresh terminal or use `env -u CARGO_TARGET_DIR nix develop`. Don't set `RUSTC_WRAPPER` (mbx defers to it and caches nothing) and don't bring back `split-debuginfo` (mbx then caches no native link across checkouts).
  - Don't run Cargo from outside the dev shell in a managed target: a build that bypasses mbx changes fingerprints and recompiles.
  - The cache directory is per machine, in mbx's global config (`mbx settings get cache_dir`). Keep it on the same filesystem as the checkouts so restores hard link instead of copying.
  - Every worktree on a machine must run the same mbx version, because the shim and cache agent refuse to talk across versions. A machine with a system install at `/opt/mbx/current` (alpha) uses it in every worktree whatever they pin: upgrade it there, once (`/opt/mbx/<version>/{bin/mbx,libexec/mbx/cargo}`, then repoint `current`). Elsewhere, bump the pin in `src/nix/mbx.nix` on main and rebase.
  - `mbx explain --last` names why a compilation missed or bypassed the cache; `mbx stats`, `mbx gc --dry-run` and `mbx tui` cover savings, pruning and live builds.
- Never use `nix develop path:.` here: it copies untracked build output into the store and rebuilds the toolchain from source. Use plain `nix develop` (the default shell, whose Cargo is mbx's shim), on every machine including remote ones like mothership. `.#ci-rust` is CI's shell: its Cargo is the bare toolchain, so a build there bypasses mbx and writes an unmanaged `target` directory that nothing prunes. Don't develop or verify in it. A `target` that is a real directory rather than a symlink into mbx's cache is such a build; delete it once nothing is building there.

## Comments

> [!INFO]
>
> Don't be lazy with solutions, you can do more.

- Do not adress TODOs or FIXMEs unless told to do so, usually the reason they're there is a broader issue that might not be apparent in the local scope that you encountered them.
- Prefer to preserve comments unless they are progress comments written by an agent. 
- Explain the mechanism at the site. A pointer to an ADR is not a substitute for the sentence a reader needs: state the fact where the code is, and even when the ADR carries the reasoning, state the operative part here anyway.

## Decision records

ADRs (`docs/adrs`) and FDRs (`docs/fdrs`) outlive the code they describe. [docs/README.md](docs/README.md) has the naming, front matter and status rules.

- Commit a record in the same turn you write it. When the operator accepts one, set `status: accepted` and get it to `main` in the next pull request; don't leave it waiting on the code.
- When you rewrite or restart a feature, carry its records over before anything else.
- Before closing a pull request or deleting a branch, run `cargo x guardrails records --stranded` and recover what it lists.
- Cite a record by topic (`ADR drawers-on-keyline §4`). Never give a new record a number.
- When a change makes a record wrong, amend it or supersede it in the same pull request.

## big_sync ↔ keyhive racing (read before diagnosing sync flakes)

> [!WARNING]
>
> Red herring on record: waves of `big sync object task failed; rescheduling` with a local-policy rejection (e.g. `no document definition`, `Policy(DocumentNotFound)`) are NOT a bug in the task lifecycle. Rescheduling is the intentional mechanism by which big_sync races keyhive membership: a doc task may be scheduled before the local keyhive has pulled membership, and the retry succeeds once the pull lands. Do not "fix" this by parking, cancelling, or gating the retries.

If a doc cannot be pulled because the local keyhive rejects it, one of these failed instead:
- The keyhive pull from the peer the sync task was scheduled for never completed (check the `INSTR sync response`/`resp ingested` warns, which log under the `instr` target and are off even under a plain `RUST_LOG=info`/`RUST_LOG_TEST=debug`: add `instr=info` to `RUST_LOG`/`RUST_LOG_TEST`, e.g. `RUST_LOG_TEST=info,instr=info`; `sending=0`/`received=[]`/`our_pending=0` on a peer that should have new events means the serving side's pending/event state diverged from its own admissions).
- Keyhive filtering/destination classification on the serving side failed, or its keyhive storage errored (`keyhive protocol error: storage error` on dispatch).

Diagnose the keyhive pull pipeline first; the worker-side retry storm is only the symptom.

## Experimentation and Debugging

> [!INFO]
>
> Don't be lazy with solutions, that's not becoming of you.

- Use RUST_LOG_TEST env var for controlling log levels during testing.
- `printf` and experimental debugging is always quicker than trying to come up with premature hypothesis.
  - Need to prove/demo a hypothesis? Write a targeted unit test in the relevant crate using `[dev-dependencies]` — do not add demo commands or heavy dependencies to `./src/xtask/`, which must compile fast for guardrails and CI.

- Every failure a run surfaces is pinned or instrumented in the same turn. "Pre-existing", "unrelated", and "my change didn't cause it" are not findings, and neither are two clean runs after a change.
- `../keyhive` and `../subduction` are ours to instrument. Ask before *concluding* a bug is upstream, not before adding a log line.
- Keep instrumentation in its own commit, separate from fixes and pin bumps: the forks move and the logs must be droppable independently.
- Diagnosis playbooks live in `.agents/skills/`: `stress-sync-investigation` (hunt loop, log triage, load-only hangs), `fork-pinning-and-upstream-sync` (patch/pin lifecycle, upstream PRs, CI), `rr-debugging` (deterministic repros only), `message-ordering-audit` (causal ordering across hub command/event/mailbox surfaces).
- State machines, stores and node-to-node protocols are tested to the standard in `.agents/skills/state-machine-verification` (laws with a naive oracle, differential proptests, deterministic simulation, Quint+TLC, full-graph conformance, mutation checks).
- Performance and memory investigations have `.agents/skills/perf-investigation` (costs.rs harness, release wall vs CPU, census by operation, SQLite lease counters, `strace -c`, critical-path waits vs background load; `x/instr-summary.ts` summarizes INSTR samples).
- Benchmarks and performance tracking across builds have `.agents/skills/benchmarking` (which tier for what: instruction counts, counted allocations, simulated time, wall clock, browser; `x/bench.ts` run/compare/report/gate; the CI gate and how to accept an intentional regression).
- claytxt and daytxt UI work has its own playbooks in `.agents/skills/`: `claytxt-design-language` (tokens, components, layout contract), `claytxt-signal-idioms` (runtime-borrow-proof state idioms, `dioxus_storm` event storms), `daytxt-native-dev-loop` (native build, screenshots, AT-SPI inspection), `blitz-dioxus-native-limits` (pinned Blitz capability bounds).
- Cabinet datum/Lexicon work has its own playbook in `.agents/skills/`: `lexicon-authoring` (open unions, string vocabularies, empty-member convention, unknown-member carrying, admission/codec test chain).
- Agents looking at or driving the daytxt GUI use `.agents/skills/daytxt-gui-loop` by default (headless WebKit/Chromium on the web build; screenshots, element inspection, Playwright scripts; never the operator's desktop).
- Browser automation has `.agents/skills/playwright` (flake-pinned browser farm, per-package `@playwright/test` pins, the `daytxt_web` e2e).
- Every lane runs its work as one stack of small draft PRs: `.agents/skills/pr-stacks` (naming, bases, docs layers, CI on the tip only, backups; restacking optional; the operator reviews a section, its tip is greened, and the PR marshal merges it).
## VCS

> [!INFO]
>
> Don't be lazy with solutions, why would you be? The world is your oyster. You can build and change whatever you need to, one small step at a time.

- **INSIDE AGENT DUEL / ARENA WORKTREES** (when `$PASEO_CURRENT_BRANCH` is set or working directory is under `.agent-duel/worktrees`):
  - **CRITICAL: NEVER USE `jj` (Jujutsu). Use standard `git` commands ONLY.**
  - Agent Duel's promotion and battle engine is Git-based. Do NOT run any `jj` commands, and do NOT touch or initialize `.jj`.
  - When committing, use standard `git add` and `git commit`.
- **OUTSIDE AGENT DUEL (standalone host developer sessions)**:
  - In most machines you're working on, `jj` is being used. Avoid raw git mutations that could mess up the `jj` state.

### Resolving conflicts

- `jj st` shows unresolved conflicts in the working copy; `jj log` marks conflicted commits with `(conflict)`.
- For each conflicted commit on the branch:
  1. `jj edit <commit>` — move the working copy onto the conflicted commit.
  2. `jj new` — create a fresh empty commit on top. The conflict is inherited into it.
  3. Fix the conflicts in the new commit (edit the conflict markers directly, or `jj resolve`).
  4. `jj squash -m "<message>"` — fold the resolution back into the conflicted commit.
- The intermediate `jj new` commit gives clear visibility onto exactly what changed to resolve the conflict, and keeps the resolution out of the conflicted commit's own diff until squashed.
- `jj squash` opens an editor by default; pass `-m "<message>"` to skip it (e.g. keep the parent's message).
- After squashing, verify with `jj st` that no conflicts remain, and check `jj log` for rebased descendants that may have picked up new conflicts.

## Performance

Flag code that is doing:
- questionable number of allocations
- nonsensical IO in a hot loop or common operations
- nonsensical/hacky loops based retry
- unruly fallbacks like reloading full data where returning errors makes better sense

We're trying to bump the quality of the code so performance footguns should be eliminated.
Don't be a stickler but don't let anything pass that would be flagged by a senior engineer.

## SQL query style

- Format every multi-line SQL statement with commas first (one clause/item per line). Keep existing untouched runtime query strings unchanged when the task is not SQL formatting.

```sql
SELECT event_hash
     , event_bytes
  FROM big_repo_keyhive_event_log
 WHERE scope_id = ?
 ORDER BY seq
```

## Style guide

> [!INFO]
>
> You're trusted not to be lazy with solutions.

- Top level symbol proliferation makes it more confusing and harder to read compared to any otehr code quality sin.
  - When working with an external library, imagine if it had a lot of small public classes and functions? Even if you're the AWS SDK, no one wants to learn what each one does.
  - Examples include like a billion instances `doSomethingVariantXXX` or a lot of small but related functions that are only used at a single place.
  - It almost always implies that there's a terrible architecutre at play.

## Tool calls

> [!INFO]
>
> You're begged not to be lazy with solutions.

- If you're not able to cleanly read a provided web link through tool calls, pause and ask for a copy/paste of the contents. NEVER ASSUME THE CONTENTS OF A LINK YOU HAVEN'T SEEN!
- Currently doing compaction? Always indicate whoever reads your summary that they should refresh on AGENTS.md and any .md docs linked from it.
- When operating inside pi, truncation limit is 50KB or 2000 lines which is wasteful. Use your own limits/heads/tail on outputs to avoid flooding the context. Don't do broad, speculative searches that are going to flood the context with garbage.

## Cheating

Avoid cheating through hacks that violate common sensibilities just to get a task done.

- Code that tires to get tests green by writing shallow or buggy fixes.
- Code that reads the whole database in a memory HashSet to avoid writing the right SQL.

## Test code

Test code is often less consistently audited than production code.
So when working on tests, take a gardening hand to it and proactively improve them.
See a useless or too shallow a test?
Flag it for removal.
Are tests repeating too much setup code?
Consider using TDD or common cleanup code.

Tools like snapshot tests, TDD and the macros for TDD found in the repo can help in the longevity of a test's usefulness.

- Avoid Cargo integration tests (`crate/tests/*.rs`) unless explicitly requested.
- Prefer in-crate test modules instead:
  - unit tests inline in the relevant module
  - cross-module end-to-end style tests in a crate-local `e2e` module (for example `src/my_crate/e2e.rs` with submodules in `src/my_crate/e2e/`).
- Don't bother with tuning or adding internal timeouts to tests unless the test is explicitly interested in latency specifics. Shared CI runners on Github CI makes it difficult to estimate what a good time out is. Rely instead on using nextest which puts a hard timeout on every test.

## Pushback and alignment.

If you're told to do something difficult or stupid, push back.
Don't hack and boil the ocean to a task completion, you'll be asked to do it again if you do it wrong.
Better to have good alignment with the operator as opposed to spending a million iterations on the same thing.

Try to be intelligent about the user's intention. 
If it looks hacky or inelegant what you're doing, you're very likely misaligned and wasting effort.

Make sure to get more confirmations if unsure.

Does the task graze by a FIXME seen in code, flag those ahead of time in case the current work is a good opportunit to resolve them.

## Cargo

- Never specify your own custom target dir like /tmp/target. Always use the target dir that is configured by default.
  - This also applies to GRADLE_HOME.
- Always prefer cargo-nextest of cargo-test.
- Always prefer cargo-clippy over cargo-check.

## Subagents in pi (agent harness)

- Launch subagents with `run_in_background: true`. A background subagent returns a resumable agent id immediately; a **foreground** subagent returns only its result and is then cleaned up — it is **not resumable** (`resume` returns `"Agent not found … may have been cleaned up"`). Confirmed empirically.
- **Reuse one agent across tasks** via `resume: <id>`; do not spawn a fresh subagent per task — each fresh agent re-reads the codebase (cost).
- If `resume` reports the agent cleaned up / evicted, that is the **only** sanctioned case to spawn a fresh subagent. First recover the prior agent's findings from its task transcript at `~/.pi/agent/sessions/<proj>/<session>/tasks/<id>.jsonl` and fold them into the new agent's prompt.
- Ask before ever using subagents.
- Forked subagents are for **bounded, reviewable** work: one item per fork, not a workstream. Observed failure modes are a fork dying mid-work, a fork timing out because it ran the full suite, and a fork deciding a product question it had no authority to decide.
- Prompt contract: name the single item, the files to touch, what to verify (`cargo clippy -p <crate>` plus the narrowest affected test), and explicitly **forbid** full-suite runs — they time out and buy nothing.
- Require the fork to report product and design questions instead of answering them, and to state exactly which commands it ran.
- Never take a fork's report on trust: read its diff, then rerun the targeted test and clippy yourself. A fork that reports a timeout may still have finished the implementation.
- Background work is fine; ending a turn on it is only fine when the harness will report its completion (e.g. a backgrounded shell command whose exit re-invokes the agent). Never end a turn waiting on background work that nothing will report: a run that dies then leaves an agent that looks busy and does nothing, which stalled work for hours more than once. If no completion notice is guaranteed, keep the turn alive (poll it, or run it in the foreground) until there are results. Never detach locally (`setsid`, `nohup`, a trailing `&` inside a command): the harness then tracks only the launcher, which exits at once, and the real run finishes unseen. Use the harness's own background mode so the run itself is tracked; detach only for remote runs the turn explicitly polls.
- The manager verifies liveness instead of relaying "still running". When a subagent reports that it is waiting on background work, check right away for live cargo/nextest processes and recently touched files. If nothing is moving, stop it and continue from the working tree.
- The manager doesn't idle either: when starting a long run, say how long it should take, and do other work in the meantime instead of ending the turn waiting on it.
