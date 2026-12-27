# Working in this repo

[README.md](README.md) says what this is and where to start. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup and the
code style. This file has the rules for the work itself, the checks, and [where to look next](#working-on-x). Rules for
one directory live beside it, so read the `AGENTS.md` and `README.md` of any directory you change.

> Don't be lazy with solutions, you're better than that. You can build and change whatever you need to, one small step
> at a time.

## Pushback and alignment

- If you're told to do something difficult or stupid, push back. Don't hack and boil the ocean to a task completion, you'll be asked to do it again if you do it wrong.
- Try to be intelligent about the user's intention. If what you're doing looks hacky or inelegant, you're very likely misaligned and wasting effort. Ask when unsure.
- Don't address TODOs or FIXMEs unless told to: there is usually a broader issue that isn't apparent from where you found them. If the task grazes one, say so ahead of time, in case the work is a good opportunity to resolve it.
- Don't cheat. No shallow or buggy fixes to get tests green, no reading the whole database into a `HashSet` to avoid writing the right SQL.

## Breaking changes

- If the change requires changing interfaces, break and change the interfaces instead of trying to shim around them. Shims break abstraction boundaries and are confusing to read later.
- If that affects a large number of sites, assume that changing them all is required, or ask.
- Top level symbol proliferation makes code harder to read than any other sin. A billion `doSomethingVariantXXX`, or many small functions each used in one place, almost always mean that the architecture is wrong. Imagine having to learn it as a library.

## Error handling

- Most errors are programming errors and should crash the program: unhandled branches (that's what `todo!()` and `unimplemented!()` are for), JSON of an unexpected shape that we wrote ourselves. They're invariants. Don't pollute the code with a million checks to recover from them.
- Handle what comes from outside, network errors and user input, at the edges of the system. Past the edge, trust the invariants and don't guard against them.
- Prefer types that make the error path impossible. Programs should be correct in construction, not taped together till they work. Needing to catch a million error types deep in the stack is code smell.
- Don't swallow errors with an empty catch or a catch-and-log unless told to. In UI code, an error that can't be handled crashes the program, or shows a toast if it isn't critical.
- A tokio task ends in an `unwrap` unless it has a channel for reporting failures: `let fut = async { /* body */ eyre::Ok(()) }; tokio::spawn(async { fut.await.unwrap() })`. Our panic hook brings the process down, so a failure isn't hidden until someone joins the handle at shutdown.
- Don't ignore channel send errors. Shut down in the reverse order of construction, and channels stay open for as long as anyone sends. A hidden send error hides a lifecycle bug that is hard to find in an actor-based program. Two exceptions: a channel whose closing is the signal to stop, and a broadcast channel, which may have no listeners.

## Performance

Flag, and don't write, what a senior engineer would flag: needless allocations, IO in a hot loop or a common operation, retry loops that paper over a cause, fallbacks that reload everything where returning an error makes better sense. Don't be a stickler about the rest.

## Comments

- Preserve comments, unless they are progress comments written by an agent.
- Explain the mechanism at the site. A pointer to an ADR is no substitute for the sentence a reader needs: state the operative part where the code is, even when the ADR carries the reasoning.

## Debugging

- Printing and experimenting is always quicker than a premature hypothesis. To prove one, write a small test in the crate it's about. `RUST_LOG_TEST` sets the log level in tests.
- Every failure a run surfaces is pinned or instrumented in the same turn. "Pre-existing", "unrelated" and "my change didn't cause it" are not findings, and neither are two clean runs after a change.
- `../keyhive` and `../subduction` are ours to instrument. Ask before *concluding* that a bug is upstream, not before adding a log line.
- Keep instrumentation in its own commit, apart from fixes and pin bumps, so that it can be dropped on its own.

## Test code

- Test code is audited less than production code, so take a gardening hand to it. Flag useless or shallow tests for removal. Pull repeated setup into common code. Snapshots (`insta`) and tables (`utils_rs::table_tests!`) help a test stay useful.
- Never skip or ignore a test unless asked to. It hides a broken test from reviewers.
- Layout and style are in [CONTRIBUTING.md](CONTRIBUTING.md#tests).

## Building and checking

Work inside `nix develop`, on every machine. Its `cargo` goes through mbx, a build cache every worktree shares.

- Leave `CARGO_TARGET_DIR` and `RUSTC_WRAPPER` unset, and never use a target directory or a Gradle home of your own.
- Never use `nix develop path:.` (it copies build output into the store) or `.#ci-rust` (CI's shell, which bypasses mbx).
- Don't build, check or lint the legacy daybook stack: `src/daybook_*` and `src/plug_*`.

```sh
cargo clippy --all-targets --all-features -p <crate>   # over cargo check
cargo nextest run -p <crate>                           # over cargo test
treefmt                                                # or treefmt <files>
cargo x guardrails lint                                # structure, dependencies, SQL, docs
cargo x guardrails api --all --check                   # --bless after a deliberate public change
prek -a --stage pre-push                               # the slow hooks CI also runs
```

The pre-commit hook runs the fast checks on the files you commit, from the dev shell only: commit from anywhere else and nothing is checked until CI. It fails when it had to format a file: `git add` it and commit again.

## Version control

- **Under `.agent-duel/worktrees`, or with `$PASEO_CURRENT_BRANCH` set: `git` only.** Never run `jj`, and never touch or create `.jj`. The duel's promotion is built on git.
- **Anywhere else, `jj` is probably in use.** Avoid raw git mutations that could mess up its state.
- To resolve a `jj` conflict, take each commit that `jj log` marks `(conflict)`, oldest first: `jj edit <commit>`, `jj new`, fix the files, `jj squash -m "<message>"`. The empty commit shows exactly what the resolution changed. Then check `jj st`, and `jj log` for descendants that picked up new conflicts.

## Reading, delegating, waiting

- If you can't read a link you were given, ask for its contents. NEVER ASSUME THE CONTENTS OF A LINK YOU HAVEN'T SEEN!
- Limit your own output, and don't run broad, speculative searches that flood the context.
- Compacting? Tell whoever reads the summary to read this file again, and the files it links to that matter to the task.
- Ask before ever using subagents.
- Never end a turn on background work that nothing will report, and never detach it (`setsid`, `nohup`, `&`). It has stalled work for hours.
- Never edit `docs/wiki/` or `docs/DEVDOC/`, even if asked to. They are the operator's own notes.

## Working on X

A skill is `.agents/skills/<name>/SKILL.md`: a procedure to follow. The rest are files to read first.

| Working on | Read |
|---|---|
| Any crate: the map, workspaces, targets, features | [src/README.md](src/README.md), [src/AGENTS.md](src/AGENTS.md) |
| SQL, queries, migrations | [src/sqlite_rs/README.md](src/sqlite_rs/README.md) |
| Sync that fails or retries, the big_sync ↔ keyhive race | [src/big_hive/AGENTS.md](src/big_hive/AGENTS.md) first, then skill `stress-sync-investigation` |
| A failure that repeats every time | skill `rr-debugging` |
| Hub commands, events, mailboxes, "done" that wasn't | skill `message-ordering-audit` |
| State machines, stores, protocols between nodes | skill `state-machine-verification` |
| The keyhive and subduction forks, and their pins | skill `fork-pinning-and-upstream-sync` |
| Latency, CPU, memory, IO | skill `perf-investigation`; `benchmarking` for numbers tracked across builds |
| Cabinet datums and Lexicons | skill `lexicon-authoring` |
| claytxt and daytxt UI | skills `claytxt-design-language`, `claytxt-signal-idioms`; [the kit](src/clay_dioxus_kit/README.md) |
| Looking at or driving the daytxt GUI | skill `daytxt-gui-loop`, never the operator's desktop |
| The native app and what Blitz can't do | skills `daytxt-native-dev-loop`, `blitz-dioxus-native-limits` |
| Browser tests | skill `playwright` |
| Guardrails, `public.md`, generated files, `cargo x` | [src/xtask/README.md](src/xtask/README.md); [src/xtask/AGENTS.md](src/xtask/AGENTS.md) to change them |
| The dev shell, Nix, mbx | [src/nix/README.md](src/nix/README.md) |
| Scripts, Compose, `wit/deps` | [x/README.md](x/README.md) |
| Docs, ADRs, FDRs, and where a new rule goes | [docs/README.md](docs/README.md) |
| Branches and pull requests | skill `pr-stacks` |
| Subagents, once you've been told to use them | skill `delegating-to-subagents` |
