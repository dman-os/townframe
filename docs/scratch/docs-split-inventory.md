# Splitting AGENTS.md and CONTRIBUTING.md: the inventory

Status: working note for `stack/fp-docs-lane` (tooling ledger T5). Every row was decided before a file was moved.
Owner: flashpoint tooling lane; the operator reviews.
Updated: 2026-12-26
Scope: every rule, section and fact in the root `AGENTS.md` (246 lines) and `CONTRIBUTING.md` (312 lines) at `986d4cf46`.

One row for each rule or fact, in the order the files had them. **Keep** means it stays in the file it was in, **move**
names the new home, **rewrite** means the claim was wrong or the text too long for what it says, **delete** says what
makes it unnecessary. "Checked" is what was read or searched for in the tree. Nothing was built: the checks are text and
`grep` only.

Homes used below:

| Short name | File |
|---|---|
| AGENTS | `AGENTS.md` |
| CONTRIBUTING | `CONTRIBUTING.md` |
| src/README, src/AGENTS | `src/README.md`, `src/AGENTS.md` |
| xtask/README, xtask/AGENTS | `src/xtask/README.md`, `src/xtask/AGENTS.md` |
| nix/README | `src/nix/README.md` |
| x/README | `x/README.md` |
| sqlite/README | `src/sqlite_rs/README.md` |
| hive/AGENTS | `src/big_hive/AGENTS.md` |
| docs/README | `docs/README.md` |
| subagents skill | `.agents/skills/delegating-to-subagents/SKILL.md` |

## AGENTS.md

| # | Rule or fact | Verdict | Why | Checked |
|---|---|---|---|---|
| A1 | `./README.md`, `./CONTRIBUTING.md` at the top | Rewrite in AGENTS | Bare paths say nothing about why to read them | Both exist |
| A2 | "Don't be lazy with solutions" banner, 7 copies | Keep one, delete six | Asked for. `[!INFO]` is not a GitHub alert type either, so it becomes a plain quote | 7 copies counted |
| A3 | Breaking changes: change the interface, no shims, ask or assume all sites change | Keep | The operator's rule | Nothing enforces it |
| A4 | Most errors are programming errors and should crash; `todo!()`; unexpected JSON | Keep, shortened | The operator's rule | Nothing enforces it |
| A5 | Catching a million error types deep in the stack is code smell | Keep | Same | Same |
| A6 | Handle network errors and user input, at the edges | Keep | Same | Same |
| A7 | Type state, trust invariants, correct in construction | Keep | Same | Same |
| A8 | Don't swallow errors with empty catches or catch-and-log | Keep | `clippy.let_underscore_must_use` is only `warn` and covers `let _ =`, not a logged error | `[workspace.lints]` in `Cargo.toml` |
| A9 | "Especially critical in Kotlin or UI code": crash or toast | Rewrite: UI code only | The Kotlin app is legacy and off the validation path | `src/daybook_compose` is out of the workspace |
| A10 | The last handler of a tokio task unwraps; the pattern; the panic handler | Keep | The hook is real | `src/utils_rs/tracing.rs:75`, `src/utils_rs/testing.rs:60` |
| A11 | Never ignore a channel send error; shutdown order; broadcast is the exception | Keep | `ERROR_SEND_DISCARDED` only sees `.send(..).ok()`. `src/clay_rt_wasmtime/guardrails.toml` cites this rule as `AGENTS.md` | `src/xtask/guardrails/analysis.rs` |
| A12 | Never add `skip` to tests unless asked | Keep | `ERROR_IGNORED_TEST` accepts `#[ignore = "reason"]`, so the rule is wider than the lint | `analysis.rs` |
| A13 | `FIXME: rewrite this in CONTRIBUTING.md` over "Checks" | Delete | This split is that rewrite | |
| A14 | Android and Kotlin tools are only in `nix develop .#android` | Move to nix/README | A fact about one shell | `devshells.nix`: `android ? false` adds `androidBuildInputs` |
| A15 | Format with `treefmt`; the hook fails when it changed a file; commit from the dev shell | Keep | Decided. True today | `treefmt.toml`, `.githooks/pre-commit`, `.pre-commit-config.yaml` |
| A16 | Legacy daybook stack: don't build, check or lint it | Keep one line; the list moves to src/README | Everybody needs the ban, few need the list | `exclude` in `Cargo.toml`; `x/check-dayb.ts` exists |
| A17 | `cargo x` subcommand groups | Move to xtask/README | | `src/xtask/main.rs`: `sql`, `cli`, `guardrails` |
| A18 | Prefer `cargo clippy --all-targets --all-features -p …` over `cargo check` | Keep once (with A66) | Said three times | |
| A19 | Small tests can validate ideas | Merge into A40 | Duplicate | |
| A20 | Run `guardrails lint`, `api --all --check`, `doctor` | Keep the commands; what they check moves to xtask/README | | `src/xtask/guardrails.rs` |
| A21 | `guardrails plan`, `guardrails overlap` | Move to xtask/README | | Both subcommands exist |
| A22 | `check-matrix` and the target contracts | Move to src/README (contracts) and xtask/README (command) | Said again in C10 | `guardrails/matrix.rs` |
| A23 | Guests live in the `src/wasm_utils_rs` workspace; keep three lockfiles in sync; seed guest locks from the root one | Move to src/AGENTS | A trap nobody sees from the code | Three `Cargo.lock` files tracked |
| A24 | mbx: what it is, the shim, the store, the shared budget, managed targets | Move to nix/README | Said again in C16 to C19 | `src/nix/mbx.nix`, `devshells.nix` |
| A25 | Leave `CARGO_TARGET_DIR` and `RUSTC_WRAPPER` unset; no `split-debuginfo` | Keep the rule; the reasons move to nix/README | Doctor fails on `CARGO_TARGET_DIR` and `split-debuginfo`, and only prints `RUSTC_WRAPPER` | `guardrails.rs`, `.cargo/config.toml` |
| A26 | "A session started before the switch still carries it: `env -u CARGO_TARGET_DIR nix develop`" | Rewrite in nix/README without the switch | History; the command is still useful | |
| A27 | Don't run Cargo outside the dev shell | Keep | | `devshells.nix` shell hook |
| A28 | The cache directory is per machine, on the checkouts' filesystem | Move to nix/README | Machine setup | |
| A29 | One mbx version per machine; `/opt/mbx/current`; bump the pin on main | Move to nix/README | Machine setup | The shell hook prefers `/opt/mbx/current` |
| A30 | `mbx explain --last`, `stats`, `gc --dry-run`, `tui` | Move to nix/README | | Can't be run here: taken from the old text |
| A31 | Never `nix develop path:.`; never `.#ci-rust`; a real `target` directory is a stray build | Keep the two bans; the reasons and the stray `target` move to nix/README | The bans are for everyone | `ciRustShell` has no mbx |
| A32 | Don't address TODOs or FIXMEs unless told to | Keep, merged with A64 | | |
| A33 | Preserve comments, except an agent's progress comments | Keep | | |
| A34 | Explain the mechanism at the site; an ADR pointer is no substitute | Keep | | |
| A35 | Decision records, five rules | Delete from AGENTS, one index row | All five are in docs/README already, except "amend or supersede in the same pull request", which moves there | `docs/README.md` |
| A36 | big_sync and keyhive race: the retries are intended | Rewrite in hive/AGENTS, with a row in the AGENTS index | The principle holds. The code it names is gone: `src/big_sync` and `src/big_repo` don't exist, and `big sync object task failed; rescheduling` is only in a comment of legacy `daybook_core` | `src/big_hive/sync.rs:60-110`, `src/big_hive/sync/backend.rs:390-450` |
| A37 | `INSTR sync response`, `resp ingested`, `keyhive protocol error: storage error` | Delete | Nothing in `src/` logs any of them. The lines that exist now are named in hive/AGENTS | `grep` over `src/` |
| A38 | `instr` is off even under `info`; add `instr=info` | Move to hive/AGENTS | Still true | `src/utils_rs/tracing.rs:16` prepends `instr=off` |
| A39 | `RUST_LOG_TEST` sets the level in tests | Keep | | `src/utils_rs/testing.rs` |
| A40 | Print and experiment before theorising; prove it with a test in the crate | Keep | The operator's rule | |
| A41 | No demo commands or heavy dependencies in `src/xtask` | Move to xtask/AGENTS | Only matters there | |
| A42 | Every failure is pinned or instrumented in the same turn | Keep | The operator's rule | |
| A43 | `../keyhive` and `../subduction` are ours to instrument | Keep | | Patches in `Cargo.toml` point at the forks |
| A44 | Instrumentation in its own commit | Keep | The `pr-stacks` skill cites it as `AGENTS.md` | |
| A45 | Seven bullets of skill names | Rewrite as the index table | `ERROR_SKILL_DOC` needs every name in AGENTS | 15 directories in `.agents/skills`, all listed |
| A46 | Never the operator's desktop for GUI work | Keep, in the index row | A ban, not a pointer | |
| A47 | VCS inside Agent Duel: git only; `$PASEO_CURRENT_BRANCH` | Keep, shortened | | `paseo.json` exists |
| A48 | VCS outside: `jj`, no raw git mutations | Keep | | |
| A49 | Resolving conflicts with `jj`: six steps and three notes | Rewrite, 4 lines | The steps matter; the commentary doesn't | |
| A50 | Performance: what to flag | Keep | The operator's rule | |
| A51 | SQL is formatted commas first, with an example | Move to sqlite/README | Only matters with SQL. The example used `big_repo_keyhive_event_log`, a table that is gone; it now uses a real query | `treefmt.toml` has no SQL formatter |
| A52 | Leave untouched query strings alone | Move to sqlite/README | Same | |
| A53 | Top level symbol proliferation | Keep | Wider than `ERROR_MODULE_ITEMS` (40 items). An ADR cites it as `AGENTS.md` | `docs/adrs/2026-11-11-cartridge-configuration-documents.md` |
| A54 | Never assume the contents of a link you couldn't read | Keep | | |
| A55 | After compaction, say to re-read AGENTS.md and what it links | Keep | | |
| A56 | pi's truncation limits; use your own limits; no broad searches | Keep the rule, move pi's numbers to the subagents skill | True of every harness | |
| A57 | Cheating: no shallow fixes, no whole table in a `HashSet` | Keep | The operator's rule | |
| A58 | Test code: garden it, flag useless tests, share setup | Keep | An ADR cites the "Test code" section, so the heading stays | `docs/adrs/2026-11-28-verification-strategy-…` |
| A59 | "Snapshot tests, TDD and the macros for TDD" | Rewrite: `insta` and `table_tests!` | What the repo has is a table-driven test macro | `src/utils_rs/macros.rs`; 17 files use `insta` or tables |
| A60 | No Cargo integration tests | Merge into C46 (CONTRIBUTING) | Said twice | No crate has one |
| A61 | Unit tests inline; `e2e` module for end-to-end tests | Move to CONTRIBUTING, merged with C38 | The two files disagreed. See "Lines that change" below | 229 files with inline tests, 153 `tests.rs`, 16 `e2e.rs` |
| A62 | No internal timeouts in tests | Merge into C53 (CONTRIBUTING) | Said twice | `.config/nextest.toml` kills at 120 s by default |
| A63 | Push back; don't boil the ocean; ask when unsure | Keep | The operator's rule | |
| A64 | Flag a FIXME the task grazes | Keep, merged with A32 | They read as a contradiction when apart | |
| A65 | Never set a target directory of your own; the same for `GRADLE_HOME` | Merge into A25 | Said three times | |
| A66 | Prefer nextest, prefer clippy | Merge into A18 | Said three times | |
| A67 | Subagents in pi: background, resume, reuse, eviction, forks, prompt contract, verification | Move to the subagents skill | A procedure for one harness | Not checkable from the tree: moved as written |
| A68 | Ask before using subagents | Keep | A rule for every session | |
| A69 | Never end a turn on background work nothing will report; never detach | Keep in short, the rest in the subagents skill | It stalled work more than once | |
| A70 | The manager checks liveness and doesn't idle | Move to the subagents skill | Same | |

## CONTRIBUTING.md

| # | Rule or fact | Verdict | Why | Checked |
|---|---|---|---|---|
| C1 | "Throw yourself or tokens at the code"; design and research help most | Keep | The operator's voice | |
| C2 | "nix devShell (large, provisions android studio)" | Rewrite | The default shell has no Android, and no shell has Android Studio | `devshells.nix`: the Studio line is commented out |
| C3 | `nix flake show` | Move to nix/README | | |
| C4 | `cargo r -p day_cli -- --help`, `cargo x --help` | Keep | | Both exist |
| C5 | `treefmt`, `cargo nextest run`, `cargo clippy`, the guardrails commands, `prek` | Keep the ones a person needs; `check-matrix` moves to xtask/README | | `.pre-commit-config.yaml` has both stages |
| C6 | Host and guest targets | Move to src/README | | |
| C7 | Host modules are "`daytxt_web`, `clay_rt_wcmp_web`" | Rewrite | Also `big_node_web`, `big_hive_web`, `big_automata_web`, `iroh_blobs_opfs_web` | `x/*-web.ts` |
| C8 | Guest components are "`micro_counter`, `clay_mdk` examples" | Rewrite | Every packaged micro, `micro_collection_probe`, `test_wflows`, `test_nodule_guest`, `micros_nodule_guest` | `packagedMicros` in `x/daytxt-packages.ts`; `src/wasm_utils_rs/Cargo.toml` |
| C9 | "ADR 018 §Migration result" | Rewrite by topic | Records are cited by topic | ADR browser-guest-engine exists |
| C10 | `x/check-daytxt.ts --prepare-only` exports `DAYTXT_*_COMPONENT` | Move to src/AGENTS | Tests panic without it, and nothing says so until they do | `src/clay_rt_wasmtime/tests.rs:1989`; CI does the same |
| C11 | "The root workspace owns native applications and portable libraries"; "`src/wasm_utils_rs` owns Wasm applications and components" | Rewrite in src/README | False: the micros and the browser hosts are root members | `members` in both manifests |
| C12 | "Native `--workspace --all-features` never includes Wasm entrypoints" | Delete | False: `daytxt_web`, `big_*_web` and `micro_*` are root members, whose native binary is empty on purpose | `src/big_node_web/main.rs` |
| C13 | Contracts: `[builds.<target>]`, `powerset`, `required_features`, what one run costs | Move to src/README | | `guardrails/matrix.rs` |
| C14 | `ERROR_FEATURE_CONTRACT`, `ERROR_PLATFORM_FEATURE`, `ERROR_TARGET_BOUNDARY` | Move to src/README | Enforced, but the reason is worth having | `matrix.rs` |
| C15 | CI checks the three targets in separate jobs; `Format with treefmt` | Delete | The first is visible in the workflow, the second said elsewhere | `.github/workflows/checks.yml` |
| C16 | The command that builds the guests | Move to src/README | | Same command in `checks.yml` |
| C17 | Guest profiles use `opt-level = 3` | Delete | Visible in the manifest | `src/wasm_utils_rs/Cargo.toml:93` |
| C18 | `src/btress_sysadmin` is its own workspace because of cargo-leptos | Move to src/README | | Excluded in `Cargo.toml` |
| C19 | mbx "pinned as a flake input" | Rewrite in nix/README | It is a release binary pinned by hash | `src/nix/mbx.nix` |
| C20 | sccache got 0% hits; the 2026-11-09 timings | Delete | History. Later measurements are in `docs/scratch/mbx-hit-rate.md` | |
| C21 | Host C goes through mbx because the shell unsets `CC` and `CXX` | Move to nix/README | | `unset CC CXX` in the shell hook |
| C22 | Code that finds build output reads `CARGO_TARGET_DIR`, else `target` | Move to src/AGENTS | A rule for code | `src/big_node/e2e/nodule_wasm.rs:131`, `src/wflow/test.rs:590` |
| C23 | `resolver.feature-unification = "workspace"` and `"selected"` | Move to src/README; CONTRIBUTING keeps a pointer that names the setting | Six `x/*.ts` files and `src/nix/packages.nix` send readers to CONTRIBUTING for it | `.cargo/config.toml` |
| C24 | "That is only safe because Wasm entrypoints live in their own workspace" | Rewrite | False for the same reason as C12. What makes it safe is that every root Wasm build passes `"selected"` | `x/daytxt-packages.ts:61` |
| C25 | `-p utils_rs --target wasm32-unknown-unknown` fails in `mio` | Keep the fact in src/README | The error people meet | Not rerun |
| C26 | Documentation guardrails: links, record names, scratch front matter, skills | Move to docs/README | | `guardrails/docs.rs`, `records.rs` |
| C27 | `docs/guardrails.toml`, `bless`, `debt` | Move to xtask/README | The same rules for every package | `guardrails/debt.rs` |
| C28 | Generated files: resolve sources first, then regenerate; `public.md`; `opt_out` | Move to xtask/README; one line stays in CONTRIBUTING | | 101 `public.md` files, 3 crates with `opt_out` |
| C29 | "Both root and guest `Cargo.lock` files"; divergence check is a follow-up | Merge into A23 | There are three; the follow-up is in the guardrail tracker | |
| C30 | Don't renumber applied migrations; don't change a cited record's topic | First to sqlite/README, second to docs/README | | Migration hashes live in each `guardrails.toml` |
| C31 | Repo guide: the crate list | Rewrite in src/README | 11 entries for 146 directories, and most are legacy or gone | `src/`, `Cargo.toml` |
| C32 | Repo guide: `src/big_sync`, `src/big_repo` | Delete | Neither exists. `big_sync_core` and `big_hive` are what is left | `ls src` |
| C33 | Repo guide: `src/mltools`, `src/pauperfuse`, `src/native_utils_rs`, `src/am_utils_rs`, `src/wflow` | Rewrite: marked legacy or unused | Only legacy crates use them; nothing uses `pauperfuse` | `grep` over every `Cargo.toml` |
| C34 | "The nix flake will put them in your PATH" | Move to x/README | | `export PATH=$PATH:$PWD/x/` |
| C35 | The shell loads `.env` | Move to nix/README | | `x/load-dotenv-safe.sh` |
| C36 | `tools/compose.yml`, profiles, the two scripts | Move to x/README | | Profiles `db`, `auth`, `cli`, `disabled` |
| C37 | No crate with a `src/` directory; no needless depth | Keep | Nothing enforces it | Exceptions: `secret_utils_rs`, `forges_nodule`, `big_ndk_ts`, `btress_auth` |
| C38 | Module directories; tests in `foo/tests.rs` and `foo/tests/<topic>.rs`; name by topic | Keep | | |
| C39 | `#[path]` is banned | Delete from the style rules; listed in xtask/README | `ERROR_PATH_ATTRIBUTE` | `analysis.rs` |
| C40 | `autotests = false` for a crate with `tests` beside `Cargo.toml` | Move to src/AGENTS | A trap | 4 crates set it |
| C41 | Put common types in the crate's `interlude` | Delete, replaced by the import rules | Decided: interludes are going away | Tooling ledger T8 |
| C42 | `Res`, `ferr!` ("an alias of `eyre::eyre!`") | Rewrite in CONTRIBUTING | `ferr!` is `eyre::format_err!` | `src/utils_rs/lib.rs:45-49` |
| C43 | `expect_tags` instead of `unwrap` or a useless message | Keep; adds `ERROR_ACTOR` for actor mailboxes | | `src/utils_rs/lib.rs:86-107` |
| C44 | No single letter names | Keep | `disallowed-names` is in the root `clippy.toml`, which `src/clippy.toml` shadows, so nothing checks it | Clippy reads the nearest file; tooling ledger T16 |
| C45 | No `DHashMap` across tasks | Delete from the style rules; listed in xtask/README | `ERROR_SHARED_ASYNC_STATE`, plus `await-holding-invalid-types` | `analysis.rs`, `src/clippy.toml` |
| C46 | No Cargo integration tests | Keep | Nothing enforces it | |
| C47 | Cursors are long polled; a `stream` needs a reason in its ADR | Move to src/AGENTS | A design rule for services | ADR cursor-consumption-is-long-poll |
| C48 | "Generalises big_sync's `replay_page` (ADR 012 §9)" | Delete | History, and a number | |
| C49 | "Git submodules?" | Delete | There are none | `.gitmodules` is commented out |
| C50 | `buffered_unordered` over `buffer_unordered` | Keep | Nothing enforces it | |
| C51 | Avoid adding dependencies | Keep | Path dependencies are policed, outside ones aren't | |
| C52 | `#[expect]`, never `#[allow]` | Delete from the style rules; listed in xtask/README | `ERROR_ALLOW_ATTRIBUTE`, `ERROR_LINT_REASON` | `analysis.rs` |
| C53 | No timeouts in tests | Keep, with A62 | | |
| C54 | Take by value what you always clone | Keep | `needless_pass_by_value` is another rule, and off | |
| C55 | Collapse `if` statements | Delete | `clippy::collapsible_if` is on by default, and CI runs `--deny warnings` | `.github/workflows/checks.yml:152` |
| C56 | Inline `format!` arguments | Keep | `uninlined_format_args` is not on, and the code breaks it | `[workspace.lints]` |
| C57 | Method references over closures | Keep | `redundant_closure_for_method_calls` is not on | Same |
| C58 | No bare `bool` or `Option` parameters | Keep | Nothing enforces it | |
| C59 | `/_param_name_/` comments | Rewrite: `/*param_name*/` | A formatter mangled the text. The lint it cites is not installed here | `src/clay_docs/lib.rs` uses the right form |
| C60 | Exhaustive matches | Keep | Nothing enforces it | |
| C61 | Doc comments on new traits | Keep | `missing_docs` is not on | |
| C62 | Compare whole objects in tests | Keep | | |
| C63 | `assert!(old.is_none(), "fishy")` | Keep | | |

## New text

| Text | Where | Source |
|---|---|---|
| The scheme: which file is for what, line budgets | docs/README | The operator's decision |
| One import per line, three groups, `use` before `mod`, at most one `super` | CONTRIBUTING | Decided (T9, T10). `rustfmt.toml` has only `imports_granularity = "Item"` today |
| `wit/deps` is checked in as one store and symlinks | x/README | Decided (T3), being built. File names to confirm |
| What each refusal of a pull means | hive/AGENTS | Read from `Refusal` in `src/big_hive/sync/backend.rs` and `src/big_hive/facade/net.rs` |
| What a new crate needs; what a new guardrail runs into | src/AGENTS, xtask/AGENTS | `ERROR_POLICY_MISSING`, `ERROR_TARGET_CONTRACT`, `guardrails/debt.rs` |
| `compose-down.ts` deletes the volumes | x/README | It runs `compose down -v` |
| How to run it, where to start reading | README | There was none |
| Which `x/` scripts call crates that are gone | x/README | `x/dev.ts`, `test-rust.ts`, `dev-gran.ts`, `build-btress-http.ts`, `deploy-btress.ts`, `db-mig*.ts`, `db-seed*.ts` name directories that don't exist |
| `src/README.daytxt.md` | Folded into src/README and deleted | It names five packages (`ui`, `showcase`, `desktop`, `mobile`, `web`) that don't exist under those names, and nothing links to it |

## Lines that change when a proposal lands

These still say what is true or allowed today.

- **Test layout (T11).** CONTRIBUTING, "Tests": the lines that allow inline tests and an `e2e` module. They become:
  `foo.rs` declares `#[cfg(test)] mod tests;`, the body is `foo/tests.rs`, larger sets are `foo/tests/<topic>.rs`, and
  oracles, simulations and fakes only tests use sit there too. Helpers for other crates go in `test_support`.
- **Test layout (T11).** src/AGENTS, `autotests = false`: more crates will have a `tests` directory beside `Cargo.toml`.
- **Interludes (T8).** CONTRIBUTING, "Naming and errors": `Res` and `ferr!` come from `utils_rs::prelude`, which
  re-exports a private `interlude`. The path changes if the prelude goes too.
- **Single-letter names (T16)**, **`group_imports` (T9)**, **`use` before `mod` (T10).** CONTRIBUTING, "Imports" and
  "Naming and errors": each line can go once its tool is on.
- **`wit/deps` (T3).** x/README: the store's directory name.
