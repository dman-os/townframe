# Tooling and repository hygiene ledger

Status: active
Owner: operator + the flashpoint tooling lane
Updated: 2026-12-26
Scope: hooks, formatting, guardrails, WIT dependencies, the Nix directory, repository docs, test layout and public contracts. Product work is only listed where it waits for this lane.

One row is one pull request unless it says otherwise. `Decided` means the operator said yes; `Proposed` means
the lane suggested it and nobody has answered. Move a finished row to **Done** with its PR number, never delete it.

## In progress

| Id | What | State |
|---|---|---|
| T6 | Green #689 and fix the seed 1 hang | The hang is fixed. The last failure was slowness: installing the forge service pushed every browser test past 60 s, so only the intxt test loads it now. Waiting for CI |

## Next

| Id | What | State |
|---|---|---|
| T8 | Remove every `interlude` module (227 of 1,689 files use one) | #714 |
| T9 | `rustfmt`: one import per line, in three groups with a blank line between (`group_imports = "StdExternalCrate"`) | #715. Made again on every rebase, never merged by hand |
| T10 | Guardrail: `use` before `mod`, and no `super::super` (211 uses) | #713 |
| T11 | Test layout: the name is always `tests`, never `e2e`. Up to 200 lines stay inline, longer ones go in `foo_tests.rs` beside `foo.rs`, and `foo/tests/` is only for several topic files. `#[path]` is allowed for `foo_tests.rs` only. No folder holds a single `tests.rs`, and Clippy bans `mod.rs` | #713 |
| T12 | Wire contracts move to each crate's `public.md`; retire `wire_surfaces`; a guardrail finds undeclared datums and methods | #710, #711, #712. The decision record in #710 waits for the operator |
| T13 | Show what is stable; everything else is unstable. Marking an item stable needs the operator | The mechanism is in #710 and the datum-level gap is fixed above; nothing is marked stable. A stable schema does not stop a cartridge removing a method — see T46 |
| T14 | Examples good enough to publish: pilots are a commented `node.json`, a small nodule and a small micro. Measure what they cost to run | Decided in principle, pilots proposed |
| T15 | Silcrow pilot on one accepted ADR, without `silcrow install` | Tried 2026-12-27. It caught 7 of 9 deliberate violations, our tests all 9; its fixer damages unrelated text and `accept` silences it. The recommendation is to drop it; waiting for the operator |
| T16 | Drop the single-letter name ban: it sits in the root `clippy.toml`, which `src/clippy.toml` shadows, so it never applied | #708 |
| T17 | `[profile.dev]`: line tables only, no debug info for dependencies | Stays as it is; #708 documents how to turn full debug info back on |
| T18 | Move the fixture-only `*_web` crates out of the root of `src/` | #707 |
| T19 | Remove the 17 or so workspace dependencies Cargo reports as unused | Mechanical |
| T20 | Bumps: nightly `2026-12-25`, Quint `0.35.0`, Apalache `0.62.4`, mbx 2.6.0, `@playwright/test` `1.65.2` in six `package.json` files | Prepared on the bumps branch above #715, not built: alpha disk and the wasmtime pin are handled in-branch, but the TypeScript nodules runtime still needs rebuilding and re-pinning under the new nightly (T35) before it can land |
| T21 | Burn down `LEGACY_DEBT` (323 entries in 43 files), inline SQL first | Deferred by the operator, 2026-12-27 |
| T22 | Eight `_apalache-out` files are tracked | Mechanical |
| T23 | Eight broken links in `docs/wiki`: people only, so the operator runs the fix | Waiting for the operator |
| T24 | 28 decision records are still `proposed` | Waiting for the operator |
| T25 | mbx 1.31.0 → 2.6.0, which fixes "output file … is not writeable" and one checkout making another rebuild. Every worktree on a machine must use one version | Alpha runs 2.6.0 since 2026-12-26. `src/nix/mbx.nix` still pins 1.31.0 and moves with T20: every local worktree has to switch together |
| T27 | `guardrails debt` lets a rule in that `main` does not know yet | #713 |
| T28 | Rows in ledgers and laws say what happens in plain words, with no code symbols (review of #641) | New rows from now on; old ones when touched |
| T29 | Measure what an idle connection costs: one QUIC connection for each realm and peer, two replay sessions on it (documents and blobs), each asking again every 15 s. Count requests, reads, wakes and memory for 1, 10 and 100 realms (review of #641) | After the flashpoint |
| T30 | Theme assets as blobs: a theme can carry images and fonts by blob reference instead of being text only (review of #656) | Needs a design |
| T31 | Audit every micro-facing API, the web surface first, for ways a micro can send data out (review of #656) | After the flashpoint |
| T32 | Events between micros (review of #656) | Needs a design |
| T33 | A better noun than "surface" for the retained tree a micro draws into (review of #656) | Waiting for the operator |
| T34 | The TypeScript forge service checks its Lexicons in as JSON, so that the wire check notices when they and intxt's Rust copies drift apart | After T12 |
| T35 | The TypeScript nodules' runtime is built with our nightly Rust and pinned by its hash, so a new nightly (T20) needs it rebuilt, tested and pinned again | With T20 |
| T36 | The first load of the web app is slow. On a CI machine the node boots for about 25 s, then installs each bundled package one after the other, about 6.5 s each, then the forge service, about 10 s. Boot time and installing in parallel (or after the shell shows) are worth measuring | After the flashpoint |
| T37 | Front pages: 24 crates have none (`//!` in `lib.rs`), and most of the existing ones need rewriting | Decided. After the flashpoint |
| T38 | Unused code can still be excused when the excuse depends on the build target: the lint misses three cases in `big_nodule_rt` | Mechanical |
| T39 | 91 method fields the wire contracts can only call `unknown`: each can get a type written beside its contract | After T12 |
| T40 | CI doesn't run three of the browser suites, and three test files are never compiled: `src/big_node/tests/blob_discovery.rs`, `src/big_node/tests/blobs/metadata.rs`, `src/utils_rs/cheapstr.rs` | Next to T11 |
| T41 | No test covers the deadline of an XRPC call in the browser, which crashed the page until #708 | Mechanical |
| T42 | `cargo fmt` and `treefmt` sort two imports in `daytxt_core` differently | With T9 |
| T43 | More to cut from the dev shell: a JRE in place of the JDK outside the Android shell, `cmake`, `curl`, the static libraries of clang and LLVM, the aarch64 standard library, `GDK_SCALE=2`, `CARGO_BUILD_JOBS=8` | Waiting for the operator |
| T44 | `btress_sysadmin` is a workspace of its own, so checks over the main workspace miss it, and it lists a patched `hyper` that it doesn't use | Mechanical |
| T45 | The node tests are slow: a test with three nodes takes about 100 s on a good CI machine. Much of it looks like compiling the same nodule on every boot, which nobody has measured | After the flashpoint |
| T46 | Schema stability is not cartridge stability: a stable Lexicon does not stop its cartridge removing the method, so depending on a method is only guaranteed by the application dependency model (manifests, requirements, registry), not by the wire contract. Raised 2026-12-28 | Later date |

## Waiting for this lane

- C29 (replay scale), right after the flashpoint stack: see [big-hive-remaining-work.md](big-hive-remaining-work.md).
- The swipe engine, `origin/wip/claytxt/feat/dayframe-kit-swipe`.
- Review findings on #612: see [2026-12-19-stack-612-review-findings.md](2026-12-19-stack-612-review-findings.md).
- Guardrail backlog GR-01 to GR-28: see [agent-guardrails-open-items.md](agent-guardrails-open-items.md). T9 closes GR-10.

## Done

| What | PR |
|---|---|
| The app works in Firefox, and CI tests it there | #705 |
| `src/pauperfuse` and seven unused tools of the dev shell deleted | #704 |
| `x/` runs on Node instead of Deno, with no npm package. 17 dead scripts deleted | #703 |
| Dev shells: 207 fewer packages in the default one, `ci-rust` nearly halved, no `LD_LIBRARY_PATH`, and the hook in a script of its own | #702 |
| `AGENTS.md` and `CONTRIBUTING.md` split into nested files, with a lint for length and links | #701 |
| WIT dependencies are checked in: 19 files and 137 links, nothing fetched on shell entry or in CI | #700 |
| The hand-rolled WebSocket and XRPC subscription transport are gone; in-process streams stay | #699 |
| Fast hooks on every commit from the dev shell, in any worktree; `nix flake check` replaced by `treefmt` and hooks; clippy in its own CI job | #698 |
| Records recovered, named by date, and required to be tracked | #691, #692 |
| Each library's public API reads as Rust in `public.md`, on by default | #695, #697 |
| Every guardrail policy field is enforced; new legacy debt is refused | #696 |
