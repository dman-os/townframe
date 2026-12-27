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
| T6 | Green #689 and fix the seed 1 hang | Seed 1 is fixed: 210 keyhive tests pass, commit on `arena/seed1-fix`. A leaked partial node and two browser failures are left |

## Next

| Id | What | State |
|---|---|---|
| T8 | Remove every `interlude` module (227 of 1,689 files use one) | Decided. Needs builds, so it waits for disk on alpha |
| T9 | `rustfmt`: one import per line, in three groups with a blank line between (`group_imports = "StdExternalCrate"`) | Decided. 897 files change |
| T10 | Guardrail: `use` before `mod`, and no `super::super` (211 uses) | Decided. `rustfmt` can do neither |
| T11 | Test layout: the name is always `tests`, never `e2e`. Up to 200 lines stay inline, longer ones go in `foo_tests.rs` beside `foo.rs`, and `foo/tests/` is only for several topic files. `#[path]` is allowed for `foo_tests.rs` only. No folder holds a single `tests.rs`, and Clippy bans `mod.rs` | Decided. 30 inline modules move out, 41 lone `tests.rs` become `foo_tests.rs`, 6 go back inline, 9 `mod.rs` go |
| T12 | Wire contracts move to each crate's `public.md`; retire `wire_surfaces`; a guardrail finds undeclared datums and methods | Proposed |
| T13 | Mark what is stable; everything else is unstable | Proposed |
| T14 | Examples good enough to publish: pilots are a commented `node.json`, a small nodule and a small micro. Measure what they cost to run | Decided in principle, pilots proposed |
| T15 | Silcrow pilot on one accepted ADR, without `silcrow install` | Decided. `2026-11-29-the-walker-kit.md` is still `proposed` although it is built |
| T16 | Single-letter names in Clippy; merge the two `clippy.toml` files | Decided, last of the mechanical ones |
| T17 | `[profile.dev]`: line tables only, no debug info for dependencies | Decided in principle |
| T18 | Move the fixture-only `*_web` crates out of the root of `src/` | Decided in principle |
| T19 | Remove the 17 or so workspace dependencies Cargo reports as unused | Mechanical |
| T20 | Finish the bumps: nightly `2026-12-25`, Quint `0.35.0`, Apalache `0.62.4`, `@playwright/test` in six `package.json` files | Decided. The Nix half is uncommitted in the main tree |
| T21 | Burn down `LEGACY_DEBT`, inline SQL first | Decided |
| T22 | Eight `_apalache-out` files are tracked | Mechanical |
| T23 | Eight broken links in `docs/wiki`: people only, so the operator runs the fix | Waiting for the operator |
| T24 | 28 decision records are still `proposed` | Waiting for the operator |
| T25 | mbx 1.31.0 → 2.6.0, which fixes "output file … is not writeable" and one checkout making another rebuild. Every worktree on a machine must use one version | Alpha runs 2.6.0 since 2026-12-26. `src/nix/mbx.nix` still pins 1.31.0 and moves with T20: every local worktree has to switch together |
| T26 | `x/` runs on Node instead of Deno, whose runtime support ends in October 2027. Scripts for crates that are gone are deleted | Decided. In progress on `stack/fp-x-lane` |
| T28 | Delete `src/pauperfuse`, which nothing depends on | Waiting for the operator |
| T27 | `guardrails debt` lets a rule in that `main` does not know yet | With T10 |

## Waiting for this lane

- C29 (replay scale), right after the flashpoint stack: see [big-hive-remaining-work.md](big-hive-remaining-work.md).
- The swipe engine, `origin/wip/claytxt/feat/dayframe-kit-swipe`.
- Review findings on #612: see [2026-12-19-stack-612-review-findings.md](2026-12-19-stack-612-review-findings.md).
- Guardrail backlog GR-01 to GR-28: see [agent-guardrails-open-items.md](agent-guardrails-open-items.md). T9 closes GR-10.

## Done

| What | PR |
|---|---|
| Dev shells: 207 fewer packages in the default one, `ci-rust` nearly halved, no `LD_LIBRARY_PATH`, and the hook in a script of its own | `stack/fp-61-nix-shells` |
| `AGENTS.md` and `CONTRIBUTING.md` split into nested files, with a lint for length and links | #701 |
| WIT dependencies are checked in: 19 files and 137 links, nothing fetched on shell entry or in CI | #700 |
| The hand-rolled WebSocket and XRPC subscription transport are gone; in-process streams stay | #699 |
| Fast hooks on every commit from the dev shell, in any worktree; `nix flake check` replaced by `treefmt` and hooks; clippy in its own CI job | #698 |
| Records recovered, named by date, and required to be tracked | #691, #692 |
| Each library's public API reads as Rust in `public.md`, on by default | #695, #697 |
| Every guardrail policy field is enforced; new legacy debt is refused | #696 |
