# Traps in `src/`

[README.md](README.md) has the crate map, the workspaces and the targets.

- **Some tests need a guest built first,** and panic with a missing file or variable until it is.
  - `clay_*`, `micro_*`, `daytxt_*`: run `x/check-daytxt.ts <nextest arguments>`. Or run `x/check-daytxt.ts --prepare-only` and export the `DAYTXT_*` lines it prints before running nextest yourself.
  - `big_node` and `big_nodule_rt` (`test_nodule_guest`), `wflow` (`test_wflows`): the panic prints the command.
- **A guest is built with its features isolated.** A plain `cargo build -p <micro> --target wasm32-wasip3` from the root pulls in native-only features and fails in some crate far from yours, such as `mio`. See [feature unification](README.md#feature-unification).
- **There are three lockfiles:** the root's, `wasm_utils_rs/Cargo.lock` and `btress_sysadmin/Cargo.lock`. A dependency change can touch all three. Change the manifests, let Cargo regenerate each lockfile, and review each. Seed a guest lockfile from the root's, so both resolve to the same versions.
- **A crate with a `tests` directory beside its `Cargo.toml` needs `autotests = false`,** or Cargo builds each `tests/*.rs` as an integration test.
- **Code that looks for build output** reads `CARGO_TARGET_DIR` and falls back to the workspace's `target`. Don't hard-code the path.
- **A crate is never inside another crate's directory.** The guardrails would count its sources as the outer crate's too. A page that only exists to test a crate in a browser goes in `browser_tests/`, see [browser tests](README.md#browser-tests).
- **A new crate** goes in the root `members` list and needs a `guardrails.toml` with a `[builds.<target>]` table for each target it supports and its users in `allowed_dependents`, and a `public.md` (`cargo x guardrails api --package <crate> --bless`). Each internal crate it uses must list it in its own `allowed_dependents`, unless that says `"any"`.
- **A service operation that exposes a cursor is consumed by long polling.** The caller names a cursor, a page limit and a hold, and the server holds the request when it has nothing to send. A `stream` operation needs a stated reason in its own ADR. See [ADR cursor-consumption-is-long-poll](../docs/adrs/2026-10-31-cursor-consumption-is-long-poll.md).
- **`daybook_*` and `plug_*` are legacy** and don't build. A search that lands there has found the old design.
