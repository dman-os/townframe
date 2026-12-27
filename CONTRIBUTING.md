# CONTRIBUTING

Feel free to throw yourself or tokens at the code though I'd personally appreciate help the most in design and research.

If you're an agent, or working beside one, [AGENTS.md](AGENTS.md) has the rules for the work itself: errors, breaking
changes, debugging, version control. The crates are mapped in [src/README.md](src/README.md).

## Getting started

```sh
# enter the dev shell (large; `nix develop .#android` adds the Android and Kotlin tools)
nix develop
# run the day CLI
cargo r -p day_cli -- --help
# run daytxt on the desktop
node x/daytxt.ts desktop
# the repo's own tasks: SQL generation, guardrails
cargo x --help

# format everything, or only the files you name (treefmt.toml)
treefmt
# test and lint one crate, or leave out -p for all of them
RUST_LOG_TEST=info cargo nextest run -p <crate>
cargo clippy --all-targets --all-features -p <crate>
# check the structure, the public APIs and the build setup
cargo x guardrails lint
cargo x guardrails api --all --check
cargo x guardrails doctor
# the fast hooks run on each commit made in the dev shell; to run them over every file
prek -a
# and the slow ones CI also runs
prek -a --stage pre-push
```

More on each: [the dev shell and mbx](src/nix/README.md), [scripts and supporting services](x/README.md),
[`cargo x` and the guardrails](src/xtask/README.md), [docs and decision records](docs/README.md).

`resolver.feature-unification`, which many scripts pass to Cargo, is explained in
[src/README.md](src/README.md#feature-unification).

When a merge conflicts in a generated file (`gen.rs`, `public.md`, a lockfile), resolve the sources first, then
[regenerate it](src/xtask/README.md#generated-files).

## Files and modules

- A crate's sources sit beside its `Cargo.toml`. Avoid crates with a `src/` directory.
- Avoid gratuitous directory depth, such as single-file chains like `a/b/c/d.rs`.
- Module directories are the expected way to split a module: `foo.rs` plus `foo/child.rs`. Name submodules by topic, not `tests_x` or `x_tests_y`.
- Files shared by several targets of one package (examples) can sit beside their roots and be declared with a plain `mod name;`.
- Avoid adding dependencies if possible.

## Imports

- One import per line, no nested braces, in three groups with a blank line between: std, then external crates, then `crate` and `super`. `rustfmt` does both.
- Imports come first in a module, `pub use` too, before any `mod` or other item. The exception is `pub(crate) use name;` for a `macro_rules! name` of the same module, which Rust finds only below the macro.
- A `use` of a child module is not an import. It goes directly below the `mod` that declares the child:

  ```rust
  use std::sync::Arc;

  use tokio::sync::mpsc;

  use crate::Config;

  mod local;
  use local::Flight;
  pub use local::Local;

  mod net;
  use net::*;

  // everything else
  ```

- One `super` is fine, `super::super` isn't: write the path from `crate`.
- Import each name from where it lives, `utils_rs::prelude` included: no `interlude` module that gathers imports for a crate, and no glob import of a prelude of ours.

## Naming and errors

- `Res` is `eyre::Result`, for generic errors. `ferr!` is `eyre::format_err!`, for quick messages. Both come from `utils_rs::prelude`.
- Instead of `unwrap`, or useless messages like "xxx channel was closed" in `expect` and `ferr!`, use the constants in `utils_rs::expect_tags`: `ERROR_CHANNEL`, `ERROR_ACTOR` (the mailbox of a task running an event loop), `ERROR_JSON`, `ERROR_IMPOSSIBLE` (unreachable cases).

## Function signatures

- If a function always clones a parameter or allocates from it, take it by value. A `&str` that's immediately turned into a `String` is the usual case. The signature then says what the call costs.
  - A reference is fine if the clone is on an optional branch, or if the value is turned into something else, such as a `serde_json::Value` into a string.
- Avoid bool or ambiguous `Option` parameters that force callers to write hard-to-read code such as `foo(false)` or `bar(None)`. Prefer enums, named methods or newtypes.
- When you can't change the API, name an opaque positional literal (`None`, a boolean, a number) with the parameter's exact name: `foo(/*dry_run*/ false)`. Strings and chars don't need it.
- Newly added traits have doc comments that explain their role and how implementations are expected to use them.

## Style

- When possible, make `match` exhaustive and avoid wildcard arms.
- Inline `format!` arguments: `format!("{name}")`.
- Use method references over closures when possible.
- Adding a key to a hash map that shouldn't have seen that key before? Add an `assert!(old.is_none(), "fishy")`.
- Prefer `futures_buffered::BufferedStreamExt::buffered_unordered` over `futures::StreamExt::buffer_unordered`.

`cargo x guardrails lint` and Clippy check the rest. [What the lint rejects, and why](src/xtask/README.md#what-lint-rejects).

## Tests

- No Cargo integration tests (`crate/tests/*.rs`) unless asked for.
- The test module is called `tests`, whether it covers a function or a whole crate. Where it goes depends on its size:

  | Tests | Where |
  |---|---|
  | Up to 200 lines | Inline: `#[cfg(test)] mod tests { … }` |
  | Longer | `foo_tests.rs` beside `foo.rs`, which declares it with `#[cfg(test)] #[path = "foo_tests.rs"] mod tests;`. A crate root needs no `#[path]` for its `tests.rs` |
  | About several topics | `foo/tests.rs` for the shared fixtures, and `foo/tests/<topic>.rs` |

- Tests that span modules are topics of the `tests` of the lowest module that contains everything they use. For a whole crate that's `src/my_crate/tests.rs` and `src/my_crate/tests/`, and its `Cargo.toml` says `autotests = false`.
- Compare entire objects over fields one by one.
- Don't put timeouts in tests unless the wall clock is part of the contract. It's been proven hard to get values that hold under different CI conditions, and nextest already kills a test that hangs (`.config/nextest.toml`).
