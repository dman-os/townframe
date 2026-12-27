# The Nix files

`flake.nix` only wires these together.

| File | What it is |
|---|---|
| `devshells.nix` | The shells |
| `dev-shell.sh` | What entering `nix develop` or `.#android` runs |
| `packages.nix` | What `nix build` makes: the packaged micros and the web app |
| `toolchains.nix` | The Rust toolchains, shared by both |
| `mbx.nix`, `wash.nix`, `formal-tools.nix` | Pinned tools: the build cache, the WIT fetcher, Quint and friends |

`nix flake show` lists everything there is.

## Shells

| Shell | For |
|---|---|
| `nix develop` | All work, on every machine |
| `nix develop .#android` | The same, plus the Android SDK and NDK, the Kotlin tools and the Android Rust targets |
| `nix develop .#deploy` | Deploying the web app and running `src/infra`. Small, with no Rust |
| `.#ci-rust`, `.#ci-desktop`, `.#ci-android` | CI. Don't develop in them |

The hook puts mbx's Cargo and `x/` on `PATH`, points git at `.githooks`, and loads `.env` if there is one.

- **Never `nix develop path:.`** It copies untracked build output into the store, and rebuilds the toolchain from source.
- **Never develop or verify in a CI shell.** Its Cargo is the bare toolchain, so it bypasses mbx and writes a `target` that nothing prunes.
- **No shell sets `LD_LIBRARY_PATH`,** because it breaks the machine's own `git` and `nix`. A library that a program opens by name goes in `guiLibs`, which the linker writes into what we build.
- **Playwright's version is the shell's.** The browsers come from Nix, so `@playwright/test` in each `package.json` must match. `cargo x guardrails doctor` checks it.

## mbx, the build cache

[mbx](https://mr-boxington.jdx.dev/) (mr-boxington) wraps Cargo and the compilers. In the dev shell plain `cargo` already
goes through it. It keys each compilation by its inputs and keeps the outputs in one store on the machine, so a fresh
worktree builds warm. Builds of the same thing wait for one result, and every build on the machine shares one CPU and
memory budget.

Each [workspace root](../README.md#workspaces) gets a managed `target`: a symlink into the cache, which mbx prunes. A
`target` that is a real directory came from a build that bypassed mbx. Delete it once nothing is building there.

What defeats it:

- **`CARGO_TARGET_DIR`** opts the checkout out of managed targets, and `cargo x guardrails doctor` reports it. `nix develop` keeps what the parent shell exported: use a fresh terminal, or `env -u CARGO_TARGET_DIR nix develop`.
- **`RUSTC_WRAPPER`** makes mbx step aside and cache nothing.
- **`split-debuginfo`** in a profile makes every native link unshareable between checkouts.
- **`CC` and `CXX`** route C builds around its shims, so the shell unsets them.
- **Cargo from outside the shell**, in a managed target, changes the fingerprints and recompiles.

`mbx explain --last` says why a compilation missed the cache or bypassed it. `mbx stats`, `mbx gc --dry-run` and
`mbx tui` show savings, what would be pruned, and live builds.

### On each machine

- **Every worktree must run the same version,** because the shim and the cache agent refuse to talk across versions. If `/opt/mbx/current` exists, every worktree uses it, whatever it pins. Upgrade it there, once: install `/opt/mbx/<version>/{bin/mbx,libexec/mbx/cargo}` and repoint `current`. Elsewhere, bump the pin in `mbx.nix` on `main` and rebase.
- **Keep the cache on the checkouts' filesystem** (`mbx settings get cache_dir`), so that restores can link files instead of copying them.
