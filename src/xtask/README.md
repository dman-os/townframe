# `cargo x`

The repo's own tasks, in Rust. `cargo x --help` and `cargo x <group> --help` list every flag.

| Group | What it does |
|---|---|
| `cargo x sql check\|gen\|migrate` | Checks SQL files against a migrated database and generates typed queries from them. See [sqlite_rs](../sqlite_rs/README.md) |
| `cargo x guardrails …` | Checks the structure of the code, the crates' boundaries and the docs |
| `cargo x cli docs` | Checks or rewrites the `day` reference, [docs/cli/day.md](../../docs/cli/day.md) |

Start reading at `main.rs`. The guardrails are in `guardrails/`: `analysis.rs` for Rust code, `manifests.rs` for
`Cargo.toml`, `matrix.rs` for targets, `public_api.rs` for `public.md`, `docs.rs` and `records.rs` for docs.

## Guardrails

```sh
cargo x guardrails lint                     # everything below; or --package <crate>, or files
cargo x guardrails api --all --check        # each public.md still matches its crate
cargo x guardrails doctor                   # environment, rustflags, browser versions
cargo x guardrails check-matrix --package <crate> --dry-run   # the builds a crate promises; drop --dry-run to run them
cargo x guardrails plan <files...>          # which crates a change affects, and what to run
cargo x guardrails overlap                  # symbols, migrations and APIs that sibling worktrees also change
cargo x guardrails records --stranded       # decision records only other branches have
```

Each crate has a `guardrails.toml` with its policy: the internal crates it may depend on,
[the crates that may depend on it](#who-may-depend-on-a-crate), the
[targets and features it supports](../README.md#contracts), the hashes of its migrations, and its exemptions.

### What lint rejects

What you're likely to meet, and what to do about it. Clippy covers the rest: [`clippy.toml`](../clippy.toml) bans what
blocks an executor, changes the environment or holds a guard across an await, and
[`clippy-web.toml`](../clippy-web.toml) what panics in a page. Each ban says what to use instead. Where the call is right,
put an `#[expect]` on it with the reason.

| Finding | Do this |
|---|---|
| `ERROR_ALLOW_ATTRIBUTE`, `ERROR_LINT_REASON` | Suppress a lint with `#[expect(…, reason = "…")]`. Unlike `#[allow]`, it warns once the lint no longer fires |
| `ERROR_PATH_ATTRIBUTE` | `#[path]` is only for `foo.rs` to declare its `foo_tests.rs`. Any other file that seems to need it wants to be a module of its parent directory |
| `ERROR_LONE_TESTS_FILE`, `ERROR_E2E_MODULE` | [Where tests go](../../CONTRIBUTING.md#tests) |
| `ERROR_USE_ORDER`, `ERROR_SUPER_SUPER`, `ERROR_INTERLUDE_MODULE` | [How imports are written](../../CONTRIBUTING.md#imports). `rustfmt` splits and groups them. `ERROR_SUPER_SUPER` is about every path, not only imports |
| `ERROR_SHARED_ASYNC_STATE` | No `DHashMap` or async lock shared between tasks. They deadlock easily. Give the state one owner and send it messages |
| `ERROR_SEND_DISCARDED` | Don't drop a send error with `.ok()`. The [rule and its exceptions](../../AGENTS.md#error-handling) are wider than the lint |
| `ERROR_IGNORED_TEST` | Don't `#[ignore]` a test. The lint accepts a reason, the operator doesn't unless they asked |
| `ERROR_INLINE_SQL` | Put the statement in `sqlite/queries/` |
| `ERROR_FIXED_TEST_PORT`, `ERROR_FIXED_TEMP_PATH` | Bind port zero and keep the listener. Use a temporary directory per run |
| `ERROR_MODULE_ITEMS`, `ERROR_TYPE_ITEMS`, `ERROR_FN_LENGTH`, `ERROR_MATCH_ARM_LENGTH`, `ERROR_INLINE_TEST_MOD` | Split it by responsibility. The limits: 40 definitions in a module, 40 methods on a type, 160 lines in a function, 90 in a match arm, 200 in an inline test module; test code gets more |
| `ERROR_WIRE_CONTRACT` | Add the method or datum to the crate's `contract` test, then [write its files](#wire-contracts) |
| `ERROR_DEPENDENCY_GROUP`, `ERROR_DEPENDENCY_BOUNDARY`, `ERROR_PATH_DEPENDENCY` | Internal crates go first in the manifest, under `# internal`, from the workspace, and are listed in the crate's policy |
| `ERROR_DEPENDENT_BOUNDARY` | The crate you depend on doesn't expect yours. [Who may depend on a crate](#who-may-depend-on-a-crate) |
| `ERROR_STALE_DEPENDENCY` | Remove the crate from the list: the dependency is gone |
| `ERROR_FEATURE_CONTRACT`, `ERROR_PLATFORM_FEATURE`, `ERROR_TARGET_BOUNDARY`, `ERROR_TARGET_CONTRACT` | [Contracts](../README.md#contracts) |
| `ERROR_DOC_*`, `ERROR_RECORD_*`, `ERROR_SKILL_DOC` | [What lint checks in the docs](../../docs/README.md#what-lint-checks) |

### Who may depend on a crate

`allowed_dependents` in a crate's `guardrails.toml` lists the crates whose library or build script may use it. The list
is with the crate that is used, so whoever reviews that crate sees a new user.

- Tests, benches and examples may use any crate. An empty list means that nothing else may, which is right for an
  application and for a crate that exists for tests.
- `"any"` is for foundations: a fifth or more of the crates use it, and it depends on nothing but other foundations.
- Legacy crates outside the workspaces are listed too. Removing the last of them shows what can be deleted.

### Debt

Existing violations are exempted in the policies, one by one, each with a ceiling. A clean run means no violation
beyond those.

- After fixing one, run `cargo x guardrails bless --package <crate>` (`@docs` for the docs) to lower or remove its
  exemption, then lint again.
- Don't raise a ceiling or add a blanket exemption to pass. `cargo x guardrails debt` fails a branch whose `LEGACY_DEBT`
  ceilings add up to more, for any rule that `main` already has, than where it left `main`.
- An exemption that is right, and will stay, says why. Follow-ups are in
  [the guardrail tracker](../../docs/scratch/agent-guardrails-open-items.md).

## Generated files

When a merge conflicts, resolve the sources and manifests first, then regenerate. Never merge these by hand.

| File | Regenerate | Check |
|---|---|---|
| `sqlite/gen.rs` | `cargo x sql gen --all` | `cargo x sql gen --check --all` |
| `public.md` | `cargo x guardrails api --all --bless` | `cargo x guardrails api --all --check` |
| `Cargo.lock`, three of them | Cargo, from the manifests, in each workspace | review each resolution |
| `docs/cli/day.md` | `cargo x cli docs --bless` | `cargo x cli docs` |
| `schemas/<crate>/` | `cargo x guardrails wire --bless` | the crate's own `contract` test, and [`cargo x guardrails wire`](#wire-contracts) |

`public.md` is for reviewers: its diff is what a change does to a crate's contract, so read it before you bless it. Every
crate that another can link has one. A crate nobody builds against, such as a test fixture, opts out with a reason:
`opt_out = "…"` under `[api]` in its `guardrails.toml`.

### Wire contracts

The crate `src/<crate>` that declares a method, or a datum with an NSID, keeps its Lexicon in `schemas/<crate>` at the
root of the repository: `lexicons/<nsid>.json`, and `sidecars/<nsid>.schema.json` for what a Lexicon can't state.
`public.md` renders both under "Methods" and "Datums". Four checks keep them true:

- The crate's `contract` test fails when the files are not what the types say. `cargo x guardrails wire --bless` writes
  them, and `public.md` after them. Add `--package <crate>` for one crate.
- `cargo x guardrails lint` fails on a method or datum with no file.
- `cargo x guardrails api` fails when `public.md` is not what the files say.
- `cargo x guardrails wire` fails when a stable item changed in a way its readers can't take, or is gone, since the branch
  left `origin/main`. Everything is unstable until its type says otherwise, and unstable items may change freely.

The first is a test, so the commit hook doesn't run it and CI does. A new crate with methods or datums needs a `contract.rs`
like [that of `intxt_core`](../intxt_core/contract.rs), or [that of `micros_nodule`](../micros_nodule/contract.rs) for
methods. The two Lexicons in [`clay_mdk`](../../schemas/clay_mdk/lexicons) are written by hand.
