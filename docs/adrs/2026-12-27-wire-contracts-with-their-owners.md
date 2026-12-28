---
status: proposed
date: 2026-12-27
related: [datum-schema-language-and-automerge-codecs, writing-adrs]
---

# A wire contract is checked in by the crate that declares it

**Status:** Proposed (2026-12-27).

## Context

A method or a stored datum outlives the build that declared it, so its Lexicon is a contract. Today
`src/wire_surfaces` holds all of them: 140 Lexicons and 52 sidecars, written by a binary that links 791 crates, the
node's services among them (`xtask` links 247). A reviewer of `big_blobs_core` sees its Rust API in `public.md`, and its
wire contract in another crate, as JSON, once the pre-push hook has run.

The snapshot is assembled from hand lists, so what nobody listed has no contract: `org.example.daybook.node.*`,
`anchoring.*`, `micros.*`, `org.townframe.bighive.keyhive.changed`, and every datum of `intxt_core` and `daytxt_views`.
Nothing but its own tests reads the snapshot: no runtime, TypeScript or publication code does.

Schemas come from `schemars` derives and serde attributes, so only compiled code can produce them. `xtask` runs in every
commit hook, so it cannot compile the services.

## Considered options

- **Keep one generator, and let it write into the owners.** Least code. It loses because one binary still links every
  service, and a hand list still decides what has a contract.
- **Let `xtask` read the schemas from source with `syn`.** No compile. It loses because it would reimplement how `serde`
  and `schemars` read attributes, and be wrong where it differs.
- **Generate from rustdoc JSON or a build script.** Both compile the crate for the hook, which is what we are avoiding.
- **Each owner's own unit test writes its files, and `xtask` reads only the files (chosen).** Costs one short test per
  crate and a window: a changed type whose test was not run is caught by CI, not by the commit hook.

## Decision

1. **The owner is the crate that declares the type.** The contracts of `src/<crate>` are in `schemas/<crate>` at the root
   of the repository: `lexicons/<nsid>.json` and, for a datum, `sidecars/<nsid>.schema.json`. Each crate has a directory
   of its own there, so the path says who owns a contract. One NSID has one file in the repository. The owners are
   `big_automata_rpc_core`, `big_blobs_core`, `big_cabinet_core`, `big_cartridges_core`, `big_cartridges` (three payload
   tags built by hand), `big_dispatch_core`, `big_hive`, `big_nodule_core`, `daytxt_views`, `intxt_core`,
   `micros_nodule`, and `clay_mdk`, whose two files are written by hand.
2. **A unit test in the owner, `contract.rs`, compares the types with the files.** With `BLESS_CONTRACT=1` it writes
   them. CI's nextest run already covers it. `lexicon_contract`, a crate that needs only `serde_json`, does the comparing
   and holds the evolution rules; the owners' tests, `big_cabinet_core` and `xtask` share it.
3. **`public.md` starts with "Methods" and "Datums".** `cargo x guardrails api` renders them from the JSON files as Rust:
   one line per method with its NSID, kind, input, output, errors and stability, then the types it carries.
4. **`cargo x guardrails lint` fails on a declaration without a contract.** It finds `methods!`, `service_method!`,
   `impl Method for` and `#[macros::datum(authority = …)]` in the syntax tree of code that is not test-only, works out
   each NSID, and looks for its file. A type that repeats another crate's method by naming its `XRPC` constant is a
   mirror and declares nothing. An NSID the lint cannot work out is a finding too. A crate that opts out of `public.md`
   is skipped, and two crates are exempt: `service_utils_rs`, whose example service no node publishes, and
   `micro_intxt`, for the reason below.
5. **`cargo x guardrails wire` compares the files with the commit the branch left the trunk at.** It matches them by
   NSID, so a contract may move between crates. The rules stay as they are: an item is unstable unless it states `since`,
   only stable items are under the rules, and a stable Lexicon keeps being published. `wire --bless` runs the owners'
   tests with `BLESS_CONTRACT=1` and names each item that became stable.
6. **Nothing becomes stable here,** and no NSID, Lexicon or sidecar changes: the files move as they are.

## Consequences

- `src/wire_surfaces` goes away, and with it the list of owners in `big_node_core::schema_groups`.
- `wire` no longer compiles a service, so it can run at commit instead of at push. On the shared build host, under load, it
  took 211 s after a change to `big_cabinet_core` and now takes 1.5 s.
- A type change without a bless fails in the owner's own tests. It no longer fails at push, so a push that skipped the
  tests is caught by CI.
- A reviewer reads the wire change in the owner's `public.md`, next to the Rust change that caused it.
- `method_lexicon` keeps its list of built-in methods: the router reads it at run time and refuses to start without an
  entry. It no longer decides what has a contract.

## Deferred

- The TypeScript service `src/forges_nodule` derives its Lexicons from `lexicons.ts`, so its methods have no checked-in
  contract. `micro_intxt` declares Rust readers of two of them, which are exempt until the service
  checks in a contract.
- Tags that are plain string constants (`MINTED_TAG`, `LEXICON_TAG`, `COMPONENT_TAG`, `SIDECAR_TAG`) are not declared by
  a macro, so the lint cannot see them.
