# WIT dependencies

One copy of every published WIT package that a crate's `wit/*.wit` imports. The entries of each
`src/<crate>/wit/deps` are relative links to the directories here, so a checkout builds without
fetching anything. This is not a crate.

A package that a crate here owns (`townframe-*`) is not copied: its link, taken from `[overrides]` in
`wkg.toml`, goes to that crate's `wit/`, so an edit there reaches every importer at once. Some of
these links form loops (`wasm_utils_rs` and `wash_plugin_wflow` import each other), so a tool that
follows links through the tree has to detect them.

Don't edit these files or `wit/deps` by hand, and don't run `wash wit fetch` in a crate (it
replaces the links with copies). After changing a `wkg.lock`, a `wkg.toml` or what a
`src/<crate>/wit/*.wit` imports, run this in the dev shell and commit the result:

```sh
deno run --allow-all x/wit-fetch.ts
```

- A name that ends in a digest (`wasi-io-0.2.6-<digest>`) is one of several contents of the same
  version: `wash` leaves out what a crate does not reach, so two crates can get different parts.
- The files are what `wash` wrote plus two fixes from `x/wit-fetch.ts`: bare code fences in doc
  comments are tagged `text`, and `btress_auth/patch-wit-deps.mjs` edits its `wasi:cli`.
- `x/wit-fetch.ts --check`, a pre-commit hook, compares each `wkg.lock` with the links, offline.
