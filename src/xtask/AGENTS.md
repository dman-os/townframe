# Traps in `src/xtask`

- **It must compile fast.** The pre-commit hook and CI build it before they can check anything. No heavy dependencies, and no demo commands: to prove a hypothesis, write a test in the crate it's about.
- **It reads the tree, it doesn't build it.** Checks parse sources with `syn` and manifests as TOML, so they work on a crate that doesn't compile. Keep new checks that way; `check-matrix` is the one that compiles crates.
- **A new rule may land with `LEGACY_DEBT` exemptions for what it finds.** `guardrails debt` lets in a rule that `main` doesn't know yet. After that, branches may only lower them.
