# Traps in `src/xtask`

- **It must compile fast.** The pre-commit hook and CI build it before they can check anything. No heavy dependencies, and no demo commands: to prove a hypothesis, write a test in the crate it's about.
- **It reads the tree, it doesn't build it.** Checks parse sources with `syn` and manifests as TOML, so they work on a crate that doesn't compile. Keep new checks that way; `check-matrix` is the one that compiles crates.
- **A new rule finds old violations,** and `guardrails debt` fails any branch that exempts them as `LEGACY_DEBT`, the branch with the rule included. Fix them in the same change, or ask how the rule should land.
