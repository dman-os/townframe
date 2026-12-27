# Flashpoint landing plan (`main` → `demo/claytxt-thursday@b52649142`)

Status: built locally (`stack/fp-01-*`..`stack/fp-49-green-tip`; awaiting push/publish approval)
Owner: nodules / PR marshal
Updated: 2026-12-25
Scope: built 48-layer linear PR stack from `origin/main` (`6a2266820`) to exact flashpoint `b52649142` (tree `216c474d3e7b5ce36e66e7af96b478d5b6e77f50`), Layer +1 greening tip (`stack/fp-49-green-tip`), superseded open-PR disposition, and post-flashpoint runway.

## 0. Ground rules

1. **Flashpoint:** `demo/claytxt-thursday` at `b52649142` (net over `main`: 1,582 files, +264.8k / −22.3k — ~144k code, ~93k tests/oracles, ~21k docs, ~7k generated).
2. **One linear draft stack, one green point:** `stack/fp-01-*`..`stack/fp-48-*` stay drafts with **zero intermediate CI**. `stack/fp-49-green-tip` sits directly above `fp-48` and is the only PR marked ready / running full CI.
3. **Bit-for-bit tree proof:** `stack/fp-48-docs-scratch-ledgers-and-studies^{tree}` equals `origin/demo/claytxt-thursday^{tree}` (`216c474d3e7b5ce36e66e7af96b478d5b6e77f50`), with 1,617 mapped paths, 0 unmapped paths, and 0 empty layers.
4. **No unreviewed code on `main`:** review findings produce follow-up PRs after the flashpoint rather than rippling rework down the stack, and nothing merges to `main` until reviewed.
5. **High signal-to-noise:**
   - Dead procedural anchoring (`#618–#623`, deleted by reactive anchoring `#628`) and formatting-only history churn are omitted; reviewers read only what actually ships at the flashpoint.
   - Mechanical prep, lockfiles, pure renames, and CSS themes sit in dedicated layers (`fp-13`, `fp-14`, `fp-15`, `fp-35`).
   - Our Thursday handoff (`5e3630494`) is unpacked back to its real owners: Node/mother layers sit in `fp-09`..`fp-12`, and the trusted hosting views sit alone in `fp-36` (1 file, +229 lines).
   - Large or high-boundary crates ship with 1-page **Crate Review Guides**:
     - `docs/scratch/clay-node-review-guide.md` (`stack/fp-21`)
     - `docs/scratch/pierre-diffs-review-guide.md` (`stack/fp-28`, `fp-29`, `fp-30`)
     - `docs/scratch/intxt-capture-review-guide.md` (`stack/fp-44`)
6. **Greening isolated in Layer +1 (`stack/fp-49-green-tip`):** keeps `fp-48` bit-for-bit identical to `b52649142`, while `fp-49` deletes the accidentally resurrected `src/big_repo/keyhive_storage/tests.rs` and fixes all 3 `guardrails lint` errors (`src/daytxt_native/Cargo.toml`, `src/micro_theme_lab/lib.rs`, `src/micro_shell/view.rs` + `src/micro_shell/view/rack.rs`).

## 1. Built flashpoint stack manifest (`origin/main` `6a2266820` → `stack/fp-49-green-tip`)

### Section 1 — Node, Hive, Cabinet, Anchoring & Mother Scaling (`fp-01`..`fp-12`)

| # | Branch | SHA | Diff stat | Replaces / notes |
|---:|---|---|---|---|
| 01 | `stack/fp-01-node-automata-sqlite-routes` | `5fc421fed` | 13 files, +485 / −67 | `#545`, `#552–#554` |
| 02 | `stack/fp-02-node-hive-keyline-revocation` | `a6fd9844d` | 87 files, +4,569 / −667 | Hive author filtering, watermarks, KEK snapshots & scaling |
| 03 | `stack/fp-03-node-blobs-and-cartridges` | `e29571001` | 36 files, +1,535 / −228 | Bounded blob reads, inventory ownership, device grants |
| 04 | `stack/fp-04-node-net-egress-and-nodules` | `30344838a` | 65 files, +3,218 / −513 | `#576–#580` (`#net` egress policy, browser fetch, wire surfaces) |
| 05 | `stack/fp-05-node-cabinet-dialer-and-members` | `0c7de3973` | 27 files, +5,336 / −440 | `#616–#617` (dialer, host service, follow, drawer roster) |
| 06 | `stack/fp-06-node-cabinet-listing-and-predicate-auth` | `1f8a96b02` | 62 files, +3,999 / −445 | v8 listings, curator moderation, predicate evidence auth |
| 07 | `stack/fp-07-node-reactive-anchoring-cabinet` | `7c0843549` | 18 files, +5,006 | Reactive anchoring in `big_cabinet` (`#618–#623` procedural omitted; `#624–#628` net) |
| 08 | `stack/fp-08-node-hosted-invitations` | `cfdffd3da` | 18 files, +4,002 / −764 | `#629–#638` hosted invitations across disconnected lifetimes |
| 09 | `stack/fp-09-node-core-anchoring-and-default-mother` | `69c29ce71` | 22 files, +3,372 / −299 | Anchoring runtime, `#639` default n0 relays, default mother auto-anchor, `NodeInfo` |
| 10 | `stack/fp-10-node-e2e-and-mother-load` | `f4d472be8` | 17 files, +3,489 / −84 | `#640` `mother_load` harness + anchoring/offline/peer e2e |
| 11 | `stack/fp-11-node-web-worker-and-browser-proofs` | `9bd4f41eb` | 8 files, +1,332 / −98 | `#557` browser worker egress, default mother boot, browser proofs |
| 12 | `stack/fp-12-node-cli-invites-and-status` | `876d779cd` | 28 files, +1,259 / −258 | Durable credentials, private invite handoff, enriched `day status` |

### Section 2 — Mechanical Prep, Lockfiles & Renames (`fp-13`..`fp-15`)

| # | Branch | SHA | Diff stat | Notes |
|---:|---|---|---|---|
| 13 | `stack/fp-13-mech-remove-legacy-and-repo-config` | `7e8312fca` | 37 files, +1,318 / −331 | Drop legacy daybook/wflow/uniffi glue; workspace & Nix config |
| 14 | `stack/fp-14-mech-lockfiles` | `4c3cd7319` | 3 files, +1,158 / −1,099 | `Cargo.lock`, `pnpm-lock.yaml`, Deno lockfile |
| 15 | `stack/fp-15-mech-rename-dayframe-to-daytxt` | `54780116a` | 62 files, +160 / −3,852 | Pure rename `dayframe_*` → `daytxt_*` / `claytxt_*` |

### Section 3 — Clay Platform, Node Bridge & Kit (`fp-16`..`fp-27`)

| # | Branch | SHA | Diff stat | Notes |
|---:|---|---|---|---|
| 16 | `stack/fp-16-clay-surface-web-components` | `3f25af948` | 25 files, +5,193 / −146 | Element commands, CSS sanitizer, ADR 059 web component surface |
| 17 | `stack/fp-17-clay-mdk-and-lexicon-contracts` | `a4f2725c7` | 62 files, +5,329 / −970 | D57 endpoints, LexRef, typed view inputs, manifest V2 |
| 18 | `stack/fp-18-clay-host-session-and-runtimes` | `be40ff5d6` | 61 files, +4,577 / −583 | Guest sessions, `wasi:http` runtimes, shadow-root Dioxus mounts |
| 19 | `stack/fp-19-clay-cabinet-collection-feeds` | `dda1421bd` | 9 files, +2,880 | `clay_cabinet` collection feeds & host drawer feeds (ADR 054) |
| 20 | `stack/fp-20-bridge-day-node-shared-boot` | `446576e54` | 8 files, +1,837 / −994 | `day_node` shared native node boot (ADR 033) |
| 21 | `stack/fp-21-bridge-clay-node-micro-hosting` | `84d99ca3d` | 12 files, +7,531 | `clay_node` bridge — see `docs/scratch/clay-node-review-guide.md` |
| 22 | `stack/fp-22-clay-kit-tokens-and-remove-ui` | `f884d4eb7` | 70 files, +6,883 / −7,645 | Token system, colour palettes, derived roles, remove `src/ui` |
| 23 | `stack/fp-23-clay-kit-components-and-rack` | `051cf488a` | 37 files, +5,477 / −1,589 | Headless primitives, contract components, navigation rack (ADR 058) |
| 24 | `stack/fp-24-clay-specimens-and-showcase` | `2ac48baea` | 30 files, +3,471 | `clay_dioxus_specimens` & `claytxt_showcase` |
| 25 | `stack/fp-25-clay-existing-micros-on-kit` | `bf103d2a0` | 60 files, +2,978 / −640 | Migrate `micro_shell`, `micro_settings`, `micro_layout` to kit & slots |
| 26 | `stack/fp-26-clay-lab-and-theme-lab-micros` | `6a2952055` | 26 files, +4,567 | `micro_lab` & `micro_theme_lab` |
| 27 | `stack/fp-27-clay-slides-and-review-mock-micros` | `c41eeffca` | 18 files, +2,574 | `micro_slides` & `review_mock` |

### Section 4 — Pierre Diff Port (`fp-28`..`fp-30`)

*Companion guide: `docs/scratch/pierre-diffs-review-guide.md`.*

| # | Branch | SHA | Diff stat | Notes |
|---:|---|---|---|---|
| 28 | `stack/fp-28-pierre-diffs-core-and-oracle` | `27f687fdd` | 260 files, +70,738 | `@pierre/diffs` 1.6.4 core port + jsdom differential oracle |
| 29 | `stack/fp-29-pierre-diffs-codeview` | `600ca2fd9` | 29 files, +13,767 | `CodeView` (C1–C5) + oracle scenarios |
| 30 | `stack/fp-30-pierre-diffs-dioxus` | `bf753f5eb` | 17 files, +8,015 | Plain Dioxus `FileDiff` & `CodeView` views (read carefully) |

### Section 5 — Daytxt Shell, Views, Themes & Packaging (`fp-31`..`fp-39`)

| # | Branch | SHA | Diff stat | Notes |
|---:|---|---|---|---|
| 31 | `stack/fp-31-daytxt-views-portable-queries` | `337fb29ac` | 12 files, +2,795 | `daytxt_views` portable note queries & saved views (ADR 090) |
| 32 | `stack/fp-32-daytxt-core-host-composition` | `d5babec49` | 9 files, +1,816 / −262 | `daytxt_core` host composition, requirements, tool registry |
| 33 | `stack/fp-33-daytxt-core-browser-and-sharing` | `66a495415` | 15 files, +7,377 | Drawer browsing, live People & Sharing, `/invite-unstable` |
| 34 | `stack/fp-34-daytxt-core-places-and-navigation` | `5f2780951` | 6 files, +2,053 | Places, openings & navigation arrangements (ADRs 091/092) |
| 35 | `stack/fp-35-daytxt-themes-and-look-stylesheets` | `bd192f992` | 11 files, +5,793 | Themes library + `sheets`/`curta`/`camera`/`bench` CSS skins |
| 36 | `stack/fp-36-daytxt-trusted-hosting-views` | `30bef747d` | 1 file, +229 | Trusted `Settings → Node` & drawer hosting views (unpacked from `5e3630494`) |
| 37 | `stack/fp-37-daytxt-native-desktop-mobile-shells` | `457fbd956` | 19 files, +2,392 / −99 | `daytxt_native`, `daytxt_desktop`, `daytxt_mobile` entrypoints |
| 38 | `stack/fp-38-daytxt-web-app-and-e2e` | `3cecebbe4` | 51 files, +6,623 / −123 | `daytxt_web` worker boot, key-mismatch recovery, Playwright suites |
| 39 | `stack/fp-39-daytxt-site-packaging-and-deploy` | `85deffd2d` | 23 files, +3,003 / −49 | Static site builder, CSP, link previews, deployment scripts |

### Section 6 — TypeScript NDK, Forges, Intxt & Docs (`fp-40`..`fp-48`)

| # | Branch | SHA | Diff stat | Replaces / notes |
|---:|---|---|---|---|
| 40 | `stack/fp-40-intxt-big-ndk-ts-quickjs-sdk` | `7cbeff949` | 23 files, +2,804 | `#564–#567` (`big_ndk_ts` QuickJS WASI 0.3 SDK) |
| 41 | `stack/fp-41-intxt-forges-nodule` | `a840b4408` | 18 files, +2,658 | `#568–#570` (`forges_nodule` GitHub PR reader cartridge) |
| 42 | `stack/fp-42-intxt-core-vocabularies-and-recorder` | `47e17e5e1` | 18 files, +3,598 | `intxt_core` index schema, work/capture datums, recorder |
| 43 | `stack/fp-43-intxt-nodule-service` | `597e7c48a` | 15 files, +3,886 | `intxt_nodule` owned index discovery & service |
| 44 | `stack/fp-44-intxt-capture-observer` | `59f624f16` | 27 files, +9,703 | `intxt_capture` — see `docs/scratch/intxt-capture-review-guide.md` |
| 45 | `stack/fp-45-intxt-cli-commands` | `64338087c` | 17 files, +3,301 / −8 | `day intxt install\|new\|ls\|show\|capture\|record\|associate\|follow` |
| 46 | `stack/fp-46-intxt-micro-forge-browser` | `326804b48` | 17 files, +3,654 | `micro_intxt` forge PR browser, state machine & manifest |
| 47 | `stack/fp-47-intxt-micro-session-reader` | `1578ade23` | 8 files, +3,960 | `micro_intxt` session reader, shared intxts & diff views |
| 48 | `stack/fp-48-docs-scratch-ledgers-and-studies` | `1409d767f` | 88 files, +13,095 / −19 | `#614` + lane scratch ledgers, stack-612 catalog, design studies |

### Layer +1 — Single Greening Point (`fp-49`)

| # | Branch | Scope | Local verification |
|---:|---|---|---|
| 49 | `stack/fp-49-green-tip` | Delete resurrected `src/big_repo/keyhive_storage/tests.rs`; fix 3 `guardrails lint` errors (`src/daytxt_native/Cargo.toml`, `src/micro_theme_lab/lib.rs`, `src/micro_shell/view.rs` + `src/micro_shell/view/rack.rs`); add this landing plan & 3 Crate Review Guides | `rustfmt --check`, `cargo clippy --all-targets -p micro_shell -p micro_theme_lab -- -D warnings`, `cargo nextest run -p micro_shell -p micro_theme_lab` (33/33), `xtask guardrails lint` (0 diagnostics), `xtask guardrails api --all --check` |

## 2. Post-flashpoint runway (above `stack/fp-49-green-tip`)

```text
origin/main (6a2266820)
 └─ [Flashpoint stack: stack/fp-01..fp-48]  ── all drafts, NO CI ──► exact tree b52649142
     └─ [Layer +1: stack/fp-49-green-tip]   ── ONLY PR marked ready; runs full CI
         └─ [Mechanical cleanup & 612 follow-up stack] ── runs in parallel while reviewing
             ├─ P+1: Pre-commit / CI clippy split + core.hooksPath .githooks (via nix shellHook)
             ├─ P+2: Delete 8 _apalache-out files + [profile.dev] debug settings
             ├─ P+3: Operator facelift (AGENTS.md, public-api format, wide renames)
             └─ P+4: Agreed stack-612 follow-ups (and any findings from current review)
                 └─ [New feature work starts HERE]
```

## 3. Existing open PRs audit (273 open PRs on `dman-os/townframe`)

Audit verified every open PR's review count before classifying: only `#47` and `#52` (both M2-ignored) have reviews; the other 236 have none.

- **236 unreviewed PRs were called replaced by the flashpoint. Checked by content on 2026-12-26, that holds for 148 of them:**
  - Replaced: `38` `stack/node-*`, `7` `stack/automata-*` (`#564–#570`) and `103` `stack/claytxt-*`.
  - Not yet known: `31` `stack/claytxt-*`. Read `#261`, `#280`, `#282`, `#286`, `#288`, `#298`, `#313`, `#315`, `#324`, `#419` and `#427` first.
  - Not replaced: all `57` `stack/intxt-*` (`#123..#409`). The December intxt is a rewrite, and about 11,500 lines of November features exist only on these branches. Keep them.
  - None are closed. Run `cargo x guardrails records --stranded` before closing any.
- **37 open PRs to leave untouched:**
  - `13` M2-ignored legacy PRs (`#47`, `#50`, `#52`, `#54`, `#55`, `#57`, `#58–#62`, `#216`, `#310`)
  - `5` `stack/wflow-*` (`#546–#550`)
  - `9` stress / diagnostics / instrumentation (`#542–#544`, `#556`, `#558–#562`)
  - `5` standalone docs (`#457`, `#458`, `#461`, `#463`, `#563`)
  - `5` `stack/automata-*` probes & local-kv (`#571–#575`)

## 4. Post-flashpoint workflow rules

1. **Fast pre-commit + separate CI clippy (`P+1`):**
   - Track `.githooks` in the repo and set `core.hooksPath .githooks` from `nix develop`'s `shellHook` (shared across worktrees automatically).
   - Remove `clippy` from pre-commit (keep fast formatting, merge-conflict, `kit-bundle`, and cheap lint checks) and run `cargo clippy --locked --all-features --all-targets -- -D warnings` as its own CI job in `checks.yml`.
2. **CI/CD + small daily PRs alongside long-lived experimental branches:**
   - Small daily PRs land continuously onto `main` once reviewed and green.
   - Long-lived experimental or demo branches are allowed when needed, but new commits should originate on reviewable stack branches rather than directly on disposable `demo/*` integration branches.
   - **Operator-driven back pressure:** no rigid mechanical WIP/line caps; review pacing and back pressure are driven directly by the operator's review cursor.
3. **1-page Crate Review Guides** accompany any large cohesive crate or security-boundary PR (`pierre_diffs`, `intxt_capture`, `clay_node` establish the template).
