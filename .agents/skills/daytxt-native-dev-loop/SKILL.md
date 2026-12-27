---
name: daytxt-native-dev-loop
description: Run, screenshot, and semantically inspect the daytxt Dioxus/Blitz native desktop app. Use when building or visually verifying src, when the wrapped Dioxus serve process misbehaves, when taking app screenshots under niri, or when driving the native app with accessibility-cli over AT-SPI.
---

> **Agents: start with `daytxt-gui-loop`.** It screenshots, inspects and scripts the shell headlessly
> (web build in WebKit/Chromium) without a window, focus or accessibility on the operator's session.
> This native loop is for what only the desktop app has.

# daytxt native dev loop

Use this for any build/run/screenshot/inspect cycle on `src` (the Dioxus 0.8-alpha
native app). Read the repository `AGENTS.md` first.

This skill exists because the loop is not obvious and every step below has cost a wasted cycle at
least once. Read the **False signals** section before concluding a build failed.

> **Update this skill when you use it.** If you re-derived a step by hand, or a step here was wrong
> or unnecessary, edit this file in the same turn. Keep a *Recently bitten by* list at the end.

## Prerequisites

- The dev shell must provide AT-SPI (`at-spi2-core`) and put its service directory on
  `XDG_DATA_DIRS`, or the native app will run but never register on the accessibility bus. The
  `feat/dayframe` flake does this; a bare `nix develop` on another branch may not.
- `accessibility-cli` is not published. Build it from source and use the resulting binary; on this
  machine the configured target is `/run/media/asdf/p3N/tmp/townframe-target/debug/accessibility-cli`.

## The one command

```sh
deno run --allow-all x/daytxt.ts desktop
```

This builds the Wasm packages, exports `DAYTXT_PACKAGE_DIR`, then runs `x/dx.ts serve --desktop -p daytxt_desktop --renderer webview --hot-patch false`, printing the package dir and store path. `--fresh` starts from an empty temp store, `--store <path>` picks one, `--native` switches to Blitz. `x/daytxt.ts --help` lists the other commands (`web`, `showcase`, `packages`, `test`).

- **Webview (Wry) is the default renderer** (operator, 2026-11-10: ship on Wry first, Blitz later). `daytxt_desktop`'s `desktop` feature is Wry; `--native` adds the Blitz launcher (feature `blitz`, additive) and starts it with `DAYTXT_RENDERER=blitz`. Before this split, `--webview` only changed the dx flag and the binary still launched Blitz; a window titled "daytxt" under the old code was Blitz.
- **Webview for interaction checks.** Its AT-SPI tree exposes element titles, so `accessibility-cli --click '[title="..."]'` can verify real callbacks, which Blitz cannot dispatch.
- **Do not pass `-p clay_dioxus_kit`.** The kit is a lib crate, so the Dioxus CLI cannot target it. Target the binary crate `daytxt_desktop` (the script does).
- **Let the serve process own compilation.** Do not run `cargo build` alongside it. The wrapper forwards the arguments to the repository-local Dioxus CLI, and installs that CLI through `x/install-dx.ts` when needed.
- Use the same wrapper for other Dioxus commands, for example `deno run --allow-all x/dx.ts check ...`.

### Use the repository wrapper

Do not invoke a bare `dx` from the shell. On this machine it can resolve to deno's `dx` shim rather than the Dioxus CLI. Always use:

```sh
deno run --allow-all x/dx.ts <command> [args...]
```

The wrapper selects the repository-local CLI under `$CARGO_TARGET_DIR/dioxus-cli` (or `target/dioxus-cli` when `CARGO_TARGET_DIR` is not configured), installs it through `x/install-dx.ts` when absent, and forwards the command unchanged.

The installer follows the root `[patch.crates-io].dioxus` source. A local `path` patch uses Cargo
metadata to find `dioxus-cli` in that workspace; a Git patch requires both `git` and `rev`. It never
substitutes a registry CLI when the local fork is absent. Validate the installer with
`nix develop --command deno test --allow-all x/install-dx.ts`; its bounded local-workspace fixture
checks package discovery, installation, spaced paths and the `no-downloads` feature without compiling
Dioxus. Before launching the document-backed counter, `x/daytxt.ts desktop` prepares the packages itself (`x/daytxt.ts packages` prints the env for hand runs).

## Run it in tmux, not in the background

The operator's convention is tmux session **`townframe`**, window **4**:

```sh
tmux send-keys -t townframe:4 'deno run --allow-all x/daytxt.ts desktop' Enter
```

Do not launch detached background processes. The tmux pane keeps the server's own keybindings
reachable — in particular `r` triggers a rebuild when the watcher misses an edit, which is the
documented recovery path after a failed hot-reload.

Verify the pane is alive before blaming a build: if the shell is back at a prompt, the wrapped serve process has
exited (it does this on its own after a few hours), and any keys you send go into the shell as literal
text. That has produced confusing "my edit didn't land" reports.

In arena shells, the shared tmux server may not see the current worktree. A `getcwd` failure before
`dx` starts is a server-namespace problem, not a build failure. Use a private server socket inside
the current session's `$TMPDIR`, an explicit shell from `command -v bash` (not `/bin/bash` on NixOS),
and `remain-on-exit on` so early failures remain inspectable. Use the same `tmux -S <socket>` prefix
for subsequent pane operations; do not reuse unrelated panes. Bind arena listeners with
`--addr 127.0.0.1 --port "$PASEO_PORT"`, using the current environment, and use `--log-to-file` under
the current session directory. A native dev server's asset listener is not a browser-hosted app.

## Screenshots

Under niri, take **window-specific** captures rather than full-output `grim`:

```sh
.agents/skills/daytxt-native-dev-loop/scripts/window-shot.sh /tmp/daytxt.png desktop
```

The script resolves a window id from `niri msg -j windows` by `app_id`/`title` match (or `--pid`) and
then calls `niri msg action screenshot-window --id <id> --path <abs path>`. `--path` must be absolute.
`grim /tmp/full.png` remains the fallback for full-output captures when no window is resolvable.

The wrapped native binary's name is `desktop-<hash>`, so matching on the exact name is a trap
when resolving PIDs — prefer matching the window by `app_id`/title, or use the PID that the serve process reports.
Note that several windows can share one PID (every alacritty window does), so `--pid` is not a unique
key either: when the script reports multiple matches it prints the candidate ids and title and asks for
`--id` rather than guessing.

A newly written screenshot may not exist yet when the capture command returns (the write is
asynchronous). Check the file exists before reading it rather than concluding the capture failed.

## Semantic inspection and interaction (AT-SPI)

`accessibility-cli` drives the app over the OS accessibility tree — no browser, no pixels. The local helper resolves a niri window and finds the CLI binary:

```sh
.agents/skills/daytxt-native-dev-loop/scripts/a11y.sh desktop --llm-query
.agents/skills/daytxt-native-dev-loop/scripts/a11y.sh --pid "$PID" --click '[title="Refresh configuration"]'
.agents/skills/daytxt-native-dev-loop/scripts/a11y.sh --id "$NIRI_ID" --interactive
```

Use `ACCESSIBILITY_CLI=/path/to/accessibility-cli` when the binary is outside the usual locations. Direct CLI calls still work; actions and queries poll (`--timeout`, `--poll-interval`), so they can wait for UI that appears after
a state change. `--screenshot` / `--mouse-click x,y` exist but are position-dependent; prefer
semantic selectors.

This same tree is what makes the tiles worth giving real semantic roles. An app whose tiles are
`div`s dumps a useless tree; buttons with labels are both better a11y and a better agent interface.

## Hard limit: you cannot inject pointer input

On this Wayland setup there is **no way to synthesise a press-move-release**:

- `wtype` is keyboard-only.
- `xdotool` cannot reach a Wayland client.
- `ydotool` is not installed.
- `accessibility-cli` performs clicks, not drags.
- AT-SPI registration has also failed outright in some sessions, taking even clicks off the table.

So drag/swipe feel, hover behaviour and animation cannot be self-verified. Do not burn rebuild cycles
guessing at them. The protocol is:

1. Verify what *can* be verified without input: layout, computed geometry, state, the accessibility
   tree, screenshots of the resting state, and unit tests on the pure geometry/state functions.
2. Hand the operator **one named, bounded check** — "press `L`, the strip must not move until you
   drag" — rather than an open-ended "does it feel right".
3. Add an env-var seed (e.g. `DAYTXT_OPEN="0:0,2;1:2"`) to render the state that needs a click to
   reach, so a screenshot can stand in for the interaction.

### Shell seed: `DAYTXT_SHELL_OPEN`

The desktop launcher reads `DAYTXT_SHELL_OPEN` into `HostInputs::start` and the shell opens that
stack instead of home: comma-separated entries, each `panel`, `panel/row` or `@sidebar` (the
compact drawer). A name without a dot is shorthand for `dayframe.<name>`.

```sh
DAYTXT_SHELL_OPEN=settings deno run --allow-all x/daytxt.ts desktop            # Settings list
DAYTXT_SHELL_OPEN=settings,settings/counter deno run --allow-all x/daytxt.ts desktop  # a section
DAYTXT_SHELL_OPEN=@sidebar deno run --allow-all x/daytxt.ts desktop            # drawer (narrow window)
```

Panel keys are plug ids (`dayframe.settings`, `dayframe.layout`); a Settings row key is the
contributing micro's id (`dayframe.counter`, `dayframe.sample`, `dayframe.lifecycle`). A step the
shell refuses shows as an alert at the top of the frame.

### Layout seed: `DAYTXT_LAYOUT_SHOW`

The layout shows only the panels in its arrangement document, and its toggles are the only UI that
writes it; a Blitz window takes no injected click (and `Enter` on a button synthesises no click),
so an agent cannot reach that arrangement. The desktop composition seeds the arrangement document
before the shell starts when `DAYTXT_LAYOUT_SHOW` is set: comma-separated registration ids, with a
name without a dot shorthand for `dayframe.<name>`. An already-persisted arrangement wins over the
seed.

```sh
DAYTXT_ENABLE_MICROS=all DAYTXT_LAYOUT_SHOW=slides DAYTXT_SHELL_OPEN=layout \
  deno run --allow-all x/daytxt.ts desktop --native --fresh
```

### Native node access: `DAYTXT_GRANT_MICROS=all`

Bundled packages that declare node access (Lab, Intxt, Slides) are installed as cartridges of the
desktop's own node before the catalog loads, with the access their manifest crate declares and
nothing granted. The native shell has no consent panel yet, so a micro cannot reach the node and
shows a transport error (`ErrorCode::HttpRequestDenied`). `DAYTXT_GRANT_MICROS=all` grants each
bundled cartridge what the web's "Grant everything" grants (drawer steward, methods, net targets;
not drawers one by one or datum kinds). Add it to the command above for a fresh verification node
that a bundled micro may read and write:

```sh
DAYTXT_ENABLE_MICROS=all DAYTXT_GRANT_MICROS=all DAYTXT_LAYOUT_SHOW=slides \
  DAYTXT_SHELL_OPEN=layout deno run --allow-all x/daytxt.ts desktop --native --fresh
```

## False signals

These have each caused a wrong conclusion. Check them before reporting a build failure.

| Symptom | Real cause |
|---|---|
| `Build failed` in the wrapped Dioxus serve pane while you were running clippy/tests | Target-dir contention between the wrapped serve process and cargo. The build succeeds on retry. Serialise heavy cargo commands with the serve process. |
| A CSS-only edit has no effect | The stylesheet is baked into the binary as an asset, so the wrapped `serve` process does **not** rebuild on a CSS-only change. Touch a `.rs` file, or press `r` in the pane. |
| `deno run --allow-all x/dx.ts check` reports "No issues found" after a change | Stale cache; it does not reliably recheck. Trust `cargo check -p <crate>` for iteration. |
| Tailwind classes silently do nothing | The Tailwind watcher has died. Restart it; this can make an entire CSS change inert. |
| The app process "disappeared" | It can exit when a stylesheet hot-reloads. Re-check the pane before assuming a crash. |
| A glyph appears missing / a label misreads | Screenshot legibility, not layout. Verify contiguity with a test or an annotated capture before chasing it — a real session lost four rebuild cycles to a letter that was present but overlapping other text. |

## Context discipline

The operator has interrupted this loop to ask for less noise. When inspecting a running app:

- Never dump process/environment listings wholesale. `pgrep -f` also matches the wrapper shell's own
  command line, so it reports the wrong PID — filter by executable, not by full command line.
- Bound every log/grep: head/tail, one pattern, one file.
- Prefer `niri msg -j windows` filtered by a specific field over reading whole window lists.

## Related

- `.agents/skills/blitz-dioxus-native-limits` — the upstream Blitz/dioxus-native limits that shape
  what the app can do at all.
- `docs/fdrs/2026-10-23-tiles-primitive.md`, `docs/adrs/2026-10-23-dayframe-dx-architecture.md`.

## Recently bitten by

- **Isolated Wry keyboard checks:** start Xvfb first, then launch the private session bus with that `DISPLAY`, `ATSPI_DBUS_IMPLEMENTATION=dbus-daemon` and a short, mode-0700 `XDG_RUNTIME_DIR`. Ask `org.a11y.Bus.GetAddress` for its accessibility bus; do not start a second one for the reader. Verify `org.a11y.atspi.Accessible.GetChildren` at the registry root before testing the app. The node appends `/day/<64 hex>.sock` to the runtime dir and rejects paths over 100 bytes; an accessible “daytxt cannot start” alert is not a missing Settings button. Focus the control via AT-SPI, send Return on the private display and check the *change* of pane: at wide width the list is visible even before Back.

- Capture `a11y.sh --llm-query` to a file, then filter that file. Piping the CLI directly into `head` closes stdout early and makes its Rust printing path panic with `Broken pipe`; that is a CLI output failure, not an application crash.
- Semantic verification must target the actual lifecycle control, not a configuration switch with a similar label. Expand `Mock node and micro lifecycle controls` before targeting the demo lifecycle buttons. Selectors can include `[role-description="push button"]` to distinguish buttons from switches. The sample's configuration-flag toggle is now labelled separately from micro enablement.

- (2026-11) `x/dx.ts` and `x/install-dx.ts` no longer read `CARGO_TARGET_DIR` from `.env`. Builds go through mbx, which manages `./target` as a symlink into its cache (see `src/nix/README.md`), so `dioxus-cli` lands at `target/dioxus-cli` unless `DIOXUS_CLI_ROOT` or `CARGO_TARGET_DIR` says otherwise. If mbx prunes an unused target, `x/dx.ts` reinstalls the CLI on its next run.
- (2026-10) `blitz-dom 0.3.0-beta.4` has an inverted `BaseDocument::has_changes(&self)` (`self.changed_nodes.is_empty()`), so `blitz-shell 0.3.0-beta.4` only publishes the `InitialTreeRequested` accessibility snapshot from initial `dom.rebuild()` (`Heading`, `Button[title="Close Settings"]`, `Switch`) and never pushes later `use_future` micro-reconciliation or interaction updates to AT-SPI, even though the native window renders those updates visually.
- (2026-09) `blitz-shell 0.3.0-beta.2` enables accessibility but depends on `accesskit_xplat 0.1.1` with defaults disabled. Without an explicit Linux dependency enabling xplat defaults, its Unix adapter is absent and the app never registers on AT-SPI even with the service configured. Desktop now enables that backend. This is distinct from missing `XDG_DATA_DIRS`.
- The native window may have a CLI-generated title (`dioxus | ⛺`) and no app ID. Resolve it from `niri msg -j windows` rather than assuming `desktop` matches. Desktop now explicitly requests the title `daytxt`.
- (2026-09) bare `dx` resolving to deno's shim; wrapped Dioxus checks being stale; CSS-only edits needing a Rust
  touch; tailwind watcher death; the wrapped serve process silently exiting after ~3.5h; misreading an overlapping
  glyph as a missing one.
