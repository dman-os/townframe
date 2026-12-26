# Nix dev shell inventory

Status: Active. The tables describe `986d4cf46`, before any change to the shells; the verdicts have been carried out. The questions at the end are open.
Owner: Townframe maintainers
Updated: 2026-12-26
Scope: every flake input, package, environment variable and shell hook step of the dev shells in `src/nix/devshells.nix`: who needs it, where it came from, and what happens to it.

Shell names in the tables: **D** default (and its alias `dev`), **A** `android`, **R** `ci-rust`, **K** `ci-desktop`, **C** `ci-compose`, **N** `ci-android`, **P** `deploy`. `A` is `D` plus Android, so an item listed under D is in A too.

"Added" is the first commit that `git log -S`/`-G` finds for the name in `flake.nix`, `src/nix` or the older `ghjk.ts`. Most of these commits are unlabelled "wip" ones, so the reason is read from the code they touched.

Verdicts: **keep**, **move**, **remove**, **unsure** (kept; the owner decides).

## Baseline

Measured on alpha (x86_64-linux), everything already in the store.

| Shell | Store paths | Closure |
| --- | ---: | ---: |
| default | 777 | 9.1 GiB |
| ci-rust | 498 | 7.3 GiB |
| ci-desktop | 742 | 8.1 GiB |
| ci-compose | 480 | 6.7 GiB |
| android | 799 | 14.0 GiB |
| ci-android | 502 | 11.6 GiB |
| deploy | 89 | 0.9 GiB |

- `nix develop --command true`: 2.7 s cached, 8.6 to 9.0 s when the flake is evaluated again. `ci-rust`: 1.2 s cached.
- The shell hook itself takes about 5 ms once `wit/deps` exists. The time goes to Nix evaluating the flake and checking the closure, so fewer inputs is what makes entry faster, not a shorter hook.
- `LD_LIBRARY_PATH` has 106 entries in the default shell. With it, the host's `git ls-remote https://…` and `nix --version` both fail with ``version `GLIBC_2.43' not found``: the host's programs load the shell's libraries.
- What only one input brings into the default shell (MiB): Rust 1483, playwright browsers 1203, appimage-run 373, quint 343, infisical 152, deno 139, opentofu 109, tailwindcss 107, terragrunt 87, biome 84, valgrind 73, cmake 72.

## Result

Same machine, after carrying out the verdicts.

| Shell | Store paths | Closure |
| --- | ---: | ---: |
| default | 570 | 8.0 GiB |
| ci-rust | 176 | 4.0 GiB |
| ci-desktop | 538 | 6.5 GiB |
| android | 782 | 13.6 GiB |
| ci-android | 259 | 9.4 GiB |
| deploy | 90 | 1.0 GiB |

`nix develop --command true`: 1.3 s cached, 5.6 to 7.5 s when the flake is evaluated again. `ci-rust`: 0.5 s cached.

## Flake inputs

| Input | Needed by | Verdict |
| --- | --- | --- |
| `nixpkgs` | everything | keep |
| `flake-parts` | `flake.nix` module layout | keep |
| `rust-overlay` | `toolchains.nix` | keep |
| `crane` | `packages.nix` only | keep |

## Shell outputs

| Output | Who refers to it | Verdict |
| --- | --- | --- |
| `default` | AGENTS.md, everyone | keep |
| `dev` | same derivation as `default`; named in the playwright skill | unsure: costs nothing |
| `android` | AGENTS.md | keep |
| `ci-rust` | `checks.yml`, `bench.yml` | keep |
| `ci-desktop` | `checks.yml` | keep |
| `ci-android` | `docs/scratch/daytxt-nix-packaging.md` (a planned job) | keep |
| `ci-compose` | nothing (the Compose CI job is gone) | remove |
| `deploy` | `x/daytxt-deploy.ts` | keep |

## Toolchains

| Item | Shells | Needed by | Added | Verdict |
| --- | --- | --- | --- | --- |
| `rustRust` | D R K C | builds, clippy, `packages.nix` | `3089f89b5` | keep |
| `rustAndroid` | N | Android targets | `3089f89b5` | keep |
| `rustFull` | A | identical definition to `rustAndroid` | `3089f89b5` | remove, use `rustAndroid` |
| `llvm-tools-preview` | in `rustRust` | only `cargo llvm-cov`; no job or script runs it | `d6a713441` | unsure |
| `aarch64-unknown-linux-gnu` std | in `rustRust` | nothing in the repo names the target outside `toolchains.nix`; it is the native one on aarch64 | `3089f89b5` | unsure |

## Packages: native libraries

Crate evidence: the `pkg-config` names asked for by build scripts of crates in `Cargo.lock`, and the `lib*.so` names those crates pass to `dlopen`.

| Package | Shells | Needed by | Added | Verdict |
| --- | --- | --- | --- | --- |
| `pkg-config` | D R K C N | every `-sys` crate below | `70104b051` | keep |
| `sqlite` | D R K C N | `libsqlite3-sys` (system SQLite) | `70104b051` | keep |
| `openssl` | D R K C N | `openssl-sys` | `70104b051` | keep |
| `dbus` | D R K C N | `libdbus-sys`; `rfd` dlopens it | `65f73ec87` | keep |
| `protobuf` | D R K C N | `prost-build` in `wash-runtime` | `aeded90bb` | keep |
| `curl` | D R K C N | by hand; no script calls it | `c696214a0` | keep |
| `mold` | D R K C N | the linker flags | `d66583d4b` | keep |
| `cmake` | D | `aws-lc-sys` is the only crate that can call it, and `ci-rust` and `ci-desktop` build that crate without it | `fe13928f0` | unsure |
| `wayland` | D K | `wayland-sys` (link and dlopen) | `fe13928f0` | keep |
| `glib`, `gtk3`, `gdk-pixbuf`, `pango`, `libsoup_3`, `webkitgtk_4_1` | D K | `glib-sys`, `gtk-sys`, `gdk-pixbuf-sys`, `pango-sys`, `soup3-sys`, `webkit2gtk-sys` | `fe13928f0` | keep |
| `at-spi2-atk`, `harfbuzz`, `librsvg` | D K | pkg-config requirements of GTK (atk, pango, SVG icon loader) | `fe13928f0` | keep |
| `xdotool` | D K | no crate links `libxdo`; the tool itself may be used by hand | `fe13928f0` | unsure |
| `atkmm` | D K | the C++ binding of atk; no crate asks for it | `fe13928f0` | remove |
| `wayland-protocols`, `wayland-scanner` | D K | the C code generator and its XML; the Rust crates carry their own | `fe13928f0` | remove |
| `alsa-lib` | D K | no `alsa-sys` in `Cargo.lock`; the Kotlin app plays audio through the JVM | `fe13928f0` | move to A |
| `llvmPackages.libclang` | D R (K by path) | `bindgen`. No crate in the three lockfiles uses it today, so this keeps a capability; it costs nothing, as clang brings the library in anyway | `70104b051` | keep as `LIBCLANG_PATH`, not as an input |
| `llvmPackages.clang` | R | the wrapped clang; `clang` on PATH compiles the wasm C dependencies (`.cargo/config.toml`) | `c696214a0` | replace with the unwrapped clang the default shell already resolves to |
| `clang` on PATH in K | none | `.cargo/config.toml` says it is there; it is not, so CI uses the runner's | | add (already in the closure through the linker setting) |
| `stdenv.cc.cc.lib` | R | only as an `LD_LIBRARY_PATH` entry; binaries linked here carry the gcc library path in their RUNPATH | `fe13928f0` | remove |
| `linuxHeaders` | D R | `BINDGEN_EXTRA_CLANG_ARGS` uses its path; gcc finds the headers without it as an input (checked: `#include <linux/types.h>`) | `6b4000429` | keep the path, remove the input |

## Packages: libraries loaded at run time

These are in D (and K) only to be on `LD_LIBRARY_PATH`.

| Package | Loaded by | Added | Verdict |
| --- | --- | --- | --- |
| `libxkbcommon`, `libx11`, `libxcb`, `libxcursor` (missing today), `libxi`, `libxrandr`, `libxrender`, `libxext` | `winit`, `x11-dl`, `xkbcommon-dl` | `fe13928f0`, `70104b051` | keep, as an rpath |
| `fontconfig` | `yeslogic-fontconfig-sys` (link or dlopen) | `70104b051` | keep, as an rpath and `XDG_DATA_DIRS` |
| `libglvnd`, `vulkan-loader` | `khronos-egl`, `ash`, `wgpu-hal` | `70104b051`, `fe13928f0` | keep, as an rpath |
| `freetype`, `libxtst`, `pulseaudio`, `alsa-lib` | the JVM (AWT, Skiko, audio capture) of the Kotlin app | `70104b051`, `33f276c6f`, `6a6b6f1c6` | move to A |
| `at-spi2-core` | `atspi` speaks D-Bus and loads nothing; the shell's `XDG_DATA_DIRS` entry gives the registry's service file | `1de14d8ea` | keep for the data directory |

## Packages: tools

| Package | Shells | Needed by | Added | Verdict |
| --- | --- | --- | --- | --- |
| `deno` | all | every `x/*.ts` | `70104b051` | keep |
| `b3sum` | D R K C N | `x/daytxt-site.ts` | `7e8312fca` | keep in D and K; R runs none of them |
| `nodejs_24`, `pnpm` | D R K C N | `src/daytxt_web`, `src/btress_sysadmin`, pre-push hooks | `585d804c9`, `3ca6acc0b` | keep in D and K; no `ci-rust` job runs node |
| `biome`, `prek`, `treefmt`, `nixfmt`, `statix`, `deadnix`, `check-jsonschema`, `zizmor` | D R K C N | pre-commit; CI's lint job runs in K | `585d804c9`, `3089f89b5`, `986d4cf46`, `bf64ac8b2`, `d6a713441` | keep in D and K; remove from R |
| `tailwindcss_4` | D R K C N | `x/check-kit-bundle.ts` in the pre-push hooks | `585d804c9` | keep in D and K; remove from R |
| `playwright-driver` | D R K C N | has no program; only its version and browsers are read | `585d804c9` | remove as an input, keep the variables |
| playwright browsers | D R K C N | `daytxt_web` e2e, `x/daytxt-gui.ts`, sysadmin e2e | `585d804c9` | keep in D and K through `PLAYWRIGHT_BROWSERS_PATH`; remove from R (1.7 GB there, and R does not even set the variable) |
| the webkit `libmanette` re-link | D R K C N | nothing: the pinned nixpkgs' `webkit.nix` lists `libmanette`. The guard compares another output, never matches, and so builds a second webkit | `585d804c9` | remove, use `playwright-driver.browsers` |
| `libarchive` | D R K C N | `bsdtar` in the Kotlin app's Android packaging | `a8b669736` | move to A |
| `cargo-nextest` | D R K | tests | `820a555b1` | keep |
| `cargo-llvm-cov` | D R K | no job or script | `d6a713441` | unsure: keep in D, remove from the CI shells |
| `cargo-udeps`, `cargo-machete` | D R K | no job or script | `ef1087e4a`, `d6a713441` | unsure: keep in D, remove from the CI shells |
| `quint` (`formal-tools.nix`) | D R K | specs under `src/big_automata`, `src/big_hive`; run by hand | `595fe820b` | keep in D; no CI job runs it |
| `valgrind` | D R | instruction-count benches (`x/bench.ts`), run by `bench.yml` in R | `b25858df9` | keep |
| `python314` | D K | `stylo`'s build script, and the spec scripts (`walk.py`, `server.py`, …) | `fe13928f0` | keep |
| `openjdk21` | D K C A N | the spec scripts run TLC with `java`; Gradle | `2c52eabc8` | keep in D, A, N; remove from K |
| `appimage-run` | D K | the Kotlin app's AppImage | `2bfbfd737` | move to A |
| `v4l-utils`, `libv4l` | D K | a webcam experiment in the Kotlin app; no camera crate in `Cargo.lock` | `b4fe5ca56` | move to A |
| `mbx` | D | the shim on PATH | `ab93ace32` | keep |
| `wash` | D | `x/wit-fetch.ts`; another branch owns these lines | `bf64ac8b2` | keep, untouched |
| `rogcat` | D | nothing | `73ea0bad7` | remove |
| `opentofu`, `terragrunt` | D P | `src/infra` | `23deca12c` | move: P already has both |
| `infisical` | D | `src/infra` secrets, `.infisical.json` | `23deca12c` | move to P |
| `tokio-console` | D | by hand, against `tokio_unstable` builds | `3df95ac17` | unsure |
| `cargo-ndk` | D | Android builds; no script calls it | `73ea0bad7` | move to A |
| `ktlint` | A | Kotlin formatting | `c817547bf` | keep in A |
| `bundletool`, Android SDK and NDK | A N | Android builds | `f3169273d` | keep |
| `wasm-bindgen-cli` 0.2.128 | D K | the web build; must equal the crate version in `Cargo.lock` | `585d804c9` | keep |
| `binaryen` | D | `wasm-opt`, called by `dx` and `cargo-leptos` | `585d804c9` | keep |
| `wasmtime` | D | running guests by hand | `d66583d4b` | keep |
| `wasm-tools` | D K | guest packaging scripts | `671b7cf25` | keep |
| `cargo-leptos` | D | `src/btress_sysadmin` | `e0ed6fad2` | keep |
| `wac-cli` | D | only `x/build-btress-http.ts`, whose crates do not exist any more | `17e12f27e` | remove |
| `trunk` | D | only `x/dev-gran.ts`, whose directory does not exist any more | `d66583d4b` | remove |
| `watchexec` | D | no script | `585d804c9` | unsure |
| `gh` | D | the `pr-stacks` skill, `x/` CI scripts | `c696214a0` | keep |
| `caddy`, static caddy, `crane`, `openssh` | P | `x/daytxt-deploy.ts` | `7e8312fca` | keep |

## Environment variables

| Variable | Shells | Needed by | Added | Verdict |
| --- | --- | --- | --- | --- |
| `CARGO_BUILD_JOBS=8` | all Rust | caps each build; mbx also budgets the machine | `e0ed6fad2` | unsure |
| `CARGO_TARGET_*_LINKER`, `_RUSTFLAGS` | all Rust | clang + mold. The flags variable replaces `build.rustflags`, so it repeats `--cfg tokio_unstable` | `2c52eabc8`, `8f19832df` | keep; D, A and K add the rpath of the libraries above |
| `GDK_SCALE=2` | D | someone's HiDPI screen | `3c2ac2b86` | unsure |
| `PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD`, `PLAYWRIGHT_BROWSERS_PATH`, `PLAYWRIGHT_DRIVER_VERSION` | D K | playwright, `guardrails doctor` | `585d804c9` | keep |
| `LIBCLANG_PATH` | R K | `bindgen` (none locked today, see `libclang`) | `c696214a0` | keep, and set it in D and A too: there `bindgen` would find libclang only through `LD_LIBRARY_PATH` |
| `BINDGEN_EXTRA_CLANG_ARGS` | D R K (Linux) | `bindgen` with an unwrapped clang that knows no system headers | `1f43be964` | keep, as an attribute |
| `XDG_DATA_DIRS` | D | fontconfig and accessibility data; `nix develop` appends the caller's value to it | `70104b051` | keep, as an attribute |
| `LD_LIBRARY_PATH` | D R K | see below | `70104b051` | remove |
| `DYLD_LIBRARY_PATH` | D K on Darwin | neither shell evaluates on Darwin (`wayland` has no Darwin build) | `70104b051` | remove |
| `ANDROID_*`, `GRADLE_OPTS`, the per-ABI `CARGO_TARGET_*`, `CC_*`, `CXX_*`, `AR_*`, `CMAKE_*` | A N | Android builds | `b81858c68`, `1f43be964` | keep the same values, generated |
| `DAYTXT_CADDY` | P | `x/daytxt-deploy.ts` | `7e8312fca` | keep |

What used `LD_LIBRARY_PATH`:

| User | Replacement |
| --- | --- |
| `bindgen` loading libclang | `LIBCLANG_PATH` |
| `winit`, `wgpu`, `xkbcommon`, `rfd` in `daytxt_desktop` | an rpath in the linker flags. glibc searches the RUNPATH of the object that calls `dlopen`, and these crates are linked into the executable |
| libraries linked at build time | already in the RUNPATH: the cc wrapper adds one for every `-L` it is given |
| playwright's browsers | patched by nixpkgs, they need nothing |
| the Kotlin desktop app (`x/run-d-dayb.ts`, `x/dev-d-dayb.ts`), which loads `target/debug/*.so` and the JVM's native libraries | set for that process by the scripts, from a variable of the `android` shell. The app is off the validation path, so this is not verified |

## Shell hook

| Step | Shells | Why | Added | Verdict |
| --- | --- | --- | --- | --- |
| `$PWD/x` on PATH | D | run `x/` scripts by name | `d66583d4b` | keep, in a script file |
| mbx first on PATH, the machine's install over the pinned one | D | one mbx per machine; a build past the shim dirties fingerprints | `dc94c9f5e` | keep, in a script file |
| `TMPDIR=~/build/tmp` when it exists | D | keeps compile temporaries off alpha's root disk | `a738c8479` | keep, in a script file |
| `unset CC CXX` | D | lets mbx's `HOST_CC` shims reach `cc-rs` | `ab93ace32` | keep |
| the `wit/deps` fetch loop | D | the only step that does work; another branch owns it | `bf64ac8b2` | keep, untouched |
| `core.hooksPath=.githooks` | D | every worktree gets its own checkout's hooks | `42af4d348` | keep, in a script file |
| `.env` | D R | local settings and secrets. CI has no `.env` | `7d1fa507e` | keep in D; remove from R |
| exec the login shell | D | `nix develop` drops people into their own shell; `NIX_SHELL_NO_EXEC` turns it off | `fe13928f0`, `79522ba74` | keep, only for an interactive shell: today it also replaces `nix develop --command X` when run on a terminal, and X never runs |

## For the owner

Kept because nothing in the repo proves or disproves the need:

1. `tokio-console`, `watchexec`, `xdotool`, `cargo-udeps`, `cargo-machete`, `cmake`, `curl`: does anyone run these by hand?
2. `cargo-llvm-cov` with `llvm-tools-preview`: is coverage still planned?
3. `GDK_SCALE=2`: a personal setting that belongs in `.env`?
4. `CARGO_BUILD_JOBS=8`: still wanted now that mbx budgets the whole machine?
5. The `aarch64-unknown-linux-gnu` standard library on x86_64: does anyone cross-compile?
6. The `dev` alias of the default shell.
