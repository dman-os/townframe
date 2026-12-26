# Dev shells and CI shells. Shared Rust toolchains come from ./toolchains.nix;
# packaged outputs live in ./packages.nix.
_: {
  perSystem =
    { pkgs, ... }:
    let
      tools = import ./toolchains.nix { inherit pkgs; };
      formalTools = import ./formal-tools.nix { inherit pkgs; };
      wash = import ./wash.nix { inherit pkgs; };
      mbx = import ./mbx.nix { inherit pkgs; };
      inherit (tools) rustRust rustAndroid rustFull;

      androidBuildToolsVersion = "37.0.0";
      androidApiLevel = "31";

      # The browser farm below is keyed by browser *revision*, so the npm runner that
      # drives it must be the same playwright version as `pkgs.playwright-driver` here
      # (1.64.1 <-> chromium 1248). A mismatch makes playwright look for a revision this
      # farm does not have and the sysadmin e2e job dies at browser launch.
      # Nixpkgs' playwright-webkit at the pinned rev links libWPEWebKit against
      # libmanette (gamepad support) but webkit.nix does not list it in buildInputs, so
      # autoPatchelfHook dies with `could not satisfy dependency libmanette-0.2.so.0`.
      # Upstream fixed this by adding libmanette to webkit.nix (NixOS/nixpkgs#563824,
      # commit 67bf9043b1) -- master only, nixos-unstable had not picked it up yet.
      # Re-link the browser farm with a webkit that carries the dependency; the other
      # browsers keep nixpkgs' derivations (so their built store paths are reused).
      # This resolves to nixpkgs' own browsers, bit for bit, once the pinned nixpkgs
      # lists libmanette, so it can be deleted at any point after that.
      playwrightBrowsers =
        let
          inherit (pkgs) playwright-driver;
          webkit = playwright-driver.passthru.components.webkit;
        in
        if
          !pkgs.stdenv.hostPlatform.isLinux
          || builtins.any (input: (input.outPath or null) == pkgs.libmanette.outPath) webkit.buildInputs
        then
          playwright-driver.browsers
        else
          let
            inherit (playwright-driver.passthru) browsersJSON;
            components = playwright-driver.passthru.components // {
              webkit = webkit.overrideAttrs (previousAttrs: {
                buildInputs = previousAttrs.buildInputs ++ [ pkgs.libmanette ];
              });
            };
          in
          pkgs.linkFarm "playwright-browsers" (
            pkgs.lib.mapAttrsToList (name: path: {
              name = "${pkgs.lib.replaceStrings [ "-" ] [ "_" ] name}-${browsersJSON.${name}.revision}";
              inherit path;
            }) components
          );

      # Shell-wide build flags. `pkgs.mold` is the post-rename attr of `mold-wrapped`;
      # the explicit -fuse-ld path keeps `--cfg tokio_unstable` from being replaced.
      ghjkMainEnv = {
        CARGO_BUILD_JOBS = "8";
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER = "${pkgs.clang}/bin/clang";
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS = "-C link-arg=-fuse-ld=${pkgs.mold}/bin/mold --cfg tokio_unstable";
        # The aarch64 build machine (mothership) links with mold too; without these it falls
        # back to GNU ld, which is several times slower and holds gigabytes per link.
        CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER = "${pkgs.clang}/bin/clang";
        CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS = "-C link-arg=-fuse-ld=${pkgs.mold}/bin/mold --cfg tokio_unstable";
      };

      ghjkDevEnv = {
        GDK_SCALE = "2";
      };

      # Every shell that drives a browser (the dev shell, and `ci-desktop` for the
      # daytxt web e2e) points playwright at the farm above instead of letting
      # it download its own builds.
      playwrightEnv = {
        PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";
        PLAYWRIGHT_BROWSERS_PATH = "${playwrightBrowsers}";
        # `cargo x guardrails doctor` compares it with each `package.json`.
        PLAYWRIGHT_DRIVER_VERSION = pkgs.playwright-driver.version;
      };

      # `wasm-bindgen` refuses a module built by a different `wasm-bindgen` crate version,
      # so this CLI must match the single `wasm-bindgen` in Cargo.lock (0.2.128, pinned
      # by `wcmp` and `sqlite-wasm-rs`).
      wasmBindgenCli = pkgs.wasm-bindgen-cli_0_2_128;

      # Android SDK/NDK without Studio (for CI)
      androidSdkOnly = pkgs.androidenv.composeAndroidPackages {
        includeNDK = true;
        platformToolsVersion = "37.0.1";
        buildToolsVersions = [
          androidBuildToolsVersion
          "36.0.0"
          "34.0.0"
        ];
        platformVersions = [
          "35"
          "36"
        ];
      };

      # Android SDK/NDK with Studio (for dev)
      # androidComposition = pkgs.android-studio.withSdk androidSdkOnly.androidsdk;

      ndkHostTag =
        if pkgs.stdenv.hostPlatform.isDarwin then
          (
            if pkgs.stdenv.hostPlatform.parsed.cpu.name == "aarch64" then "darwin-aarch64" else "darwin-x86_64"
          )
        else
          (if pkgs.stdenv.hostPlatform.parsed.cpu.name == "aarch64" then "linux-aarch64" else "linux-x86_64");

      dioxusBuildInputs = with pkgs; [
        python314
        wayland
        wayland-protocols
        wayland-scanner

        at-spi2-atk
        at-spi2-core
        atkmm
        gdk-pixbuf
        glib
        gtk3
        harfbuzz
        librsvg
        libsoup_3
        pango
        webkitgtk_4_1
        alsa-lib
        xdotool
      ];

      androidEnvVars =
        { androidSdk }:
        let
          sdkPath = androidSdk.sdk or androidSdk;
        in
        {
          ANDROID_SDK_ROOT = "${sdkPath}/libexec/android-sdk";
          ANDROID_HOME = "${sdkPath}/libexec/android-sdk";
          ANDROID_NDK_ROOT = "${sdkPath}/libexec/android-sdk/ndk-bundle";
          ANDROID_BUILD_TOOLS_VERSION = androidBuildToolsVersion;
          ANDROID_NDK_TOOLCHAIN_BIN_DIR = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin";
          GRADLE_OPTS = "-Dorg.gradle.project.android.aapt2FromMavenOverride=${sdkPath}/libexec/android-sdk/build-tools/${androidBuildToolsVersion}/aapt2";

          CARGO_TARGET_ARMV7_LINUX_ANDROIDEABI_LINKER = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/armv7a-linux-androideabi${androidApiLevel}-clang";
          CARGO_TARGET_ARMV7_LINUX_ANDROIDEABI_AR = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
          CC_armv7_linux_androideabi = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/armv7a-linux-androideabi${androidApiLevel}-clang";
          CXX_armv7_linux_androideabi = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/armv7a-linux-androideabi${androidApiLevel}-clang++";
          AR_armv7_linux_androideabi = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";

          CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/aarch64-linux-android${androidApiLevel}-clang";
          CARGO_TARGET_AARCH64_LINUX_ANDROID_AR = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
          CC_aarch64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/aarch64-linux-android${androidApiLevel}-clang";
          CXX_aarch64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/aarch64-linux-android${androidApiLevel}-clang++";
          AR_aarch64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
          CMAKE_SYSTEM_PROCESSOR_aarch64_linux_android = "aarch64";
          CMAKE_ANDROID_ARCH_ABI_aarch64_linux_android = "arm64-v8a";

          CARGO_TARGET_I686_LINUX_ANDROID_LINKER = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/i686-linux-android${androidApiLevel}-clang";
          CARGO_TARGET_I686_LINUX_ANDROID_AR = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
          CC_i686_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/i686-linux-android${androidApiLevel}-clang";
          CXX_i686_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/i686-linux-android${androidApiLevel}-clang++";
          AR_i686_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";

          CARGO_TARGET_X86_64_LINUX_ANDROID_LINKER = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/x86_64-linux-android${androidApiLevel}-clang";
          CARGO_TARGET_X86_64_LINUX_ANDROID_AR = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
          CC_x86_64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/x86_64-linux-android${androidApiLevel}-clang";
          CXX_x86_64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/x86_64-linux-android${androidApiLevel}-clang++";
          AR_x86_64_linux_android = "${sdkPath}/libexec/android-sdk/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin/llvm-ar";
        };

      baseBuildInputs = with pkgs; [
        pkg-config
        sqlite
        openssl
        dbus
        protobuf
        curl
        mold
        deno
        b3sum

        pnpm
        nodejs_24
        biome
        # The kit's bundle check (`x/check-kit-bundle.ts`) regenerates the stylesheet.
        tailwindcss_4
        playwright-driver
        playwrightBrowsers

        libarchive
        prek
        treefmt
        nixfmt
        statix
        deadnix
        check-jsonschema
        zizmor
      ];

      # `cargo-llvm-cov` drives the `rust-tests` lane (coverage collection), so it stays in
      # `rustLintInputs` and is reachable from both `ci-rust` and `ci-desktop`. Upstream 0.9.0's
      # own integration tests build fixture crates under `-C instrument-coverage` and then
      # `llvm-profdata merge` them; in the Nix sandbox the fixtures emit no profile data
      # (`no profile can be merged`), so 14 of them fail and the derivation never installs. The
      # shell only needs the tool binary, so skip that check phase.
      rustLintInputs = with pkgs; [
        (cargo-llvm-cov.overrideAttrs (_previousAttrs: {
          doCheck = false;
        }))
        cargo-udeps
        cargo-nextest
        cargo-machete
        formalTools
      ];

      kotliLintTools = with pkgs; [
        ktlint
      ];

      # Android and the Kotlin app only (off the validation path): the SDK/NDK, two of the three
      # JDKs and bundletool, about 4 GiB of every shell that carries them. The default shell
      # does not; `nix develop .#android` does.
      androidBuildInputs = with pkgs; [
        androidSdkOnly.androidsdk
        openjdk21
        bundletool
      ];

      desktopBuildInputs = with pkgs; [
        openjdk21
        # graalvmPackages.graalvm-ce
        # curl
        # file
        # patchelf
        # binutils
        appimage-run
        v4l-utils
        libv4l
      ];

      devTools = with pkgs; [
        mbx
        # fetches the gitignored wit/deps (x/wit-fetch.ts); see the shell hook
        wash
        rogcat
        opentofu
        terragrunt
        tokio-console
        infisical
        cargo-ndk

        wasmBindgenCli
        binaryen
        wac-cli
        wasmtime
        wasm-tools
        cargo-leptos
        trunk
        watchexec

        # maestro
      ];

      devOnlyInputs = with pkgs; [
        # FIXME: why do we need golang for again?
        # did an llm strip comments?
        # go
        # (pkgs.android-studio.withSdk androidSdkOnly.androidsdk)
        gh
      ];

      desktopRuntimeLibPackages = with pkgs; [
        sqlite.dev
        llvmPackages.libclang
        libxrender
        libxext
        libxtst
        libx11
        libxi
        libxrandr
        libxcb
        libxkbcommon
        freetype
        fontconfig
        libglvnd
        vulkan-loader
        pulseaudio
        alsa-lib
        at-spi2-core
      ];

      desktopRuntimeLibraryPath = pkgs.lib.makeLibraryPath (
        pkgs.lib.map (packageValue: pkgs.lib.getLib packageValue) desktopRuntimeLibPackages
      );

      # What every dev shell carries, without a Rust toolchain (the default and the Android
      # shell each add their own) and without Android.
      devShellCommonInputs =
        baseBuildInputs
        ++ rustLintInputs
        ++ dioxusBuildInputs
        ++ desktopBuildInputs
        ++ devTools
        ++ devOnlyInputs
        ++ desktopRuntimeLibPackages
        ++ [ pkgs.cmake ]
        ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
          pkgs.linuxHeaders
          pkgs.valgrind
        ];

      ciRustShell = pkgs.mkShell (
        {
          name = "ci-rust";
          buildInputs =
            baseBuildInputs
            ++ rustLintInputs
            ++ [
              rustRust
              pkgs.llvmPackages.clang
              pkgs.llvmPackages.libclang
              pkgs.stdenv.cc.cc.lib
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
              pkgs.linuxHeaders
              # callgrind, for the instruction-count benches (x/bench.ts, Gungraun)
              pkgs.valgrind
            ];
          shellHook = ''
            export LIBCLANG_PATH="${pkgs.lib.getLib pkgs.llvmPackages.libclang}/lib"
            ${pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
              export BINDGEN_EXTRA_CLANG_ARGS="-I${pkgs.linuxHeaders}/include -idirafter ${pkgs.stdenv.cc.libc.dev}/include"
            ''}
            export LD_LIBRARY_PATH="$LD_LIBRARY_PATH:${
              pkgs.lib.makeLibraryPath [
                (pkgs.lib.getLib pkgs.llvmPackages.libclang)
                pkgs.stdenv.cc.cc.lib
              ]
            }"
            if [ -e .env ]; then
              source "$PWD/x/load-dotenv-safe.sh" .env
            fi
          '';
        }
        // ghjkMainEnv
      );

      ciAndroidShell = pkgs.mkShell (
        {
          name = "ci-android";
          buildInputs = baseBuildInputs ++ androidBuildInputs ++ [ rustAndroid ];
        }
        // ghjkMainEnv
        // androidEnvVars { androidSdk = androidSdkOnly.androidsdk; }
      );

      ciDesktopShell = pkgs.mkShell (
        {
          name = "ci-desktop";
          buildInputs =
            baseBuildInputs
            ++ dioxusBuildInputs
            ++ desktopBuildInputs
            ++ rustLintInputs
            ++ [
              rustRust
              pkgs.wasm-tools
              wasmBindgenCli
            ];
          shellHook = ''
            # bindgen searches the host's LLVM installs when LIBCLANG_PATH is unset, and a GitHub runner's /usr/lib/llvm-* libclang cannot
            # load inside this shell (it misses the host libstdc++). Point it at the flake's.
            export LIBCLANG_PATH="${pkgs.lib.getLib pkgs.llvmPackages.libclang}/lib"
            ${pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
              export BINDGEN_EXTRA_CLANG_ARGS="-I${pkgs.linuxHeaders}/include -idirafter ${pkgs.stdenv.cc.libc.dev}/include"
            ''}
            export LD_LIBRARY_PATH="$LD_LIBRARY_PATH:${desktopRuntimeLibraryPath}"
            if [ "$(uname -s)" = "Darwin" ]; then
              export DYLD_LIBRARY_PATH="$LD_LIBRARY_PATH"
            fi
          '';
        }
        // ghjkMainEnv
        // playwrightEnv
      );

      ciComposeShell = pkgs.mkShell (
        {
          name = "ci-compose";
          buildInputs = baseBuildInputs ++ [
            pkgs.openjdk21
            rustRust
          ];
        }
        // ghjkMainEnv
      );

      # The web server of a daytxt release: the official binary, because it is static and nixpkgs'
      # is linked against glibc, and the image has nothing in it but this file and the site
      # (`x/daytxt-deploy.ts`). It is for the cluster's machine, whatever machine deploys.
      deployedCaddy =
        pkgs.runCommand "caddy-static-2.11.9"
          {
            src = pkgs.fetchurl {
              url = "https://github.com/caddyserver/caddy/releases/download/v2.11.9/caddy_2.11.9_linux_amd64.tar.gz";
              sha512 = "0e85544340290a16ce4bfb76fe7d65e9de1bf3a6e67f5ccfff30b30d27ea4c73e078077b7bf3e58ae60b6b12e44327705287059c775bca5782e8ee85ea7edd75";
            };
          }
          ''
            mkdir -p $out/bin
            tar -xzf $src -C $out/bin caddy
          '';

      # Deploying the web app needs no Rust, so it can be done from a machine that built nothing.
      deployShell = pkgs.mkShell {
        name = "deploy";
        buildInputs = with pkgs; [
          deno
          caddy
          crane
          openssh
          opentofu
          terragrunt
        ];
        DAYTXT_CADDY = "${deployedCaddy}/bin/caddy";
      };

      # The default dev shell, or (`android = true`) the same plus Android and the Kotlin tools
      # with the toolchain that has the Android targets. The default uses CI's toolchain
      # (rustRust), so the two share one store path.
      mkDevShell =
        {
          android ? false,
        }:
        let
          devShellBuildInputs =
            devShellCommonInputs
            ++ (if android then androidBuildInputs ++ kotliLintTools ++ [ rustFull ] else [ rustRust ]);
        in
        pkgs.mkShell (
          {
            name = if android then "android" else "dev";

            buildInputs = devShellBuildInputs;

            shellHook = ''
                export XDG_DATA_DIRS=${pkgs.fontconfig.out}/share:${pkgs.at-spi2-core}/share:$XDG_DATA_DIRS
                ${pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
                  export BINDGEN_EXTRA_CLANG_ARGS="-I${pkgs.linuxHeaders}/include -idirafter ${pkgs.stdenv.cc.libc.dev}/include"
                ''}
                export LD_LIBRARY_PATH="$LD_LIBRARY_PATH:$PWD/target/debug/:${
                  pkgs.lib.makeLibraryPath (
                    pkgs.lib.map (packageValue: pkgs.lib.getLib packageValue) (
                      devShellBuildInputs ++ desktopRuntimeLibPackages
                    )
                  )
                }"
                if [ "$(uname -s)" = "Darwin" ]; then
                  export DYLD_LIBRARY_PATH="$LD_LIBRARY_PATH"
                fi
                export PATH=$PATH:$PWD/x/
                # Plain `cargo` goes through mbx's Cargo shim, which finds the real Cargo further
                # down PATH. A build that skips mbx in an mbx-managed target dirties fingerprints
                # and recompiles there, so the shim goes first rather than relying on `mbx build`.
                # A machine with a system install (/opt/mbx/current) uses it in every worktree, so
                # they all run one mbx whatever they pin (the shim and cache agent refuse to talk
                # across versions); elsewhere the pinned release binary (./mbx.nix).
                if [ -x /opt/mbx/current/libexec/mbx/cargo ]; then
                  export PATH="/opt/mbx/current/bin:/opt/mbx/current/libexec/mbx:$PATH"
                else
                  export PATH="${mbx}/libexec/mbx:$PATH"
                fi
                # A machine with a bounded build volume (alpha: /home/dman-os/build, a fixed-size image) keeps
              # build temporaries there too: `nix develop` points TMPDIR at /tmp/nix-shell.*, on the root
              # filesystem, so a compile's temporary files (and anything else a build writes to TMPDIR)
              # would otherwise grow root, which the host shares with its k3s node.
              if [ -d "$HOME/build/tmp" ] && [ -w "$HOME/build/tmp" ]; then
                export TMPDIR="$HOME/build/tmp"
              fi
              # stdenv exports CC=gcc. mbx caches host C/C++ only through the HOST_CC/HOST_CXX
                # shims it hands to build scripts, and an explicit CC routes cc-rs around them;
                # cc-rs falls back to `cc` from PATH, which is the same gcc wrapper.
                unset CC CXX
                # `wit/deps` is gitignored, so a fresh worktree has none, and every crate that imports
                # WIT (big_node's guest build through big_ndk, the wasm guests) fails to build. Fetch
                # them once, with the pinned wash above, when a crate whose lock names packages has
                # none. A failed fetch (no network) only warns: the shell is still usable.
                for lock in src/*/wkg.lock; do
                  if grep -q "^\[\[packages\]\]" "$lock" 2>/dev/null && [ ! -d "$(dirname "$lock")/wit/deps" ]; then
                    echo "dev shell: $(dirname "$lock")/wit/deps is missing; running x/wit-fetch.ts" >&2
                    deno run --allow-all x/wit-fetch.ts \
                      || echo "dev shell: x/wit-fetch.ts failed; run it again once the registries are reachable" >&2
                    break
                  fi
                done
                # Git resolves a relative hooks path in the worktree that commits, so one shared
                # setting gives every worktree the hooks of its own checkout.
                if [ "$(git config core.hooksPath)" != .githooks ]; then
                  git config core.hooksPath .githooks
                fi
                if [ -e .env ]; then
                  source "$PWD/x/load-dotenv-safe.sh" .env
                fi
                if [[ -t 0 && -z "$NIX_SHELL_NO_EXEC" ]]; then
                  exec $(getent passwd $USER | cut -d: -f7)
                fi
            '';
          }
          // ghjkMainEnv
          // ghjkDevEnv
          // playwrightEnv
          // pkgs.lib.optionalAttrs android (androidEnvVars {
            androidSdk = androidSdkOnly.androidsdk;
          })
        );

      devShell = mkDevShell { };

    in
    {
      devShells = {
        default = devShell;
        dev = devShell;
        android = mkDevShell { android = true; };
        deploy = deployShell;
        ci-rust = ciRustShell;
        ci-android = ciAndroidShell;
        ci-desktop = ciDesktopShell;
        ci-compose = ciComposeShell;
      };
    };
}
