# Dev shells and CI shells. Shared Rust toolchains come from ./toolchains.nix;
# packaged outputs live in ./packages.nix.
_: {
  perSystem =
    { pkgs, ... }:
    let
      inherit (pkgs) lib;
      tools = import ./toolchains.nix { inherit pkgs; };
      formalTools = import ./formal-tools.nix { inherit pkgs; };
      wash = import ./wash.nix { inherit pkgs; };
      mbx = import ./mbx.nix { inherit pkgs; };
      inherit (tools) rustRust rustAndroid;

      androidBuildToolsVersion = "37.0.0";
      androidApiLevel = "31";

      # Playwright looks its browsers up by *revision*, so every `@playwright/test` in a
      # `package.json` must be the version of `pkgs.playwright-driver`: with another one it asks
      # for a revision that is not in here, and dies launching the browser.
      # `cargo x guardrails doctor` compares the two.
      playwrightEnv = {
        PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD = "1";
        PLAYWRIGHT_BROWSERS_PATH = "${pkgs.playwright-driver.browsers}";
        PLAYWRIGHT_DRIVER_VERSION = pkgs.playwright-driver.version;
      };

      # Libraries the desktop app opens by name at run time (winit, wgpu, xkbcommon, fontconfig,
      # and rfd over D-Bus), so the linker does not see them.
      guiLibs = with pkgs; [
        wayland
        libxkbcommon
        libx11
        libxcb
        libxcursor
        libxext
        libxi
        libxrandr
        libxrender
        fontconfig
        libglvnd
        vulkan-loader
        dbus
      ];

      # What every shell with a Rust toolchain sets. `dlopenLibs` go into each executable's
      # RUNPATH, where glibc looks for the libraries that executable opens. LD_LIBRARY_PATH would
      # do that for every program started from the shell, and the host's git and nix break when they
      # load this nixpkgs' libraries against the host's glibc.
      rustEnv =
        {
          dlopenLibs ? [ ],
        }:
        let
          linker = "${pkgs.clang}/bin/clang";
          # This variable replaces `build.rustflags` of .cargo/config.toml, so it repeats its
          # `--cfg tokio_unstable`.
          rustflags = lib.concatStringsSep " " (
            [ "-C link-arg=-fuse-ld=${pkgs.mold}/bin/mold" ]
            ++ lib.optional (dlopenLibs != [ ]) "-C link-arg=-Wl,-rpath,${lib.makeLibraryPath dlopenLibs}"
            ++ [ "--cfg tokio_unstable" ]
          );
        in
        {
          CARGO_BUILD_JOBS = "8";
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER = linker;
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS = rustflags;
          CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER = linker;
          CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS = rustflags;
          # bindgen searches the host for libclang when this is unset, and a GitHub runner's
          # cannot load in here: it misses the host's libstdc++.
          LIBCLANG_PATH = "${lib.getLib pkgs.llvmPackages.libclang}/lib";
        }
        // lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          # That libclang knows no system headers.
          BINDGEN_EXTRA_CLANG_ARGS = "-I${pkgs.linuxHeaders}/include -idirafter ${pkgs.stdenv.cc.libc.dev}/include";
        };

      ghjkDevEnv = {
        GDK_SCALE = "2";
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

      # Google ships the NDK's compilers under this name for each host.
      ndkHostTag =
        let
          inherit (pkgs.stdenv.hostPlatform) parsed;
        in
        "${parsed.kernel.name}-${parsed.cpu.name}";

      dioxusBuildInputs = with pkgs; [
        python314
        wayland

        at-spi2-atk
        at-spi2-core
        gdk-pixbuf
        glib
        gtk3
        harfbuzz
        librsvg
        libsoup_3
        pango
        webkitgtk_4_1
      ];

      androidEnv =
        let
          sdk = "${androidSdkOnly.androidsdk}/libexec/android-sdk";
          ndkBin = "${sdk}/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin";
          # Cargo reads the linker and archiver from `CARGO_TARGET_<TRIPLE>_*`, cc-rs the compilers
          # from `CC_<triple>` and its siblings.
          abiEnv =
            triple:
            let
              name = lib.replaceStrings [ "-" ] [ "_" ] triple;
              # The NDK calls its compiler for the `arm` triple by the instruction set.
              clang = "${ndkBin}/${
                lib.replaceStrings [ "armv7-" ] [ "armv7a-" ] triple
              }${androidApiLevel}-clang";
              ar = "${ndkBin}/llvm-ar";
            in
            {
              "CARGO_TARGET_${lib.toUpper name}_LINKER" = clang;
              "CARGO_TARGET_${lib.toUpper name}_AR" = ar;
              "CC_${name}" = clang;
              "CXX_${name}" = "${clang}++";
              "AR_${name}" = ar;
            };
        in
        lib.mergeAttrsList (map abiEnv tools.androidTargets)
        // {
          ANDROID_SDK_ROOT = sdk;
          ANDROID_HOME = sdk;
          ANDROID_NDK_ROOT = "${sdk}/ndk-bundle";
          ANDROID_BUILD_TOOLS_VERSION = androidBuildToolsVersion;
          ANDROID_NDK_TOOLCHAIN_BIN_DIR = ndkBin;
          # Gradle downloads an aapt2 that cannot run on NixOS; this points it at the SDK's.
          GRADLE_OPTS = "-Dorg.gradle.project.android.aapt2FromMavenOverride=${sdk}/build-tools/${androidBuildToolsVersion}/aapt2";
          CMAKE_SYSTEM_PROCESSOR_aarch64_linux_android = "aarch64";
          CMAKE_ANDROID_ARCH_ABI_aarch64_linux_android = "arm64-v8a";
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
      ];

      # Node and the formatters and linters of the git hooks.
      repoTools = with pkgs; [
        b3sum
        pnpm
        nodejs_24
        biome
        # The kit's bundle check (`x/check-kit-bundle.ts`) regenerates the stylesheet.
        tailwindcss_4
        prek
        treefmt
        nixfmt
        statix
        deadnix
        check-jsonschema
        zizmor
      ];

      rustLintInputs = with pkgs; [
        # 0.9.0's own tests expect profile data that the Nix sandbox does not produce
        # (`no profile can be merged`), so they fail there.
        (cargo-llvm-cov.overrideAttrs { doCheck = false; })
        cargo-udeps
        cargo-machete
        formalTools
      ];

      androidBuildInputs = with pkgs; [
        androidSdkOnly.androidsdk
        openjdk21
        bundletool
        cargo-ndk
        libarchive
      ];

      # The Kotlin app (`src/daybook_compose`), which is off the validation path.
      kotlinInputs = with pkgs; [
        ktlint
        appimage-run
        v4l-utils
        libv4l
        libxtst
        freetype
        pulseaudio
        alsa-lib
      ];

      devTools = with pkgs; [
        mbx
        # refreshes the checked-in src/wit_deps (x/wit-fetch.ts)
        wash
        tokio-console
        xdotool
        # the TLA+ checker the `spec` scripts run
        openjdk21

        wasmBindgenCli
        binaryen
        wasmtime
        wasm-tools
        cargo-leptos
        watchexec
        gh
      ];

      # Compiles the C dependencies of the browser build (`CC_wasm32_unknown_unknown` in
      # .cargo/config.toml). Unwrapped, because nixpkgs' wrapper adds flags for the host.
      clang = lib.getBin pkgs.llvmPackages.clang-unwrapped;

      # What every dev shell carries, without a Rust toolchain (the default and the Android
      # shell each add their own) and without Android.
      devShellCommonInputs =
        baseBuildInputs
        ++ repoTools
        ++ rustLintInputs
        ++ dioxusBuildInputs
        ++ devTools
        ++ guiLibs
        ++ [
          clang
          pkgs.cargo-nextest
          pkgs.cmake
        ]
        ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
          pkgs.valgrind
        ];

      ciRustShell = pkgs.mkShell (
        {
          name = "ci-rust";
          buildInputs =
            baseBuildInputs
            ++ [
              rustRust
              pkgs.cargo-nextest
              clang
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
              # callgrind, for the instruction-count benches (x/bench.ts, Gungraun)
              pkgs.valgrind
            ];
          shellHook = ''
            if [ -e .env ]; then
              source "$PWD/x/load-dotenv-safe.sh" .env
            fi
          '';
        }
        // rustEnv { }
      );

      ciAndroidShell = pkgs.mkShell (
        {
          name = "ci-android";
          buildInputs = baseBuildInputs ++ androidBuildInputs ++ [ rustAndroid ];
        }
        // rustEnv { }
        // androidEnv
      );

      ciDesktopShell = pkgs.mkShell (
        {
          name = "ci-desktop";
          buildInputs =
            baseBuildInputs
            ++ repoTools
            ++ dioxusBuildInputs
            ++ guiLibs
            ++ [
              clang
              rustRust
              pkgs.cargo-nextest
              pkgs.wasm-tools
              wasmBindgenCli
            ];
        }
        // rustEnv { dlopenLibs = guiLibs; }
        // playwrightEnv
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

      # Deploying the web app and running `src/infra` need no Rust, so either can be done from a
      # machine that built nothing.
      deployShell = pkgs.mkShell {
        name = "deploy";
        buildInputs = with pkgs; [
          deno
          caddy
          crane
          openssh
          opentofu
          terragrunt
          infisical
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
            ++ (if android then androidBuildInputs ++ kotlinInputs ++ [ rustAndroid ] else [ rustRust ]);
        in
        pkgs.mkShell (
          {
            name = if android then "android" else "dev";

            buildInputs = devShellBuildInputs;

            shellHook = ''
                export XDG_DATA_DIRS=${pkgs.fontconfig.out}/share:${pkgs.at-spi2-core}/share:$XDG_DATA_DIRS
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
          // rustEnv { dlopenLibs = guiLibs; }
          // ghjkDevEnv
          // playwrightEnv
          // lib.optionalAttrs android (
            androidEnv
            // {
              # The JVM of the Kotlin desktop app has no RUNPATH to its native libraries, so
              # `x/gradle.ts` sets LD_LIBRARY_PATH to this for its process.
              DAYBOOK_LIBRARY_PATH = lib.makeLibraryPath devShellBuildInputs;
            }
          )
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
      };
    };
}
