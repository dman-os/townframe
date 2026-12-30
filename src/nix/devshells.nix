# Dev shells and CI shells. Shared Rust toolchains come from ./toolchains.nix;
# packaged outputs live in ./packages.nix.
_: {
  perSystem =
    { pkgs, ... }:
    let
      inherit (pkgs) lib;
      inherit (pkgs.stdenv.hostPlatform) isLinux;
      tools = import ./toolchains.nix { inherit pkgs; };
      formalTools = import ./formal-tools.nix { inherit pkgs; };
      wash = import ./wash.nix { inherit pkgs; };
      mbx = import ./mbx.nix { inherit pkgs; };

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
        // lib.optionalAttrs isLinux {
          # That libclang knows no system headers.
          BINDGEN_EXTRA_CLANG_ARGS = "-I${pkgs.linuxHeaders}/include -idirafter ${pkgs.stdenv.cc.libc.dev}/include";
        };

      # `wasm-bindgen` refuses a module built by a different `wasm-bindgen` crate version,
      # so this CLI must match the single `wasm-bindgen` in Cargo.lock (0.2.128, pinned
      # by `wcmp` and `sqlite-wasm-rs`).
      wasmBindgenCli = pkgs.wasm-bindgen-cli_0_2_128;

      androidBuildToolsVersion = "37.0.0";
      androidApiLevel = "31";
      androidSdk = pkgs.androidenv.composeAndroidPackages {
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

      androidEnv =
        let
          sdk = "${androidSdk.androidsdk}/libexec/android-sdk";
          ndkBin = "${sdk}/ndk-bundle/toolchains/llvm/prebuilt/${ndkHostTag}/bin";
          # Cargo reads the linker and archiver from `CARGO_TARGET_<TRIPLE>_*`, cc-rs the compilers
          # from `CC_<triple>` and its siblings.
          abiEnv =
            triple:
            let
              name = lib.replaceStrings [ "-" ] [ "_" ] triple;
              # The NDK calls its compiler for the `arm` triple by the instruction set.
              clang = "${ndkBin}/${lib.replaceStrings [ "armv7-" ] [ "armv7a-" ] triple}${androidApiLevel}-clang";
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

      # `cargo x`. It is a program and not an alias in .cargo/config.toml because mbx does not expand
      # aliases: Cargo would then build xtask itself, uncached, and in a target directory where mbx
      # also built it, that build fails on the read-only files mbx restored.
      cargoX = pkgs.writeShellScriptBin "cargo-x" ''
        shift
        exec cargo run --profile xtask --package xtask -- "$@"
      '';

      # What building any crate of the workspaces takes, besides a toolchain.
      nativeInputs = with pkgs; [
        pkg-config
        sqlite
        openssl
        dbus
        protobuf
        curl
        mold
        # runs the scripts in `x/`
        nodejs_24
        cargoX
      ];

      # pnpm, and the formatters and linters of the git hooks.
      repoTools = with pkgs; [
        b3sum
        pnpm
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

      # Compiles the C dependencies of the browser build (`CC_wasm32_unknown_unknown` in
      # .cargo/config.toml). Unwrapped, because nixpkgs' wrapper adds flags for the host.
      clang = lib.getBin pkgs.llvmPackages.clang-unwrapped;

      androidInputs = with pkgs; [
        androidSdk.androidsdk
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
        gh

        cargo-nextest
        cargo-leptos
        cmake

        wasmBindgenCli
        binaryen
        # Cargo 1.100 puts the build hash in a subdirectory. Backport nixpkgs 744b0b31bd4a.
        (wasmtime.overrideAttrs (old: {
          postInstall =
            lib.replaceStrings [ "wasmtime-c-api-impl-*" ] [ "wasmtime-c-api-impl/*" ]
              old.postInstall;
        }))
        wasm-tools

        # Model checking: the `spec` scripts run TLC on this JDK.
        formalTools
        openjdk21
      ];

      # What linking the desktop app takes.
      guiInputs =
        (with pkgs; [
          # `stylo`'s build script runs it.
          python314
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
        ])
        ++ guiLibs;

      # A shell with a Rust toolchain. `gui` adds what building and running the desktop app takes.
      mkRustShell =
        {
          name,
          toolchain ? tools.rustRust,
          gui ? false,
          inputs ? [ ],
          env ? { },
        }:
        pkgs.mkShell (
          {
            inherit name;
            buildInputs =
              nativeInputs
              ++ [
                toolchain
                clang
              ]
              ++ lib.optionals gui guiInputs
              ++ inputs;
          }
          // rustEnv { dlopenLibs = lib.optionals gui guiLibs; }
          // env
        );

      # A shell for people, which goes on in their own login shell.
      mkDevShell =
        {
          name,
          toolchain ? tools.rustRust,
          inputs ? [ ],
          env ? { },
        }:
        mkRustShell {
          inherit name toolchain;
          gui = true;
          inputs = repoTools ++ devTools ++ lib.optional isLinux pkgs.valgrind ++ inputs;
          env = lib.mergeAttrsList [
            playwrightEnv
            {
              GDK_SCALE = "2";

              # `nix develop` appends the caller's own directories.
              XDG_DATA_DIRS = "${pkgs.fontconfig.out}/share:${pkgs.at-spi2-core}/share";

              # FIXME: the big arse scripts inline suck.
              shellHook = ''
                # stdenv exports CC=gcc. mbx caches host C/C++ only through the HOST_CC/HOST_CXX
                # shims it hands to build scripts, and an explicit CC routes cc-rs around them;
                # cc-rs falls back to `cc` from PATH, which is the same gcc wrapper.
                unset CC CXX
                # Git resolves a relative hooks path in the worktree that commits, so one shared
                # setting gives every worktree the hooks of its own checkout. That setting, PATH,
                # TMPDIR, `.env` and the switch to the user's own shell are in this script.
                source ${./dev-shell.sh} ${mbx}
              '';
            }
            env
          ];
        };

      defaultShell = mkDevShell { name = "dev"; };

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
    in
    {
      devShells = {
        default = defaultShell;
        dev = defaultShell;

        # The default shell plus Android and the Kotlin app.
        android = mkDevShell {
          name = "android";
          toolchain = tools.rustAndroid;
          inputs = androidInputs ++ kotlinInputs;
          env = androidEnv // {
            # The JVM of the Kotlin desktop app has no RUNPATH to its native libraries: to run
            # it, set LD_LIBRARY_PATH to this for Gradle only.
            DAYBOOK_LIBRARY_PATH = lib.makeLibraryPath (nativeInputs ++ guiInputs ++ kotlinInputs);
          };
        };

        # Deploying the web app and running `src/infra` need no Rust, so either can be done from
        # a machine that built nothing.
        deploy = pkgs.mkShell {
          name = "deploy";
          buildInputs = with pkgs; [
            nodejs_24
            caddy
            crane
            openssh
            opentofu
            terragrunt
            infisical
          ];
          DAYTXT_CADDY = "${deployedCaddy}/bin/caddy";
        };

        # The crates that need no GUI library.
        ci-rust = mkRustShell {
          name = "ci-rust";
          inputs = [
            pkgs.cargo-nextest
          ]
          # callgrind, for the instruction-count benches (x/bench.ts, Gungraun)
          ++ lib.optional isLinux pkgs.valgrind;
        };

        # The desktop app, the web app with its browser tests, and the lint job.
        ci-desktop = mkRustShell {
          name = "ci-desktop";
          gui = true;
          inputs = repoTools ++ [
            pkgs.cargo-nextest
            pkgs.wasm-tools
            wasmBindgenCli
          ];
          env = playwrightEnv;
        };

        ci-android = mkRustShell {
          name = "ci-android";
          toolchain = tools.rustAndroid;
          inputs = androidInputs;
          env = androidEnv;
        };
      };
    };
}
