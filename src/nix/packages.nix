# Daytxt micro packages and web site, the pinned WIT dependency overlay, and
# vendored cargo dependencies (patched for wash-runtime's build.rs). See
# src/nix/wit-deps.nix for how gitignored WIT dependencies enter the sandbox.
{ inputs, ... }:
{
  perSystem =
    { pkgs, ... }:
    let
      inherit (pkgs) lib;
      tools = import ./toolchains.nix { inherit pkgs; };
      formalTools = import ./formal-tools.nix { inherit pkgs; };
      witDeps = import ./wit-deps.nix { inherit pkgs; };
      repoRoot = ../..;

      craneLib = (inputs.crane.mkLib pkgs).overrideToolchain (_: tools.rustRust);

      # Sources the build actually needs: manifests, the workspace cargo config,
      # and compilable/embedded inputs under src/. Other languages are excluded by
      # extension. wit/deps (gitignored fetch output) is subtracted so
      # a local fetch cannot change the derivation — the FOD overlay below is the
      # only source of those files. fileset.fileFilter predicates only see
      # name/type/hasExt, so the deps directories are removed with difference.
      srcDir = repoRoot + "/src";
      srcFiles = lib.fileset.fileFilter (
        file:
        lib.any file.hasExt [
          "rs"
          "wit"
          "toml"
          "lock"
          "sql"
          "md"
          "json"
          "css"
        ]
      ) srcDir;
      witDepsDirs = lib.filter builtins.pathExists (
        map (name: srcDir + "/${name}/wit/deps") (
          lib.filter (name: (builtins.readDir srcDir).${name} == "directory") (
            builtins.attrNames (builtins.readDir srcDir)
          )
        )
      );
      # Crane reads the workspace manifests while evaluating buildDepsOnly. Keep this a
      # source path: layering witDeps here with a derivation would require building it
      # during `nix eval`. Only the actual build needs the fetched WIT files (postPatch).
      guestSrc = lib.fileset.toSource {
        root = repoRoot;
        fileset = lib.fileset.unions [
          (repoRoot + "/Cargo.toml")
          (repoRoot + "/Cargo.lock")
          (repoRoot + "/.cargo")
          (lib.fileset.difference srcFiles (lib.fileset.unions witDepsDirs))
        ];
      };

      # Cargo.lock pins git dependencies by raw revision. Some of those
      # revisions are orphaned commits (reachable by SHA, contained in no ref),
      # which builtins.fetchGit refuses even with allRefs, so Nix 2.34 cannot
      # vendor them the default way. outputHashes makes crane use pkgs.fetchgit
      # (plain `git fetch <rev>`), which accepts them; the hashes were obtained
      # by building each fetchgit call with lib.fakeHash and recording `got`.
      # Refresh: fakeHash one of these, rebuild, copy the new value back.
      # FIXME: consider extracting this from the cargo.toml file
      git = repo: rev: "git+https://github.com/dman-os/${repo}?rev=${rev}#${rev}";
      outputHashes = {
        ${git "dioxus" "b3af70eea119d6e6182f222bcffd34103a5f6b16"} =
          "sha256-/F1XnX5TKjRuzz5W7YuahQ3X0Yh3F4TjPqo7NotblPI=";
        ${git "iroh-blobs" "b3d641036c807b30d9fc62fd22a83801a38386d3"} =
          "sha256-9S3fDD2eMHVECWvnX32I+RnPUNd2lRp3S6+TPZRBYGw=";
        ${git "wasmtime" "a24366c874177c2beecd96c7dfae6754c847d361"} =
          "sha256-T8q2cJyQXhaci4vadjjpC+IaoVkoPFO7W7WV3o8/h3k=";
        ${git "blitz" "1f0624c5aa1a071b59c96995062f76dab8122f2e"} =
          "sha256-HDDMtvpwHmwLWKauR/DWZzdvnRMPPp+yYJSuGxoezm8=";
        ${git "wasmCloud" "f9c740425488ec045061c065636e4d4b8170d6eb"} =
          "sha256-fBUi2HRQwFoUksHIYk246A/fOTRE2NIW/7jjcpHEixY=";
      };
      # wash-runtime's build.rs finds the wasmCloud repository root by walking
      # up from its own crate directory to the first Cargo.lock, then compiles
      # the protobuf definitions in <root>/proto. crane's git vendoring keeps
      # only the individual crates, so both repo-root inputs are restored: first
      # into the git checkout derivation (its install phase still has the full
      # checkout unpacked), then into the vendor copy below.
      craneVendorDir = craneLib.vendorCargoDeps {
        cargoLock = repoRoot + "/Cargo.lock";
        inherit outputHashes;
        overrideVendorGitCheckout =
          ps: drv:
          if lib.any (p: lib.hasPrefix "git+https://github.com/dman-os/wasmCloud" p.source) ps then
            drv.overrideAttrs (_: {
              postInstall = ''
                cp Cargo.lock $out/
                cp -r proto $out/proto
              '';
            })
          else
            drv;
      };
      # The vendored group directories are symlinks into read-only store paths,
      # so the crate cannot gain the repo-root files in place. Copy the vendor
      # dir, materialize the wasmCloud group as a real directory, and give the
      # crate itself the Cargo.lock/proto pair so the walk terminates there —
      # whether or not cargo resolves the manifest path through symlinks.
      # config.toml addresses every source directory by absolute path, so its
      # entries are retargeted at this copy before cargo reads it.
      cargoVendorDir = pkgs.runCommand "townframe-cargo-vendor-dir" { } ''
        cp -r ${craneVendorDir} $out
        chmod -R u+w $out
        sed -i "s|${craneVendorDir}/|$out/|g" $out/config.toml

        patched=
        for group in "$out"/*; do
          [ -L "$group" ] || continue
          locked=$(readlink "$group")
          crate=
          for entry in "$locked"/*; do
            case "''${entry##*/}" in
              wash-runtime-*)
                crate=$entry
                break
                ;;
            esac
          done
          [ -n "$crate" ] || continue
          name=$(basename "$crate")
          checkout=$(readlink "$crate")
          checkout=''${checkout%/*}
          materialized="$group.materialized"
          mkdir "$materialized"
          cp -r "$locked"/. "$materialized/"
          chmod -R u+w "$materialized"
          rm "$materialized/$name"
          mkdir "$materialized/$name"
          cp -r "$checkout/$name"/. "$materialized/$name"/
          cp "$checkout/Cargo.lock" "$materialized/$name/Cargo.lock"
          cp -r "$checkout/proto" "$materialized/$name/proto"
          rm "$group"
          mv "$materialized" "$group"
          patched=1
        done
        if [ -z "$patched" ]; then
          echo "wash-runtime missing from the vendored git checkouts; update cargoVendorDir in src/nix/packages.nix" >&2
          exit 1
        fi
      '';

      # Wasm guests. Guests resolve their features in isolation (CONTRIBUTING.md on
      # `resolver.feature-unification`), as x/daytxt-packages.ts builds them.
      isolated = "--config 'resolver.feature-unification=\"selected\"'";
      microNames = [
        "counter"
        "layout"
        "lab"
        "theme_lab"
        "slides"
      ];
      # The package file name of a micro crate: `micro_theme_lab` ships as `theme-lab`.
      microFile = lib.replaceStrings [ "_" ] [ "-" ];
      # Build scripts and proc macros still run on the host, so the guests keep
      # the host-side native tools the root workspace's build scripts expect.
      guestNativeBuildInputs = [
        pkgs.pkg-config
        pkgs.cmake
        pkgs.protobuf
        pkgs.llvmPackages.libclang
      ];
      wasmArgs = {
        version =
          (builtins.fromTOML (builtins.readFile (repoRoot + "/Cargo.toml"))).workspace.package.version;
        src = guestSrc;
        postPatch = "cp -r ${witDeps}/. .";
        inherit cargoVendorDir;
        doCheck = false;
        nativeBuildInputs = guestNativeBuildInputs;
        LIBCLANG_PATH = "${lib.getLib pkgs.llvmPackages.libclang}/lib";
      };

      # The micro components, `wasm-release`, for wasm32-wasip3. rustc's target
      # emits a component directly: no adapter step.
      microsArgs = wasmArgs // {
        pname = "daytxt-micros";
        CARGO_BUILD_TARGET = "wasm32-wasip3";
        CARGO_PROFILE = "wasm-release";
        cargoExtraArgs = "--locked ${isolated} ${
          lib.concatMapStringsSep " " (name: "-p micro_${name}") microNames
        }";
      };
      daytxt-micros = craneLib.buildPackage (
        microsArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly microsArgs;
          doInstallCargoArtifacts = false;
          installPhaseCommand = ''
            mkdir -p $out
            ${lib.concatMapStringsSep "\n" (
              name:
              "cp target/wasm32-wasip3/wasm-release/micro_${name}.wasm $out/${microFile name}.component.wasm"
            ) microNames}
          '';
        }
      );

      # The manifest sidecars the desktop shell pairs with each component: each
      # micro's manifest crate emits its own through a native example (host build).
      manifestsArgs = wasmArgs // {
        pname = "daytxt-manifests";
        # Host binaries: clay_store links the system sqlite.
        buildInputs = [ pkgs.sqlite ];
        # Isolated features: workspace unification would build the desktop
        # renderer's GTK stack (glib-sys) for a manifest emitter.
        cargoExtraArgs = "--locked ${isolated} ${
          lib.concatMapStringsSep " " (name: "-p micro_${name}_manifest") microNames
        }";
      };
      daytxt-manifests = craneLib.buildPackage (
        manifestsArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly manifestsArgs;
          doInstallCargoArtifacts = false;
          # The build phase runs the emitters, so there is no cargo build log.
          doNotPostBuildInstallCargoBinaries = true;
          buildPhaseCargoCommand = lib.concatMapStringsSep "\n" (name: ''
            cargo run --release --locked ${isolated} -q -p micro_${name}_manifest --example emit_manifest -- $PWD/${microFile name}.manifest.json
          '') microNames;
          installPhaseCommand = ''
            mkdir -p $out
            cp *.manifest.json $out/
          '';
        }
      );

      # DAYTXT_PACKAGE_DIR contains only manifest/component pairs; the shell
      # itself is linked into the host. Ship Lab, and include the demo micros
      # in the dev set used by the web site and tests.
      mkPackages =
        name: names:
        pkgs.runCommand name { nativeBuildInputs = [ pkgs.wasm-tools ]; } ''
          mkdir -p $out
          ${lib.concatMapStringsSep "\n" (n: ''
            wasm-tools strip --delete '^[.]debug_' ${daytxt-micros}/${microFile n}.component.wasm -o $out/${microFile n}.component.wasm
            cp ${daytxt-manifests}/${microFile n}.manifest.json $out/
          '') names}
        '';
      daytxt-packages = mkPackages "daytxt-packages" [ "lab" ];
      daytxt-packages-dev = mkPackages "daytxt-packages-dev" microNames;

      # daytxt_web for the browser: the raw cargo wasm module, `wasm-release`,
      # isolated features. wasm-bindgen and the site assembly are the next step.
      webArgs = wasmArgs // {
        pname = "daytxt-web-wasm";
        CARGO_BUILD_TARGET = "wasm32-unknown-unknown";
        CARGO_PROFILE = "wasm-release";
        cargoExtraArgs = "--locked ${isolated} -p daytxt_web --bin daytxt_web";
      };
      daytxt-web-wasm = craneLib.buildPackage (
        webArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly webArgs;
          doInstallCargoArtifacts = false;
          installPhaseCommand = ''
            mkdir -p $out
            cp target/wasm32-unknown-unknown/wasm-release/daytxt_web.wasm $out/
          '';
        }
      );

      # big_node_web for the dedicated browser worker (`sqlite-wasm-rs` compiles
      # SQLite's C amalgamation with freestanding clang).
      nodeWebArgs = wasmArgs // {
        pname = "big-node-web-wasm";
        CARGO_BUILD_TARGET = "wasm32-unknown-unknown";
        CARGO_PROFILE = "wasm-release";
        cargoExtraArgs = "--locked ${isolated} -p big_node_web --bin big_node_web";
        nativeBuildInputs = guestNativeBuildInputs ++ [ pkgs.llvmPackages.clang-unwrapped ];
        CC_wasm32_unknown_unknown = "clang";
        CFLAGS_wasm32_unknown_unknown = "-ffreestanding";
        NIX_HARDENING_ENABLE = "";
      };
      big-node-web-wasm = craneLib.buildPackage (
        nodeWebArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly nodeWebArgs;
          doInstallCargoArtifacts = false;
          installPhaseCommand = ''
            mkdir -p $out
            cp target/wasm32-unknown-unknown/wasm-release/big_node_web.wasm $out/
          '';
        }
      );

      # The node's core cartridge component (`micros_nodule_guest`), built in
      # the wasm guest workspace.
      coreNoduleArgs = wasmArgs // {
        pname = "micros-nodule-guest";
        cargoToml = repoRoot + "/src/wasm_utils_rs/Cargo.toml";
        cargoLock = repoRoot + "/src/wasm_utils_rs/Cargo.lock";
        CARGO_BUILD_TARGET = "wasm32-wasip3";
        CARGO_PROFILE = "release";
        cargoExtraArgs = "--locked --manifest-path src/wasm_utils_rs/Cargo.toml -p micros_nodule_guest";
      };
      micros-nodule-guest = craneLib.buildPackage (
        coreNoduleArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly coreNoduleArgs;
          doInstallCargoArtifacts = false;
          installPhaseCommand = ''
            mkdir -p $out
            cp src/wasm_utils_rs/target/wasm32-wasip3/release/micros_nodule_guest.wasm $out/ || \
              cp target/wasm32-wasip3/release/micros_nodule_guest.wasm $out/
          '';
        }
      );

      # The static site, assembled by x/daytxt-site.ts: the same script
      # x/daytxt-web.ts runs in the dev loop. Only static output; serving it
      # (and its Content-Security-Policy header) is not part of this package.
      daytxt-web =
        let
          siteSrc = lib.fileset.toSource {
            root = repoRoot;
            fileset = lib.fileset.unions [
              (repoRoot + "/Cargo.lock")
              (repoRoot + "/x/daytxt-site.ts")
              (repoRoot + "/src/daytxt_web/public")
              (repoRoot + "/src/clay_dioxus_kit/assets")
              (repoRoot + "/src/micro_shell/assets")
            ];
          };
        in
        pkgs.runCommand "daytxt-web"
          {
            nativeBuildInputs = [
              pkgs.deno
              # Must match the single wasm-bindgen crate in Cargo.lock; the site
              # script asserts it. Same pin as the dev shells.
              pkgs.wasm-bindgen-cli_0_2_128
              pkgs.wasm-tools
              pkgs.b3sum
              pkgs.gzip
            ];
          }
          ''
            export DENO_DIR=$TMPDIR/deno
            deno run --no-config --no-remote --allow-read --allow-write --allow-run \
              ${siteSrc}/x/daytxt-site.ts \
              --wasm ${daytxt-web-wasm}/daytxt_web.wasm \
              --node-wasm ${big-node-web-wasm}/big_node_web.wasm \
              --core-nodule ${micros-nodule-guest}/micros_nodule_guest.wasm \
              --packages ${daytxt-packages-dev} \
              --cargo-lock ${siteSrc}/Cargo.lock \
              --out $out
          '';
    in
    {
      packages = {
        quint = formalTools;
        inherit
          daytxt-micros
          daytxt-manifests
          daytxt-packages
          daytxt-packages-dev
          daytxt-web-wasm
          daytxt-web
          ;
        wit-deps = witDeps;
        cargo-vendor-dir = cargoVendorDir;
      };
    };
}
