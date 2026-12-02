# Fixed-output derivation that materialises `wit/deps/` for every crate that has a
# `wkg.toml`/`wkg.lock`, mirroring `x/wit-fetch.ts` (minus its post-fetch doc-fence
# patch, which only matters for doctests the package build does not run).
#
# `wit/deps` is gitignored, so a flake source never contains it; without this FOD a
# sandboxed build cannot resolve `wit_bindgen::generate!` imports (wasi:*, wasmcloud:*).
# The wash binary is ./wash.nix (pinned to the version CI installs); the whole output is
# content-addressed by `outputHash`, so network access inside the builder is safe.
#
# Refresh procedure when a wkg.lock or local .wit changes: set `outputHash` to
# `lib.fakeHash`, `nix build .#wit-deps`, and copy the "got" hash back.
{ pkgs }:
let
  inherit (pkgs) lib;
  repoRoot = ../..;
  # the same pinned binary the dev shell carries
  wash = import ./wash.nix { inherit pkgs; };
  # Input tree: every wkg manifest/lock plus every .wit file. Local override
  # targets (../foo/wit) resolve because the whole src/ tree is mirrored. Any
  # locally present wit/deps is irrelevant: the fetch runs with --clean, so the
  # output is always a fresh resolution of the locks (matching the hash below).
  witFetchInputs = lib.fileset.toSource {
    root = repoRoot;
    fileset = lib.fileset.fileFilter (
      file: file.name == "wkg.toml" || file.name == "wkg.lock" || file.hasExt "wit"
    ) (repoRoot + "/src");
  };
in
pkgs.runCommand "townframe-wit-deps"
  {
    outputHashMode = "recursive";
    outputHashAlgo = "sha256";
    outputHash = "sha256-flu0pXRn6Q6/IuB5nP/+lPAniE15ZKTimi75RIVfx6E=";
  }
  ''
    export HOME="$TMPDIR"
    export WKG_CONFIG_FILE=${repoRoot + "/.config/wkg.toml"}
    # The sandbox has no /etc/ssl; wash's reqwest client reads SSL_CERT_FILE
    # (verified: pointing it at an unloadable file reproduces the panic).
    export SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt
    WASH=${wash}/bin/wash

    cp -r ${witFetchInputs} tree
    chmod -R u+w tree
    cd tree
    for dir in $(find . \( -name wkg.toml -o -name wkg.lock \) -print | xargs -n1 dirname | sort -u); do
      (cd "$dir" && "$WASH" wit fetch --clean)
    done
    cd ..

    mkdir -p "$out"
    for deps in $(find tree -type d -path '*/wit/deps' | sort); do
      rel=''${deps#tree/}
      mkdir -p "$out/$(dirname "$rel")"
      cp -r "$deps" "$out/$rel"
    done
  ''
