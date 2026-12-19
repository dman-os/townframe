# The wash CLI, pinned to the release CI installs (v2.6.1) and taken from the wasmCloud
# release assets, content-addressed by hash. It fetches the gitignored `wit/deps` of every
# crate with a `wkg.toml`/`wkg.lock` (`x/wit-fetch.ts`, and the `wit-deps` derivation of
# ./wit-deps.nix for sandboxed builds), so the dev shell and the sandbox resolve the same locks
# with the same binary.
{ pkgs }:
let
  release = "v2.6.1";
  assets = {
    x86_64-linux = {
      name = "wash-x86_64-unknown-linux-musl";
      hash = "sha256-CuNI0aSTQIXt9WTF0nIxABr+ffKdetdqlTtCgGCxmZU=";
    };
    aarch64-linux = {
      name = "wash-aarch64-unknown-linux-musl";
      hash = "sha256-2pWmbyRanSQIDg8t4KJgq87QkqLbu2JoNKTloeTv+5I=";
    };
    x86_64-darwin = {
      name = "wash-x86_64-apple-darwin";
      hash = "sha256-NCgH6VEpo0JspV/0PltyJVunI6upIC3EUkVRfPUBMnU=";
    };
    aarch64-darwin = {
      name = "wash-aarch64-apple-darwin";
      hash = "sha256-tyiP0W9P37MtG4Hhs4IRDG6l2jQkA5QmL3cSmUt0mS8=";
    };
  };
  inherit (pkgs.stdenv.hostPlatform) system;
  asset =
    assets.${system}
      or (throw "no pinned wash asset for system ${system}; add one to src/nix/wash.nix");
  binary = pkgs.fetchurl {
    url = "https://github.com/wasmCloud/wasmCloud/releases/download/${release}/${asset.name}";
    inherit (asset) hash;
  };
in
pkgs.runCommand "wash-${release}" { } ''
  install -Dm755 ${binary} $out/bin/wash
''
