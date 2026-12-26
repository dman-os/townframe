# The wash CLI, a pinned wasmCloud release asset, content-addressed by hash. `x/wit-fetch.ts` runs
# it to refresh the checked-in WIT packages of `src/wit_deps`.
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
