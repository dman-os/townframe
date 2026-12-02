# mbx (mr-boxington), taken from its release assets instead of built from source: upstream
# publishes static binaries for every tag and no binary cache, so a source build would compile
# mbx on every machine and every pin bump. Pinned by tag and hash, content-addressed.
#
# The layout matches upstream's own package: `bin/mbx`, and `libexec/mbx/cargo`, the Cargo shim
# the dev shell puts first on PATH. The shim only marks the process as the Cargo shim (and where
# it lives, which mbx uses to find the real Cargo further down PATH) and runs mbx.
#
# Every worktree on a machine must run the same mbx version (its shim and cache agent refuse to
# talk across versions). On a machine with a system install at /opt/mbx/current the dev shell
# uses that one instead of this, so every worktree shares one mbx whatever it pins.
{ pkgs }:
let
  version = "1.31.0";
  assets = {
    x86_64-linux = {
      name = "mbx-x86_64-unknown-linux-musl.tar.gz";
      hash = "sha256-suL4mcHCwairKWu5KdVK5c3wvtDbwQboEdwPB2G4f2Y=";
    };
    aarch64-linux = {
      name = "mbx-aarch64-unknown-linux-musl.tar.gz";
      hash = "sha256-3EjIMMjy4GWactSHAkRXtciFWse1l0JEUV/a49KeIGw=";
    };
    aarch64-darwin = {
      name = "mbx-aarch64-apple-darwin.tar.gz";
      hash = "sha256-6P0/fc/zKEcM4WHK2S1kNS6lDDP/Y96r4xioJqPcaU0=";
    };
  };
  inherit (pkgs.stdenv.hostPlatform) system;
  asset =
    assets.${system}
      or (throw "no pinned mbx release asset for system ${system}; add one to src/nix/mbx.nix");
  tarball = pkgs.fetchurl {
    url = "https://github.com/jdx/mr-boxington/releases/download/v${version}/${asset.name}";
    inherit (asset) hash;
  };
in
pkgs.runCommand "mbx-${version}" { } ''
  mkdir -p $out/bin $out/libexec/mbx
  tar -xzf ${tarball} -C $out/bin mbx
  chmod 755 $out/bin/mbx
  cat > $out/libexec/mbx/cargo <<EOF
  #!${pkgs.runtimeShell} -e
  export MBX_CARGO_SHIM_MODE='1'
  export MBX_CARGO_SHIM_PATH='$out/libexec/mbx/cargo'
  exec "$out/bin/mbx" "\$@"
  EOF
  chmod 755 $out/libexec/mbx/cargo
''
