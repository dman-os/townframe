# Shared Rust toolchain definitions used by the dev shells (src/nix/devshells.nix)
# and by packaged builds (src/nix/packages.nix). Keeping them in one place means a
# packaged builds compile with the exact rustc the CI shells use.
# Each toolchain is the `minimal` profile plus clippy and rustfmt: the `default` profile adds
# rust-docs (about 0.7 GiB per toolchain), which nothing here reads.
{ pkgs }:
let
  rustVersion = "2026-09-17";
  androidTargets = [
    "armv7-linux-androideabi"
    "aarch64-linux-android"
    "i686-linux-android"
    "x86_64-linux-android"
  ];
in
{
  inherit rustVersion androidTargets;

  # Rust toolchain for CI and packaged builds (wasm32 + native Linux targets)
  rustRust = pkgs.rust-bin.nightly.${rustVersion}.minimal.override {
    extensions = [
      "rust-src"
      "clippy"
      "rustfmt"
      "llvm-tools-preview"
    ];
    targets = [
      "wasm32-unknown-unknown"
      "wasm32-wasip3"
    ]
    ++ (
      if pkgs.stdenv.hostPlatform.isLinux then
        [
          "x86_64-unknown-linux-gnu"
          "aarch64-unknown-linux-gnu"
        ]
      else
        [ ]
    );
  };

  # The Android shells' toolchain (wasm32 + Android targets)
  rustAndroid = pkgs.rust-bin.nightly.${rustVersion}.minimal.override {
    extensions = [
      "rust-src"
      "clippy"
      "rustfmt"
    ];
    targets = [
      "wasm32-unknown-unknown"
      "wasm32-wasip3"
    ]
    ++ androidTargets;
  };
}
