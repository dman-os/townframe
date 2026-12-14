#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
clay=${CLAY_CHECKOUT:-/mnt/n1p3/repos/townframe-claytxt}
port_rev=4807c01fd
dioxus_rev=49e05de24022388ee0e36802edf59897dbe41db3
mkdir -p .rust-build/src dist
# Read the committed port without incorporating dirty files from the Clay checkout.
git -C "$clay" archive "$port_rev" src/pierre_diffs src/pierre_diffs_dioxus | tar -x -C .rust-build
cp rust.rs .rust-build/src/lib.rs
if [ ! -f .rust-build/Cargo.lock ]; then
  git -C "$clay" show "$port_rev:Cargo.lock" > .rust-build/Cargo.lock
fi
cat > .rust-build/Cargo.toml <<EOF
[package]
name = "pierre-mvp"
version = "0.1.0"
edition = "2024"

[workspace]
members = ["src/pierre_diffs", "src/pierre_diffs_dioxus"]

[workspace.package]
version = "0.1.0"
edition = "2024"
rust-version = "1.95"

[workspace.dependencies]
pierre_diffs = { path = "src/pierre_diffs" }
serde = { version = "1", features = ["rc"] }
serde_json = "1"

[workspace.lints]

[lib]
crate-type = ["cdylib"]

[dependencies]
pierre_diffs_dioxus = { path = "src/pierre_diffs_dioxus" }
dioxus = { git = "https://github.com/dman-os/dioxus", rev = "$dioxus_rev", default-features = false, features = ["macro", "signals", "hooks", "html"] }
dioxus-web = { git = "https://github.com/dman-os/dioxus", rev = "$dioxus_rev", default-features = false, features = ["mounted"] }
wasm-bindgen = "=0.2.128"
web-sys = { version = "0.3", features = ["Window", "Performance"] }
gloo-timers = { version = "0.3", features = ["futures"] }
EOF
# These crates are imported as libraries; their tests require the full Clay workspace.
for crate in pierre_diffs pierre_diffs_dioxus; do
  sed -i '/^\[dev-dependencies\]/,/^\[/ { /^\[dev-dependencies\]/d; /^\[/!d; }' ".rust-build/src/$crate/Cargo.toml"
done
unset CARGO_TARGET_DIR RUSTC_WRAPPER
(cd .rust-build && cargo build --release --target wasm32-unknown-unknown --lib)
wasm-bindgen .rust-build/target/wasm32-unknown-unknown/release/pierre_mvp.wasm --target web --out-dir dist --out-name rust
