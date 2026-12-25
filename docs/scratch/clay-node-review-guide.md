# Crate review guide: `clay_node` (Node ↔ Clay bridge)

Status: active (review companion for `stack/fp-21-bridge-clay-node-micro-hosting`)
Owner: nodules / PR marshal
Updated: 2026-12-25
Scope: security/authority boundary and module layout of `src/clay_node/` (~3.5k code + ~4.0k tests).

## 1. Role in the architecture

`clay_node` is the composition root connecting a Clay host (native GUI or browser web page) to a `big_node`:

- **Native (`NodeComposition`):** holds an in-process `big_node` booted via `day_node` (`stack/fp-20`).
- **Browser / remote (`RemoteComposition`):** talks to an **operator XRPC port** and a separate **guest-origin XRPC port** (`MessagePort` in the web worker).
- **Shared core (`CartridgeCatalog`):** loads enabled cartridge micros, watches `micros.awaitHandles`, refines missing authority, grants newly created drawers at `Admin`, and injects live `drawers` / `docs` handles into each micro's `MicroEgress`.

## 2. Security & authority invariants to check first

1. **Operator vs guest port separation:** untrusted guest micros must reach the node only through the guest-origin egress with per-cartridge minted capabilities, never through the operator hand (`daytxt_core` trusted panels use the operator port).
2. **Per-drawer consent:** verify how `clay_node` binds each cartridge micro's live handles and denies access to drawers the operator has not granted (see the steward/consent tests in `clay_node`).
3. **Service-pair installation without implicit grants:** installing a verified cartridge/service pair (e.g. `forges_nodule` or `micro_intxt`) must not automatically grant its requested capabilities before operator consent.
4. **Live handle rotation & revocation:** when drawer access is granted or revoked, `micros.awaitHandles` updates the mounted micro's handles without leaking stale capabilities.

## 3. Related bridge PRs in the stack

Read these three together to see the complete Node ↔ Clay seam:
- `stack/fp-09` (`big_node_core` / `big_dispatch_core`) & `stack/fp-11` (`big_node_web` operator + guest `MessagePort` worker)
- `stack/fp-20` (`day_node` shared native boot extracted from `day_cli/context.rs`)
- `stack/fp-21` (`clay_node` — this guide)
