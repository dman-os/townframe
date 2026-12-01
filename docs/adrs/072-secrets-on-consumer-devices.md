# ADR 072: Secrets on consumer devices: a hardware-bound wrapping key, wrapped seeds, short cleartext lifetimes

**Status:** Proposed (draft). Held for implementation until the stack rebases on main, because the nodules lane has related PRs landing (its crates depend on `secrets_rs`, see decision 4). Nothing here is built. The open questions are at the end.

**Related:** [ADR 066](066-open-versus-serve-and-identity-above-nodes.md) (open versus serve, per-individual KEKs),
[ADR 067](067-default-privacy-identity-per-drawer.md) (an identity per drawer; its review notes say the KEK claim is untested and that `secrets_rs` "is not designed here". This ADR is that design),
[ADR 064](064-big-hive-architecture-from-runtime2.md) and [ADR 065](065-big-hive-storage-and-the-write-model.md) (what the hive stores).
Source rows: `docs/scratch/prod-readiness-ledger.md` ("Browser story", H16), `docs/scratch/prod-readiness-audit.md` (C49), `docs/scratch/big-hive-remaining-work.md` (C23, C49; C52 and C54 are named in the lane brief and are not in that file on this branch, so their wording here is the brief's, to verify against main).

## Context

Four identity families sign for one individual: keyhive, subduction and iroh all use Ed25519, and big_hive derives the first two from one 32-byte `Seed` (`src/big_hive/facade.rs`). The consumer is a person's phone, laptop or browser tab, not a server. This ADR says where those secrets live, how long they are cleartext, and which code owns each part.

### Today

**At rest.**
- The hive stores no root secret. `Embedder::seed(who)` returns a `Seed` (`Zeroizing<[u8; 32]>`, `Debug` prints `Seed(..)`) and the hive keeps no copy in its database. `Embedder::keks(who)` returns a `KekSource`.
- Keyhive's secret columns (`src/keyhive_sqlite/secret.rs`) are envelope-encrypted: each secret is sealed under a DEK with ChaCha20-Poly1305, and the DEK is wrapped under the embedder's KEK (versioned, so rotation re-wraps with `Session::rewrap_deks`).
- `secrets_rs` (`src/secrets_rs/src/lib.rs`) stores opaque byte secrets in the OS keyring through `keyring-core` with per-OS stores (Secret Service and keyutils on Linux, Keychain on Apple, a Windows store, an Android store), and has `encrypt_blob`/`decrypt_blob`. It is a keyring wrapper: it has no key hierarchy, no rotation and no secret memory types. Its dependents: `big_ndk_testing`, `big_cabinet`, `big_repo`, `big_dispatch`, `big_node`, `big_nodule`, `day_cli`, `daybook_core`.
- Embedders are weaker than the hive: `big_node` keeps its seed in `node.json` (ledger H16), and the browser test host keeps the seed and the KEK in unencrypted OPFS (`big_hive_web/embedder.rs`, documented "not encrypted"; audit C49).

**In memory.**
- A seed and the signing keys derived from it are cleartext while an individual is open or served. Keyhive instances open on demand and close after `Config::idle` (300 s; `src/big_hive/keyhive_driver.rs`, `close_idle`), and the seed is dropped with the instance.
- A serving node holds a `SubductionSigner` (`MemorySigner`, `src/big_hive/facade/net.rs`) for as long as it is served. Nothing evicts it today.
- Keyhive's decryption secrets (prekey secrets, CGKA leaf secrets) live inside keyhive's own structures while the instance is open, and learned document content keys are cached there too.
- The DEKs and KEK are cleartext in the process while a session uses them.

## Threat model

In scope:
- **At-rest theft**: a stolen or imaged disk, a cloud or local backup, a copied app directory.
- **Other apps** on the same device, without root.
- **Leaks through the OS**: swap, core dumps, crash reports.
- **Logs and diagnostics**: tracing output, error reports.

Out of scope: a rooted or jailbroken device, or an attacker with live access to process memory. Short cleartext lifetimes reduce the window and are not a defence against that attacker.

## Decision

### 1. A hardware-bound, non-exportable wrapping key, and no hardware signing

The root of the hierarchy is a **KEK that cannot be exported from the device**. Seeds and DEKs are stored wrapped under it. The hardware never signs: our identities are Ed25519 (keyhive, subduction, iroh) and the Secure Enclave, StrongBox and TPMs offer P-256 (and RSA) only. Ed25519 stays in software, in memory, for as short a time as decision 3 allows.

### 2. Where the KEK lives, per platform

| Platform | Home of the KEK |
|---|---|
| Apple (iOS, macOS) | Keychain item; on devices with it, a Secure Enclave key (P-256, non-exportable) that wraps the KEK via ECIES, because the Enclave cannot hold a symmetric key |
| Android | Android Keystore, StrongBox where present (AES-GCM key, non-exportable) |
| Windows | CNG key in the TPM-backed Platform Crypto Provider where present, else DPAPI |
| Linux | Secret Service; a TPM-sealed key where a TPM exists |
| Browser | A non-extractable `CryptoKey` in IndexedDB, optionally unlocked by a WebAuthn passkey through the PRF extension |

Unlocking is **gated on device authentication** where the platform offers it (biometrics or passcode on Apple and Android, Windows Hello, the passkey in a browser). Where it does not (a headless Linux node), the key is bound to the machine and the user session only, and that is stated, not hidden.

A non-extractable key still lets an attacker with code execution as the user ask the keystore to unwrap. That is the honest limit of the in-scope model: the key cannot be copied off the device, and unwrapping can be gated on a user presence check.

### 3. Short cleartext lifetimes

- Seeds and DEKs are **wrapped at rest** and unwrapped on use.
- Idle **keyhive instances close** (exists, `Config::idle`); the seed and everything the instance holds go with it.
- Idle **serving nodes and their signers are evicted** (C54): a node that serves an individual holds a signer handle, not a key (decision 4), and a closed node boots on demand from the handshake's `audience`, which names the individual a peer is asking for.
- The **C23 context key** (the key used only to sign device additions) is unwrapped only while a device is being added, and zeroized after.

### 4. Hygiene

- Secret bytes live in zeroizing, non-printing types (`Seed` is the pattern; `Kek` already hides its bytes in `Debug`). No secret type implements `Display` or a revealing `Debug`, and none derives `Serialize`.
- The native daemon disables core dumps (`PR_SET_DUMPABLE` or `setrlimit(RLIMIT_CORE, 0)` on Unix) and, where the platform allows, locks secret pages out of swap.
- No secret reaches a log. Spans and errors carry identifiers, never key material.

## The split

**Generic, into `secrets_rs`.**
- A **KEK provider trait** with a backend per platform (decision 2).
- **Envelope helpers** with KEK rotation, taking over what `keyhive_sqlite::secret` does with `Kek`/`KekSource` and `secrets_rs::encrypt_blob` do separately now. One implementation of wrap and unwrap, with versions.
- **Secret memory types** (zeroizing, non-printing).
- **Process hardening** (core dumps, memory locking), behind a trait.
- An **Ed25519 signer seam**: one trait the hive's `Keyring::signer` returns a handle of. In process now (`MemorySigner` behind it); a separate signing process is possible later without touching callers.
- **Rename `secrets_rs` to `secrets_utils_rs`** to match the `*_utils_rs` convention (`sqlite_utils_rs`, `utils_rs`). This is a breaking rename across eight dependents, several in the nodules lane's crates, so it waits for that lane to land and goes in as its own mechanical PR. Per AGENTS.md we break the interface rather than alias it.

**big_hive specific.**
- The `Embedder` contract: `seed()` and `keks()` keep their shape, but the embedder is told, and the docs say, that a returned `Seed` is wrapped at rest and the hive will drop it.
- Which columns are wrapped, and the residency rules (when a seed, DEK or signer may be in memory).
- The serving node holds a **signer handle**, not a key, so evicting it is dropping the handle.

**The embedder's (nodules).**
- Platform keystore integration: choosing and constructing the KEK backend for the host.
- `node.json`: the seed stops being stored in it in the clear; it holds the wrapped seed, or nothing.
- The browser host's use of IndexedDB and the passkey flow.

## No fork change for signing

Both signing seams are already async traits: subduction's `Signer<F: FutureForm>` (`subduction_crypto/src/signer.rs`: `sign`, `verifying_key`) and keyhive's `AsyncSigner<F>` (`keyhive_crypto/src/signer/async_signer.rs`: `try_sign_bytes_async`). A signer that calls a handle, now in process and later out of process, needs no change in `../subduction` or `../keyhive`.

Keyhive's **decryption** secrets cannot leave keyhive's memory without keyhive surgery: they are not behind a signer trait. The mitigation is the idle close (decision 3); changing keyhive to hold them wrapped is a separate, larger decision and is not proposed here.

## Crates

Confirmed from `Cargo.lock` or `~/.cargo/registry/src` unless marked.

- `zeroize` (1.9.1 locked). Confirmed.
- `chacha20poly1305` (0.10.1 locked, already the wrap and seal AEAD). Confirmed. Standard AEAD wrapping, not a custom construction.
- `keyring-core` (1.0.1 locked) and the platform stores `secrets_rs` already names. Confirmed.
- `security-framework` (3.7.0, in the lock and registry) for Apple Keychain and Secure Enclave access. Confirmed present; whether it exposes the Enclave key generation we need: to verify.
- `windows` (0.57.0 and 0.62.2 in the lock) for CNG and DPAPI. Confirmed present; the exact modules and the Platform Crypto Provider flow: to verify.
- `jni` (0.21.1 and 0.22.4 in the lock) for a thin Android Keystore shim, with Java glue for `KeyGenParameterSpec`. Confirmed `jni`; the shim is ours to write.
- `web-sys` (registry has several 0.3.x) for `SubtleCrypto` and `CryptoKey`. Confirmed present; the WebAuthn PRF extension's `web-sys` coverage: to verify.
- `secrecy`: wasm-friendly secret wrapper. Not in the lock or registry cache: to verify. `Seed` and `Kek` are already hand-written zeroizing types and may suffice.
- `aes-kw` (RustCrypto key wrap): not in the lock or registry cache: to verify. `chacha20poly1305` is the fallback and is already used.
- `tss-esapi` (TPM on Linux and Windows): not in the lock or registry cache: to verify, including its C library requirement and wasm and cross-compilation cost.
- Guarded memory (`secrets`, `memsec`, `region`): none in the lock or registry cache: to verify. Native only, behind the hardening trait (decision 4) with a **no-op browser implementation**; never in shared code. This follows "nothing native-only": every touched crate still builds for `wasm32-unknown-unknown`, and the native pieces are backends, not gates on functionality.

## Alternatives considered

- **Keys in an enclave.** Not possible: the enclaves do not do Ed25519, and our identities and their wire formats are Ed25519. Changing curve means changing keyhive, subduction and iroh identity.
- **A separate signing process now.** Stronger isolation, but a second process on a phone and in a browser, with its own lifecycle and IPC. Deferred: the signer seam keeps it possible without a rewrite.
- **App-level passphrase only.** Works everywhere, but weak: a human-chosen secret to protect against offline attack, a prompt on every cold start, and nothing hardware-bound. Acceptable as an additional unlock factor, not as the root.

## Consequences

- At-rest theft of a disk or backup yields wrapped seeds and DEKs and no KEK.
- A device with a keystore but no biometric or passcode gets a weaker guarantee than one with; the doc and the UI must say which tier a device is in.
- Restore to a new device cannot move the KEK. Recovery is by re-admission of a new device (C23's device addition), not by key export. That is a product consequence to confirm.
- The browser gains real at-rest protection only with a passkey; without PRF support it is a non-extractable key in IndexedDB, which stops copying but not same-origin code.
- A closed serving node must boot from a handshake; the first connection after eviction pays the cost of a keystore unwrap and an open.

## Open questions

For the operator:
1. Recovery: is "re-admit a new device" the whole story, or do we want an opt-in exportable recovery secret (paper key)?
2. Do we require device auth to unlock on every idle-eviction boot, or once per app session? This sets how often a person is prompted.
3. Headless Linux nodes (`big_node`): is machine-bound, no user presence an acceptable tier?
4. Idle windows: is 300 s right for keyhive, and what for serving nodes (C54)?

For nodules:
5. Does the rename to `secrets_utils_rs` land before or after your PRs? Which crates of yours are mid-flight?
6. Who owns the per-platform KEK backends, `secrets_utils_rs` or the embedder crates? The proposal is that the trait and portable backends live in `secrets_utils_rs` and Android and Apple glue lives with the embedder.
7. The shape of `node.json` after the seed leaves it, and its migration.
8. The browser leader election (C51): the wrapping key is per origin, so any tab can unwrap; does only the leader worker ask, and how do other tabs reach it?
