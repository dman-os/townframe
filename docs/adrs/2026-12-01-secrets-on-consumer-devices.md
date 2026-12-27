---
status: proposed
date: 2026-12-01
alias: ADR 072
related: [open-versus-serve-and-identity-above-nodes, default-privacy-identity-per-drawer, recovery-principals, relay-sponsorship-retention-admission, big-hive-architecture-from-runtime2, big-hive-storage-and-the-write-model]
---

# Secrets on consumer devices: a hardware-bound wrapping key, wrapped seeds, short cleartext lifetimes

**Status:** Proposed (draft). Held for implementation until the stack rebases on main, because the nodules lane has related PRs landing (its crates depend on `secrets_rs`, see decision 4). Nothing here is built. The open questions are at the end.

**Related:** [ADR 066](2026-11-28-open-versus-serve-and-identity-above-nodes.md) (open versus serve, per-individual KEKs),
[ADR 067](2026-11-28-default-privacy-identity-per-drawer.md) (an identity per drawer; its review notes say the KEK claim is untested and that `secrets_rs` "is not designed here". This ADR is that design),
[ADR 006](2026-08-23-recovery-principals.md) (recovery principals) and [ADR 005](2026-08-23-relay-sponsorship-retention-admission.md) (the account document, §1; relay sponsorship),
[ADR 064](2026-11-28-big-hive-architecture-from-runtime2.md) and [ADR 065](2026-11-28-big-hive-storage-and-the-write-model.md) (what the hive stores).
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

Unlocking is **gated on device authentication** where the platform offers it (biometrics or passcode on Apple and Android, Windows Hello, the passkey in a browser).

**Headless Linux** (`big_node`, no user to present): the KEK is backed by **systemd credentials** (`systemd-creds`), optionally TPM-bound, so the credential decrypts only on this machine (and, if sealed to the TPM, only on this machine's TPM state). The nodes lane has systemd secret support landing on main (`stack/node-65-systemd-creds`, in stack #408). This ADR references it and does not design around it: the KEK provider trait gets a systemd-credentials backend whose shape follows whatever that lane lands. There is no user-presence check on this tier, and the docs say so.

A non-extractable key still lets an attacker with code execution as the user ask the keystore to unwrap. That is the honest limit of the in-scope model: the key cannot be copied off the device, and unwrapping can be gated on a user presence check.

### 3. Short cleartext lifetimes

- Seeds and DEKs are **wrapped at rest** and unwrapped on use.
- Idle **keyhive instances close** (exists, `Config::idle`); the seed and everything the instance holds go with it. The current 300 s default is too long for this purpose and is not kept as a decision: the window is **set from measurement**, see "Idle windows" below.
- Idle **serving nodes and their signers are evicted** (C54): a node that serves an individual holds a signer handle, not a key (decision 4), and a closed node boots on demand from the handshake's `audience`, which names the individual a peer is asking for.
- The **C23 context key** (the key used only to sign device additions) is unwrapped only while a device is being added, and zeroized after.

### 4. Hygiene

- Secret bytes live in zeroizing, non-printing types (`Seed` is the pattern; `Kek` already hides its bytes in `Debug`). No secret type implements `Display` or a revealing `Debug`, and none derives `Serialize`.
- The native daemon disables core dumps (`PR_SET_DUMPABLE` or `setrlimit(RLIMIT_CORE, 0)` on Unix) and, where the platform allows, locks secret pages out of swap.
- No secret reaches a log. Spans and errors carry identifiers, never key material.

### 5. A recovery keyring for total loss

The recovery principal of [ADR 006](2026-08-23-recovery-principals.md) is the spirit to keep, per the operator: a separate individual created **outside the app**, holding Admin on the authority surfaces only (the groups and account document of [ADR 005](2026-08-23-relay-sponsorship-retention-admission.md) §1), never authoring content, one per relay, used through a throwaway recovery boot (ADR 006 §4). Those ADRs are old and their details are not binding here.

What changes is the count. With an identity per context ([ADR 067](2026-11-28-default-privacy-identity-per-drawer.md), C23), one recovery secret no longer recovers one identity: there are N context keys and one person. The design is a **recovery keyring**:

- It holds **every context key** (the C23 context individuals' seeds) and is readable by **one recovery principal** (a single outside-the-app secret) plus our device individuals.
- The **recovery principal's secret is held outside the app** (paper, a passkey, or a hardware token), per ADR 006 §5: total compromise of the app does not give it up, and the app holds at most its public side or a hint.
- The keyring is an **ordinary keyhive document**, stored and synced like any other. It is shared with the **recovery principal as a member, alongside our device individuals**. The recovery principal is itself a keyhive individual (ADR 006 §1), so after total loss, restoring it from its paper key, passkey or hardware secret is enough to decrypt the keyring through normal keyhive. An earlier draft said the keyring could not be a keyhive document because no device would remain to read it; that overlooked that the recovery principal is a reader that survives outside every device.
- **Why that is safe.** The recovery principal's membership is what makes the document recoverable, and ADR 006 already bounds that principal: it is created outside the app, holds Admin on authority surfaces only, never authors content, and is used only in a throwaway recovery boot. Its secret never lives in the app's store (ADR 006 §5), so reading the keyring requires exactly the thing total app compromise does not yield. Making it a member adds no new key type and no second encryption path: keyhive's own access control and CGKA rotation apply (revoking a device re-keys the document).
- **To a relay it is one more encrypted document under sponsorship, indistinguishable from any other.** Nothing may mark it as a keyring: no type marker, no distinctive name or id scheme, no special sponsorship class. Size padding is considered, since a keyring's length grows with the number of contexts and a distinctive size would single it out; the padding policy is open (question 9).
- Recovery is then: restore the recovery principal from its outside-the-app secret, fetch the keyring document from a relay, decrypt it through keyhive, boot a throwaway recovery hive with the context keys it needs (ADR 006 §3 and §4), admit a new device individual into each context, and go dormant again. The recovery principal is used only for this, then returns to dormant.

Keeping the keyring current is a write made wherever a context is created; padding, staleness and who may write it are open (question 9).

#### Comparison with Matrix

From the lead's memory, **to verify against the Matrix spec** before anyone relies on the details:

- **Cross-signing:** a master key, a self-signing key that signs your own devices, and a user-signing key that signs other users.
- **Secure Secret Storage and Sharing (4S):** secrets stored as ciphertext in the server's account data, under a secret storage key derived from a recovery passphrase or a printed recovery key.
- **Device verification** (emoji or QR) plus **gossip** of secrets between devices.
- **Server-side key backup.**

Our mapping: the **context key** corresponds to the self-signing key (it signs device additions only, C23); the **recovery keyring** corresponds to 4S (ciphertext held by the server, opened by a key kept outside the app); **adding a device you still have** corresponds to verification plus gossip (an existing device admits the new one and shares what it needs, with no recovery key involved). We have no counterpart to the user-signing key, and no master key above the context keys: contexts are deliberately unlinkable (ADR 067), where Matrix cross-signing links all of an account's devices under one master identity. That difference is also the source of open question 10 (which is about what sponsorship reveals).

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

## Idle windows

The fixed 300 s is replaced by "set from measurement". The window trades the cost of re-opening against the time a seed is cleartext, so it is set from the cost of:
- opening and closing a keyhive instance (a keystore unwrap, loading the individual's state, closing it), and
- booting and stopping a serving node (C55, **to be measured**).

Until those numbers exist this ADR proposes no value. The measurement lands with the implementation and the chosen windows go in the module docs.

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
3. Headless Linux nodes (`big_node`): is a systemd-credentials KEK with no user presence an acceptable tier?
4. Idle windows are set from measurement (C55): who runs it, and on which devices (a low-end phone matters most)?

For nodules:
5. Does the rename to `secrets_utils_rs` land before or after your PRs? Which crates of yours are mid-flight?
6. Who owns the per-platform KEK backends, `secrets_utils_rs` or the embedder crates? The proposal is that the trait and portable backends live in `secrets_utils_rs` and Android and Apple glue lives with the embedder.
7. The shape of `node.json` after the seed leaves it, and its migration.
8. The browser leader election (C51): the wrapping key is per origin, so any tab can unwrap; does only the leader worker ask, and how do other tabs reach it?
9. The keyring document's hygiene: the size padding policy so it is indistinguishable from other documents, how a stale keyring is detected, and which devices may write it.
10. **What sponsorship reveals.** With the keyring indistinguishable from any document, the question is no longer the keyring but the metadata around it. ADR 005's sponsorship needs a redesign to be metadata-safe: who sponsors what, and which account documents link contexts, are visible to the relay and, if not served from our home relay, to the rest of the Keyline graph. That is ledger **C56** and out of scope here; ADR 072's scope is secrets. Whether the keyring should also be one per relay, mirroring ADR 006's per-relay recovery principals, is left to C56's outcome.
