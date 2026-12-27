---
status: rejected
date: 2026-08-22
alias: ADR 004
---

# Relay Usage Metering and Admission Control

**Status:** Rejected (operator, 2026-08-22: "that's barely an ADR, i've rejected it … this is only a vibe document"). ADR 005 was written the same day in its place. This draft was never committed; it was recovered from the session that wrote it on 2026-12-26.

## Context

The relay is a hosted, multi-tenant sync server built on `big_repo` (Subduction +
Sedimentree + Keyhive). It must:

* retain documents on behalf of accounts (sponsorship);
* measure usage per account so tiers ("N documents and M bytes of storage",
  where documents also count toward the byte budget) can be enforced;
* reject abusive behavior — rate floods, ballooning sedimentrees, runaway
  egress — without requiring exact accounting on every write;
* keep the sync hot path network-free: no per-commit round-trip to a billing
  or metering service;
* eventually support federated / vouching-based abuse protection and crypto
  reputation, where access decisions happen at *token mint time* rather than
  at every operation.

We must therefore decide where, in the normal sync path, the relay asks
"who is paying for this?" and "is this operation allowed?", and how those
answers are obtained cheaply and consistently.

### The payer is not the transport peer

Subduction's `authorize_put` receives `requestor` (the transport peer) and
`author` (the cryptographically verified signer). **Neither is the payer.**
The payer is the *sponsor* of the document — an account that asked the relay
to retain it. Payer identity is only knowable through the retention plane
(sponsorship → group parts → accepted sponsorship table), not through the
crypto handshake.

This means metering never happens at `authorize_put` alone. It happens at the
intersection of "this document is sponsored by account X" (retention) and
"this put genuinely added bytes" (storage).

### Existing seams

Subduction already provides a working **Keyhive-based policy** — this is not
a green field:

* `ConnectionPolicy::authorize_connect` — currently validates only that the
  peer ID is a valid Ed25519 public key; fresh peers may connect so that
  contact-card exchange can onboard them.
* `StoragePolicy::authorize_fetch` — requires `Access::Relay` (or public),
  via transitive group membership.
* `StoragePolicy::authorize_put` — requires `Access::Edit` (or public).
  **`requestor` is explicitly ignored today** (open TODO: also check the
  requestor for `Access::Relay`).
* `StoragePolicy::filter_authorized_fetch` — batch filters sedimentree IDs
  for a peer.
* `StoragePolicy::classify_put_rejection` — maps policy errors to the stable
  `SyncPolicyRejectionKind` taxonomy (`DocumentNotFound`, `InsufficientAccess`,
  `InvalidIdentifier`, `Other`).

BigRepo wires this in as `BigRepoPolicy` (via `StoragePowerbox`); the CLI
server wraps it as `CliKeyhivePolicyHandle` with a legacy zero-padded doc-ID
bypass.

**Rate limiting does not exist anywhere.** The closest mechanisms are
transport-level message size caps (`max_message_size`), an in-memory
sedimentree LRU bound, handshake clock-drift tolerance, `NonceCache` (replay
protection), and `PeerCounter` (monotonic message sequencing — explicitly not
a limiter).

---

## Decision

### 1. Three decision planes, three distinct hooks

Access control is layered, and each layer answers a different question at a
different point:

| Plane | Question | Hook | State |
|---|---|---|---|
| **Crypto** | *may this peer touch this document?* | `authorize_connect`, `authorize_fetch`, `authorize_put` | Keyhive (existing) |
| **Abuse** | *may this peer keep doing this, at this rate?* | `authorize_connect` + session stats | relay-local counters |
| **Commercial** | *is this paid for, and is there headroom?* | `authorize_put` / `authorize_fetch` wrappers + storage deltas | cached account/sponsorship state |

The commercial layer is a **policy wrapper** around the existing Keyhive
policy (compose, don't replace): Keyhive crypto → cached commercial checks →
relay-specific rules. Each predicate is independent; rejection kinds stay
stable through `classify_put_rejection`.

### 2. Usage is measured at four points

1. **Sponsorship acceptance** — counts against the document-count meter.
   A document is metered when a sponsorship is *accepted*, not when a group
   grant is attempted.
2. **`save_batch` / `save_commit` / `save_fragment` deltas** — the exact
   byte-accounting seam. `INSERT OR IGNORE` + `rows_affected()` (already used
   by `insert_commit_rows` / `insert_fragment_rows`) yields the genuinely-new
   byte delta. Charge that delta to **every active sponsor** of the document.
   The relay maintains per-sedimentree byte sums so the combined
   doc-count + byte-budget check can be evaluated.
3. **`SyncStats`** — per-session `commits_received/fragments_received/
   commits_sent/fragments_sent` already exist for free. These feed egress /
   ingress meters without touching the hot path.
4. **Blob claims** — blob bytes are metered against the claiming document's
   sponsor (per ADR 001 / 003 representation digests).

Metering is **logical**: bill referenced bytes even when physical storage
deduplicates, so cross-tenant dedup never makes billing unpredictable.

### 3. Commercial admission is async-cached, not per-write

The relay must not call a billing/metering service on the sync path.

* The relay caches sponsorship and account-limit state in a **TTL'd cache**,
  refreshed asynchronously (on sponsorship state changes and on a timer).
* `authorize_put`'s commercial wrapper reads the **cache** — account active?
  document sponsored? slot available? approximate byte headroom?
* Rejection on the hot path is **heuristic**: reject when projected usage is
  at or beyond the limit (e.g. "down to the last MiB"), accept with headroom.
* **Exact accounting happens at flush/rollup time** (a worker, not the request
  path), reconciling the heuristic counters against true deltas.
* The relay may hold *provisional* content briefly (e.g. async validation or
  async merge) — a provisional flag on retention state so GC and accounting
  know it is not yet billed.

### 4. Rate limiting and abuse protection

New, relay-local, and **not billed** — it protects the free tier rather than
metering it:

* `authorize_connect` gains per-peer budgets: sessions per minute, concurrent
  connections. Keyhive membership can refine these (known agent vs unknown).
* Per-session volume is already observable via `SyncStats`; abuse limits on
  verified objects per session and ingress bandwidth are derived from it.
* Sedimentree growth limits (max bytes, max loose commits before
  fragmentation/rollup) are enforced **at storage time**, locally, per tree —
  no metering service involved.

### 5. Payer model for egress

Default: **the sponsor pays egress** for private documents. Public documents
served over HTTP can flip to a per-document flag so the *provider* (or
requester-auth) bears egress cost — e.g. a blog-posting service that requires
account access. The flag lives in sponsorship metadata, not in Keyhive.

### 6. Authn story: pubkeys now, tokens as the seam

For the immediate relay, **authentication is the Keyhive handshake**: peer
IDs and document IDs are Ed25519 public keys, authors are cryptographically
verified, access derives from Keyhive groups. This solves identity for the
current deployment and is not replaced.

The future federated / vouching / crypto-reputation model is **token-based
abuse protection**: every peer carries a token, and access decisions are
made at **token mint time** (by an issuer that vouches for the peer) rather
than at every operation. This is the right shape for abuse protection — but
it is explicitly **not sufficient for metering-based rejections**, because
metering needs per-account state at decision time, not a bearer credential.
Therefore:

* `authorize_connect` is the seam where mint-time tokens plug in later;
* `authorize_put` / `authorize_fetch` / storage-delta accounting remain the
  seams for commercial metering, regardless of the authn mechanism.

The two concerns (abuse at mint time; metering at operation time) are kept in
separate planes so the token model can arrive without disturbing accounting.

### 7. Rejection taxonomy

`SyncPolicyRejectionKind` gains stable kinds for the commercial layer:

```text
QuotaExceeded
DocumentLimitExceeded
RateLimited
```

mapped through `classify_put_rejection` so the sync session reports clean,
per-item policy rejections rather than storage errors aborting the session.

---

## Consequences

### Positive

* **The sync hot path stays network-free and cheap**: admission reads a
  TTL'd in-memory cache; exact accounting is batched and deferred.
* **Crypto, abuse, and commercial concerns are separable seams**, so
  relay-specific policy (automerge schema validation, async merge after
  validation) composes in without touching metering.
* **Metering is exact where it matters** (true storage deltas via
  `rows_affected()`), heuristic only where volume is high (admission).
* **The token/vouching future is a drop-in at `authorize_connect`** without
  disturbing accounting.
* **Logical-byte billing** keeps cross-tenant dedup from leaking or
  distorting charges.

### Costs & Trade-offs

* Commercial admission is eventually consistent: the TTL'd cache can lag the
  metering service, so limits are enforced heuristically, not atomically.
  Acceptable: rejection is at the boundary ("last MiB"), exact settlement
  follows.
* The relay must maintain per-sedimentree byte sums and per-account counters
  locally — added bookkeeping on the storage path.
* `authorize_put`'s commercial wrapper cannot know payload sizes (the policy
  seam receives no item metadata); size-based rejection therefore happens at
  storage time, slightly later than admission.

---

## Deferred Decisions

Separate ADRs will define:

1. **Sponsorship data model** — group parts → accepted sponsorships,
   multi-sponsor charging, revocation semantics.
2. **Granary (the metering service)** — meters, TTL'd limit distribution,
   rollup/settlement worker, ledger shape (designed TigerBeetle-compatible).
3. **Token / vouching / crypto-reputation** — issuer model, mint-time
   decisions, revocation of reputation.
4. **HTTP publishing and gateway egress** — publication projections and how
   the provider-pays egress flag is enforced there.

