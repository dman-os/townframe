# The browser host: how pages talk to a webnode

Status: draft (nodules lane, 2026-12-02). Builds on ADR 039 (browser runtime: a leader-elected dedicated worker, SQLite
on OPFS, `n0_future`), ADR 068 (cross-node RPC is the service protocol), ADR 049 (local actors and capabilities),
ADR 072 / C52 (browser secrets), ADR 073 (drawers). What ADR 039 already decides is not repeated here.

## Already decided (ADR 039, built in `big_hive_web`)

- The node runs in a **dedicated worker**; each tab's worker contends for a Web Lock and the holder runs the node and
  owns OPFS. Other tabs reach it over BroadcastChannel or a MessagePort. When the leader's tab closes, the lock passes.
- A service worker cannot host the node (idle termination, no OPFS sync handles).
- SQLite is `sqlite-wasm-rs` linked into the node's wasm; the worker takes the lock before installing the OPFS pool.
- `big_hive_web` speaks a small JSON request protocol for its smoke; "the hive facade replaces it later".

## 1. The page-node protocol is the service protocol

Pages, other tabs and the node's own micros call the node with the **same service protocol** native clients use over a
socket or iroh (ADR 068): typed method requests (`method_core::methods!`), capabilities in the request, byte bodies as
streams. In the browser the transport is a **MessagePort**:

- A `MessagePortTransport` beside the existing service client transports (`service_client_*`): one request = one
  message with an id; responses and streamed body chunks come back tagged with that id; body chunks travel as
  transferable `ArrayBuffer`s (no copy). Cancellation is a message that drops the request on the node side.
- The node side registers a MessagePort listener that feeds the same router the XRPC and iroh listeners feed
  (`service_utils_rs` router), so services do not know which transport a call came from. Requests from a page carry
  `CallOrigin::Local` with the page's actor, like a local socket client.
- Follower tabs: their worker is not the leader, so it relays MessagePort traffic to the leader over a port it gets by
  BroadcastChannel handshake (the leader answers "here is a port"). A leader change re-runs the handshake; in-flight
  calls fail with a typed "leader changed" error and the client retries idempotent ones (commands carry `CommandId`).
- This replaces `big_hive_web`'s JSON smoke protocol, and it removes the need for a separate browser API surface: what a
  native app can call, a page can call.

## 2. Who a page is: local actors and capabilities

- A page (an app surface: daytxt's micros host, a web app) is a **local actor** of the node (ADR 049): it gets a
  capability minted for it, scoped to what it may touch (drawers, docs, blobs, methods), exactly as a native GUI host
  does. Same-origin pages of our own app are trusted to receive the operator's root capability only through an explicit
  bootstrap (the app's own shell), never by default.
- Third-party pages (other origins embedding or talking to the node) are out of scope for v1: the node's MessagePort is
  same-origin by construction. Cross-origin access, when wanted, goes through the relay as a remote peer, with the
  normal peer authority.
- Capabilities do not outlive the worker (handles die at restart, ADR 037 §4-5); a page re-acquires them on reconnect.

## 3. Secrets in the browser (C52, in progress)

- At rest: the node individual's seed and the keyhive key-encryption key are wrapped by a non-extractable WebCrypto key
  held in IndexedDB (C52 lane: `secret_utils_rs` KEK provider + `big_hive_web` embedder). OPFS never holds cleartext
  secrets.
- Admin acts that need a realm proxy group's key: web nodes keep no keyring; they unlock a realm key from the relay for
  one act (keyring design, deferred) or are read/edit-only.
- Passkey (WebAuthn PRF) unlocking of the KEK is later.

## 4. Boot and laziness

- Boot opens the hive and declares parts lazily: only realms (drawers) the page asks for are hydrated; nothing scans
  every drawer at boot (ADR 073 listing worker, webnode boot-speed item). Nodules start lazily (wcmp executor, in
  progress), compiling a component on first request, never at boot.
- The relay connection (iroh on the web, automata's) opens after the hive is ready; the page can work offline against
  OPFS and sync when the relay is reachable.

## 5. Decisions (settled 2026-12-02; were open questions)

1. Byte bodies: one chunk per message with a one-chunk ack window (built in #468). Transferable streams are not used.
2. Leader handoff mid-write: a plan is one SQLite transaction on the leader; if the leader tab closes before commit, the
   transaction never commits. Clients see a typed "leader changed" error and retry idempotent commands by `CommandId`;
   nothing is half-applied.
3. Root capability bootstrap, v1: our own same-origin app shell runs first-run setup, which creates the node identity
   locally (node setup is DID- and keyring-agnostic) and hands the shell the root capability over the MessagePort.
   Passkey (WebAuthn PRF) unlock and keyring-backed bootstrap come later.
4. One node per origin (operator, 2026-12-02): apps on one origin share it, scoped by per-page capabilities.
5. Requests from pages carry `Origin::Page` (#468), set only by the port listener and never serialized.
