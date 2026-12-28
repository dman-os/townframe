//! The hive's sync backend: what `big_automata`'s peer driver runs against, over the hive's
//! database and the hive's sedimentrees.
//!
//! The design keeps `big_automata`'s sync unchanged (part replay, heads comparison, a pull per
//! sedimentree, fetches the driver schedules per replayed item). This module is the hive's half
//! of it: the backend that driver is generic over, and nothing else. There is no new machine
//! here, and **no durable outbox**: `big_automata`'s `PeerDriver` is itself the scheduler of
//! the fetches (see "The notification side"), and the outbox exists for systems that wait on
//! several signals before they can fetch (`big_blobs`), which the hive does not.
//!
//! # What `big_automata` asks of a backend
//!
//! | Trait | Driver | Methods | Meaning |
//! | --- | --- | --- | --- |
//! | `driver::SyncBackend` | `PeerDriver`, one per (peer connection, backend) | `record(ObjJob) -> Settle`, `fetch(ObjJob)` | `record` is short and never waits on bytes: `Done` lets the replay cursor pass the job, `Fetch` asks for `fetch` first. A job's `add`/`remove` parts are a notification that the object changed there, never membership. `fetch` may be long, is cancel-safe and idempotent; **the cursor passes the item only when it returns `Ok`**, and an `Err` holds it and is retried on the driver's backoff (`ObjectJobs` laws 5, 6 and 8). Up to `fetch_cap` fetches run at once, so nothing waits behind one slow fetch. |
//! | `driver::PeerCursors` | the same driver | `read`, `write` | per (peer, backend, part) replay cursors, a small table beside the part store. Implemented by `big_automata_sqlite::SqlitePeerCursors`. |
//! | `driver::BigSyncRpcClient` | the same driver | summaries, buckets, replay session | the transport to the peer. Implemented by `big_automata_rpc`; the tests here call the real responders in process. |
//! | `part_store::{PartStoreWrite, PartStoreRead, PartStoreServe}` and `rev::RevSource` | the responders, the drivers' bucket walks, the group-part worker | | the part store: parts, memberships, payloads, grants. Implemented by `big_automata_sqlite::SqlitePartStore`, in the same database and the same transactions as the hive's sedimentrees, keyhive and Keyline rows. |
//!
//! `SqlitePartStore` is `big_automata`'s own store with `big_automata`'s semantics (the laws in
//! `big_automata::part_store::laws` run against it), so the hive does not implement the
//! part-store side: it opens one on its database (`SqlitePartStore::open`) and writes the tree
//! objects' payloads (the sedimentree store) and memberships (the keyhive driver) through it.
//!
//! # What the hive adds: [`HiveSync`]
//!
//! One [`HiveSync`] per node serving the hive (one per identity, shared by every peer
//! connection of the node). It holds the pull, the registry and the identity, and keeps no
//! state of its own beyond a count of what it rejected: what is in flight is the driver's, and
//! what is done is the cursor's and the sedimentree store's.
//!
//! # What peers replay: the tree object, with sedimentree heads
//!
//! What a part holds, and so what a peer's replay names, is each document's **tree object**
//! (`DocNames::object`), whose payload is the **sedimentree heads** of the tree: the heads of the
//! stored ciphertext's commit graph, written by the sedimentree store in the transaction that
//! changes the tree (`SedimentreeStore::head_payloads`), whoever changed it (a local write, a
//! pull, a fragment). Nothing decrypts to make them, so **any node holding the ciphertext
//! publishes them, a relay included**, and a reader behind a relay learns the document and pulls
//! its tree from it.
//!
//! **The frontier law (executor law 6): a frontier is local, and follows its document's parts
//! there.** The frontier object (`DocNames::frontier`, the automerge heads of a materialized
//! document, `executor::Frontier`) lives in the local-only heads namespace (`HIVE_HEADS`) and is a member of the frontier scope's
//! parts only (`executor::frontier_part`: one per group part its document's object is in, so a
//! local consumer lists frontiers by group part, as the group-part worker has it). The store
//! refuses every remote request naming the namespace, so a peer is never served, replayed or told
//! of one. Automerge heads need a
//! materialized document, which a relay has none of, so a protocol built on them cannot cross
//! one. The frontier is the local signal for local consumers (the Hub's catch-up, a cabinet
//! index following [`BigHive::automerge_heads_part_store`](crate::BigHive::automerge_heads_part_store)).
//!
//! ## The notification side: [`PeerBackend`] (`SyncBackend`)
//!
//! A peer's replay of a part names a tree object, and the driver turns each replayed item into
//! a `record` and, if that answers `Fetch`, a `fetch`:
//!
//! **`record`** (short, no bytes):
//! 1. A removal-only job changes nothing: `Done`.
//! 2. A payload whose heads are not an array of commit ids, or an object key that names no
//!    document ([`Documents::by_object`]), is the peer's malformed input: it is rejected here
//!    (counted by `HiveSync::rejected_payloads`, logged with the peer and object) and settled
//!    `Done` like any other entry, so it never holds the part's cursor.
//! 3. **The head-equality shortcut:** an advert of heads the local tree already holds is `Done`
//!    (old `sync_obj`, `big_repo/backend.rs:121`). Held means stored, by an indexed lookup of
//!    the commits and fragment heads where a reference is not a hold, *and* the history under
//!    the heads stored too ([`Holds`]): a head held over a missing middle is no replay of what we
//!    hold, and a subduction round (a set difference of what each side holds, which never infers
//!    ancestors from a head) is what brings the middle. Applying what is stored is the Hub's
//!    durable catch-up, not part of fetching.
//! 4. Anything else is `Fetch`. **Whether we are a member of the object is not asked.** The
//!    peer replayed the part to us because, by its own Keyline, we may read it, and the pull is
//!    authorized against that same Keyline, so a fetch that succeeds proves the grant and
//!    waiting for our own group-part worker adds nothing. What lands for a document we turn out
//!    never to read is a disk cost: no Document starts on an unreadable one.
//!
//! **`fetch`** (may be long; cancel-safe; idempotent), in this order:
//! 1. **The pull** ([`Pull`]): the hive resolves the object to its document's sedimentree and
//!    pulls the tree from the provider; the pulled commits and fragments are stored by the pull
//!    itself, through subduction's `Storage` over [`SedimentreeStore`](crate::sedimentree),
//!    which minimizes them and bumps the tree's `rev` in its own transaction. Nothing here
//!    copies content: the sedimentree change feed carries the new `rev` to the Document
//!    drivers, which materialize it. **The local-Keyline short-circuit is subduction's own:**
//!    the node's policy ([`KeylinePolicy`]) is asked before the document id or the inventory
//!    is sent, so a pull that our own Keyline is not ready for (it does not yet hold the
//!    provider's standing, the race with our keyhive's pull of the grant) fetches and discloses
//!    nothing. It is *not* a gate of the hive's.
//! 2. **A pull that was not served** is subduction's one answer for our own policy's denial,
//!    the peer's `NotFound` and the peer's `Unauthorized` (the pinned fork does not say which),
//!    classified as old `sync_obj` classified `Unauthorized`
//!    (`big_repo/backend.rs:168-290`): reconcile keyhive with the provider ([`Reconcile`]; E17),
//!    then ask our Keyline of our own standing ([`Documents::entitlement`]).
//!    [`Entitlement::Revoked`] (a delegation to us reached our Keyline and none is live) is a
//!    processed revocation: the refusal is final for this notification, the fetch returns `Ok`
//!    and the provider's next notification of the object brings it back. Anything else is a
//!    [`Refusal`], an `Err`: the item holds its cursor and the driver's backoff retries it, by
//!    which time the race has resolved and the delegation has landed ("good old failure and
//!    backoff"; old `runtime2` failed the task and `big_sync` rescheduled it, which AGENTS.md
//!    calls the big_sync / keyhive racing).
//! 3. A transport error or a timeout is an `Err`, retried on the backoff.
//! 4. **What was advertised must be held.** A pull that served less than the advert named (its
//!    tree lagged its part) is a failed fetch, retried, never a settlement that forgets the heads
//!    exist.
//!
//! **The cursor is the durability.** The part's cursor passes a notification only after its
//! fetch returned `Ok`, so a crash or a restart resumes from the cursor and re-records what was
//! not finished, and the head-equality shortcut skips what was already stored. Nothing is
//! lost and nothing needs a durable want. A fetch that keeps failing holds its item's cursor
//! (and out of the receive window, `ObjectJobs` law 7) until it succeeds or the part's
//! replay supersedes the item. A node that gets what it was told of publishes the same heads
//! itself (the same tree has the same heads), which tells the peer nothing new: a replay of
//! equal heads is a `Done`, so two nodes that publish to each other settle.
//!
//! **Concurrent pulls of one tree** (two peers advertising it, or the same peer's re-stamp
//! while a fetch runs) are safe: subduction's `sync_with_peer` hydrates the tree, sends its own
//! fingerprint summary and ingests what comes back through content-addressed batches, so two
//! calls at worst both receive the same items, and the store's second write of an item it holds
//! changes nothing and moves no `rev`.
//!
//! # Subduction at the pinned fork revision
//!
//! A pull of one sedimentree from one peer is `Subduction::sync_with_peer(&Session, SedimentreeId,
//! subscribe, CallTimeout)`: it sends the tree's fingerprint summary over the session's
//! connection(s), receives the commits and fragments we lack, ingests them through the node's
//! `Storage`, and answers `(succeeded, SyncStats, per-connection errors)`. `succeeded = false`
//! with no errors is no connection of that session, local policy denying disclosure, or the peer
//! answering `NotFound`/`Unauthorized`; the pull is bidirectional (the response lists what the
//! peer wants back, which `sync_with_peer` sends). `full_sync_with_peer` does the same for every
//! known tree and is not what a fetch asks for. A **session** is `(remote PeerId, local
//! PeerId)`: the connection's remote and the principal the handshake authenticated us as, so
//! "pull from peer P" is a pull over the session whose remote is P ([`SubductionPull`] takes a
//! resolver from `PeerKey` to `Session`).
//!
//! Subduction ships its own in-process harness behind `subduction_core`'s `test_utils` feature
//! (`test_utils::{spawn_node, dial, ChannelConn}`, `ChannelTransport::pair`,
//! `TokioSpawn`, `OpenPolicy`); the tests here build their nodes with `SubductionBuilder` over
//! the hive's `SedimentreeStore` as both `Storage` and `MinimizedTreeStore`, and connect them
//! with `ChannelTransport`, so the real subduction pull runs over real SQLite.
//!
//! # Authorization on the wire: [`KeylinePolicy`]
//!
//! The subduction node of a hive is built with a [`KeylinePolicy`] as its storage and connection
//! policy (the tests' `OpenPolicy` serves any tree to anyone; production must not). A peer may
//! fetch a document's tree, or push into it, only while its **current** Keyline standing over the
//! document is at least `Relay` (`subduction_keyhive`'s own thresholds), asked of the hive's
//! committed Keyline (`effective_power`, so a revocation takes effect on the next request). The
//! peer is the connection's handshake-authenticated remote key read as a Keyline identifier,
//! which is the principal of that side of the session. `subduction_keyhive::SubductionKeyhive`
//! is the same rule over a whole `Keyhive` and assumes a tree's bytes are its document's id; the
//! hive's `Keyhive` is owned by the keyhive driver and its trees are named by [`Directory`], so
//! the policy asks Keyline directly. A refused pull is visible to the puller: subduction answers
//! it as "not served" (no tree, no connection error), which [`SubductionPull`] turns into a
//! [`NotServed`] error, never an empty success; subduction does not say whether the peer refused
//! or does not hold the tree, and our own policy withholding the request looks the same: which
//! of them it was is what the fetch's classification of a refusal (see "The notification side")
//! decides, by our Keyline's state.
//!
//! # Not here
//!
//! The Hub (which sessions exist, when to open a `PeerDriver`) and the registry that
//! implements [`Documents`] are other lanes'. A content job (an object-route event with no
//! part) is a fetch of the tree like a part member's, with the same heads-equality shortcut and
//! refusal kinds: the hive opens an object route for each document interest (`facade/content.rs`,
//! "Routes").

mod backend;
pub use backend::Documents;
pub use backend::Entitlement;
pub use backend::HiveSync;
pub use backend::PeerBackend;
pub use backend::Reconcile;
pub use backend::Refusal;
pub use backend::SyncDocFailure;
pub use backend::heads_of;

mod policy;
pub use policy::KeylinePolicy;
pub(crate) use policy::serves;

mod pull;
pub use pull::Holds;
pub use pull::NoConnection;
pub use pull::NotServed;
pub use pull::Pull;
pub use pull::SubductionPull;
pub use pull::SyncRefusal;

pub(crate) mod selection;
#[cfg(test)]
mod tests;

mod timeout;
pub use timeout::Timer;
