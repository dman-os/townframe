//! The hive's sync backend: what `big_automata`'s two drivers run against, over the hive's
//! database and the hive's sedimentrees.
//!
//! The design keeps `big_automata`'s sync unchanged (part replay, heads comparison, a pull per
//! sedimentree and a durable outbox). This module is the hive's half of it: the
//! backends those drivers are generic over, and nothing else. There is no new machine here.
//!
//! # What `big_automata` asks of a backend
//!
//! | Trait | Driver | Methods | Meaning |
//! | --- | --- | --- | --- |
//! | `driver::SyncBackend` | `PeerDriver`, one per (peer connection, backend) | `record(ObjJob) -> Settle`, `fetch(ObjJob)` | `record` is short and never waits on bytes: `Done` lets the replay cursor pass the job, `Fetch` asks for `fetch` first. A job's `add`/`remove` parts are a notification that the object changed there, never membership. |
//! | `driver::PeerCursors` | the same driver | `read`, `write` | per (peer, backend, part) replay cursors, a small table beside the part store. Implemented by `big_automata_sqlite::SqlitePeerCursors`. |
//! | `driver::BigSyncRpcClient` | the same driver | summaries, buckets, replay session | the transport to the peer. Implemented by `big_automata_iroh`; the tests here call the real responders in process. |
//! | `durable_outbox::OutboxBackend` | `OutboxHandle`, one per hive | `fetch(&Job) -> Fetched`, `land(obj, version) -> bool` | `fetch` makes the want's content durable and may be long, cancel-safe (the future is dropped) and idempotent; an `Err` is a network error and the outbox tries the next provider and backs off, `Fetched::Refused` is the provider's final answer. `land` deletes the want row if it still holds the fetched version, in a transaction the backend begins; `refuse` drops a refusing provider from the row. |
//! | `okv::OkvStore` | `OutboxHandle`, `WantsTable` | rev-stamped rows in the caller's transaction | the wants table. Implemented by `big_automata_sqlite::SqliteOkv`. |
//! | `part_store::{PartStoreWrite, PartStoreRead, PartStoreServe}` and `rev::RevSource` | the responders, the drivers' bucket walks, the group-part worker | | the part store: parts, memberships, payloads, grants. Implemented by `big_automata_sqlite::SqlitePartStore`, in the same database and the same transactions as the hive's sedimentrees, keyhive and Keyline rows. |
//!
//! `SqlitePartStore` is `big_automata`'s own store with `big_automata`'s semantics (the laws in
//! `big_automata::part_store::laws` run against it), so the hive does not implement the
//! part-store side: it opens one on its database (`SqlitePartStore::open`) and writes the tree
//! objects' payloads (the sedimentree store) and memberships (the keyhive driver) through it. A
//! [`SqlitePartTx`] is one SQLite write
//! transaction that also carries okv batches, which is what lets a recorded fetch want commit
//! with the rows beside it.
//!
//! # What the hive adds: [`HiveSync`]
//!
//! One [`HiveSync`] per node serving the hive (one per identity, each with a wants table of its
//! own, shared by every peer connection of the node). It owns the wants table (an okv table of
//! the hive's database) and is both backends.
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
//! document, `executor::Frontier`) is a member of the frontier scope's parts only
//! (`executor::frontier_part`: one per group part its document's object is in, so a local
//! consumer lists frontiers by group part, as the group-part worker has it), and nobody is
//! granted those parts, so a peer is never served, replayed or told of one. Automerge heads need a
//! materialized document, which a relay has none of, so a protocol built on them cannot cross
//! one. The frontier is the local signal for local consumers (the Hub's catch-up, a cabinet
//! index following [`BigHive::frontier_part_store`](crate::BigHive::frontier_part_store)).
//!
//! ## The notification side: [`PeerBackend`] (`SyncBackend`)
//!
//! A peer's replay of a part names a tree object. `record` decides, in one transaction:
//!
//! 1. A removal-only job changes nothing: `Done`.
//! 2. A payload whose heads are not an array of strings, or an object key that names no
//!    document ([`Documents::by_object`]), is the peer's malformed input: it is rejected here
//!    (counted by `HiveSync::rejected_payloads`, logged with the peer and object) and settled
//!    `Done` like any other entry, so it never holds the part's cursor.
//! 3. **Every other notification is a want**, recorded into the wants table
//!    (`WantsTable::record`, law 1: in the same transaction as the admission), keyed by the
//!    tree object, advertised by the peer, with the identity [`identity_of`] the payload's
//!    heads. `Done`. **Whether we are a member of the object is not asked.** The peer replayed
//!    the part to us because, by its own Keyline, we may read it (`big_automata`'s replay
//!    admission), and the pull is authorized against that same Keyline, so a fetch that
//!    succeeds proves the grant and waiting for our own group-part worker adds nothing. What
//!    lands for a document we turn out never to read is a disk cost (see the ledger on
//!    collecting it): no Document starts on an unreadable one. A notification is never held,
//!    so a revocation or a membership that moves between the replay and the fetch costs
//!    nothing here.
//!
//! `fetch` of the `SyncBackend` is never reached: `record` always settles.
//!
//! ## The content side: [`HiveSync`] (`OutboxBackend`)
//!
//! The outbox follows the wants table, picks a connected provider and calls `fetch(job)`. The
//! hive resolves the job's tree object to its document's sedimentree and **pulls the tree
//! from the provider** ([`Pull`]); the pulled commits and fragments are stored by the pull
//! itself, through subduction's `Storage` over [`SedimentreeStore`](crate::sedimentree), which
//! minimizes them and bumps the tree's `rev` in its own transaction. Nothing here copies
//! content: the sedimentree change feed carries the new `rev` to the Document drivers, which
//! materialize it. The fetch answers `Fetched::Durable` (the content and the want are in the
//! same database but not the same transaction, since subduction writes the tree), and the
//! outbox then calls `land`, a transaction that deletes the want row if it still holds the
//! version fetched. A crash between the two is one idempotent re-pull.
//!
//! **A pull the provider does not serve is its final answer** (`big_automata` outbox law 16).
//! A revocation may land between its replay and our fetch, and the pull then comes back
//! [`NotServed`]. That is not a network error: the fetch answers `Fetched::Refused`, nothing
//! is retried and no backoff starts, the next connected provider of the want goes at once, and
//! the provider is dropped from the want in a transaction of its own (`OutboxBackend::refuse`),
//! which withdraws the want when it was the last. The provider's next notification of the
//! object brings it back.
//!
//! A want's identity is the advertised tree's heads, so newer heads from the same peer are a new
//! version: it cancels a pull that may have started before the heads existed, and the next pull
//! gets them. Heads of another peer do not replace a want others advertised: heads are not a
//! content identity (a peer that is behind, or one that was revoked and cannot serve us, has
//! other heads than the one that holds everything), so the advert joins the want. The want's
//! identity records the heads **per provider** (`peer=heads;peer=heads`), its providers are
//! everyone who advertised, and what a fetch must leave held is the union over the providers
//! present. A peer's newer advert replaces its own heads only, so a writer's superseded heads
//! do not pile up, and a provider dropped by a refusal (law 16) takes its heads out of the
//! identity (`OutboxBackend::refuse` rewrites it, a new version), so heads only the refused
//! provider had cannot keep the want from landing from the others. Replacing the providers
//! instead would leave the want with one that cannot serve, and the one that can is never asked
//! again. A provider that is merely offline keeps its heads in the want: it lands when that
//! provider is back or is refused. A node that gets what it was told of publishes the same heads itself (the same
//! tree has the same heads), which tells the peer nothing new: a replay of equal heads is a
//! no-op pull, so two nodes that publish to each other settle.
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
//! known tree and is not what a want asks for. A **session** is `(remote PeerId, local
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
//! or does not hold the tree, and our own policy withholding the request looks the same. The
//! outbox retries it on its backoff, so a want served once membership arrives succeeds then.
//!
//! # Not here
//!
//! The Hub (which sessions exist, which peers are connected to the outbox, when to open a
//! `PeerDriver`), the group-part worker that calls [`HiveSync::release_in`], and the registry
//! that implements [`Documents`] are other lanes'. Content jobs (object-route events with no
//! parts) are not served: the hive opens no object routes yet.
//!
//! [`SqlitePartTx`]: big_automata_sqlite::SqlitePartTx

mod backend;
mod policy;
mod pull;
#[cfg(test)]
mod tests;
mod timeout;

pub use backend::Documents;
pub use backend::HiveSync;
pub use backend::NowMs;
pub use backend::PeerBackend;
pub use backend::identity_of;
pub use policy::KeylinePolicy;
pub(crate) use policy::serves;
pub use pull::NotServed;
pub use pull::Pull;
pub use pull::Holds;
pub use pull::SubductionPull;
pub use timeout::Timer;
