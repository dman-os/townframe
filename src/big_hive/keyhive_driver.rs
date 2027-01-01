//! The Keyhive boundary driver: the loop that owns the [Keyhive boundary](crate::keyhive_boundary)
//! machines (one per individual of ours) and the keyhive instances (one per individual too), and
//! runs the machines' commands against them and the hive's one SQLite database.
//!
//! The machine decides when keyhive may be called; this loop is what calls it. It follows the
//! skeleton every driver in [`big_automata::kit::calls`] shares: one loop owns the machine, the
//! embedder spawns the loop future, calls are futures in a pool of one concrete type, the clock
//! is injected, and a store failure is a trap, not a retry.
//!
//! [`Handle`] is the [`Cipher`] the Document and Write coordinator drivers call; nothing else of
//! keyhive reaches them. Every call gets a fresh call id from the loop, and the answer is routed back to
//! the call's own oneshot by that id alone, so who asked does not matter to it.
//!
//! # Several individuals
//!
//! A hive acts as several individuals (keyhive's word for a key-holding agent) over one database.
//! They share everything public (the Keyline certificates and the prekey and CGKA operations) and
//! nothing secret: each has its own keyhive instance and its own scope of [`keyhive_sqlite`]'s
//! secret tables, sealed under key-encryption keys of its own that the embedder gives
//! ([`Individuals`]), and each has its own boundary machine, which keeps every rule of the
//! machine's laws for that individual's documents, calls and locked operations. A document the
//! machines know by a number is a *view*: a keyhive document as one individual reads and writes
//! it ([`Handle::name_doc`]).
//!
//! What spans the machines is the loop's, and is four things:
//!
//! - **One writer.** A locked operation of any machine starts only with no keyhive call of any
//!   machine out, and while one waits or runs no other machine issues a command, so there is
//!   one exclusive lock over all of them, as there is one database writer.
//! - **One Keyline store.** The instances are siblings
//!   ([`Keyhive::open_sibling`](keyhive_core::keyhive::Keyhive::open_sibling)): they share the
//!   Keyline store, its insert lock and its record of what CGKA operations cite. A rollback leaves
//!   that record wrong, so a locked operation that fails reopens *every* instance, and every
//!   machine that had one is told ([`KeyhiveBoundary::instance_lost`]).
//! - **Coherence.** The instances do not share CGKA graphs, so what one's locked operation did to
//!   a document reaches another's loaded copy only when it is evicted there: the loop does so for
//!   the views of the other individuals of every document the operation moved, and the next use
//!   loads it from the rows (a preparation made on the old state is stale at its commit, as after
//!   another process's change). It goes by the documents' names, and a locked operation can load a
//!   document that has none yet: no machine is told of that copy and no eviction reaches it. So a
//!   document is evicted, when it is named, from every instance that holds it already
//!   (`Driver::hold_name`).
//! - **Content keys are shared for use.** The secret tables are per individual, but the local
//!   individuals are perfectly connected for content: a decryption that finds no key in
//!   `who`'s own instance and store, and a write whose predecessors only a sibling has read,
//!   use a key a sibling holds (`Hive::sibling_keys`). Automatic and internal, no API; allowed
//!   only if `who` itself has `Read` standing over the document in the committed Keyline
//!   (revocations counted), and the key is then kept under `who`'s own scope. Signatures,
//!   actors and sessions stay `who`'s own.
//! - **Liveness across individuals.** Events that committed through one machine are in the one
//!   store every instance reads, but only that machine queued them for its own sessions. The
//!   loop hands them on ([`Command::Told`], [`KeyhiveBoundary::told_by_sibling`]) to every other
//!   machine, so a sibling that is some peer's only path runs its round too; Keyline's
//!   eligibility check (the peer's and the serving individual's standing) still decides what
//!   each sends.
//!
//! An instance is opened when it is first asked for and closed when its machine has been
//! [quiescent](KeyhiveBoundary::is_quiescent) for [`Config::idle`]; nothing is closed that has a
//! call, a preparation or a locked operation out.
//!
//! # What it owns
//!
//! - The keyhive instances, opened over [`keyhive_sqlite`]'s store and [`keyline_sqlite`]'s
//!   Keyline, both on the hive's one database. Dropping one and opening it again is always safe:
//!   [`Keyhive::open`](keyhive_core::keyhive::Keyhive::open) loads only the individual and its
//!   waiting events, and documents load when the machine hydrates them.
//! - The preparations an encryption made and a commit has not settled: the keyhive objects that
//!   [`apply`](keyhive_core::keyhive::Keyhive::apply_prepared_encryption) will consume.
//! - The names the machine knows documents and events by (small integers) and what they stand
//!   for. [`Handle::name_doc`] gives the loop a document's keyhive identity before it is
//!   asked for; an event is named when it commits, with the resource it concerns.
//!
//! # The commands
//!
//! | command | what the loop does |
//! |---|---|
//! | `Hydrate`, `Decrypt`, `EpochKey`, `Encrypt`, `ApplyEncrypt`, `Serve` | the keyhive call, under the shared lock |
//! | `DropEncrypt`, `Evict` | forget a preparation, or a document's keyhive state; no answer |
//! | `AcquireLock` | take the exclusive lock |
//! | `Begin` | open the write transaction and route keyhive's stores into it |
//! | `Run` | run the operation (a membership change, an ingest, a peer's contact card, or a refill alone), write what it reports |
//! | `Commit`, `Rollback`, `Reopen` | end the transaction; open a new instance |
//! | `ReleaseLock` | release the exclusive lock |
//! | `Eligible` | ask Keyline which of a session's events its principal may see |
//! | `Notify`, `Encrypted`, `Decrypted`, `EpochKeyed`, `Served`, `Reply` | answer the caller or the hub; no call |
//! | `Trap` | end the loop, reporting the cause |
//!
//! # The shared lock and the exclusive lock
//!
//! The machine promises that no keyhive call runs during a locked operation and that a locked
//! operation starts only with no keyhive call in flight. The loop does not wait on a lock to make
//! that so; it checks it. A keyhive call counts itself while it runs, `AcquireLock` panics if the
//! count is not zero, and a keyhive call that starts while the lock is held panics. A broken
//! promise is a bug in the machine, and it is better to crash than to run keyhive under a
//! transaction that can roll back.
//!
//! # The locked path's transaction
//!
//! Keyhive writes to its Keyline as a side effect of a membership change or an ingest
//! (certificates, then the reads that follow), and reads its store while it does (hydrating the
//! documents the change affects). Those calls cannot be told which transaction to use. So
//! the instance is given *routed* handles ([`SqliteKeyline::routed`](keyline_sqlite::SqliteKeyline::routed),
//! [`SqliteKeyhiveStore::routed`](keyhive_sqlite::SqliteKeyhiveStore::routed)) on one
//! [`SharedTx`](sqlite_rs::SharedTx):
//!
//! 1. `Begin` opens the write transaction into the slot. From then on every call the instance
//!    makes to its stores runs inside it: certificates keyhive inserts are written into it, and
//!    every read sees them. The loop's other handles to the same stores are not routed, so what
//!    they read (an eligibility question, an epoch) is committed state only.
//! 2. `Run` runs the operation. Then, with the transaction taken out of the slot and handed to
//!    the part store, it writes what keyhive reported (below) through the same transaction. The
//!    certificates are already in it.
//! 3. `Commit` commits. `Rollback` rolls back, which erases the certificates too, and `Reopen`
//!    replaces the instance, whose memory changed during the call.
//!
//! What `Run` writes besides the certificates:
//!
//! - the key pairs the identity holds that the store does not (a refill's prekey secrets, the leaf
//!   key of a rotation), found by comparing with what the store held at the last commit;
//! - the CGKA operations keyhive issued (reported to its listener) and the ones handed in by an
//!   ingest that applied, and the prekey operations the same way;
//! - the waiting events: those that are new since the last commit are put, those that applied
//!   or can never apply are dropped.
//!
//! It writes **no** group-part membership. The certificates it commits are the Keyline sequence
//! the group-part worker walks ([`crate::group_parts`]): the worker reads the certificates the
//! commit added by `seq`, and judges the documents they may have moved from the Keyline as
//! committed, in transactions of its own. So membership follows a commit a moment after it, never
//! inside it, and nothing here asks who may read a document before and after a change. The loop
//! only reports which named documents' readers moved ([`Notice::EpochMoved`]); the embedder's
//! [`Partitions`] name the access feed, the one part the driver still writes.
//!
//! # Encryption
//!
//! A batch of changes is encrypted in order, as one preparation. Each change is encrypted with
//! the caller's [`Plain::head`] as its content reference and [`Plain::parents`] as its
//! predecessors; the caller owns that choice (it is the sedimentree commit's id and causal
//! parents), and the driver does not look inside the bytes. A parent that is the head of an
//! earlier change of the batch takes its key from that preparation, which keyhive's prepare is
//! given for it (`earlier`); the rotation of an earlier change is accounted for, so the batch
//! applies in order. The machine carries a request as opaque bytes, so each [`Plain`] travels in
//! them ([`codec::encode_plain`]).
//!
//! The answer carries the ciphertext and the document's key epoch at that moment, read from
//! `kh_doc_epoch` under the shared lock; the commit executor compares it with the store's. What
//! the commit also carries for the encryption (the content key, a rotation, the CGKA operations
//! the preparation issued first, and the PCS update hash its blob is indexed by) the keyhive call
//! reports with the preparation, and the loop keeps it by the preparation's token until it
//! attaches it to the answer ([`Prepared::rows`](crate::cipher::Prepared)). The machine never
//! sees it: its answer is the ciphertext and the epoch, and this join is the loop's.
//!
//! **The durability law.** Everything needed to open a landed commit is durable in the transaction
//! of the commit itself: those rows hold the content key, the rotation's CGKA operation and the leaf
//! secret (`KeyhiveRows::key_pairs`) the operation was made with, whether or not the preparation is
//! ever applied. Keyhive's memory takes the rotation in at the apply only, so memory can be behind
//! the rows (an apply refused after a locked operation ran, a commit whose outcome was lost and was
//! dropped), and the one recovery is to read the document again from the rows: `Hive::evict`, then
//! keyhive's `hydrate`, which for an evicted document reads the stored leaf secrets (a secret the
//! store gained and this instance did not generate or import) and replays the stored operations,
//! which derives the root secret of every landed write. The machine decides when (law 14 of the
//! [boundary](crate::keyhive_boundary)); this driver supplies what a reload reads. The other
//! members learn the rotation from the same rows: a keyhive round serves the store's operations,
//! and the machine tells the sessions about them (an apply that was refused and a dropped preparation
//! included).
//!
//! # Decryption
//!
//! **What old big_repo did.** It decrypted with keyhive's causal decrypt
//! (`try_causal_decrypt_content`, `runtime2/native.rs`): an entrypoint was opened under the key
//! the CGKA group derives, and the walk followed the ancestors its envelope lists, each with its
//! key, over a store of the document's ciphertexts, remembering every key it read. The doc worker
//! visited descendants first for that reason (`doc_worker.rs`), so content written in an epoch the
//! reader could not derive (concurrently with its grant) opened through a later write that named
//! it. **What big_hive did first** was open each item on its own under the CGKA key, and so left
//! such content closed for good, parked on a key that never arrives with every keyhive event
//! delivered. **What it does now:** [`Cipher::decrypt`] takes a batch and the machine takes one
//! payload, so a batch is one decrypt call ([`codec::encode_batch`]), and
//! [`Hive::decrypt`](hive::Hive::decrypt) opens it causally: every item under the CGKA key, then
//! keyhive's walk (`try_causal_decrypt_from_keys`) from the ancestors the opened items list that
//! are still closed, over the batch. The machine is unchanged: a decryption is still one call
//! that holds the shared lock while out, and its payload and answer are opaque to it (the model's
//! decryption slot and its conformance do not see what is inside). The cost is that a large first
//! read holds the shared lock for the whole batch, where it used to be released between items.
//! A key that has not arrived is
//! [`Opened::NoKey`] (keyhive's `KeyNotFound`), which is how a document parks; the machine's
//! answer carries the plaintext, so the loop tags what it hands the machine
//! ([`codec::encode_decrypted`]) to let that distinction through. Ciphertext keyhive rejects for
//! any other reason is [`Refused`](crate::cipher::Refused), and a store error is a trap. A fragment
//! is opened by the same call (it is encrypted under its head's key), and its plaintext is the
//! automerge bundle.
//!
//! The machine hydrates the document first if it is not loaded. A key that keyhive had to derive
//! (content from before we could read, which arrived inside a later commit's envelope) is kept in
//! the store as it is read, because a later write can name that content as a predecessor only if
//! its key is there.
//!
//! **Descendants read in an earlier batch.** The walk's store is the batch, which is what the
//! Document has not yet been given (a closed item is read again on every read until it opens). A
//! descendant delivered before its ancestor reached the store has been read already and is not
//! in the batch. Old big_repo reached it because its causal walk read the whole stored ciphertext
//! set, and kept the descendant pending until the ancestor's ciphertext arrived. Here the keys an
//! opened item lists for content we hold no key of, and no batch holds, are remembered in the
//! instance ([`Inst`](hive::Inst)`::listed`) and open that content when it arrives. The index by
//! PCS update (`SedimentreeStore::blobs_under`) is not the lookup this needs: it finds ciphertexts
//! by the epoch they were made under, not the descendants that list a reference, and the tree
//! stores only its minimized form (a fragment covers its loose commits), so a descendant is not
//! always there to find. The cost is one read of the key cache per listed reference outside the
//! batch (a parent already read has its key and is skipped), and an in-memory entry per reference
//! still to arrive. The memory is lost with the instance, which is harmless: a restart reads the
//! document's whole tree, so a batch holds descendant and ancestor both.
//!
//! **A learned key opens its content on its own.** Once a key found through a descendant has
//! opened content, it is kept in `kh_learned_key` (`keyhive_sqlite`), and a later decryption of
//! that content alone opens from it, a reload included. It is a table of its own, not the cached
//! content keys: those also hold the key of content we wrote, and opening from them would make a
//! write readable before its rotation is applied (the durability law above, law 9 of
//! [`Cipher`]). A key goes in the learned table only after it opened the content it is kept for,
//! so nothing we wrote is in it.
//!
//! # Serving a peer's round
//!
//! [`Handle::serve`] takes a [`ServeRequest`], one variant per read of `subduction_keyhive`'s `KeyhiveAccess`
//! (the events an agent is sent, whether an agent is known, the counts, our signature, our contact
//! card), and answers the [`Served`] variant that names it. The reads are `KeyhiveAccess`'s own over the
//! one keyhive instance, so what a round receives is what the protocol would have read itself, and
//! they come from the store's rows through keyhive's lazy hydrate: a serve loads no document, which
//! is what lets the machine run it without hydrating and without tracking what it loaded. (The one
//! read the trait makes by loading is `is_known_agent`, which loads the id as a document too; here
//! a document is known by Keyline's subjects, which cover every one the store holds, and only the
//! individual is loaded.) A refusal is keyhive unable to sign; the archive reads are not served
//! (see the machine's `serve` module).
//!
//! # Founding
//!
//! [`Handle::found_document`] and [`Handle::found_group`] are locked operations like a membership
//! change: keyhive generates the document (or group) with its coparents as admins beside us,
//! adds the initial members, and what it reports (root edges, the CGKA group's operations)
//! commits in the one transaction. The readers' part membership is not in it: the group-part
//! worker ([`crate::group_parts`]) derives it from the certificates the commit wrote. Nothing of
//! it exists unless that commit landed. The document is named to the driver ([`Handle::name_doc`]'s effect) by the
//! operation itself: the new document joins the names the run reports against (that it is loaded,
//! that its epoch and readers moved, so the hub hears of it in [`Notice::EpochMoved`]) and the
//! name is kept when the commit lands, before the caller is answered, so there is no window where
//! the document exists and its epoch moves go unreported.
//!
//! With a reserved signing key the document's identity is the key's verifying key, which keyhive
//! derives it from (`generate_doc_with_reserved_signer`): the caller knows the identity before the
//! call and a retry after a crash finds the document an earlier attempt committed (it answers
//! [`Founded::Document`] with `created` false, and changes nothing). A caller that derives the key
//! from its own command id therefore needs no reservation to settle after a crash: the founding
//! is idempotent and atomic by itself. A restart forgets the names, and the same call restores
//! the name without making anything.
//!
//! The hive's own name for the document is made in the same transaction. The caller picks the
//! [`DocId`] (the facade reserves it in memory, see its directory) and the run writes the
//! `hive_document` row under that id beside the keyhive rows, so a founding that does not commit
//! leaves no registered name, and one that does leaves the row the restart loads.
//!
//! The founder's initial content heads are a placeholder (`[0; 32]`): no content exists yet, and
//! they only seed the watermark revocations record, which the embedder moves as it sets the real
//! heads (a document founded with content gets its real ones, below).
//!
//! # Founding with content
//!
//! [`Handle::found_document`] can take the document's first history ([`Genesis`]), and then the
//! document either does not exist or exists with all of it: the history joins the founding's
//! transaction. Nothing may be encrypted for a document before it exists, and the document exists
//! for no one before this transaction commits, so the history is encrypted inside the run that
//! founds it, under the exclusive lock, not by the shared-lock path:
//!
//! 1. `ops::apply` founds the document in the instance (it is loaded there).
//! 2. The run prepares the whole history as ONE batch (`Hive::prepare`, the code of every other
//!    encryption): each change is prepared with the earlier ones handed to keyhive, so a change's
//!    predecessors are earlier items of the batch and their keys are taken from there. That is
//!    also why importing a history needs no key of any earlier document: the envelope of a
//!    descendant carries its predecessors' keys, and the whole history is re-encrypted as one
//!    chain under the epoch the document has at its founding. Every change's key is then a
//!    product of this batch and no stored key is named. The batch is applied at once (a failure
//!    reopens the instance, which forgets it).
//! 3. After the rows its readers' parts and its name make, the run hands the ciphertexts to the
//!    [`Founder`], which seals them into the sedimentree's signed commits and fragments and writes
//!    them, the tree's heads and the first frontier into the same transaction through the
//!    executor's own writer (`Executor::write_into`). The frontier is written against revision 0
//!    and the document's epoch is validated by no one (nobody could have encrypted under it).
//!    The content keys, a rotation's CGKA operation and leaf secret, and the revocation
//!    watermark's content heads are written with it.
//! 4. The transaction commits, and only then the founder moves the stores' observers (the tree's
//!    change feed and caches), so the Hub hears of the document's tree as of any other commit.
//!
//! The first history is held by the loop beside the operation, by the name the document is
//! founded under, and not inside the operation's payload: the boundary machine does not look
//! inside a founding, and a history is large and already in memory. A founding that finds its
//! document made takes no history (an earlier attempt's is what it holds). Every commit is
//! signed by the individual that founds, which holds `Admin`, so the Document's author check
//! (it judges the signature of the commit, never the automerge actor inside it) lets an imported
//! history by any actors materialize.
//!
//! **A founding in a plan.** The same run can also carry the writes of a plan
//! ([`Attached::writes`], [`Cipher::commit_plan`](crate::cipher::Cipher::commit_plan)): documents
//! of other views, already encrypted by the shared path and already held by the caller, whose
//! commits, fragments, trees and frontiers the founder writes into the founding's transaction
//! after the founding's own rows. The founding and the plan are one commit. Lock order is the
//! keyhive lock first (the run), then the plan's documents (held since before they prepared).
//! Founding a document moves no other document's epoch, so those encryptions stay good; the run
//! still checks each write's epoch inside the transaction, as any commit does, and a document
//! that moved stops everything: the run is refused (rolled back, instances reopened) and the
//! caller learns which document ([`PlanStop::Stale`]) to encrypt it again. A plan whose
//! founding finds its document made takes none of this: it is refused, because that founding was
//! an earlier attempt's whole plan.
//!
//! **A membership batch in a plan.** [`LockedOp::Batch`](crate::keyhive_boundary::LockedOp::Batch)
//! carries a plan's keyhive steps ([`codec::Batch`]: groups to found, the document the plan
//! founds, grants and revocations) and runs them in one locked run, in one transaction with the
//! plan's documents. The run founds the groups, founds the document, then applies every
//! membership change as ONE keyhive batch (`Keyhive::apply_membership_batch`: every change is
//! checked and signed first, then all are inserted and reconciled once), so the readers of every
//! document the instance holds are compared once for the whole batch, not once per change.
//! Then, still under the exclusive lock, it encrypts the plan's documents
//! ([`Hive::seal_plan`](hive::Hive)) under the epochs the batch produced and writes them as it
//! writes a founding's plan. They cannot be encrypted by the shared path beforehand: the batch
//! moves the epoch of every document it touches, so such an encryption would be stale at every
//! commit. A step keyhive refuses, or a document the batch left the author unable to write,
//! refuses the run: it rolls back and the instances reopen, as for any refusal
//! ([`PlanStop::Membership`], [`PlanStop::Denied`]). The batch's attachment (the plan's changes
//! and rows) waits in the order its individual's lane queues operations in, since it has no
//! document to be named by.
//!
//! # Telling peers
//!
//! [`Command::Notify`] becomes a [`Notice`] on the hub's channel. Which events a session may be
//! told is decided from Keyline alone, at the time the machine asks: an event is eligible when the
//! session's principal has standing over the resource the event concerns (the document of a CGKA
//! operation, the subject of a delegation or of the delegation a revocation revokes). Prekey
//! operations concern no resource and are never notified; they travel by the hub's keyhive
//! round. An event is named for the machine when it commits, and the names are kept for
//! [`Config::event_memory`] events, so a session that is asked about an event older than that is
//! not told of it.
//!
//! # Telling the hub of epoch moves
//!
//! A locked operation that commits sends [`Notice::EpochMoved`] with the named documents it moved.
//! A document moved when the run inserted one of its CGKA operations (its epoch, which a trigger
//! on the insert bumps, differs from the transaction's before the insert: an operation already held
//! does not count) or when the principals that may read it changed (Keyline asked who may read it
//! before and after the run, which only decides this notice; the group-part worker derives
//! membership from the committed certificates on its own). The list is sent after the commit lands and never after a rollback, so what
//! the hub reads in answer is committed state. The writer's own rotation is committed by the
//! executor with the plan and is not reported here. A document must be named
//! ([`Handle::name_doc`]) to be listed; one keyhive learns of before is not, and the hub reads its
//! readability when it starts it. Naming is a request the loop answers once it holds the name, and a
//! locked operation takes the names when its run is issued, so a name that arrives while one is
//! running is held until its commit (or rollback) lands and is answered after the commit's notice.
//! A caller that names a document and then reads committed state has therefore missed no move: a
//! commit that lands later was run knowing the name, and one that landed earlier is in what it reads.
//!
//! # Limits
//!
//! - A membership change names a person or group and a resource, and the driver hydrates both
//!   before the call.
//! - The loop reports the named documents that keyhive holds loaded after an operation as
//!   hydrated, so the machine can evict them. A document keyhive holds only as an unjoined group
//!   is not reported, and the machine hydrates it again, which does nothing.
//! - The group-part rows are the worker's, not the loop's ([`crate::group_parts`]): they follow
//!   the Keyline and the trees this node holds, so a document needs no naming for its membership,
//!   and a reader to learn it has moved waits on `BigHive::group_parts_ready`.
//!
//! # Errors
//!
//! Contention is the SQLite driver's: a surviving `SQLITE_BUSY` panics here. A keyhive refusal
//! is `Refused`: an encryption it refuses is answered as failed, a locked operation it refuses
//! is rolled back, which `Handle::membership` and `Handle::ingest` report as [`MembershipError::Refused`].
//! Every other store error is `StoreFailed`, which the machine answers with a
//! trap: the loop ends with [`Exit::Trapped`], whatever transaction it held is dropped (which rolls
//! it back and frees the writer), and the supervisor panics on it, which brings the process down.
//! A trap is never answered to a [`Cipher`] call: the call stays pending until the hive is torn
//! down and its future is dropped, and [`Cipher::settle`] to a loop that has ended does nothing.
//! A locked operation waiting at the end of the loop gets [`MembershipError::Draining`]: the
//! loop is gone, and a caller cannot tell a shutdown from a fault that is about to panic the
//! hive, nor needs to.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::error::Error;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_automata::kit::Clock;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use future_form::Sendable;
use futures::FutureExt as _;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::symmetric_key::SymmetricKey;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::SqliteDb;

use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Sealed;
use crate::coordinator::DocId;
use crate::document::CallId;
use crate::document::Instant;
use crate::document::Outcome;
use crate::executor::Executed;
use crate::executor::Rows;
use crate::keyhive_boundary::Command;
use crate::keyhive_boundary::Ended;
use crate::keyhive_boundary::EventId;
use crate::keyhive_boundary::KeyhiveBoundary;
use crate::keyhive_boundary::LockedOp;
use crate::keyhive_boundary::Prepared;
use crate::keyhive_boundary::Refused;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;
use crate::keyhive_boundary::Step;
use crate::translate::Genesis;

mod access;
pub use access::Access;
pub use access::AccessError;
pub use access::Closed;
pub use access::Sessions;

mod codec;
pub(crate) use codec::BatchStep;
pub use codec::EpochId;
pub use codec::EpochKey;
pub use codec::Founded;
pub use codec::Founding;
pub use codec::GroupRef;
pub use codec::Membership;
pub use codec::Principal;
pub use codec::Resource;
pub use codec::Roots;

mod hive;
pub use hive::Attached;
pub use hive::Embedding;
use hive::Fail;
pub use hive::Founder;
use hive::Held;
use hive::Hive;
#[cfg(test)]
pub(crate) use hive::INSTANCES_CLOSED;
#[cfg(test)]
pub(crate) use hive::INSTANCES_OPENED;
pub use hive::Individuals;
pub use hive::KeyUnavailable;
#[cfg(test)]
pub(crate) use hive::LOCK_HOLDS;
#[cfg(test)]
pub(crate) use hive::PREPARE_RESTARTS;
pub use hive::Partitions;
use hive::Ran;
pub use hive::Written;
pub(crate) use hive::closure::WELCOME_MAX_EVENTS;
#[cfg(test)]
pub(crate) use hive::closure::establishes_doc;
#[cfg(test)]
pub(crate) use hive::closure::establishes_root;
pub(crate) use hive::closure::filter_doc_events;
pub(crate) use hive::closure::is_root_edge_of;

mod siblings;
use siblings::Siblings;

#[cfg(test)]
pub(crate) mod tests;

mod wire;
pub use wire::KeyhiveChanged;
pub use wire::KeyhiveNotifyClient;
pub use wire::KeyhiveNotifyError;
pub use wire::KeyhiveProtocol;
pub use wire::forward;

/// The content reference of a hive: the hash of an automerge change.
pub type Ref = [u8; 32];

#[derive(Debug, Clone)]
pub struct Config {
    pub boundary: crate::keyhive_boundary::Config,
    /// How many committed events the loop can still be asked to judge eligibility of. Past it
    /// the oldest are forgotten; a session asked about one is not told.
    pub event_memory: usize,
    /// How long an individual's keyhive instance stays open with nothing to do before it is
    /// closed (it opens again, from the rows, when it is next asked for). Nothing is closed that
    /// has a call, a preparation or a locked operation out.
    ///
    /// The default is 30 s. Closing frees little (an open instance holds about 60 KB, and closing
    /// frees only about 7 KB of it; the rest is shared state), and a reopen costs the next call
    /// about 7 ms and a dozen statements, whatever the closure's size (the census in
    /// `tests/costs.rs`). So a long idle buys nothing, and the floor is only the longest pause inside
    /// a burst of work, which 30 s comfortably covers.
    pub idle: Duration,
    /// Where the loop reports its inputs, commands and outcomes ([`crate::observe`]).
    pub observer: crate::Observer,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            boundary: crate::keyhive_boundary::Config::default(),
            event_memory: 4096,
            idle: Duration::from_secs(30),
            observer: crate::Observer::default(),
        }
    }
}

/// Why a membership or founding operation did not commit.
///
/// A store fault is not an answer a caller can act on: it ends the driver with [`Exit::Trapped`]
/// and the hive panics on it, so it never arrives here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MembershipError {
    /// Keyhive refused it (it is not allowed, or names something unknown). Nothing changed.
    #[error("keyhive refused the operation")]
    Refused,
    /// The driver ended before it answered, because the hive is ending. Whether the operation
    /// landed is for the next start to find out.
    #[error("the hive is draining")]
    Draining,
    /// A welcome proof carried something besides the establishment of the group it was handed in
    /// for (see [`Handle::welcome`]), or was too large. Nothing changed.
    #[error("the proof is not only the establishment of its group")]
    NotAProof,
}

/// What a locked operation answers its caller with once its transaction committed: what a
/// founding made, and what the writes it carried reported ([`Attached::writes`]).
pub(crate) struct Committed {
    /// What the founding made: its document or group, or the documents of a batch in order.
    founded: Vec<Founded>,
    /// The groups a plan's batch founded, by the position of the step that founded each.
    groups: BTreeMap<usize, GroupId>,
    executed: Option<Executed>,
}

/// Why a locked operation did not commit, as the loop reports it.
pub(crate) enum Stopped {
    Refused,
    /// The caller's rows ([`crate::executor::Rows`]) refused: nothing was stored.
    RowsAborted,
    /// A document of the operation's writes had its key epoch moved since it was encrypted.
    Stale(DocId),
    /// Keyhive refused the step of a membership batch at this position.
    Membership(usize),
    /// Keyhive refused the founding at this position among the documents a plan founds.
    Founding(usize),
    /// Keyhive would not encrypt the plan's change of this document.
    Denied(DocId),
    /// The acting individual's keys were not usable (see [`Fail::Keys`]).
    Keys,
}

/// Why a locked operation did not answer, as its caller sees it.
enum LockedError {
    Refused,
    RowsAborted,
    Stale(DocId),
    Membership(usize),
    Founding(usize),
    Denied(DocId),
    Keys,
    Draining,
}

/// Why [`Cipher::commit_plan`] did not commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanStop {
    /// The run was refused for a reason of the acting individual's keys, not of any step or
    /// document of the plan: its keys could not be had, or its signer refused to sign the prekey
    /// refill. Nothing changed.
    KeysUnavailable,
    /// The caller's rows refused ([`crate::executor::Rows`]). Nothing changed.
    RowsAborted,
    /// Keyhive refused the step of the plan's membership batch at this position. Nothing
    /// changed.
    Membership(usize),
    /// Keyhive refused the founding at this position among the documents the plan founds. Nothing
    /// changed.
    Founding(usize),
    /// A document of the plan had its key epoch moved since it was encrypted: nothing was
    /// stored, and the document is encrypted again.
    Stale(DocId),
    /// Keyhive would not encrypt the plan's change of this document: the batch left its author
    /// unable to write it. Nothing changed.
    Denied(DocId),
    /// The driver ended before it answered, because the hive is ending.
    Draining,
}

fn found_op(
    doc: DocId,
    reserved: Option<&crate::cipher::ReservedKey>,
    founding: &Founding,
) -> LockedOp {
    LockedOp::Found {
        doc: Some(doc),
        // the seed travels in the (wiped, unprinted) payload and nowhere else
        spec: crate::keyhive_boundary::Secret::new(founding.encode(codec::FoundKind::Document {
            reserved: reserved.map(|key| *key.seed()),
        })),
    }
}

/// What the loop tells the hub.
#[derive(Debug)]
pub enum Notice {
    /// These committed events may be of interest to the session: tell it.
    Notify {
        session: SessionId,
        events: Vec<EventId>,
    },
    /// A locked operation committed, and these documents' key epoch or readers moved with it:
    /// a CGKA operation of the document was inserted (an operation already held does not count)
    /// or the principals that may read it changed. Sent once per commit, after it landed, so
    /// what the hub reads of keyhive in answer is at least this new. Only documents the machines
    /// named ([`Handle::name_doc`]) are listed.
    EpochMoved { docs: Vec<DocId> },
    /// Every notice sent before this one has been handed on: the reply is answered by whoever
    /// reads the notices, in order ([`Handle::notices_handed_on`]).
    Barrier(oneshot::Sender<()>),
}

/// Why the loop ended.
#[derive(Debug)]
pub enum Exit {
    /// Every handle dropped.
    Closed,
    /// The store failed; the hive is torn down.
    Trapped {
        during: Step,
        cause: Option<Box<dyn Error + Send + Sync>>,
    },
}

enum Input {
    Name {
        doc: DocId,
        keyhive_doc: DocumentId,
        /// Answered once the loop holds the name.
        reply: oneshot::Sender<()>,
    },
    PrepareEncrypt {
        doc: DocId,
        /// The individual that wrote the changes.
        by: IndividualId,
        plains: Vec<Plain>,
        reply: oneshot::Sender<Result<crate::cipher::Prepared, crate::cipher::Refused>>,
    },
    Decrypt {
        doc: DocId,
        /// A [`codec::encode_request`].
        payload: Vec<u8>,
        /// The answer's bytes, which the asker decodes: [`codec::decode_decrypted_batch`] or
        /// [`codec::decode_cover_answer`].
        reply: oneshot::Sender<Result<Vec<u8>, crate::cipher::Refused>>,
    },
    EpochKey {
        doc: DocId,
        /// The individual the key is read for: it must stand over `doc`, and its own instance or
        /// a sibling's that holds the epoch's secret answers.
        by: IndividualId,
        /// The epoch asked for, or the current one.
        epoch: Option<EpochId>,
        reply: oneshot::Sender<Option<EpochKey>>,
    },
    Serve {
        by: IndividualId,
        request: ServeRequest,
        reply: oneshot::Sender<Result<Served, crate::cipher::Refused>>,
    },
    Settle {
        token: u64,
        applied: bool,
    },
    Locked {
        /// The individual that runs it.
        by: IndividualId,
        op: LockedOp,
        /// What the operation writes in its own transaction (see [`Attached`]).
        attached: Option<Box<Attached>>,
        reply: oneshot::Sender<Result<Committed, Stopped>>,
    },
    /// The rows of the registered individuals changed ([`Handle::individuals_changed`]).
    IndividualsChanged,
    Evict(DocId),
    SessionOpened {
        session: SessionId,
        /// The peer's principal.
        principal: Identifier,
        /// Our individual the connection is of.
        by: IndividualId,
    },
    SessionClosed(SessionId),
    /// Put a [`Notice::Barrier`] behind every notice sent so far.
    Barrier(oneshot::Sender<()>),
}

/// The handle of a running driver. Clones share it; the loop ends when the last drops.
#[derive(Clone)]
pub struct Handle {
    inputs: async_channel::Sender<Input>,
}

/// A [`Handle`] that does not keep the loop alive, for what outlives the hive: the loop ends when
/// the last [`Handle`] drops, and a node's ephemeral subscriptions, which a caller may hold past the
/// node's shutdown, must not be what it waits for. Once the loop has ended every read answers
/// `None`, which is "no key here".
#[derive(Clone)]
pub struct WeakHandle {
    inputs: async_channel::WeakSender<Input>,
}

impl WeakHandle {
    /// [`Handle::epoch_key`], or `None` if the loop has ended.
    pub async fn epoch_key(&self, doc: DocId, by: IndividualId) -> Option<EpochKey> {
        let handle = self.upgrade()?;
        handle.epoch_key(doc, by).await
    }

    /// [`Handle::epoch_key_for`], or `None` if the loop has ended.
    pub async fn epoch_key_for(
        &self,
        doc: DocId,
        by: IndividualId,
        epoch: EpochId,
    ) -> Option<SymmetricKey> {
        let handle = self.upgrade()?;
        handle.epoch_key_for(doc, by, epoch).await
    }

    fn upgrade(&self) -> Option<Handle> {
        Some(Handle {
            inputs: self.inputs.upgrade()?,
        })
    }
}

impl Handle {
    /// Start the driver over `db`: the handle, the hub's notices, and the loop, which the
    /// embedder spawns (`tokio::spawn` natively, `spawn_local` in the browser). No keyhive
    /// instance is open: an individual's is opened when the loop first needs it, with the key and
    /// key-encryption keys `individuals` gives for it, so the database must hold that
    /// individual's rows. The loop is `Send` exactly when the store, the signer and the random
    /// source are.
    pub fn start<D, S, R>(
        config: Config,
        clock: Clock,
        db: D,
        parts: crate::HivePartStore<D>,
        embedding: Embedding<D, S, R>,
        partitions: Partitions,
        frozen: Arc<Mutex<BTreeSet<IndividualId>>>,
    ) -> (
        Self,
        async_channel::Receiver<Notice>,
        impl Future<Output = Exit>,
    )
    where
        D: SqliteDb,
        S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
        R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
    {
        let hive = Hive::open(db, parts, embedding, partitions, config.event_memory);
        Self::attach(
            config.boundary,
            config.idle,
            config.observer,
            clock,
            Arc::new(hive),
            frozen,
        )
    }

    /// [`start`](Self::start) over a hive that is already made.
    pub(crate) fn attach<D, S, R>(
        boundary: crate::keyhive_boundary::Config,
        idle: Duration,
        observer: crate::Observer,
        clock: Clock,
        hive: Arc<Hive<D, S, R>>,
        frozen: Arc<Mutex<BTreeSet<IndividualId>>>,
    ) -> (
        Self,
        async_channel::Receiver<Notice>,
        impl Future<Output = Exit>,
    )
    where
        D: SqliteDb,
        S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
        R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
    {
        let (inputs, receiver) = async_channel::unbounded();
        let (notices, notified) = async_channel::unbounded();
        let driver = Driver {
            boundary,
            frozen,
            idle,
            observer,
            lanes: BTreeMap::new(),
            lock: Lock::default(),
            shared_out: 0,
            prekey_reads: Vec::new(),
            siblings: Siblings::default(),
            reach_covers: BTreeSet::new(),
            reach_wanted: false,
            ran_reach: None,
            ran_waiting: false,
            ran_applied: false,
            to_open: Vec::new(),
            owners: BTreeMap::new(),
            clock,
            hive,
            notices,
            names: Arc::new(Names::default()),
            sessions: BTreeMap::new(),
            waiters: BTreeMap::new(),
            held: BTreeMap::new(),
            keys: EpochKeys::default(),
            rotating: BTreeMap::new(),
            applying: BTreeMap::new(),
            moved: Vec::new(),
            running: None,
            deferred: Vec::new(),
            named_after_load: Vec::new(),
            unrouted: Vec::new(),
            readers: BTreeMap::new(),
            founded: Vec::new(),
            founded_names: Vec::new(),
            founded_groups: BTreeMap::new(),
            executed: None,
            stopped: None,
            attached: BTreeMap::new(),
            batches: BTreeMap::new(),
            next_ask: 0,
            aborts: Aborts::default(),
            cause: None,
            failed_during: None,
        };
        (Self { inputs }, notified, driver.run(receiver))
    }

    /// A request that waits for an answer. `false` if the loop is gone, which only a trap or a
    /// panic in it causes.
    /// A handle that does not keep the loop alive (see [`WeakHandle`]).
    pub fn downgrade(&self) -> WeakHandle {
        WeakHandle {
            inputs: self.inputs.downgrade(),
        }
    }

    fn request(&self, input: Input) -> bool {
        self.inputs.try_send(input).is_ok()
    }

    fn send(&self, input: Input) {
        // this handle keeps the channel open, so the loop only goes away by panicking or
        // trapping, which the embedder's supervisor sees
        self.inputs
            .try_send(input)
            .expect("the keyhive driver outlives its handles");
    }

    /// Tell the driver which keyhive document the machines' name `doc` stands for, and wait until
    /// the loop holds it. Before the first request about it, and before anyone reads committed
    /// state to learn whether the document moved: from the answer on, every locked operation that
    /// commits and moves `doc` reports it ([`Notice::EpochMoved`]). The answer waits for a locked
    /// operation in flight to end, because that one was run without the name.
    pub async fn name_doc(&self, doc: DocId, keyhive_doc: DocumentId) {
        let (reply, held) = oneshot::channel();
        self.send(Input::Name {
            doc,
            keyhive_doc,
            reply,
        });
        held.await.expect("the keyhive driver outlives its handles");
    }

    /// Change who holds what as `by`, under the exclusive lock and one transaction.
    pub async fn membership(
        &self,
        by: IndividualId,
        change: Membership,
    ) -> Result<(), MembershipError> {
        self.locked_plain(by, LockedOp::Membership(change.encode()))
            .await
            .map(|_| ())
    }

    /// Ingest keyhive events the peer `peer` sent on connection `from` of our individual `by`, under
    /// the exclusive lock and one transaction. Only what lies in `by`'s closure is kept (see
    /// `hive::closure`).
    pub async fn ingest(
        &self,
        by: IndividualId,
        from: SessionId,
        peer: [u8; 32],
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError> {
        self.locked_plain(
            by,
            LockedOp::Ingest {
                from,
                peer,
                events: codec::encode_events(events),
                welcome: false,
            },
        )
        .await
        .map(|_| ())
    }

    /// Ingest the proof of `group` that an invitation carried, as `by` ([`Self::ingest`]'s counterpart
    /// for events no peer offered). The closure filter does not judge them: `group` is something `by` is
    /// about to be connected to, which only the admission that follows makes true. The proof came from a
    /// remote node, so unfiltered ingest would let it push anything into the graph (ADR 005 section 2):
    /// only the establishment of `group` is taken, and a batch with anything else, or more than
    /// [`WELCOME_MAX_EVENTS`](hive::closure::WELCOME_MAX_EVENTS) events, is refused whole with
    /// [`MembershipError::NotAProof`]. Keyhive still verifies the signatures.
    pub async fn welcome(
        &self,
        by: IndividualId,
        group: Identifier,
        device: Identifier,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError> {
        if !hive::closure::establishes(group, device, events) {
            return Err(MembershipError::NotAProof);
        }
        self.locked_plain(
            by,
            LockedOp::Ingest {
                from: 0,
                peer: [0; 32],
                events: codec::encode_events(events),
                welcome: true,
            },
        )
        .await
        .map(|_| ())
    }

    /// Ingest the proof of a freshly founded member document `doc` (see [`Self::welcome`] for
    /// the group counterpart). The closure filter does not judge these events: only the
    /// establishment of `doc` (its `(proxy, Edit)` and `(shared, Read)` root edges signed by
    /// `doc`, its founding CGKA `Add` and initial `Update` operations, and the prekey operations
    /// of the individuals they name) is taken. Anything else, or more than
    /// [`WELCOME_MAX_EVENTS`](hive::closure::WELCOME_MAX_EVENTS) events, is refused whole with
    /// [`MembershipError::NotAProof`]. Keyhive still verifies the signatures.
    pub async fn welcome_doc(
        &self,
        by: IndividualId,
        doc: Identifier,
        proxy: Identifier,
        shared: Identifier,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError> {
        if !hive::closure::establishes_doc(doc, proxy, shared, events) {
            return Err(MembershipError::NotAProof);
        }
        self.locked_plain(
            by,
            LockedOp::Ingest {
                from: 0,
                peer: [0; 32],
                events: codec::encode_events(events),
                welcome: true,
            },
        )
        .await
        .map(|_| ())
    }

    /// Ingest the single self-signed root edge establishing `subject`'s existence (see
    /// [`Self::welcome`] and [`Self::welcome_doc`]). Only a single delegation signed by `subject`
    /// about `subject` to a distinct audience is accepted; anything else is refused with
    /// [`MembershipError::NotAProof`]. Keyhive still verifies the signature.
    pub async fn welcome_root(
        &self,
        by: IndividualId,
        subject: Identifier,
        event: &StaticEvent<Ref>,
    ) -> Result<(), MembershipError> {
        let events = std::slice::from_ref(event);
        if !hive::closure::establishes_root(subject, events) {
            return Err(MembershipError::NotAProof);
        }
        self.locked_plain(
            by,
            LockedOp::Ingest {
                from: 0,
                peer: [0; 32],
                events: codec::encode_events(events),
                welcome: true,
            },
        )
        .await
        .map(|_| ())
    }

    /// Found a document as `by` under the exclusive lock, in one transaction with the rows the
    /// stores write for it: its root edges and CGKA group (keyhive), and the name `doc` the machines will know it by, which is known
    /// from the commit on (the hub is told of the epoch move it makes like any locked operation's).
    /// Nothing of it exists unless the whole operation committed.
    ///
    /// With `reserved`, the document's identity is the verifying key of that signing key, so the
    /// caller knows it before the call and a retry after a crash finds the document the first
    /// attempt committed ([`Founded::Document::created`] is then false and nothing else is done).
    /// A caller can derive `reserved` from its own command, which makes the founding idempotent
    /// without a ledger of its own.
    ///
    /// With `genesis`, the document's first history is encrypted under the founding epoch and
    /// written in the same transaction (see the module docs), so the document either does not
    /// exist or exists with all of it. A founding that finds its document made takes no genesis:
    /// the earlier attempt's is what the document holds. Needs a driver started with a
    /// [`Founder`].
    pub async fn found_document(
        &self,
        by: IndividualId,
        doc: DocId,
        reserved: Option<&crate::cipher::ReservedKey>,
        founding: &Founding,
        genesis: Option<Genesis>,
    ) -> Result<Founded, MembershipError> {
        let committed = self
            .locked(
                by,
                found_op(doc, reserved, founding),
                Attached {
                    genesis: vec![genesis],
                    ..Attached::default()
                },
            )
            .await
            .map_err(|stopped| match stopped {
                LockedError::Refused => MembershipError::Refused,
                LockedError::Draining => MembershipError::Draining,
                LockedError::Stale(_) => unreachable!("a founding with no writes has no epoch"),
                LockedError::RowsAborted => unreachable!("a founding with no plan has no rows"),
                LockedError::Membership(_) => unreachable!("a founding has no membership steps"),
                LockedError::Founding(_) => unreachable!("a founding has no batch of documents"),
                LockedError::Keys => MembershipError::Refused,
                LockedError::Denied(_) => unreachable!("a founding's writes are encrypted already"),
            })?;
        Ok(committed
            .founded
            .into_iter()
            .next()
            .expect("a founding answers what it made"))
    }

    /// Run the keyhive operation of a plan (see [`crate::cipher::PlanOp`]) and commit the plan's
    /// `entries` in the same transaction: the run writes them through the [`Founder`] after its
    /// own rows, so the operation and the plan are one commit. The operation holds the exclusive
    /// lock first, and the plan's documents are already held by the caller (lock order: keyhive,
    /// then documents).
    ///
    /// A founding's entries are encrypted already, and one whose key epoch moved since fails the
    /// whole operation as [`Stale`](PlanStop::Stale), with nothing stored and the founding
    /// undone. A batch's entries are changes that its run encrypts after the batch (see
    /// [`Hive::seal_plan`]), so none can be stale; a step keyhive refuses is
    /// [`Membership`](PlanStop::Membership) with its position, and a document the batch left its
    /// author unable to write is [`Denied`](PlanStop::Denied).
    async fn commit_plan_run(
        &self,
        op: &crate::cipher::PlanOp,
        entries: crate::cipher::PlanEntries,
        rows: Option<Rows>,
    ) -> Result<Executed, PlanStop> {
        use crate::cipher::PlanEntries;
        use crate::cipher::PlanOp;
        let (by, locked, attached) = match (op, entries) {
            (PlanOp::Found(foundation), PlanEntries::Sealed(writes)) => {
                let crate::cipher::Foundation {
                    by,
                    doc,
                    reserved,
                    founding,
                    genesis,
                } = &**foundation;
                (
                    *by,
                    found_op(*doc, Some(&**reserved), founding),
                    Attached {
                        // cloned: a plan that is stale is run again with the same founding
                        genesis: vec![genesis.clone()],
                        writes,
                        rows,
                        ..Attached::default()
                    },
                )
            }
            (PlanOp::Batch(batched), PlanEntries::Unsealed(unsealed)) => {
                let batch = codec::Batch {
                    documents: batched
                        .documents
                        .iter()
                        .map(|foundation| {
                            (
                                codec::FoundKind::Document {
                                    reserved: Some(*foundation.reserved.seed()),
                                },
                                foundation.founding.clone(),
                            )
                        })
                        .collect(),
                    steps: batched.steps.clone(),
                    reserved: batched
                        .reserved
                        .iter()
                        .map(|(at, key)| (*at, *key.seed()))
                        .collect(),
                };
                (
                    batched.by,
                    LockedOp::Batch {
                        docs: batched
                            .documents
                            .iter()
                            .map(|foundation| foundation.doc)
                            .collect(),
                        spec: crate::keyhive_boundary::Secret::new(batch.encode()),
                    },
                    Attached {
                        genesis: batched
                            .documents
                            .iter()
                            .map(|foundation| foundation.genesis.clone())
                            .collect(),
                        annotations: batched.annotations.clone(),
                        writes: Vec::new(),
                        unsealed,
                        rows,
                    },
                )
            }
            _ => panic!("a founding's entries are sealed and a batch's are not"),
        };
        let committed =
            self.locked(by, locked, attached)
                .await
                .map_err(|stopped| match stopped {
                    LockedError::Keys => PlanStop::KeysUnavailable,
                    // The refusals of a batch's run name their step or document (`Membership`,
                    // `Founding`, `Denied`) and a refused keys is `Keys`; what is left of a
                    // single founding's run is that founding.
                    LockedError::Refused => match op {
                        PlanOp::Found(_) => PlanStop::Founding(0),
                        PlanOp::Batch(_) => {
                            unreachable!("a batch run's refusals name their step or document")
                        }
                    },
                    LockedError::RowsAborted => PlanStop::RowsAborted,
                    LockedError::Membership(at) => PlanStop::Membership(at),
                    LockedError::Founding(at) => PlanStop::Founding(at),
                    LockedError::Stale(doc) => PlanStop::Stale(doc),
                    LockedError::Denied(doc) => PlanStop::Denied(doc),
                    LockedError::Draining => PlanStop::Draining,
                })?;
        if let PlanOp::Batch(batched) = op {
            // a batch commits once: nothing of it is stale, so it is never run again
            batched
                .groups
                .set(committed.groups)
                .expect("a batch plan commits once");
        }
        // a plan that founds empty documents and has no entry writes nothing for the executor
        // to report
        Ok(committed.executed.unwrap_or(crate::executor::Executed {
            docs: Vec::new(),
            tree_rev: None,
            parts_rev: None,
        }))
    }

    /// Found a group as `by`, with its coparents and initial members, in one transaction.
    pub async fn found_group(
        &self,
        by: IndividualId,
        founding: &Founding,
    ) -> Result<keyhive_core::principal::group::id::GroupId, MembershipError> {
        let founded = self
            .locked_plain(
                by,
                LockedOp::Found {
                    doc: None,
                    spec: crate::keyhive_boundary::Secret::new(
                        founding.encode(codec::FoundKind::Group { reserved: None }),
                    ),
                },
            )
            .await?
            .expect("a founding answers what it made");
        let Founded::Group { id } = founded else {
            panic!("a group founding makes a group");
        };
        Ok(id)
    }

    /// Take the contact card a peer sent on connection `from` of our individual `by`, durably,
    /// under the exclusive lock and one transaction. A session's card must be taken before its
    /// first keyhive round: a round cannot complete if the peer lacks ours, and ours is no use to
    /// us until we hold the peer's (the Hub drives both at session open; see the machine's docs).
    pub async fn receive_contact_card(
        &self,
        by: IndividualId,
        from: SessionId,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Result<(), MembershipError> {
        self.locked_plain(
            by,
            LockedOp::ContactCard {
                from,
                card: card.to_bytes(),
            },
        )
        .await
        .map(|_| ())
    }

    /// A locked operation that writes nothing of its own beside what its run makes: a
    /// membership change, an ingest, a contact card, a group's founding.
    async fn locked_plain(
        &self,
        by: IndividualId,
        op: LockedOp,
    ) -> Result<Option<Founded>, MembershipError> {
        self.locked(by, op, Attached::default())
            .await
            .map(|committed| committed.founded.into_iter().next())
            .map_err(|stopped| match stopped {
                LockedError::Refused => MembershipError::Refused,
                LockedError::Draining => MembershipError::Draining,
                LockedError::Stale(_) => unreachable!("an operation with no writes has no epoch"),
                LockedError::RowsAborted => unreachable!("an operation with no plan has no rows"),
                LockedError::Membership(_) => unreachable!("a plain operation has no batch steps"),
                LockedError::Founding(_) => {
                    unreachable!("a plain operation has no batch of documents")
                }
                LockedError::Keys => MembershipError::Refused,
                LockedError::Denied(_) => unreachable!("a plain operation encrypts nothing"),
            })
    }

    /// Run `op` as `by`, with `attached` written in its transaction. It travels beside the
    /// operation, not inside its payload: the machine does not look inside a founding, and a
    /// history is large and already in memory.
    async fn locked(
        &self,
        by: IndividualId,
        op: LockedOp,
        attached: Attached,
    ) -> Result<Committed, LockedError> {
        let (reply, answer) = oneshot::channel();
        let attached = (attached.genesis.iter().any(Option::is_some)
            || !attached.writes.is_empty()
            || !attached.unsealed.is_empty()
            || attached.annotations.is_some()
            || attached.rows.is_some())
        .then(|| Box::new(attached));
        if !self.request(Input::Locked {
            by,
            op,
            attached,
            reply,
        }) {
            return Err(LockedError::Draining);
        }
        match answer.await {
            Ok(Ok(committed)) => Ok(committed),
            Ok(Err(Stopped::Refused)) => Err(LockedError::Refused),
            Ok(Err(Stopped::RowsAborted)) => Err(LockedError::RowsAborted),
            Ok(Err(Stopped::Stale(doc))) => Err(LockedError::Stale(doc)),
            Ok(Err(Stopped::Membership(at))) => Err(LockedError::Membership(at)),
            Ok(Err(Stopped::Founding(at))) => Err(LockedError::Founding(at)),
            Ok(Err(Stopped::Denied(doc))) => Err(LockedError::Denied(doc)),
            Ok(Err(Stopped::Keys)) => Err(LockedError::Keys),
            // The loop ended with the call unanswered: the hive is shutting down, or the store
            // failed, which the hive's supervisor turns into a panic (`Exit::Trapped`) and so is
            // not a condition for the caller.
            Err(oneshot::Canceled) => Err(LockedError::Draining),
        }
    }

    /// An individual was registered or unregistered, and its row is committed. Which individual
    /// decrypts a document is chosen among the registered ones, so it is chosen again for every
    /// document asked for after this.
    pub fn individuals_changed(&self) {
        self.send(Input::IndividualsChanged);
    }

    /// Another process moved the document's version row.
    pub fn evict(&self, doc: DocId) {
        self.send(Input::Evict(doc));
    }

    /// A peer connected as `principal`, to our individual `by`. `session` is new.
    pub fn session_opened(&self, session: SessionId, principal: Identifier, by: IndividualId) {
        self.send(Input::SessionOpened {
            session,
            principal,
            by,
        });
    }

    pub fn session_closed(&self, session: SessionId) {
        self.send(Input::SessionClosed(session));
    }

    /// Wait until every notice the loop sent before this call (the [`Notice::EpochMoved`] of each
    /// commit that landed) has been read from the notices and handed on, in order. A caller that
    /// has just seen a locked operation commit (a round's ingest answered) uses it to know that
    /// the Hub has been told which documents the commit moved: the old
    /// `sync_keyhive_with_peer` waited for the projection that followed the exchange
    /// (`big_repo/runtime2/handle.rs:478`). The notices' reader must answer
    /// [`Notice::Barrier`].
    pub async fn notices_handed_on(&self) {
        let (reply, held) = oneshot::channel();
        self.send(Input::Barrier(reply));
        held.await
            .expect("the notices' reader outlives the keyhive driver");
    }
}

impl Handle {
    /// Send the request `make` builds around a reply, and wait for the answer.
    ///
    /// A storage failure is never answered: the machine traps, the loop ends and drops every
    /// waiter, and the hive is torn down by the embedder's supervisor. A call that finds the loop
    /// gone, or loses it while it waits, therefore stays pending for good instead of inventing an
    /// answer ([`Cipher`]'s promise). The future is dropped with whatever awaits it when the hive
    /// is torn down: the Document and Write coordinator drivers run it in a pool that a loop that
    /// is ending drops, which is how they end when no handle can ask them for anything.
    async fn ask<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Input) -> T {
        let (reply, answer) = oneshot::channel();
        if self.request(make(reply))
            && let Ok(answer) = answer.await
        {
            return answer;
        }
        std::future::pending().await
    }

    async fn prepare(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        self.ask(|reply| Input::PrepareEncrypt {
            doc,
            by,
            plains,
            reply,
        })
        .await
    }

    /// Open `sealed`, in order, as one request to the loop: keyhive opens an item through the
    /// envelope of another one of the batch that lists it as an ancestor (see
    /// [`Hive::decrypt`](hive::Hive::decrypt)), which it can do only if it is handed the batch.
    /// A fragment is opened as a commit is: it is encrypted under its head's key (see
    /// [`Cipher`], rule 4a), so its header names the head and the same call opens it.
    async fn open(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> Result<Vec<Opened>, crate::cipher::Refused> {
        if sealed.is_empty() {
            return Ok(Vec::new());
        }
        let payload = codec::encode_request(codec::Request::Open(
            sealed.into_iter().map(|item| item.blob).collect(),
        ));
        self.ask(|reply| Input::Decrypt {
            doc,
            payload,
            reply,
        })
        .await
        .map(codec::decode_decrypted_batch)
    }

    /// The key `doc`'s members seal ephemeral messages under in its current epoch, with the
    /// epoch's id, for the individual `by`; `None` while keyhive holds no secret for the
    /// document's current epoch (the first write after a membership change is what makes one), or
    /// while `by` has no standing over the document. The hive's individuals share one CGKA tree,
    /// so the secret may come from a sibling's instance, whichever holds it; the message is still
    /// sent and signed as `by`. A read: it rotates and commits nothing, under the shared lock like
    /// a decryption. Like a [`Cipher`] call it is never answered after a trap.
    pub async fn epoch_key(&self, doc: DocId, by: IndividualId) -> Option<EpochKey> {
        self.ask(|reply| Input::EpochKey {
            doc,
            by,
            epoch: None,
            reply,
        })
        .await
    }

    /// The key of `epoch` for `doc`'s ephemeral messages, for `by` ([`epoch_key`](Self::epoch_key)),
    /// or `None` if keyhive cannot derive that epoch's secret: this replica never held it, or the
    /// CGKA update that made it has not arrived. A past epoch still opens, as the content written
    /// in it does.
    pub async fn epoch_key_for(
        &self,
        doc: DocId,
        by: IndividualId,
        epoch: EpochId,
    ) -> Option<SymmetricKey> {
        let keyed = self
            .ask(|reply| Input::EpochKey {
                doc,
                by,
                epoch: Some(epoch),
                reply,
            })
            .await?;
        assert_eq!(keyed.epoch, epoch, "the key answered is the epoch's asked");
        Some(keyed.key)
    }

    /// Serve one read of a peer's keyhive round, under the shared lock: the answer is the
    /// [`Served`] variant that names the request. Refused only if keyhive could not do what was
    /// asked (signing). Like a [`Cipher`] call it is never answered after a trap.
    pub async fn serve(
        &self,
        by: IndividualId,
        request: ServeRequest,
    ) -> Result<Served, crate::cipher::Refused> {
        self.ask(|reply| Input::Serve { by, request, reply }).await
    }

    /// Whether the preparation `token` was committed. A loop that has trapped has nothing left to
    /// settle, and tearing the hive down is the supervisor's job, so a closed channel is the
    /// signal to stop here and not a lifecycle bug.
    fn settle_encrypt(&self, token: u64, applied: bool) {
        if let Err(error) = self.inputs.try_send(Input::Settle { token, applied }) {
            assert!(error.is_closed(), "the loop's channel is unbounded");
        }
    }
}

/// The Keyhive boundary as the Document and Write coordinator drivers use it.
impl Cipher for Handle {
    async fn commit_plan(
        &self,
        op: &crate::cipher::PlanOp,
        entries: crate::cipher::PlanEntries,
        rows: Option<Rows>,
    ) -> Result<Executed, PlanStop> {
        self.commit_plan_run(op, entries, rows).await
    }

    async fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        self.prepare(doc, by, plains).await
    }

    fn settle(&self, token: u64, applied: bool) {
        self.settle_encrypt(token, applied);
    }

    async fn decrypt(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> Result<Vec<Opened>, crate::cipher::Refused> {
        self.open(doc, sealed).await
    }

    /// Asked as a decryption is, with the tree's heads in the payload (see [`codec::Request`]).
    async fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(CommitId, Vec<u8>)>,
    ) -> Result<Option<(IndividualId, Plain)>, crate::cipher::Refused> {
        let payload = codec::encode_request(codec::Request::Cover(heads));
        self.ask(|reply| Input::Decrypt {
            doc,
            payload,
            reply,
        })
        .await
        .map(|answer| codec::decode_cover_answer(&answer))
    }
}

/// Who waits for an answer a machine will produce.
enum Waiter {
    Encrypt(oneshot::Sender<Result<crate::cipher::Prepared, crate::cipher::Refused>>),
    Decrypt(oneshot::Sender<Result<Vec<u8>, crate::cipher::Refused>>),
    EpochKey {
        view: EpochView,
        /// The read is of the current epoch.
        current: bool,
        /// The view's generation in [`EpochKeys`] when it was asked.
        generation: u64,
        reply: oneshot::Sender<Option<EpochKey>>,
    },
    Serve(oneshot::Sender<Result<Served, crate::cipher::Refused>>),
    Locked(oneshot::Sender<Result<Committed, Stopped>>),
}

/// An ask of a document-level call whose individual the loop has still to choose (see
/// [`Driver::unrouted`]).
enum Unrouted {
    Decrypt {
        call: u64,
        doc: DocId,
        keyhive: DocumentId,
        payload: Vec<u8>,
    },
    EpochKey {
        call: u64,
        doc: DocId,
        keyhive: DocumentId,
        by: IndividualId,
        epoch: Option<EpochId>,
    },
}

impl Unrouted {
    fn call(&self) -> u64 {
        match self {
            Self::Decrypt { call, .. } | Self::EpochKey { call, .. } => *call,
        }
    }
}

/// What a commit moved, for [`Driver::committed`].
enum Touch {
    /// A locked run landed: the documents it moved, and whether it applied events.
    Run { moved: Vec<DocId>, applied: bool },
    /// A write of the individual landed with a CGKA update of this document.
    Rotated(DocumentId),
    /// Events the individual's machine tells its peers of.
    Events(Vec<EventId>),
}

/// The documents the machines know by a small integer: each is one keyhive document, whichever of
/// our individuals acts on it.
#[derive(Clone, Default)]
pub(in crate::keyhive_driver) struct Names {
    by_id: BTreeMap<DocId, DocumentId>,
    /// `by_id` inverted.
    ids: BTreeMap<DocumentId, DocId>,
}

impl Names {
    /// Name `doc` as the keyhive document `keyhive`, answering what it was named before.
    fn insert(&mut self, doc: DocId, keyhive: DocumentId) -> Option<DocumentId> {
        let old = self.by_id.insert(doc, keyhive);
        self.ids.insert(keyhive, doc);
        old
    }

    pub(in crate::keyhive_driver) fn get(&self, doc: DocId) -> Option<DocumentId> {
        self.by_id.get(&doc).copied()
    }

    fn keyhive(&self, doc: DocId) -> DocumentId {
        *self
            .by_id
            .get(&doc)
            .expect("a document is named before it is asked about")
    }

    /// The hive's name for the keyhive document, if it was named.
    pub(in crate::keyhive_driver) fn doc_of(&self, keyhive: DocumentId) -> Option<DocId> {
        self.ids.get(&keyhive).copied()
    }
}

/// A call of the loop, one future type for all of them.
enum Call {
    Hydrate {
        who: IndividualId,
        doc: DocumentId,
    },
    /// Each payload is a [`codec::encode_plain`].
    Encrypt {
        who: IndividualId,
        doc: DocumentId,
        payloads: Vec<Vec<u8>>,
    },
    Decrypt {
        who: IndividualId,
        doc: DocumentId,
        payload: Vec<u8>,
    },
    EpochKey {
        who: IndividualId,
        doc: DocumentId,
        epoch: Option<Vec<u8>>,
    },
    Apply(u64),
    Serve {
        who: IndividualId,
        request: ServeRequest,
    },
    /// How many prekeys `who` has, which its machine is told when it starts.
    Prekeys(IndividualId),
    Begin {
        who: IndividualId,
        adopt_predecessors: bool,
    },
    Run {
        who: IndividualId,
        /// Boxed: by far the largest call, which every other call would otherwise carry the size of.
        inputs: Box<hive::RunInputs>,
    },
    /// The reach of each of `ours`, for the sibling index (see [`Siblings`]).
    Reach(Vec<IndividualId>),
    Commit,
    Rollback,
    Reopen,
    Eligible {
        principal: Identifier,
        events: BTreeSet<EventId>,
    },
}

enum Answer {
    Reach(Result<BTreeMap<IndividualId, BTreeSet<Identifier>>, Fail>),
    Hydrate(Result<(), Fail>),
    Encrypt(Result<(Prepared, Held), Fail>),
    Decrypt(Result<Vec<u8>, Fail>),
    EpochKey(Result<Option<Vec<u8>>, Fail>),
    Serve(Result<Served, Fail>),
    Apply(Result<(), Fail>),
    Prekeys(Result<usize, Fail>),
    Begin(Result<(), Fail>),
    Run(Result<Ran, Fail>),
    Commit(Result<Option<Executed>, Fail>),
    Rollback(Result<(), Fail>),
    /// The individuals whose instance was open, all of which are gone.
    Reopen(Vec<IndividualId>),
    Eligible(Result<BTreeSet<EventId>, Fail>),
    Cancelled,
}

struct Done {
    /// The individual whose machine issued the call.
    who: IndividualId,
    call: CallId,
    answer: Answer,
}

/// What the observer is told of an answer: whose call, and whether it succeeded, not the bytes
/// or the keys it carries (the commands around it name the work).
impl std::fmt::Debug for Done {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn ok<T>(result: &Result<T, Fail>) -> &'static str {
            match result {
                Ok(_) => "Ok",
                Err(Fail::Refused) => "Refused",
                Err(Fail::Store(_)) => "StoreFailed",
                Err(Fail::Stale(_)) => "Stale",
                Err(Fail::RowsAborted) => "RowsAborted",
                Err(Fail::Membership(_)) => "Membership",
                Err(Fail::Founding(_)) => "Founding",
                Err(Fail::Denied(_)) => "Denied",
                Err(Fail::Keys) => "Keys",
            }
        }
        let answer = match &self.answer {
            Answer::Hydrate(result) => format!("Hydrate {}", ok(result)),
            // an encryption names what it made (digests, no bytes or keys), so that two runs whose
            // ciphertexts differ diverge at the encryption and not at the far side's decrypt
            Answer::Encrypt(Ok((prepared, held))) => format!(
                "Encrypt Ok {} epoch {:?} events {:?} pcs {:?} fragments {:?} ciphertexts {:?}",
                prepared.ciphertexts.len(),
                prepared.epoch,
                prepared.events,
                held.pcs_update_hashes
                    .iter()
                    .map(|hash| hash[..4].to_vec())
                    .collect::<Vec<_>>(),
                held.fragments
                    .iter()
                    .map(|bytes| bytes
                        .as_ref()
                        .map(|bytes| blake3::hash(bytes).as_bytes()[..4].to_vec()))
                    .collect::<Vec<_>>(),
                prepared
                    .ciphertexts
                    .iter()
                    .map(|bytes| blake3::hash(bytes).as_bytes()[..4].to_vec())
                    .collect::<Vec<_>>(),
            ),
            Answer::Encrypt(result) => format!("Encrypt {}", ok(result)),
            Answer::Decrypt(result) => format!("Decrypt {}", ok(result)),
            Answer::EpochKey(result) => format!("EpochKey {}", ok(result)),
            Answer::Serve(result) => format!("Serve {}", ok(result)),
            Answer::Apply(result) => format!("Apply {}", ok(result)),
            Answer::Prekeys(result) => format!("Prekeys {result:?}"),
            Answer::Reach(result) => format!("Reach {}", ok(result)),
            Answer::Begin(result) => format!("Begin {}", ok(result)),
            Answer::Run(result) => format!("Run {}", ok(result)),
            Answer::Commit(result) => format!("Commit {}", ok(result)),
            Answer::Rollback(result) => format!("Rollback {}", ok(result)),
            Answer::Reopen(gone) => format!("Reopen {gone:?}"),
            Answer::Eligible(result) => format!("Eligible {result:?}"),
            Answer::Cancelled => "Cancelled".into(),
        };
        write!(
            formatter,
            "Done({:?}, call {}, {answer})",
            self.who, self.call
        )
    }
}

/// What the observer is told of an input: its variant and the names it carries, not the payloads
/// or the reply channels.
impl std::fmt::Debug for Input {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Input::Name {
                doc, keyhive_doc, ..
            } => write!(formatter, "Name({doc}, {keyhive_doc:?})"),
            Input::PrepareEncrypt { doc, plains, .. } => {
                write!(formatter, "PrepareEncrypt({doc}, {} plains)", plains.len())
            }
            Input::Decrypt { doc, payload, .. } => {
                write!(formatter, "Decrypt({doc}, {} bytes)", payload.len())
            }
            Input::EpochKey { doc, epoch, .. } => write!(formatter, "EpochKey({doc}, {epoch:?})"),
            Input::Serve { by, request, .. } => write!(formatter, "Serve({by:?}, {request:?})"),
            Input::Settle { token, applied } => write!(formatter, "Settle({token}, {applied})"),
            Input::Locked { by, op, .. } => write!(formatter, "Locked({by:?}, {op:?})"),
            Input::IndividualsChanged => formatter.write_str("IndividualsChanged"),
            Input::Evict(doc) => write!(formatter, "Evict({doc})"),
            Input::SessionOpened {
                session,
                principal,
                by,
            } => write!(
                formatter,
                "SessionOpened({session:?}, {principal:?}, {by:?})"
            ),
            Input::SessionClosed(session) => write!(formatter, "SessionClosed({session:?})"),
            Input::Barrier(_) => formatter.write_str("Barrier"),
        }
    }
}

async fn call_hive<D, S, R>(
    hive: Arc<Hive<D, S, R>>,
    who: IndividualId,
    id: CallId,
    call: Call,
) -> Done
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let answer = match call {
        Call::Hydrate { who, doc } => Answer::Hydrate(hive.hydrate(who, doc).await),
        // a preparation is named by the call that made it
        Call::Encrypt { who, doc, payloads } => {
            let items: Vec<_> = payloads.into_iter().map(codec::decode_plain).collect();
            Answer::Encrypt(hive.encrypt(who, id, doc, &items).await)
        }
        Call::Decrypt { who, doc, payload } => {
            Answer::Decrypt(match codec::decode_request(payload) {
                codec::Request::Open(blobs) => hive
                    .decrypt(who, doc, blobs)
                    .await
                    .map(codec::encode_decrypted_batch),
                codec::Request::Cover(heads) => hive
                    .read(who, "checkpoint", async |keyhive| {
                        hive::ops::checkpoint(keyhive, doc, &heads).await
                    })
                    .await
                    .map(|due| codec::encode_cover_answer(due.map(|plain| (who, plain)))),
            })
        }
        Call::EpochKey { who, doc, epoch } => Answer::EpochKey(
            hive.read(who, "epoch_key", async |keyhive| {
                hive::ops::epoch_key(keyhive, doc, epoch).await
            })
            .await,
        ),
        Call::Serve { who, request } => Answer::Serve(
            hive.read(who, "serve", async |keyhive| {
                hive::ops::serve(keyhive, request).await
            })
            .await,
        ),
        Call::Apply(token) => Answer::Apply(hive.apply(token).await),
        Call::Prekeys(who) => Answer::Prekeys(hive.prekeys(who).await),
        Call::Begin {
            who,
            adopt_predecessors,
        } => Answer::Begin(hive.begin(who, adopt_predecessors).await),
        Call::Run { who, inputs } => Answer::Run(hive.run(who, *inputs).await),
        Call::Reach(ours) => Answer::Reach(hive::sibling::reach(&hive, &ours).await),
        Call::Commit => Answer::Commit(hive.commit().await),
        Call::Rollback => Answer::Rollback(hive.rollback().await),
        Call::Reopen => Answer::Reopen(hive.reopen()),
        Call::Eligible { principal, events } => {
            Answer::Eligible(hive.eligible(who, principal, &events).await)
        }
    };
    Done {
        who,
        call: id,
        answer,
    }
}

/// One individual's machine, and what the loop keeps of how it is used.
struct Lane {
    machine: KeyhiveBoundary,
    /// The last time the machine had work: when its instance was last asked for something.
    last: Instant,
    /// Whether its keyhive instance may be open. False after the instance was closed or
    /// replaced, true from the next call that needs it.
    open: bool,
}

/// The exclusive lock across the machines. Each machine keeps the rules for its own calls; the
/// loop makes them hold across machines, because one database has one writer and every instance
/// shares one Keyline store: a locked operation of any machine starts only with no keyhive call
/// of any machine in flight, and while one is waiting or running no other machine issues a
/// command.
#[derive(Default)]
struct Lock {
    holder: Option<IndividualId>,
    /// Machines that asked for the lock, in order.
    waiting: VecDeque<(IndividualId, CallId)>,
}

/// The ephemeral keys the loop has read, so a presence message is no keyhive call.
///
/// A key of a past epoch never changes, and a document's members can always derive it, so those
/// are remembered for good (up to [`Self::CAPACITY`], then forgotten at once and read again as
/// asked). The *current* epoch moves, and sealing under a stale one after a revocation would
/// give the removed member the message, so what is remembered of it is forgotten whenever the
/// document's epoch or readers may have moved: a locked operation that moved it commits (before
/// the caller of that operation is answered, since both are the loop's), a rotation this
/// replica's own write made is prepared and again when it is applied or dropped, the document is
/// evicted, or the instance is reopened. A read that began before such a moment does not fill
/// the current epoch (its answer may be of the epoch that moved): that is what a document's
/// generation is for.
#[derive(Default)]
struct EpochKeys {
    current: BTreeMap<EpochView, EpochId>,
    keys: BTreeMap<(EpochView, EpochId), SymmetricKey>,
    generations: BTreeMap<EpochView, u64>,
}

/// The document as one individual's instance holds it: the key it seals under is that
/// instance's, which another individual's may not yet derive.
type EpochView = (IndividualId, DocumentId);

impl EpochKeys {
    const CAPACITY: usize = 256;

    fn of(&self, view: EpochView, epoch: EpochId) -> Option<EpochKey> {
        let key = self.keys.get(&(view, epoch))?;
        Some(EpochKey {
            epoch,
            key: key.clone(),
        })
    }

    fn current(&self, view: EpochView) -> Option<EpochKey> {
        self.of(view, *self.current.get(&view)?)
    }

    fn generation(&self, view: EpochView) -> u64 {
        self.generations.get(&view).copied().unwrap_or(0)
    }

    /// Remember what keyhive answered for `view`, asked at `generation`.
    fn fill(&mut self, view: EpochView, keyed: &EpochKey, current: bool, generation: u64) {
        if self.keys.len() >= Self::CAPACITY {
            self.keys.clear();
            self.current.clear();
        }
        self.keys.insert((view, keyed.epoch), keyed.key.clone());
        if current && self.generation(view) == generation {
            self.current.insert(view, keyed.epoch);
        }
    }

    /// The current epoch of `view` may have moved.
    fn forget(&mut self, view: EpochView) {
        self.current.remove(&view);
        *self.generations.entry(view).or_default() += 1;
    }

    /// The current epoch of `doc` may have moved in every individual's instance: a rotation lands
    /// in the rows all of them read.
    fn forget_everywhere(&mut self, doc: DocumentId) {
        let views: BTreeSet<EpochView> = self
            .current
            .keys()
            .chain(self.generations.keys())
            .filter(|(_, held)| *held == doc)
            .copied()
            .collect();
        for view in views {
            self.forget(view);
        }
    }

    fn forget_all(&mut self) {
        for view in std::mem::take(&mut self.current).into_keys() {
            *self.generations.entry(view).or_default() += 1;
        }
        // a read in flight for a view that was not remembered must not fill it either
        for generation in self.generations.values_mut() {
            *generation += 1;
        }
    }
}

struct Driver<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    boundary: crate::keyhive_boundary::Config,
    /// Shared-custody individuals whose lanes suppress prekey refills (`prekey_floor = 0`).
    frozen: Arc<Mutex<BTreeSet<IndividualId>>>,
    idle: Duration,
    observer: crate::Observer,
    /// One machine per individual that has asked for anything, made when first asked. Each
    /// numbers its calls from a range of its own, so a call id (which is also a preparation's
    /// token) is the loop's.
    lanes: BTreeMap<IndividualId, Lane>,
    lock: Lock,
    /// Keyhive calls of the shared kind issued and not yet answered, in every machine.
    shared_out: usize,
    /// Machines made since the last flush, whose prekey count is not read yet.
    prekey_reads: Vec<IndividualId>,
    /// Which individuals each commit concerns, and who holds waiting events (see [`Siblings`]).
    siblings: Siblings,
    /// The individuals the sibling index covers: it is built (by `Call::Reach`) when a machine is
    /// made, and a locked run that moves the Keyline rebuilds it whole.
    reach_covers: BTreeSet<IndividualId>,
    /// A machine was made since the index was built.
    reach_wanted: bool,
    /// What the locked run that is committing computed for the sibling index, until its commit lands
    /// or fails.
    ran_reach: Option<hive::sibling::ReachUpdate>,
    ran_waiting: bool,
    ran_applied: bool,
    /// Instances to open before the calls just issued are polled (see `mark_open`).
    to_open: Vec<IndividualId>,
    /// Who made each preparation that is held, by token.
    owners: BTreeMap<u64, IndividualId>,
    clock: Clock,
    hive: Arc<Hive<D, S, R>>,
    notices: async_channel::Sender<Notice>,
    names: Arc<Names>,
    /// Each open session: the peer's principal and our individual the connection is of.
    sessions: BTreeMap<SessionId, (Identifier, IndividualId)>,
    waiters: BTreeMap<u64, Waiter>,
    /// What each encryption left for its commit, by preparation token, from the call that made it
    /// until the answer that carries it to the asker.
    held: BTreeMap<u64, Held>,
    /// The ephemeral keys read (see [`EpochKeys`]).
    keys: EpochKeys,
    /// The documents a prepared encryption rotates, by its token, until it is applied or dropped.
    rotating: BTreeMap<u64, Vec<DocumentId>>,
    /// The documents the apply in flight rotates, by its call.
    applying: BTreeMap<CallId, Vec<DocumentId>>,
    /// What the founding that is running made, from its run until its reply.
    founded: Vec<Founded>,
    /// The names its documents will be known by once the commit lands, in founding order, from its
    /// run until then (or until its reply, if it is refused).
    founded_names: Vec<(DocId, DocumentId)>,
    /// The groups the batch that is running founded, from its run until its reply.
    founded_groups: BTreeMap<usize, GroupId>,
    /// What the writes of the locked operation that just committed reported, if it carried any,
    /// until its reply.
    executed: Option<Executed>,
    /// Why the locked operation that was refused was, when it was not keyhive's own rules (a
    /// document whose epoch moved under it, the caller's rows), until its reply.
    stopped: Option<Stopped>,
    /// The first histories of the documents being founded, by the name each is founded under,
    /// from the request until the run that takes it.
    attached: BTreeMap<DocId, Attached>,
    /// What the batches that are queued carry, by the individual that runs them, in the order
    /// they were requested.
    batches: BTreeMap<IndividualId, VecDeque<Attached>>,
    /// The documents the locked operation that is committing moved (see [`Notice::EpochMoved`]),
    /// from its run until its commit lands or fails.
    moved: Vec<DocId>,
    /// The individual whose locked operation's run has been issued and whose commit or rollback
    /// has not landed.
    running: Option<IndividualId>,
    /// The namings that arrived while it ran, held until it ends: its run took the names when it was
    /// issued, so it did not consider these documents, and a name taken now would be acknowledged
    /// to a caller that then reads state this commit has yet to change.
    deferred: Vec<(DocId, DocumentId, oneshot::Sender<()>)>,
    /// The documents just named, with each individual whose instance may hold a copy its machine
    /// was never told of, until the loop evicts it ([`Driver::hold_name`]).
    named_after_load: Vec<(IndividualId, DocumentId)>,
    /// Asks about a document that no individual's machine has been chosen for yet: the individual
    /// that acts for a document is asked of Keyline and the CGKA operations, which the loop does
    /// before it flushes the machines (see [`Hive::acting`]).
    unrouted: Vec<Unrouted>,
    /// The individual a decryption of each keyhive document was routed to, until a locked run
    /// lands (which may change who stands over it or holds a leaf) or an individual is registered
    /// or unregistered (which changes whom it is chosen from).
    readers: BTreeMap<DocumentId, IndividualId>,
    /// The names the loop gives the callers' requests and tickets. The machines' own call ids
    /// are a separate space.
    next_ask: u64,
    aborts: Aborts<CallId>,
    /// The error behind the store failure that is about to trap.
    cause: Option<Box<dyn Error + Send + Sync>>,
    /// A store failure of a call the machines do not know of (reading a machine's prekeys), which
    /// ends the loop at the next flush.
    failed_during: Option<Step>,
}

impl<D, S, R> Driver<D, S, R>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    async fn run(mut self, inputs: async_channel::Receiver<Input>) -> Exit {
        let mut calls = Pool::default();
        loop {
            // an instance opened with waiting events replays them once: what they wait for may
            // have landed through a sibling while it was closed
            for who in hive::sibling::take_reopened_pending(&self.hive) {
                self.siblings.set_pending(who, true);
                if let Some(lane) = self.lanes.get_mut(&who) {
                    lane.machine.retry_waiting();
                }
            }
            let routed = self.route_unrouted(&mut calls).await;
            let mut evictions = Vec::new();
            let (issued, trapped) = self.flush(&mut evictions);
            // An eviction, and the opening of an instance, wait for keyhive's loading lock, which
            // a hydration of the pool holds across its store reads: the pool is driven meanwhile
            // (law 9 of the skeleton). The calls of this batch join it after, so their hydrations
            // still follow the evictions; the outcomes that came meanwhile are fed after the
            // flush that follows. What the calls just issued need is opened before any is
            // polled: an individual that cannot be opened now is refused by the call, and a store
            // failure is a trap.
            let hive = &self.hive;
            let named_after_load = std::mem::take(&mut self.named_after_load);
            let to_open = std::mem::take(&mut self.to_open);
            let (failure, ended) = calls
                .drive(async {
                    for (who, doc) in named_after_load {
                        // One that is not loaded is left alone: keyhive reads the individual's key
                        // pairs again with the first hydration after an eviction.
                        if let Some(inst) = hive.open_inst(who)
                            && inst.keyhive.has_document(doc).await
                        {
                            hive.evict(who, doc).await;
                        }
                    }
                    for (who, doc) in evictions {
                        hive.evict(who, doc).await;
                    }
                    for who in to_open {
                        if let Err(Fail::Store(cause)) = hive.inst(who).await {
                            return Some(cause);
                        }
                    }
                    None
                })
                .await;
            let mut ended = ended;
            ended.splice(0..0, routed);
            let mut trapped = trapped;
            if let Some(cause) = failure {
                self.cause.get_or_insert(cause);
                trapped.get_or_insert(Step::Hydrate);
            }
            calls.extend(issued);
            if let Some(during) = trapped {
                // nothing of what was in flight is reported: the hive is torn down, and dropping
                // it rolls back a transaction it still holds
                calls.clear();
                self.hive.abandon();
                return Exit::Trapped {
                    during,
                    cause: self.cause.take(),
                };
            }
            if !ended.is_empty() {
                // the flush above already issued every cancel the machine owed, so they are
                // heard now, and the machine's next flush comes before the loop waits
                for done in ended {
                    self.feed(done);
                }
                continue;
            }
            // The flush can release the lock synchronously. If that made queued asks routable,
            // run routing again: the release itself is not an event that wakes `wait`.
            if !self.unrouted.is_empty() && self.lock.holder.is_none() {
                continue;
            }
            let now = (self.clock)();
            self.close_idle(now);
            let due = self.next_due();
            match calls
                .wait(&inputs, std::future::pending::<()>(), now, due)
                .await
            {
                Event::Input(Some(input)) => self.input(input),
                Event::Input(None) => {
                    // A call still in flight is dropped where it stands: a locked run that had
                    // already made keyhive generate a prekey leaves the transaction that would
                    // have kept it open and uncommitted, so it is rolled back here, and what
                    // keyhive holds in memory beyond the store goes with the hive.
                    calls.clear();
                    self.hive.abandon();
                    return Exit::Closed;
                }
                Event::Done(done) => self.feed(done),
                Event::Extra(()) | Event::Timer => {}
            }
        }
    }

    /// Choose the individual for each ask of a document-level call that has none yet
    /// ([`Driver::unrouted`]) and hand it to that individual's machine. The choice reads Keyline
    /// and the document's CGKA operations (see [`Hive::acting`]), so it is made here, where the
    /// loop may await while it keeps driving the pool (law 9 of the skeleton), and before the
    /// machines are flushed.
    ///
    /// The outcomes of the calls that ended meanwhile are returned, for the loop to feed after its
    /// next flush, as with every other drive of the pool.
    async fn route_unrouted(&mut self, calls: &mut Pool<BoxFuture<'static, Done>>) -> Vec<Done> {
        // Choosing a reader reads Keyline. Leave the asks queued while the locked operation
        // owns the transaction; `run` revisits them when a flush releases the lock.
        if self.unrouted.is_empty() || self.lock.holder.is_some() {
            return Vec::new();
        }
        let asks = std::mem::take(&mut self.unrouted);
        let hive = &self.hive;
        let (acting, ended) = calls
            .drive(async {
                let mut acting = Vec::with_capacity(asks.len());
                for ask in &asks {
                    acting.push(match ask {
                        Unrouted::Decrypt {
                            keyhive, payload, ..
                        } if codec::is_cover(payload) => {
                            hive.acting(*keyhive, hive::author::Acting::Author).await
                        }
                        Unrouted::Decrypt { keyhive, .. } => {
                            hive.acting(*keyhive, hive::author::Acting::Reader).await
                        }
                        // an individual that does not stand holds no key, whichever sibling does
                        Unrouted::EpochKey { keyhive, by, .. } => {
                            match hive.stands(*keyhive, *by).await {
                                Ok(true) => {
                                    hive.acting(*keyhive, hive::author::Acting::Reader).await
                                }
                                Ok(false) => Ok(None),
                                Err(fail) => Err(fail),
                            }
                        }
                    });
                }
                acting
            })
            .await;
        for (ask, acting) in asks.into_iter().zip(acting) {
            let who = match acting {
                Ok(who) => who,
                Err(Fail::Store(cause)) => {
                    self.cause.get_or_insert(cause);
                    self.failed_during = Some(Step::Hydrate);
                    return ended;
                }
                // read under the shared lock of a hive that is not refusing: nobody acts
                Err(_) => None,
            };
            self.route(ask, who);
        }
        ended
    }

    /// Hand `ask` to the machine of `who`, or answer it as no individual's: a decryption is
    /// refused, a checkpoint is not due, and an epoch key does not exist.
    fn route(&mut self, ask: Unrouted, who: Option<IndividualId>) {
        match (ask, who) {
            (
                Unrouted::Decrypt {
                    call,
                    doc,
                    keyhive,
                    payload,
                },
                Some(who),
            ) => {
                if !codec::is_cover(&payload) {
                    self.readers.insert(keyhive, who);
                }
                self.lane(who).machine.decrypt(call, doc, payload);
            }
            (Unrouted::Decrypt { call, payload, .. }, None) => {
                let Some(Waiter::Decrypt(reply)) = self.waiters.remove(&call) else {
                    unreachable!("a decryption is waited for until it is answered");
                };
                let answer = if codec::is_cover(&payload) {
                    Ok(codec::encode_cover_answer(None))
                } else {
                    Err(crate::cipher::Refused)
                };
                if reply.send(answer).is_err() {
                    tracing::debug!("the asker dropped its decryption");
                }
            }
            (
                Unrouted::EpochKey {
                    call, doc, epoch, ..
                },
                Some(who),
            ) => {
                self.lane(who).machine.epoch_key(
                    call,
                    doc,
                    epoch.map(|epoch| epoch.as_bytes().to_vec()),
                );
            }
            (ask @ Unrouted::EpochKey { .. }, None) => {
                let Some(Waiter::EpochKey { reply, .. }) = self.waiters.remove(&ask.call()) else {
                    unreachable!("an epoch key is waited for until it is answered");
                };
                if reply.send(None).is_err() {
                    tracing::debug!("the asker dropped its epoch-key read");
                }
            }
        }
    }

    /// The machine of `who`, made if there is none.
    fn lane(&mut self, who: IndividualId) -> &mut Lane {
        let next = self.lanes.len() as u64 + 1;
        let now = (self.clock)();
        let boundary = &self.boundary;
        let frozen = &self.frozen;
        let prekey_reads = &mut self.prekey_reads;
        let reach_wanted = &mut self.reach_wanted;
        self.lanes.entry(who).or_insert_with(|| {
            let mut lane_boundary = boundary.clone();
            if frozen
                .lock()
                .expect("never held across a panic")
                .contains(&who)
            {
                lane_boundary.prekey_floor = 0;
            }
            prekey_reads.push(who);
            *reach_wanted = true;
            Lane {
                // a call id is below 2^40 of the machine's own, so no two machines share one
                machine: KeyhiveBoundary::new(lane_boundary).numbering_calls_from(next << 40),
                last: now,
                open: false,
            }
        })
    }

    /// A call that needs `who`'s instance is about to be issued: if the instance may not be open,
    /// the loop opens it before the call is polled, which is the only place an instance is opened
    /// that no locked operation is opening, so none is opened twice.
    fn mark_open(&mut self, who: IndividualId) {
        let lane = self.lane(who);
        if !std::mem::replace(&mut lane.open, true) {
            self.to_open.push(who);
        }
    }

    /// Close the instances that have been idle for [`Config::idle`], with nothing of their machine
    /// in flight or waiting.
    fn close_idle(&mut self, now: Instant) {
        if self.lock.holder.is_some() || !self.lock.waiting.is_empty() {
            return;
        }
        for (who, lane) in &mut self.lanes {
            if lane.open && lane.machine.is_quiescent() && now >= lane.last + self.idle {
                self.hive.close(*who);
                lane.machine.instance_lost();
                lane.open = false;
                self.siblings.set_pending(*who, false);
            }
        }
    }

    /// When time must pass for a machine to act, or an instance to be closed.
    fn next_due(&self) -> Option<Instant> {
        self.lanes
            .values()
            .filter_map(|lane| {
                let closing =
                    (lane.open && lane.machine.is_quiescent()).then(|| lane.last + self.idle);
                [lane.machine.next_due(), closing]
                    .into_iter()
                    .flatten()
                    .min()
            })
            .min()
    }

    fn ask(&mut self) -> u64 {
        self.next_ask += 1;
        self.next_ask
    }

    fn name(&mut self, doc: DocId, keyhive_doc: DocumentId, reply: oneshot::Sender<()>) {
        // the machines hold one copy of a document per instance and one Document per document: a
        // second name for it would be told by an eviction of the one, never of the other
        assert!(
            self.names
                .doc_of(keyhive_doc)
                .is_none_or(|named| named == doc),
            "a keyhive document has one name"
        );
        let old = self.hold_name(doc, keyhive_doc);
        assert!(
            old.is_none_or(|old| old == keyhive_doc),
            "a document keeps its keyhive document"
        );
        if reply.send(()).is_err() {
            tracing::debug!("the namer dropped its wait");
        }
    }

    /// Hold `doc`'s name from now on, answering the one it had.
    ///
    /// The first time, an instance may hold the document already: a locked operation loads what
    /// the events it takes in are about, named or not. Its report could not list the document (it
    /// lists names), so the instance's machine takes it for not loaded, and a sibling's commit that
    /// moved the document since did not evict it. Left there, that copy would be used as it is for
    /// good: the machine ignores an eviction of what it does not hold, and keyhive hydrates only
    /// what it has not loaded. The loop evicts it before any call that can name the document is
    /// polled. An instance whose machine holds the document (its founder's) is current and keeps it.
    ///
    /// No run is in flight: a name that arrives during one waits for its end.
    fn hold_name(&mut self, doc: DocId, keyhive_doc: DocumentId) -> Option<DocumentId> {
        let old = Arc::make_mut(&mut self.names).insert(doc, keyhive_doc);
        if old.is_none() {
            let unaware = self
                .lanes
                .iter()
                .filter(|(_, lane)| !lane.machine.holds(doc))
                .map(|(who, _)| (*who, keyhive_doc));
            self.named_after_load.extend(unaware);
        }
        old
    }

    fn apply_deferred_names(&mut self) {
        for (doc, keyhive_doc, reply) in std::mem::take(&mut self.deferred) {
            self.name(doc, keyhive_doc, reply);
        }
    }

    /// Start encrypting `plains` of `doc` as `by`, answered through `reply`.
    fn prepare_encrypt(
        &mut self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
        reply: oneshot::Sender<Result<crate::cipher::Prepared, crate::cipher::Refused>>,
    ) {
        let call = self.ask();
        self.waiters.insert(call, Waiter::Encrypt(reply));
        // the machine carries the requests as the opaque bytes it is told to encrypt
        self.lane(by).machine.prepare_encrypt(
            call,
            doc,
            plains.into_iter().map(codec::encode_plain).collect(),
        );
    }

    /// Start reading the ephemeral key of `epoch` (or the current one) of `doc` for `by`.
    fn epoch_key(
        &mut self,
        doc: DocId,
        by: IndividualId,
        epoch: Option<EpochId>,
        reply: oneshot::Sender<Option<EpochKey>>,
    ) {
        // a document the hub has not yet named to the driver holds no key: the ephemeral
        // side asks as soon as the directory lists it, which can be before the hub reads it
        let Some(&keyhive_doc) = self.names.by_id.get(&doc) else {
            if reply.send(None).is_err() {
                tracing::debug!("the asker dropped its epoch-key read");
            }
            return;
        };
        let view = (by, keyhive_doc);
        let hit = match epoch {
            None => self.keys.current(view),
            Some(epoch) => self.keys.of(view, epoch),
        };
        if hit.is_some() {
            // a key the loop already holds is no keyhive call
            if reply.send(hit).is_err() {
                tracing::debug!("the asker dropped its epoch-key read");
            }
            return;
        }
        let call = self.ask();
        self.waiters.insert(
            call,
            Waiter::EpochKey {
                view,
                current: epoch.is_none(),
                generation: self.keys.generation(view),
                reply,
            },
        );
        // whose instance answers (and whether `by` may ask at all) is chosen before the
        // machines are flushed
        self.unrouted.push(Unrouted::EpochKey {
            call,
            doc,
            keyhive: keyhive_doc,
            by,
            epoch,
        });
    }

    fn input(&mut self, input: Input) {
        self.observer.record("keyhive.input", &input);
        match input {
            Input::Name {
                doc,
                keyhive_doc,
                reply,
            } => {
                if self.running.is_some() {
                    self.deferred.push((doc, keyhive_doc, reply));
                } else {
                    self.name(doc, keyhive_doc, reply);
                }
            }
            Input::PrepareEncrypt {
                doc,
                by,
                plains,
                reply,
            } => self.prepare_encrypt(doc, by, plains, reply),
            Input::Decrypt {
                doc,
                payload,
                reply,
            } => {
                let call = self.ask();
                self.waiters.insert(call, Waiter::Decrypt(reply));
                let keyhive = self.names.keyhive(doc);
                // a checkpoint's author is chosen afresh every time; a decryption goes to the
                // individual chosen for the document until a run lands or the individuals change
                match self.readers.get(&keyhive).copied() {
                    Some(who) if !codec::is_cover(&payload) => {
                        self.lane(who).machine.decrypt(call, doc, payload);
                    }
                    _ => self.unrouted.push(Unrouted::Decrypt {
                        call,
                        doc,
                        keyhive,
                        payload,
                    }),
                }
            }
            Input::EpochKey {
                doc,
                by,
                epoch,
                reply,
            } => self.epoch_key(doc, by, epoch, reply),
            Input::Serve { by, request, reply } => {
                let call = self.ask();
                self.waiters.insert(call, Waiter::Serve(reply));
                self.lane(by).machine.serve(call, request);
            }
            Input::Settle { token, applied } => {
                let who = *self
                    .owners
                    .get(&token)
                    .expect("a preparation settled was made by a machine");
                if !applied {
                    // A dropped preparation may be of a commit that landed (its outcome was lost):
                    // its rows then hold the rotation, which the writer's machine reads again from
                    // (cipher law 9) and so must every sibling that holds the document at the epoch
                    // before. One whose commit did not land costs the siblings a reload.
                    for doc in self.rotating.remove(&token).unwrap_or_default() {
                        self.keys.forget_everywhere(doc);
                        self.committed(who, Touch::Rotated(doc));
                    }
                }
                self.lane(who).machine.settle_encrypt(token, applied);
                // an applied preparation's keyhive state is consumed by its apply, a dropped
                // one's by its drop: either way the machine's commands say when
            }
            Input::Locked {
                by,
                op,
                attached,
                reply,
            } => {
                let ticket = self.ask();
                match (&op, attached) {
                    (LockedOp::Batch { .. }, attached) => {
                        // A batch names no document it could be kept by, so its attachment waits
                        // in the order the individual's machine queues its operations in (a
                        // lane's queue is first in, first out, and its runs take their
                        // attachments in the same order).
                        self.batches
                            .entry(by)
                            .or_default()
                            .push_back(attached.map(|attached| *attached).unwrap_or_default());
                    }
                    (LockedOp::Found { doc: Some(doc), .. }, Some(attached)) => {
                        // kept by the name the founding is made under, which names no other
                        // operation, until its run takes it
                        let held = self.attached.insert(*doc, *attached);
                        assert!(held.is_none(), "a document is founded once at a time");
                    }
                    (_, None) => {}
                    (_, Some(_)) => {
                        panic!("a first history and a plan's writes come with a document founding")
                    }
                }
                self.waiters.insert(ticket, Waiter::Locked(reply));
                self.lane(by).machine.locked(ticket, op);
            }
            Input::IndividualsChanged => self.readers.clear(),
            Input::Evict(doc) => {
                // every instance may hold the document as it was
                for lane in self.lanes.values_mut() {
                    lane.machine.evict(doc);
                }
            }
            Input::SessionOpened {
                session,
                principal,
                by,
            } => {
                self.sessions.insert(session, (principal, by));
                self.lane(by).machine.session_opened(session);
            }
            Input::SessionClosed(session) => {
                let (_, by) = self
                    .sessions
                    .remove(&session)
                    .expect("a session that closes was open");
                self.lane(by).machine.session_closed(session);
            }
            Input::Barrier(reply) => {
                // behind every notice this loop has sent: the channel is in order
                self.notices
                    .try_send(Notice::Barrier(reply))
                    .expect("the hub outlives the keyhive driver");
            }
        }
    }

    /// Report an outcome to the machine that issued the call, once.
    fn feed(&mut self, done: Done) {
        self.observer.record("keyhive.done", &done);
        let Done { who, call, answer } = done;
        match answer {
            Answer::Hydrate(result) => {
                self.shared_out -= 1;
                let ended = self.ended(result);
                self.lane(who).machine.hydrated(call, ended);
            }
            Answer::Encrypt(result) => {
                self.shared_out -= 1;
                // the machine's token for the preparation is this call's id
                let result = result.map(|(prepared, held)| {
                    self.held.insert(call, held);
                    self.owners.insert(call, who);
                    prepared
                });
                let ended = self.ended(result);
                self.lane(who).machine.encrypted(call, ended);
            }
            Answer::Decrypt(result) => {
                self.shared_out -= 1;
                // the machine's answer carries the plaintext, so whether there was a key travels
                // inside it
                let ended = self.ended(result);
                self.lane(who).machine.decrypted(call, ended);
            }
            Answer::EpochKey(result) => {
                self.shared_out -= 1;
                let ended = self.ended(result);
                self.lane(who).machine.epoch_keyed(call, ended);
            }
            Answer::Serve(result) => {
                self.shared_out -= 1;
                let ended = self.ended(result);
                self.lane(who).machine.served(call, ended);
            }
            Answer::Apply(result) => {
                self.shared_out -= 1;
                // the rotation is the document's current epoch now, applied or refused (a refused
                // apply reloads the document from rows that hold it)
                let rotated = self.applying.remove(&call).unwrap_or_default();
                for doc in &rotated {
                    self.keys.forget_everywhere(*doc);
                }
                // the commit landed before the apply, so its rows hold the rotation and the
                // siblings read it, whatever the apply's outcome
                for doc in rotated {
                    self.committed(who, Touch::Rotated(doc));
                }
                let ended = self.ended(result);
                self.lane(who).machine.applied(call, ended);
            }
            Answer::Prekeys(result) => {
                self.shared_out -= 1;
                match result {
                    Ok(left) => self.lane(who).machine.prekeys_remaining(left),
                    // the individual is not usable now: its first locked operation reports
                    // what it has
                    Err(
                        Fail::Refused
                        | Fail::Stale(_)
                        | Fail::RowsAborted
                        | Fail::Membership(_)
                        | Fail::Founding(_)
                        | Fail::Denied(_)
                        | Fail::Keys,
                    ) => {}
                    Err(Fail::Store(cause)) => {
                        self.cause.get_or_insert(cause);
                        self.failed_during = Some(Step::Hydrate);
                    }
                }
            }
            Answer::Begin(result) => {
                let ended = self.ended(result);
                self.lane(who).machine.began(call, ended);
            }
            Answer::Reach(result) => {
                self.shared_out -= 1;
                self.reached(result);
            }
            Answer::Run(result) => {
                let result = result.map(|ran| {
                    self.ran_reach = ran.landed.reach;
                    self.ran_waiting = ran.landed.waiting;
                    self.ran_applied = ran.landed.applied;
                    self.moved = ran.moved;
                    self.founded = ran.founded;
                    self.founded_names = ran.naming;
                    self.founded_groups = ran.groups;
                    ran.report
                });
                let ended = self.ended(result);
                self.lane(who).machine.ran(call, ended);
            }
            Answer::Commit(result) => {
                self.running = None;
                let result = result.map(|executed| self.executed = executed);
                let moved = std::mem::take(&mut self.moved);
                // from here the machines may ask about the founded documents
                if result.is_ok() && !self.founded_names.is_empty() {
                    for (doc, keyhive_doc) in std::mem::take(&mut self.founded_names) {
                        self.hold_name(doc, keyhive_doc);
                    }
                    self.lane(who);
                }
                if result.is_ok() {
                    for doc in &moved {
                        self.keys.forget_everywhere(self.names.keyhive(*doc));
                    }
                }
                if result.is_ok() {
                    self.run_landed(who, moved);
                } else {
                    self.ran_reach = None;
                }
                self.apply_deferred_names();
                let ended = self.ended(result);
                self.lane(who).machine.committed(call, ended);
            }
            Answer::Rollback(result) => {
                self.running = None;
                // a rolled back run installs nothing
                self.ran_reach = None;
                self.ran_waiting = false;
                self.ran_applied = false;
                self.apply_deferred_names();
                let ended = self.ended(result);
                self.lane(who).machine.rolled_back(call, ended);
            }
            Answer::Reopen(opened) => {
                // the instances are new: whatever was prepared on the old ones is gone, and the keys
                // they read are of epochs that may not be current
                self.rotating.clear();
                self.readers.clear();
                self.keys.forget_all();
                // every instance went with the failed one, so every machine that had one is
                // told; the machine of the failed operation hears the answer to its command
                for other in opened.into_iter().filter(|other| *other != who) {
                    let lane = self.lane(other);
                    lane.machine.instance_lost();
                    lane.open = false;
                }
                self.lane(who).open = false;
                self.lane(who).machine.reopened(call, Ended::Done(()));
            }
            Answer::Eligible(result) => {
                self.aborts.finish(&call);
                let ended = self.ended(result);
                self.lane(who).machine.eligible(call, ended);
            }
            Answer::Cancelled => {
                self.aborts.finish(&call);
                self.lane(who).machine.eligible(call, Ended::Cancelled);
            }
        }
    }

    /// What a commit of `who` means for its siblings: the one mechanism of local sibling sync.
    ///
    /// The events are in the shared rows already, so a sibling is asked for what its own memory
    /// lacks, and only if the commit concerns it (see [`Siblings`]): its views of what moved are
    /// forgotten, so the next use loads them from the rows, and the hub is told the views moved so
    /// that one parked for the key tries again; the events are queued for its sessions to offer
    /// their peers (a sibling is a peer's only path, by its standing, whether or not it has a
    /// view); and a sibling whose open instance holds waiting events replays them, queued behind
    /// this commit, since what they wait for may have landed.
    fn committed(&mut self, who: IndividualId, touch: Touch) {
        match touch {
            Touch::Run { moved, applied } => {
                // a run may change who stands over a document or holds a leaf of it
                self.readers.clear();
                if !moved.is_empty() {
                    // The documents this run moved are moved in every other individual's instance
                    // too, which holds the document as it was (a preparation made on the old state
                    // is stale at its commit, and made again after this).
                    for (by, lane) in &mut self.lanes {
                        if *by != who {
                            for doc in &moved {
                                lane.machine.evict(*doc);
                            }
                        }
                    }
                    // the hub outlives the driver, so a closed channel is a bug
                    self.notices
                        .try_send(Notice::EpochMoved { docs: moved })
                        .expect("the hub outlives the keyhive driver");
                }
                if applied {
                    self.retry_waiting(who);
                }
            }
            Touch::Rotated(doc) => {
                // A write of `who` landed with a CGKA update of `doc`: its leaf rotated, and the
                // content it wrote is under a secret only its own instance holds. The other
                // individuals' instances hold the document as it was, so they cannot open that
                // content.
                if let Some(named) = self.names.doc_of(doc) {
                    let mut held = false;
                    for (by, lane) in &mut self.lanes {
                        if *by != who && lane.machine.holds(named) {
                            lane.machine.evict(named);
                            held = true;
                        }
                    }
                    // the document's one machine told the hub about its own write; it is told of
                    // the move only when a sibling instance held the document as it was
                    if held {
                        self.notices
                            .try_send(Notice::EpochMoved { docs: vec![named] })
                            .expect("the hub outlives the keyhive driver");
                    }
                }
                self.retry_waiting(who);
            }
            Touch::Events(events) => {
                let touched = hive::sibling::touched(&self.hive, &events);
                let mut concerned = self.siblings.standing_over(&touched);
                concerned.remove(&who);
                for sibling in concerned {
                    if let Some(lane) = self.lanes.get_mut(&sibling)
                        && lane.machine.has_sessions()
                    {
                        lane.machine.told_by_sibling(&events);
                    }
                }
            }
        }
    }

    /// The shared-lock read of every individual's reach came back (see [`Siblings`]).
    fn reached(&mut self, result: Result<BTreeMap<IndividualId, BTreeSet<Identifier>>, Fail>) {
        match result {
            Ok(reach) => {
                self.reach_covers = reach.keys().copied().collect();
                self.siblings.install(reach);
            }
            Err(Fail::Store(cause)) => {
                self.cause.get_or_insert(cause);
                self.failed_during = Some(Step::Hydrate);
            }
            // read under the shared lock of a hive that is not refusing: ask again
            Err(
                Fail::Refused
                | Fail::Stale(_)
                | Fail::RowsAborted
                | Fail::Membership(_)
                | Fail::Founding(_)
                | Fail::Denied(_)
                | Fail::Keys,
            ) => self.reach_wanted = true,
        }
    }

    /// The locked run of `who` committed: what it rebuilt of the sibling index is installed
    /// first, so that the commit's touch is looked up in an index that is current for it, and
    /// then its siblings are told what it moved.
    fn run_landed(&mut self, who: IndividualId, moved: Vec<DocId>) {
        let waiting = std::mem::take(&mut self.ran_waiting);
        let applied = std::mem::take(&mut self.ran_applied);
        if let Some(reach) = self.ran_reach.take() {
            match reach {
                hive::sibling::ReachUpdate::Full(reach) => {
                    self.reach_covers = reach.keys().copied().collect();
                    self.siblings.install(reach);
                }
                hive::sibling::ReachUpdate::Delta(pairs) => {
                    self.siblings.extend(pairs);
                }
            }
        }
        self.siblings.set_pending(who, waiting);
        self.committed(who, Touch::Run { moved, applied });
    }

    /// Queue a replay of the waiting events of every sibling of `but` whose open instance holds
    /// some.
    fn retry_waiting(&mut self, but: IndividualId) {
        let waiting: Vec<IndividualId> = self
            .siblings
            .with_pending()
            .filter(|sibling| *sibling != but)
            .collect();
        for sibling in waiting {
            if let Some(lane) = self.lanes.get_mut(&sibling)
                && lane.open
            {
                lane.machine.retry_waiting();
            }
        }
    }

    /// What a locked run of `who` is given: the op, every document the machines know, the
    /// transaction to write into, and what the sibling index holds now.
    fn run_inputs(
        &self,
        op: Option<LockedOp>,
        refill: bool,
        attached: Attached,
    ) -> Box<hive::RunInputs> {
        Box::new(hive::RunInputs {
            op,
            refill,
            named: Arc::clone(&self.names),
            attached,
            index: hive::sibling::Index {
                ours: self.lanes.keys().copied().collect(),
                known: self.reach_known(),
                believed: self.believed(),
            },
        })
    }

    /// Whether the index covers every individual that has a machine.
    fn reach_known(&self) -> bool {
        !self.reach_wanted && self.reach_covers.len() == self.lanes.len()
    }

    /// What the index holds, to be checked against a rebuild (a test world's law, skipped once the
    /// index grows to census scale so scale tests measure the incremental path).
    fn believed(&self) -> Option<BTreeMap<IndividualId, BTreeSet<Identifier>>> {
        #[cfg(test)]
        if self.reach_known() && self.siblings.entry_count() <= 256 {
            assert!(
                self.siblings.inverse_agrees(),
                "the index agrees with itself"
            );
            return Some(self.siblings.reach().clone());
        }
        None
    }

    fn ended<T>(&mut self, result: Result<T, Fail>) -> Ended<T> {
        match result {
            Ok(value) => Ended::Done(value),
            Err(Fail::Refused) => Ended::Refused,
            Err(Fail::Stale(doc)) => {
                self.stopped = Some(Stopped::Stale(doc));
                Ended::Refused
            }
            Err(Fail::RowsAborted) => {
                self.stopped = Some(Stopped::RowsAborted);
                Ended::Refused
            }
            Err(Fail::Membership(at)) => {
                self.stopped = Some(Stopped::Membership(at));
                Ended::Refused
            }
            Err(Fail::Founding(at)) => {
                self.stopped = Some(Stopped::Founding(at));
                Ended::Refused
            }
            Err(Fail::Denied(doc)) => {
                self.stopped = Some(Stopped::Denied(doc));
                Ended::Refused
            }
            Err(Fail::Keys) => {
                self.stopped = Some(Stopped::Keys);
                Ended::Refused
            }
            Err(Fail::Store(cause)) => {
                self.cause.get_or_insert(cause);
                Ended::StoreFailed
            }
        }
    }

    /// Answer the caller or asker a command that ends a request of theirs.
    fn answer(&mut self, command: Command) {
        match command {
            Command::Encrypted { call, outcome, .. } => {
                let Some(Waiter::Encrypt(reply)) = self.waiters.remove(&call) else {
                    panic!("an encryption is answered to its asker");
                };
                let answer = match outcome {
                    Outcome::Done(batch) => {
                        let held = self
                            .held
                            .remove(&batch.token)
                            .expect("an encryption that is done left its rows");
                        // a rotation changes the document's current epoch once it is applied; a read
                        // before then answers the old one, so the current key is forgotten now and
                        // again when the apply ends
                        let rotates: Vec<DocumentId> =
                            held.rows.cgka_ops.iter().map(|(doc, _)| *doc).collect();
                        for doc in &rotates {
                            self.keys.forget_everywhere(*doc);
                        }
                        if !rotates.is_empty() {
                            self.rotating.insert(batch.token, rotates);
                        }
                        Ok(crate::cipher::Prepared {
                            token: batch.token,
                            ciphertexts: batch.ciphertexts,
                            epoch: batch.epoch,
                            pcs_update_hashes: held.pcs_update_hashes,
                            rows: held.rows,
                            fragments: held.fragments,
                        })
                    }
                    Outcome::Failed => Err(crate::cipher::Refused),
                    other => panic!("an encryption is done or failed: {other:?}"),
                };
                // The asker dropped its future (it was cancelled): a preparation nobody
                // will commit is dropped, and nothing else is owed.
                if let Err(Ok(prepared)) = reply.send(answer) {
                    let who = *self
                        .owners
                        .get(&prepared.token)
                        .expect("a preparation answered was made by a machine");
                    self.lane(who).machine.settle_encrypt(prepared.token, false);
                }
            }
            Command::Decrypted { call, outcome, .. } => {
                let Some(Waiter::Decrypt(reply)) = self.waiters.remove(&call) else {
                    panic!("a decryption is answered to its asker");
                };
                let answer = match outcome {
                    Outcome::Done(payload) => Ok(payload),
                    Outcome::Failed => Err(crate::cipher::Refused),
                    other => panic!("a decryption is done or failed: {other:?}"),
                };
                // a dropped asker has no use for the plaintext
                if reply.send(answer).is_err() {
                    tracing::debug!(call, "the asker dropped its decryption");
                }
            }
            Command::EpochKeyed { call, outcome } => {
                let Some(Waiter::EpochKey {
                    view,
                    current,
                    generation,
                    reply,
                }) = self.waiters.remove(&call)
                else {
                    panic!("an epoch-key read is answered to its asker");
                };
                let answer = match outcome {
                    Outcome::Done(key) => key.map(|bytes| {
                        let keyed = codec::decode_epoch_key(&bytes);
                        self.keys.fill(view, &keyed, current, generation);
                        keyed
                    }),
                    Outcome::Failed => panic!("keyhive never refuses an epoch-key read"),
                    other => panic!("an epoch-key read is done or failed: {other:?}"),
                };
                // a dropped asker has no use for the key
                if reply.send(answer).is_err() {
                    tracing::debug!(call, "the asker dropped its epoch-key read");
                }
            }
            Command::Served { call, outcome } => {
                let Some(Waiter::Serve(reply)) = self.waiters.remove(&call) else {
                    panic!("a serve is answered to its asker");
                };
                let answer = match outcome {
                    Outcome::Done(served) => Ok(served),
                    Outcome::Failed => Err(crate::cipher::Refused),
                    other => panic!("a serve is done or failed: {other:?}"),
                };
                // a dropped asker has no use for the answer
                if reply.send(answer).is_err() {
                    tracing::debug!(call, "the asker dropped its serve");
                }
            }
            Command::Reply { ticket, result } => {
                let Some(Waiter::Locked(reply)) = self.waiters.remove(&ticket) else {
                    panic!("a locked operation is answered to its caller");
                };
                // what a founding made goes to its caller with the verdict, and only with a good one
                let founded = std::mem::take(&mut self.founded);
                self.founded_names.clear();
                let groups = std::mem::take(&mut self.founded_groups);
                let executed = self.executed.take();
                let stopped = self.stopped.take();
                let answer = match result {
                    Ok(()) => Ok(Committed {
                        founded,
                        groups,
                        executed,
                    }),
                    Err(Refused) => Err(stopped.unwrap_or(Stopped::Refused)),
                };
                // a dropped caller has no use for the verdict
                if reply.send(answer).is_err() {
                    tracing::debug!(ticket, "the caller dropped its locked operation");
                }
            }

            other => unreachable!("not an answer: {other:?}"),
        }
    }

    /// Give the lock to the machine that has waited longest, if no keyhive call of any machine is
    /// out and no one holds it. Whether one was granted.
    fn grant_lock(&mut self) -> bool {
        if self.lock.holder.is_some() || self.shared_out != 0 {
            return false;
        }
        let Some((who, call)) = self.lock.waiting.pop_front() else {
            return false;
        };
        self.hive.acquire_lock();
        self.lock.holder = Some(who);
        self.lane(who).machine.lock_acquired(call);
        true
    }

    /// Whether `who`'s machine may issue commands now: while a locked operation runs only its
    /// machine does, and while some are waiting only theirs, so no keyhive call starts that the
    /// lock would then have to wait for.
    fn may_flush(&self, who: IndividualId) -> bool {
        match self.lock.holder {
            Some(holder) => holder == who,
            None => {
                self.lock.waiting.is_empty() || self.lock.waiting.iter().any(|(by, _)| *by == who)
            }
        }
    }

    /// Take the machines' commands until they owe none: the answers to callers and the hub go
    /// out now, a document to evict goes into `evictions` (the loop runs those before any call
    /// of the batch is polled, which keeps a hydration after an eviction after it), and the
    /// calls come back for the pool. `Some` is the step a trap happened in, which ends the loop.
    fn flush(
        &mut self,
        evictions: &mut Vec<(IndividualId, DocumentId)>,
    ) -> (Vec<BoxFuture<'static, Done>>, Option<Step>) {
        let mut issued = Vec::new();
        let mut cmds = Vec::new();
        loop {
            if let Some(during) = self.failed_during.take() {
                return (issued, Some(during));
            }
            let mut progressed = self.grant_lock();
            if self.lock.holder.is_none() && self.lock.waiting.is_empty() {
                for who in std::mem::take(&mut self.prekey_reads) {
                    let call = self.ask();
                    self.shared_out += 1;
                    self.mark_open(who);
                    issued.push(
                        call_hive(Arc::clone(&self.hive), who, call, Call::Prekeys(who)).boxed(),
                    );
                    progressed = true;
                }
                if std::mem::take(&mut self.reach_wanted) {
                    let ours: Vec<IndividualId> = self.lanes.keys().copied().collect();
                    if let Some(who) = ours.first().copied() {
                        let call = self.ask();
                        self.shared_out += 1;
                        issued.push(
                            call_hive(Arc::clone(&self.hive), who, call, Call::Reach(ours)).boxed(),
                        );
                        progressed = true;
                    }
                }
            }
            let whos: Vec<IndividualId> = self.lanes.keys().copied().collect();
            for who in whos {
                if !self.may_flush(who) {
                    continue;
                }
                let now = (self.clock)();
                let lane = self.lanes.get_mut(&who).expect("listed above");
                lane.machine.flush(now, &mut cmds);
                if cmds.is_empty() {
                    continue;
                }
                progressed = true;
                lane.last = now;
                for cmd in std::mem::take(&mut cmds) {
                    if let Some(during) = self.command(who, cmd, &mut issued, evictions) {
                        return (issued, Some(during));
                    }
                }
            }
            if !progressed {
                return (issued, None);
            }
        }
    }

    fn begin_call(&self, who: IndividualId, batch: bool) -> Call {
        // Only a batch with unsealed parts may need to read sibling predecessor keys
        // before opening the writer transaction.
        let adopt_predecessors = batch
            && self
                .batches
                .get(&who)
                .and_then(VecDeque::front)
                .is_some_and(|attached| !attached.unsealed.is_empty());
        Call::Begin {
            who,
            adopt_predecessors,
        }
    }

    /// Carry out one command of `who`'s machine. `Some` is a trap.
    fn command(
        &mut self,
        who: IndividualId,
        cmd: Command,
        issued: &mut Vec<BoxFuture<'static, Done>>,
        evictions: &mut Vec<(IndividualId, DocumentId)>,
    ) -> Option<Step> {
        self.observer.record("keyhive.command", &(who, &cmd));
        let (id, work, shared) = match cmd {
            Command::Hydrate { call, doc } => (
                call,
                Call::Hydrate {
                    who,
                    doc: self.names.keyhive(doc),
                },
                true,
            ),
            Command::Encrypt { call, doc, changes } => (
                call,
                Call::Encrypt {
                    who,
                    doc: self.names.keyhive(doc),
                    payloads: changes,
                },
                true,
            ),
            Command::Decrypt { call, doc, payload } => (
                call,
                Call::Decrypt {
                    who,
                    doc: self.names.keyhive(doc),
                    payload,
                },
                true,
            ),
            Command::EpochKey { call, doc, epoch } => (
                call,
                Call::EpochKey {
                    who,
                    doc: self.names.keyhive(doc),
                    epoch,
                },
                true,
            ),
            Command::Serve { call, request } => (call, Call::Serve { who, request }, true),
            Command::ApplyEncrypt { call, token } => {
                self.applying
                    .insert(call, self.rotating.remove(&token).unwrap_or_default());
                (call, Call::Apply(token), true)
            }
            Command::DropEncrypt { token } => {
                self.hive.drop_prepared(token);
                self.owners.remove(&token);
                return None;
            }
            Command::Evict { doc } => {
                self.keys.forget((who, self.names.keyhive(doc)));
                evictions.push((who, self.names.keyhive(doc)));
                return None;
            }
            Command::AcquireLock { call } => {
                self.lock.waiting.push_back((who, call));
                return None;
            }
            Command::Begin { call, batch } => (call, self.begin_call(who, batch), false),
            Command::Run { call, op, refill } => {
                self.running = Some(who);
                let attached = match &op {
                    Some(LockedOp::Found { doc: Some(doc), .. }) => {
                        self.attached.remove(doc).unwrap_or_default()
                    }
                    Some(LockedOp::Batch { .. }) => self
                        .batches
                        .get_mut(&who)
                        .and_then(VecDeque::pop_front)
                        .expect("a batch's run takes the attachment its request left"),
                    _ => Attached::default(),
                };
                (
                    call,
                    Call::Run {
                        who,
                        inputs: self.run_inputs(op, refill, attached),
                    },
                    false,
                )
            }
            Command::Commit { call } => (call, Call::Commit, false),
            Command::Rollback { call } => (call, Call::Rollback, false),
            Command::Reopen { call } => (call, Call::Reopen, false),
            Command::ReleaseLock => {
                self.hive.release_lock();
                assert_eq!(
                    self.lock.holder.take(),
                    Some(who),
                    "the lock is released by the machine that holds it"
                );
                return None;
            }
            Command::Eligible {
                call,
                session,
                events,
            } => {
                let principal = self
                    .sessions
                    .get(&session)
                    .expect("a session is asked about while it is open")
                    .0;
                let eligible = self.aborts.track(
                    call,
                    call_hive(
                        Arc::clone(&self.hive),
                        who,
                        call,
                        Call::Eligible { principal, events },
                    ),
                    Done {
                        who,
                        call,
                        answer: Answer::Cancelled,
                    },
                );
                issued.push(eligible.boxed());
                return None;
            }
            Command::Notify { session, events } => {
                // the hub outlives the driver, so a closed channel is a bug
                self.notices
                    .try_send(Notice::Notify { session, events })
                    .expect("the hub outlives the keyhive driver");
                return None;
            }
            Command::Told { events } => {
                self.committed(who, Touch::Events(events));
                return None;
            }
            Command::Cancel { call } => {
                self.aborts.cancel(&call);
                return None;
            }
            answer @ (Command::Encrypted { .. }
            | Command::Decrypted { .. }
            | Command::EpochKeyed { .. }
            | Command::Served { .. }
            | Command::Reply { .. }) => {
                self.answer(answer);
                return None;
            }
            Command::Trap { during } => return Some(during),
        };
        if shared {
            self.shared_out += 1;
        }
        // any call but an eligibility question or a commit's end may open the instance
        if !matches!(work, Call::Commit | Call::Rollback | Call::Reopen) {
            self.mark_open(who);
        }
        issued.push(call_hive(Arc::clone(&self.hive), who, id, work).boxed());
        None
    }
}
