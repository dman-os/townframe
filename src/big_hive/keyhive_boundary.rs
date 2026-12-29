//! The Keyhive boundary: the policy around the one keyhive instance, as a pure state machine.
//! Everything big_hive does with keyhive goes through here, so the rules about when keyhive may
//! be called live in one place and can be tested without keyhive, SQLite or a clock.
//!
//! # What it is, and what it is not
//!
//! Like the [Document machine](crate::document) and the [Write coordinator](crate::coordinator)
//! it is sans-IO: no awaits, no IO, no channels, no locks, no spawning, no randomness. Every input
//! is a method; everything it wants done leaves as a [`Command`] from the next
//! [`KeyhiveBoundary::flush`], which is also the only place the clock is read. A driver owns it,
//! runs the commands (keyhive calls, the transaction, Keyline reads) and reports each answer
//! back through the input that names it. Keyhive calls, transactions and store reads are
//! therefore abstract commands here, and the real keyhive is never needed to test the policy.
//!
//! The "keyhive lock" is not a lock in the machine. It is a rule about which commands may be
//! outstanding together, and the machine never issues two commands that break it. The driver
//! still takes its real lock ([`Command::AcquireLock`]) because other tasks read keyhive too.
//!
//! # The two kinds of work
//!
//! **The encryption path** (shared lock). A Document or the coordinator asks
//! [`KeyhiveBoundary::prepare_encrypt`]; the machine hydrates the document if it is not loaded,
//! issues [`Command::Encrypt`] and answers [`Command::Encrypted`]. Encrypting changes no memory
//! in keyhive. The caller commits the change with its other rows and then reports the result with
//! [`KeyhiveBoundary::settle_encrypt`]: `applied` (the commit landed, so keyhive applies the
//! preparation) or dropped. Encryptions for different documents run at the same time.
//!
//! The shared lock covers each keyhive call itself (`Encrypt`, `Decrypt`, `ApplyEncrypt`,
//! `Hydrate`) and nothing longer: a prepared encryption waiting for its commit holds no lock,
//! so a membership change does not wait for plans to commit. Safety is validated at the commit
//! instead (optimistic concurrency). [`Command::Encrypted`] carries the document's key epoch
//! the encryption was made under ([`EncryptedBatch::epoch`]), a per-document CGKA version that
//! the store bumps whenever a CGKA op for the document is appended. The epoch flows into the
//! plan's `if_epoch`, the commit executor checks each plan document's epoch against it, and a
//! plan whose epoch has moved fails as stale and is prepared again. That is what keeps a key prepared before a removal from landing after it. Apply
//! happens after the commit, so a locked operation may have run in between: then the apply is
//! refused as stale and the document is evicted, so keyhive reloads it from the rows. If the
//! instance was reopened in between, the preparation is gone with it and nothing is applied.
//!
//! **Decryption** (shared lock) is the same kind of keyhive call: [`KeyhiveBoundary::decrypt`]
//! hydrates the document if it is not loaded, issues [`Command::Decrypt`] and answers
//! [`Command::Decrypted`]. It holds the shared lock only while the call is out, because it
//! prepares nothing that a later commit settles.
//!
//! **Ephemeral keys** (shared lock) are read the same way: [`KeyhiveBoundary::epoch_key`] hydrates
//! the document, issues [`Command::EpochKey`] and answers [`Command::EpochKeyed`]. The key an
//! ephemeral message is sealed under comes from the document's group secret, so a sender asks for
//! the current epoch (`None`) and a receiver for the epoch a message names. The call reads keyhive
//! and changes none of its CGKA, so it prepares nothing and holds the lock only while out. The
//! answer is `None` when keyhive holds no key for the epoch, which is how a document that has had
//! no write since its last membership change reads: not an error, and no rotation (a rotation is
//! a CGKA operation and commits with a write). The model's decryption slot stands for either
//! read, since the machine treats them alike.
//!
//! **One machine per individual.** A hive that acts as several individuals runs one machine for
//! each (the driver's loop owns them), over keyhive instances that share one Keyline store. The
//! machine is the same whichever it is, and its laws are about its individual's instance. What
//! crosses machines is the driver's (one exclusive lock over all of them, and every instance
//! reopened when a locked operation fails), and reaches a machine as one input,
//! [`KeyhiveBoundary::instance_lost`]: the instance its calls run on was replaced, or closed
//! because it was idle, so what was prepared on it is lost and no document is loaded. It is only
//! ever given with no keyhive call of this machine out, which is law 3 of the instance it ran on.
//!
//! **Serving** (shared lock) is how a peer's keyhive round reads our keyhive: [`KeyhiveBoundary::serve`]
//! carries a typed [`ServeRequest`] (one variant per read of `subduction_keyhive`'s `KeyhiveAccess`:
//! the events an agent is sent, whether an agent is known, the counts, our signature, our contact
//! card), issues [`Command::Serve`] and answers [`Command::Served`]. It is a keyhive call like a
//! decryption: it holds the shared lock only while out, waits behind a queued or running locked
//! operation, and a locked operation waits for the serves in flight. It names no document and the
//! reads come from the store's rows through keyhive's lazy hydrate, so it issues no
//! [`Command::Hydrate`] and loads nothing the machine would have to track.
//!
//! **The locked path** (exclusive lock), for membership changes, for keyhive events that
//! arrive from a peer and for a peer's contact card ([`LockedOp::ContactCard`]). In this order:
//! 1. [`Command::AcquireLock`]: lock first, then the transaction. The reverse can deadlock
//!    against a task that holds the lock and waits to begin.
//! 2. [`Command::Begin`]: open the write transaction. Keyline inserts are routed into it.
//! 3. [`Command::Run`]: keyhive runs the operation, and what it reports (CGKA ops, prekey ops,
//!    pending-event changes) and the part-store membership rows of the affected documents are
//!    written into the same transaction. A membership change hydrates the affected documents
//!    first, so their CGKA ops are issued now and not at each document's next write. If our
//!    prekeys are below the floor the same command refills them.
//! 4. [`Command::Commit`], then [`Command::ReleaseLock`].
//! 5. On failure: [`Command::Rollback`] (which erases the Keyline rows), then
//!    [`Command::Reopen`] (drop the keyhive instance, open a new one, which holds nothing but our
//!    identity), then release. Keyhive changed its memory during the call, before the commit, so
//!    the instance cannot be trusted after a failure.
//!
//! Locked operations run one at a time in submission order. A queued one stops new shared work
//! from starting (so it cannot starve) and starts when the shared work in flight has settled.
//!
//! # Contact cards
//!
//! A peer's contact card (one of its prekey operations, signed) is what lets us encrypt to it and
//! name it in a membership change, and ours is what lets it do the same for us. A keyhive round
//! cannot complete if the peer lacks our card, because the events we send it are unusable
//! there until it holds the prekeys they name. So **the Hub exchanges cards at session open,
//! before the session's first keyhive round**: it asks [`ServeRequest::ContactCard`] for ours and
//! sends it, takes the peer's with [`LockedOp::ContactCard`], and starts the round only when
//! [`KeyhiveBoundary::has_card`] holds for the session. The machine only makes the card a locked
//! operation like any other (its prekey operation commits with the transaction, durably) and
//! remembers which sessions' cards committed; the Hub wiring is not here.
//!
//! # Founding
//!
//! [`LockedOp::Found`] creates a document or a group, with its coparents and initial members, and
//! commits it in the same transaction as the rows the stores write for it. It names the document
//! (`doc`) because what keyhive holds after it is a fact the machine must have: the founded
//! document is loaded in the instance, so once the founding commits the machine holds it
//! `Loaded` and the first encryption for it issues no [`Command::Hydrate`]. A refused founding
//! rolls back and reopens like any locked operation, which forgets everything loaded, so nothing is
//! claimed for it. The machine does not look inside the spec.
//!
//! A founding may also carry the document's first history, which the driver's run encrypts and
//! writes in the same transaction (see the keyhive driver's docs, "Founding with content"). That is
//! inside `Run` and `Commit` as far as this machine sees: the run holds the exclusive lock, which
//! is all the encryption needs, nothing of it is prepared outside the run (so no token, no
//! settle and no law 10 wait), and the transaction commits or rolls back as one like any locked
//! operation (law 2). The machine's model (`spec/boundary.qnt`) therefore needs no state for it.
//!
//! The same holds for a founding that also carries the writes of a plan (the keyhive driver's
//! docs, "A founding in a plan"): those writes are already encrypted by the shared path and
//! already settled-or-not by the caller, and the run only adds their rows to the transaction, so
//! they are inside `Run` and `Commit` as well and the model needs no state for them either. A
//! write that finds its document's epoch moved refuses the run, which is the refusal path of any
//! locked operation (rollback, reopen, release).
//!
//! # Hydration and eviction
//!
//! A document is `NotLoaded`, `Loading` or `Loaded` (`Load`). Before any operation on a
//! document that is not loaded the machine issues [`Command::Hydrate`]. The hub says another
//! process moved a document's version row with [`KeyhiveBoundary::evict`]; the machine then
//! issues [`Command::Evict`] once nothing prepared refers to the document, or after a hydrate
//! that was already reading stale rows. A reopen forgets every document.
//!
//! `NotLoaded` is a promise about the instance and not only a gap in what the machine knows: an
//! eviction of such a document is ignored, and a hydration of it reads the rows. The driver keeps
//! it. A run's [`Report::hydrated`] lists what it loaded, and a document that a run loaded before
//! it had a name, which no report can list, leaves the instance when it is named.
//!
//! # Telling peers
//!
//! After a keyhive event commits, the machine tells every **directly connected** session the
//! event may concern, and nobody else. It never gossips, and it never sends an event back to the
//! session it came from (the source is part of what the commit reports). A session is one
//! connection: the hub gives a reconnect a new [`SessionId`], so "once per connection" is "once
//! per session id". Which sessions may see an event is Keyline's answer, not the machine's: after
//! a debounce ([`Config::debounce`], at most [`Config::max_delay`] since the first event) it asks
//! [`Command::Eligible`] with the events a session has accumulated, and notifies only the subset
//! the answer grants, with [`Command::Notify`]. Asking at send time and not at commit time means
//! a session that lost standing in between is not told. An event a session was not eligible for
//! is not retried for it: a session that gains standing learns by the hub's keyhive round. An
//! event is reported once, by the commit that made it durable; the machine relies on that to
//! send it at most once.
//!
//! # Prekeys
//!
//! The driver reports how many of our prekeys are left ([`KeyhiveBoundary::prekeys_remaining`],
//! and every `ran` report). Below [`Config::prekey_floor`] the next locked operation's `Run`
//! carries `refill`, so the refill commits in that operation's transaction. If none is queued
//! the machine queues a refill-only operation. This replaces runtime2's janitor loop. A refused
//! operation that carried the refill is retried on a backoff deadline
//! ([`Config::refill_backoff_min`], doubling up to [`Config::refill_backoff_max`]), exposed
//! through [`KeyhiveBoundary::next_due`], so an idle node does not stay below the floor. Any
//! operation that runs before the deadline carries the refill too, and a successful refill
//! resets the backoff.
//!
//! # Errors
//!
//! Contention (`SQLITE_BUSY`) never reaches the machine: the SQLite driver waits it out and
//! panics if it persists. Any other store failure is [`Ended::StoreFailed`], and the machine
//! answers it with [`Command::Trap`]: after that it emits nothing and ignores every input, and
//! the hub tears the instance down. A keyhive refusal ([`Ended::Refused`]) is not a store
//! failure: an encryption it refuses is answered as failed, and a locked operation it refuses
//! is rolled back and the instance reopened.
//!
//! # Laws
//!
//! 1. **Nothing is applied unless its commit landed.** [`Command::ApplyEncrypt`] is issued only
//!    for a preparation settled as applied; a dropped one is only dropped.
//! 2. **The locked path is all or nothing, and a failure reopens.** A locked operation's rows
//!    land with its commit or not at all, and after a failure no keyhive call is issued before
//!    the instance has been reopened.
//! 3. **The lock is exclusive.** No keyhive call runs during a locked operation, and
//!    [`Command::AcquireLock`] is issued only when no keyhive call (hydration, encryption,
//!    decryption, apply, serve) is in flight. A preparation waiting for its commit is not a call.
//! 4. **Notifications are targeted and once.** A [`Command::Notify`] goes only to a connected
//!    session, only with events the latest Keyline answer granted it, never with an event from
//!    that session, and no event goes to a session twice.
//! 5. **Hydrate before use.** Every [`Command::Encrypt`], [`Command::Decrypt`], [`Command::EpochKey`] and
//!    [`Command::ApplyEncrypt`] names a document that is loaded.
//! 6. **The prekey floor is restored.** A `Run` issued with the level below the floor carries
//!    `refill`, so the next locked operation restores the floor.
//! 7. **A trap stops everything.** No command follows [`Command::Trap`].
//! 8. **A refused refill is retried.** After a refused operation that carried the refill, the
//!    machine has a deadline ([`KeyhiveBoundary::next_due`]) at which it runs another, and the
//!    floor is restored once the driver lets it.
//! 9. **The epoch travels with the encryption.** [`Command::Encrypted`] carries the epoch the
//!    driver reported for the preparation, unchanged.
//! 10. **A document's encryption waits for the applies before it.** A change names its causal
//!     predecessors, and keyhive loads each predecessor's content key from the keys it has
//!     *stored*, which the apply of the predecessor's preparation is what stores (until then the
//!     key exists only in the preparation, and the encryption is refused with
//!     `NoKeyForPredecessor`). Settling a preparation as applied and asking for the next
//!     encryption of the same document arrive in that order, but the apply is a call of its own
//!     and the next encryption would otherwise be issued in the same flush, running beside it.
//!     So [`Command::Encrypt`] is not issued for a document while a preparation of it waits to be
//!     applied or its [`Command::ApplyEncrypt`] is out; it is held, in order, and issued when the
//!     apply is answered. The askers' part of the invariant (a change's encryption is prepared
//!     only after every in-hive predecessor's key is applied) is that they ask for a document's
//!     next encryption only after settling the previous one: the Document machine does, one
//!     batch at a time, and so does a plan, which holds its documents until it has settled. A batch of
//!     changes is ONE preparation, one token and one [`Command::Encrypt`]: the changes of a burst chain
//!     inside that call (keyhive's prepare takes the earlier preparations of the batch), so law 10
//!     orders batches and is silent about the changes within one.
//!     The Quint model of this machine (`keyhive_boundary/spec`) states the first part as `s6` and
//!     its mutant `mutantEncryptBeforeApply` shows TLC catches an encryption issued during an apply.
//! 11. **A serve is answered once, to the call that asked it.** [`Command::Served`] echoes the
//!     asker's call, which is all the answer is routed by, and every serve gets exactly one. (A serve is
//!     also a keyhive call for law 3: it is issued only with no locked operation queued or running,
//!     and holds a locked operation off while out.)
//! 12. **A session's card is held exactly when its card operation committed.**
//!     [`KeyhiveBoundary::has_card`] is true for a session only after a
//!     [`LockedOp::ContactCard`] from it committed while it was open: not when the run ends, and
//!     never for a refused operation. A closed session holds none. The Hub's gate on the first round
//!     reads it, so a card that did not land never lets a round start.
//! 13. **A founded document is held loaded once its founding commits.** After a
//!     [`LockedOp::Found`] of a document commits, the machine holds the document `Loaded` (until
//!     the hub moves it or the instance reopens), whether or not the run's report lists it, so no
//!     [`Command::Hydrate`] is issued for it. A founding that carries the document's first
//!     history stores it in the same commit, so the document is also never held without it.
//! 14. **What a landed commit needs to be opened is durable with it, and keyhive's memory is read
//!     again from the rows whenever it may lack it.** A commit that lands carries, in its own
//!     transaction, everything that opens its content: the content key, the rotation's CGKA
//!     operation and the leaf secret that operation was made with (the driver's `Held` rows).
//!     Keyhive's memory takes the rotation in only when the preparation is applied, and
//!     a reload from the rows yields it whether or not that happened, so any reload opens the write: a
//!     membership change that ran between the commit and the apply makes the apply refused and
//!     the document is evicted (see `applied`), and a preparation settled as dropped is
//!     not proof that its commit did not land (an outcome that was lost is reported failed), so
//!     a dropped preparation that carried CGKA operations (its [`Prepared::events`]) evicts its document
//!     too, before any later encryption or decryption of it is issued, and tells its events
//!     as a commit would (a peer that is not told learns by its next round, which reads
//!     the rows). The reload costs one document's rows, and only a rotating preparation that is
//!     dropped pays it. The planted bug `Plant::DropKeepsMemory` shows the oracle catches a
//!     dropped preparation that leaves the document loaded.
//!
//! # Where its neighbours come in
//!
//! The Document machine's `PrepareEncrypt` and `SettleEncrypt` commands and the coordinator's are
//! this machine's [`KeyhiveBoundary::prepare_encrypt`] and [`KeyhiveBoundary::settle_encrypt`];
//! [`Command::Encrypted`] is their `encrypted`. The Hub feeds [`KeyhiveBoundary::evict`] and the
//! sessions, and computes eligibility.
//!
//! **Change needed in the Document machine (not made here):** its `Decrypt { call, heads, rev }`
//! command goes to the driver directly today. It must go through [`KeyhiveBoundary::decrypt`]
//! instead, so that the decryption is hydrated for and excluded from locked operations like
//! every other keyhive call. The driver forwards the Document's `Decrypt` as the boundary's
//! request (the payload is whatever the driver reads to decrypt: the commits behind `heads` at
//! `rev`) and routes [`Command::Decrypted`] back to the Document's `decrypted`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::time::Duration;

use crate::coordinator::DocId;
use crate::document::CallId;
use crate::document::EncryptedBatch;
use crate::document::Epoch;
use crate::document::Instant;
use crate::document::Outcome;
use crate::document::Ticket;

mod answers;
mod policy;

mod serve;
pub use serve::AgentEvents;
pub use serve::AgentId;
pub use serve::EventHash;
pub use serve::ServeRequest;
pub use serve::Served;

#[cfg(test)]
mod conformance;
#[cfg(test)]
mod sim;
#[cfg(test)]
mod tests;

/// One connection to a peer. A reconnect is a new session.
pub type SessionId = u64;

/// A keyhive event, named by its hash.
pub type EventId = u64;

#[derive(Debug, Clone)]
pub struct Config {
    /// How long after the last new event a session is asked about its events.
    pub debounce: Duration,
    /// The longest a session's first event waits, however many keep arriving.
    pub max_delay: Duration,
    /// Below this many prekeys the next locked operation refills.
    pub prekey_floor: usize,
    /// The first wait before a refused refill is tried again, doubling up to the maximum.
    pub refill_backoff_min: Duration,
    pub refill_backoff_max: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            debounce: Duration::from_millis(100),
            max_delay: Duration::from_secs(1),
            prekey_floor: 8,
            refill_backoff_min: Duration::from_secs(1),
            refill_backoff_max: Duration::from_secs(60),
        }
    }
}

/// How a call to the driver ended. Which cases a call may report is in each input's docs;
/// anything else is a bug in the driver and panics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended<T> {
    Done(T),
    /// Keyhive's own rules said no (an encryption without write access, a membership change that
    /// is not allowed). The store is fine.
    Refused,
    /// The store failed for a reason other than contention.
    StoreFailed,
    /// The call was cancelled and did nothing.
    Cancelled,
}

/// What an encryption's preparation made: one ciphertext per change of the batch (standing for
/// every row the commit carries for it: content keys, rotation) and the keyhive events the commit makes durable, such
/// as a rotation's CGKA op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    pub ciphertexts: Vec<Vec<u8>>,
    pub events: Vec<EventId>,
    /// The document's key epoch the encryption was made under.
    pub epoch: Epoch,
}

/// What keyhive reported for a locked operation, written in the operation's transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// The documents the operation hydrated.
    pub hydrated: Vec<DocId>,
    /// The events the operation makes durable, each with the session it came from.
    pub events: Vec<(EventId, Option<SessionId>)>,
    /// Our prekeys left after the operation, and after the refill if it asked for one.
    pub prekeys: usize,
}

/// The encoded founding of a locked operation: it may carry a document's reserved signing key (a
/// reservation's seed), so it is wiped when dropped and never printed ([`Debug`] shows its length
/// only). The machine does not look inside it.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Secret(Vec<u8>);

impl Secret {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl std::ops::Deref for Secret {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.0);
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Secret({} bytes)", self.0.len())
    }
}

/// A locked operation the caller asks for. The machine does not look inside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockedOp {
    Membership(Vec<u8>),
    /// Keyhive events the peer on `from` sent. `peer` is that peer's key, which the closure filter
    /// (`keyhive_driver::hive::closure`) needs to know whose prekey operations are the session's own;
    /// the machine does not look at it.
    Ingest {
        from: SessionId,
        peer: [u8; 32],
        events: Vec<u8>,
        /// The events were handed to the node by its own user to be known (an invitation's proof of
        /// the group it admits), not offered by a peer: the closure filter does not judge them. They
        /// are still verified by keyhive when they are ingested.
        welcome: bool,
    },
    /// The contact card (a prekey operation in keyhive's `KH` frame) the peer on `from` sent, taken
    /// durably. Once it commits the machine holds the session's card ([`KeyhiveBoundary::has_card`]).
    ContactCard {
        from: SessionId,
        card: Vec<u8>,
    },
    /// Found a document (`doc` is the name the machines will know it by) or a group (`None`), with
    /// its coparents and initial members, in this one transaction. The machine does not look at
    /// `spec`. Once it commits the document is loaded in the keyhive instance, so the machine
    /// holds it loaded (law 13).
    Found {
        doc: Option<DocId>,
        spec: Secret,
    },
    /// A plan's keyhive steps: the groups to found, the documents to found (`docs`, in founding
    /// order, each named as for [`Found`](Self::Found)), and the membership changes, run as one
    /// operation. The machine does not look at `spec`; once it commits every founded document is
    /// held loaded (law 13).
    Batch {
        docs: Vec<DocId>,
        spec: Secret,
    },
    /// Replay this instance's waiting events against what the rows hold now, handing in nothing:
    /// the driver asks it of a sibling that holds waiting events when another individual's commit
    /// may have brought what they wait for (local sibling sync), and of an instance that was
    /// opened with some. No ticket and no source session. What it applies is told like any
    /// ingest's.
    Retry,
}

/// A locked operation was refused by keyhive or failed to commit. Nothing changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused;

/// The step a trap happened in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Hydrate,
    Encrypt,
    Decrypt,
    EpochKey,
    Serve,
    Apply,
    Begin,
    Run,
    Commit,
    Rollback,
    Reopen,
    Eligible,
}

#[derive(Debug)]
pub enum Command {
    /// Load the document into the keyhive instance. Answer: [`KeyhiveBoundary::hydrated`].
    Hydrate { call: CallId, doc: DocId },
    /// Prepare an encryption of a batch of changes, in order, as one preparation: the changes of
    /// one batch chain inside this one call (each is prepared with the earlier ones' keys, see
    /// the module docs' law 10). Its `call` is the preparation's token from here on. Answer:
    /// [`KeyhiveBoundary::encrypted`].
    Encrypt {
        call: CallId,
        doc: DocId,
        changes: Vec<Vec<u8>>,
    },
    /// Decrypt a payload for a document. Holds the shared lock while out. Answer:
    /// [`KeyhiveBoundary::decrypted`]. The payload is opaque to the machine: the driver's is a
    /// whole batch of ciphertexts (one call, so that an item can open through another's
    /// envelope), and the answer is one result per item.
    Decrypt {
        call: CallId,
        doc: DocId,
        payload: Vec<u8>,
    },
    /// Read a document's ephemeral key: the key of the epoch named by `epoch` (the machine does
    /// not look inside), or of the current epoch if it is `None`. A read of keyhive that changes
    /// none of it, so it holds the shared lock while out like a decryption. Answer:
    /// [`KeyhiveBoundary::epoch_keyed`].
    EpochKey {
        call: CallId,
        doc: DocId,
        epoch: Option<Vec<u8>>,
    },
    /// Serve a read of a peer's round. Holds the shared lock while out. Answer:
    /// [`KeyhiveBoundary::served`].
    Serve { call: CallId, request: ServeRequest },
    /// Apply a preparation whose commit landed. Answer: [`KeyhiveBoundary::applied`].
    ApplyEncrypt { call: CallId, token: u64 },
    /// Forget a preparation whose commit did not land. No answer.
    DropEncrypt { token: u64 },
    /// Drop the document from the keyhive instance. Synchronous and memory only; no answer.
    Evict { doc: DocId },
    /// Take the keyhive lock exclusively. Answer: [`KeyhiveBoundary::lock_acquired`].
    AcquireLock { call: CallId },
    /// Open the write transaction. Answer: [`KeyhiveBoundary::began`].
    Begin { call: CallId, batch: bool },
    /// Run the operation (`None` is a refill alone), write what keyhive reports into the
    /// transaction, and refill the prekeys if `refill`. Answer: [`KeyhiveBoundary::ran`].
    Run {
        call: CallId,
        op: Option<LockedOp>,
        refill: bool,
    },
    /// Commit the transaction. Answer: [`KeyhiveBoundary::committed`].
    Commit { call: CallId },
    /// Roll the transaction back. Answer: [`KeyhiveBoundary::rolled_back`].
    Rollback { call: CallId },
    /// Drop the keyhive instance and open a new one. Answer: [`KeyhiveBoundary::reopened`].
    Reopen { call: CallId },
    /// Release the exclusive lock. No answer.
    ReleaseLock,
    /// Which of `events` may the session's principal see, per Keyline? Answer:
    /// [`KeyhiveBoundary::eligible`].
    Eligible {
        call: CallId,
        session: SessionId,
        events: BTreeSet<EventId>,
    },
    /// Tell the session that these events committed. No answer.
    Notify {
        session: SessionId,
        events: Vec<EventId>,
    },
    /// These events committed through this machine: the driver tells every *other* individual of
    /// the hive ([`KeyhiveBoundary::told_by_sibling`]), because the machines share one store and
    /// an event this individual learned is one every sibling with sessions may owe its peers. No
    /// answer.
    Told { events: Vec<EventId> },
    /// Abort a call in flight. Its outcome is still reported. Never issued for a call whose outcome
    /// was reported before the cancel was taken.
    Cancel { call: CallId },
    /// The answer to a [`KeyhiveBoundary::prepare_encrypt`].
    Encrypted {
        call: CallId,
        outcome: Outcome<EncryptedBatch>,
    },
    /// The answer to a [`KeyhiveBoundary::decrypt`].
    Decrypted {
        call: CallId,
        outcome: Outcome<Vec<u8>>,
    },
    /// The answer to a [`KeyhiveBoundary::epoch_key`]: the key and its epoch as the driver
    /// encodes them, or `None` when keyhive holds no key for the epoch (not an error: the caller
    /// has none yet, or never will).
    EpochKeyed {
        call: CallId,
        outcome: Outcome<Option<Vec<u8>>>,
    },
    /// The answer to a [`KeyhiveBoundary::serve`].
    Served {
        call: CallId,
        outcome: Outcome<Served>,
    },
    /// The answer to a [`KeyhiveBoundary::locked`].
    Reply {
        ticket: Ticket,
        result: Result<(), Refused>,
    },
    /// The store failed: the hub tears the instance down. The last command there is.
    Trap { during: Step },
}

/// Bugs planted on purpose, to show the simulation catches them (see `sim`).
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plant {
    /// A dropped preparation is applied all the same (law 1).
    ApplyDropped,
    /// Encryptions start while a locked operation runs (law 3).
    EncryptDuringLocked,
    /// A locked operation starts with encryptions in flight (law 3).
    LockWithEncryptionInFlight,
    /// An event is sent back to its source (law 4).
    EchoToSource,
    /// Sessions are told every event they were asked about, eligible or not (law 4).
    NotifyIneligible,
    /// A notified event stays pending and is sent again (law 4).
    NotifyTwice,
    /// A failure skips the reopen (law 2).
    SkipReopen,
    /// An encryption is issued on a document that is not loaded (law 5).
    SkipHydrate,
    /// The encryption's answer carries the wrong epoch (law 9).
    WrongEpoch,
    /// A run below the prekey floor does not ask for a refill (law 6).
    SkipRefill,
    /// The machine keeps issuing commands after a trap (law 7).
    ContinueAfterTrap,
    /// A decryption is issued on a document that is not loaded (law 5).
    DecryptWithoutHydrate,
    /// A refused refill is never retried (law 8).
    NoRefillRetry,
    /// An encryption starts while an apply of the same document is out (law 10).
    EncryptBeforeApply,
    /// Serves are issued while a locked operation runs (law 3).
    ServeDuringLocked,
    /// A locked operation starts with a serve in flight (law 3).
    LockWithServeInFlight,
    /// A serve's answer carries the machine's call id, not the asker's (law 11).
    ServeAnswersWrongCall,
    /// A refused contact card is recorded all the same (law 12).
    CardRecordedOnRefusal,
    /// A founded document is not held loaded once its founding commits (law 13).
    FoundedDocumentNotLoaded,
    /// A dropped preparation that carried CGKA operations leaves the document loaded (law 14).
    DropKeepsMemory,
}

/// What the machine knows of a document in the keyhive instance. Absent means not loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Load {
    Loading(CallId),
    Loaded,
}

enum TokenState {
    /// `Encrypt` is out for the request's `call`, which the answer echoes.
    Encrypting { call: CallId },
    /// Answered, waiting for the commit's verdict. Holds no lock.
    Prepared { events: Vec<EventId> },
    /// Settled as applied: its apply waits for the lock to be free.
    ApplyWanted { events: Vec<EventId> },
    /// `ApplyEncrypt` is out.
    Applying { call: CallId, events: Vec<EventId> },
}

struct Token {
    doc: DocId,
    state: TokenState,
    /// The instance it was prepared on was reopened: nothing is applied.
    lost: bool,
}

/// What a held request wants done to its document.
enum Work {
    Encrypt(Vec<Vec<u8>>),
    Decrypt(Vec<u8>),
    EpochKey(Option<Vec<u8>>),
}

struct Request {
    call: CallId,
    doc: DocId,
    work: Work,
}

struct Queued {
    /// `None` for the refill the machine queued itself.
    ticket: Option<Ticket>,
    op: Option<LockedOp>,
}

enum Phase {
    Locking(CallId),
    Beginning(CallId),
    Running(CallId),
    Committing(CallId, Report),
    RollingBack(CallId),
    Reopening(CallId),
}

struct Active {
    ticket: Option<Ticket>,
    op: Option<LockedOp>,
    /// The run carried the prekey refill.
    refill: bool,
    /// The session whose contact card this operation takes, if it is one.
    card: Option<SessionId>,
    /// The documents this operation founds: one for a founding of a document, any number for a
    /// plan's batch.
    founds: Vec<DocId>,
    phase: Phase,
}

#[derive(Default)]
struct Peer {
    /// Committed events the session has not been asked about.
    pending: BTreeSet<EventId>,
    /// New events arrived since the last flush, which stamps their time.
    dirty: bool,
    first: Option<Instant>,
    last: Option<Instant>,
    /// The [`Command::Eligible`] in flight and the events it asked about.
    query: Option<(CallId, BTreeSet<EventId>)>,
}

/// The machine.
pub struct KeyhiveBoundary {
    config: Config,
    next_call: CallId,
    trapped: bool,
    docs: BTreeMap<DocId, Load>,
    evict_wanted: BTreeSet<DocId>,
    tokens: BTreeMap<u64, Token>,
    held: VecDeque<Request>,
    /// Decryptions out, by their call: the request's call (which the answer echoes) and the
    /// document.
    decrypting: BTreeMap<CallId, (CallId, DocId)>,
    /// Epoch-key reads out, as `decrypting` holds decryptions.
    keying: BTreeMap<CallId, (CallId, DocId)>,
    /// Serves asked for and not yet issued, with the asker's call.
    serving_held: VecDeque<(CallId, ServeRequest)>,
    /// Serves out, by their call: the asker's call, which the answer echoes.
    serving: BTreeMap<CallId, CallId>,
    queue: VecDeque<Queued>,
    active: Option<Active>,
    /// Our prekeys left, as last reported.
    prekeys: usize,
    refill_wanted: bool,
    /// Refused refills in a row, which set the backoff.
    refill_failures: u32,
    /// A refusal waits for the next flush to stamp its retry deadline.
    refill_stamp: bool,
    refill_due: Option<Instant>,
    peers: BTreeMap<SessionId, Peer>,
    /// The sessions whose contact card committed, while they are open (law 12).
    cards: BTreeSet<SessionId>,
    /// Eligibility queries of sessions that closed: their answers are ignored.
    cancelled: BTreeSet<CallId>,
    pending: Vec<Command>,
    #[cfg(test)]
    plant: Option<Plant>,
}

impl KeyhiveBoundary {
    pub fn new(config: Config) -> Self {
        Self {
            prekeys: config.prekey_floor,
            config,
            next_call: 0,
            trapped: false,
            docs: BTreeMap::new(),
            evict_wanted: BTreeSet::new(),
            tokens: BTreeMap::new(),
            held: VecDeque::new(),
            decrypting: BTreeMap::new(),
            keying: BTreeMap::new(),
            serving_held: VecDeque::new(),
            serving: BTreeMap::new(),
            queue: VecDeque::new(),
            active: None,
            refill_wanted: false,
            refill_failures: 0,
            refill_stamp: false,
            refill_due: None,
            peers: BTreeMap::new(),
            cards: BTreeSet::new(),
            cancelled: BTreeSet::new(),
            pending: Vec::new(),
            #[cfg(test)]
            plant: None,
        }
    }

    /// This machine numbers its calls from `base`. A driver that runs several machines (one per
    /// individual) gives each its own range, so a call id, which is also the token of a
    /// preparation, names one call of one machine.
    pub fn numbering_calls_from(mut self, base: CallId) -> Self {
        self.next_call = base;
        self
    }

    /// Whether the machine has nothing in flight or waiting that depends on the keyhive
    /// instance: no request held, no preparation, decryption or serve out, no document loading
    /// and no locked operation queued or running. A driver that closes an idle instance, or that
    /// replaces the instance of another machine, asks first ([`instance_lost`](Self::instance_lost)).
    pub fn is_quiescent(&self) -> bool {
        self.held.is_empty()
            && self.tokens.is_empty()
            && self.decrypting.is_empty()
            && self.serving_held.is_empty()
            && self.serving.is_empty()
            && self.queue.is_empty()
            && self.active.is_none()
            && !self
                .docs
                .values()
                .any(|load| matches!(load, Load::Loading(_)))
    }

    // ── inputs: requests ────────────────────────────────────────────────────────────────────

    /// Encrypt `change` of `doc`. The caller's `call` is echoed by the [`Command::Encrypted`]
    /// answer, which is all the answer is routed by, so the caller keeps its calls unique.
    pub fn prepare_encrypt(&mut self, call: CallId, doc: DocId, changes: Vec<Vec<u8>>) {
        if self.trapped {
            return;
        }
        self.held.push_back(Request {
            call,
            doc,
            work: Work::Encrypt(changes),
        });
    }

    /// Decrypt `payload` of `doc`. The caller's `call` is echoed by the [`Command::Decrypted`]
    /// answer, which is all the answer is routed by, so the caller keeps its calls unique.
    pub fn decrypt(&mut self, call: CallId, doc: DocId, payload: Vec<u8>) {
        if self.trapped {
            return;
        }
        self.held.push_back(Request {
            call,
            doc,
            work: Work::Decrypt(payload),
        });
    }

    /// Read the ephemeral key of `doc` for the epoch `epoch` names, or the current one if `None`.
    /// The caller's `call` is echoed by the [`Command::EpochKeyed`] answer, which is all the answer
    /// is routed by, so the caller keeps its calls unique.
    pub fn epoch_key(&mut self, call: CallId, doc: DocId, epoch: Option<Vec<u8>>) {
        if self.trapped {
            return;
        }
        self.held.push_back(Request {
            call,
            doc,
            work: Work::EpochKey(epoch),
        });
    }

    /// The preparation `token` (from [`Command::Encrypted`]) was committed (`applied`) or will
    /// not be. A token is settled once, after its answer.
    pub fn settle_encrypt(&mut self, token: u64, applied: bool) {
        if self.trapped {
            return;
        }
        let entry = self
            .tokens
            .get_mut(&token)
            .expect("settling a preparation that is held");
        let TokenState::Prepared { events } = &mut entry.state else {
            panic!("a preparation is settled once, after its answer");
        };
        let events = std::mem::take(events);
        let lost = entry.lost;
        #[cfg(test)]
        let applied = applied || self.plant == Some(Plant::ApplyDropped);
        if lost {
            // the instance it was prepared on is gone; the commit landed, so its events are
            // durable and told, but there is nothing to apply
            self.tokens.remove(&token);
            if applied {
                self.publish(events.into_iter().map(|event| (event, None)));
            }
        } else if applied {
            entry.state = TokenState::ApplyWanted { events };
        } else {
            let doc = entry.doc;
            self.tokens.remove(&token);
            self.pending.push(Command::DropEncrypt { token });
            // A dropped preparation is not proof that its commit did not land: a commit whose
            // outcome was lost is dropped here, and may have landed all the same (law 14). What
            // landed is durable in the rows (the rotation's CGKA operation, its leaf secret, the
            // content key), but keyhive's memory never took the rotation in, so it cannot open the
            // write. A preparation that carried CGKA operations (its events) therefore has the
            // document read again from the rows, which is the one place that is right whether
            // the commit landed or not, and its events are told: a peer that learns of nothing
            // would never pull the operation the write is unreadable without. If the commit did
            // not land the reload finds nothing new and the notice sends a round that does
            // too.
            if !events.is_empty() {
                #[cfg(test)]
                let keeps = self.plant == Some(Plant::DropKeepsMemory);
                #[cfg(not(test))]
                let keeps = false;
                if self.docs.contains_key(&doc) && !keeps {
                    self.evict_wanted.insert(doc);
                }
                self.publish(events.into_iter().map(|event| (event, None)));
            }
        }
    }

    /// Run a membership change or ingest keyhive events from a peer, under the exclusive lock.
    /// The answer is [`Command::Reply`].
    pub fn locked(&mut self, ticket: Ticket, op: LockedOp) {
        if self.trapped {
            return;
        }
        self.queue.push_back(Queued {
            ticket: Some(ticket),
            op: Some(op),
        });
    }

    /// Queue a [`LockedOp::Retry`], unless one is queued already. No answer.
    pub fn retry_waiting(&mut self) {
        if self.trapped {
            return;
        }
        if self
            .queue
            .iter()
            .any(|queued| matches!(queued.op, Some(LockedOp::Retry)))
        {
            return;
        }
        self.queue.push_back(Queued {
            ticket: None,
            op: Some(LockedOp::Retry),
        });
    }

    /// Whether the machine has a session: a peer it may owe events to.
    pub fn has_sessions(&self) -> bool {
        !self.peers.is_empty()
    }

    /// Whether the contact card of the peer on `session` was taken: a [`LockedOp::ContactCard`] from
    /// it committed while it was open. The Hub starts the session's first keyhive round only once
    /// this holds (see the module docs).
    pub fn has_card(&self, session: SessionId) -> bool {
        self.cards.contains(&session)
    }

    /// Events committed through a sibling individual's machine (its [`Command::Told`]): they are
    /// in the one store this machine's instance reads too, so its sessions may owe them to their
    /// peers. Nothing is sent from here: they join each session's pending set and go through
    /// the same debounce and [`Command::Eligible`] question as our own, which is what keeps the
    /// private ones from sessions whose principal or our individual has no standing. Not
    /// republished (no [`Command::Told`]), so a commit is told once per sibling and never
    /// echoes back.
    pub fn told_by_sibling(&mut self, events: &[EventId]) {
        if self.trapped {
            return;
        }
        for peer in self.peers.values_mut() {
            peer.pending.extend(events.iter().copied());
            peer.dirty = true;
        }
    }

    /// Whether the machine has the document loaded in its instance.
    pub fn holds(&self, doc: DocId) -> bool {
        self.docs.contains_key(&doc)
    }

    /// The hub saw another process move the document's version row: whatever keyhive holds of it
    /// may be stale.
    pub fn evict(&mut self, doc: DocId) {
        if self.trapped {
            return;
        }
        if self.docs.contains_key(&doc) {
            self.evict_wanted.insert(doc);
        }
    }

    /// A peer connected. `session` is new.
    pub fn session_opened(&mut self, session: SessionId) {
        if self.trapped {
            return;
        }
        let old = self.peers.insert(session, Peer::default());
        assert!(old.is_none(), "a session id is never reused");
    }

    /// The connection closed. Nothing more is sent to it.
    pub fn session_closed(&mut self, session: SessionId) {
        if self.trapped {
            return;
        }
        let peer = self.peers.remove(&session).expect("a connected session");
        self.cards.remove(&session);
        if let Some((call, _)) = peer.query {
            self.cancelled.insert(call);
            self.pending.push(Command::Cancel { call });
        }
    }

    /// How many of our prekeys are left, as the driver saw it change.
    pub fn prekeys_remaining(&mut self, left: usize) {
        if self.trapped {
            return;
        }
        self.prekeys = left;
        if left < self.config.prekey_floor {
            self.refill_wanted = true;
        } else {
            self.refill_restored();
        }
    }

    // ── flush ───────────────────────────────────────────────────────────────────────────────

    /// Take the commands: first what the inputs since the last flush decided, then what the
    /// state allows now.
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command>) {
        if !self.trapped || self.planted_continue() {
            self.advance(now);
        }
        out.append(&mut self.pending);
    }

    /// When time must pass for the machine to act: the next debounce expiring, or a refused
    /// refill's retry.
    pub fn next_due(&self) -> Option<Instant> {
        if self.trapped {
            return None;
        }
        self.peers
            .values()
            .filter_map(|peer| self.due(peer))
            .chain(self.refill_due)
            .min()
    }

    /// Whether nothing is queued, in flight or waiting.
    pub fn is_idle(&self) -> bool {
        self.held.is_empty()
            && self.queue.is_empty()
            && self.active.is_none()
            && self.tokens.is_empty()
            && self.decrypting.is_empty()
            && self.keying.is_empty()
            && self.serving_held.is_empty()
            && self.serving.is_empty()
            && self.refill_due.is_none()
            && !self
                .docs
                .values()
                .any(|load| matches!(load, Load::Loading(_)))
            && self.cancelled.is_empty()
            && self
                .peers
                .values()
                .all(|peer| peer.pending.is_empty() && peer.query.is_none())
    }

    pub fn is_trapped(&self) -> bool {
        self.trapped
    }
}
