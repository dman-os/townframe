//! The Keyhive boundary driver: the loop that owns the [Keyhive boundary](crate::keyhive_boundary)
//! machine and the one keyhive instance, and runs the machine's commands against them and the
//! hive's one SQLite database.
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
//! # What it owns
//!
//! - The keyhive instance, opened over [`keyhive_sqlite`]'s store and [`keyline_sqlite`]'s
//!   Keyline, both on the hive's one database. Dropping it and opening it again is always safe:
//!   [`Keyhive::open`](keyhive_core::keyhive::Keyhive::open) loads only our identity and the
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
//!   or can never apply are dropped;
//! - the part store's group-part membership of the named documents whose readers changed, found by
//!   asking Keyline who may read each before and after, when the certificate set grew.
//!
//! Which part keys a document's tree object belongs to is the embedder's ([`Partitions`]); the loop
//! only computes who gained or lost the document.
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
//! [`Cipher::decrypt`] takes a batch and the machine takes one payload, so a batch is its items
//! asked one after another, in order, and answered in order. A key that has not arrived is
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
//! adds the initial members, and what it reports (root edges, the CGKA group's operations, the
//! part membership of the readers) commits in the one transaction. Nothing of it exists unless
//! that commit landed. The document is named to the driver ([`Handle::name_doc`]'s effect) by the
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
//! heads.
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
//! does not count) or when the principals that may read it changed (the diff the group-part rows
//! are written from). The list is sent after the commit lands and never after a rollback, so what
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
//! - The group-part rows follow the readers of the named documents; a document is named before the
//!   events that give someone standing arrive, or its rows are written by its first frontier
//!   commit and kept by the changes after it.
//!
//! # Errors
//!
//! Contention is the SQLite driver's: a surviving `SQLITE_BUSY` panics here. A keyhive refusal
//! is `Refused`: an encryption it refuses is answered as failed, a locked operation it refuses
//! is rolled back, which `Handle::membership` and `Handle::ingest` report as [`LockedError::Refused`].
//! Every other store error is `StoreFailed`, which the machine answers with a
//! trap: the loop ends with [`Exit::Trapped`], whatever transaction it held is dropped (which rolls
//! it back and frees the writer), and the supervisor tears the hive down. A trap is never
//! answered to a [`Cipher`] call: the call stays pending until the hive is torn down and its
//! future is dropped, and [`Cipher::settle`] to a loop that has ended does nothing. A locked
//! operation waiting gets [`LockedError::Trapped`].

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::error::Error;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use future_form::Sendable;
use futures::channel::oneshot;
use futures::future::Either;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_sqlite::KekSource;
use sqlite_rs::SqliteDb;

pub use access::Access;
pub use access::AccessError;
pub use access::Sessions;
#[cfg(test)]
pub(crate) use access::serving_card;
pub use wire::KeyhiveChanged;
pub use wire::KeyhiveNotifyClient;
pub use wire::KeyhiveNotifyError;
pub use wire::KeyhiveProtocol;
pub use wire::forward;

use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Sealed;
use crate::coordinator::DocId;
use crate::document::CallId;
use crate::document::Outcome;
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

mod access;
mod codec;
mod hive;
#[cfg(test)]
pub(crate) mod tests;
mod wire;

use hive::Decrypted;
use hive::Fail;
use hive::Held;
use hive::Hive;
use hive::Ran;

pub use codec::EpochId;
pub use codec::EpochKey;
pub use codec::Founded;
pub use codec::Founding;
pub use codec::Membership;
pub use hive::Partitions;

/// The content reference of a hive: the hash of an automerge change.
pub type Ref = [u8; 32];

#[derive(Debug, Clone)]
pub struct Config {
    pub boundary: crate::keyhive_boundary::Config,
    /// How many committed events the loop can still be asked to judge eligibility of. Past it
    /// the oldest are forgotten; a session asked about one is not told.
    pub event_memory: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            boundary: crate::keyhive_boundary::Config::default(),
            event_memory: 4096,
        }
    }
}

/// Why a locked operation did not commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockedError {
    /// Keyhive refused it (it is not allowed, or names something unknown). Nothing changed.
    Refused,
    /// The driver ended before it answered: the store failed and the hive is being torn down.
    /// Whether the operation landed is for the next start to find out.
    Trapped,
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
        plains: Vec<Plain>,
        reply: oneshot::Sender<Result<crate::cipher::Prepared, crate::cipher::Refused>>,
    },
    Decrypt {
        doc: DocId,
        payload: Vec<u8>,
        reply: oneshot::Sender<Result<Opened, crate::cipher::Refused>>,
    },
    EpochKey {
        doc: DocId,
        /// The epoch asked for, or the current one.
        epoch: Option<EpochId>,
        reply: oneshot::Sender<Option<EpochKey>>,
    },
    Serve {
        request: ServeRequest,
        reply: oneshot::Sender<Result<Served, crate::cipher::Refused>>,
    },
    Settle {
        token: u64,
        applied: bool,
    },
    Locked {
        op: LockedOp,
        reply: oneshot::Sender<Result<Option<Founded>, Refused>>,
    },
    Evict(DocId),
    SessionOpened {
        session: SessionId,
        principal: Identifier,
    },
    SessionClosed(SessionId),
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
    pub async fn epoch_key(&self, doc: DocId) -> Option<EpochKey> {
        let handle = self.upgrade()?;
        handle.epoch_key(doc).await
    }

    /// [`Handle::epoch_key_for`], or `None` if the loop has ended.
    pub async fn epoch_key_for(&self, doc: DocId, epoch: EpochId) -> Option<SymmetricKey> {
        let handle = self.upgrade()?;
        handle.epoch_key_for(doc, epoch).await
    }

    fn upgrade(&self) -> Option<Handle> {
        Some(Handle {
            inputs: self.inputs.upgrade()?,
        })
    }
}

impl Handle {
    /// Open the keyhive instance over `db` and start the driver: the handle, the hub's
    /// notices, and the loop, which the embedder spawns (`tokio::spawn` natively, `spawn_local`
    /// in the browser). The database must hold the hive's identity, which `keks` unseals; the
    /// loop is `Send` exactly when the store, the signer and the random source are.
    #[expect(clippy::too_many_arguments, reason = "the pieces of one hive")]
    pub async fn start<D, S, R>(
        config: Config,
        clock: Clock,
        db: D,
        parts: big_automata_sqlite::SqlitePartStore<D>,
        keks: impl KekSource,
        signer: S,
        make_rng: Arc<dyn Fn() -> R + Send + Sync>,
        partitions: Partitions,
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
        let hive = Hive::open(
            db,
            parts,
            keks,
            signer,
            make_rng,
            partitions,
            config.event_memory,
        )
        .await
        .unwrap_or_else(|fail| panic!("the keyhive instance did not open: {fail:?}"));
        Self::attach(config.boundary, clock, Arc::new(hive))
    }

    /// [`start`](Self::start) over an instance that is already open.
    pub(crate) fn attach<D, S, R>(
        boundary: crate::keyhive_boundary::Config,
        clock: Clock,
        hive: Arc<Hive<D, S, R>>,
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
            machine: KeyhiveBoundary::new(boundary),
            clock,
            hive,
            notices,
            names: Names::default(),
            principals: BTreeMap::new(),
            waiters: BTreeMap::new(),
            held: BTreeMap::new(),
            keys: EpochKeys::default(),
            rotating: BTreeMap::new(),
            applying: BTreeMap::new(),
            moved: Vec::new(),
            running: false,
            deferred: Vec::new(),
            founding: None,
            next_ask: 0,
            aborts: Aborts::default(),
            cause: None,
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

    /// Change who holds what, under the exclusive lock and one transaction.
    pub async fn membership(&self, change: Membership) -> Result<(), LockedError> {
        self.locked(LockedOp::Membership(change.encode()))
            .await
            .map(|_| ())
    }

    /// Ingest keyhive events a peer sent, under the exclusive lock and one transaction.
    pub async fn ingest(
        &self,
        from: SessionId,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), LockedError> {
        self.locked(LockedOp::Ingest {
            from,
            events: codec::encode_events(events),
        })
        .await
        .map(|_| ())
    }

    /// Found a document under the exclusive lock, in one transaction with the rows the stores write
    /// for it: its root edges and CGKA group (keyhive), the part membership of its readers, and
    /// the name `doc` the machines will know it by, which is known from the commit on (the hub is
    /// told of the epoch move it makes like any locked operation's). Nothing of it exists unless
    /// the whole operation committed.
    ///
    /// With `reserved`, the document's identity is the verifying key of that signing key, so the
    /// caller knows it before the call and a retry after a crash finds the document the first
    /// attempt committed ([`Founded::Document::created`] is then false and nothing else is done).
    /// A caller can derive `reserved` from its own command, which makes the founding idempotent
    /// without a ledger of its own.
    pub async fn found_document(
        &self,
        doc: DocId,
        reserved: Option<ed25519_dalek::SigningKey>,
        founding: &Founding,
    ) -> Result<Founded, LockedError> {
        let kind = codec::FoundKind::Document {
            reserved: reserved.map(|key| key.to_bytes()),
        };
        Ok(self
            .locked(LockedOp::Found {
                doc: Some(doc),
                spec: founding.encode(kind),
            })
            .await?
            .expect("a founding answers what it made"))
    }

    /// Found a group, with its coparents and initial members, in one transaction.
    pub async fn found_group(
        &self,
        founding: &Founding,
    ) -> Result<keyhive_core::principal::group::id::GroupId, LockedError> {
        let founded = self
            .locked(LockedOp::Found {
                doc: None,
                spec: founding.encode(codec::FoundKind::Group),
            })
            .await?
            .expect("a founding answers what it made");
        let Founded::Group { id } = founded else {
            panic!("a group founding makes a group");
        };
        Ok(id)
    }

    /// Take the contact card a peer sent, durably, under the exclusive lock and one transaction.
    /// A session's card must be taken before its first keyhive round: a round cannot complete
    /// if the peer lacks ours, and ours is no use to us until we hold the peer's (the Hub drives
    /// both at session open; see the machine's docs).
    pub async fn receive_contact_card(
        &self,
        from: SessionId,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Result<(), LockedError> {
        self.locked(LockedOp::ContactCard {
            from,
            card: card.to_bytes(),
        })
        .await
        .map(|_| ())
    }

    async fn locked(&self, op: LockedOp) -> Result<Option<Founded>, LockedError> {
        let (reply, answer) = oneshot::channel();
        if !self.request(Input::Locked { op, reply }) {
            return Err(LockedError::Trapped);
        }
        match answer.await {
            Ok(Ok(founded)) => Ok(founded),
            Ok(Err(Refused)) => Err(LockedError::Refused),
            Err(oneshot::Canceled) => Err(LockedError::Trapped),
        }
    }

    /// Another process moved the document's version row.
    pub fn evict(&self, doc: DocId) {
        self.send(Input::Evict(doc));
    }

    /// A peer connected as `principal`. `session` is new.
    pub fn session_opened(&self, session: SessionId, principal: Identifier) {
        self.send(Input::SessionOpened { session, principal });
    }

    pub fn session_closed(&self, session: SessionId) {
        self.send(Input::SessionClosed(session));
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
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        self.ask(|reply| Input::PrepareEncrypt { doc, plains, reply })
            .await
    }

    /// Open `sealed` one after another, in order, each as a request of its own to the loop. The
    /// loop could take them all at once, but a batch is a whole tree's worth on a document's
    /// first read, and one at a time keeps a cancelled read from leaving thousands of keyhive
    /// calls to run for nobody.
    async fn open(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> Result<Vec<Opened>, crate::cipher::Refused> {
        let mut opened = Vec::with_capacity(sealed.len());
        for item in sealed {
            // a fragment is opened as a commit is: it is encrypted under its head's key (see
            // [`Cipher`], rule 4a), so its header names the head and the same call opens it
            let payload = item.blob;
            opened.push(
                self.ask(|reply| Input::Decrypt {
                    doc,
                    payload,
                    reply,
                })
                .await?,
            );
        }
        Ok(opened)
    }

    /// The key `doc`'s members seal ephemeral messages under in its current epoch, with the
    /// epoch's id; `None` while keyhive holds no secret for the document's current epoch (the
    /// first write after a membership change is what makes one). A read: it rotates and commits
    /// nothing, under the shared lock like a decryption. Like a [`Cipher`] call it is never
    /// answered after a trap.
    pub async fn epoch_key(&self, doc: DocId) -> Option<EpochKey> {
        self.ask(|reply| Input::EpochKey {
            doc,
            epoch: None,
            reply,
        })
        .await
    }

    /// The key of `epoch` for `doc`'s ephemeral messages, or `None` if keyhive cannot derive that
    /// epoch's secret: this replica never held it, or the CGKA update that made it has not
    /// arrived. A past epoch still opens, as the content written in it does.
    pub async fn epoch_key_for(&self, doc: DocId, epoch: EpochId) -> Option<SymmetricKey> {
        let keyed = self
            .ask(|reply| Input::EpochKey {
                doc,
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
    pub async fn serve(&self, request: ServeRequest) -> Result<Served, crate::cipher::Refused> {
        self.ask(|reply| Input::Serve { request, reply }).await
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
    async fn prepare_encrypt(
        &self,
        doc: DocId,
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        self.prepare(doc, plains).await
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
}

/// Who waits for an answer the machine will produce.
enum Waiter {
    Encrypt(oneshot::Sender<Result<crate::cipher::Prepared, crate::cipher::Refused>>),
    Decrypt(oneshot::Sender<Result<Opened, crate::cipher::Refused>>),
    EpochKey {
        doc: DocumentId,
        /// The read is of the current epoch.
        current: bool,
        /// The document's generation in [`EpochKeys`] when it was asked.
        generation: u64,
        reply: oneshot::Sender<Option<EpochKey>>,
    },
    Serve(oneshot::Sender<Result<Served, crate::cipher::Refused>>),
    Locked(oneshot::Sender<Result<Option<Founded>, Refused>>),
}

#[derive(Default)]
struct Names {
    by_id: BTreeMap<DocId, DocumentId>,
}

impl Names {
    fn keyhive(&self, doc: DocId) -> DocumentId {
        *self
            .by_id
            .get(&doc)
            .expect("a document is named before it is asked about")
    }
}

/// A call of the loop, one future type for all of them.
enum Call {
    Hydrate(DocumentId),
    /// Each payload is a [`codec::encode_plain`].
    Encrypt {
        doc: DocumentId,
        payloads: Vec<Vec<u8>>,
    },
    Decrypt {
        doc: DocumentId,
        payload: Vec<u8>,
    },
    EpochKey {
        doc: DocumentId,
        epoch: Option<Vec<u8>>,
    },
    Apply(u64),
    Serve(ServeRequest),
    Begin,
    Run {
        op: Option<LockedOp>,
        refill: bool,
        named: BTreeMap<DocId, DocumentId>,
    },
    Commit,
    Rollback,
    Reopen,
    Eligible {
        principal: Identifier,
        events: BTreeSet<EventId>,
    },
}

enum Answer {
    Hydrate(Result<(), Fail>),
    Encrypt(Result<(Prepared, Held), Fail>),
    Decrypt(Result<Decrypted, Fail>),
    EpochKey(Result<Option<Vec<u8>>, Fail>),
    Serve(Result<Served, Fail>),
    Apply(Result<(), Fail>),
    Begin(Result<(), Fail>),
    Run(Result<Ran, Fail>),
    Commit(Result<(), Fail>),
    Rollback(Result<(), Fail>),
    Reopen(Result<(), Fail>),
    Eligible(Result<BTreeSet<EventId>, Fail>),
    Cancelled,
}

struct Done {
    call: CallId,
    answer: Answer,
}

async fn call_hive<D, S, R>(hive: Arc<Hive<D, S, R>>, id: CallId, call: Call) -> Done
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let answer = match call {
        Call::Hydrate(doc) => Answer::Hydrate(hive.hydrate(doc).await),
        // a preparation is named by the call that made it
        Call::Encrypt { doc, payloads } => {
            let items: Vec<_> = payloads.into_iter().map(codec::decode_plain).collect();
            Answer::Encrypt(hive.encrypt(id, doc, &items).await)
        }
        Call::Decrypt { doc, payload } => Answer::Decrypt(hive.decrypt(doc, payload).await),
        Call::EpochKey { doc, epoch } => Answer::EpochKey(
            hive.read("epoch_key", async |keyhive| {
                hive::ops::epoch_key(keyhive, doc, epoch).await
            })
            .await,
        ),
        Call::Serve(request) => Answer::Serve(
            hive.read("serve", async |keyhive| {
                hive::ops::serve(keyhive, request).await
            })
            .await,
        ),
        Call::Apply(token) => Answer::Apply(hive.apply(token).await),
        Call::Begin => Answer::Begin(hive.begin().await),
        Call::Run { op, refill, named } => Answer::Run(hive.run(op, refill, &named).await),
        Call::Commit => Answer::Commit(hive.commit().await),
        Call::Rollback => Answer::Rollback(hive.rollback().await),
        Call::Reopen => Answer::Reopen(hive.reopen().await),
        Call::Eligible { principal, events } => {
            Answer::Eligible(hive.eligible(principal, &events).await)
        }
    };
    Done { call: id, answer }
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
    current: BTreeMap<DocumentId, EpochId>,
    keys: BTreeMap<(DocumentId, EpochId), SymmetricKey>,
    generations: BTreeMap<DocumentId, u64>,
}

impl EpochKeys {
    const CAPACITY: usize = 256;

    fn of(&self, doc: DocumentId, epoch: EpochId) -> Option<EpochKey> {
        let key = self.keys.get(&(doc, epoch))?;
        Some(EpochKey {
            epoch,
            key: key.clone(),
        })
    }

    fn current(&self, doc: DocumentId) -> Option<EpochKey> {
        self.of(doc, *self.current.get(&doc)?)
    }

    fn generation(&self, doc: DocumentId) -> u64 {
        self.generations.get(&doc).copied().unwrap_or(0)
    }

    /// Remember what keyhive answered for `doc`, asked at `generation`.
    fn fill(&mut self, doc: DocumentId, keyed: &EpochKey, current: bool, generation: u64) {
        if self.keys.len() >= Self::CAPACITY {
            self.keys.clear();
            self.current.clear();
        }
        self.keys.insert((doc, keyed.epoch), keyed.key.clone());
        if current && self.generation(doc) == generation {
            self.current.insert(doc, keyed.epoch);
        }
    }

    /// The current epoch of `doc` may have moved.
    fn forget(&mut self, doc: DocumentId) {
        self.current.remove(&doc);
        *self.generations.entry(doc).or_default() += 1;
    }

    fn forget_all(&mut self) {
        for doc in std::mem::take(&mut self.current).into_keys() {
            *self.generations.entry(doc).or_default() += 1;
        }
        // a read in flight for a document that was not remembered must not fill it either
        for generation in self.generations.values_mut() {
            *generation += 1;
        }
    }
}

struct Driver<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    machine: KeyhiveBoundary,
    clock: Clock,
    hive: Arc<Hive<D, S, R>>,
    notices: async_channel::Sender<Notice>,
    names: Names,
    principals: BTreeMap<SessionId, Identifier>,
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
    /// What the founding that is running made, and the name its document will be known by once the
    /// commit lands, from its run until its reply.
    founding: Option<(Founded, Option<(DocId, DocumentId)>)>,
    /// The documents the locked operation that is committing moved (see [`Notice::EpochMoved`]),
    /// from its run until its commit lands or fails.
    moved: Vec<DocId>,
    /// A locked operation's run has been issued and its commit or rollback has not landed.
    running: bool,
    /// The namings that arrived while it ran, held until it ends: its run took the names when it was
    /// issued, so it did not consider these documents, and a name taken now would be acknowledged
    /// to a caller that then reads state this commit has yet to change.
    deferred: Vec<(DocId, DocumentId, oneshot::Sender<()>)>,
    /// The names the loop gives the callers' requests and tickets. The machine's own call ids
    /// are a separate space.
    next_ask: u64,
    aborts: Aborts<CallId>,
    /// The error behind the store failure that is about to trap.
    cause: Option<Box<dyn Error + Send + Sync>>,
}

impl<D, S, R> Driver<D, S, R>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    async fn run(mut self, inputs: async_channel::Receiver<Input>) -> Exit {
        self.machine.prekeys_remaining(self.hive.prekeys().await);
        let mut calls = Pool::default();
        loop {
            let mut evictions = Vec::new();
            let (issued, trapped) = self.flush(&mut evictions);
            // An eviction waits for keyhive's loading lock, which a hydration of the pool holds
            // across its store reads: the pool is driven meanwhile (law 9 of the skeleton). The
            // calls of this batch join it after, so their hydrations still follow the evictions;
            // the outcomes that came meanwhile are fed after the flush that follows.
            let hive = &self.hive;
            let ((), ended) = calls
                .drive(async {
                    for doc in evictions {
                        hive.evict(doc).await;
                    }
                })
                .await;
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
            let now = (self.clock)();
            let due = self.machine.next_due();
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

    fn ask(&mut self) -> u64 {
        self.next_ask += 1;
        self.next_ask
    }

    fn name(&mut self, doc: DocId, keyhive_doc: DocumentId, reply: oneshot::Sender<()>) {
        let old = self.names.by_id.insert(doc, keyhive_doc);
        assert!(
            old.is_none_or(|old| old == keyhive_doc),
            "a document keeps its keyhive identity"
        );
        if reply.send(()).is_err() {
            tracing::debug!(doc, "the namer dropped its wait");
        }
    }

    fn apply_deferred_names(&mut self) {
        for (doc, keyhive_doc, reply) in std::mem::take(&mut self.deferred) {
            self.name(doc, keyhive_doc, reply);
        }
    }

    fn input(&mut self, input: Input) {
        match input {
            Input::Name {
                doc,
                keyhive_doc,
                reply,
            } => {
                if self.running {
                    self.deferred.push((doc, keyhive_doc, reply));
                } else {
                    self.name(doc, keyhive_doc, reply);
                }
            }
            Input::PrepareEncrypt { doc, plains, reply } => {
                let call = self.ask();
                self.waiters.insert(call, Waiter::Encrypt(reply));
                // the machine carries the requests as the opaque bytes it is told to encrypt
                self.machine.prepare_encrypt(
                    call,
                    doc,
                    plains.into_iter().map(codec::encode_plain).collect(),
                );
            }
            Input::Decrypt {
                doc,
                payload,
                reply,
            } => {
                let call = self.ask();
                self.waiters.insert(call, Waiter::Decrypt(reply));
                self.machine.decrypt(call, doc, payload);
            }
            Input::EpochKey { doc, epoch, reply } => {
                let keyhive_doc = self.names.keyhive(doc);
                let hit = match epoch {
                    None => self.keys.current(keyhive_doc),
                    Some(epoch) => self.keys.of(keyhive_doc, epoch),
                };
                if hit.is_some() {
                    // a key the loop already holds is no keyhive call
                    if reply.send(hit).is_err() {
                        tracing::debug!(doc, "the asker dropped its epoch-key read");
                    }
                    return;
                }
                let call = self.ask();
                self.waiters.insert(
                    call,
                    Waiter::EpochKey {
                        doc: keyhive_doc,
                        current: epoch.is_none(),
                        generation: self.keys.generation(keyhive_doc),
                        reply,
                    },
                );
                self.machine
                    .epoch_key(call, doc, epoch.map(|epoch| epoch.as_bytes().to_vec()));
            }
            Input::Serve { request, reply } => {
                let call = self.ask();
                self.waiters.insert(call, Waiter::Serve(reply));
                self.machine.serve(call, request);
            }
            Input::Settle { token, applied } => {
                if !applied {
                    for doc in self.rotating.remove(&token).unwrap_or_default() {
                        self.keys.forget(doc);
                    }
                }
                self.machine.settle_encrypt(token, applied);
            }
            Input::Locked { op, reply } => {
                let ticket = self.ask();
                self.waiters.insert(ticket, Waiter::Locked(reply));
                self.machine.locked(ticket, op);
            }
            Input::Evict(doc) => self.machine.evict(doc),
            Input::SessionOpened { session, principal } => {
                self.principals.insert(session, principal);
                self.machine.session_opened(session);
            }
            Input::SessionClosed(session) => {
                self.principals.remove(&session);
                self.machine.session_closed(session);
            }
        }
    }

    /// Report an outcome to the machine, once.
    fn feed(&mut self, done: Done) {
        let Done { call, answer } = done;
        match answer {
            Answer::Hydrate(result) => {
                let ended = self.ended(result);
                self.machine.hydrated(call, ended);
            }
            Answer::Encrypt(result) => {
                // the machine's token for the preparation is this call's id
                let result = result.map(|(prepared, held)| {
                    self.held.insert(call, held);
                    prepared
                });
                let ended = self.ended(result);
                self.machine.encrypted(call, ended);
            }
            Answer::Decrypt(result) => {
                // the machine's answer carries the plaintext, so whether there was a key travels
                // inside it
                let ended = self.ended(result.map(codec::encode_decrypted));
                self.machine.decrypted(call, ended);
            }
            Answer::EpochKey(result) => {
                let ended = self.ended(result);
                self.machine.epoch_keyed(call, ended);
            }
            Answer::Serve(result) => {
                let ended = self.ended(result);
                self.machine.served(call, ended);
            }
            Answer::Apply(result) => {
                // the rotation is the document's current epoch now, applied or refused (a refused
                // apply reloads the document from rows that hold it)
                for doc in self.applying.remove(&call).unwrap_or_default() {
                    self.keys.forget(doc);
                }
                let ended = self.ended(result);
                self.machine.applied(call, ended);
            }
            Answer::Begin(result) => {
                let ended = self.ended(result);
                self.machine.began(call, ended);
            }
            Answer::Run(result) => {
                let result = result.map(|ran| {
                    self.moved = ran.moved;
                    self.founding = ran.founded.map(|founded| (founded, ran.naming));
                    ran.report
                });
                let ended = self.ended(result);
                self.machine.ran(call, ended);
            }
            Answer::Commit(result) => {
                self.running = false;
                let moved = std::mem::take(&mut self.moved);
                if result.is_ok()
                    && let Some((_, Some((doc, keyhive_doc)))) = &self.founding
                {
                    // from here the machines may ask about the document
                    self.names.by_id.insert(*doc, *keyhive_doc);
                }
                if result.is_ok() {
                    for doc in &moved {
                        self.keys.forget(self.names.keyhive(*doc));
                    }
                }
                if result.is_ok() && !moved.is_empty() {
                    // the hub outlives the driver, so a closed channel is a bug
                    self.notices
                        .try_send(Notice::EpochMoved { docs: moved })
                        .expect("the hub outlives the keyhive driver");
                }
                self.apply_deferred_names();
                let ended = self.ended(result);
                self.machine.committed(call, ended);
            }
            Answer::Rollback(result) => {
                self.running = false;
                self.apply_deferred_names();
                let ended = self.ended(result);
                self.machine.rolled_back(call, ended);
            }
            Answer::Reopen(result) => {
                // the instance is new: whatever was prepared on the old one is gone, and the keys it
                // read are of an epoch that may not be current
                self.rotating.clear();
                self.keys.forget_all();
                let ended = self.ended(result);
                self.machine.reopened(call, ended);
            }
            Answer::Eligible(result) => {
                self.aborts.finish(&call);
                let ended = self.ended(result);
                self.machine.eligible(call, ended);
            }
            Answer::Cancelled => {
                self.aborts.finish(&call);
                self.machine.eligible(call, Ended::Cancelled);
            }
        }
    }

    fn ended<T>(&mut self, result: Result<T, Fail>) -> Ended<T> {
        match result {
            Ok(value) => Ended::Done(value),
            Err(Fail::Refused) => Ended::Refused,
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
                            self.keys.forget(*doc);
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
                    self.machine.settle_encrypt(prepared.token, false);
                }
            }
            Command::Decrypted { call, outcome, .. } => {
                let Some(Waiter::Decrypt(reply)) = self.waiters.remove(&call) else {
                    panic!("a decryption is answered to its asker");
                };
                let answer = match outcome {
                    Outcome::Done(payload) => Ok(codec::decode_decrypted(payload)),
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
                    doc,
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
                        self.keys.fill(doc, &keyed, current, generation);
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
                let founded = self.founding.take().map(|(founded, _)| founded);
                // a dropped caller has no use for the verdict
                if reply.send(result.map(|()| founded)).is_err() {
                    tracing::debug!(ticket, "the caller dropped its locked operation");
                }
            }

            other => unreachable!("not an answer: {other:?}"),
        }
    }

    /// Take the machine's commands until it owes none: the answers to callers and the hub go
    /// out now, a document to evict goes into `evictions` (the loop runs those before any call
    /// of the batch is polled, which keeps a hydration after an eviction after it), and the
    /// calls come back for the pool. `Some` is the step a trap happened in, which ends the loop.
    fn flush(
        &mut self,
        evictions: &mut Vec<DocumentId>,
    ) -> (Vec<impl Future<Output = Done> + use<D, S, R>>, Option<Step>) {
        let mut issued = Vec::new();
        let mut cmds = Vec::new();
        loop {
            self.machine.flush((self.clock)(), &mut cmds);
            if cmds.is_empty() {
                return (issued, None);
            }
            for cmd in cmds.drain(..) {
                let (id, work) = match cmd {
                    Command::Hydrate { call, doc } => {
                        (call, Call::Hydrate(self.names.keyhive(doc)))
                    }
                    Command::Encrypt { call, doc, changes } => (
                        call,
                        Call::Encrypt {
                            doc: self.names.keyhive(doc),
                            payloads: changes,
                        },
                    ),
                    Command::Decrypt { call, doc, payload } => (
                        call,
                        Call::Decrypt {
                            doc: self.names.keyhive(doc),
                            payload,
                        },
                    ),
                    Command::EpochKey { call, doc, epoch } => (
                        call,
                        Call::EpochKey {
                            doc: self.names.keyhive(doc),
                            epoch,
                        },
                    ),
                    Command::Serve { call, request } => (call, Call::Serve(request)),
                    Command::ApplyEncrypt { call, token } => {
                        self.applying
                            .insert(call, self.rotating.remove(&token).unwrap_or_default());
                        (call, Call::Apply(token))
                    }
                    Command::DropEncrypt { token } => {
                        self.hive.drop_prepared(token);
                        continue;
                    }
                    Command::Evict { doc } => {
                        self.keys.forget(self.names.keyhive(doc));
                        evictions.push(self.names.keyhive(doc));
                        continue;
                    }
                    Command::AcquireLock { call } => {
                        self.hive.acquire_lock();
                        self.machine.lock_acquired(call);
                        continue;
                    }
                    Command::Begin { call } => (call, Call::Begin),
                    Command::Run { call, op, refill } => {
                        self.running = true;
                        (
                            call,
                            Call::Run {
                                op,
                                refill,
                                named: self.names.by_id.clone(),
                            },
                        )
                    }
                    Command::Commit { call } => (call, Call::Commit),
                    Command::Rollback { call } => (call, Call::Rollback),
                    Command::Reopen { call } => (call, Call::Reopen),
                    Command::ReleaseLock => {
                        self.hive.release_lock();
                        continue;
                    }
                    Command::Eligible {
                        call,
                        session,
                        events,
                    } => {
                        let principal = *self
                            .principals
                            .get(&session)
                            .expect("a session is asked about while it is open");
                        let eligible = self.aborts.track(
                            call,
                            call_hive(
                                Arc::clone(&self.hive),
                                call,
                                Call::Eligible { principal, events },
                            ),
                            Done {
                                call,
                                answer: Answer::Cancelled,
                            },
                        );
                        issued.push(Either::Left(eligible));
                        continue;
                    }
                    Command::Notify { session, events } => {
                        // the hub outlives the driver, so a closed channel is a bug
                        self.notices
                            .try_send(Notice::Notify { session, events })
                            .expect("the hub outlives the keyhive driver");
                        continue;
                    }
                    Command::Cancel { call } => {
                        self.aborts.cancel(&call);
                        continue;
                    }
                    answer @ (Command::Encrypted { .. }
                    | Command::Decrypted { .. }
                    | Command::EpochKeyed { .. }
                    | Command::Served { .. }
                    | Command::Reply { .. }) => {
                        self.answer(answer);
                        continue;
                    }
                    Command::Trap { during } => return (issued, Some(during)),
                };
                issued.push(Either::Right(call_hive(Arc::clone(&self.hive), id, work)));
            }
        }
    }
}
