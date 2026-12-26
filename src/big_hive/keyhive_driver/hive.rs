//! The keyhive instance and everything the driver does to it and its stores. The loop in
//! [`super`] decides which of these to call and when; nothing here knows about the machine.
//!
//! Every method answers `Result<_, Fail>`: [`Fail::Refused`] is keyhive's own rule saying no and
//! leaves the store fine, [`Fail::Store`] is a store failure that is not contention. Contention
//! (`SQLITE_BUSY` that survived the busy timeout) panics where it is seen, because with one
//! writer process it means a second writer exists.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::error::Error;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

/// How many times a batch of changes was prepared again after keyhive refused one as
/// `StaleWrite`, process-wide. `prepare_contents` explains why a restart is the answer; the
/// cost census reads this over burst cases to show how often it happens.
#[cfg(test)]
pub(crate) static PREPARE_RESTARTS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Individuals' keyhive instances opened and closed, process-wide: the cost census waits on the
/// close of an idle instance and reads what the open and the close cost.
#[cfg(test)]
pub(crate) static INSTANCES_OPENED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static INSTANCES_CLOSED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

use crate::HiveNamespaces as _;
use crate::HivePartStore;
use beekem::error::CgkaError;
use beekem::operation::CgkaOperation;
use big_automata::part_store::PolicyChange;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_sqlite::SqlitePartTx;
use future_form::FutureForm;
use future_form::Sendable;
use futures::future::BoxFuture;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_content::ancestor_key::AncestorKey;
use keyhive_content::application_secret::ApplicationSecret;
use keyhive_content::encrypted::EncryptedContent;
use keyhive_content::envelope::Envelope;
use keyhive_content::store::memory::MemoryCiphertextStore;
use keyhive_core::certificate::decode_stored;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::error::not_found::NotFound;
use keyhive_core::event::Event;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::keyhive::EncryptContentError;
use keyhive_core::keyhive::Keyhive;
use keyhive_core::keyhive::PreparedContent;
use keyhive_core::listener::cgka::CgkaListener;
use keyhive_core::listener::deque::Deque;
use keyhive_core::listener::membership::MembershipListener;
use keyhive_core::listener::prekey::PrekeyListener;
use keyhive_core::principal::active::LocalPrekeySecret;
use keyhive_core::principal::document::DecryptError;
use keyhive_core::principal::document::EncryptError;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::principal::individual::op::add_key::AddKeyOp;
use keyhive_core::principal::individual::op::rotate_key::RotateKeyOp;
use keyhive_core::store::HydrateError;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_crypto::verified::Signed;
use keyhive_crypto::verified::Verified;
use keyhive_sqlite::KekSource;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::SharedTx;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use subduction_keyhive::NativeKeyhiveError;

use super::Ref;
use super::codec;
use super::codec::Founded;
use super::codec::Membership;
use crate::cipher::Plain;
use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::executor::Executed;
use crate::executor::KeyhiveRows;
use crate::executor::Rows;
use crate::executor::Stop;
use crate::keyhive_boundary::EventId;
use crate::keyhive_boundary::LockedOp;
use crate::keyhive_boundary::Prepared;
use crate::keyhive_boundary::Report;
use crate::keyhive_boundary::SessionId;
use crate::translate::Genesis;
use crate::translate::Unsealed;
use crate::translate::Write;

mod annotations;
pub(crate) mod author;
pub(super) mod closure;
pub(super) mod ops;
pub(crate) mod shared_keys;
pub(crate) mod sibling;
use ops::Applied;
use ops::Operation;

type Kh<D, S, R> = Keyhive<
    Sendable,
    S,
    Ref,
    Vec<u8>,
    MemoryCiphertextStore<Ref, Vec<u8>>,
    Capture,
    R,
    SqliteKeyline<ContentHeads<Ref>, D>,
    SqliteKeyhiveStore<Ref, D>,
>;

/// Why a call did not produce its answer.
#[derive(Debug)]
pub(crate) enum Fail {
    /// Keyhive's own rules said no. The store is fine.
    Refused,
    /// The store failed for a reason other than contention.
    Store(Box<dyn Error + Send + Sync>),
    /// A document of a locked operation's plan writes had its key epoch moved since it was
    /// encrypted. The operation is refused, and the caller is told which document.
    Stale(DocId),
    /// The caller's rows ([`crate::executor::Rows`]) refused; nothing was stored.
    RowsAborted,
    /// Keyhive refused the step of a plan's membership batch at this position (see
    /// [`Batch`](super::codec::Batch)). Nothing was stored.
    Membership(usize),
    /// Keyhive refused the founding at this position among the documents a plan founds (a root it
    /// does not know, a founder that cannot start the document's history ...). Nothing was stored.
    Founding(usize),
    /// Keyhive would not encrypt the plan's change of this document (the plan's author may not
    /// write it once the batch is applied). Nothing was stored.
    Denied(DocId),
    /// The acting individual's keys are not usable: the embedder could not give them, or its
    /// signer refused to sign the run's prekey refill (a keystore that is locked or unreachable).
    /// Nothing was stored.
    Keys,
}

/// A store failure, after checking it is not contention.
pub(crate) fn fault(error: impl Into<Box<dyn Error + Send + Sync>>) -> Fail {
    let error = error.into();
    let mut link: Option<&(dyn Error + 'static)> = Some(&*error);
    while let Some(link_error) = link {
        assert!(
            !matches!(
                link_error.downcast_ref::<SqlError>(),
                Some(SqlError::Busy(_))
            ),
            "write contention: a second writer exists on the hive's database: {error}"
        );
        link = link_error.source();
    }
    Fail::Store(error)
}

/// A signature that cannot be made is keyhive saying no; any other failure of a served read is the
/// store's.
/// Instrumentation: what a decryption left closed, and whether the CGKA operation each closed
/// item's group secret came from is in this instance's graph of the document (`origin_known`:
/// false means the operation never reached us, a keyhive pull gap; true with the item still closed
/// means the operation is here and the secret cannot be derived, GAP4's shape).
async fn report_closed<D, S, R>(
    inst: &Inst<D, S, R>,
    doc: DocumentId,
    items: &[Arc<EncryptedContent<Vec<u8>, Ref>>],
    plains: &[Option<Vec<u8>>],
    (closed_after_cgka, start): (usize, usize),
    listed: &BTreeMap<Ref, SymmetricKey>,
) where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let still: Vec<&Arc<EncryptedContent<Vec<u8>, Ref>>> = items
        .iter()
        .zip(plains)
        .filter(|(_, plain)| plain.is_none())
        .map(|(item, _)| item)
        .collect();
    if still.is_empty() {
        return;
    }
    let hex_prefix = |bytes: &[u8]| {
        format!(
            "{:02x}{:02x}{:02x}{:02x}",
            bytes[0], bytes[1], bytes[2], bytes[3]
        )
    };
    let known: BTreeSet<[u8; 32]> = inst
        .keyhive
        .cgka_ops_for_doc(&doc)
        .await
        .unwrap_or_default()
        .iter()
        .map(|op| *op.digest().raw.as_bytes())
        .collect();
    tracing::info!(
        ?doc,
        origins = ?still.iter().map(|item| hex_prefix(item.group_secret_origin_hash.raw.as_bytes())).collect::<Vec<_>>(),
        items = items.len(),
        closed_after_cgka,
        start,
        still_closed = still.len(),
        closed_refs = ?still.iter().map(|item| hex_prefix(&item.content_ref)).collect::<Vec<_>>(),
        origin_known = ?still
            .iter()
            .map(|item| known.contains(item.group_secret_origin_hash.raw.as_bytes()))
            .collect::<Vec<_>>(),
        listed_but_absent = ?listed.keys().map(|content_ref| hex_prefix(content_ref)).collect::<Vec<_>>(),
        "INSTR decrypt left items closed"
    );
}

/// What `register` needs from Keyline to name a run's membership events: the subject of the
/// delegation each revocation among `reported` and `handed` revokes (by the revocation's digest,
/// none if the set does not hold the delegation), and what the subject of each delegation or
/// revocation reaches (whose readers its event moves). It runs before the run closes its
/// `SharedTx`: the routed handle reads through the run's transaction only while the slot holds it,
/// and once the slot is closed a read opens a snapshot of its own under the writer this task holds,
/// which a backend with one connection (the browser) never grants. Read here it also sees a
/// delegation this very run wrote.
async fn membership_touched<D: SqliteDb>(
    keyline: &SqliteKeyline<ContentHeads<Ref>, D>,
    reported: &[Event<Ref>],
    handed: &[Event<Ref>],
) -> Result<Touched, Fail> {
    let mut touched = Touched::default();
    for event in reported.iter().chain(handed) {
        let subject = match event {
            Event::Delegated(signed) => {
                let (_, delegation): (Identifier, Delegation) =
                    decode_stored::<_, std::convert::Infallible>(signed)
                        .expect("keyhive reported a delegation it could decode");
                delegation.subject
            }
            Event::Revoked(signed) => {
                let (_, revocation): (
                    Identifier,
                    keyline::revocation::Revocation<ContentHeads<Ref>>,
                ) = decode_stored::<_, std::convert::Infallible>(signed)
                    .expect("keyhive reported a revocation it could decode");
                let delegation =
                    Keyline::<Sendable>::get(keyline, CertificateId::Delegation(revocation.revoke))
                        .await
                        .map_err(fault)?
                        .value;
                let Some(Certificate::Delegation(delegation)) = delegation else {
                    continue;
                };
                let (_, delegation): (Identifier, Delegation) =
                    decode_stored::<_, std::convert::Infallible>(&delegation)
                        .expect("the set holds delegations it can decode");
                touched.revoked.insert(event.digest(), delegation.subject);
                delegation.subject
            }
            _ => continue,
        };
        if let std::collections::btree_map::Entry::Vacant(slot) = touched.reach.entry(subject) {
            slot.insert(
                Keyline::<Sendable>::positive_reach_of(keyline, subject)
                    .await
                    .map_err(fault)?
                    .value,
            );
        }
    }
    Ok(touched)
}

/// What [`membership_touched`] read before the run closed its transaction.
#[derive(Default)]
struct Touched {
    revoked: HashMap<Digest<Event<Ref>>, Identifier>,
    reach: BTreeMap<Identifier, BTreeSet<Identifier>>,
}

/// Open the closed of `plains` (items not yet opened) with the keys `key_of` has for them, adding
/// what each opened item lists as its ancestors to `listed`. Answers the references it opened,
/// with the key. A key that does not open its item leaves it closed.
fn open_with(
    doc: DocumentId,
    items: &[Arc<EncryptedContent<Vec<u8>, Ref>>],
    plains: &mut [Option<Vec<u8>>],
    listed: &mut BTreeMap<Ref, SymmetricKey>,
    key_of: impl Fn(&Ref) -> Option<SymmetricKey>,
) -> Vec<(Ref, SymmetricKey)> {
    let mut opened = Vec::new();
    for (plain, encrypted) in plains.iter_mut().zip(items) {
        if plain.is_some() {
            continue;
        }
        let Some(key) = key_of(&encrypted.content_ref) else {
            continue;
        };
        if let Ok((envelope, _)) = Envelope::<Ref, Vec<u8>>::open(encrypted, &key, doc.into()) {
            listed.extend(envelope.ancestors);
            *plain = Some(envelope.plaintext);
            opened.push((encrypted.content_ref, key));
        }
    }
    opened
}

fn read_fault<E: Error + Send + Sync + 'static>(error: NativeKeyhiveError<E>) -> Fail {
    match error {
        NativeKeyhiveError::Sign(_) => Fail::Refused,
        error => fault(error),
    }
}

fn hydrate_fault(error: HydrateError) -> Fail {
    match error {
        HydrateError::Store(inner) | HydrateError::Keyline(inner) => fault(inner),
    }
}

/// An individual's key or key-encryption keys are not available now (the embedder's keyring is
/// locked, or holds none): the individual cannot be opened. That is a condition of the world, not
/// of the store, so it is not a fault of the hive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the key material of the individual is not available")]
pub struct KeyUnavailable;

/// Where the hive gets what it may not make or keep itself: each individual's signing key and
/// the key-encryption keys that wrap the data-encryption keys of its secrets in the database.
/// The embedder owns both (they live outside the database), and is asked each time an instance
/// is opened, so the hive holds a key only while the individual's instance is open.
pub trait Individuals<S>: Send + Sync + 'static {
    /// The signing key of `who`.
    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<S, KeyUnavailable>>;

    /// The key-encryption keys of `who`, the same every time for the same individual.
    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Arc<dyn KekSource>, KeyUnavailable>>;
}

/// What the embedder gives a keyhive driver besides the database: where each individual's keys
/// come from, the randomness its instances draw, and, to found documents that hold content, the
/// writer of a founding's first history.
pub struct Embedding<D: SqliteDb, S, R> {
    pub individuals: Arc<dyn Individuals<S>>,
    pub make_rng: Arc<dyn Fn() -> R + Send + Sync>,
    /// A hive without one founds empty documents only: asking it for content is a programming
    /// error.
    pub founder: Option<Arc<dyn Founder<D>>>,
}

/// What a [`Founder`] wrote, kept by the run until its transaction commits.
pub type Written = Box<dyn std::any::Any + Send>;

/// What a locked operation writes in its own transaction, besides the rows keyhive's run makes:
/// carried beside the operation, not inside its payload, because the machine does not look
/// inside an operation and these are large and already in memory.
#[derive(Default)]
pub struct Attached {
    /// The first history of each document the operation founds, in founding order (`None`: an empty
    /// document). Empty when it founds none.
    pub genesis: Vec<Option<Genesis>>,
    /// The writes of the plan the operation is part of, already encrypted: they commit in the
    /// operation's transaction, so the operation and the plan are one commit. A founding that
    /// finds its document made (an earlier attempt's whole founding stands) takes none and is
    /// refused.
    pub writes: Vec<Write>,
    /// The changes of a plan whose run encrypts them (a membership batch's plan), which the run
    /// encrypts after the batch and then writes as it writes `writes` ([`Attached::seal`]).
    pub unsealed: Vec<Unsealed>,
    /// The optional decision that follows the batch's ordinary membership changes.
    pub(crate) annotations: Option<crate::certificates::Annotations>,
    /// The caller's own rows, written in the same transaction after the plan's ([`Rows`]).
    pub rows: Option<Rows>,
}

impl Attached {
    /// Encrypt the documents of a membership-batch plan ([`Attached::unsealed`]), after the batch
    /// is applied in memory and before anything is written, apply each encryption at once (as
    /// [`Hive::encrypt_genesis`] does; a run that does not commit reopens the instance, which
    /// forgets them) and add each as a write.
    ///
    /// The order is the point. A membership batch moves the key epoch of every document it
    /// touches (a revocation rotates the CGKA keys), so an encryption made before the run, as the
    /// shared path does, would be under an epoch the batch has already left and would always be
    /// stale. Here the keyhive instance already holds the batch's CGKA operations, so each
    /// document is prepared under the epoch the batch produced, and the exclusive lock the run
    /// holds means nothing moves it before the commit. A document the batch took the plan's
    /// author out of is refused ([`Fail::Denied`]) and the whole run rolls back.
    ///
    /// Each document is hydrated first (nothing hydrated it: no Document asked for an encryption
    /// of it), and what the preparation reports is moved into `reported` before and dropped after
    /// (the rows of the encryption carry it). Answers the events the machine is told of.
    async fn seal<D, S, R>(
        &mut self,
        hive: &Hive<D, S, R>,
        inst: &Inst<D, S, R>,
        named: &ops::RunNames<'_>,
        reported: &mut Vec<Event<Ref>>,
        hydrated: &mut BTreeSet<DocumentId>,
    ) -> Result<Vec<EventId>, Fail>
    where
        D: SqliteDb,
        S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
        R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
    {
        let mut told = Vec::new();
        let keks = hive
            .state
            .lock()
            .expect("never held across a panic")
            .plan_keks
            .take();
        if self.unsealed.is_empty() {
            return Ok(told);
        }
        let keks = keks.expect("membership edits have sibling key sources loaded before Begin");
        assert!(
            hive.founder.is_some(),
            "a hive with no founder commits no plan"
        );
        for entry in std::mem::take(&mut self.unsealed) {
            let doc = entry.doc;
            let keyhive_doc = named
                .get(doc)
                .expect("a plan's document is one the machines know");
            inst.keyhive
                .hydrate(keyhive_doc)
                .await
                .map_err(hydrate_fault)?;
            hydrated.insert(keyhive_doc);
            while let Some(event) = inst.capture.pop_earliest().await {
                reported.push(event);
            }
            // An edit can build on heads written or read by another local individual. Adopt
            // those keys inside this transaction, where both the membership batch and the
            // routed Keyhive store's next read can see them.
            shared_keys::adopt_predecessors(hive, inst, keyhive_doc, &entry.plains, Some(&keks))
                .await?;
            let (contents, ciphertexts, events, held) =
                match hive.prepare(inst, keyhive_doc, &entry.plains).await {
                    Err(Fail::Refused) => return Err(Fail::Denied(doc)),
                    other => other?,
                };
            for content in contents {
                inst.keyhive
                    .apply_prepared_encryption(content)
                    .await
                    .map_err(|error| match error {
                        EncryptContentError::Hydrate(error) => hydrate_fault(error),
                        _ => Fail::Denied(doc),
                    })?;
            }
            inst.capture.clear().await;
            told.extend(events);
            self.writes.push(entry.write(crate::cipher::Prepared {
                // nothing settles it: it is applied above, and no epoch validates it
                token: 0,
                epoch: 0,
                ciphertexts,
                pcs_update_hashes: held.pcs_update_hashes,
                rows: held.rows,
                fragments: held.fragments,
            }));
        }
        Ok(told)
    }

    /// Whether the operation that founded `found_docs` (made `founded`) may carry these.
    /// A founding that finds its document made is an earlier attempt's whole founding, which wrote
    /// its plan with it: this plan's writes cannot be applied to what that left, so it is refused.
    fn check(&self, found_docs: &[DocId], founded: &[Founded]) -> Result<(), Fail> {
        // (a batch plan's entries are encrypted by its run, so they come with no founding)
        assert!(
            self.writes.is_empty() && self.genesis.iter().all(Option::is_none)
                || !found_docs.is_empty()
                || !self.unsealed.is_empty(),
            "only a document founding or a batch carries writes"
        );
        if !(self.writes.is_empty() && self.unsealed.is_empty()) {
            // the position of the first document among the plan's foundings
            let documents = founded
                .iter()
                .filter(|founded| matches!(founded, Founded::Document { .. }));
            if let Some(at) = documents
                .into_iter()
                .position(|founded| matches!(founded, Founded::Document { created: false, .. }))
            {
                return Err(Fail::Founding(at));
            }
        }
        Ok(())
    }

    /// Write the first histories of a founding (`sealed`, each with the document it is of) and its plan's
    /// `writes` into `tx` through the founder, if there is anything to write. The histories are
    /// written as `by`, the individual that runs the founding. A document of the
    /// writes whose epoch moved refuses the run ([`Fail::Stale`]): it is rolled back, the
    /// instances reopened (the founding happened in memory), and the caller learns which
    /// document moved.
    async fn write_into<D: SqliteDb>(
        founder: Option<&dyn Founder<D>>,
        tx: &mut SqlitePartTx<D>,
        by: IndividualId,
        sealed: Vec<(DocId, Genesis, crate::cipher::Prepared)>,
        Attached {
            mut writes, rows, ..
        }: Attached,
    ) -> Result<Option<Written>, Fail> {
        // the histories first, in founding order, then the plan's own writes
        writes.splice(
            0..0,
            sealed
                .into_iter()
                .map(|(doc, genesis, prepared)| genesis.write(doc, by, prepared)),
        );
        // a plan that founds empty documents has no writes, and its rows (which may record the
        // documents) still commit with it
        if writes.is_empty() && rows.is_none() {
            return Ok(None);
        }
        let founder = founder.expect("a hive with no founder founds no content");
        match founder.write(tx, writes, rows).await {
            Ok(written) => Ok(Some(written)),
            Err(Stop::Stale(doc)) => Err(Fail::Stale(doc)),
            Err(Stop::Rows) => Err(Fail::RowsAborted),
            Err(Stop::Fault(error)) => Err(fault(error)),
        }
    }
}

/// Where the rows a locked run's transaction carries besides keyhive's own are written: into that
/// transaction, so that they commit with the run or not at all. A founded document's first
/// history is one (the keyhive run has already encrypted it under the document's founding epoch,
/// which it must do under the exclusive lock because the document does not exist for anyone
/// before the commit), and the writes of the plan the founding is part of are the others. The
/// founder seals the ciphertexts into the sedimentree's signed commits and fragments, and writes
/// them, the tree's heads and the documents' frontiers with the stores' own writers
/// ([`Executor::write_into`](crate::executor::Executor::write_into)). The facade's is the
/// [`SqliteBackend`](crate::backend::SqliteBackend), whose translator and executor make the
/// rows of every other write.
pub trait Founder<D: SqliteDb>: Send + Sync + 'static {
    /// Write the commits, fragments, trees and frontiers of `writes` into `tx`. The caller
    /// commits `tx`, then hands what this returned to [`committed`](Self::committed). A document
    /// whose epoch moved since its content was encrypted stops it ([`Stop::Stale`]); either way
    /// the caller's transaction is rolled back.
    fn write<'a>(
        &'a self,
        tx: &'a mut SqlitePartTx<D>,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> BoxFuture<'a, Result<Written, Stop>>;

    /// The transaction `written` was written in is durable, and the part store's commit drew
    /// `parts_rev`: the stores' observers move (the tree's change feed, its caches). Answers
    /// what each document's tree reported.
    fn committed(
        &self,
        written: Written,
        parts_rev: Option<big_automata_rpc_core::Rev>,
    ) -> Executed;
}

/// How the part store names the access feed's object and part. The key scheme is the embedder's;
/// group-part membership is not the driver's (the group-part worker derives it).
#[derive(Clone, Copy)]
pub struct Partitions {
    /// The object that holds a subject's entry of the local access feed
    /// ([`access_feed`](crate::access_feed)).
    pub access: fn(Identifier) -> ObjKey,
    /// The access feed's one part: no peer is ever granted it.
    pub access_part: fn() -> PartKey,
}

/// What keyhive announces to its listener: the events [`Deque`] queues, and the secret half of
/// every prekey this replica generated, which the events leave out. A locked operation persists
/// exactly these new secrets, so it never has to read the identity's whole key set to find them.
#[derive(Clone, Default)]
pub(crate) struct Capture {
    events: Deque<Ref>,
    /// Pushed by keyhive's own listener callbacks (`&self`, from inside a keyhive call) and taken
    /// by the locked operation that made them: a few non-await statements over a plain `Vec`,
    /// between keyhive's callback and this driver's call, which no loop owns. Kept a `std` mutex.
    /// (The old runtime's keyhive listener held its storage the same way,
    /// `big_repo/keyhive_listener.rs:38`.)
    secrets: Arc<Mutex<Vec<(ShareKey, ShareSecretKey)>>>,
}

impl Capture {
    async fn begin_run(&self) {
        // Keyhive generates prekeys only inside a locked run, and a run takes what it
        // announced before it ends. A secret found here was announced outside one, or by a
        // run that was cut off on an instance that was kept: its prekey is not in the store,
        // and starting over from it would publish a key whose secret is lost.
        assert!(
            self.take_secrets().is_empty(),
            "a prekey secret was announced outside a locked run and never persisted"
        );
        self.clear().await;
    }

    async fn pop_earliest(&self) -> Option<Event<Ref>> {
        self.events.pop_earliest().await
    }

    async fn clear(&self) {
        self.events.clear().await;
    }

    async fn drain_into(&self, reported: &mut Vec<Event<Ref>>) {
        while let Some(event) = self.pop_earliest().await {
            reported.push(event);
        }
    }

    fn take_secrets(&self) -> Vec<(ShareKey, ShareSecretKey)> {
        std::mem::take(&mut *self.secrets.lock().expect("never held across a panic"))
    }

    fn keep(&self, secret: Option<&LocalPrekeySecret>) {
        if let Some(secret) = secret {
            self.secrets
                .lock()
                .expect("never held across a panic")
                .push((secret.share_key(), secret.share_secret_key().clone()));
        }
    }
}

impl PrekeyListener<Sendable> for Capture {
    fn on_prekeys_expanded<'a>(
        &'a self,
        new_prekey: &'a Arc<Signed<AddKeyOp>>,
        local_secret: Option<&'a LocalPrekeySecret>,
    ) -> <Sendable as FutureForm>::Future<'a, ()> {
        Sendable::from_future(async move {
            self.keep(local_secret);
            PrekeyListener::<Sendable>::on_prekeys_expanded(&self.events, new_prekey, local_secret)
                .await
        })
    }

    fn on_prekey_rotated<'a>(
        &'a self,
        rotate_key: &'a Arc<Signed<RotateKeyOp>>,
        local_secret: Option<&'a LocalPrekeySecret>,
    ) -> <Sendable as FutureForm>::Future<'a, ()> {
        Sendable::from_future(async move {
            self.keep(local_secret);
            PrekeyListener::<Sendable>::on_prekey_rotated(&self.events, rotate_key, local_secret)
                .await
        })
    }
}

impl CgkaListener<Sendable> for Capture {
    fn on_cgka_op<'a>(
        &'a self,
        data: &'a Arc<keyhive_crypto::verified::Verified<CgkaOperation>>,
    ) -> <Sendable as FutureForm>::Future<'a, ()> {
        CgkaListener::<Sendable>::on_cgka_op(&self.events, data)
    }
}

impl MembershipListener<Sendable, Ref> for Capture {
    fn on_delegation<'a>(
        &'a self,
        data: &'a Arc<Verified<Delegation>>,
    ) -> <Sendable as FutureForm>::Future<'a, ()> {
        MembershipListener::<Sendable, Ref>::on_delegation(&self.events, data)
    }

    fn on_revocation<'a>(
        &'a self,
        data: &'a Arc<Verified<keyline::revocation::Revocation<ContentHeads<Ref>>>>,
    ) -> <Sendable as FutureForm>::Future<'a, ()> {
        MembershipListener::<Sendable, Ref>::on_revocation(&self.events, data)
    }
}

/// A preparation that has not settled: the prepared writes of one batch, in the order they apply.
struct Preparation {
    contents: Vec<PreparedContent<Ref>>,
}

/// When the exclusive keyhive lock was taken, and how long each hold lasted, from the grant to the
/// release, for a census to read (see `e2e::test2::plan_census`). // INSTR
#[cfg(test)]
static LOCK_TAKEN: Mutex<Option<web_time::Instant>> = Mutex::new(None); // INSTR
#[cfg(test)]
pub(crate) static LOCK_HOLDS: Mutex<Vec<std::time::Duration>> = Mutex::new(Vec::new()); // INSTR

/// What a locked run reports to the loop.
/// A founded document is named to the hive in the operation that makes it, so what the run reports
/// of it (that it is loaded, that its epoch and readers moved) is not missed; the name is kept once
/// the commit lands. A founded group has no name to give, but its founder's standing is an access
/// feed entry, so it joins `affected` too.
fn name_founded(
    named: &mut ops::RunNames<'_>,
    found_docs: &[DocId],
    founded: &[Founded],
    affected: &mut BTreeSet<DocumentId>,
) -> Vec<(DocId, DocumentId)> {
    // the documents among `founded` are the ones `found_docs` name, in the same order
    let mut names = found_docs.iter();
    let mut naming = Vec::with_capacity(found_docs.len());
    for founded in founded {
        match *founded {
            Founded::Document { id, .. } => {
                let doc = *names.next().expect("a founded document has its name");
                named.insert(doc, id);
                affected.insert(id);
                naming.push((doc, id));
            }
            Founded::Group { id } => {
                affected.insert(DocumentId::from(Identifier::from(id)));
            }
        }
    }
    naming
}

/// What a locked run is given ([`Hive::run`]): the op (or only a refill), every document the
/// machines know, the transaction it writes into, and what the driver's sibling index holds. One
/// value, so the loop's `Call` carries it boxed and stays small.
pub(super) struct RunInputs {
    pub op: Option<LockedOp>,
    pub refill: bool,
    pub named: Arc<super::Names>,
    pub attached: Attached,
    pub index: sibling::Index,
}

pub(crate) struct Ran {
    pub report: Report,
    /// The documents whose epoch or readers the run moved (see [`Notice::EpochMoved`]).
    ///
    /// [`Notice::EpochMoved`]: super::Notice::EpochMoved
    pub moved: Vec<DocId>,
    /// What a founding made.
    pub founded: Vec<Founded>,
    /// The groups a plan's batch founded, in the order of their steps.
    pub groups: BTreeMap<usize, GroupId>,
    /// The names the founded documents are known by, to keep once the commit lands.
    pub naming: Vec<(DocId, DocumentId)>,
    /// What the run leaves for the sibling index when its commit lands (local sibling sync).
    pub landed: sibling::Landed,
}

/// What an encryption leaves for the commit that carries it, beside the machine's [`Prepared`]:
/// the keyhive rows of the whole batch, and for each change the hash of the PCS update (the CGKA
/// operation that generated the group secret the content was encrypted under), which indexes the
/// stored blob.
pub(crate) struct Held {
    pub rows: KeyhiveRows<Ref>,
    pub pcs_update_hashes: Vec<[u8; 32]>,
    /// The encoded blob of the fragment each change heads, where it heads one.
    pub fragments: Vec<Option<Vec<u8>>>,
}

/// A decryption keyhive answered. A key that has not arrived is an answer, not a failure: it is
/// how a document learns that it must park.
pub(crate) enum Decrypted {
    Plain(Vec<u8>),
    NoKey,
}

/// Which keyhive events the driver can still be asked about, by the name the machine knows them
/// by: the resource each concerns, which is what eligibility is decided on. Bounded: past
/// `cap` the oldest are forgotten, and a session asked about one is not told (it learns by the
/// hub's keyhive round).
struct Events {
    next: EventId,
    subjects: BTreeMap<EventId, Identifier>,
    /// What each event touches, for local sibling sync: its subject, and for a delegation or a
    /// revocation everything the subject reaches positively (a CGKA operation touches its
    /// document alone).
    touch: BTreeMap<EventId, BTreeSet<Identifier>>,
    order: VecDeque<EventId>,
    cap: usize,
}

impl Events {
    fn register(&mut self, subject: Identifier, touch: BTreeSet<Identifier>) -> EventId {
        self.next += 1;
        let id = self.next;
        self.subjects.insert(id, subject);
        self.touch.insert(id, touch);
        self.order.push_back(id);
        while self.order.len() > self.cap {
            let oldest = self.order.pop_front().expect("over the cap, so not empty");
            self.subjects.remove(&oldest);
            self.touch.remove(&oldest);
        }
        id
    }
}

/// What a locked operation has written and not yet committed.
struct Locked<D: SqliteDb> {
    /// The individual whose run this is.
    who: IndividualId,
    tx: SqlitePartTx<D>,
    /// What the persisted set of that individual's waiting events becomes when the commit lands.
    pending: HashSet<Digest<StaticEvent<Ref>>>,
    /// What the founder wrote of a founded document's first history, whose stores' observers
    /// move once the commit lands.
    written: Option<Written>,
}

/// One individual's keyhive instance, open: the instance, what it announced, and the handles to
/// the stores its secrets are in.
pub(crate) struct Inst<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    pub(crate) keyhive: Kh<D, S, R>,
    /// The same signer as the instance's, for plan annotations Keyhive does not mint itself.
    signer: S,
    capture: Capture,
    /// The individual's own handle on the stores, which the driver reads committed state through
    /// (epochs, cached keys) and writes through a transaction it owns.
    store: SqliteKeyhiveStore<Ref, D>,
    /// The waiting events the store holds, so a locked operation writes only what is new. Read
    /// and replaced only by the exclusive operation (the one writer), at its write and at its
    /// commit, so nothing contends; the mutex is what lets an `Arc<Inst>` shared with the
    /// concurrent shared-lock calls be updated through `&self`. A `std` mutex, cloned out and
    /// never held across an await.
    persisted_pending: Mutex<HashSet<Digest<StaticEvent<Ref>>>>,
    /// The keys opened items listed for content whose key we do not hold: it is in no batch yet,
    /// and the batch it arrives in may hold nothing that names it (its descendant was read
    /// earlier). Memory only: a restart starts a document's reading over from the whole tree, so
    /// a batch then holds both. An entry leaves when its content is opened, and only content with
    /// no key of ours is kept, so what stays is what has not arrived. A `std` mutex: the
    /// hydrations of different documents overlap under the shared lock and each holds this for a
    /// few non-await statements over a plain map.
    ///
    /// Not the key cache of the store: that one holds the keys of content we wrote (opened
    /// before its rotation is applied) and read, and opening from it would make a write's own
    /// content readable early (law 9 of the [`Cipher`](crate::cipher)).
    listed: Mutex<BTreeMap<(DocumentId, Ref), SymmetricKey>>,
}

impl<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng + rand08::RngCore>
    Inst<D, S, R>
where
    S: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    /// One founded document's first history, encrypted (see [`Hive::encrypt_genesis`]).
    async fn encrypt_genesis_of(
        &self,
        hive: &Hive<D, S, R>,
        doc: DocumentId,
        genesis: &Genesis,
        reported: &mut Vec<Event<Ref>>,
    ) -> Result<(crate::cipher::Prepared, Vec<EventId>), Fail> {
        while let Some(event) = self.capture.pop_earliest().await {
            reported.push(event);
        }
        let (contents, ciphertexts, events, held) =
            hive.prepare(self, doc, &genesis.plains).await?;
        for content in contents {
            self.keyhive
                .apply_prepared_encryption(content)
                .await
                .map_err(|error| match error {
                    EncryptContentError::Hydrate(error) => hydrate_fault(error),
                    _ => Fail::Refused,
                })?;
        }
        self.capture.clear().await;
        let prepared = crate::cipher::Prepared {
            // a founding settles nothing and validates no epoch
            token: 0,
            epoch: 0,
            ciphertexts,
            pcs_update_hashes: held.pcs_update_hashes,
            rows: held.rows,
            fragments: held.fragments,
        };
        Ok((prepared, events))
    }

    /// Which of `candidates` (plus `affected` and `touched`) this instance holds loaded, by their
    /// machine names. One that has no name yet is loaded all the same and cannot be listed: it is
    /// evicted when it is named ([`Hive::evict_loaded`]).
    async fn loaded(
        &self,
        named: &ops::RunNames<'_>,
        mut candidates: BTreeSet<DocumentId>,
        affected: &BTreeSet<DocumentId>,
        touched: &Touched,
    ) -> Vec<DocId> {
        candidates.extend(affected.iter().copied());
        for (&subject, reached) in &touched.reach {
            candidates.insert(DocumentId::from(subject));
            candidates.extend(reached.iter().copied().map(DocumentId::from));
        }
        let mut loaded = Vec::new();
        for keyhive_doc in candidates {
            let Some(doc) = named.doc_of(keyhive_doc) else {
                continue;
            };
            if self.keyhive.has_document(keyhive_doc).await {
                loaded.push(doc);
            }
        }
        loaded.sort_unstable();
        loaded
    }
}

struct State<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    /// The instances that are open. All of them share one Keyline store and its insert lock
    /// ([`Keyhive::open_sibling`]), so they are dropped together when a locked operation fails.
    instances: BTreeMap<IndividualId, Arc<Inst<D, S, R>>>,
    /// The preparations made and not yet applied or dropped, with the individual they were made
    /// by.
    prepared: BTreeMap<u64, (IndividualId, Preparation)>,
    events: Events,
    locked: Option<Locked<D>>,
    /// Key-encryption keys for sibling lookups during this membership plan only. An embedder may
    /// itself query the database to find a key, so these are loaded before taking SQLite's writer.
    plan_keks: Option<BTreeMap<IndividualId, Arc<dyn KekSource>>>,
    /// Individuals whose instance was opened holding waiting events, until the driver asks for
    /// them to be retried (local sibling sync).
    reopened_pending: Vec<IndividualId>,
}

/// The keyhive instances of the hive (one per individual that is in use, opened when first
/// asked for), their stores, and the bookkeeping around them.
pub(crate) struct Hive<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    /// The Keyline handle the driver itself reads committed state through: eligibility.
    keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    /// The handle the keyhive instances hold. While a locked operation runs it reads and writes
    /// through its transaction.
    routed_keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    db: D,
    parts: HivePartStore<D>,
    shared: SharedTx<D::Write>,
    /// Where each individual's signing key and key-encryption keys come from.
    individuals: Arc<dyn Individuals<S>>,
    make_rng: Arc<dyn Fn() -> R + Send + Sync>,
    partitions: Partitions,
    /// Where a founding's first history is written. A hive without one founds empty documents
    /// only: asking it for content is a programming error.
    founder: Option<Arc<dyn Founder<D>>>,
    /// The loop's bookkeeping (the open instances, the preparations, the open transaction). The
    /// driver's calls are futures in one pool of the loop, and the shared-lock ones run
    /// concurrently (see the module docs of [`super`]), so each reaches this through `&self`:
    /// a single `&mut` owner would serialize calls the machine lets overlap. Held for a few
    /// non-await statements only, so a `std` mutex. The old runtime kept the same kind of state
    /// inside its keyhive actor (`big_repo/runtime2/keyhive_dispatcher.rs:49`).
    state: Mutex<State<D, S, R>>,
    /// Keyhive calls of the shared kind in flight, and whether the exclusive lock is held: the
    /// machine promises these never overlap, and the driver checks the promise.
    pub(crate) shared_calls: AtomicUsize,
    exclusive: AtomicBool,
    /// Key pairs the locked operations have written, for a test to see the cost follow what each
    /// did.
    #[cfg(test)]
    pub(crate) key_pairs_put: AtomicUsize,
    /// Documents whose readers the locked operations have worked out.
    #[cfg(test)]
    pub(crate) readers_computed: AtomicUsize,
    #[cfg(test)]
    pub(crate) trace: Mutex<Vec<&'static str>>,
    /// Makes every run refuse after it has written everything, to see what a refusal leaves.
    #[cfg(test)]
    pub(crate) refuse_runs: AtomicBool,
    /// Leaves a rotation's leaf secret out of the rows its commit carries: the bug the
    /// durability law (see the module docs) rules out, planted to show the conformance suite
    /// catches it.
    #[cfg(test)]
    pub(crate) drop_rotation_secret: AtomicBool,
    /// Preparations to apply as soon as the batch being prepared has made its first item: the
    /// interleaving of another preparation's apply into a batch, which is a race in the loop, made
    /// to happen on every run.
    #[cfg(test)]
    pub(crate) land_during_prepare: Mutex<Vec<u64>>,
}

/// Counts a shared keyhive call while it runs.
struct SharedCall<'a>(&'a AtomicUsize);

impl Drop for SharedCall<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<D, S, R> Hive<D, S, R>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    /// A hive over `db` with no instance open: each individual's is opened when first asked for
    /// ([`inst`](Self::inst)).
    pub(crate) fn open(
        db: D,
        parts: HivePartStore<D>,
        Embedding {
            individuals,
            make_rng,
            founder,
        }: Embedding<D, S, R>,
        partitions: Partitions,
        event_memory: usize,
    ) -> Self {
        let keyline = SqliteKeyline::new(db.clone());
        let shared = SharedTx::new();
        let routed_keyline = keyline.routed(shared.clone());
        Self {
            keyline,
            routed_keyline,
            db,
            parts,
            shared,
            individuals,
            make_rng,
            partitions,
            founder,
            state: Mutex::new(State {
                instances: BTreeMap::new(),
                prepared: BTreeMap::new(),
                events: Events {
                    next: 0,
                    subjects: BTreeMap::new(),
                    touch: BTreeMap::new(),
                    order: VecDeque::new(),
                    cap: event_memory,
                },
                locked: None,
                plan_keks: None,
                reopened_pending: Vec::new(),
            }),
            shared_calls: AtomicUsize::new(0),
            exclusive: AtomicBool::new(false),
            #[cfg(test)]
            trace: Mutex::new(Vec::new()),
            #[cfg(test)]
            key_pairs_put: AtomicUsize::new(0),
            #[cfg(test)]
            readers_computed: AtomicUsize::new(0),
            #[cfg(test)]
            refuse_runs: AtomicBool::new(false),
            #[cfg(test)]
            drop_rotation_secret: AtomicBool::new(false),
            #[cfg(test)]
            land_during_prepare: Mutex::new(Vec::new()),
        }
    }

    /// `who`'s instance, opened if it is not: its keyhive over its own scoped stores and the
    /// keyhive of any instance that is open as a sibling, so they share one Keyline store and its
    /// insert lock. Two callers asking for the same closed instance share one: both may build it,
    /// since the key and the stores are awaited, and the insert keeps the first (below).
    ///
    /// An individual the embedder cannot give a key or key-encryption keys for is
    /// [`Fail::Keys`]: it is not usable now, which is no fault of the store.
    pub(crate) async fn inst(&self, who: IndividualId) -> Result<Arc<Inst<D, S, R>>, Fail> {
        if let Some(open) = self.open_inst(who) {
            return Ok(open);
        }
        let (signer, keks) = match futures::future::try_join(
            self.individuals.signer(who),
            self.individuals.keks(who),
        )
        .await
        {
            Ok(keys) => keys,
            Err(unavailable) => {
                tracing::warn!(%unavailable, "an individual is not usable");
                return Err(Fail::Keys);
            }
        };
        assert_eq!(
            IndividualId::try_from(signer.verifying_key())
                .expect("a signing key is a valid individual"),
            who,
            "the embedder's key for an individual is that individual's"
        );
        let store = SqliteKeyhiveStore::new(self.db.clone(), who, keks);
        closure::prune(self, who, &store).await?;
        let routed = store.routed(self.shared.clone());
        let capture = Capture::default();
        let sibling = self
            .state
            .lock()
            .expect("never held across a panic")
            .instances
            .values()
            .next()
            .map(|open| open.keyhive.clone());
        let annotation_signer = signer.clone();
        let keyhive = match sibling {
            Some(sibling) => {
                sibling
                    .open_sibling(
                        signer,
                        MemoryCiphertextStore::new(),
                        capture.clone(),
                        routed,
                        (self.make_rng)(),
                    )
                    .await
            }
            None => {
                Keyhive::open(
                    signer,
                    MemoryCiphertextStore::new(),
                    capture.clone(),
                    self.routed_keyline.clone(),
                    routed,
                    (self.make_rng)(),
                )
                .await
            }
        }
        .map_err(fault)?;
        let persisted_pending: HashSet<_> =
            keyhive.pending_event_hashes().await.into_iter().collect();
        let inst = Arc::new(Inst {
            keyhive,
            signer: annotation_signer,
            capture,
            store,
            persisted_pending: Mutex::new(persisted_pending),
            listed: Mutex::default(),
        });
        let mut state = self.state.lock().expect("never held across a panic");
        // Two openers of one closed instance can be here at once (the loop opens an instance it
        // is about to call while the call, a hydration, opens it itself), both having found none
        // before awaiting the key and the stores. The first to insert keeps its instance and the
        // late one is dropped, its opener taking the first's: a replaced instance would strand the
        // caller that loaded a document into the first (the second knows nothing of it, and keyhive
        // refuses an encryption with `NotLoaded`). Every instance is opened here, so this is the
        // one place that needs the check.
        if let Some(first) = state.instances.get(&who) {
            return Ok(Arc::clone(first));
        }
        // an instance opened with waiting events replays them once (nothing else would until its
        // next ingest, and what they wait for may have landed through a sibling meanwhile)
        if !inst
            .persisted_pending
            .lock()
            .expect("never held across a panic")
            .is_empty()
        {
            state.reopened_pending.push(who);
        }
        state.instances.insert(who, Arc::clone(&inst));
        drop(state);
        #[cfg(test)]
        INSTANCES_OPENED.fetch_add(1, Ordering::Relaxed); // INSTR
        Ok(inst)
    }

    pub(crate) fn open_inst(&self, who: IndividualId) -> Option<Arc<Inst<D, S, R>>> {
        self.state
            .lock()
            .expect("never held across a panic")
            .instances
            .get(&who)
            .cloned()
    }

    /// Close `who`'s instance, which the caller has seen idle: nothing of it is in flight and
    /// nothing prepared on it is waiting. What it held in memory is read again from the rows when
    /// it is next opened.
    pub(crate) fn close(&self, who: IndividualId) {
        let mut state = self.state.lock().expect("never held across a panic");
        assert!(
            state.prepared.values().all(|(by, _)| *by != who),
            "an instance is closed with a preparation outstanding"
        );
        state.instances.remove(&who);
        #[cfg(test)]
        INSTANCES_CLOSED.fetch_add(1, Ordering::Relaxed); // INSTR
        self.note("close");
    }

    /// Record `what` in the test trace; outside tests it is nothing.
    fn note(&self, what: &'static str) {
        #[cfg(test)]
        self.trace
            .lock()
            .expect("never held across a panic")
            .push(what);
        #[cfg(not(test))]
        let _: &str = what;
    }

    /// A shared keyhive call is starting. Panics if the exclusive lock is held.
    fn shared(&self) -> SharedCall<'_> {
        assert!(
            !self.exclusive.load(Ordering::SeqCst),
            "a shared keyhive call started under the exclusive lock"
        );
        self.shared_calls.fetch_add(1, Ordering::SeqCst);
        SharedCall(&self.shared_calls)
    }

    // ── the shared calls ────────────────────────────────────────────────────────────────────

    pub(crate) async fn hydrate(&self, who: IndividualId, doc: DocumentId) -> Result<(), Fail> {
        let _call = self.shared();
        self.note("hydrate");
        let inst = self.inst(who).await?;
        inst.keyhive.hydrate(doc).await.map_err(hydrate_fault)
    }

    /// Prepare `items` (each a content reference `head`, its `parents` as predecessors, and the
    /// bytes) as the content of `doc`, in order, as one preparation. The caller chooses the
    /// references (they are the sedimentree commits' ids and causal parents), so a later write
    /// that names this content as a predecessor finds the key stored for exactly that reference.
    ///
    /// Each item is prepared with the earlier ones handed to keyhive: nothing of the batch is
    /// stored yet, so a parent that is an earlier item takes its key from there, and an earlier
    /// item's rotation is accounted for so that the items apply in order without going stale.
    pub(crate) async fn encrypt(
        &self,
        who: IndividualId,
        token: u64,
        doc: DocumentId,
        items: &[Plain],
    ) -> Result<(Prepared, Held), Fail> {
        let _call = self.shared();
        self.note("encrypt");
        let instr_start = web_time::Instant::now(); // INSTR
        let inst = self.inst(who).await?;
        let instr_inst = instr_start.elapsed(); // INSTR
        shared_keys::adopt_predecessors(self, &inst, doc, items, None).await?;
        let (contents, ciphertexts, events, held) = self.prepare(&inst, doc, items).await?;
        let instr_prepare = instr_start.elapsed() - instr_inst; // INSTR
        // Read here, still under the shared lock and before any row of this preparation is
        // written: the epoch is what the store holds of the document's CGKA operations, which is
        // what the memory this encryption used was built from (preparing changes none).
        let epoch = self.epoch(&inst, doc).await?;
        tracing::info!(items = items.len(), ?instr_inst, ?instr_prepare, total = ?instr_start.elapsed(), "INSTR keyhive encrypt timing"); // INSTR
        self.state
            .lock()
            .expect("never held across a panic")
            .prepared
            .insert(token, (who, Preparation { contents }));
        Ok((
            Prepared {
                ciphertexts,
                events,
                epoch,
            },
            held,
        ))
    }

    /// Prepare each of `items` against the document's CGKA graph, each one against the plans of
    /// the ones before it.
    ///
    /// Preparations are shared-lock calls, and so is the apply of another one: it may land
    /// between two items of this batch, growing the document's CGKA graph under the plans the
    /// batch has made so far. Keyhive then refuses the next item (`StaleWrite`: its `earlier`
    /// plans were made from the smaller graph) and says to prepare again. Nothing of a
    /// preparation is stored, so the batch is made again from its first item, on the graph
    /// that has landed. It cannot go on past the applies that are in flight: each pass is
    /// refused only by one that landed during it.
    ///
    /// Why a retry and not a lock (decided 2026-11-29, open to review): `StaleWrite` is
    /// keyhive's optimistic-concurrency answer, "your plans were made on an older graph, make
    /// them again", so re-preparing is the protocol's own path, not a recovery guess. The
    /// alternative is taking the exclusive lock for every checkpoint or rotation apply, which
    /// would serialize those applies against every batch being prepared on every document of
    /// the instance, to close a window that is milliseconds wide. The retry costs one wasted
    /// preparation per landed apply (CPU only: nothing is stored or sent before the batch
    /// finishes) and is bounded by the applies in flight, since a pass is refused only by an
    /// apply that landed during it. What would change the answer: a workload where applies
    /// land continuously during long batches (a relay rotating keys under a writer storm), so
    /// a batch keeps restarting; the bench's burst cases should count restarts to show it.
    /// Pinned by `tests/keys.rs` (an apply landed after the first item) and the shrunk
    /// proptest seed in `tests/generative.txt`.
    async fn prepare_contents(
        &self,
        inst: &Inst<D, S, R>,
        doc: DocumentId,
        items: &[Plain],
    ) -> Result<Vec<PreparedContent<Ref>>, Fail> {
        let keyhive = &inst.keyhive;
        let mut contents: Vec<PreparedContent<Ref>> = Vec::with_capacity(items.len());
        'batch: loop {
            contents.clear();
            for Plain {
                head,
                parents,
                bytes,
                ..
            } in items
            {
                let (head, parents) = (
                    *head.as_bytes(),
                    parents
                        .iter()
                        .map(|parent| *parent.as_bytes())
                        .collect::<Vec<Ref>>(),
                );
                let earlier: Vec<&PreparedContent<Ref>> = contents.iter().collect();
                match keyhive
                    .prepare_encrypt_content(doc, &head, &parents, bytes, &earlier)
                    .await
                {
                    Ok(content) => {
                        contents.push(content);
                        #[cfg(test)]
                        if contents.len() == 1 {
                            let landing = std::mem::take(
                                &mut *self
                                    .land_during_prepare
                                    .lock()
                                    .expect("never held across a panic"),
                            );
                            for token in landing {
                                self.apply(token)
                                    .await
                                    .expect("the preparation that lands applies");
                            }
                        }
                    }
                    Err(EncryptContentError::EncryptError(
                        EncryptError::FailedToMakeAppSecret(CgkaError::StaleWrite),
                    )) => {
                        #[cfg(test)]
                        PREPARE_RESTARTS.fetch_add(1, Ordering::Relaxed); // INSTR
                        continue 'batch;
                    }
                    Err(EncryptContentError::Hydrate(error)) => return Err(hydrate_fault(error)),
                    Err(error) => {
                        tracing::warn!(?error, "keyhive refused an encryption");
                        return Err(Fail::Refused);
                    }
                }
            }
            break;
        }
        Ok(contents)
    }

    /// Prepare `items` as `encrypt` describes, on `inst`, and leave the settling to the caller:
    /// the preparations to apply once the rows commit, what the machine is told, and what the
    /// commit carries. The caller holds the shared lock (a preparation) or the exclusive one (a
    /// founding that encrypts its first history in its own run).
    async fn prepare(
        &self,
        inst: &Inst<D, S, R>,
        doc: DocumentId,
        items: &[Plain],
    ) -> Result<(Vec<PreparedContent<Ref>>, Vec<Vec<u8>>, Vec<EventId>, Held), Fail> {
        let contents = self.prepare_contents(inst, doc, items).await?;
        let mut ciphertexts = Vec::with_capacity(contents.len());
        let mut pcs_update_hashes = Vec::with_capacity(contents.len());
        let mut fragments = Vec::with_capacity(contents.len());
        for (content, item) in contents.iter().zip(items) {
            let encrypted = content.encrypted_content();
            ciphertexts.push(encrypted.encode().into_bytes());
            pcs_update_hashes.push(*encrypted.group_secret_origin_hash.raw.as_bytes());
            fragments.push(item.fragment.as_deref().map(|bundle| {
                // The bundle is a second encryption of the same block: same reference and
                // predecessors, so the key keyhive derived for the change is the fragment's too,
                // and the envelope carries the same predecessors' keys, read back out of the
                // change's own (a nonce is synthetic over the plaintext, so one key over two
                // plaintexts is safe). A reader of the fragment alone learns the head's key from
                // it. In a batch each item that heads a fragment is sealed so, under its own key.
                let key = content.application_secret_key();
                let doc_id: Identifier = doc.into();
                let (envelope, _): (Envelope<Ref, Vec<u8>>, _) =
                    Envelope::open(encrypted, &key, doc_id)
                        .expect("a ciphertext just made opens under its own key");
                let ancestors: Vec<AncestorKey<Ref>> = envelope
                    .ancestors
                    .into_iter()
                    .map(|(content_ref, key)| {
                        AncestorKey::from_trusted_storage(content_ref, doc_id, key)
                    })
                    .collect();
                let secret = ApplicationSecret::new(
                    key,
                    encrypted.group_secret_hash,
                    encrypted.group_secret_origin_hash,
                    encrypted.content_ref,
                    encrypted.pred_refs,
                );
                let (sealed, _) = secret
                    .try_encrypt::<Vec<u8>>(doc_id, &ancestors, bundle)
                    .expect("the change's own predecessors are the secret's predecessors");
                sealed.encode().into_bytes()
            }));
        }
        // The rows the commit carries for the encryption: each content's key, and what the
        // preparation issued before it (a rotation's leaf key and operation, the operations it
        // had to catch up on). What a preparation brought the document up to date with is kept
        // until a write applies, so the last one of the batch carries all of it, and only a
        // write's own rotation is that write's: at most the first one of the batch makes one.
        let mut rows = KeyhiveRows::default();
        let mut cgka: Vec<Arc<Verified<CgkaOperation>>> = Vec::new();
        if let Some(last) = contents.last() {
            rows.key_pairs
                .extend(last.preliminary().key_pairs.iter().cloned());
            cgka.extend(last.preliminary().cgka_ops.iter().cloned());
        }
        for content in &contents {
            if let Some((op, key_pair)) = content.rotation() {
                #[cfg(test)]
                let planted = self.drop_rotation_secret.load(Ordering::SeqCst);
                #[cfg(not(test))]
                let planted = false;
                if !planted {
                    rows.key_pairs.push(key_pair);
                }
                cgka.push(Arc::new(op.clone()));
            }
        }
        let ops: Vec<DocumentId> = cgka
            .iter()
            .map(|op| DocumentId::from(op.payload().doc_id))
            .collect();
        if !cgka.is_empty() {
            rows.cgka_ops.push((doc, cgka));
        }
        for (item, content) in items.iter().zip(&contents) {
            rows.content_keys
                .push((doc, *item.head.as_bytes(), content.application_secret_key()));
        }
        let mut state = self.state.lock().expect("never held across a panic");
        let events = ops
            .into_iter()
            .map(|op_doc| {
                let subject: Identifier = op_doc.into();
                state.events.register(subject, BTreeSet::from([subject]))
            })
            .collect();
        Ok((
            contents,
            ciphertexts,
            events,
            Held {
                rows,
                pcs_update_hashes,
                fragments,
            },
        ))
    }

    /// Encrypt the first history of the document a run just founded, and apply it at once. `None`
    /// is a founding with none, and a founding that found its document made (`created` false) is
    /// an earlier attempt's whole founding, content included, and takes none.
    ///
    /// The history is encrypted here, in the run that makes the document, because the document
    /// exists for no one before its transaction commits, so there is no shared-lock encryption
    /// to prepare it with. It is the batch the shared path prepares ([`prepare`](Self::prepare)):
    /// every predecessor of a change is an earlier item of the batch, whose key is taken from
    /// there, so nothing of any other document's keys is needed. It is applied before the
    /// commit: if the transaction does not commit, the failure reopens the instance, which
    /// forgets it. Answers what the founder seals (the ciphertexts and the rows they carry) and
    /// the events the machine is told of. What keyhive reported of the founding is moved into
    /// `reported` first, and what applying the encryption reports is dropped, as for any write:
    /// the rows of the encryption carry it.
    async fn encrypt_genesis(
        &self,
        inst: &Inst<D, S, R>,
        genesis: Vec<Option<Genesis>>,
        found_docs: &[DocId],
        founded: &[Founded],
        reported: &mut Vec<Event<Ref>>,
    ) -> Result<(Vec<(DocId, Genesis, crate::cipher::Prepared)>, Vec<EventId>), Fail> {
        // the first histories, the names and the founded documents are in the same order
        let documents = found_docs.iter().zip(
            founded
                .iter()
                .filter(|founded| matches!(founded, Founded::Document { .. })),
        );
        let mut sealed = Vec::new();
        let mut events = Vec::new();
        for (at, ((name, founded), genesis)) in documents.zip(genesis).enumerate() {
            let Some(genesis) = genesis else {
                continue;
            };
            let Founded::Document { id: doc, created } = *founded else {
                unreachable!("filtered to documents");
            };
            assert!(
                self.founder.is_some(),
                "a hive with no founder founds no content"
            );
            if !created {
                continue;
            }
            let (prepared, held_events) = inst
                .encrypt_genesis_of(self, doc, &genesis, reported)
                .await
                .map_err(|fail| match fail {
                    // keyhive would not encrypt the first history of this founding
                    Fail::Refused => Fail::Founding(at),
                    other => other,
                })?;
            sealed.push((*name, genesis, prepared));
            events.extend(held_events);
        }
        Ok((sealed, events))
    }

    /// Apply a preparation whose commit landed. Refused if the document's CGKA group changed
    /// since it was prepared.
    pub(crate) async fn apply(&self, token: u64) -> Result<(), Fail> {
        let _call = self.shared();
        self.note("apply");
        let (who, Preparation { contents }) = self
            .state
            .lock()
            .expect("never held across a panic")
            .prepared
            .remove(&token)
            .expect("an apply is issued for a preparation that is held");
        let instr_start = web_time::Instant::now(); // INSTR
        let inst = self.inst(who).await?;
        // In the order they were prepared: each was prepared as if the ones before it were applied.
        for content in contents {
            inst.keyhive
                .apply_prepared_encryption(content)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    EncryptContentError::Hydrate(error) => hydrate_fault(error),
                    _ => Fail::Refused,
                })?;
        }
        tracing::info!(total = ?instr_start.elapsed(), "INSTR keyhive apply timing"); // INSTR
        Ok(())
    }

    pub(crate) fn drop_prepared(&self, token: u64) {
        self.state
            .lock()
            .expect("never held across a panic")
            .prepared
            .remove(&token)
            .expect("a drop is issued for a preparation that is held");
    }

    /// Decrypt `payload`, a [batch](codec::encode_batch) of encoded ciphertexts of `doc`, answering
    /// one [`Decrypted`] per item, in order. Keyhive not having an item's key is
    /// [`Decrypted::NoKey`]; ciphertext it rejects for any other reason refuses the batch.
    ///
    /// **Causally.** An item whose key the CGKA group cannot derive (content written in an epoch
    /// our membership was not part of, as when it was written concurrently with our grant) is
    /// still opened if another item of the batch lists it as an ancestor: a write's envelope
    /// carries the key of each predecessor it names. So the batch is opened in two steps. Every
    /// item is tried under the key the CGKA group derives, and each one that opens says which
    /// ancestors it lists, with their keys. The listed ones that are still closed are where keyhive's
    /// causal walk ([`Keyhive::try_causal_decrypt_from_keys`], over a store of the batch's closed
    /// items) starts, and it follows their own ancestors in turn. This visits a descendant's
    /// ancestors, as walking from the descendants did, whatever order the batch is in: the
    /// entrypoints are the ancestors listed by what opened, so nothing is opened twice and
    /// nothing opens from an item that is itself closed.
    ///
    /// The walk's results are only the keys: each closed item is opened by the key the walk found
    /// for its reference, which is also right for a fragment, whose blob shares its head's
    /// reference and key with the commit's but not its bytes. An item the walk could not open
    /// with the key it was listed under (a malformed envelope, from a peer that holds a key) stays
    /// [`Decrypted::NoKey`], as old big_repo treated a partial walk: the rest of the batch opens.
    ///
    /// Every key opened, derived or learned, is kept in the store, in one transaction: it is the
    /// only way to name this content as a predecessor of a later write. Keyhive remembers the
    /// walk's keys in memory itself.
    pub(crate) async fn decrypt(
        &self,
        who: IndividualId,
        doc: DocumentId,
        blobs: Vec<Vec<u8>>,
    ) -> Result<Vec<Decrypted>, Fail> {
        let _call = self.shared();
        self.note("decrypt");
        let mut items = Vec::new();
        for blob in blobs {
            let Ok(encrypted) = EncryptedContent::<Vec<u8>, Ref>::decode(&blob) else {
                return Err(Fail::Refused);
            };
            items.push(Arc::new(encrypted));
        }
        let inst = self.inst(who).await?;
        let keyhive = &inst.keyhive;
        let mut plains: Vec<Option<Vec<u8>>> = vec![None; items.len()];
        let mut keys: Vec<(Ref, SymmetricKey)> = Vec::new();
        let mut learned_out: Vec<(Ref, SymmetricKey)> = Vec::new();
        // A refusal ends the batch, and the keys of the items opened before it are still kept.
        let mut verdict: Result<(), Fail> = Ok(());
        // what opened items list as their ancestors
        let mut listed: BTreeMap<Ref, SymmetricKey> = BTreeMap::new();
        for (plain, encrypted) in plains.iter_mut().zip(&items) {
            match keyhive.try_decrypt_content_keyed(doc, encrypted).await {
                Ok((envelope, key)) => {
                    keys.push((encrypted.content_ref, key));
                    listed.extend(envelope.ancestors);
                    *plain = Some(envelope.plaintext);
                }
                Err(DecryptError::KeyNotFound) => {}
                Err(DecryptError::Store(message) | DecryptError::KeylineStorage(message)) => {
                    verdict = Err(Fail::Store(message.into()));
                    break;
                }
                Err(_) => {
                    verdict = Err(Fail::Refused);
                    break;
                }
            }
        }
        if verdict.is_ok() {
            // Keys kept before open what is closed: our own learned ones, then a sibling's (see
            // `shared_keys`); a sibling's are new to us and are kept as ours.
            let from_siblings =
                shared_keys::open_kept(self, &inst, doc, &items, &mut plains, &mut listed).await?;
            for (content_ref, key) in from_siblings {
                keys.push((content_ref, key.clone()));
                learned_out.push((content_ref, key));
            }
            // What items of earlier batches listed (kept below) opens what is closed here: a
            // descendant that was read first has no need to be in this batch. A key a peer's
            // envelope listed and nobody checked that does not open the content it was listed
            // for leaves it closed, as a malformed walk does.
            let mut remembered = inst.listed.lock().expect("never held across a panic");
            let opened = open_with(doc, &items, &mut plains, &mut listed, |content_ref| {
                remembered.get(&(doc, *content_ref)).cloned()
            });
            for (content_ref, key) in opened {
                remembered.remove(&(doc, content_ref));
                keys.push((content_ref, key.clone()));
                learned_out.push((content_ref, key));
            }
        }
        let closed: Vec<usize> = (0..items.len())
            .filter(|&at| plains[at].is_none())
            .collect();
        let start: Vec<(Ref, SymmetricKey)> = closed
            .iter()
            .filter_map(|&at| {
                let content_ref = items[at].content_ref;
                listed.remove(&content_ref).map(|key| (content_ref, key))
            })
            .collect();
        if verdict.is_ok() && !start.is_empty() {
            let store = MemoryCiphertextStore::new();
            for &at in &closed {
                store.insert(Arc::clone(&items[at])).await;
            }
            let walked = match keyhive
                .try_causal_decrypt_from_keys::<Sendable, _, Vec<u8>>(doc, &start, &store)
                .await
            {
                Ok(walked) => walked,
                Err(error) => {
                    tracing::warn!(
                        cannot = error.cannot.len(),
                        "causal decrypt left items closed under the keys listed for them"
                    );
                    *error.progress
                }
            };
            for &at in &closed {
                let encrypted = &items[at];
                let Some(learned) = walked.keys.get(&encrypted.content_ref) else {
                    continue;
                };
                let Ok((envelope, _)) =
                    Envelope::<Ref, Vec<u8>>::open(encrypted, learned.key_ref(), doc.into())
                else {
                    verdict = Err(Fail::Refused);
                    break;
                };
                keys.push((encrypted.content_ref, learned.key_ref().clone()));
                learned_out.push((encrypted.content_ref, learned.key_ref().clone()));
                plains[at] = Some(envelope.plaintext);
            }
            // the walk's ancestors that no batch has
            listed.extend(walked.next);
        }
        report_closed(
            &inst,
            doc,
            &items,
            &plains,
            (closed.len(), start.len()),
            &listed,
        )
        .await;
        // The keys listed for content this batch does not hold and we have no key for: it may
        // arrive later, when nothing will name it (see the limit this closes, in the driver docs).
        // The store is asked which of them are new, which is one read per listed reference.
        let in_batch: BTreeSet<Ref> = items.iter().map(|item| item.content_ref).collect();
        listed.retain(|content_ref, _| !in_batch.contains(content_ref));
        let unseen: Vec<Ref> = listed.keys().copied().collect();
        let known = if verdict.is_ok() && !unseen.is_empty() {
            self.kept_keys(&inst, doc, &unseen, false).await?
        } else {
            BTreeMap::new()
        };
        inst.listed
            .lock()
            .expect("never held across a panic")
            .extend(
                listed
                    .into_iter()
                    .filter(|(content_ref, _)| !known.contains_key(content_ref))
                    .map(|(content_ref, key)| ((doc, content_ref), key)),
            );
        let stored = self.store_keys(&inst, doc, &keys, &learned_out).await;
        tracing::info!(
            items = items.len(),
            opened = plains.iter().filter(|plain| plain.is_some()).count(),
            kept_keys = keys.len(),
            learned = learned_out.len(),
            verdict = ?verdict.as_ref().err(),
            "INSTR decrypt batch"
        ); // INSTR

        verdict?;
        stored?;
        Ok(plains
            .into_iter()
            .map(|plain| plain.map_or(Decrypted::NoKey, Decrypted::Plain))
            .collect())
    }

    /// Run `read`, a read of `who`'s keyhive that changes none of it (a peer's round reading what
    /// it serves, an ephemeral key), under the shared lock; `what` names it in the trace.
    pub(crate) async fn read<T>(
        &self,
        who: IndividualId,
        what: &'static str,
        read: impl AsyncFnOnce(&Kh<D, S, R>) -> Result<T, Fail>,
    ) -> Result<T, Fail> {
        let _call = self.shared();
        self.note(what);
        let inst = self.inst(who).await?;
        read(&inst.keyhive).await
    }

    /// An event of `subject` the driver can be asked about, as a locked operation that commits
    /// registers each of its events.
    #[cfg(test)]
    pub(crate) fn name_event(&self, subject: Identifier) -> EventId {
        self.state
            .lock()
            .expect("never held across a panic")
            .events
            .register(subject, BTreeSet::from([subject]))
    }

    /// The individuals whose instance is open.
    #[cfg(test)]
    pub(crate) fn open_instances(&self) -> BTreeSet<IndividualId> {
        self.state
            .lock()
            .expect("never held across a panic")
            .instances
            .keys()
            .copied()
            .collect()
    }

    /// Forget `doc` in `who`'s instance, if it is open: a closed one holds nothing.
    pub(crate) async fn evict(&self, who: IndividualId, doc: DocumentId) {
        self.note("evict");
        if let Some(inst) = self.open_inst(who) {
            inst.keyhive.evict(doc).await;
        }
    }

    /// [`evict`](Self::evict) `doc` from `who`'s instance if it is loaded there. One that is not is
    /// left alone, because keyhive reads the individual's key pairs again with the first hydration
    /// after an eviction.
    ///
    /// Loaded means joined, here and in [`Inst::loaded`]: keyhive also keeps the CGKA graph of a
    /// document the individual has no leaf in, and does not say so ([`Keyhive::has_document`]).
    pub(super) async fn evict_loaded(&self, who: IndividualId, doc: DocumentId) {
        if let Some(inst) = self.open_inst(who)
            && inst.keyhive.has_document(doc).await
        {
            self.evict(who, doc).await;
        }
    }

    pub(crate) async fn prekeys(&self, who: IndividualId) -> Result<usize, Fail> {
        let _call = self.shared();
        let inst = self.inst(who).await?;
        Ok(inst.keyhive.individual().prekeys().await.len())
    }

    // ── store reads the driver makes itself ─────────────────────────────────────────────────

    async fn epoch(&self, inst: &Inst<D, S, R>, doc: DocumentId) -> Result<Epoch, Fail> {
        let reader = self.db.begin_read().await.map_err(fault)?;
        let epoch = inst
            .store
            .session(&reader)
            .doc_epoch(doc)
            .await
            .map_err(fault)?;
        D::end_read(reader).await.map_err(fault)?;
        Ok(epoch)
    }

    /// The keys of `doc`'s content among `refs` the store holds, in one read: what is closed in a
    /// batch, so the cost is the closed set's, not the tree's. The cached keys (those of content
    /// written or read) or, with `learned`, the keys found through a descendant.
    async fn kept_keys(
        &self,
        inst: &Inst<D, S, R>,
        doc: DocumentId,
        refs: &[Ref],
        learned: bool,
    ) -> Result<BTreeMap<Ref, SymmetricKey>, Fail> {
        let mut found = BTreeMap::new();
        let reader = self.shared.reader(&self.db).await.map_err(fault)?;
        for content_ref in refs {
            let session = inst.store.session(&reader);
            let kept = if learned {
                session.get_learned_content_key(doc, content_ref).await
            } else {
                session.get_cached_content_key(doc, content_ref).await
            }
            .map_err(fault)?;
            if let Some(key) = kept {
                found.insert(*content_ref, key);
            }
        }
        reader.end().await.map_err(fault)?;
        Ok(found)
    }

    /// Keep `keys` of `doc`'s content in the store, and `learned` (those of them found through a
    /// descendant) as learned keys too. A read finds the cached ones it lacks first, so that a
    /// batch that opened nothing new takes no write lock; what is put goes in one transaction.
    async fn store_keys(
        &self,
        inst: &Inst<D, S, R>,
        doc: DocumentId,
        keys: &[(Ref, SymmetricKey)],
        learned: &[(Ref, SymmetricKey)],
    ) -> Result<(), Fail> {
        let mut missing = Vec::new();
        let reader = self.db.begin_read().await.map_err(fault)?;
        for (content_ref, key) in keys {
            let cached = inst
                .store
                .session(&reader)
                .get_cached_content_key(doc, content_ref)
                .await
                .map_err(fault)?;
            if cached.is_none() {
                missing.push((content_ref, key));
            }
        }
        D::end_read(reader).await.map_err(fault)?;
        if missing.is_empty() && learned.is_empty() {
            return Ok(());
        }
        let tx = self.db.begin_write().await.map_err(fault)?;
        for (content_ref, key) in missing {
            inst.store
                .session(&tx)
                .cache_content_key(doc, content_ref, key)
                .await
                .map_err(fault)?;
        }
        // (a key already kept is ignored by the insert)
        for (content_ref, key) in learned {
            inst.store
                .session(&tx)
                .cache_learned_content_key(doc, content_ref, key)
                .await
                .map_err(fault)?;
        }
        D::commit(tx).await.map_err(fault)
    }

    /// Which of `events` the principal may see: those about a resource both it and `local`, the
    /// individual of ours whose connection this is, have standing over. A connection as `local`
    /// speaks for `local` alone, so what only another individual of the hive may see is not told
    /// on it, however much the peer may see (the same two-sided rule that
    /// [`ops::serve`] applies to what a round sends).
    pub(crate) async fn eligible(
        &self,
        local: IndividualId,
        principal: Identifier,
        events: &BTreeSet<EventId>,
    ) -> Result<BTreeSet<EventId>, Fail> {
        let subjects: Vec<(EventId, Option<Identifier>)> = {
            let state = self.state.lock().expect("never held across a panic");
            events
                .iter()
                .map(|event| (*event, state.events.subjects.get(event).copied()))
                .collect()
        };
        let local = Identifier::from(local);
        let mut standing: BTreeMap<Identifier, bool> = BTreeMap::new();
        let mut granted = BTreeSet::new();
        for (event, subject) in subjects {
            let Some(subject) = subject else { continue };
            let sees = match standing.get(&subject) {
                Some(sees) => *sees,
                None => {
                    let mut sees = true;
                    for audience in [principal, local] {
                        sees &=
                            Keyline::<Sendable>::positive_power(&self.keyline, subject, audience)
                                .await
                                .map_err(fault)?
                                .value
                                .is_some();
                    }
                    standing.insert(subject, sees);
                    sees
                }
            };
            if sees {
                granted.insert(event);
            }
        }
        Ok(granted)
    }

    // ── the locked path ─────────────────────────────────────────────────────────────────────

    /// The exclusive lock is ours. Panics if a shared keyhive call is in flight.
    pub(crate) fn acquire_lock(&self) {
        assert_eq!(
            self.shared_calls.load(Ordering::SeqCst),
            0,
            "the exclusive lock was taken with a keyhive call in flight"
        );
        assert!(
            !self.exclusive.swap(true, Ordering::SeqCst),
            "the exclusive lock is held once"
        );
        #[cfg(test)]
        {
            *LOCK_TAKEN.lock().expect("never held across a panic") = Some(web_time::Instant::now()); // INSTR
        }
    }

    pub(crate) fn release_lock(&self) {
        assert!(
            self.exclusive.swap(false, Ordering::SeqCst),
            "the exclusive lock was held"
        );
        #[cfg(test)]
        if let Some(taken) = LOCK_TAKEN.lock().expect("never held across a panic").take() {
            LOCK_HOLDS
                .lock()
                .expect("never held across a panic")
                .push(taken.elapsed()); // INSTR
        }
    }

    /// Open the write transaction and route the keyhive instances' stores into it. `who`'s
    /// instance is opened first if it is not, because opening reads committed state through a
    /// snapshot, which a backend without concurrent readers cannot do under the writer.
    pub(crate) async fn begin(
        &self,
        who: IndividualId,
        adopt_predecessors: bool,
    ) -> Result<(), Fail> {
        self.note("begin");
        self.inst(who).await?;
        if adopt_predecessors {
            let siblings = SqliteKeyhiveStore::<Ref, D>::registered_individuals(&self.db)
                .await
                .map_err(fault)?;
            let mut keks = BTreeMap::new();
            for sibling in siblings.into_iter().filter(|sibling| *sibling != who) {
                if let Ok(kek) = self.individuals.keks(sibling).await {
                    keks.insert(sibling, kek);
                }
            }
            self.state
                .lock()
                .expect("never held across a panic")
                .plan_keks = Some(keks);
        }
        let tx = self.db.begin_write().await.map_err(fault)?;
        self.shared.open(tx);
        Ok(())
    }

    /// Run `op` (or only a refill) as `who`, and write what keyhive reports into the
    /// transaction. `named` is every document the machines know (what the run's epoch and reader
    /// bookkeeping is over, and what the report of loaded-ness is about).
    pub(super) async fn run(&self, who: IndividualId, inputs: RunInputs) -> Result<Ran, Fail> {
        let (op, refill, mut attached) = (inputs.op, inputs.refill, inputs.attached);
        let mut named = ops::RunNames::new(&inputs.named);
        let index = &inputs.index;
        self.note("run");
        let inst = self.inst(who).await?;
        let (keyhive, capture) = (&inst.keyhive, &inst.capture);
        capture.begin_run().await;

        let version_before = Keyline::<Sendable>::version(&self.routed_keyline)
            .await
            .map_err(fault)?;
        let op = Operation::decode(op);
        let annotations = annotations::guard(attached.annotations.take(), &op, version_before)?;
        let op = closure::apply(self, who, &inst, op).await?;
        let found_docs = op.found_docs();
        // The documents whose readers this operation can change, decided before it runs: the
        // "before" of the diff can only be read now. A delegation or revocation changes who
        // reads a document only if its subject has standing over the document in the positive
        // graph (which counts the document itself), and any new route to a document starts
        // with a new delegation whose subject already has that standing, so the subjects of what
        // the operation brings, and of the events waiting that it may release, are enough.
        let subjects = self.operation_subjects(keyhive, &op).await?;
        let mut affected = self.affected(subjects).await?;
        let mut standing_before = self.standing(affected.iter().copied()).await?;

        // A revocation records, for every document the revoked member may stand over, the content
        // heads this replica last set for it (keyhive's `retain` watermark). Keyhive does not
        // follow content, so the heads each Document applied, which the executor records with
        // the write that applied them (or, for a hydration, the publication that first names
        // them), are handed to it here, in the same run, for the affected named documents.
        if op.revokes() {
            self.set_content_heads(&inst, &named, &affected).await?;
        }

        let Applied {
            source,
            handed,
            handed_digests,
            hydrated: mut run_hydrated,
            founded,
            groups,
        } = ops::apply(keyhive, op).await?;
        let naming = name_founded(&mut named, &found_docs, &founded, &mut affected);
        affected.extend(
            groups
                .values()
                .map(|group| DocumentId::from(Identifier::from(*group))),
        );
        if let Some(annotations) = annotations {
            annotations
                .apply(self, &inst, who.into(), &mut affected, &mut standing_before)
                .await?;
        }
        // What keyhive reported, and what was handed in and applied.
        let mut reported: Vec<Event<Ref>> = Vec::new();

        attached.check(&found_docs, &founded)?;
        // what is left of `attached` (the plan's writes and rows) joins the transaction below
        let genesis = std::mem::take(&mut attached.genesis);
        // A document founded with a first history encrypts it here (see `encrypt_genesis`).
        let (sealed, mut genesis_events) = self
            .encrypt_genesis(&inst, genesis, &found_docs, &founded, &mut reported)
            .await?;
        // A batch plan's documents are encrypted here too, after the batch (see `Attached::seal`).
        genesis_events.extend(
            attached
                .seal(self, &inst, &named, &mut reported, &mut run_hydrated)
                .await?,
        );
        if refill {
            // The only way keyhive's refill fails is the acting individual's signer refusing to
            // sign the new prekey (`ActiveInst::expand_prekeys` generates the key locally and
            // signs it with the embedder's `AsyncSigner`, which can be a keystore that is
            // locked or unreachable): it happens, it is no fault of the plan, and the whole run
            // rolls back with it. A plan is told it as `PlanError::KeysUnavailable`, which names no step or
            // document because none of them is at fault.
            keyhive.expand_prekeys().await.map_err(|_| Fail::Keys)?;
        }

        capture.drain_into(&mut reported).await;
        let pending_now: HashSet<Digest<StaticEvent<Ref>>> =
            keyhive.pending_event_hashes().await.into_iter().collect();
        let pending_events = keyhive.pending_events().await;
        let standing_after = self
            .standing_after(version_before, &affected, &standing_before)
            .await?;
        let touched = membership_touched(&self.routed_keyline, &reported, &handed).await?;
        let reach = sibling::rebuilt(self, version_before, index, &affected, &touched).await?;
        let hydrated = inst.loaded(&named, run_hydrated, &affected, &touched).await;

        // Close the shared transaction: from here the part store owns it, and everything below
        // writes through it.
        let mut tx = self.parts.adopt(self.shared.close()).await.map_err(fault)?;
        let cgka_docs = ops::cgka_docs(reported.iter().chain(&handed));
        let (durable, epochs_before, epochs_after) = {
            let session = inst.store.session(tx.executor());
            let epochs_before = ops::epochs::<D>(&session, &cgka_docs).await?;
            // The secrets keyhive made during this run, as it announced them: the cost follows what
            // the run did, not how many keys the identity holds. (Leaf keys a rotation made on the
            // encryption path travel in that preparation's rows.)
            let new_keys = capture.take_secrets();
            #[cfg(test)]
            self.key_pairs_put
                .fetch_add(new_keys.len(), Ordering::SeqCst);
            session.put_key_pairs(&new_keys).await.map_err(fault)?;
            let durable = self
                .write_events(
                    &session,
                    reported.into_iter().chain(handed),
                    &handed_digests,
                    source,
                )
                .await?;
            Self::write_pending(&inst, &session, &pending_now, pending_events).await?;
            let epochs_after = ops::epochs::<D>(&session, &cgka_docs).await?;
            (durable, epochs_before, epochs_after)
        };
        let standings = [&standing_before, &standing_after];
        self.write_feed(&mut tx, &inst, standings, &cgka_docs, &durable)
            .await?;
        ops::write_name(&tx, &naming, &founded).await?;
        // The document's first history and the writes of its plan join the transaction that makes
        // the document, after the name makes (which the tree's author check reads in this
        // transaction).
        let written =
            Attached::write_into(self.founder.as_deref(), &mut tx, who, sealed, attached).await?;
        #[cfg(test)]
        if self.refuse_runs.load(Ordering::SeqCst) {
            return Err(Fail::Refused);
        }

        let landed = sibling::landed(reach, &pending_now, &durable);
        let mut events = self.register(&durable, &touched);
        events.extend(genesis_events.into_iter().map(|event| (event, None)));
        let prekeys = keyhive.individual().prekeys().await.len();
        let mut state = self.state.lock().expect("never held across a panic");
        state.locked = Some(Locked {
            who,
            tx,
            pending: pending_now,
            written,
        });
        let moved = ops::moved_docs(&named, [&epochs_before, &epochs_after], standings);
        Ok(Ran {
            report: Report {
                hydrated,
                events,
                prekeys,
            },
            moved,
            founded,
            groups,
            naming,
            landed,
        })
    }

    /// Write the prekey and CGKA operations among `events`, the ones keyhive reported and the ones
    /// an ingest handed in that applied. Every event comes back with the session it came from:
    /// `source` if its digest is among `handed`, none if keyhive issued it itself.
    async fn write_events(
        &self,
        session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
        events: impl Iterator<Item = Event<Ref>>,
        handed: &HashSet<Digest<Event<Ref>>>,
        source: Option<SessionId>,
    ) -> Result<Vec<(Event<Ref>, Option<SessionId>)>, Fail> {
        let mut prekey_ops: BTreeMap<IndividualId, Vec<Arc<KeyOp>>> = BTreeMap::new();
        let mut cgka_ops: BTreeMap<DocumentId, Vec<Arc<Verified<CgkaOperation>>>> = BTreeMap::new();
        let mut durable = Vec::new();
        for event in events {
            let from = handed.contains(&event.digest()).then_some(source).flatten();
            match &event {
                Event::PrekeysExpanded(signed) => {
                    let op = KeyOp::Add(
                        signed
                            .as_ref()
                            .clone()
                            .verify()
                            .map_err(|_| Fail::Refused)?,
                    );
                    prekey_ops
                        .entry(IndividualId::from(signed.issuer()))
                        .or_default()
                        .push(Arc::new(op));
                }
                Event::PrekeyRotated(signed) => {
                    let op = KeyOp::Rotate(
                        signed
                            .as_ref()
                            .clone()
                            .verify()
                            .map_err(|_| Fail::Refused)?,
                    );
                    prekey_ops
                        .entry(IndividualId::from(signed.issuer()))
                        .or_default()
                        .push(Arc::new(op));
                }
                Event::CgkaOperation(op) => {
                    cgka_ops
                        .entry(DocumentId::from(op.payload().doc_id))
                        .or_default()
                        .push(Arc::clone(op));
                }
                // certificates are in Keyline already, inserted by keyhive in this transaction
                Event::Delegated(_) | Event::Revoked(_) => {}
            }
            durable.push((event, from));
        }
        for (who, ops) in &prekey_ops {
            session.append_prekey_ops(*who, ops).await.map_err(fault)?;
        }
        for (doc, ops) in &cgka_ops {
            session.append_cgka_ops(*doc, ops).await.map_err(fault)?;
        }
        Ok(durable)
    }

    /// The waiting events: put the new ones, drop the ones that applied or can never apply.
    async fn write_pending(
        inst: &Inst<D, S, R>,
        session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
        now: &HashSet<Digest<StaticEvent<Ref>>>,
        events: Vec<StaticEvent<Ref>>,
    ) -> Result<(), Fail> {
        let held = inst
            .persisted_pending
            .lock()
            .expect("never held across a panic")
            .clone();
        let put: Vec<_> = events
            .into_iter()
            .filter(|event| !held.contains(&event.digest()))
            .collect();
        let gone: Vec<_> = held
            .iter()
            .filter(|digest| !now.contains(*digest))
            .copied()
            .collect();
        session.drop_pending_events(&gone).await.map_err(fault)?;
        session.put_pending_events(&put).await.map_err(fault)
    }

    /// What the run tells the part store besides the document's own rows: the change of policy,
    /// and the entries of the local access feed ([`access_feed`](crate::access_feed)), in the open
    /// transaction. Group-part membership is no longer written here: it is the group-part
    /// worker's ([`crate::group_parts`]), local-only and derived from the Keyline.
    async fn write_feed(
        &self,
        tx: &mut SqlitePartTx<D>,
        inst: &Inst<D, S, R>,
        standings: [&BTreeMap<DocumentId, BTreeMap<Identifier, Power>>; 2],
        cgka_docs: &BTreeSet<DocumentId>,
        durable: &[(Event<Ref>, Option<SessionId>)],
    ) -> Result<(), Fail> {
        // The certificates the run added are what a policy over them reads, and they commit
        // with `tx`: every parked poll re-judges when it lands. (The stored grants below tell
        // their own principals as well.)
        if durable
            .iter()
            .any(|(event, _)| matches!(event, Event::Delegated(_) | Event::Revoked(_)))
        {
            tx.policy_changed(self.parts.namespace(), PolicyChange::Any);
        }
        // The access feed's entries follow the same diff, in the same transaction.
        let documents = crate::access_feed::documents::<D>(
            &inst.store.session(tx.executor()),
            standings,
            cgka_docs,
        )
        .await
        .map_err(fault)?;
        crate::access_feed::write(
            &self.parts.access(),
            tx,
            &self.partitions,
            standings,
            &documents,
        )
        .await
        .map_err(fault)?;
        // Group-part membership is not written here: the group-part worker derives it from the
        // Keyline and the trees this node holds ([`crate::group_parts`]), and who may read a part
        // is the part store's question to `GroupPartPolicy`, which judges the Keyline this
        // transaction has just moved.
        Ok(())
    }

    /// The documents and groups whose readers an operation concerning `subjects` can change: the
    /// subjects themselves, and every subject any of them has standing over, however far up (a
    /// group governs the documents it is a member of, and the groups those are members of), named
    /// to the hive or not. One indexed range read of Keyline's reach per subject, whatever the
    /// number of documents the hive holds.
    async fn affected(&self, subjects: BTreeSet<Identifier>) -> Result<BTreeSet<DocumentId>, Fail> {
        let mut affected = BTreeSet::new();
        // Every subject an operation concerns has its membership mirrored into the part store, named
        // to the hive or not: a document a peer granted us is not one the hive has registered yet,
        // and the membership is what lets the hive register it (a notification of it is held until
        // the membership exists). A subject that is a group gets rows for its own object, which
        // nothing publishes a frontier for.
        affected.extend(subjects.iter().map(|subject| DocumentId::from(*subject)));
        // Whoever a subject admits reads whatever the subject is a member of, so those are affected
        // too, and a document nobody named to the driver is as much one of them as a named one.
        for subject in &subjects {
            let reached = Keyline::<Sendable>::positive_reach_of(&self.routed_keyline, *subject)
                .await
                .map_err(fault)?
                .value;
            affected.extend(reached.into_iter().map(DocumentId::from));
        }
        Ok(affected)
    }

    /// The resources `op` concerns, as keyline will see them: a membership change's resource, and
    /// the subject of each delegation or revocation an ingest brings or releases from the
    /// pending events. A revocation concerns its target's subject, and none if the target is not
    /// in the set, which then has nothing to take away.
    async fn operation_subjects(
        &self,
        keyhive: &Kh<D, S, R>,
        op: &Operation,
    ) -> Result<BTreeSet<Identifier>, Fail> {
        let mut subjects = BTreeSet::new();
        match op {
            Operation::Membership(
                Membership::Add { resource, .. } | Membership::Revoke { resource, .. },
            ) => {
                subjects.insert((*resource).into());
            }
            Operation::Ingest { .. } | Operation::Retry => {
                let events: &[StaticEvent<Ref>] = match op {
                    Operation::Ingest { events, .. } => events,
                    _ => &[],
                };
                for event in events.iter().chain(&keyhive.pending_events().await) {
                    match event {
                        StaticEvent::Delegated(signed) => {
                            let delegation: Delegation = signed
                                .encoded()
                                .decode()
                                .expect("a handed-in delegation decodes");
                            subjects.insert(delegation.subject);
                        }
                        StaticEvent::Revoked(signed) => {
                            let revocation: keyline::revocation::Revocation<ContentHeads<Ref>> =
                                signed
                                    .encoded()
                                    .decode()
                                    .expect("a handed-in revocation decodes");
                            if let Some(Certificate::Delegation(delegation)) =
                                Keyline::<Sendable>::get(
                                    &self.routed_keyline,
                                    CertificateId::Delegation(revocation.revoke),
                                )
                                .await
                                .map_err(fault)?
                                .value
                            {
                                let (_, delegation): (Identifier, Delegation) =
                                    decode_stored::<_, std::convert::Infallible>(&delegation)
                                        .expect("the set holds delegations it can decode");
                                subjects.insert(delegation.subject);
                            }
                        }
                        StaticEvent::PrekeysExpanded(_)
                        | StaticEvent::PrekeyRotated(_)
                        | StaticEvent::CgkaOperation(_) => {}
                    }
                }
            }
            Operation::Batch { batch, .. } => {
                // every resource the changes name that exists now; a group the batch founds is
                // not one before it runs, and its standing is read after
                for step in &batch.steps {
                    match step {
                        super::codec::BatchStep::Add { resource, .. }
                        | super::codec::BatchStep::Revoke { resource, .. } => match resource {
                            super::codec::Resource::Doc(doc) => {
                                subjects.insert((*doc).into());
                            }
                            super::codec::Resource::Group(group) => {
                                subjects.insert((*group).into());
                            }
                            super::codec::Resource::Founded(_) => {}
                        },
                        super::codec::BatchStep::FoundGroup(_) => {}
                    }
                }
            }
            Operation::Card { .. } | Operation::Found { .. } | Operation::None => {}
        }
        Ok(subjects)
    }

    /// Tell `keyhive` the content heads each of `docs` last applied (the rows the executor records
    /// with the write that applied them, or with the publication that first names a hydration's
    /// heads), so a revocation it signs records them. These are
    /// the heads of the *automerge* document the hive applied, which is the keyhive content
    /// reference: a change's hash is its commit id and the reference it was encrypted under. A
    /// document nothing was applied to has none, and a revocation leaves it out. Keyhive does not
    /// follow content, so the heads the executor recorded are handed to it in the revoking run,
    /// for every document the hive names. One this instance never joined has none to record (see
    /// below).
    async fn set_content_heads(
        &self,
        inst: &Inst<D, S, R>,
        named: &ops::RunNames<'_>,
        affected: &BTreeSet<DocumentId>,
    ) -> Result<(), Fail> {
        let docs = affected
            .iter()
            .copied()
            .filter(|doc| named.doc_of(*doc).is_some());
        // This runs inside the locked run, whose write transaction is open on the same single
        // connection a browser database has: a snapshot of its own would wait forever for the
        // writer the caller holds, so the read goes through the shared transaction (and is a
        // snapshot only when none is open).
        let reader = self.shared.reader(&self.db).await.map_err(fault)?;
        let mut published = Vec::new();
        for doc in docs {
            let heads = inst
                .store
                .session(&reader)
                .load_content_heads(doc)
                .await
                .map_err(fault)?;
            published.extend(heads.map(|heads| (doc, heads)));
        }
        reader.end().await.map_err(fault)?;
        for (doc, heads) in published {
            // The frontier rows are shared by every individual (they name the heads the document
            // applied), and the instance of an individual opened from its rows holds no document
            // until it is asked to. So hydrate it; and a document this individual's replica never
            // joined (it has no standing) has no watermark of its own to record: the revocation
            // leaves it out, as it does a document that never published a frontier.
            inst.keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
            match inst.keyhive.set_content_heads(doc, heads).await {
                Ok(()) | Err(NotFound::Unknown(_)) => {}
                Err(not_loaded @ NotFound::NotLoaded(_)) => {
                    unreachable!("hydrated just above: {not_loaded:?}")
                }
            }
        }
        Ok(())
    }

    /// The principals that may read each document, with the power each holds, as of the open
    /// transaction. The power is part of the answer because a document moved for the hub when a
    /// reader is *upgraded* too: a grant of `Edit` to a member who already read the document
    /// changes neither its epoch nor its readers, but it can make the author of content the
    /// document is holding back an editor (see `SqliteBackend::read`).
    pub(crate) async fn standing(
        &self,
        docs: impl Iterator<Item = DocumentId>,
    ) -> Result<BTreeMap<DocumentId, BTreeMap<Identifier, Power>>, Fail> {
        let mut standing = BTreeMap::new();
        for doc in docs {
            #[cfg(test)]
            self.readers_computed.fetch_add(1, Ordering::SeqCst);
            let members = Keyline::<Sendable>::members(&self.routed_keyline, doc.into())
                .await
                .map_err(fault)?
                .value;
            standing.insert(
                doc,
                members
                    .into_iter()
                    .filter(|(_, power)| crate::sync::serves(Some(*power)))
                    .collect(),
            );
        }
        Ok(standing)
    }

    /// The standing of `affected` after a run that began with the Keyline at `version_before` and
    /// `before` as their standing: what `before` was if the Keyline did not move, which is most
    /// runs, and read again if it did.
    async fn standing_after(
        &self,
        version_before: keyline::contract::Version,
        affected: &BTreeSet<DocumentId>,
        before: &BTreeMap<DocumentId, BTreeMap<Identifier, Power>>,
    ) -> Result<BTreeMap<DocumentId, BTreeMap<Identifier, Power>>, Fail> {
        let version_after = Keyline::<Sendable>::version(&self.routed_keyline)
            .await
            .map_err(fault)?;
        if version_after != version_before {
            self.standing(affected.iter().copied()).await
        } else {
            Ok(before.clone())
        }
    }

    /// Give each durable event the name the machine knows it by. Prekey events have none: they
    /// travel by the hub's keyhive round, not by notification.
    fn register(
        &self,
        durable: &[(Event<Ref>, Option<SessionId>)],
        touched: &Touched,
    ) -> Vec<(EventId, Option<SessionId>)> {
        let mut seen = HashSet::new();
        let mut named = Vec::new();
        for (event, from) in durable {
            if !seen.insert(event.digest()) {
                continue;
            }
            let subject = match event {
                Event::CgkaOperation(op) => Some(DocumentId::from(op.payload().doc_id).into()),
                Event::Delegated(signed) => {
                    let (_, delegation): (Identifier, Delegation) =
                        decode_stored::<_, std::convert::Infallible>(signed)
                            .expect("keyhive reported a delegation it could decode");
                    Some(delegation.subject)
                }
                Event::Revoked(_) => touched.revoked.get(&event.digest()).copied(),
                Event::PrekeysExpanded(_) | Event::PrekeyRotated(_) => None,
            };
            if let Some(subject) = subject {
                // a membership event touches what its subject reaches too: who reads those moved
                let mut touch = BTreeSet::from([subject]);
                if matches!(event, Event::Delegated(_) | Event::Revoked(_)) {
                    touch.extend(touched.reach[&subject].iter().copied());
                }
                let id = self
                    .state
                    .lock()
                    .expect("never held across a panic")
                    .events
                    .register(subject, touch);
                named.push((id, *from));
            }
        }
        named
    }

    /// The transaction lands.
    pub(crate) async fn commit(&self) -> Result<Option<Executed>, Fail> {
        let locked = self
            .state
            .lock()
            .expect("never held across a panic")
            .locked
            .take()
            .expect("a commit follows a run");
        let Locked {
            who,
            tx,
            pending,
            written,
        } = locked;
        let parts_rev = tx.commit().await.map_err(fault)?;
        self.routed_keyline.committed_routed();
        let executed = written.map(|written| {
            self.founder
                .as_ref()
                .expect("what a founder wrote is committed by it")
                .committed(written, parts_rev)
        });
        let inst = self
            .open_inst(who)
            .expect("the instance that ran stays open until its commit lands");
        *inst
            .persisted_pending
            .lock()
            .expect("never held across a panic") = pending;
        // after the commit is durable, so a test that waits for it waits for the rows
        self.note("commit");
        Ok(executed)
    }

    /// Whatever is open goes: the shared transaction if the run had not finished, or the part
    /// store's if it had.
    pub(crate) async fn rollback(&self) -> Result<(), Fail> {
        self.note("rollback");
        self.routed_keyline.rolled_back_routed();
        let locked = {
            let mut state = self.state.lock().expect("never held across a panic");
            state.plan_keks = None;
            state.locked.take()
        };
        if let Some(locked) = locked {
            locked.tx.rollback().await.map_err(fault)?;
        } else if self.shared.is_open() {
            D::rollback(self.shared.close()).await.map_err(fault)?;
        }
        Ok(())
    }

    /// Drop every instance, the failed run's and its siblings': they share the Keyline store's
    /// record of citations, in which a rolled back insert stays. Each opens again when next asked
    /// for, holding its individual and its waiting events and nothing else. Whatever was prepared
    /// on them is gone. Returns the individuals whose instance was open, whose machines are told
    /// ([`KeyhiveBoundary::instance_lost`](crate::keyhive_boundary::KeyhiveBoundary::instance_lost)).
    pub(crate) fn reopen(&self) -> Vec<IndividualId> {
        self.note("reopen");
        let mut state = self.state.lock().expect("never held across a panic");
        state.prepared.clear();
        std::mem::take(&mut state.instances).into_keys().collect()
    }

    /// The driver is going away: drop whatever transaction is open, which rolls it back and
    /// releases the writer. No call of this instance may be in flight.
    pub(crate) fn abandon(&self) {
        self.state.lock().expect("never held across a panic").locked = None;
        if self.shared.is_open() {
            drop(self.shared.close());
        }
    }
}
