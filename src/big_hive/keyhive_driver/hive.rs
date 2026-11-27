//! The keyhive instance and everything the driver does to it and its stores. The loop in
//! [`super`] decides which of these to call and when; nothing here knows about the machine.
//!
//! Every method answers `Result<_, Fail>`: [`Fail::Refused`] is keyhive's own rule saying no and
//! leaves the store fine, [`Fail::Store`] is a store failure that is not contention. Contention
//! (`SQLITE_BUSY` that survived the busy timeout) panics where it is seen, because with one
//! writer process it means a second writer exists.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::error::Error;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use beekem::operation::CgkaChange;
use beekem::operation::CgkaOperation;
use big_automata::ObjKey;
use big_automata::PartKey;
use big_automata::part_store::PartStoreWrite;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePartTx;
use future_form::FutureForm;
use future_form::Sendable;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_content::encrypted::EncryptedContent;
use keyhive_content::store::memory::MemoryCiphertextStore;
use keyhive_core::certificate::decode_stored;
use keyhive_core::content::heads::ContentHeads;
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
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::principal::individual::op::add_key::AddKeyOp;
use keyhive_core::principal::individual::op::rotate_key::RotateKeyOp;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_core::store::HydrateError;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::verified::Signed;
use keyhive_crypto::verified::Verified;
use keyhive_sqlite::KekSource;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::SharedTx;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use subduction_keyhive::NativeKeyhiveError;
use subduction_keyhive::access::KeyhiveAccess;

use super::Ref;
use super::codec;
use super::codec::Membership;
use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::executor::KeyhiveRows;
use crate::executor::PartRows;
use crate::keyhive_boundary::AgentEvents;
use crate::keyhive_boundary::EventId;
use crate::keyhive_boundary::LockedOp;
use crate::keyhive_boundary::Prepared;
use crate::keyhive_boundary::Report;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;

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

/// How the part store names a document's frontier object and a principal's group part. The key
/// scheme is the embedder's; the driver only computes who gained or lost the document.
#[derive(Clone, Copy)]
pub struct Partitions {
    pub object: fn(DocumentId) -> ObjKey,
    pub part: fn(Identifier) -> PartKey,
}

/// What keyhive announces to its listener: the events [`Deque`] queues, and the secret half of
/// every prekey this replica generated, which the events leave out. A locked operation persists
/// exactly these new secrets, so it never has to read the identity's whole key set to find them.
#[derive(Clone, Default)]
pub(crate) struct Capture {
    events: Deque<Ref>,
    secrets: Arc<Mutex<Vec<(ShareKey, ShareSecretKey)>>>,
}

impl Capture {
    async fn pop_earliest(&self) -> Option<Event<Ref>> {
        self.events.pop_earliest().await
    }

    async fn clear(&self) {
        self.events.clear().await;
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

/// A preparation that has not settled.
struct Preparation {
    content: PreparedContent<Ref>,
}

/// What an encryption leaves for the commit that carries it, beside the machine's [`Prepared`]:
/// the keyhive rows, and the hash of the PCS update (the CGKA operation that generated the group
/// secret the content was encrypted under), which indexes the stored blob.
pub(crate) struct Held {
    pub rows: KeyhiveRows<Ref>,
    pub pcs_update_hash: [u8; 32],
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
    order: VecDeque<EventId>,
    cap: usize,
}

impl Events {
    fn register(&mut self, subject: Identifier) -> EventId {
        self.next += 1;
        let id = self.next;
        self.subjects.insert(id, subject);
        self.order.push_back(id);
        while self.order.len() > self.cap {
            let oldest = self.order.pop_front().expect("over the cap, so not empty");
            self.subjects.remove(&oldest);
        }
        id
    }
}

/// What a locked operation has written and not yet committed.
struct Locked<D: SqliteDb> {
    tx: SqlitePartTx<D>,
    /// What the persisted set becomes when the commit lands.
    pending: HashSet<Digest<StaticEvent<Ref>>>,
}

struct State<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    keyhive: Kh<D, S, R>,
    capture: Capture,
    prepared: BTreeMap<u64, Preparation>,
    /// The waiting events the store holds, so a locked operation writes only what is new.
    persisted_pending: HashSet<Digest<StaticEvent<Ref>>>,
    events: Events,
    locked: Option<Locked<D>>,
}

/// The one keyhive instance of the hive, its stores, and the bookkeeping around them.
pub(crate) struct Hive<D: SqliteDb, S: AsyncSigner<Sendable> + Clone, R: rand08::CryptoRng> {
    /// The stores the driver itself reads committed state through: epochs, eligibility.
    keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    store: SqliteKeyhiveStore<Ref, D>,
    /// The handles the keyhive instance holds. While a locked operation runs they read and write
    /// through its transaction.
    routed_keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    routed_store: SqliteKeyhiveStore<Ref, D>,
    db: D,
    parts: SqlitePartStore<D>,
    shared: SharedTx<D::Write>,
    signer: S,
    make_rng: Arc<dyn Fn() -> R + Send + Sync>,
    partitions: Partitions,
    state: Mutex<State<D, S, R>>,
    /// Keyhive calls of the shared kind in flight, and whether the exclusive lock is held: the
    /// machine promises these never overlap, and the driver checks the promise.
    pub(crate) shared_calls: AtomicUsize,
    exclusive: AtomicBool,
    /// Key pairs the locked operations have written, for a test to see the cost follow what each
    /// did.
    #[cfg(test)]
    pub(crate) key_pairs_put: AtomicUsize,
    /// The readers each document's part rows add up to, by the deltas the locked operations wrote.
    #[cfg(test)]
    pub(crate) written_readers: Mutex<BTreeMap<DocumentId, BTreeSet<Identifier>>>,
    /// Documents whose readers the locked operations have worked out.
    #[cfg(test)]
    pub(crate) readers_computed: AtomicUsize,
    #[cfg(test)]
    pub(crate) trace: Mutex<Vec<&'static str>>,
    /// Makes every run refuse after it has written everything, to see what a refusal leaves.
    #[cfg(test)]
    pub(crate) refuse_runs: AtomicBool,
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
    /// Open the instance over `db`, which holds the hive's identity.
    pub(crate) async fn open(
        db: D,
        parts: SqlitePartStore<D>,
        keks: impl KekSource,
        signer: S,
        make_rng: Arc<dyn Fn() -> R + Send + Sync>,
        partitions: Partitions,
        event_memory: usize,
    ) -> Result<Self, Fail> {
        let keyline = SqliteKeyline::new(db.clone());
        let store = SqliteKeyhiveStore::new(db.clone(), keks);
        let shared = SharedTx::new();
        let routed_keyline = keyline.routed(shared.clone());
        let routed_store = store.routed(shared.clone());
        let (keyhive, capture, persisted_pending) =
            Self::instance(&signer, &make_rng, &routed_keyline, &routed_store).await?;
        Ok(Self {
            keyline,
            store,
            routed_keyline,
            routed_store,
            db,
            parts,
            shared,
            signer,
            make_rng,
            partitions,
            state: Mutex::new(State {
                keyhive,
                capture,
                prepared: BTreeMap::new(),
                persisted_pending,
                events: Events {
                    next: 0,
                    subjects: BTreeMap::new(),
                    order: VecDeque::new(),
                    cap: event_memory,
                },
                locked: None,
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
            written_readers: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            refuse_runs: AtomicBool::new(false),
        })
    }

    /// A new keyhive instance, and what the store already holds of what locked operations write.
    async fn instance(
        signer: &S,
        make_rng: &Arc<dyn Fn() -> R + Send + Sync>,
        keyline: &SqliteKeyline<ContentHeads<Ref>, D>,
        store: &SqliteKeyhiveStore<Ref, D>,
    ) -> Result<(Kh<D, S, R>, Capture, HashSet<Digest<StaticEvent<Ref>>>), Fail> {
        let capture = Capture::default();
        let keyhive = Keyhive::open(
            signer.clone(),
            MemoryCiphertextStore::new(),
            capture.clone(),
            keyline.clone(),
            store.clone(),
            make_rng(),
        )
        .await
        .map_err(fault)?;
        let persisted_pending = keyhive.pending_event_hashes().await.into_iter().collect();
        Ok((keyhive, capture, persisted_pending))
    }

    fn keyhive(&self) -> Kh<D, S, R> {
        self.state
            .lock()
            .expect("never held across a panic")
            .keyhive
            .clone()
    }

    #[cfg(test)]
    fn note(&self, what: &'static str) {
        self.trace
            .lock()
            .expect("never held across a panic")
            .push(what);
    }

    #[cfg(not(test))]
    fn note(&self, _what: &'static str) {}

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

    pub(crate) async fn hydrate(&self, doc: DocumentId) -> Result<(), Fail> {
        let _call = self.shared();
        self.note("hydrate");
        self.keyhive().hydrate(doc).await.map_err(hydrate_fault)
    }

    /// Prepare `bytes` as the content of `doc` under the content reference `head`, with
    /// `parents` as its predecessors. The caller chooses both (they are the sedimentree commit's
    /// id and causal parents), so a later write that names this content as a predecessor finds
    /// the key stored for exactly that reference.
    pub(crate) async fn encrypt(
        &self,
        token: u64,
        doc: DocumentId,
        head: Ref,
        parents: &[Ref],
        bytes: &[u8],
    ) -> Result<(Prepared, Held), Fail> {
        let _call = self.shared();
        self.note("encrypt");
        let keyhive = self.keyhive();
        let content = keyhive
            .prepare_encrypt_content(doc, &head, parents, bytes)
            .await
            .map_err(|error| match error {
                EncryptContentError::Hydrate(error) => hydrate_fault(error),
                error => {
                    tracing::warn!(?error, "keyhive refused an encryption");
                    Fail::Refused
                }
            })?;
        // Read here, still under the shared lock and before any row of this preparation is
        // written: the epoch is what the store holds of the document's CGKA operations, which is
        // what the memory this encryption used was built from.
        let epoch = self.epoch(doc).await?;
        let encrypted = content.encrypted_content();
        let ciphertext = encrypted.encode().into_bytes();
        let pcs_update_hash = *encrypted.group_secret_origin_hash.raw.as_bytes();
        let mut ops: Vec<&Verified<CgkaOperation>> = Vec::new();
        ops.extend(content.preliminary().cgka_ops.iter().map(|op| op.as_ref()));
        ops.extend(content.rotation().map(|(op, _)| op));
        // The rows the commit carries for the encryption: the content key, and what the
        // preparation issued before it (a rotation's leaf key and operation, the operations it
        // had to catch up on).
        let mut rows = KeyhiveRows::default();
        rows.key_pairs
            .extend(content.preliminary().key_pairs.iter().cloned());
        let mut cgka: Vec<Arc<Verified<CgkaOperation>>> = content.preliminary().cgka_ops.clone();
        if let Some((op, key_pair)) = content.rotation() {
            rows.key_pairs.push(key_pair);
            cgka.push(Arc::new(op.clone()));
        }
        if !cgka.is_empty() {
            rows.cgka_ops.push((doc, cgka));
        }
        rows.content_keys
            .push((doc, head, content.application_secret_key()));
        let mut state = self.state.lock().expect("never held across a panic");
        let events = ops
            .into_iter()
            .map(|op| {
                state
                    .events
                    .register(DocumentId::from(op.payload().doc_id).into())
            })
            .collect();
        state.prepared.insert(token, Preparation { content });
        Ok((
            Prepared {
                ciphertext,
                events,
                epoch,
            },
            Held {
                rows,
                pcs_update_hash,
            },
        ))
    }

    /// Apply a preparation whose commit landed. Refused if the document's CGKA group changed
    /// since it was prepared.
    pub(crate) async fn apply(&self, token: u64) -> Result<(), Fail> {
        let _call = self.shared();
        self.note("apply");
        let Preparation { content, .. } = self
            .state
            .lock()
            .expect("never held across a panic")
            .prepared
            .remove(&token)
            .expect("an apply is issued for a preparation that is held");
        self.keyhive()
            .apply_prepared_encryption(content)
            .await
            .map(|_| ())
            .map_err(|error| match error {
                EncryptContentError::Hydrate(error) => hydrate_fault(error),
                _ => Fail::Refused,
            })
    }

    pub(crate) fn drop_prepared(&self, token: u64) {
        self.state
            .lock()
            .expect("never held across a panic")
            .prepared
            .remove(&token)
            .expect("a drop is issued for a preparation that is held");
    }

    /// Decrypt `payload`, an encoded ciphertext, of `doc`. A key that had to be derived is kept
    /// in the store: it is the only way to name this content as a predecessor of a later write.
    /// Keyhive not having the key is [`Decrypted::NoKey`]; ciphertext it rejects for any other
    /// reason is refused.
    pub(crate) async fn decrypt(
        &self,
        doc: DocumentId,
        payload: Vec<u8>,
    ) -> Result<Decrypted, Fail> {
        let _call = self.shared();
        self.note("decrypt");
        let Ok(encrypted) = EncryptedContent::<Vec<u8>, Ref>::decode(&payload) else {
            return Err(Fail::Refused);
        };
        let (envelope, key) = match self
            .keyhive()
            .try_decrypt_content_keyed(doc, &encrypted)
            .await
        {
            Ok(opened) => opened,
            Err(DecryptError::KeyNotFound) => return Ok(Decrypted::NoKey),
            Err(DecryptError::Store(message) | DecryptError::KeylineStorage(message)) => {
                return Err(Fail::Store(message.into()));
            }
            Err(_) => return Err(Fail::Refused),
        };
        let cached = self.cached_key(doc, &encrypted.content_ref).await?;
        if !cached {
            self.store_key(doc, &encrypted.content_ref, &key).await?;
        }
        Ok(Decrypted::Plain(envelope.plaintext))
    }

    /// Serve one read of a peer's keyhive round. The reads are the ones `subduction_keyhive`'s
    /// `KeyhiveAccess` makes of a [`Keyhive`], so what a round receives is what the protocol
    /// would have read itself, and they come from the store's rows without loading any document
    /// (the machine does not track what this loads, so it must load nothing it would evict).
    /// `IsKnownAgent` is the one read the trait implementation makes by loading the agent as a
    /// document too; here a document is known by Keyline's subjects, which cover every one the
    /// store holds.
    pub(crate) async fn serve(&self, request: ServeRequest) -> Result<Served, Fail> {
        let _call = self.shared();
        self.note("serve");
        let keyhive = self.keyhive();
        let agent = |id: [u8; 32]| {
            Identifier::from_bytes(id)
                .expect("a served agent is an identifier the protocol decoded")
        };
        Ok(match request {
            ServeRequest::TotalOps => Served::TotalOps(
                KeyhiveAccess::<Sendable>::total_ops(&keyhive)
                    .await
                    .map_err(read_fault)?,
            ),
            ServeRequest::PendingEventHashes => Served::PendingEventHashes(
                KeyhiveAccess::<Sendable>::pending_event_hashes(&keyhive)
                    .await
                    .map_err(read_fault)?,
            ),
            ServeRequest::IsKnownAgent(id) => {
                let id = agent(id);
                keyhive
                    .hydrate_individuals(&[IndividualId::from(id)])
                    .await
                    .map_err(hydrate_fault)?;
                Served::IsKnownAgent(keyhive.has_agent(id).await.map_err(fault)?)
            }
            ServeRequest::EventsForAgent { agent: id, within } => Served::EventsForAgent(
                KeyhiveAccess::<Sendable>::events_for_agent(&keyhive, agent(id), within.as_ref())
                    .await
                    .map_err(read_fault)?,
            ),
            ServeRequest::EventHashesForAgent(id) => Served::EventHashesForAgent(
                KeyhiveAccess::<Sendable>::event_hashes_for_agent(&keyhive, agent(id))
                    .await
                    .map_err(read_fault)?,
            ),
            ServeRequest::AllAgentEvents { skip } => {
                let index = KeyhiveAccess::<Sendable>::all_agent_events(&keyhive, &skip)
                    .await
                    .map_err(read_fault)?;
                Served::AllAgentEvents(AgentEvents {
                    events: index.events,
                    agent_hashes: index.agent_hashes,
                })
            }
            ServeRequest::SignBytes(payload) => Served::SignBytes(
                KeyhiveAccess::<Sendable>::sign_bytes(&keyhive, payload)
                    .await
                    .map_err(read_fault)?,
            ),
            ServeRequest::ContactCard => {
                Served::ContactCard(keyhive.get_existing_contact_card().await.to_bytes())
            }
        })
    }

    /// Whether the instance holds `doc` loaded.
    #[cfg(test)]
    pub(crate) async fn holds(&self, doc: DocumentId) -> bool {
        self.keyhive().has_document(doc).await
    }

    pub(crate) async fn evict(&self, doc: DocumentId) {
        self.note("evict");
        self.keyhive().evict(doc).await;
    }

    pub(crate) async fn prekeys(&self) -> usize {
        self.keyhive().individual().prekeys().await.len()
    }

    // ── store reads the driver makes itself ─────────────────────────────────────────────────

    async fn epoch(&self, doc: DocumentId) -> Result<Epoch, Fail> {
        let reader = self.db.begin_read().await.map_err(fault)?;
        let epoch = self
            .store
            .session(&reader)
            .doc_epoch(doc)
            .await
            .map_err(fault)?;
        D::end_read(reader).await.map_err(fault)?;
        Ok(epoch)
    }

    async fn cached_key(&self, doc: DocumentId, content_ref: &Ref) -> Result<bool, Fail> {
        let reader = self.db.begin_read().await.map_err(fault)?;
        let key = self
            .store
            .session(&reader)
            .get_cached_content_key(doc, content_ref)
            .await
            .map_err(fault)?;
        D::end_read(reader).await.map_err(fault)?;
        Ok(key.is_some())
    }

    async fn store_key(
        &self,
        doc: DocumentId,
        content_ref: &Ref,
        key: &keyhive_crypto::symmetric_key::SymmetricKey,
    ) -> Result<(), Fail> {
        let tx = self.db.begin_write().await.map_err(fault)?;
        self.store
            .session(&tx)
            .cache_content_key(doc, content_ref, key)
            .await
            .map_err(fault)?;
        D::commit(tx).await.map_err(fault)
    }

    /// Which of `events` the principal may see: those about a resource it has standing over.
    pub(crate) async fn eligible(
        &self,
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
        let mut standing: BTreeMap<Identifier, bool> = BTreeMap::new();
        let mut granted = BTreeSet::new();
        for (event, subject) in subjects {
            let Some(subject) = subject else { continue };
            let sees = match standing.get(&subject) {
                Some(sees) => *sees,
                None => {
                    let sees =
                        Keyline::<Sendable>::positive_power(&self.keyline, subject, principal)
                            .await
                            .map_err(fault)?
                            .value
                            .is_some();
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
    }

    pub(crate) fn release_lock(&self) {
        assert!(
            self.exclusive.swap(false, Ordering::SeqCst),
            "the exclusive lock was held"
        );
    }

    /// Open the write transaction and route the keyhive instance's stores into it.
    pub(crate) async fn begin(&self) -> Result<(), Fail> {
        self.note("begin");
        let tx = self.db.begin_write().await.map_err(fault)?;
        self.shared.open(tx);
        Ok(())
    }

    /// Run `op` (or only a refill), and write what keyhive reports into the transaction.
    pub(crate) async fn run(
        &self,
        op: Option<LockedOp>,
        refill: bool,
        named: &BTreeMap<DocId, DocumentId>,
    ) -> Result<(Report, Vec<DocId>), Fail> {
        self.note("run");
        let keyhive = self.keyhive();
        let capture = self
            .state
            .lock()
            .expect("never held across a panic")
            .capture
            .clone();
        // Keyhive generates prekeys only inside a locked run (the refill below), and a run takes
        // what it announced before it ends, so there is nothing left from before. A secret found
        // here was announced outside one, or by a run that was cut off (the loop ending drops
        // the call) on an instance that was kept: its prekey is not in the store, and starting
        // over from it would publish a key whose secret is lost. That is a bug, not a state.
        assert!(
            capture.take_secrets().is_empty(),
            "a prekey secret was announced outside a locked run and never persisted"
        );
        capture.clear().await;

        let version_before = Keyline::<Sendable>::version(&self.routed_keyline)
            .await
            .map_err(fault)?;
        let membership = match &op {
            Some(LockedOp::Membership(bytes)) => Some(Membership::decode(bytes)),
            _ => None,
        };
        let ingest = match &op {
            Some(LockedOp::Ingest { from, events }) => Some((*from, codec::decode_events(events))),
            _ => None,
        };

        // The documents whose readers this operation can change, decided before it runs: the
        // "before" of the diff can only be read now. A delegation or revocation changes who
        // reads a document only if its subject has standing over the document in the positive
        // graph (which counts the document itself), and any new route to a document starts
        // with a new delegation whose subject already has that standing, so the subjects of what
        // the operation brings, and of the events waiting that it may release, are enough.
        let mut subjects: BTreeSet<Identifier> = BTreeSet::new();
        if let Some(change) = membership {
            let (Membership::Add { resource, .. } | Membership::Revoke { resource, .. }) = change;
            subjects.insert(resource.into());
        }
        if let Some((_, events)) = &ingest {
            for event in events.iter().chain(&keyhive.pending_events().await) {
                subjects.extend(self.event_subject(event).await?);
            }
        }
        let affected = self.affected(named, subjects).await?;
        let readers_before = self.readers(affected.iter().copied()).await?;

        let mut handed: Vec<Event<Ref>> = Vec::new();
        let mut handed_digests: HashSet<Digest<Event<Ref>>> = HashSet::new();
        let source = match (membership, ingest) {
            (Some(change), _) => {
                self.membership(&keyhive, change).await?;
                None
            }
            (None, Some((from, events))) => {
                (handed, handed_digests) = self.ingest(&keyhive, events).await?;
                Some(from)
            }
            (None, None) => None,
        };
        if refill {
            keyhive.expand_prekeys().await.map_err(|_| Fail::Refused)?;
        }

        // What keyhive reported, and what was handed in and applied.
        let mut reported: Vec<Event<Ref>> = Vec::new();
        while let Some(event) = capture.pop_earliest().await {
            reported.push(event);
        }
        let pending_now: HashSet<Digest<StaticEvent<Ref>>> =
            keyhive.pending_event_hashes().await.into_iter().collect();
        let pending_events = keyhive.pending_events().await;

        let version_after = Keyline::<Sendable>::version(&self.routed_keyline)
            .await
            .map_err(fault)?;
        let readers_after = if version_after != version_before {
            self.readers(affected.iter().copied()).await?
        } else {
            readers_before.clone()
        };
        let hydrated: Vec<DocId> = {
            let mut loaded = Vec::new();
            for (doc, keyhive_doc) in named {
                if keyhive.has_document(*keyhive_doc).await {
                    loaded.push(*doc);
                }
            }
            loaded
        };

        // Close the shared transaction: from here the part store owns it, and everything below
        // writes through it.
        let tx = self.shared.close();
        let tx = self.parts.adopt(tx).await.map_err(fault)?;
        let cgka_docs = Self::cgka_docs(reported.iter().chain(&handed));
        let (durable, epochs_before, epochs_after) = {
            let session = self.store.session(tx.executor());
            let epochs_before = self.epochs(&session, &cgka_docs).await?;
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
            self.write_pending(&session, &pending_now, pending_events)
                .await?;
            let epochs_after = self.epochs(&session, &cgka_docs).await?;
            (durable, epochs_before, epochs_after)
        };
        let mut tx = tx;
        self.write_parts(&mut tx, &readers_before, &readers_after)
            .await?;

        #[cfg(test)]
        if self.refuse_runs.load(Ordering::SeqCst) {
            return Err(Fail::Refused);
        }

        let events = self.register(&durable).await?;
        let prekeys = keyhive.individual().prekeys().await.len();
        let mut state = self.state.lock().expect("never held across a panic");
        state.locked = Some(Locked {
            tx,
            pending: pending_now,
        });
        let moved = Self::moved_docs(
            named,
            [&epochs_before, &epochs_after],
            [&readers_before, &readers_after],
        );
        Ok((
            Report {
                hydrated,
                events,
                prekeys,
            },
            moved,
        ))
    }

    /// The documents of the CGKA operations among `events`: the ones whose key epoch the inserts
    /// bump (a trigger, so an operation already held does not count). The transaction holds the
    /// epoch as it was at the last commit until `write_events` inserts them: keyhive writes
    /// certificates into it, never CGKA operations.
    fn cgka_docs<'a>(events: impl Iterator<Item = &'a Event<Ref>>) -> BTreeSet<DocumentId> {
        events
            .filter_map(|event| match event {
                Event::CgkaOperation(op) => Some(DocumentId::from(op.payload().doc_id)),
                _ => None,
            })
            .collect()
    }

    /// The key epoch of each of `docs` as `session`'s transaction sees it.
    async fn epochs(
        &self,
        session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
        docs: &BTreeSet<DocumentId>,
    ) -> Result<BTreeMap<DocumentId, u64>, Fail> {
        let mut epochs = BTreeMap::new();
        for doc in docs {
            epochs.insert(*doc, session.doc_epoch(*doc).await.map_err(fault)?);
        }
        Ok(epochs)
    }

    /// The named documents a run moved: the ones whose epoch differs after the operations were
    /// inserted, and the ones whose readers changed (that moves what this node may read of a
    /// document whether or not an operation came with it; the diff is the one the group-part rows
    /// are written from). A document keyhive learns of before it is named has no hub identity
    /// yet, is not listed, and the hub reads where it stands when it starts it.
    fn moved_docs(
        named: &BTreeMap<DocId, DocumentId>,
        [epochs_before, epochs_after]: [&BTreeMap<DocumentId, u64>; 2],
        [readers_before, readers_after]: [&BTreeMap<DocumentId, BTreeSet<Identifier>>; 2],
    ) -> Vec<DocId> {
        named
            .iter()
            .filter(|(_, doc)| {
                epochs_before.get(*doc) != epochs_after.get(*doc)
                    || readers_before.get(*doc) != readers_after.get(*doc)
            })
            .map(|(doc, _)| *doc)
            .collect()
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
        &self,
        session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
        now: &HashSet<Digest<StaticEvent<Ref>>>,
        events: Vec<StaticEvent<Ref>>,
    ) -> Result<(), Fail> {
        let held = self.persisted(|state| state.persisted_pending.clone());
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

    /// Group-part membership of the documents whose readers changed: the principals that gained
    /// a document are added to its object's parts, the ones that lost it removed.
    async fn write_parts(
        &self,
        tx: &mut SqlitePartTx<D>,
        before: &BTreeMap<DocumentId, BTreeSet<Identifier>>,
        after: &BTreeMap<DocumentId, BTreeSet<Identifier>>,
    ) -> Result<(), Fail> {
        let mut rows = PartRows::default();
        for (doc, readers) in after {
            let was = before.get(doc).cloned().unwrap_or_default();
            #[cfg(test)]
            {
                // what the rows written so far add up to, for a test to hold against the readers
                let mut written = self
                    .written_readers
                    .lock()
                    .expect("never held across a panic");
                let held = written.entry(*doc).or_default();
                held.extend(readers.difference(&was));
                for lost in was.difference(readers) {
                    held.remove(lost);
                }
            }
            let object = (self.partitions.object)(*doc);
            for gained in readers.difference(&was) {
                rows.add
                    .push((object.clone(), (self.partitions.part)(*gained)));
            }
            for lost in was.difference(readers) {
                rows.remove
                    .push((object.clone(), (self.partitions.part)(*lost)));
            }
        }
        if !rows.add.is_empty() {
            self.parts.add_members(tx, &rows.add).await.map_err(fault)?;
        }
        if !rows.remove.is_empty() {
            self.parts
                .remove_members(tx, &rows.remove)
                .await
                .map_err(fault)?;
        }
        Ok(())
    }

    fn persisted<T>(&self, read: impl FnOnce(&State<D, S, R>) -> T) -> T {
        read(&self.state.lock().expect("never held across a panic"))
    }

    async fn membership(&self, keyhive: &Kh<D, S, R>, change: Membership) -> Result<(), Fail> {
        use keyhive_core::principal::document::AddMemberError;
        use keyhive_core::principal::group::RevokeMemberError;
        let (Membership::Add { who, resource, .. } | Membership::Revoke { who, resource, .. }) =
            change;
        // A keyhive opened from the store holds neither the prekeys of the individual it is about
        // to add nor the document it changes, until told to load them.
        keyhive
            .hydrate_individuals(&[IndividualId::from(who)])
            .await
            .map_err(hydrate_fault)?;
        if let MemberedId::DocumentId(doc) = resource {
            keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
        }
        match change {
            Membership::Add { who, resource, can } => keyhive
                .add_member(who, resource, can)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    AddMemberError::Hydrate(error) => hydrate_fault(error),
                    AddMemberError::KeylineStorage(error) => fault(error),
                    _ => Fail::Refused,
                }),
            Membership::Revoke {
                who,
                resource,
                retain_others,
            } => keyhive
                .revoke_member(who, retain_others, resource)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    RevokeMemberError::Hydrate(error) => hydrate_fault(error),
                    RevokeMemberError::KeylineStorage(error) => fault(error),
                    _ => Fail::Refused,
                }),
        }
    }

    /// Hydrate what the events and the waiting ones concern, then ingest. The prekey and CGKA
    /// events that applied, those not left waiting, come back, for the caller to persist.
    /// (Certificates land in Keyline as keyhive receives them, inside the open transaction.)
    async fn ingest(
        &self,
        keyhive: &Kh<D, S, R>,
        events: Vec<StaticEvent<Ref>>,
    ) -> Result<(Vec<Event<Ref>>, HashSet<Digest<Event<Ref>>>), Fail> {
        let mut docs: BTreeSet<DocumentId> = keyhive.pending_documents().await;
        let mut individuals: BTreeSet<IndividualId> = BTreeSet::new();
        for event in &events {
            match event {
                StaticEvent::PrekeysExpanded(signed) => {
                    individuals.insert(IndividualId::from(signed.issuer()));
                }
                StaticEvent::PrekeyRotated(signed) => {
                    individuals.insert(IndividualId::from(signed.issuer()));
                }
                StaticEvent::CgkaOperation(signed) => {
                    let payload: CgkaOperation = signed
                        .encoded()
                        .decode()
                        .expect("a handed-in CGKA operation decodes");
                    docs.insert(DocumentId::from(payload.doc_id));
                    individuals.insert(IndividualId::from(signed.issuer()));
                    if let CgkaChange::Add { added_id, .. } = &payload.change {
                        individuals.insert(IndividualId::from(added_id.id()));
                    }
                }
                StaticEvent::Delegated(signed) => {
                    let delegation: Delegation = signed
                        .encoded()
                        .decode()
                        .expect("a handed-in delegation decodes");
                    individuals.insert(IndividualId::from(signed.issuer()));
                    individuals.insert(IndividualId::from(delegation.audience));
                }
                StaticEvent::Revoked(signed) => {
                    individuals.insert(IndividualId::from(signed.issuer()));
                }
            }
        }
        // What an operation about these individuals needs is their prekeys, which a keyhive opened
        // from the store does not hold until it is told to load them.
        keyhive
            .hydrate_individuals(&individuals.into_iter().collect::<Vec<_>>())
            .await
            .map_err(hydrate_fault)?;
        for doc in docs {
            keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
        }
        let handed: Vec<(Digest<StaticEvent<Ref>>, StaticEvent<Ref>)> = events
            .iter()
            .map(|event| (event.digest(), event.clone()))
            .collect();
        let digests = handed.iter().map(|(digest, _)| digest.coerce()).collect();
        keyhive.ingest_unsorted_static_events(events).await;
        let waiting = keyhive.pending_event_hashes().await;
        let mut applied = Vec::new();
        for (digest, event) in handed {
            if waiting.contains(&digest) {
                continue;
            }
            match event {
                StaticEvent::PrekeysExpanded(signed) => {
                    applied.push(Event::PrekeysExpanded(Arc::new(signed)));
                }
                StaticEvent::PrekeyRotated(signed) => {
                    applied.push(Event::PrekeyRotated(Arc::new(signed)));
                }
                // one that does not verify was dropped by the ingest, and is not ours to keep
                StaticEvent::CgkaOperation(signed) => {
                    if let Ok(op) = signed.verify() {
                        applied.push(Event::CgkaOperation(Arc::new(op)));
                    }
                }
                StaticEvent::Delegated(_) | StaticEvent::Revoked(_) => {}
            }
        }
        Ok((applied, digests))
    }

    /// The resource a delegation or revocation concerns, as keyline will see it: a delegation's
    /// subject, and a revocation's target's subject (none if the target is not in the set, which
    /// then has nothing to take away).
    async fn event_subject(&self, event: &StaticEvent<Ref>) -> Result<Option<Identifier>, Fail> {
        Ok(match event {
            StaticEvent::Delegated(signed) => {
                let delegation: Delegation = signed
                    .encoded()
                    .decode()
                    .expect("a handed-in delegation decodes");
                Some(delegation.subject)
            }
            StaticEvent::Revoked(signed) => {
                let revocation: keyline::revocation::Revocation<ContentHeads<Ref>> = signed
                    .encoded()
                    .decode()
                    .expect("a handed-in revocation decodes");
                match Keyline::<Sendable>::get(
                    &self.routed_keyline,
                    CertificateId::Delegation(revocation.revoke),
                )
                .await
                .map_err(fault)?
                .value
                {
                    Some(Certificate::Delegation(delegation)) => {
                        let (_, delegation): (Identifier, Delegation) =
                            decode_stored::<_, std::convert::Infallible>(&delegation)
                                .expect("the set holds delegations it can decode");
                        Some(delegation.subject)
                    }
                    _ => None,
                }
            }
            StaticEvent::PrekeysExpanded(_)
            | StaticEvent::PrekeyRotated(_)
            | StaticEvent::CgkaOperation(_) => None,
        })
    }

    /// The named documents whose readers an operation concerning `subjects` can change. A subject
    /// that is a named document affects it with no query; any other subject (a group) is probed
    /// against each named document, which costs a query each, so an operation that concerns only
    /// documents queries nothing here.
    async fn affected(
        &self,
        named: &BTreeMap<DocId, DocumentId>,
        mut subjects: BTreeSet<Identifier>,
    ) -> Result<BTreeSet<DocumentId>, Fail> {
        let mut affected = BTreeSet::new();
        for doc in named.values() {
            if subjects.remove(&Identifier::from(*doc)) {
                affected.insert(*doc);
            }
        }
        if !subjects.is_empty() {
            for doc in named.values() {
                for subject in &subjects {
                    let standing = Keyline::<Sendable>::positive_power(
                        &self.routed_keyline,
                        (*doc).into(),
                        *subject,
                    )
                    .await
                    .map_err(fault)?
                    .value;
                    if standing.is_some() {
                        affected.insert(*doc);
                        break;
                    }
                }
            }
        }
        Ok(affected)
    }

    /// The principals that may read each document, as of the open transaction.
    pub(crate) async fn readers(
        &self,
        docs: impl Iterator<Item = DocumentId>,
    ) -> Result<BTreeMap<DocumentId, BTreeSet<Identifier>>, Fail> {
        let mut readers = BTreeMap::new();
        for doc in docs {
            #[cfg(test)]
            self.readers_computed.fetch_add(1, Ordering::SeqCst);
            let members = Keyline::<Sendable>::members(&self.routed_keyline, doc.into())
                .await
                .map_err(fault)?
                .value;
            readers.insert(
                doc,
                members
                    .into_iter()
                    .filter(|(_, power)| power.is_reader())
                    .map(|(who, _)| who)
                    .collect(),
            );
        }
        Ok(readers)
    }

    /// Give each durable event the name the machine knows it by. Prekey events have none: they
    /// travel by the hub's keyhive round, not by notification.
    async fn register(
        &self,
        durable: &[(Event<Ref>, Option<SessionId>)],
    ) -> Result<Vec<(EventId, Option<SessionId>)>, Fail> {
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
                Event::Revoked(signed) => {
                    let (_, revocation): (
                        Identifier,
                        keyline::revocation::Revocation<ContentHeads<Ref>>,
                    ) = decode_stored::<_, std::convert::Infallible>(signed)
                        .expect("keyhive reported a revocation it could decode");
                    match Keyline::<Sendable>::get(
                        &self.routed_keyline,
                        CertificateId::Delegation(revocation.revoke),
                    )
                    .await
                    .map_err(fault)?
                    .value
                    {
                        Some(Certificate::Delegation(delegation)) => {
                            let (_, delegation): (Identifier, Delegation) =
                                decode_stored::<_, std::convert::Infallible>(&delegation)
                                    .expect("the set holds delegations it can decode");
                            Some(delegation.subject)
                        }
                        _ => None,
                    }
                }
                Event::PrekeysExpanded(_) | Event::PrekeyRotated(_) => None,
            };
            if let Some(subject) = subject {
                let id = self
                    .state
                    .lock()
                    .expect("never held across a panic")
                    .events
                    .register(subject);
                named.push((id, *from));
            }
        }
        Ok(named)
    }

    /// The transaction lands.
    pub(crate) async fn commit(&self) -> Result<(), Fail> {
        let locked = self
            .state
            .lock()
            .expect("never held across a panic")
            .locked
            .take()
            .expect("a commit follows a run");
        let Locked { tx, pending } = locked;
        tx.commit().await.map_err(fault)?;
        self.routed_keyline.committed_routed();
        let mut state = self.state.lock().expect("never held across a panic");
        state.persisted_pending = pending;
        drop(state);
        // after the commit is durable, so a test that waits for it waits for the rows
        self.note("commit");
        Ok(())
    }

    /// Whatever is open goes: the shared transaction if the run had not finished, or the part
    /// store's if it had.
    pub(crate) async fn rollback(&self) -> Result<(), Fail> {
        self.note("rollback");
        self.routed_keyline.rolled_back_routed();
        let locked = self
            .state
            .lock()
            .expect("never held across a panic")
            .locked
            .take();
        if let Some(locked) = locked {
            locked.tx.rollback().await.map_err(fault)?;
        } else if self.shared.is_open() {
            D::rollback(self.shared.close()).await.map_err(fault)?;
        }
        Ok(())
    }

    /// Drop the instance and open a new one, which holds our identity and the waiting events
    /// and nothing else. Whatever was prepared on the old one is gone with it.
    pub(crate) async fn reopen(&self) -> Result<(), Fail> {
        self.note("reopen");
        let (keyhive, capture, persisted_pending) = Self::instance(
            &self.signer,
            &self.make_rng,
            &self.routed_keyline,
            &self.routed_store,
        )
        .await?;
        let mut state = self.state.lock().expect("never held across a panic");
        state.keyhive = keyhive;
        state.capture = capture;
        state.prepared.clear();
        state.persisted_pending = persisted_pending;
        Ok(())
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
