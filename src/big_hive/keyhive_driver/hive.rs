//! The keyhive instance and everything the driver does to it and its stores. The loop in
//! [`super`] decides which of these to call and when; nothing here knows about the machine.
//!
//! Every method answers `Result<_, Fail>`: [`Fail::Refused`] is keyhive's own rule saying no and
//! leaves the store fine, [`Fail::Store`] is a store failure that is not contention. Contention
//! (`SQLITE_BUSY` that survived the busy timeout) panics where it is seen, because with one
//! writer process it means a second writer exists.

use std::borrow::Cow;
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

use beekem::operation::CgkaOperation;
use big_automata::ObjKey;
use big_automata::PartKey;
use big_automata::PeerKey;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreWrite;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePartTx;
use future_form::FutureForm;
use future_form::Sendable;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_content::ancestor_key::AncestorKey;
use keyhive_content::application_secret::ApplicationSecret;
use keyhive_content::encrypted::EncryptedContent;
use keyhive_content::envelope::Envelope;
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
use crate::executor::KeyhiveRows;
use crate::executor::PartRows;
use crate::keyhive_boundary::EventId;
use crate::keyhive_boundary::LockedOp;
use crate::keyhive_boundary::Prepared;
use crate::keyhive_boundary::Report;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;

mod ops;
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

/// How the part store names a document's tree object and a principal's group part. The key
/// scheme is the embedder's; the driver only computes who gained or lost the document.
#[derive(Clone, Copy)]
pub struct Partitions {
    pub object: fn(DocumentId) -> ObjKey,
    /// The document's frontier object, which is a member of the local frontier-scope part
    /// (`frontier_part`) of each part the document's object is in.
    pub frontier: fn(DocumentId) -> ObjKey,
    /// The frontier-scope part that stands for a group part: no peer is ever granted it.
    pub frontier_part: fn(&PartKey) -> PartKey,
    pub part: fn(Identifier) -> PartKey,
    /// The part-store principal of a keyhive principal, which the access to its part is granted to.
    pub peer: fn(Identifier) -> PeerKey,
}

/// What the embedder does in the transaction that adds a document's object to a principal's part:
/// release the sync wants that were held for that membership (law 19 of the sync backend: the
/// membership and the want it releases commit together or not at all).
pub trait OnMember<D: SqliteDb>: Send + Sync {
    fn added<'a>(
        &'a self,
        tx: &'a mut SqlitePartTx<D>,
        doc: DocumentId,
        part: &'a PartKey,
    ) -> futures::future::BoxFuture<'a, utils_rs::prelude::Res<()>>;
}

/// The [`OnMember`] hooks, one per node serving the hive, each bound once its owner exists: the
/// sync backend needs the node, which needs the keyhive driver these hooks are given to, so they
/// cannot be given at construction. Each node serves its own principal's part and holds the
/// wants released for it, so a membership that lands is offered to every node's hook and only
/// the one holding a want for that part finds one.
pub struct MemberHook<D: SqliteDb>(Mutex<BTreeMap<[u8; 32], Arc<dyn OnMember<D>>>>);

impl<D: SqliteDb> MemberHook<D> {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(BTreeMap::new())))
    }

    /// Bind the hook of the node that serves as `owner`, once.
    pub fn bind(&self, owner: [u8; 32], hook: Arc<dyn OnMember<D>>) {
        let previous = self
            .0
            .lock()
            .expect("never held across a panic")
            .insert(owner, hook);
        assert!(previous.is_none(), "a node's member hook is bound once");
    }

    /// Let the hook of `owner` go. What it holds reaches this driver (the sync backend holds the
    /// node, which holds a handle to the driver), so the owner unbinds it when it stops, or the
    /// driver never ends.
    pub fn unbind(&self, owner: &[u8; 32]) {
        self.0
            .lock()
            .expect("never held across a panic")
            .remove(owner)
            .expect("the node that unbinds its hook bound it");
    }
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

/// A preparation that has not settled: the prepared writes of one batch, in the order they apply.
struct Preparation {
    contents: Vec<PreparedContent<Ref>>,
}

/// What a locked run reports to the loop.
pub(crate) struct Ran {
    pub report: Report,
    /// The documents whose epoch or readers the run moved (see [`Notice::EpochMoved`]).
    ///
    /// [`Notice::EpochMoved`]: super::Notice::EpochMoved
    pub moved: Vec<DocId>,
    /// What a founding made.
    pub founded: Option<Founded>,
    /// The name the founded document is known by, to keep once the commit lands.
    pub naming: Option<(DocId, DocumentId)>,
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
    members: Arc<MemberHook<D>>,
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
    /// Leaves a rotation's leaf secret out of the rows its commit carries: the bug the
    /// durability law (see the module docs) rules out, planted to show the conformance suite
    /// catches it.
    #[cfg(test)]
    pub(crate) drop_rotation_secret: AtomicBool,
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
    #[expect(clippy::too_many_arguments, reason = "the pieces of one hive")]
    pub(crate) async fn open(
        db: D,
        parts: SqlitePartStore<D>,
        keks: impl KekSource,
        signer: S,
        make_rng: Arc<dyn Fn() -> R + Send + Sync>,
        partitions: Partitions,
        members: Arc<MemberHook<D>>,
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
            members,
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
            #[cfg(test)]
            drop_rotation_secret: AtomicBool::new(false),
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
        token: u64,
        doc: DocumentId,
        items: &[Plain],
    ) -> Result<(Prepared, Held), Fail> {
        let _call = self.shared();
        self.note("encrypt");
        let keyhive = self.keyhive();
        let mut contents: Vec<PreparedContent<Ref>> = Vec::with_capacity(items.len());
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
            let content = keyhive
                .prepare_encrypt_content(doc, &head, &parents, bytes, &earlier)
                .await
                .map_err(|error| match error {
                    EncryptContentError::Hydrate(error) => hydrate_fault(error),
                    error => {
                        tracing::warn!(?error, "keyhive refused an encryption");
                        Fail::Refused
                    }
                })?;
            contents.push(content);
        }
        // Read here, still under the shared lock and before any row of this preparation is
        // written: the epoch is what the store holds of the document's CGKA operations, which is
        // what the memory this encryption used was built from.
        let epoch = self.epoch(doc).await?;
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
            .map(|op_doc| state.events.register(op_doc.into()))
            .collect();
        state.prepared.insert(token, Preparation { contents });
        Ok((
            Prepared {
                ciphertexts,
                events,
                epoch,
            },
            Held {
                rows,
                pcs_update_hashes,
                fragments,
            },
        ))
    }

    /// Apply a preparation whose commit landed. Refused if the document's CGKA group changed
    /// since it was prepared.
    pub(crate) async fn apply(&self, token: u64) -> Result<(), Fail> {
        let _call = self.shared();
        self.note("apply");
        let Preparation { contents } = self
            .state
            .lock()
            .expect("never held across a panic")
            .prepared
            .remove(&token)
            .expect("an apply is issued for a preparation that is held");
        let keyhive = self.keyhive();
        // In the order they were prepared: each was prepared as if the ones before it were applied.
        for content in contents {
            keyhive
                .apply_prepared_encryption(content)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    EncryptContentError::Hydrate(error) => hydrate_fault(error),
                    _ => Fail::Refused,
                })?;
        }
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

    /// Serve one read of a peer's keyhive round (see [`ops::serve`]), under the shared lock.
    pub(crate) async fn serve(&self, request: ServeRequest) -> Result<Served, Fail> {
        let _call = self.shared();
        self.note("serve");
        ops::serve(&self.keyhive(), request).await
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
    ) -> Result<Ran, Fail> {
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
        let op = Operation::decode(op);
        let found_doc = match &op {
            Operation::Found { doc, .. } => *doc,
            _ => None,
        };

        // The documents whose readers this operation can change, decided before it runs: the
        // "before" of the diff can only be read now. A delegation or revocation changes who
        // reads a document only if its subject has standing over the document in the positive
        // graph (which counts the document itself), and any new route to a document starts
        // with a new delegation whose subject already has that standing, so the subjects of what
        // the operation brings, and of the events waiting that it may release, are enough.
        let subjects = self.operation_subjects(&keyhive, &op).await?;
        let mut affected = self.affected(named, subjects).await?;
        let standing_before = self.standing(affected.iter().copied()).await?;
        let readers_before = Self::readers_of(&standing_before);

        // A revocation records, for every document the revoked member may stand over, the content
        // heads this replica last set for it (keyhive's `retain` watermark). Keyhive does not
        // follow content, so the heads each Document applied, which the executor persisted with
        // the frontier that published them, are handed to it here, in the same run, for every
        // document the hive names.
        if matches!(op, Operation::Membership(Membership::Revoke { .. })) {
            self.set_content_heads(&keyhive, named.values().copied())
                .await?;
        }

        let Applied {
            source,
            handed,
            handed_digests,
            founded,
        } = ops::apply(&keyhive, op).await?;
        // A founded document is named to the hive here, in the operation that makes it, so what the
        // run reports of it (that it is loaded, that its epoch and readers moved, the part rows of
        // its readers) is not missed. The name is kept once the commit lands.
        let mut named = Cow::Borrowed(named);
        let mut naming = None;
        if let (Some(doc), Some(Founded::Document { id, .. })) = (found_doc, founded) {
            named.to_mut().insert(doc, id);
            affected.insert(id);
            naming = Some((doc, id));
        }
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
        let standing_after = if version_after != version_before {
            self.standing(affected.iter().copied()).await?
        } else {
            standing_before.clone()
        };
        let readers_after = Self::readers_of(&standing_after);
        let hydrated: Vec<DocId> = {
            let mut loaded = Vec::new();
            for (doc, keyhive_doc) in named.iter() {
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
        let cgka_docs = ops::cgka_docs(reported.iter().chain(&handed));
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
        Self::write_name(&tx, naming, founded).await?;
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
        let moved = ops::moved_docs(
            &named,
            [&epochs_before, &epochs_after],
            [&standing_before, &standing_after],
        );
        Ok(Ran {
            report: Report {
                hydrated,
                events,
                prekeys,
            },
            moved,
            founded,
            naming,
        })
    }

    /// The hive's name for a document this run made, as a row of the run's transaction, so a
    /// founding that does not commit leaves no name behind. (A founding that found its document
    /// already made committed its row the first time, so it writes none.)
    async fn write_name(
        tx: &SqlitePartTx<D>,
        naming: Option<(DocId, DocumentId)>,
        founded: Option<Founded>,
    ) -> Result<(), Fail> {
        let (Some((doc, keyhive_doc)), Some(Founded::Document { created: true, .. })) =
            (naming, founded)
        else {
            return Ok(());
        };
        let id = i64::try_from(doc).expect("an id fits a rowid");
        let row = crate::sqlite::queries::register_document(
            tx.executor(),
            id,
            keyhive_doc.to_bytes().to_vec(),
        )
        .await
        .map_err(fault)?;
        assert_eq!(row, id, "a founding's name is new");
        Ok(())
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

    /// Group-part membership and access of the documents whose readers changed, in the open
    /// transaction. The principals that gained a document are added to its object's part, and the
    /// ones that lost it removed. The object is the tree's: its payload is the sedimentree's heads
    /// (the sedimentree store writes it with the tree), which is what a peer's replay of the
    /// part names. The document's frontier object (automerge heads, local) follows its object into
    /// the frontier scope's part of each group part (when it has a payload: the executor joins one
    /// that is published later to the parts the object is in then), and into none a peer is
    /// granted. "Readers" are the principals the hive serves ([`serves`](crate::sync::serves):
    /// effective power of at least `Relay`, the floor of the subduction serving policy), so the
    /// part store serves a principal exactly the documents the sedimentree policy would.
    ///
    /// A principal's access to its own part is written with its first membership and removed
    /// with its last, so what the part store lets it read follows what keyhive lets it read, in
    /// one transaction. A membership that lands releases the sync wants held for it
    /// ([`OnMember`]).
    async fn write_parts(
        &self,
        tx: &mut SqlitePartTx<D>,
        before: &BTreeMap<DocumentId, BTreeSet<Identifier>>,
        after: &BTreeMap<DocumentId, BTreeSet<Identifier>>,
    ) -> Result<(), Fail> {
        // which of the documents that changed have a frontier payload: only those frontiers are
        // members of parts
        let changed: Vec<DocumentId> = after
            .iter()
            .filter(|(doc, readers)| before.get(*doc) != Some(*readers))
            .map(|(doc, _)| *doc)
            .collect();
        let frontiers: Vec<ObjKey> = changed
            .iter()
            .map(|doc| (self.partitions.frontier)(*doc))
            .collect();
        let published: BTreeSet<DocumentId> = if frontiers.is_empty() {
            BTreeSet::new()
        } else {
            self.parts
                .obj_states_in(tx, &frontiers)
                .await
                .map_err(fault)?
                .into_iter()
                .zip(&changed)
                .filter_map(|(state, doc)| state.map(|_| *doc))
                .collect()
        };

        let mut rows = PartRows::default();
        let mut added: Vec<(DocumentId, PartKey)> = Vec::new();
        // the net change of each principal's part, in members, to know when it gains its first
        // member or loses its last
        let mut net: BTreeMap<Identifier, i64> = BTreeMap::new();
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
            let frontier = (self.partitions.frontier)(*doc);
            for gained in readers.difference(&was) {
                let part = (self.partitions.part)(*gained);
                rows.add.push((object.clone(), part.clone()));
                if published.contains(doc) {
                    rows.add
                        .push((frontier.clone(), (self.partitions.frontier_part)(&part)));
                }
                added.push((*doc, part));
                // the principal's part counts the tree object; the frontier is in the local scope
                *net.entry(*gained).or_default() += 1;
            }
            for lost in was.difference(readers) {
                let part = (self.partitions.part)(*lost);
                rows.remove.push((object.clone(), part.clone()));
                if published.contains(doc) {
                    rows.remove
                        .push((frontier.clone(), (self.partitions.frontier_part)(&part)));
                }
                *net.entry(*lost).or_default() -= 1;
            }
        }
        let mut grants = Vec::new();
        let mut revokes = Vec::new();
        for (who, change) in net {
            let part = (self.partitions.part)(who);
            let held = i64::try_from(self.parts.member_count(&part).await.map_err(fault)?)
                .expect("a member count fits");
            let peer = (self.partitions.peer)(who);
            if held + change > 0 {
                grants.push((part, peer, AccessLevel::Read));
            } else if held > 0 && held + change <= 0 {
                revokes.push((part, peer));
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
        if !grants.is_empty() {
            self.parts.grant_access(tx, &grants).await.map_err(fault)?;
        }
        if !revokes.is_empty() {
            self.parts
                .revoke_access(tx, &revokes)
                .await
                .map_err(fault)?;
        }
        let hooks: Vec<_> = self
            .members
            .0
            .lock()
            .expect("never held across a panic")
            .values()
            .cloned()
            .collect();
        for hook in hooks {
            for (doc, part) in &added {
                hook.added(tx, *doc, part).await.map_err(fault)?;
            }
        }
        Ok(())
    }

    fn persisted<T>(&self, read: impl FnOnce(&State<D, S, R>) -> T) -> T {
        read(&self.state.lock().expect("never held across a panic"))
    }

    /// The named documents whose readers an operation concerning `subjects` can change. A subject
    /// that is a named document affects it with no query, and every subject is probed against each
    /// other named document (a group may govern it, a document may be its coparent), which costs a
    /// query each.
    async fn affected(
        &self,
        named: &BTreeMap<DocId, DocumentId>,
        subjects: BTreeSet<Identifier>,
    ) -> Result<BTreeSet<DocumentId>, Fail> {
        let mut affected = BTreeSet::new();
        // Every subject an operation concerns has its membership mirrored into the part store, named
        // to the hive or not: a document a peer granted us is not one the hive has registered yet,
        // and the membership is what lets the hive register it (a notification of it is held until
        // the membership exists). A subject that is a group gets rows for its own object, which
        // nothing publishes a frontier for.
        affected.extend(subjects.iter().map(|subject| DocumentId::from(*subject)));
        for doc in named.values() {
            if subjects.contains(&Identifier::from(*doc)) {
                affected.insert(*doc);
            }
        }
        // A subject that is a document can be a member of other documents (a coparent of one it
        // was named at founding): whoever it admits then reads those too, so the other named
        // documents are probed against it like against a group.
        if !subjects.is_empty() {
            for doc in named.values() {
                if affected.contains(doc) {
                    continue;
                }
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
    #[cfg(test)]
    pub(crate) async fn readers(
        &self,
        docs: impl Iterator<Item = DocumentId>,
    ) -> Result<BTreeMap<DocumentId, BTreeSet<Identifier>>, Fail> {
        Ok(Self::readers_of(&self.standing(docs).await?))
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
            Operation::Ingest { events, .. } => {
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
            Operation::Card { .. } | Operation::Found { .. } | Operation::None => {}
        }
        Ok(subjects)
    }

    /// Tell `keyhive` the content heads each of `docs` last published (the rows the executor
    /// writes with a frontier), so a revocation it signs records them. These are the heads of the
    /// *automerge* document the hive applied, which is the keyhive content reference: a
    /// change's hash is its commit id and the reference it was encrypted under. A document
    /// that never published a frontier has none, and a revocation leaves it out.
    async fn set_content_heads(
        &self,
        keyhive: &Kh<D, S, R>,
        docs: impl Iterator<Item = DocumentId>,
    ) -> Result<(), Fail> {
        let reader = self.db.begin_read().await.map_err(fault)?;
        let mut published = Vec::new();
        for doc in docs {
            let heads = self
                .store
                .session(&reader)
                .load_content_heads(doc)
                .await
                .map_err(fault)?;
            published.extend(heads.map(|heads| (doc, heads)));
        }
        D::end_read(reader).await.map_err(fault)?;
        for (doc, heads) in published {
            keyhive
                .set_content_heads(doc, heads)
                .await
                .expect("a document that published a frontier is one this replica joined");
        }
        Ok(())
    }

    /// The readers `standing` lists, without their powers.
    fn readers_of(
        standing: &BTreeMap<DocumentId, BTreeMap<Identifier, Power>>,
    ) -> BTreeMap<DocumentId, BTreeSet<Identifier>> {
        standing
            .iter()
            .map(|(doc, members)| (*doc, members.keys().copied().collect()))
            .collect()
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
