//! The `big_hive` this cabinet runs on, and the one place that decides who acts.
//!
//! Every verb of the hive names the individual it acts as (`by`): the hive serves several
//! individuals out of one database, each with its own keys and its own view of a document. A
//! cabinet's callers hold capabilities, not individuals, so cabinet's API never takes one. A
//! document's acting individual is decided here, from the document, by [`Acting::for_doc`].
//!
//! Today a node has exactly one individual, so the answer is that one for every document. The
//! drawer redesign (ADR 073) decides it from the document: a document rooted in one of this
//! node's realm proxies acts as that realm's device individual, and a document in a drawer acts
//! as the realm proxy this node holds standing in that drawer through. That needs a
//! document-to-realm index which does not exist yet, so it is this type's to grow, and no caller
//! changes when it does.

use big_cabinet_core::DocId;
use big_cabinet_core::doc::DocsError;
use big_hive::BigDocHandle;
use big_hive::BigHive;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;

/// The hive of a cabinet: its database is the node's one SQLite database.
pub type Hive = BigHive<Database>;
pub type DocHandle = BigDocHandle<Database>;

/// How every document of this cabinet is founded: the one place a doc is built for the hive, so that
/// none can be founded unseeded. A doc founded with no history at all reads as `Missing` (nothing
/// readable) and the docs service answers every read of it `Pending`, which fails any service that
/// reads a doc before its first write (the blob inventories). So a founding with no content of its
/// own gets the one change the docs service gives every document, an empty `datums` map; content a
/// caller brings is its whole history and stays as it is.
///
/// A founding is signed by the individual that founds it: the realm device of the drawer a doc is
/// placed in for the docs service, the drawer's device or steward for the drawer layer.
#[derive(Default)]
pub struct Founding<'a> {
    roots: Option<Vec<(big_hive::Principal, keyline::power::Power)>>,
    content: Option<automerge::Automerge>,
    reservation: Option<&'a big_hive::DocReservation>,
}

impl<'a> Founding<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Exactly these root edges instead of the founder as the only root.
    pub fn rooted(mut self, roots: Vec<(big_hive::Principal, keyline::power::Power)>) -> Self {
        self.roots = Some(roots);
        self
    }

    /// The doc's whole first history.
    pub fn with_history(mut self, history: automerge::Automerge) -> Self {
        self.content = Some(history);
        self
    }

    /// The identity the doc is founded under, reserved ahead of the founding.
    pub fn reserved(mut self, reservation: &'a big_hive::DocReservation) -> Self {
        self.reservation = Some(reservation);
        self
    }

    /// The hive's description of this founding, for a plan that founds the doc with a batch.
    pub fn into_new_doc(self) -> big_hive::NewDoc<'a> {
        big_hive::NewDoc {
            parents: Vec::new(),
            roots: self.roots,
            content: Some(self.content.unwrap_or_else(seeded_history)),
            reservation: self.reservation,
        }
    }

    /// Founds the doc as `by`.
    pub async fn found(
        self,
        hive: &Hive,
        by: IndividualId,
    ) -> Result<DocumentId, big_hive::CreateError> {
        hive.create_doc(by, self.into_new_doc()).await
    }
}

/// The one change the docs service gives every document: an empty `datums` map.
pub fn seeded_history() -> automerge::Automerge {
    use automerge::transaction::Transactable as _;
    let mut seed = automerge::Automerge::new();
    {
        let mut tx = seed.transaction();
        tx.put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
            .expect("a fresh document takes its datums map");
        tx.commit();
    }
    seed
}

/// The node's realm proxies as the docs layers see them: which of the node's individuals acts on
/// a document, and signing as one of them. Implemented by the drawer service
/// ([`KeylineDrawers`](crate::keyline_drawers::host::KeylineDrawers)) and bound to [`Acting`] once
/// it is booted.
pub trait DocRealms: Send + Sync {
    /// Whether `who` is a realm steward of this node: it signs admin acts only, so a read never opens
    /// as one (a read then a conditional write through the device would span two views of a doc).
    fn is_steward(&self, who: IndividualId) -> bool;

    /// The realm device of `drawer`, which a write names explicitly.
    fn for_drawer(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> futures::future::BoxFuture<'_, Option<IndividualId>>;

    /// The realm device a write of `doc` is made as: the device of a drawer that lists it (not delisted)
    /// and stands at Edit over it, or `None` when no realm of this node can write the doc.
    fn for_listed<'a>(
        &'a self,
        doc: &'a DocId,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>>;

    /// The realm device of the drawer a placement names, for a doc that is being created in it and
    /// is listed nowhere yet.
    fn for_placement<'a>(
        &'a self,
        placement: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>>;

    /// Sign `message` with the seed of one of the node's realm individuals.
    fn sign<'a>(
        &'a self,
        who: IndividualId,
        message: &'a [u8],
    ) -> futures::future::BoxFuture<'a, Result<[u8; 64], big_hive::KeyUnavailable>>;
}

/// The most senior local individual that reads `doc`: the one holding the most power over it, the
/// lowest id among equals so every node picks alike. The node's individuals are perfectly
/// connected, so any of them reads the same doc; a read names no realm.
pub async fn senior_reader(hive: &Hive, doc: &DocId) -> Option<IndividualId> {
    readers(hive, doc).await.first().copied()
}

/// Every local individual that reads `doc`, most senior first ([`senior_reader`]).
pub async fn readers(hive: &Hive, doc: &DocId) -> Vec<IndividualId> {
    let Ok(document) = document_id(doc) else {
        return Vec::new();
    };
    let mut readers = hive
        .individuals_with_access(&[document], keyline::power::Power::Read)
        .await
        .remove(0);
    readers
        .sort_by_key(|(who, power)| (std::cmp::Reverse(*power), Identifier::from(*who).to_bytes()));
    readers.into_iter().map(|(who, _)| who).collect()
}

/// Which individual of the hive acts on a document ([module docs](self)).
#[derive(Clone)]
pub struct Acting {
    node: IndividualId,
    realms: std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<dyn DocRealms>>>>,
}

impl std::fmt::Debug for Acting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Acting")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl Acting {
    /// A node whose documents are acted on by its identity individual until its realms are bound
    /// ([`Self::bind`]); then by the realm device of the drawer a document is in.
    pub fn node(individual: IndividualId) -> Self {
        Self {
            node: individual,
            realms: Default::default(),
        }
    }

    /// Bind the node's realms, once, when the drawer service is up. Every clone of this
    /// `Acting` sees them.
    pub fn bind(&self, realms: std::sync::Arc<dyn DocRealms>) {
        let previous = self
            .realms
            .lock()
            .expect("never held across a panic")
            .replace(realms);
        assert!(previous.is_none(), "the node's realms are bound once");
    }

    /// Release the node's realms, which hold the hive: the node does this before it shuts the hive
    /// down, and every clone of this `Acting` acts as the node's individual from then on.
    pub fn unbind(&self) {
        self.realms
            .lock()
            .expect("never held across a panic")
            .take();
    }

    fn bound(&self) -> Option<std::sync::Arc<dyn DocRealms>> {
        self.realms
            .lock()
            .expect("never held across a panic")
            .clone()
    }

    /// The individual a standing, availability or interest question about `doc` is asked as: the most
    /// senior local individual with access (`senior_reader`), never a realm's steward (it signs admin
    /// acts only). Reads no longer ask: a handle is of no individual (one machine per document, and a
    /// read is `Unreadable` when none reads it). A doc the hive does not hold is not denied: it is
    /// asked as [`Self::senior_local`], so an absent doc is "not found" or "not observed" and an
    /// interest in it can open before the doc arrives. `None` only when the hive holds the doc and no
    /// local individual reads it (held for others): the caller answers an access error.
    pub async fn for_doc(&self, hive: &Hive, doc: &DocId) -> Option<IndividualId> {
        let realms = self.bound();
        let is_steward = |who: &IndividualId| {
            realms
                .as_ref()
                .is_some_and(|realms| realms.is_steward(*who))
        };
        if let Some(reader) = readers(hive, doc)
            .await
            .into_iter()
            .find(|who| !is_steward(who))
        {
            return Some(reader);
        }
        let held = match document_id(doc) {
            Ok(document) => hive.doc_head_state(&document).await.is_some(),
            Err(_) => false,
        };
        (!held).then(|| self.senior_local(hive))
    }

    /// The most senior local individual overall, a steward excluded: [`senior_reader`]'s ordering
    /// (lowest id) without the access filter, for an interest in a doc no local individual can read
    /// yet. Not the identity individual, whose network role the realms replace.
    pub fn senior_local(&self, hive: &Hive) -> IndividualId {
        let realms = self.bound();
        hive.individuals()
            .into_iter()
            .filter(|who| {
                !realms
                    .as_ref()
                    .is_some_and(|realms| realms.is_steward(*who))
            })
            .min_by_key(|who| Identifier::from(*who).to_bytes())
            .expect("a node's hive has registered individuals")
    }

    /// The individual a write through `drawer` is made as: this node's realm device there.
    pub async fn for_drawer(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> IndividualId {
        match self.bound() {
            Some(realms) => realms.for_drawer(drawer).await.unwrap_or(self.node),
            None => self.node,
        }
    }

    /// The realm device that may write `doc`, resolved through the drawers that list it like any
    /// write; `None` when no local realm stands at Edit over it (a doc this node can only read). A node whose
    /// realms are not bound writes as its one individual.
    pub async fn for_listed(&self, doc: &DocId) -> Option<IndividualId> {
        match self.bound() {
            Some(realms) => realms.for_listed(doc).await,
            // no realms bound: the node's one individual writes everything
            None => Some(self.node),
        }
    }

    /// The individual that acts on a doc created in `placement`, which no drawer lists yet.
    pub async fn for_placement(&self, placement: &str) -> IndividualId {
        match self.bound() {
            Some(realms) => realms.for_placement(placement).await.unwrap_or(self.node),
            None => self.node,
        }
    }

    /// Sign `message` as `who`, a realm individual of the node.
    pub async fn sign_as(
        &self,
        who: IndividualId,
        message: &[u8],
    ) -> Result<[u8; 64], big_hive::KeyUnavailable> {
        self.bound()
            .expect("realm individuals exist only once the node's realms are bound")
            .sign(who, message)
            .await
    }

    /// The individual that acts for a holder of the access policy (the operator, or an actor).
    /// The same seam as [`Self::for_invocation`]: one individual today.
    pub fn for_holder(&self, _holder: &crate::authority::Holder) -> IndividualId {
        self.node
    }

    /// The individual that acts for a call, from the actor its capability signs as. A node has one
    /// individual today; the realm-proxy resolver maps the signing actor (and the drawer the call
    /// names) to the realm's device individual here, and no caller changes.
    pub fn for_invocation(&self, _signer: &big_cabinet_core::authority::Actor) -> IndividualId {
        self.node
    }

    /// The node's identity individual: the one the network serves (the subduction handshake signer, the
    /// contact card a peer is introduced to) and the authority's node key. It founds no drawer and
    /// holds no doc under realms; it is only the fallback reader of a doc no local individual reads.
    pub fn identity(&self) -> IndividualId {
        self.node
    }
}

/// `changes` in causal order: every change after the ones it depends on. `get_changes_added`
/// answers in the order it walked the history, which is not one; the hive takes a burst in causal
/// order.
pub(crate) fn in_causal_order(changes: Vec<automerge::Change>) -> Vec<automerge::Change> {
    let mut remaining: std::collections::BTreeMap<_, _> = changes
        .into_iter()
        .map(|change| (change.hash(), change))
        .collect();
    let mut ordered = Vec::with_capacity(remaining.len());
    let mut emitted = std::collections::BTreeSet::new();
    while !remaining.is_empty() {
        let ready: Vec<_> = remaining
            .iter()
            .filter(|(_, change)| {
                change
                    .deps()
                    .iter()
                    .all(|dep| emitted.contains(dep) || !remaining.contains_key(dep))
            })
            .map(|(hash, _)| *hash)
            .collect();
        assert!(!ready.is_empty(), "the changes of a document are acyclic");
        for hash in ready {
            emitted.insert(hash);
            ordered.push(
                remaining
                    .remove(&hash)
                    .expect("a ready change is remaining"),
            );
        }
    }
    ordered
}

/// The keyhive identity of a cabinet document. A `DocId` that is not 32 bytes of a valid key is
/// no document of any hive, which a caller that took it from a request answers as an invalid id.
pub fn document_id(doc: &DocId) -> Result<DocumentId, DocsError> {
    let bytes = doc.to_bytes32().map_err(|_| DocsError::InvalidDocId {
        doc_id: doc.clone(),
    })?;
    let identifier = Identifier::from_bytes(bytes).map_err(|_| DocsError::InvalidDocId {
        doc_id: doc.clone(),
    })?;
    Ok(DocumentId::from(identifier))
}

/// The cabinet name of a hive document: the same 32 bytes.
pub fn doc_id(document: DocumentId) -> DocId {
    DocId::new(document.to_bytes())
}

/// A hive for the tests of this crate: the production wiring on an in-memory database, one
/// individual whose seed the test holds in place of a keyring.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use big_hive::BigHive;
    use big_hive::Embedder;
    use big_hive::KeyUnavailable;
    use big_hive::Seed;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use keyhive_core::principal::individual::id::IndividualId;
    use keyhive_sqlite::Kek;
    use sqlite_rs::Database;

    use super::Acting;
    use super::Hive;

    struct Storage {
        db: Database,
        who: IndividualId,
        seed: [u8; 32],
    }

    impl Embedder for Storage {
        type Db = Database;
        type Keks = Kek;
        type Rng = rand08::rngs::OsRng;

        fn db(&self) -> Database {
            self.db.clone()
        }

        fn clock(&self) -> big_automata::kit::Clock {
            Arc::new(web_time::Instant::now)
        }

        fn wall(&self) -> big_hive::WallClock {
            big_hive::WallClock::system()
        }

        fn rng(&self) -> Self::Rng {
            rand08::rngs::OsRng
        }

        fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
            let found = (who == self.who).then(|| Seed::new(self.seed));
            futures::future::ready(found.ok_or(KeyUnavailable)).boxed()
        }

        fn keks(&self, _: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
            futures::future::ready(Ok(Kek::new(1, [7; 32]))).boxed()
        }
    }

    /// One hive serving one individual, opened with the cabinet's actor base.
    pub(crate) struct TestHive {
        pub(crate) hive: Arc<Hive>,
        pub(crate) acting: Acting,
        pub(crate) who: IndividualId,
    }

    impl TestHive {
        pub(crate) async fn open(seed: u8) -> Self {
            Self::open_with_seed([seed; 32]).await
        }

        /// A hive whose individual is the key `seed` makes: a node's is its authority's node key
        /// ([`AuthorityService::node_seed`](crate::authority::AuthorityService::node_seed)).
        pub(crate) async fn open_with_seed(seed: [u8; 32]) -> Self {
            let db = sqlite_rs::test_support::db(&[])
                .expect("an in-memory database")
                .clone();
            for (table, migrations) in BigHive::<Database>::migrations() {
                db.apply_migrations(table, migrations)
                    .await
                    .expect("the hive's schema applies");
            }
            let who = IndividualId::try_from(
                ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key(),
            )
            .expect("a signing key is a valid key");
            let hive = BigHive::open(
                Arc::new(Storage { db, who, seed }),
                big_hive::Config {
                    actor_base: Some(crate::doc::actor_base()),
                    ..big_hive::Config::default()
                },
            )
            .await;
            hive.register_individual(who)
                .await
                .expect("the embedder holds the seed");
            Self {
                hive,
                acting: Acting::node(who),
                who,
            }
        }

        pub(crate) async fn shutdown(self) {
            // the tasks of a stopped service let go of the hive as they end, a moment after the stop
            // returns; a reference that never goes is a leak, and the test runner's timeout says so
            while Arc::strong_count(&self.hive) > 1 {
                tokio::task::yield_now().await;
            }
            self.hive.shutdown().await;
        }

        /// Apply a raw Automerge edit, bypassing the cabinet: built on a copy of the live
        /// document and ingested as an external author's changes. Returns the heads after it.
        pub(crate) async fn sabotage(
            &self,
            doc_id: &big_cabinet_core::DocId,
            edit: impl FnOnce(&mut automerge::Automerge),
        ) -> Vec<automerge::ChangeHash> {
            self.amend(doc_id, edit).await.1
        }

        /// [`sabotage`](Self::sabotage) that also hands back what `edit` answered.
        pub(crate) async fn amend<R>(
            &self,
            doc_id: &big_cabinet_core::DocId,
            edit: impl FnOnce(&mut automerge::Automerge) -> R,
        ) -> (R, Vec<automerge::ChangeHash>) {
            let handle = self
                .hive
                .get_doc(
                    &crate::hive::document_id(doc_id).unwrap(),
                    big_hive::OpenOptions::default(),
                )
                .await
                .unwrap();
            let mut fork = handle.read(|doc| doc.fork()).await.unwrap();
            let before = fork.clone();
            let answer = edit(&mut fork);
            let mut heads = handle
                .ingest(
                    self.who,
                    super::in_causal_order(before.get_changes_added(&fork)),
                )
                .await
                .unwrap()
                .heads;
            heads.sort();
            let mut live = handle.read(|doc| doc.get_heads()).await.unwrap();
            live.sort();
            assert_eq!(
                live, heads,
                "the ingested changes are the live document's heads"
            );
            (answer, heads)
        }
    }
}

#[cfg(test)]
mod tests {
    use automerge::ReadDoc;
    use automerge::transaction::Transactable;

    use super::test_support::TestHive;

    /// The fixture's raw edits reach the hive's live document: its heads are the ingest's, and
    /// the value is there to read.
    #[tokio::test]
    async fn an_amendment_lands_in_the_live_document() {
        let hive = TestHive::open(3).await;
        let mut content = automerge::Automerge::new();
        let mut tx = content.transaction();
        tx.put(automerge::ROOT, "a", 1).unwrap();
        tx.commit();
        let doc = super::doc_id(
            hive.hive
                .create_doc(
                    hive.who,
                    big_hive::NewDoc {
                        content: Some(content),
                        ..big_hive::NewDoc::default()
                    },
                )
                .await
                .unwrap(),
        );
        let (_, heads) = hive
            .amend(&doc, |doc| {
                let mut tx = doc.transaction();
                tx.put(automerge::ROOT, "b", 2).unwrap();
                tx.commit();
            })
            .await;
        let handle = hive
            .hive
            .get_doc(
                &super::document_id(&doc).unwrap(),
                big_hive::OpenOptions::default(),
            )
            .await
            .unwrap();
        let (live, has_b) = handle
            .read(|doc| {
                (
                    doc.get_heads(),
                    doc.get(automerge::ROOT, "b").unwrap().is_some(),
                )
            })
            .await
            .unwrap();
        assert!(has_b);
        assert_eq!(live, heads);
        handle
            .read_at(heads, |tx| {
                assert!(tx.get(automerge::ROOT, "b").unwrap().is_some())
            })
            .await
            .unwrap();
        drop(handle);
        hive.shutdown().await;
    }
}
