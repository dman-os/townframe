//! The production [`Directory`]: how a hive names its documents.
//!
//! # Names of a document, and of its views
//!
//! - **The keyhive document id** ([`DocumentId`]) is the document's name to the world: callers hold
//!   it, peers agree on it, and keyhive keys its membership and key epoch by it.
//! - **The sedimentree id** is the same 32 bytes. Two hives must agree on a tree's name without
//!   exchanging a registry, so it cannot be local, and nothing else is shared by both.
//! - **The [`DocId`]** (a `u64`) is this hive's small name for the machines inside it, and it names
//!   a *view*: a keyhive document as one of our individuals acts on it. A document that several
//!   individuals of the hive hold is several views, with a Document machine each (an individual
//!   decrypts with its own keys, writes under its own signature and actor, and is readable by its
//!   own standing). Ids are assigned in order of registration and persisted (`hive_document`), so
//!   a restart names every view as before; another hive has other numbers, and nothing outside
//!   the database carries one.
//!
//! The part store's names are derived from the keyhive id, not stored, and are shared by every
//! view of the document: its own object is [`object_key`] (the object the keyhive driver
//! publishes group-part membership of, whose payload the sedimentree store writes as the tree's
//! heads: the same bytes as the tree's id, so the store needs no registry to name it), and its
//! frontier object is the same bytes under a prefix. The frontier is local: it is a member of the
//! frontier scope's parts only (`executor::frontier_part`).
//!
//! # Registering
//!
//! A view is registered when the hive first has reason to hold it: an individual founding a
//! document, an individual taking a handle on one the hive holds, and (when sync exists) the
//! first tree a peer sends for one, which is a view of the individual the node serves as.
//! [`DocDirectory::register`] persists the row and only then makes the name visible to the
//! machines (persist-then-apply), and is idempotent, so two racing registrations of one view
//! agree.
//!
//! A founding is registered differently, because it must not leave a name behind that no document
//! stands behind. [`DocDirectory::reserve`] allocates the [`DocId`] in memory and makes the name
//! visible to the machines at once, but writes no row: the keyhive driver writes the row, under the
//! id it was told, inside the founding's own transaction. The reservation then ends in
//! [`DocDirectory::settle`] if that transaction committed, or [`DocDirectory::release`] if it did
//! not. The law is that a row in `hive_document` is one a founding committed or a peer sent, and
//! [`DocDirectory::documents`] (so `doc_ids`) never lists a reserved name before its commit.
//!
//! Ids come from one in-memory counter, started above the largest stored id when the hive opens, so
//! the two paths cannot hand out one id twice, and a released id is not handed out again.
//!
//! The [`Directory`] trait is synchronous, so the registry is held in memory beside the table: one
//! `u64`, 32 bytes of keyhive id and 32 of individual per view, loaded once when the hive opens.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::RwLock;

use big_automata::ObjKey;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;

use crate::coordinator::DocId;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::DocNames;

/// The part-store object of a keyhive document: the object whose group-part membership the keyhive
/// driver maintains from the document's readers, and whose payload is the tree's sedimentree heads.
pub(crate) fn object_key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&doc.to_bytes())
}

const FRONTIER_PREFIX: &[u8] = b"frontier/";

pub(crate) fn frontier_key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&[FRONTIER_PREFIX, &doc.to_bytes()].concat())
}

/// Every name of a view, which are all functions of its keyhive document and individual: the
/// hive's own number for it ([`DocDirectory`]) is not one of them, so a view that is not
/// registered has names.
pub(crate) fn names_of(keyhive: DocumentId, individual: IndividualId) -> DocNames {
    DocNames {
        individual,
        tree: SedimentreeId::new(keyhive.to_bytes()),
        keyhive,
        frontier: frontier_key(keyhive),
        object: object_key(keyhive),
    }
}

struct Index {
    views: BTreeMap<DocId, (DocumentId, IndividualId)>,
    docs: BTreeMap<DocumentId, BTreeMap<IndividualId, DocId>>,
    /// Each individual's views, so a node that serves it is told of its own and no scan finds them.
    of: BTreeMap<IndividualId, BTreeSet<DocId>>,
    /// The next id to hand out: above every stored id and every id handed out since.
    next: DocId,
    /// The names reserved for a founding that has not committed (see the module docs).
    reserved: BTreeSet<DocId>,
    /// The documents a caller's pull is asking a peer for, with how many pulls are asking: told
    /// to the storage policy by [`DocDirectory::document_of`] and nothing else (see
    /// [`DocDirectory::lend`]).
    asking: BTreeMap<DocumentId, usize>,
}

impl Index {
    fn allocate(&mut self) -> DocId {
        let doc = self.next;
        self.next += 1;
        doc
    }

    fn insert(&mut self, doc: DocId, keyhive: DocumentId, individual: IndividualId) {
        self.views.insert(doc, (keyhive, individual));
        self.docs
            .entry(keyhive)
            .or_default()
            .insert(individual, doc);
        self.of.entry(individual).or_default().insert(doc);
    }

    /// Whether the storage policy may tell `keyhive` as a document: it has a view (reserved or
    /// not) or a pull is asking a peer for it.
    fn known(&self, keyhive: DocumentId) -> bool {
        self.docs.contains_key(&keyhive) || self.asking.contains_key(&keyhive)
    }
}

/// A document on loan to the storage policy for one caller's pull ([`DocDirectory::lend`]).
pub(crate) struct Asking {
    index: Arc<RwLock<Index>>,
    keyhive: DocumentId,
}

impl Drop for Asking {
    fn drop(&mut self) {
        let mut index = self.index.write().expect("never held across a panic");
        let count = index
            .asking
            .get_mut(&self.keyhive)
            .expect("a loan is counted until it ends");
        *count -= 1;
        if *count == 0 {
            index.asking.remove(&self.keyhive);
        }
    }
}

/// The hive's registry of views. Clones share it.
pub(crate) struct DocDirectory<D> {
    db: D,
    /// Read by every machine and node that names a document (translator, executor, catalog,
    /// policies, nodes: the `Directory` trait they all take is synchronous and `&self`) and
    /// written when a view is registered, so it is shared by many loops and a reader-writer
    /// lock fits. No guard is held across an await: the row is made durable first
    /// ([`register`](Self::register)) and the name becomes visible after. (The old runtime had no
    /// such registry: it named a document by its `DocumentId` everywhere.)
    index: Arc<RwLock<Index>>,
}

impl<D: Clone> Clone for DocDirectory<D> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            index: Arc::clone(&self.index),
        }
    }
}

impl<D: SqliteDb> DocDirectory<D> {
    /// The registry as the database holds it.
    pub(crate) async fn load(db: D) -> Self {
        let tx = db.begin_read().await.expect("a read begins");
        let rows = queries::documents(&tx).await.expect("the documents read");
        D::end_read(tx).await.expect("a read ends");
        let mut index = Index {
            views: BTreeMap::new(),
            docs: BTreeMap::new(),
            of: BTreeMap::new(),
            next: 1,
            reserved: BTreeSet::new(),
            asking: BTreeMap::new(),
        };
        for row in rows {
            let doc = DocId::try_from(row.doc_id).expect("a stored doc id is positive");
            index.insert(
                doc,
                document_id(&row.keyhive_doc),
                individual_id(&row.individual_id),
            );
            index.next = index.next.max(doc + 1);
        }
        Self {
            db,
            index: Arc::new(RwLock::new(index)),
        }
    }

    /// The hive's name for `keyhive` as `individual`, registering the view if it has none. The
    /// row is durable before the name is visible. Sync registers a peer's document here when its
    /// tree arrives, and a handle on a document the hive holds registers its individual's view.
    pub(crate) async fn register(&self, keyhive: DocumentId, individual: IndividualId) -> DocId {
        if let Some(doc) = self.lookup(keyhive, individual) {
            return doc;
        }
        let offered = self
            .index
            .write()
            .expect("never held across a panic")
            .allocate();
        let (document, who) = (
            keyhive.to_bytes().to_vec(),
            Identifier::from(individual).to_bytes().to_vec(),
        );
        // a racing registration of the same view may have written its row first: the row answers
        // with that id, and the one offered here goes unused
        let doc = self
            .db
            .write(|tx| {
                Box::pin(async move {
                    queries::register_document(
                        tx,
                        i64::try_from(offered).expect("an id fits a rowid"),
                        document,
                        who,
                    )
                    .await
                })
            })
            .await
            .map(|doc| DocId::try_from(doc).expect("a rowid is positive"))
            .expect("the document registers");
        self.index
            .write()
            .expect("never held across a panic")
            .insert(doc, keyhive, individual);
        doc
    }

    /// The name a founding of `keyhive` by `individual` will have, visible to the machines from
    /// now on, with no row written: the keyhive driver writes it in the founding's transaction.
    /// The caller must end the reservation with [`settle`](Self::settle) or
    /// [`release`](Self::release).
    ///
    /// `None` if the hive holds `keyhive` in a view already: the founding under this identity
    /// committed (a restart loads its row, so this holds across one), which is what makes
    /// founding under a reserved identity idempotent. A founding of the same identity still in
    /// flight is a programming error and panics: a reservation founds one document at a time.
    pub(crate) fn reserve(&self, keyhive: DocumentId, individual: IndividualId) -> Option<DocId> {
        let mut index = self.index.write().expect("never held across a panic");
        if let Some(views) = index.docs.get(&keyhive) {
            assert!(
                views.values().all(|doc| !index.reserved.contains(doc)),
                "a reservation founds one document at a time"
            );
            return None;
        }
        let doc = index.allocate();
        index.insert(doc, keyhive, individual);
        index.reserved.insert(doc);
        Some(doc)
    }

    /// Let the storage policy know `keyhive` while a caller's pull asks a peer for it, without
    /// registering it: the node's policy tells a tree by the documents the directory holds
    /// ([`Directory::document_of`]), so a pull of one it does not know is refused as no access,
    /// yet a pull that is refused must leave no row (a refused ask of a stranger registers
    /// nothing, whether or not the document exists). Only `document_of` sees the loan: the name,
    /// the views and [`lookup`](Self::lookup) do not, so nothing that needs a [`DocId`] (a
    /// publish, a payload, a handle) finds it. The loan ends when the guard drops; the caller
    /// [registers](Self::register) the document once the pull stored it.
    pub(crate) fn lend(&self, keyhive: DocumentId) -> Asking {
        *self
            .index
            .write()
            .expect("never held across a panic")
            .asking
            .entry(keyhive)
            .or_default() += 1;
        Asking {
            index: Arc::clone(&self.index),
            keyhive,
        }
    }

    /// The founding that reserved `doc` committed: its name is the document's from now on.
    pub(crate) fn settle(&self, doc: DocId) {
        assert!(
            self.index
                .write()
                .expect("never held across a panic")
                .reserved
                .remove(&doc),
            "a settled name was reserved"
        );
    }

    /// The founding that reserved `doc` did not commit, so no row stands behind the name.
    pub(crate) fn release(&self, doc: DocId) {
        let mut index = self.index.write().expect("never held across a panic");
        assert!(index.reserved.remove(&doc), "a released name was reserved");
        let (keyhive, individual) = index.views.remove(&doc).expect("a reserved name is held");
        index.docs.remove(&keyhive);
        index
            .of
            .get_mut(&individual)
            .expect("a held name is its individual's")
            .remove(&doc);
    }

    /// The hive's name for `keyhive` as `individual`, if it has registered that view.
    pub(crate) fn lookup(&self, keyhive: DocumentId, individual: IndividualId) -> Option<DocId> {
        self.index
            .read()
            .expect("never held across a panic")
            .docs
            .get(&keyhive)?
            .get(&individual)
            .copied()
    }

    /// Whether the hive holds `keyhive` in any view, a founding that has not committed aside.
    pub(crate) fn holds(&self, keyhive: DocumentId) -> bool {
        let index = self.index.read().expect("never held across a panic");
        index
            .docs
            .get(&keyhive)
            .is_some_and(|views| views.values().any(|doc| !index.reserved.contains(doc)))
    }

    /// Any registered view of `keyhive`, for what the views share (the tree and the frontier).
    pub(crate) fn any_view(&self, keyhive: DocumentId) -> Option<DocId> {
        self.index
            .read()
            .expect("never held across a panic")
            .docs
            .get(&keyhive)?
            .values()
            .next()
            .copied()
    }

    /// The views registered of `individual`.
    pub(crate) fn views_of_individual(&self, individual: IndividualId) -> Vec<DocId> {
        self.index
            .read()
            .expect("never held across a panic")
            .of
            .get(&individual)
            .map(|views| views.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Every registered document, except those whose founding has not committed.
    pub(crate) fn documents(&self) -> Vec<DocumentId> {
        let index = self.index.read().expect("never held across a panic");
        index
            .docs
            .iter()
            .filter(|(_, views)| views.values().any(|doc| !index.reserved.contains(doc)))
            .map(|(keyhive, _)| *keyhive)
            .collect()
    }

    /// The keyhive document and the individual the view `doc` is of, if it is registered.
    pub(crate) fn view_of(&self, doc: DocId) -> Option<(DocumentId, IndividualId)> {
        self.index
            .read()
            .expect("never held across a panic")
            .views
            .get(&doc)
            .copied()
    }
}

fn document_id(bytes: &[u8]) -> DocumentId {
    let bytes: [u8; 32] = bytes.try_into().expect("a stored id is 32 bytes");
    DocumentId::from(Identifier::from_bytes(bytes).expect("a stored id is a valid key"))
}

fn individual_id(bytes: &[u8]) -> IndividualId {
    let bytes: [u8; 32] = bytes.try_into().expect("a stored id is 32 bytes");
    IndividualId::from(Identifier::from_bytes(bytes).expect("a stored id is a valid key"))
}

impl<D: SqliteDb> Directory for DocDirectory<D> {
    /// Panics for a view that is not registered: every machine learns of a view through the
    /// directory, so one it asks about was registered.
    fn names(&self, doc: DocId) -> DocNames {
        let (keyhive, individual) = self
            .view_of(doc)
            .unwrap_or_else(|| panic!("document {doc} is not registered"));
        names_of(keyhive, individual)
    }

    fn document_of(&self, tree: SedimentreeId) -> Option<DocumentId> {
        // a tree id comes off the wire, so one that is not a key names no document
        let keyhive = DocumentId::from(Identifier::from_bytes(*tree.as_bytes()).ok()?);
        // A founding in flight counts (unlike for `holds`): its transaction writes the document's
        // first commits and fragments, and the tree's author check must find the document it
        // judges the fragments' authors against, or they are stored as not covering.
        self.index
            .read()
            .expect("never held across a panic")
            .known(keyhive)
            .then_some(keyhive)
    }

    fn views_of(&self, tree: SedimentreeId) -> Vec<DocId> {
        let Ok(keyhive) = Identifier::from_bytes(*tree.as_bytes()) else {
            return Vec::new();
        };
        self.index
            .read()
            .expect("never held across a panic")
            .docs
            .get(&DocumentId::from(keyhive))
            .map(|views| views.values().copied().collect())
            .unwrap_or_default()
    }
}

/// The documents a node's sync backend knows by the object a peer names, as the node's individual
/// sees them: a document a peer sends is a view of the individual the node serves as.
pub(crate) struct NodeDocs<D> {
    pub(crate) directory: DocDirectory<D>,
    pub(crate) individual: IndividualId,
}

impl<D: SqliteDb> crate::sync::Documents for NodeDocs<D> {
    /// The names of the document a tree object belongs to, told from the key alone: a peer's
    /// notification names a document before we have registered it, and what we do with the
    /// notification (hold it, or want it) is decided by keyhive's membership, not by the
    /// registry. A key that is not a document's id names none. (A frontier object, whose key has
    /// a prefix, is never in a part, so it never reaches here.)
    fn by_object(&self, object: &ObjKey) -> Option<DocNames> {
        let keyhive = Identifier::from_bytes(object.as_bytes().try_into().ok()?).ok()?;
        Some(names_of(DocumentId::from(keyhive), self.individual))
    }

    async fn register(&self, names: &DocNames) {
        self.directory
            .register(names.keyhive, names.individual)
            .await;
    }

    type Lent = Asking;

    fn lend(&self, names: &DocNames) -> Asking {
        self.directory.lend(names.keyhive)
    }

    async fn entitlement(
        &self,
        names: &DocNames,
        who: &big_automata::PeerKey,
    ) -> crate::sync::Entitlement {
        use crate::sync::Entitlement;
        let keyline = keyline_sqlite::SqliteKeyline::<(), D>::new(self.directory.db.clone());
        let subject: Identifier = names.keyhive.into();
        // a peer key is a handshake-verified key
        let who =
            Identifier::from_bytes(who.as_bytes().try_into().expect("a peer key is 32 bytes"))
                .expect("a peer key is a valid key");
        let power = keyline
            .effective_powers(&[(who, subject)])
            .await
            .expect("Keyline answers an effective power")
            .remove(0);
        if crate::sync::serves(power) {
            return Entitlement::Entitled;
        }
        // no standing now: a revocation we processed if a delegation to it ever reached us, or a
        // grant that has not
        let delegated = !Keyline::<future_form::Sendable>::delegations_to(&keyline, subject, who)
            .await
            .expect("Keyline answers the delegations to an audience")
            .value
            .is_empty();
        if delegated {
            Entitlement::Revoked
        } else {
            Entitlement::Unknown
        }
    }

    async fn local_state(
        &self,
        names: &DocNames,
        provider: &big_automata::PeerKey,
        us: &big_automata::PeerKey,
    ) -> String {
        let keyline = keyline_sqlite::SqliteKeyline::<(), D>::new(self.directory.db.clone());
        let subject: Identifier = names.keyhive.into();
        let mut state = Vec::new();
        for (label, who) in [("provider", provider), ("us", us)] {
            // a peer key is a handshake-verified key
            let who =
                Identifier::from_bytes(who.as_bytes().try_into().expect("a peer key is 32 bytes"))
                    .expect("a peer key is a valid key");
            let power = keyline
                .effective_powers(&[(who, subject)])
                .await
                .expect("Keyline answers an effective power")
                .remove(0);
            let delegations =
                Keyline::<future_form::Sendable>::delegations_to(&keyline, subject, who)
                    .await
                    .expect("Keyline answers the delegations to an audience")
                    .value
                    .len();
            state.push(format!(
                "{label}: power {power:?}, {delegations} delegation(s) ever received"
            ));
        }
        state.join("; ")
    }
}
