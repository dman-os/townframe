//! The production [`Directory`]: how a hive names its documents.
//!
//! # Names of a document
//!
//! - **The keyhive document id** ([`DocumentId`]) is the document's name to the world: callers hold
//!   it, peers agree on it, and keyhive keys its membership and key epoch by it.
//! - **The sedimentree id** is the same 32 bytes. Two hives must agree on a tree's name without
//!   exchanging a registry, so it cannot be local, and nothing else is shared by both.
//! - **The [`DocId`]** (a `u64`) is this hive's small name for the machines inside it, and it names
//!   a *document*: one Document machine per keyhive document, however many of our individuals
//!   stand over it. Which individuals do is not recorded here but asked of Keyline when it
//!   matters (a read is authorized when some registered individual reads, a write names the
//!   individual that wrote it). Ids are assigned in order of registration and persisted
//!   (`hive_document`), so a restart names every document as before; another hive has other
//!   numbers, and nothing outside the database carries one.
//!
//! The part store's names are derived from the keyhive id, not stored: its own object is
//! [`object_key`] (the object the keyhive driver publishes group-part membership of, whose payload
//! the sedimentree store writes as the tree's heads: the same bytes as the tree's id, so the store
//! needs no registry to name it), and its frontier object is the same bytes in the local-only heads
//! namespace ([`heads::key`](crate::heads::key)). The frontier is local: it is a member of the
//! frontier scope's parts only (`executor::frontier_part`).
//!
//! # Registering
//!
//! A document is registered when the hive first has reason to hold it: an individual founding it
//! and the first tree a peer sends for it. [`DocDirectory::register`] persists the row and only
//! then makes the name visible to the machines (persist-then-apply), and is idempotent, so two
//! racing registrations of one document agree.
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
//! `u64` and 32 bytes of keyhive id per document, loaded once when the hive opens.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::RwLock;

use big_automata_rpc_core::ObjKey;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;

use crate::coordinator::DocId;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::DocNames;

use super::ActorBase;

/// The part-store object of a keyhive document: the object whose group-part membership the keyhive
/// driver maintains from the document's readers, and whose payload is the tree's sedimentree heads.
pub(crate) fn object_key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&doc.to_bytes())
}

/// Every name of a document, which are all functions of its keyhive document: the hive's own
/// number for it ([`DocDirectory`]) is not one of them, so a document that is not registered has
/// names.
pub(crate) fn names_of(keyhive: DocumentId) -> DocNames {
    DocNames {
        tree: SedimentreeId::new(keyhive.to_bytes()),
        keyhive,
        frontier: crate::heads::key(keyhive),
        object: object_key(keyhive),
    }
}

/// The Hub's config a hive opens with, its actor base the embedder's (when it named one): the base
/// is asked for an actor id per document and individual, and the directory is what resolves the
/// document to the keyhive the base is asked about.
pub(super) fn hub_config<D: SqliteDb>(
    mut hub_config: crate::hub::driver::Config,
    actor_base: Option<ActorBase>,
    directory: &DocDirectory<D>,
) -> crate::hub::driver::Config {
    if let Some(ActorBase(base)) = actor_base {
        assert!(
            hub_config.hub.actor_base.is_none(),
            "the hive's actor base is the facade's: the Hub's is set from it"
        );
        let directory = directory.clone();
        hub_config.hub.actor_base = Some(crate::hub::ActorBase::new(move |doc, by| {
            let keyhive = directory
                .keyhive_of(doc)
                .expect("a document the Hub starts is registered");
            base(by, keyhive)
        }));
    }
    hub_config
}

struct Index {
    by_id: BTreeMap<DocId, DocumentId>,
    ids: BTreeMap<DocumentId, DocId>,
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

    fn insert(&mut self, doc: DocId, keyhive: DocumentId) {
        self.by_id.insert(doc, keyhive);
        self.ids.insert(keyhive, doc);
    }

    /// Whether the storage policy may tell `keyhive` as a document: it is registered (reserved or
    /// not) or a pull is asking a peer for it.
    fn known(&self, keyhive: DocumentId) -> bool {
        self.ids.contains_key(&keyhive) || self.asking.contains_key(&keyhive)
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

/// The hive's registry of documents. Clones share it.
pub(crate) struct DocDirectory<D> {
    db: D,
    /// Read by every machine and node that names a document (translator, executor, catalog,
    /// policies, nodes: the `Directory` trait they all take is synchronous and `&self`) and
    /// written when a document is registered, so it is shared by many loops and a reader-writer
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
            by_id: BTreeMap::new(),
            ids: BTreeMap::new(),
            next: 1,
            reserved: BTreeSet::new(),
            asking: BTreeMap::new(),
        };
        for row in rows {
            let doc = DocId::try_from(row.doc_id).expect("a stored doc id is positive");
            index.insert(doc, document_id(&row.keyhive_doc));
            index.next = index.next.max(doc + 1);
        }
        Self {
            db,
            index: Arc::new(RwLock::new(index)),
        }
    }

    /// The hive's name for `keyhive`, registering it if it has none. The row is durable before
    /// the name is visible. Sync registers a peer's document here when its tree arrives.
    pub(crate) async fn register(&self, keyhive: DocumentId) -> DocId {
        let offered = {
            let mut index = self.index.write().expect("never held across a panic");
            if let Some(doc) = index.ids.get(&keyhive) {
                return *doc;
            }
            index.allocate()
        };
        let document = keyhive.to_bytes().to_vec();
        // a racing registration of the same document may have written its row first: the row
        // answers with that id, and the one offered here goes unused
        let doc = self
            .db
            .write(|tx| {
                Box::pin(async move {
                    queries::register_document(
                        tx,
                        i64::try_from(offered).expect("an id fits a rowid"),
                        document,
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
            .insert(doc, keyhive);
        doc
    }

    /// The name a founding of `keyhive` will have, visible to the machines from now on, with no
    /// row written: the keyhive driver writes it in the founding's transaction. The caller must
    /// end the reservation with [`settle`](Self::settle) or [`release`](Self::release).
    ///
    /// `None` if the hive holds `keyhive` already: the founding under this identity committed (a
    /// restart loads its row, so this holds across one), which is what makes founding under a
    /// reserved identity idempotent. A founding of the same identity still in flight is a
    /// programming error and panics: a reservation founds one document at a time.
    pub(crate) fn reserve(&self, keyhive: DocumentId) -> Option<DocId> {
        let mut index = self.index.write().expect("never held across a panic");
        if let Some(doc) = index.ids.get(&keyhive) {
            assert!(
                !index.reserved.contains(doc),
                "a reservation founds one document at a time"
            );
            return None;
        }
        let doc = index.allocate();
        index.insert(doc, keyhive);
        index.reserved.insert(doc);
        Some(doc)
    }

    /// Let the storage policy know `keyhive` while a caller's pull asks a peer for it, without
    /// registering it: the node's policy tells a tree by the documents the directory holds
    /// ([`Directory::document_of`]), so a pull of one it does not know is refused as no access,
    /// yet a pull that is refused must leave no row (a refused ask of a stranger registers
    /// nothing, whether or not the document exists). Only `document_of` sees the loan: the name
    /// and [`lookup`](Self::lookup) do not, so nothing that needs a [`DocId`] (a publish, a
    /// payload, a handle) finds it. The loan ends when the guard drops; the caller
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
        let keyhive = index.by_id.remove(&doc).expect("a reserved name is held");
        index.ids.remove(&keyhive);
    }

    /// The hive's name for `keyhive`, if it holds it: registered, a founding that has not
    /// committed aside.
    pub(crate) fn lookup(&self, keyhive: DocumentId) -> Option<DocId> {
        let index = self.index.read().expect("never held across a panic");
        index
            .ids
            .get(&keyhive)
            .copied()
            .filter(|doc| !index.reserved.contains(doc))
    }

    /// Every registered document, except those whose founding has not committed.
    pub(crate) fn documents(&self) -> Vec<DocumentId> {
        let index = self.index.read().expect("never held across a panic");
        index
            .ids
            .iter()
            .filter(|(_, doc)| !index.reserved.contains(doc))
            .map(|(keyhive, _)| *keyhive)
            .collect()
    }

    /// The hive's name for every registered document, a founding that has not committed aside.
    pub(crate) fn lookups(&self) -> Vec<DocId> {
        let index = self.index.read().expect("never held across a panic");
        index
            .by_id
            .keys()
            .copied()
            .filter(|doc| !index.reserved.contains(doc))
            .collect()
    }

    /// The registered documents `who` stands over, by any live route. A read of the certificates
    /// that reach `who`, whatever the number of documents held.
    pub(crate) async fn standing_of(
        &self,
        keyline: &SqliteKeyline<(), D>,
        who: IndividualId,
    ) -> Vec<DocId> {
        Keyline::<Sendable>::positive_reach_of(keyline, who.into())
            .await
            .expect("the Keyline reads")
            .value
            .into_iter()
            .filter_map(|subject| self.lookup(subject.into()))
            .collect()
    }

    /// The keyhive document `doc` names, if it is registered (a reserved name included).
    pub(crate) fn keyhive_of(&self, doc: DocId) -> Option<DocumentId> {
        self.index
            .read()
            .expect("never held across a panic")
            .by_id
            .get(&doc)
            .copied()
    }
}

fn document_id(bytes: &[u8]) -> DocumentId {
    let bytes: [u8; 32] = bytes.try_into().expect("a stored id is 32 bytes");
    DocumentId::from(Identifier::from_bytes(bytes).expect("a stored id is a valid key"))
}

impl<D: SqliteDb> Directory for DocDirectory<D> {
    /// Panics for a document that is not registered: every machine learns of a document through
    /// the directory, so one it asks about was registered.
    fn names(&self, doc: DocId) -> DocNames {
        let keyhive = self
            .keyhive_of(doc)
            .unwrap_or_else(|| panic!("document {doc} is not registered"));
        names_of(keyhive)
    }

    fn document_of(&self, tree: SedimentreeId) -> Option<DocumentId> {
        // a tree id comes off the wire, so one that is not a key names no document
        let keyhive = DocumentId::from(Identifier::from_bytes(*tree.as_bytes()).ok()?);
        // A founding in flight counts (unlike for `lookup`): its transaction writes the document's
        // first commits and fragments, and the tree's author check must find the document it
        // judges the fragments' authors against, or they are stored as not covering.
        self.index
            .read()
            .expect("never held across a panic")
            .known(keyhive)
            .then_some(keyhive)
    }

    fn doc_of(&self, tree: SedimentreeId) -> Option<DocId> {
        let keyhive = Identifier::from_bytes(*tree.as_bytes()).ok()?;
        self.index
            .read()
            .expect("never held across a panic")
            .ids
            .get(&DocumentId::from(keyhive))
            .copied()
    }
}

/// The documents a node's sync backend knows by the object a peer names.
pub(crate) struct NodeDocs<D> {
    pub(crate) directory: DocDirectory<D>,
}

impl<D: SqliteDb> crate::sync::Documents for NodeDocs<D> {
    /// The names of the document a tree object belongs to, told from the key alone: a peer's
    /// notification names a document before we have registered it, and what we do with the
    /// notification (hold it, or want it) is decided by keyhive's membership, not by the
    /// registry. A key that is not a document's id names none. (A frontier object, whose key has
    /// a prefix, is never in a part, so it never reaches here.)
    fn by_object(&self, object: &ObjKey) -> Option<DocNames> {
        let keyhive = Identifier::from_bytes(object.as_bytes().try_into().ok()?).ok()?;
        Some(names_of(DocumentId::from(keyhive)))
    }

    async fn register(&self, names: &DocNames) {
        self.directory.register(names.keyhive).await;
    }

    type Lent = Asking;

    fn lend(&self, names: &DocNames) -> Asking {
        self.directory.lend(names.keyhive)
    }

    async fn entitlement(
        &self,
        names: &DocNames,
        who: &big_automata_rpc_core::PeerKey,
    ) -> crate::sync::Entitlement {
        use crate::sync::Entitlement;
        let subject: Identifier = names.keyhive.into();
        let (power, delegations) =
            keyline_sqlite::standing_of(&self.directory.db, subject, &[identifier_of(who)])
                .await
                .expect("Keyline answers the standing of an audience")
                .remove(0);
        if crate::sync::serves(power) {
            Entitlement::Entitled
        } else if delegations > 0 {
            // no standing now, and a delegation to it reached us: a revocation we processed
            Entitlement::Revoked
        } else {
            // a grant that has not
            Entitlement::Unknown
        }
    }

    async fn local_state(
        &self,
        names: &DocNames,
        provider: &big_automata_rpc_core::PeerKey,
        us: &big_automata_rpc_core::PeerKey,
    ) -> String {
        let subject: Identifier = names.keyhive.into();
        let standing = keyline_sqlite::standing_of(
            &self.directory.db,
            subject,
            &[identifier_of(provider), identifier_of(us)],
        )
        .await
        .expect("Keyline answers the standing of an audience");
        ["provider", "us"]
            .iter()
            .zip(standing)
            .map(|(label, (power, delegations))| {
                format!("{label}: power {power:?}, {delegations} delegation(s) ever received")
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

/// A peer key is a handshake-verified key, which is an identifier.
fn identifier_of(peer: &big_automata_rpc_core::PeerKey) -> Identifier {
    Identifier::from_bytes(peer.as_bytes().try_into().expect("a peer key is 32 bytes"))
        .expect("a peer key is a valid key")
}
