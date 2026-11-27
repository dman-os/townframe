//! The production [`Directory`]: how a hive names its documents.
//!
//! # Three names for one document
//!
//! - **The keyhive document id** ([`DocumentId`]) is the document's name to the world: callers hold
//!   it, peers agree on it, and keyhive keys its membership and key epoch by it.
//! - **The sedimentree id** is the same 32 bytes. Two hives must agree on a tree's name without
//!   exchanging a registry, so it cannot be local, and nothing else is shared by both.
//! - **The [`DocId`]** (a `u64`) is this hive's small name for the machines inside it. It is
//!   assigned in order of registration and persisted (`hive_document`), so a restart names every
//!   document as before; another hive has other numbers, and nothing outside the database
//!   carries one.
//!
//! The part store's names are derived from the keyhive id, not stored: the document's own object
//! is [`object_key`] (the object the keyhive driver publishes group-part membership of, which
//! must be the one the executor joins a frontier to), and its frontier object is the same bytes
//! under a prefix.
//!
//! # Registering
//!
//! A document is registered when the hive first has reason to hold it: founding one, and (when
//! sync exists) the first tree a peer sends for one. [`DocDirectory::register`] persists the
//! row and only then makes the name visible to the machines (persist-then-apply), and is
//! idempotent, so two racing registrations of one document agree.
//!
//! The [`Directory`] trait is synchronous, so the registry is held in memory beside the table: one
//! `u64` and 32 bytes of keyhive id per document, loaded once when the hive opens.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::RwLock;

use big_automata::ObjKey;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;

use crate::coordinator::DocId;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::DocNames;

/// The part-store object of a keyhive document: the object whose group-part membership the keyhive
/// driver maintains from the document's readers, and that a frontier is published in the parts of.
pub(crate) fn object_key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&doc.to_bytes())
}

fn frontier_key(doc: DocumentId) -> ObjKey {
    ObjKey::new(&[b"frontier/".as_slice(), &doc.to_bytes()].concat())
}

#[derive(Default)]
struct Index {
    keyhive: BTreeMap<DocId, DocumentId>,
    docs: BTreeMap<DocumentId, DocId>,
}

/// The hive's registry of documents. Clones share it.
pub(crate) struct DocDirectory<D> {
    db: D,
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
        let mut index = Index::default();
        for row in rows {
            let doc = DocId::try_from(row.doc_id).expect("a stored doc id is positive");
            let keyhive = document_id(&row.keyhive_doc);
            index.keyhive.insert(doc, keyhive);
            index.docs.insert(keyhive, doc);
        }
        Self {
            db,
            index: Arc::new(RwLock::new(index)),
        }
    }

    /// The hive's name for `keyhive`, registering the document if it has none. The row is durable
    /// before the name is visible.
    pub(crate) async fn register(&self, keyhive: DocumentId) -> DocId {
        if let Some(doc) = self.lookup(keyhive) {
            return doc;
        }
        let bytes = keyhive.to_bytes().to_vec();
        let doc = self
            .db
            .write(|tx| Box::pin(async move { queries::register_document(tx, bytes).await }))
            .await
            .map(|doc| DocId::try_from(doc).expect("a rowid is positive"))
            .expect("the document registers");
        let mut index = self.index.write().expect("never held across a panic");
        index.keyhive.insert(doc, keyhive);
        index.docs.insert(keyhive, doc);
        doc
    }

    /// The hive's name for `keyhive`, if it has registered it.
    pub(crate) fn lookup(&self, keyhive: DocumentId) -> Option<DocId> {
        self.index
            .read()
            .expect("never held across a panic")
            .docs
            .get(&keyhive)
            .copied()
    }

    /// Every registered document.
    pub(crate) fn documents(&self) -> Vec<DocumentId> {
        self.index
            .read()
            .expect("never held across a panic")
            .docs
            .keys()
            .copied()
            .collect()
    }

    /// The keyhive document `doc` is, if it is registered.
    pub(crate) fn keyhive_of(&self, doc: DocId) -> Option<DocumentId> {
        self.index
            .read()
            .expect("never held across a panic")
            .keyhive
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
        DocNames {
            tree: SedimentreeId::new(keyhive.to_bytes()),
            keyhive,
            frontier: frontier_key(keyhive),
            object: object_key(keyhive),
        }
    }

    fn doc_of(&self, tree: SedimentreeId) -> Option<DocId> {
        // a tree id comes off the wire, so one that is not a key names no document
        let keyhive = Identifier::from_bytes(*tree.as_bytes()).ok()?;
        self.lookup(DocumentId::from(keyhive))
    }
}
