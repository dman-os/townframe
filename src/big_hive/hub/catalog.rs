//! [`KeylineCatalog`]: the production [`Catalog`]. What the Hub asks of it is whether this node
//! can read a document, and the answer is read from the hive's Keyline; it also names every
//! document it is asked about to the keyhive driver, which is what makes the driver's epoch
//! moves exact.
//!
//! # Readable
//!
//! "We can read the document D" means some **registered individual** of the hive has an effective
//! power over D's keyhive document of at least `Read` ([`Power::is_reader`]), asked of the
//! committed Keyline: the hive's individuals are perfectly connected, so one that stands reads for
//! all of them, and the document's one machine is readable while any does. The answer is one
//! [`SqliteKeyline::members_of`] snapshot of the documents asked, filtered to the registered
//! individuals (the set the facade shares with this catalog), so its cost follows the members of
//! the documents and not the individuals the hive holds. It is recomputed whenever the Hub reads
//! it: on every access move (the keyhive driver's epoch move) and when an individual is
//! registered (the facade asks the Hub to read every document again), because registering an
//! individual that Keyline already lists as a member makes documents readable with no epoch
//! move.
//!
//! - Effective power, not `positive_power`: `members_of` answers each member's effective power,
//!   revocations counted. Readability gates hydration, and a revocation must stop it: a revoked
//!   reader still holds its `positive_power` forever (that query ignores every
//!   revocation, which is what makes it safe for decisions that must never be undone, such as
//!   which events a session may be told). Hydrating a document we were revoked from would only
//!   stop it: a revoked reader still holds its `positive_power` forever (that query ignores every
//!   revocation, which is what makes it safe for decisions that must never be undone, such as
//!   which events a session may be told). Hydrating a document we were revoked from would only
//!   park it for a key that never comes. Serving a tree uses `effective_power` for the same
//!   reason ([`KeylinePolicy`](crate::sync::KeylinePolicy)), and the two agree on the revocation
//!   side. They differ on the level: serving needs `Relay` (ciphertext may travel), reading needs
//!   `Read`, because a `Relay` member can hold the tree and cannot decrypt it, so a Document
//!   started for it could only park.
//! - It is a read of committed state, so it never sees an operation that may still roll back. The
//!   keyhive driver commits a locked operation and only then reports the documents it moved, so
//!   what is read in answer is at least as new as that commit.
//!
//! The batch is one read snapshot however many documents, and every answer of the same version
//! of the set.
//!
//! # Writable
//!
//! The effective power of the **writer** a write names, at `Edit` or more ([`Power::is_editor`]),
//! is what lets the node write the document: [`HubHandle::submit`](super::driver::HubHandle::submit)
//! asks before any write, for each `(document, writer)` pair, as the pairs only (no members
//! scan). It is the standing **now** of our own write (a downgrade refuses the next one), where
//! the Document's author filter over what others wrote asks whether the author *ever* held
//! `Edit`. A writer below `Edit` is refused: there is no fall-through to a sibling who may edit,
//! because the writer is explicit. keyhive lets a reader encrypt, so this is the only refusal of
//! a reader's local write.
//!
//! # Naming
//!
//! The keyhive driver reports an epoch move only for a document it has been told the identity of
//! ([`Handle::name_doc`]), and it must be told before the hub reads the document's readability,
//! or a commit between the read and the naming would move the document unreported and leave a
//! stale "unreadable" in the Hub. The Hub learns of a document only through this catalog: the
//! change feed reads [`Catalog::readable`] for each tree it has not settled before the document
//! is considered, and an epoch move reads it for the documents the move names. So naming here,
//! before the Keyline read and waiting for the driver's acknowledgement, covers every document
//! whose tree the hive learns, however it learned it (a local commit, a sync ingest, a document
//! keyhive already knew when the tree arrived). A document keyhive knows but whose tree has not
//! arrived is not named and needs no move: when its tree arrives the feed names it and reads
//! readability from the committed state, which already includes the grant.
//!
//! A document is named once per catalog (the set it remembers), so a steady state costs no
//! channel round trip.

use std::collections::BTreeSet;
use std::sync::Mutex;

use crate::HivePartStore;
use big_automata::part_store::PartStoreRead as _;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::SqliteDb;

use super::Name;
use super::driver::Catalog;
use crate::coordinator::DocId;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Ref;
use crate::scope::ScopeWatch;
use crate::translate::Directory;
use crate::translate::DocNames;

/// The [`Catalog`] over the hive's Keyline and keyhive driver. `N` is the hive's [`Directory`],
/// which this catalog extends. See the [module docs](self).
pub struct KeylineCatalog<N, D: SqliteDb> {
    docs: N,
    /// A read-only handle on the committed Keyline (a `SqliteKeyline::new` on the hive's
    /// database), not the keyhive driver's routed one.
    keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    keyhive: Handle,
    /// The part store, whose group-part rows say which scope a document is in.
    parts: HivePartStore<D>,
    /// Which group parts' documents owe the node a frontier ([`crate::scope`]).
    heads: ScopeWatch,
    /// The documents already named. `readable` takes `&self` and the Hub driver issues its calls
    /// as futures that overlap (the feed's and an epoch move's), so the memo is shared; it is
    /// read and extended in a few non-await statements, so a `std` mutex. A document named twice
    /// by two overlapping calls is harmless (naming is idempotent). The same fact is memoized by
    /// `Naming` for the content path (`facade/content.rs`); the old runtime had no such memo,
    /// its keyhive actor named nothing.
    named: Mutex<BTreeSet<DocId>>,
    /// The hive's registered individuals, shared with the facade that registers them: readable
    /// means some of them reads.
    registered: std::sync::Arc<Mutex<BTreeSet<IndividualId>>>,
    /// Test only: while set, every document is writable, which is how a test makes a node author
    /// what its standing would refuse (a reader's change, to arrive at another node as a remote
    /// one).
    #[cfg(test)]
    ungated: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl<N, D: SqliteDb> KeylineCatalog<N, D> {
    pub fn new(
        docs: N,
        keyline: SqliteKeyline<ContentHeads<Ref>, D>,
        keyhive: Handle,
        parts: HivePartStore<D>,
        heads: ScopeWatch,
        registered: std::sync::Arc<Mutex<BTreeSet<IndividualId>>>,
    ) -> Self {
        Self {
            docs,
            keyline,
            keyhive,
            parts,
            heads,
            registered,
            named: Mutex::default(),
            #[cfg(test)]
            ungated: std::sync::Arc::default(),
        }
    }

    /// The switch of [`ungated`](Self::ungated), for the hive to hand its tests.
    #[cfg(test)]
    pub(crate) fn ungate(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        std::sync::Arc::clone(&self.ungated)
    }
}

impl<N: Directory, D: SqliteDb> KeylineCatalog<N, D> {
    /// The effective power of each asked individual over the keyhive document of each asked
    /// document, in one snapshot.
    async fn powers(&self, asks: &[(DocId, IndividualId)]) -> Vec<Option<Power>> {
        let asks: Vec<(Identifier, Identifier)> = asks
            .iter()
            .map(|(doc, by)| ((*by).into(), self.docs.names(*doc).keyhive.into()))
            .collect();
        // a store failure is a trap, as everywhere else in the hive
        self.keyline
            .effective_powers(&asks)
            .await
            .expect("Keyline answers an effective power")
    }
}

impl<N: Directory, D: SqliteDb> Directory for KeylineCatalog<N, D> {
    fn names(&self, doc: DocId) -> DocNames {
        self.docs.names(doc)
    }

    fn document_of(
        &self,
        tree: sedimentree_core::id::SedimentreeId,
    ) -> Option<keyhive_core::principal::document::id::DocumentId> {
        self.docs.document_of(tree)
    }

    fn doc_of(&self, tree: sedimentree_core::id::SedimentreeId) -> Option<DocId> {
        self.docs.doc_of(tree)
    }
}

impl<N: Directory, D: SqliteDb> Catalog for KeylineCatalog<N, D> {
    async fn readable(&self, docs: &[DocId]) -> Vec<bool> {
        let unnamed: BTreeSet<DocId> = {
            let named = self.named.lock().expect("never held across a panic");
            docs.iter()
                .copied()
                .filter(|doc| !named.contains(doc))
                .collect()
        };
        for doc in &unnamed {
            let names = self.docs.names(*doc);
            self.keyhive.name_doc(*doc, names.keyhive).await;
        }
        self.named
            .lock()
            .expect("never held across a panic")
            .extend(unnamed);
        let subjects: Vec<Identifier> = docs
            .iter()
            .map(|doc| self.docs.names(*doc).keyhive.into())
            .collect();
        // a store failure is a trap, as everywhere else in the hive
        let members = self
            .keyline
            .members_of(&subjects)
            .await
            .expect("Keyline answers its members");
        // read after the snapshot: an individual registered since is at worst counted by the next
        // read, which its registration asks the Hub for
        let registered = self.registered.lock().expect("never held across a panic");
        members
            .into_iter()
            .map(|members| {
                members.into_iter().any(|(member, power)| {
                    power.is_reader() && registered.contains(&IndividualId::from(member))
                })
            })
            .collect()
    }

    async fn heads(&self, docs: &[DocId]) -> Vec<bool> {
        if self.heads.is_all() {
            return vec![true; docs.len()];
        }
        let objects: Vec<_> = docs
            .iter()
            .map(|doc| self.docs.names(*doc).object)
            .collect();
        // The group parts of each document's tree object, committed: the keyhive driver writes
        // them in the transaction of the membership change, so this is the live membership.
        self.parts
            .obj_states(&objects)
            .await
            .expect("the part store failed a read")
            .into_iter()
            .map(|state| state.is_some_and(|state| self.heads.admits(&state.parts)))
            .collect()
    }

    /// `Edit` or more, by the same effective power as readability: our own write is judged by
    /// what the writer holds now.
    async fn writable(&self, asks: &[(DocId, IndividualId)]) -> Vec<bool> {
        #[cfg(test)]
        if self.ungated.load(std::sync::atomic::Ordering::SeqCst) {
            return vec![true; asks.len()];
        }
        self.powers(asks)
            .await
            .into_iter()
            .map(|power| power.is_some_and(Power::is_editor))
            .collect()
    }

    /// Whether each asked individual holds any standing over what it asks about: its effective
    /// power over it is `Relay` or more ([`crate::sync::serves`]), the floor at which a principal
    /// is served the ciphertext. One snapshot for the batch.
    async fn standing_over(&self, asks: &[(Name, Name)]) -> Vec<bool> {
        let asks: Vec<(Identifier, Identifier)> = asks
            .iter()
            .map(|(who, over)| {
                (
                    Identifier::from_bytes(*who).expect("an individual's name is a valid key"),
                    Identifier::from_bytes(*over).expect("a subject's name is a valid key"),
                )
            })
            .collect();
        self.keyline
            .effective_powers(&asks)
            .await
            .expect("Keyline answers an effective power")
            .into_iter()
            .map(crate::sync::serves)
            .collect()
    }
}
