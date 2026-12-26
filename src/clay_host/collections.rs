//! The declared-collection registry (ADR 031 §1, §11): a collection exists independently of any
//! micro incarnation, is named by its contract id, and authority over it is issued as grants.
//!
//! Knowing a collection id conveys no authority; a [`Grant`] does. The registry is engine- and
//! encoding-neutral: it stores one handle `C` per collection (the bytes registration collection
//! guests write, in practice) and the contract it was declared under. Manifest admission
//! declares collections here; nothing in this module is tied to an incarnation, so a collection
//! outlives every micro that reads or writes it.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use clay_collection::CollectionId;
use clay_collection::LexRef;
use clay_collection::ReplicaId;
use clay_collection::WriterId;

use crate::supervisor::MicroId;

/// What a collection was declared as: the contract id it implements, and the schema NSIDs its
/// keys and values follow.
/// The registry only names the schemas; the collection's own contract interprets them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionContract {
    pub id: LexRef,
    pub key_schema: LexRef,
    pub value_schema: LexRef,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DeclareError {
    #[error("collection {0} is already declared")]
    AlreadyDeclared(LexRef),
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GrantError {
    #[error("collection {0} is not declared")]
    Undeclared(CollectionId),
}

/// Write authority over one declared collection for one singleton micro: the collection, the
/// micro, and the writer identity (this host's replica plus the micro) that stamps its writes. There is no key-level authorization yet:
/// a grant covers every key, so one micro can supersede another's row. Authority will be scoped
/// by the collection query language once it exists, and the grant will be the query.
#[derive(Clone)]
pub struct Grant<C> {
    /// Always present for a registry grant. Only bare byte transports have no declaration.
    pub contract: Option<CollectionContract>,
    pub collection: C,
    pub micro: MicroId,
    pub writer: WriterId,
}

struct Declared<C> {
    contract: CollectionContract,
    collection: C,
}

/// Shared handle to the declared collections of one host. Cloning shares the registry. A host
/// is one replica: the registry carries its [`ReplicaId`], which every writer identity it
/// issues includes.
pub struct CollectionRegistry<C> {
    replica: ReplicaId,
    declared: Arc<Mutex<BTreeMap<CollectionId, Declared<C>>>>,
}

impl<C> Clone for CollectionRegistry<C> {
    fn clone(&self) -> Self {
        Self {
            replica: self.replica,
            declared: Arc::clone(&self.declared),
        }
    }
}

impl<C: Clone> CollectionRegistry<C> {
    pub fn new(replica: ReplicaId) -> Self {
        Self {
            replica,
            declared: Arc::default(),
        }
    }

    /// The writer identity `micro`'s writes carry on this replica (see [`WriterId`]).
    pub fn writer(&self, micro: &MicroId) -> WriterId {
        WriterId::new(&self.replica, micro.as_str())
    }

    /// Declare `collection` as the instance of `contract`, minting its id. There is one
    /// instance per contract: two manifests declaring one contract is a conflict the admitting
    /// layer reports, not a merge.
    pub fn declare(
        &self,
        contract: CollectionContract,
        collection: C,
    ) -> Result<CollectionId, DeclareError> {
        let id = CollectionId::minted_for(&contract.id);
        let mut declared = self.declared.lock().unwrap();
        if declared.contains_key(&id) {
            return Err(DeclareError::AlreadyDeclared(contract.id));
        }
        declared.insert(
            id.clone(),
            Declared {
                contract,
                collection,
            },
        );
        Ok(id)
    }

    pub fn contract(&self, id: &CollectionId) -> Option<CollectionContract> {
        let declared = self.declared.lock().unwrap();
        Some(declared.get(id)?.contract.clone())
    }

    /// The collection itself, for read-side wiring done by the host (projections, readers).
    /// Writing needs a [`Grant`].
    pub fn collection(&self, id: &CollectionId) -> Option<C> {
        let declared = self.declared.lock().unwrap();
        Some(declared.get(id)?.collection.clone())
    }

    /// Issue `micro` write authority over every key of collection `id`. Narrower authority
    /// waits for the collection query language: the grant will carry the query.
    pub fn grant(&self, id: &CollectionId, micro: &MicroId) -> Result<Grant<C>, GrantError> {
        let declared = self.declared.lock().unwrap();
        let entry = declared
            .get(id)
            .ok_or_else(|| GrantError::Undeclared(id.clone()))?;
        Ok(Grant {
            contract: Some(entry.contract.clone()),
            collection: entry.collection.clone(),
            micro: micro.clone(),
            writer: self.writer(micro),
        })
    }
}
