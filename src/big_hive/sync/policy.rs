//! [`KeylinePolicy`]: what a hive serves, decided from its Keyline. The mechanism is in the
//! [module docs](super).

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::certificate::KeylineStorageError;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::identifier::InvalidIdentifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use sedimentree_core::id::SedimentreeId;
use subduction_core::peer::id::PeerId;
use subduction_core::policy::connection::ConnectionPolicy;
use subduction_core::policy::storage::StoragePolicy;
use subduction_crypto::verified_author::VerifiedAuthor;
use subduction_keyhive::policy::AccessError;
use subduction_keyhive::policy::FETCH_POWER;
use subduction_keyhive::policy::FetchDisallowedError;
use subduction_keyhive::policy::InsufficientPowerError;
use subduction_keyhive::policy::PUT_POWER;
use subduction_keyhive::policy::PutDisallowedError;
use subduction_keyhive::policy::peer_identifier;

use crate::translate::Directory;

/// Whether standing at `power` over a document entitles a principal to be served it: its
/// sedimentree ([`KeylinePolicy`]), its group part and the access to that part that the keyhive
/// driver writes with the membership, and the standing the Hub routes over. It is the one floor,
/// [`FETCH_POWER`] (`Relay`: ciphertext may travel), asked in one place so that serving a tree and
/// serving its part cannot disagree. `power` is an *effective* power, so a revocation counts.
pub(crate) fn serves(power: Option<Power>) -> bool {
    power.is_some_and(|power| power >= FETCH_POWER)
}

/// The hive's subduction policy: a peer may fetch a document's sedimentree, or push into it,
/// when its **current** standing over the document in the hive's Keyline is at least `Relay`
/// (`subduction_keyhive`'s `FETCH_POWER` and `PUT_POWER`, which this shares so the two policies
/// cannot drift). Revocations count: the query is Keyline's `effective_power`, not the
/// monotone `positive_power` that eligibility for events uses.
///
/// This is the rule of `subduction_keyhive::policy::SubductionKeyhive`, asked of a Keyline
/// handle instead of a whole `Keyhive`, and of the hive's names instead of the sedimentree's
/// bytes. The hive's `Keyhive` is owned by the keyhive driver's loop, which routes it into the
/// write transactions it runs, so a read-only handle on the committed Keyline (a
/// `SqliteKeyline::new` on the hive's database) is what a serving policy can share; and a
/// sedimentree is named by [`Directory::document_of`], not assumed to be its document's own id.
///
/// # Who the peer is
///
/// Subduction hands the policy the connection's authenticated remote `PeerId`: the Ed25519 key
/// the handshake verified, which is the **principal** the peer's side of the session signs as
/// (a session is `(remote, local principal)`, so a peer that connects as a shared principal
/// is that principal here, with only that principal's standing). The policy reads the same 32
/// bytes as a Keyline `Identifier` and never maps it to anything else. Nothing here binds the
/// handshake key to the transport's node identity (a documented open item of the design), so
/// the standing is the principal's, whichever node holds its key.
///
/// A sedimentree the hive has no document for is "no access", the same answer as a document
/// the peer has no standing over, so a refusal does not say which of the two it was.
///
/// Connections are permitted for any valid identifier: a peer has to connect before it can
/// learn what grants it anything, and fetches and puts are what is gated.
///
/// # Serving as an individual
///
/// A hive runs one node per individual it serves, over the same stores, and each node's policy is
/// of its individual. The node a request arrives on is the individual it addressed (the handshake
/// signs as that individual), and subduction hands a policy only the remote peer, so the
/// addressed individual has to be part of the policy. It serves a request only if the requestor
/// has standing **and** the addressed individual itself holds [`serves`]-level standing over the
/// document: a relay serves what it has been delegated and nothing else, though the store it
/// reads holds every document of the host.
pub struct KeylinePolicy<K, N> {
    keyline: K,
    docs: N,
    /// The individual of ours this policy serves as.
    local: Identifier,
    pub(crate) selection: super::selection::Selection,
}

impl<K, N> KeylinePolicy<K, N> {
    /// Serve by `keyline`'s standing over the documents `docs` names, as the individual `local`:
    /// a fetch or a put needs `local` to hold the standing it asks of the requestor.
    pub fn new(keyline: K, docs: N, local: Identifier) -> Self {
        Self {
            keyline,
            docs,
            local,
            selection: Default::default(),
        }
    }
}

/// Why a request was denied, before it is put in the words of a fetch or a put.
enum Denied<E> {
    Power(InsufficientPowerError),
    Storage(E),
}

impl<K, N> KeylinePolicy<K, N>
where
    K: Keyline<Sendable>,
    K::Error: Send + Sync + 'static,
    N: Directory,
{
    /// `peer`'s effective power over the document whose sedimentree is `tree`, if any.
    async fn power(
        &self,
        peer: Identifier,
        tree: SedimentreeId,
    ) -> Result<Option<Power>, AccessError<Sendable, K>> {
        let Some(keyhive) = self.docs.document_of(tree) else {
            return Ok(None);
        };
        let power = self
            .keyline
            .effective_power(keyhive.into(), peer)
            .await
            .map_err(KeylineStorageError::new)?;
        Ok(power.value)
    }

    /// Whether `peer` may be served `tree` at `floor`: it holds that standing over the document
    /// and so does the individual this policy serves as.
    async fn require(
        &self,
        floor: Power,
        peer: Identifier,
        tree: SedimentreeId,
    ) -> Result<(), Denied<AccessError<Sendable, K>>> {
        let power = if self.selection.restricted()
            && !self
                .docs
                .document_of(tree)
                .is_some_and(|doc| self.selection.permits(peer, doc.into()))
        {
            None
        } else {
            self.power(peer, tree).await.map_err(Denied::Storage)?
        };
        InsufficientPowerError::require(floor, power).map_err(Denied::Power)?;
        debug_assert!(serves(power), "the error and `serves` ask the same floor");
        let held = self
            .power(self.local, tree)
            .await
            .map_err(Denied::Storage)?;
        InsufficientPowerError::require(floor, held).map_err(Denied::Power)?;
        debug_assert!(serves(held), "the error and `serves` ask the same floor");
        Ok(())
    }

    async fn fetch_by(
        &self,
        peer: Identifier,
        tree: SedimentreeId,
    ) -> Result<(), FetchDisallowedError<AccessError<Sendable, K>>> {
        match self.require(FETCH_POWER, peer, tree).await {
            Ok(()) => Ok(()),
            Err(Denied::Power(error)) => Err(error.into()),
            Err(Denied::Storage(error)) => Err(FetchDisallowedError::Storage(error)),
        }
    }
}

impl<K, N> ConnectionPolicy<Sendable> for KeylinePolicy<K, N>
where
    K: Send + Sync,
    N: Send + Sync,
{
    type ConnectionDisallowed = InvalidIdentifier;

    fn authorize_connect(
        &self,
        peer: PeerId,
    ) -> BoxFuture<'_, Result<(), Self::ConnectionDisallowed>> {
        async move { peer_identifier(peer).map(|_| ()) }.boxed()
    }
}

impl<K, N> StoragePolicy<Sendable> for KeylinePolicy<K, N>
where
    K: Keyline<Sendable> + Send + Sync,
    K::Error: Send + Sync + 'static,
    N: Directory + Send + Sync,
{
    type FetchDisallowed = FetchDisallowedError<AccessError<Sendable, K>>;
    type PutDisallowed = PutDisallowedError<AccessError<Sendable, K>>;

    fn authorize_fetch(
        &self,
        peer: PeerId,
        tree: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::FetchDisallowed>> {
        async move {
            let peer = peer_identifier(peer).map_err(FetchDisallowedError::InvalidPeerId)?;
            self.fetch_by(peer, tree).await
        }
        .boxed()
    }

    /// The requestor's standing, not the commit's author's: see `subduction_keyhive`'s policy
    /// for why (an author check would make acceptance depend on the order revocations arrive
    /// in, and the replicas would not converge).
    fn authorize_put(
        &self,
        requestor: PeerId,
        _author: VerifiedAuthor,
        tree: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Self::PutDisallowed>> {
        async move {
            if !self.selection.accepts_put(requestor, tree) {
                return Err(InsufficientPowerError::require(PUT_POWER, None)
                    .unwrap_err()
                    .into());
            }
            let requestor =
                peer_identifier(requestor).map_err(PutDisallowedError::InvalidRequestorId)?;
            match self.require(PUT_POWER, requestor, tree).await {
                Ok(()) => Ok(()),
                Err(Denied::Power(error)) => Err(error.into()),
                Err(Denied::Storage(error)) => Err(PutDisallowedError::Storage(error)),
            }
        }
        .boxed()
    }

    /// A peer without standing, or ids that name no principal or document, are denied: that is the
    /// answer, not an error. A failed Keyline query is a storage failure of the hive's database,
    /// which traps the hive like every other storage failure (a panic the embedder's supervisor
    /// sees) rather than being logged as a denial: a broken store must not look like "no access".
    fn filter_authorized_fetch(
        &self,
        peer: PeerId,
        trees: Vec<SedimentreeId>,
    ) -> BoxFuture<'_, Vec<SedimentreeId>> {
        async move {
            let Ok(peer) = peer_identifier(peer) else {
                return Vec::new();
            };
            let mut authorized = Vec::with_capacity(trees.len());
            for tree in trees {
                match self.fetch_by(peer, tree).await {
                    Ok(()) => authorized.push(tree),
                    Err(FetchDisallowedError::Storage(error)) => {
                        panic!(
                            "a keyline query failed while authorizing a fetch of {tree:?}: {error}"
                        )
                    }
                    Err(
                        FetchDisallowedError::InvalidPeerId(_)
                        | FetchDisallowedError::InvalidSedimentreeId(_)
                        | FetchDisallowedError::InsufficientPower(_),
                    ) => {}
                }
            }
            authorized
        }
        .boxed()
    }
}
