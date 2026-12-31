//! Portable secret custody bundle for an individual's signing seed and prekeys (ADR 077).
//!
//! An invite link carries an **invite reader** bundle so any link holder can open the read-only
//! invite drawer without a live handshake, and `ManagerMeta` carries **invite usher** and
//! **throwaway invite owner** bundles so any member manager can watch incoming bids or close an
//! invite. Importing a bundle through [`BigHive::register_imported_individual`] writes its exact
//! prekey pair(s) and signed [`KeyOp`]s instead of generating new ones, and `frozen = true` keeps
//! `prekey_floor = 0` across restarts so multiple holders never diverge on prekey state.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use keyhive_codec::error::DecodeError;
use keyhive_codec::prefixed::decode_list;
use keyhive_codec::prefixed::encode_list;
use keyhive_codec::traits::StreamDecode as _;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::active::archive::encode_key_pairs;
use keyhive_core::principal::individual::IndividualState;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::principal::individual::op::SignedKeyOp;
use keyhive_core::principal::individual::op::add_key::AddKeyOp;
use keyhive_core::principal::individual::state::PrekeyState;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::secret::Sink as _;
use keyhive_crypto::secret::write_secret;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::signer::memory::MemorySigner as KeyhiveSigner;
use keyhive_crypto::verified::Verified;
use keyhive_crypto::verified::VerifyError;
use sqlite_rs::SqliteDb;

use super::BigHive;
use crate::keyhive_driver::KeyUnavailable;

#[cfg(test)]
#[path = "prekey_bundle_tests.rs"]
mod tests;

const VERSION: u8 = 1;

/// Why a byte slice is not a valid [`PrekeyBundle`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PrekeyBundleError {
    /// The leading version byte is not supported by this build.
    #[error("unsupported prekey bundle version {0}")]
    UnsupportedVersion(u8),
    /// A `keyhive_codec` frame or collection failed canonical decoding.
    #[error("malformed prekey bundle: {0}")]
    Decode(#[from] DecodeError),
    /// A signed prekey operation failed signature or payload verification.
    #[error("invalid prekey operation: {0}")]
    Verify(#[from] VerifyError),
    /// A `(ShareKey, ShareSecretKey)` entry's secret does not derive its public key.
    #[error("share secret key does not match share key {0:?}")]
    MismatchedShareKey(ShareKey),
    /// A prekey operation's issuer does not match the bundle's signing seed.
    #[error("prekey operation signed by {issuer}, expected seed's individual {expected}")]
    MismatchedSeed {
        expected: IndividualId,
        issuer: IndividualId,
    },
    /// No prekey operations were present, or rotations left zero active prekeys.
    #[error("prekey bundle contains no active prekeys")]
    EmptyPrekeys,
    /// An active prekey in the individual's prekey state has no secret key in the bundle.
    #[error("prekey bundle is missing the secret key for active prekey {0:?}")]
    MissingSecretKey(ShareKey),
}

/// An individual's 32-byte Ed25519 signing seed, prekey `(ShareKey, ShareSecretKey)` pairs, and
/// verified [`KeyOp`] log, serialized in a canonical wiped buffer (`VERSION = 1`).
#[derive(Clone, PartialEq, Eq)]
pub struct PrekeyBundle {
    seed: zeroize::Zeroizing<[u8; 32]>,
    key_pairs: BTreeMap<ShareKey, ShareSecretKey>,
    individual: IndividualState,
}

impl std::fmt::Debug for PrekeyBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            seed: _,
            key_pairs: _,
            individual,
        } = self;
        f.debug_struct("PrekeyBundle")
            .field("individual_id", &individual.id())
            .field("prekeys", &individual.prekeys().len())
            .finish_non_exhaustive()
    }
}

impl PrekeyBundle {
    /// Mint a fresh individual with a single prekey pair and signed [`AddKeyOp`].
    pub fn mint_single_prekey<R: rand08::CryptoRng + rand08::RngCore>(csprng: &mut R) -> Self {
        let mut seed = zeroize::Zeroizing::new([0u8; 32]);
        csprng.fill_bytes(&mut *seed);
        let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
        let signer = KeyhiveSigner(signing);
        let secret_key = ShareSecretKey::generate(csprng);
        let share_key = secret_key.share_key();
        let add_op = Verified::sign_sync(&AddKeyOp { share_key }, &signer)
            .expect("in-memory Ed25519 signing cannot fail");
        let individual = IndividualState::new(KeyOp::Add(add_op));
        let mut key_pairs = BTreeMap::new();
        key_pairs.insert(share_key, secret_key);
        Self {
            seed,
            key_pairs,
            individual,
        }
    }

    /// The [`IndividualId`] derived from the bundle's signing seed (and verified as the issuer of
    /// every prekey operation in the bundle).
    pub fn individual_id(&self) -> IndividualId {
        self.individual.id()
    }

    /// The 32-byte Ed25519 signing seed for storing in the embedder's keyring.
    pub fn seed_bytes(&self) -> [u8; 32] {
        *self.seed
    }

    /// Deterministic [`ContactCard`] for introducing this individual to peers.
    pub fn contact_card(&self) -> ContactCard {
        self.individual.contact_card()
    }

    /// Number of active prekeys in this bundle's prekey state.
    pub fn prekey_count(&self) -> usize {
        self.individual.prekeys().len()
    }

    /// Encode `VERSION (1) ‖ seed (32B) ‖ encode_key_pairs ‖ encode_list(SignedKeyOp)` into a
    /// fixed-capacity buffer that zeroizes on drop without reallocating secret bytes.
    pub fn to_bytes(&self) -> zeroize::Zeroizing<Vec<u8>> {
        let key_pairs = encode_key_pairs(&self.key_pairs);
        let signed_ops: BTreeMap<_, _> = self
            .individual
            .prekey_ops()
            .values()
            .map(|op| (op.digest(), SignedKeyOp::from(op.as_ref().clone())))
            .collect();
        let mut ops = Vec::new();
        encode_list(signed_ops.values(), &mut ops);
        write_secret(1 + 32 + key_pairs.len() + ops.len(), |out| {
            out.put(&[VERSION]);
            out.put(&*self.seed);
            out.put(&key_pairs);
            out.put(&ops);
        })
    }

    /// Decode and validate a bundle produced by [`PrekeyBundle::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, PrekeyBundleError> {
        let (&version, rest) = bytes.split_first().ok_or(DecodeError::UnexpectedEnd)?;
        if version != VERSION {
            return Err(PrekeyBundleError::UnsupportedVersion(version));
        }
        let (seed_raw, rest) = rest
            .split_first_chunk::<32>()
            .ok_or(DecodeError::UnexpectedEnd)?;
        let seed = zeroize::Zeroizing::new(*seed_raw);
        let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
        let expected_id = IndividualId::from(Identifier::from(&signing));

        let (key_pairs, rest) = BTreeMap::<ShareKey, ShareSecretKey>::decode_next(rest)?;
        if let Some((&pk, _)) = key_pairs.iter().find(|(pk, sk)| sk.share_key() != **pk) {
            return Err(PrekeyBundleError::MismatchedShareKey(pk));
        }

        let (signed_ops, rest) = decode_list::<SignedKeyOp>(rest)?;
        if !rest.is_empty() {
            return Err(PrekeyBundleError::Decode(DecodeError::TrailingBytes));
        }

        let mut ops = Vec::with_capacity(signed_ops.len());
        for signed in signed_ops {
            let op = signed.verify()?;
            let issuer = IndividualId::from(op.issuer());
            if issuer != expected_id {
                return Err(PrekeyBundleError::MismatchedSeed {
                    expected: expected_id,
                    issuer,
                });
            }
            ops.push(op);
        }
        if ops
            .windows(2)
            .any(|pair| pair[0].digest() >= pair[1].digest())
        {
            return Err(PrekeyBundleError::Decode(DecodeError::UnsortedKeys));
        }

        Self::from_parts(seed, key_pairs, ops)
    }

    pub(super) fn from_parts(
        seed: zeroize::Zeroizing<[u8; 32]>,
        key_pairs: BTreeMap<ShareKey, ShareSecretKey>,
        ops: impl IntoIterator<Item = KeyOp>,
    ) -> Result<Self, PrekeyBundleError> {
        let signing = ed25519_dalek::SigningKey::from_bytes(&seed);
        let expected_id = IndividualId::from(Identifier::from(&signing));

        if let Some((&pk, _)) = key_pairs.iter().find(|(pk, sk)| sk.share_key() != **pk) {
            return Err(PrekeyBundleError::MismatchedShareKey(pk));
        }

        let mut ops = ops.into_iter();
        let Some(first) = ops.next() else {
            return Err(PrekeyBundleError::EmptyPrekeys);
        };
        let first_issuer = IndividualId::from(first.issuer());
        if first_issuer != expected_id {
            return Err(PrekeyBundleError::MismatchedSeed {
                expected: expected_id,
                issuer: first_issuer,
            });
        }
        let mut state = PrekeyState::new(first);
        for op in ops {
            let issuer = IndividualId::from(op.issuer());
            if issuer != expected_id {
                return Err(PrekeyBundleError::MismatchedSeed {
                    expected: expected_id,
                    issuer,
                });
            }
            state.insert_op(op);
        }
        let individual = IndividualState::try_from(state)
            .expect("non-empty and every op's issuer matched expected_id");
        if individual.prekeys().is_empty() {
            return Err(PrekeyBundleError::EmptyPrekeys);
        }
        let mut active: Vec<ShareKey> = individual.prekeys().iter().copied().collect();
        active.sort_unstable();
        for pk in active {
            if !key_pairs.contains_key(&pk) {
                return Err(PrekeyBundleError::MissingSecretKey(pk));
            }
        }
        Ok(Self {
            seed,
            key_pairs,
            individual,
        })
    }

    pub(crate) fn key_pairs_vec(&self) -> Vec<(ShareKey, ShareSecretKey)> {
        self.key_pairs
            .iter()
            .map(|(pk, sk)| (*pk, sk.clone()))
            .collect()
    }

    pub(super) fn prekey_ops_vec(&self) -> Vec<Arc<KeyOp>> {
        let mut ops: Vec<_> = self
            .individual
            .prekey_ops()
            .iter()
            .map(|(digest, op)| (*digest, Arc::clone(op)))
            .collect();
        ops.sort_by_key(|(digest, _)| *digest);
        ops.into_iter().map(|(_, op)| op).collect()
    }
}

/// The registration row of `who` is committed: have the documents it stands over read again, by
/// whichever individual now reads each of them best.
pub(super) async fn individual_registered<D: SqliteDb>(hive: &BigHive<D>, who: IndividualId) {
    // the registry comes first: a grant that lands after the documents are listed is reported as
    // a move of its own, and is judged with `who` registered
    let newly = hive
        .registered
        .lock()
        .expect("never held across a panic")
        .insert(who);
    if newly {
        // before the documents are read again: a document a sibling failed to open while `who`
        // was away would go to that sibling again
        hive.keyhive.individuals_changed();
        let docs = hive.directory.standing_of(&hive.keyline, who).await;
        hive.hub.readers_moved(docs);
    }
}

impl<D: SqliteDb> BigHive<D> {
    /// Sign an application message without exporting the individual's prekey
    /// bundle. The caller supplies the protocol's domain-separated bytes;
    /// only the signature leaves the hive. A locked keyring gives [`KeyUnavailable`].
    pub async fn sign_as(
        &self,
        by: IndividualId,
        message: &[u8],
    ) -> Result<[u8; 64], KeyUnavailable> {
        use subduction_crypto::signer::Signer;

        let signer = self.keyring.signer(self.acting(by)).await?;
        let signature = Signer::<future_form::Sendable>::sign(&signer, message).await;
        Ok(signature.to_bytes())
    }

    /// Import `bundle`'s prekey pair(s) and signed prekey operations for its individual in one
    /// transaction, without generating fresh prekeys. The embedder must already hold the bundle's
    /// seed and key-encryption keys ([`Embedder::seed`](super::Embedder::seed),
    /// [`Embedder::keks`](super::Embedder::keks)); if it cannot supply them now, returns
    /// [`KeyUnavailable`] with nothing written.
    ///
    /// When `frozen` is `true`, the individual is recorded in `hive_frozen_individual` in the same
    /// transaction and its [`KeyhiveBoundary`](crate::keyhive_boundary::KeyhiveBoundary) lane runs
    /// with `prekey_floor = 0` now and across restarts, so shared-custody individuals (ADR 077's
    /// invite reader and invite usher) never refill or diverge prekeys across nodes.
    pub async fn register_imported_individual(
        &self,
        bundle: &PrekeyBundle,
        frozen: bool,
    ) -> Result<IndividualId, KeyUnavailable> {
        let who = bundle.individual_id();
        self.keyring
            .register_imported(bundle, frozen, &self.frozen)
            .await?;
        individual_registered(self, who).await;
        Ok(who)
    }

    /// Export a [`PrekeyBundle`] for registered individual `who`, pairing the seed from
    /// [`Embedder::seed`](super::Embedder::seed) with `who`'s stored prekey operations and only
    /// the `(ShareKey, ShareSecretKey)` pairs referenced by those prekey operations (excluding
    /// CGKA leaf keys from joined documents).
    ///
    /// Panics if `who` is not a registered individual of this hive. Returns [`KeyUnavailable`] if
    /// the embedder cannot supply `who`'s seed or key-encryption keys now.
    pub async fn export_prekey_bundle(
        &self,
        who: IndividualId,
    ) -> Result<PrekeyBundle, KeyUnavailable> {
        let who = self.acting(who);
        self.keyring.export_bundle(who).await
    }

    /// Whether `who` is registered as a frozen shared-custody individual (`prekey_floor = 0`).
    pub fn is_frozen_individual(&self, who: IndividualId) -> bool {
        self.frozen
            .lock()
            .expect("never held across a panic")
            .contains(&who)
    }
}

pub(super) async fn load_frozen<D: SqliteDb>(db: &D) -> Arc<Mutex<BTreeSet<IndividualId>>> {
    let reader = db.begin_read().await.expect("a read begins");
    let rows = crate::sqlite::queries::frozen_individuals(&reader)
        .await
        .expect("the frozen individuals load");
    D::end_read(reader).await.expect("a read ends");
    let ids = rows
        .into_iter()
        .map(|bytes| {
            let raw: [u8; 32] = bytes
                .try_into()
                .expect("hive_frozen_individual enforces 32-byte ids");
            IndividualId::from(
                Identifier::from_bytes(raw)
                    .expect("a stored frozen individual id is a valid Identifier"),
            )
        })
        .collect();
    Arc::new(Mutex::new(ids))
}
