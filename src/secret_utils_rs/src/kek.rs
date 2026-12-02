//! Key-encryption keys: the root of a device's secret hierarchy (ADR 072).
//!
//! A [`KekProvider`] holds one or more versions of a key-encryption key (KEK) that stays in its
//! keystore: callers hand it key material (an identity seed, a data-encryption key) and get back
//! an [`Envelope`] that only that keystore can open, and hand an envelope back to get the material
//! again as [`SecretBytes`]. The KEK itself never crosses this interface, so a backend can keep it
//! non-extractable (a WebCrypto `CryptoKey` in a browser, a Keystore or Keychain key on a phone).
//!
//! # Envelopes and versions
//!
//! An [`Envelope`] is self-describing: it names the AEAD that sealed it and the KEK version that
//! was current when it was made, so an envelope made before a [`rotate`](KekProvider::rotate)
//! still opens (the provider keeps the old versions) and can be moved to the current key with
//! [`rewrap`](KekProvider::rewrap) at the caller's pace. Its encoded form is
//!
//! ```text
//! format (1) | algorithm (1) | kek version (4, big endian) | nonce (12) | ciphertext and tag
//! ```
//!
//! and everything before the ciphertext, together with the caller's `context`, is authenticated as
//! the AEAD's associated data ([`Envelope::associated_data`]). The `context` names what the
//! envelope holds (`"big_hive_web/identity_seed"`): an envelope moved to a row with a different
//! context, or with its version or algorithm bytes edited, is refused and not opened under
//! another meaning.
//!
//! # Backends
//!
//! - [`MemoryKek`]: ChaCha20-Poly1305 under keys held in process memory. Not hardware bound: for
//!   tests and for hosts that have no keystore yet.
//! - `WebCryptoKek` (`wasm32-unknown-unknown`): a non-extractable AES-256-GCM `CryptoKey` kept in
//!   IndexedDB.
//!
//! Further platform backends (Keychain, Keystore, CNG, Secret Service, systemd credentials)
//! implement the same trait.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::Key;
use chacha20poly1305::KeyInit;
use chacha20poly1305::Nonce;
use chacha20poly1305::aead::Aead;
use chacha20poly1305::aead::Payload;
use zeroize::Zeroizing;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod webcrypto;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use webcrypto::WebCryptoKek;

/// The envelope layout this module writes and the only one it reads.
const FORMAT: u8 = 1;
/// Bytes before the ciphertext: format, algorithm, version and nonce.
const HEADER_LEN: usize = 1 + 1 + 4 + NONCE_LEN;
const NONCE_LEN: usize = 12;
/// The AEAD tag both algorithms append to the ciphertext.
const TAG_LEN: usize = 16;

/// What went wrong wrapping or unwrapping, which a caller can act on: a programming error (a
/// malformed envelope the caller never edited) is the caller's to panic on.
#[derive(Debug, thiserror::Error)]
pub enum KekError {
    /// The bytes are not an envelope this module writes.
    #[error("malformed envelope: {0}")]
    Malformed(&'static str),
    /// The provider holds no key of this version: it was never made here, or was retired.
    #[error("no key-encryption key of version {0}")]
    UnknownVersion(u32),
    /// The envelope was sealed with an algorithm this provider does not use.
    #[error("envelope algorithm {found:?} is not {expected:?}")]
    WrongAlgorithm {
        expected: Algorithm,
        found: Algorithm,
    },
    /// The AEAD refused: the key is not the one that sealed it, the `context` differs, or the
    /// envelope was altered.
    #[error("the envelope does not open under this key and context")]
    Refused,
    /// The keystore failed (a browser's IndexedDB or WebCrypto, a platform keychain).
    #[error("keystore error: {0}")]
    Backend(String),
}

/// The AEAD an [`Envelope`] was sealed with. The discriminant is the byte in the encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Algorithm {
    /// 256-bit AES-GCM with a random 96-bit nonce: what WebCrypto and Android's Keystore offer.
    Aes256Gcm = 1,
    /// ChaCha20-Poly1305 with a random 96-bit nonce: software backends.
    ChaCha20Poly1305 = 2,
}

impl Algorithm {
    fn from_byte(byte: u8) -> Result<Self, KekError> {
        match byte {
            1 => Ok(Self::Aes256Gcm),
            2 => Ok(Self::ChaCha20Poly1305),
            _ => Err(KekError::Malformed("unknown algorithm")),
        }
    }
}

/// Secret bytes: zeroed when dropped, printing nothing, and with no `Serialize`, `Display` or
/// `PartialEq` (a comparison is not constant time). [`expose`](Self::expose) is the one way to
/// look inside, so a reader of a call site sees where cleartext is used.
pub struct SecretBytes(Zeroizing<Vec<u8>>);

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBytes(..)")
    }
}

/// Sealed key material: the ciphertext, and what a provider needs to open it. Not secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    algorithm: Algorithm,
    kek_version: u32,
    nonce: [u8; NONCE_LEN],
    /// The ciphertext followed by the AEAD tag.
    sealed: Vec<u8>,
}

impl Envelope {
    /// For a provider that has sealed `sealed` (ciphertext and tag) under `nonce`.
    pub fn new(
        algorithm: Algorithm,
        kek_version: u32,
        nonce: [u8; NONCE_LEN],
        sealed: Vec<u8>,
    ) -> Self {
        Self {
            algorithm,
            kek_version,
            nonce,
            sealed,
        }
    }

    pub fn algorithm(&self) -> Algorithm {
        self.algorithm
    }

    /// The version of the key-encryption key that sealed this.
    pub fn kek_version(&self) -> u32 {
        self.kek_version
    }

    pub fn nonce(&self) -> &[u8; NONCE_LEN] {
        &self.nonce
    }

    /// The ciphertext followed by the AEAD tag.
    pub fn sealed(&self) -> &[u8] {
        &self.sealed
    }

    /// What the AEAD authenticates besides the ciphertext: the envelope's own header fields and
    /// the caller's `context`, so neither can be edited or swapped without the open failing.
    pub fn associated_data(algorithm: Algorithm, kek_version: u32, context: &[u8]) -> Vec<u8> {
        let mut aad = Vec::with_capacity(6 + context.len());
        aad.push(FORMAT);
        aad.push(algorithm as u8);
        aad.extend_from_slice(&kek_version.to_be_bytes());
        aad.extend_from_slice(context);
        aad
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_LEN + self.sealed.len());
        bytes.push(FORMAT);
        bytes.push(self.algorithm as u8);
        bytes.extend_from_slice(&self.kek_version.to_be_bytes());
        bytes.extend_from_slice(&self.nonce);
        bytes.extend_from_slice(&self.sealed);
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, KekError> {
        if bytes.len() < HEADER_LEN + TAG_LEN {
            return Err(KekError::Malformed("too short"));
        }
        if bytes[0] != FORMAT {
            return Err(KekError::Malformed("unknown format"));
        }
        Ok(Self {
            algorithm: Algorithm::from_byte(bytes[1])?,
            kek_version: u32::from_be_bytes(bytes[2..6].try_into().expect("four bytes")),
            nonce: bytes[6..HEADER_LEN].try_into().expect("twelve bytes"),
            sealed: bytes[HEADER_LEN..].to_vec(),
        })
    }
}

/// A key-encryption key that wraps and unwraps key material without releasing itself.
///
/// The futures are not required to be `Send`: a browser backend awaits JS promises, which are
/// bound to their thread. A native caller that needs `Send` futures uses a concrete backend type,
/// whose futures are.
#[expect(
    async_fn_in_trait,
    reason = "a browser backend awaits JS promises, so the futures cannot be required to be Send"
)]
pub trait KekProvider {
    /// The version new wraps are made under: the highest the provider holds.
    fn current_version(&self) -> u32;

    /// Seal `secret` under the current key, bound to `context` (see the module docs).
    async fn wrap(&self, context: &[u8], secret: &[u8]) -> Result<Envelope, KekError>;

    /// Open `envelope` under the key of the version it names. [`KekError::Refused`] is a wrong
    /// key, a wrong `context` or an altered envelope, indistinguishably.
    async fn unwrap(&self, context: &[u8], envelope: &Envelope) -> Result<SecretBytes, KekError>;

    /// Make a new key the current one and return its version. Envelopes of older versions keep
    /// opening until [`rewrap`](Self::rewrap) has moved them and the old key is retired.
    async fn rotate(&self) -> Result<u32, KekError>;

    /// Move `envelope` to the current key. One already under it comes back unchanged, so a
    /// sweep over every stored envelope after a rotation is idempotent.
    async fn rewrap(&self, context: &[u8], envelope: &Envelope) -> Result<Envelope, KekError> {
        if envelope.kek_version() == self.current_version() {
            return Ok(envelope.clone());
        }
        let secret = self.unwrap(context, envelope).await?;
        self.wrap(context, secret.expose()).await
    }
}

/// [`KekProvider`] over keys held in process memory: ChaCha20-Poly1305, with no hardware or
/// keystore behind it. For tests, and for hosts that have no keystore backend yet; it protects
/// nothing at rest, since whoever can read the process (or the place the keys were loaded from)
/// has the KEK.
pub struct MemoryKek {
    keys: Mutex<BTreeMap<u32, Zeroizing<[u8; 32]>>>,
}

impl MemoryKek {
    /// A provider with one fresh key, version 1.
    pub fn generate() -> Self {
        let kek = Self {
            keys: Mutex::new(BTreeMap::new()),
        };
        kek.insert_fresh();
        kek
    }

    fn insert_fresh(&self) -> u32 {
        let mut key = Zeroizing::new([0u8; 32]);
        getrandom::fill(key.as_mut()).expect("the platform has entropy");
        let mut keys = self.keys.lock().expect("the key table is not poisoned");
        let version = keys.last_key_value().map_or(1, |(version, _)| version + 1);
        keys.insert(version, key);
        version
    }

    /// Drop the key of `version`: what an operator does once every envelope has been rewrapped.
    /// Envelopes still under it are refused as [`KekError::UnknownVersion`] from then on.
    pub fn retire(&self, version: u32) {
        self.keys
            .lock()
            .expect("the key table is not poisoned")
            .remove(&version);
    }

    fn key_of(&self, version: u32) -> Result<Zeroizing<[u8; 32]>, KekError> {
        self.keys
            .lock()
            .expect("the key table is not poisoned")
            .get(&version)
            .cloned()
            .ok_or(KekError::UnknownVersion(version))
    }
}

impl KekProvider for MemoryKek {
    fn current_version(&self) -> u32 {
        *self
            .keys
            .lock()
            .expect("the key table is not poisoned")
            .last_key_value()
            .expect("a provider always holds a key")
            .0
    }

    async fn wrap(&self, context: &[u8], secret: &[u8]) -> Result<Envelope, KekError> {
        let version = self.current_version();
        let key = self.key_of(version)?;
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).expect("the platform has entropy");
        let aad = Envelope::associated_data(Algorithm::ChaCha20Poly1305, version, context);
        let sealed = ChaCha20Poly1305::new(Key::from_slice(key.as_ref()))
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: secret,
                    aad: &aad,
                },
            )
            .map_err(|_| KekError::Backend("the AEAD failed to seal".into()))?;
        Ok(Envelope::new(
            Algorithm::ChaCha20Poly1305,
            version,
            nonce,
            sealed,
        ))
    }

    async fn unwrap(&self, context: &[u8], envelope: &Envelope) -> Result<SecretBytes, KekError> {
        if envelope.algorithm() != Algorithm::ChaCha20Poly1305 {
            return Err(KekError::WrongAlgorithm {
                expected: Algorithm::ChaCha20Poly1305,
                found: envelope.algorithm(),
            });
        }
        let key = self.key_of(envelope.kek_version())?;
        let aad = Envelope::associated_data(envelope.algorithm(), envelope.kek_version(), context);
        ChaCha20Poly1305::new(Key::from_slice(key.as_ref()))
            .decrypt(
                Nonce::from_slice(envelope.nonce()),
                Payload {
                    msg: envelope.sealed(),
                    aad: &aad,
                },
            )
            .map(SecretBytes::new)
            .map_err(|_| KekError::Refused)
    }

    async fn rotate(&self) -> Result<u32, KekError> {
        Ok(self.insert_fresh())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTEXT: &[u8] = b"tests/seed";

    #[tokio::test]
    async fn a_wrapped_secret_unwraps_and_hides_in_the_envelope() {
        let kek = MemoryKek::generate();
        let secret = [0x5au8; 32];
        let envelope = kek.wrap(CONTEXT, &secret).await.unwrap();
        assert_eq!(envelope.kek_version(), 1);
        assert_eq!(envelope.sealed().len(), secret.len() + TAG_LEN);
        assert!(
            !envelope
                .to_bytes()
                .windows(secret.len())
                .any(|window| window == secret),
            "the secret does not appear in the encoding"
        );
        let opened = kek.unwrap(CONTEXT, &envelope).await.unwrap();
        assert_eq!(opened.expose(), secret);
        assert_eq!(format!("{opened:?}"), "SecretBytes(..)");
    }

    #[tokio::test]
    async fn the_encoding_round_trips_and_malformed_bytes_are_refused() {
        let kek = MemoryKek::generate();
        let envelope = kek.wrap(CONTEXT, b"material").await.unwrap();
        let bytes = envelope.to_bytes();
        assert_eq!(bytes[..2], [FORMAT, Algorithm::ChaCha20Poly1305 as u8]);
        assert_eq!(bytes[2..6], 1u32.to_be_bytes());
        assert_eq!(Envelope::from_bytes(&bytes).unwrap(), envelope);

        assert!(matches!(
            Envelope::from_bytes(&bytes[..HEADER_LEN]),
            Err(KekError::Malformed("too short"))
        ));
        let mut bad_format = bytes.clone();
        bad_format[0] = 9;
        assert!(matches!(
            Envelope::from_bytes(&bad_format),
            Err(KekError::Malformed("unknown format"))
        ));
        let mut bad_algorithm = bytes;
        bad_algorithm[1] = 9;
        assert!(matches!(
            Envelope::from_bytes(&bad_algorithm),
            Err(KekError::Malformed("unknown algorithm"))
        ));
    }

    #[tokio::test]
    async fn a_wrong_key_a_wrong_context_and_an_altered_envelope_are_refused() {
        let kek = MemoryKek::generate();
        let envelope = kek.wrap(CONTEXT, b"material").await.unwrap();

        // another provider's version 1 is a different key
        let stranger = MemoryKek::generate();
        assert!(matches!(
            stranger.unwrap(CONTEXT, &envelope).await,
            Err(KekError::Refused)
        ));
        // the same key, but the envelope was moved to another row
        assert!(matches!(
            kek.unwrap(b"tests/kek", &envelope).await,
            Err(KekError::Refused)
        ));
        // a flipped ciphertext bit
        let mut bytes = envelope.to_bytes();
        *bytes.last_mut().unwrap() ^= 1;
        assert!(matches!(
            kek.unwrap(CONTEXT, &Envelope::from_bytes(&bytes).unwrap())
                .await,
            Err(KekError::Refused)
        ));
        // a header edit: the version is authenticated, so a provider that holds both keys still
        // refuses an envelope relabeled as the other
        kek.rotate().await.unwrap();
        let mut relabeled = envelope.to_bytes();
        relabeled[5] = 2;
        assert!(matches!(
            kek.unwrap(CONTEXT, &Envelope::from_bytes(&relabeled).unwrap())
                .await,
            Err(KekError::Refused)
        ));
        // an algorithm the provider does not use
        let mut other = envelope.to_bytes();
        other[1] = Algorithm::Aes256Gcm as u8;
        assert!(matches!(
            kek.unwrap(CONTEXT, &Envelope::from_bytes(&other).unwrap())
                .await,
            Err(KekError::WrongAlgorithm { .. })
        ));
    }

    #[tokio::test]
    async fn two_wraps_of_one_secret_differ() {
        let kek = MemoryKek::generate();
        let first = kek.wrap(CONTEXT, b"material").await.unwrap();
        let second = kek.wrap(CONTEXT, b"material").await.unwrap();
        assert_ne!(first.nonce(), second.nonce());
        assert_ne!(first.sealed(), second.sealed());
    }

    #[tokio::test]
    async fn rotation_keeps_old_envelopes_open_until_they_are_rewrapped_and_the_key_retired() {
        let kek = MemoryKek::generate();
        let old = kek.wrap(CONTEXT, b"material").await.unwrap();
        assert_eq!(kek.rotate().await.unwrap(), 2);
        assert_eq!(kek.current_version(), 2);

        // the old envelope still opens, and a new wrap is under the new key
        assert_eq!(
            kek.unwrap(CONTEXT, &old).await.unwrap().expose(),
            b"material"
        );
        assert_eq!(kek.wrap(CONTEXT, b"new").await.unwrap().kek_version(), 2);

        let moved = kek.rewrap(CONTEXT, &old).await.unwrap();
        assert_eq!(moved.kek_version(), 2);
        assert_eq!(
            kek.unwrap(CONTEXT, &moved).await.unwrap().expose(),
            b"material"
        );
        // rewrapping what is already current changes nothing
        assert_eq!(kek.rewrap(CONTEXT, &moved).await.unwrap(), moved);

        // with version 1 retired the moved envelope opens and the stale one does not
        kek.retire(1);
        assert_eq!(
            kek.unwrap(CONTEXT, &moved).await.unwrap().expose(),
            b"material"
        );
        assert!(matches!(
            kek.unwrap(CONTEXT, &old).await,
            Err(KekError::UnknownVersion(1))
        ));
    }
}
