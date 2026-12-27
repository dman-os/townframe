//! Secrets on consumer devices (ADR 072).
//!
//! - [`kek`]: key-encryption keys behind the [`KekProvider`] trait: wrap and unwrap of key
//!   material into versioned [`Envelope`]s, with rotation, where the key itself stays in the
//!   platform's keystore. Builds everywhere; its browser backend (`WebCryptoKek`) is on
//!   `wasm32-unknown-unknown`.
//! - [`SecretStore`]: opaque byte secrets. Native: the operating-system keyring. Browser
//!   (`wasm32-unknown-unknown`): rows of a `sqlite_rs::WebDb` sealed by a `WebCryptoKek`, with the
//!   same four methods. The rest of this item describes the keyring store.
//!   Consumers choose their own service and entry names; this crate does not attach meaning to
//!   either value. Keyring calls are synchronous/blocking, so async operations delegate to
//!   `spawn_blocking`. Store teardown happens off any Tokio runtime thread because some keyring
//!   backends own runtime-bound resources.
//! - [`encrypt_blob`] and [`decrypt_blob`]: ChaCha20-Poly1305 under a caller-held key.

#[cfg(any(test, all(target_arch = "wasm32", target_os = "unknown")))]
use sqlite_rs as sqlite_rs_alias;

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::Key;
use chacha20poly1305::KeyInit;
use chacha20poly1305::Nonce;
use chacha20poly1305::aead::Aead;

pub mod kek;
pub use kek::Algorithm;
pub use kek::Envelope;
pub use kek::KekError;
pub use kek::KekProvider;
pub use kek::MemoryKek;
pub use kek::SecretBytes;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use kek::WebCryptoKek;

#[cfg(any(test, all(target_arch = "wasm32", target_os = "unknown")))]
mod kek_rows;

#[cfg(not(target_arch = "wasm32"))]
mod store;
#[cfg(target_os = "linux")]
pub use store::LinuxBackend;
#[cfg(not(target_arch = "wasm32"))]
pub use store::SecretStore;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod web_store;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web_store::SecretStore;

#[cfg(target_os = "linux")]
mod systemd_credentials;

pub type Res<T> = utils_rs::prelude::eyre::Result<T>;

/// Errors surfaced by the keyring and optional local encryption helpers.
#[derive(Debug, thiserror::Error)]
pub enum SecretsError {
    /// A service or entry name contains characters unsupported by the keyring.
    #[error("invalid secret storage name: {0}")]
    InvalidName(String),
    /// The backing keyring store rejected the operation.
    #[error("keyring error: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    Keyring(#[from] keyring_core::Error),
    /// A stored secret could not be decoded.
    #[error("stored secret is corrupt: {0}")]
    Corrupt(String),
    /// A requested secret is not present in the configured store.
    #[error("stored secret is missing: {0}")]
    Missing(String),
    /// The browser store's database rejected a statement.
    #[error("secret table error: {0}")]
    Storage(String),
    /// AEAD encrypt/decrypt failed.
    #[error("crypto error: {0}")]
    Crypto(String),
}

/// Whether `part` can name a service or an entry: the keyring's rule, which the browser store
/// keeps so one caller works on both.
#[cfg(any(not(target_arch = "wasm32"), target_os = "unknown"))]
fn validate_name(part: &str) -> Result<(), SecretsError> {
    let valid = !part.is_empty()
        && part.len() <= 120
        && part
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'));
    if valid {
        Ok(())
    } else {
        Err(SecretsError::InvalidName(part.to_string()))
    }
}

/// Encrypt `plaintext` under a 32-byte key using ChaCha20-Poly1305 and a
/// random 12-byte nonce. `aad` authenticates the caller's metadata without
/// including it in the returned ciphertext. Returns `(ciphertext, nonce)` for
/// the caller to persist alongside its own key metadata.
pub fn encrypt_blob(
    key: &[u8; 32],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; 12]), SecretsError> {
    let cipher = ChaCha20Poly1305::new(Key::from_slice(key));
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).expect("the platform has entropy");
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            chacha20poly1305::aead::Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|err| SecretsError::Crypto(err.to_string()))?;
    Ok((ciphertext, nonce))
}

/// Decrypt `ciphertext` produced by [`encrypt_blob`] with the same key, AAD,
/// and nonce.
pub fn decrypt_blob(
    key: &[u8; 32],
    aad: &[u8],
    ciphertext: &[u8],
    nonce: &[u8; 12],
) -> Result<Vec<u8>, SecretsError> {
    let cipher = ChaCha20Poly1305::new(Key::from_slice(key));
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            chacha20poly1305::aead::Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|err| SecretsError::Crypto(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypt_decrypt_round_trips() -> Res<()> {
        let key = [7u8; 32];
        let plaintext = b"secret material".to_vec();
        let aad = b"tests/encryption";
        let (ciphertext, nonce) = encrypt_blob(&key, aad, &plaintext)?;
        assert_ne!(ciphertext, plaintext);
        assert_eq!(decrypt_blob(&key, aad, &ciphertext, &nonce)?, plaintext);
        Ok(())
    }

    #[test]
    fn decrypt_with_wrong_key_or_tampering_fails() -> Res<()> {
        let key = [7u8; 32];
        let other = [8u8; 32];
        let aad = b"tests/tamper";
        let (ciphertext, nonce) = encrypt_blob(&key, aad, b"secret material")?;
        assert!(decrypt_blob(&other, aad, &ciphertext, &nonce).is_err());

        let mut tampered = ciphertext.clone();
        tampered[0] ^= 0xff;
        assert!(decrypt_blob(&key, aad, &tampered, &nonce).is_err());
        assert!(decrypt_blob(&key, b"wrong-aad", &ciphertext, &nonce).is_err());
        Ok(())
    }
}
