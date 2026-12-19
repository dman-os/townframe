//! The browser's [`SecretStore`]: the surface of the native keyring store (the same four methods,
//! by `(service, name)`), over rows of the node's [`WebDb`] sealed by a [`WebCryptoKek`].
//!
//! Only construction differs from native: a keyring is booted from the platform, while here the
//! caller hands over the database the rows live in and the key that seals them.

use send_wrapper::SendWrapper;
use sqlite_rs::WebDb;

use crate::Res;
use crate::SecretsError;
use crate::WebCryptoKek;
use crate::kek_rows;
use crate::kek_rows::KekStore;

pub struct SecretStore {
    // The key's JS handles are bound to this thread, which makes its futures `!Send`; a wasm32
    // build without atomics has the one thread, and `SendWrapper` panics on a use from any other
    // instead of being unsound. That is what lets callers hold this where the native store's
    // `Send` futures are required.
    inner: SendWrapper<KekStore<WebDb, WebCryptoKek>>,
}

impl SecretStore {
    /// Bring `db` to the schema of the secret rows and keep secrets in it, sealed by `kek`.
    pub async fn open(db: WebDb, kek: WebCryptoKek) -> Result<Self, SecretsError> {
        db.apply_migrations(kek_rows::MIGRATION_TABLE, kek_rows::MIGRATIONS)
            .await
            .map_err(|err| SecretsError::Storage(err.to_string()))?;
        Ok(Self {
            inner: SendWrapper::new(KekStore::new(db, kek)),
        })
    }

    /// Read an opaque secret. Missing entries are returned as `None`.
    pub async fn get_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>, SecretsError> {
        SendWrapper::new(self.inner.get_secret(service, name)).await
    }

    /// Persist an opaque secret, replacing an existing value for the entry.
    pub async fn set_secret(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<(), SecretsError> {
        SendWrapper::new(self.inner.set_secret(service, name, secret)).await
    }

    /// Remove an entry. Returns whether it existed; deleting an absent entry is not an error.
    pub async fn delete_secret(&self, service: &str, name: &str) -> Result<bool, SecretsError> {
        SendWrapper::new(self.inner.delete_secret(service, name)).await
    }

    /// Return an existing opaque secret or create a random secret of `len` bytes when the entry
    /// is absent.
    pub async fn get_or_create_secret(
        &self,
        service: &str,
        name: &str,
        len: usize,
    ) -> Result<Vec<u8>, SecretsError> {
        SendWrapper::new(self.inner.get_or_create_secret(service, name, len)).await
    }

    /// Nothing runs in the background, so there is nothing to stop; the native store tears its
    /// keyring down here.
    pub async fn stop(self) -> Res<()> {
        Ok(())
    }
}
