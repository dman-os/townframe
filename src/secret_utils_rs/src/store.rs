//! The operating-system keyring store of opaque byte secrets.

use std::sync::Arc;

use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::expect_tags::ERROR_TOKIO;
use utils_rs::hash::decode_base58_multibase;
use utils_rs::hash::encode_base58_multibase;
use utils_rs::prelude::eyre;

use crate::Res;
use crate::SecretsError;

#[cfg(target_os = "linux")]
use crate::systemd_credentials;

/// Standalone storage for opaque byte secrets in an operating-system keyring.
pub struct SecretStore {
    store: Option<Arc<keyring_core::CredentialStore>>,
}

impl SecretStore {
    fn spawn_drop_thread<T: Send + 'static>(value: T) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || drop(value))
    }

    fn drop_off_runtime<T: Send + 'static>(value: T) {
        Self::spawn_drop_thread(value)
            .join()
            .expect(ERROR_IMPOSSIBLE);
    }

    /// Open the keyring backend: the platform's, or the in-memory mock under `cfg(test)` or the
    /// `test-support` feature.
    pub async fn boot() -> Res<Self> {
        Ok(Self {
            store: Some(Self::resolve_store().await?),
        })
    }

    /// Open the platform keyring even where [`SecretStore::boot`] would select the in-memory
    /// mock. For a test that must look at what a real, separately built binary left in the
    /// platform keyring (the `day` blackbox tests clean up after it this way).
    pub async fn boot_platform() -> Res<Self> {
        Ok(Self {
            store: Some(Self::open_platform_store().await?),
        })
    }

    async fn open_platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        tokio::task::spawn_blocking(Self::platform_store)
            .await
            .expect(ERROR_TOKIO)
    }

    /// Test/bootstrap constructor using an explicitly selected keyring store.
    pub async fn boot_with_store(store: Arc<keyring_core::CredentialStore>) -> Res<Self> {
        Ok(Self { store: Some(store) })
    }

    async fn resolve_store() -> Res<Arc<keyring_core::CredentialStore>> {
        let store: Arc<keyring_core::CredentialStore> =
            if cfg!(test) || cfg!(feature = "test-support") {
                tracing::warn!("using in-memory keyring store");
                static TEST_STORE: tokio::sync::OnceCell<Arc<keyring_core::mock::Store>> =
                    tokio::sync::OnceCell::const_new();
                Arc::clone(
                    TEST_STORE
                        .get_or_try_init(|| async { keyring_core::mock::Store::new() })
                        .await?,
                ) as _
            } else {
                Self::open_platform_store().await?
            };

        Ok(store)
    }

    #[cfg(target_os = "linux")]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        match zbus_secret_service_keyring_store::Store::new() {
            Ok(store) => {
                tracing::info!("using freedesktop Secret Service keyring store");
                Ok(store as Arc<keyring_core::CredentialStore>)
            }
            Err(secret_service_error) => {
                tracing::debug!(
                    ?secret_service_error,
                    "freedesktop Secret Service keyring unavailable"
                );
                match systemd_credentials::default_root().and_then(systemd_credentials::Store::new)
                {
                    Ok(store) => {
                        tracing::info!("using systemd credentials keyring store");
                        Ok(store as Arc<keyring_core::CredentialStore>)
                    }
                    Err(systemd_error) => {
                        tracing::warn!(
                            ?systemd_error,
                            "systemd credentials unavailable, using kernel keyring store; secrets will not survive a reboot"
                        );
                        linux_keyutils_keyring_store::Store::new()
                            .map(|store| store as Arc<keyring_core::CredentialStore>)
                            .map_err(|error| {
                                eyre::eyre!(error).wrap_err("kernel keyring unavailable")
                            })
                    }
                }
            }
        }
    }

    #[cfg(target_os = "android")]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        android_native_keyring_store::Store::new()
            .map(|sec| sec as Arc<keyring_core::CredentialStore>)
            .map_err(|err| eyre::eyre!(err).wrap_err("android keyring unavailable"))
    }

    #[cfg(target_os = "windows")]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        windows_native_keyring_store::Store::new()
            .map(|sec| sec as Arc<keyring_core::CredentialStore>)
            .map_err(|err| eyre::eyre!(err).wrap_err("windows keyring unavailable"))
    }

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        apple_native_keyring_store::keychain::Store::new()
            .map(|sec| sec as Arc<keyring_core::CredentialStore>)
            .map_err(|err| eyre::eyre!(err).wrap_err("apple keychain unavailable"))
    }

    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "windows",
        target_os = "macos",
        target_os = "ios"
    )))]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        eyre::bail!("no keyring backend for this platform")
    }

    fn store(&self) -> Arc<keyring_core::CredentialStore> {
        Arc::clone(self.store.as_ref().expect(ERROR_IMPOSSIBLE))
    }

    /// Read an opaque secret. Missing entries are returned as `None`.
    pub async fn get_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>, SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let service = service.to_string();
        let name = name.to_string();
        let store = self.store();
        tokio::task::spawn_blocking(move || {
            let entry = store.build(&service, &name, None)?;
            match entry.get_password() {
                Ok(secret) => decode_secret(&secret, &service, &name).map(Some),
                Err(keyring_core::Error::NoEntry) => Ok(None),
                Err(err) => Err(SecretsError::from(err)),
            }
        })
        .await
        .expect(ERROR_TOKIO)
    }

    /// Persist an opaque secret, replacing an existing value for the entry.
    pub async fn set_secret(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<(), SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let service = service.to_string();
        let name = name.to_string();
        let encoded = encode_base58_multibase(secret);
        let store = self.store();
        tokio::task::spawn_blocking(move || {
            let entry = store.build(&service, &name, None)?;
            entry.set_password(&encoded).map_err(SecretsError::from)
        })
        .await
        .expect(ERROR_TOKIO)
    }

    /// Remove an entry from the keyring. Returns whether it existed; deleting an absent entry is
    /// not an error, so teardown can be repeated.
    pub async fn delete_secret(&self, service: &str, name: &str) -> Result<bool, SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let service = service.to_string();
        let name = name.to_string();
        let store = self.store();
        tokio::task::spawn_blocking(move || {
            let entry = store.build(&service, &name, None)?;
            match entry.delete_credential() {
                Ok(()) => Ok(true),
                Err(keyring_core::Error::NoEntry) => Ok(false),
                Err(err) => Err(SecretsError::from(err)),
            }
        })
        .await
        .expect(ERROR_TOKIO)
    }

    /// Return an existing opaque secret or create a random secret of `len`
    /// bytes when the entry is absent.
    pub async fn get_or_create_secret(
        &self,
        service: &str,
        name: &str,
        len: usize,
    ) -> Result<Vec<u8>, SecretsError> {
        if len == 0 {
            return Err(SecretsError::Corrupt(
                "secret length must not be zero".into(),
            ));
        }
        if let Some(secret) = self.get_secret(service, name).await? {
            return Ok(secret);
        }
        let mut secret = vec![0; len];
        getrandom::fill(&mut secret).expect(ERROR_IMPOSSIBLE);
        self.set_secret(service, name, &secret).await?;
        Ok(secret)
    }

    /// Stop the keyring store away from the Tokio runtime.
    pub async fn stop(mut self) -> Res<()> {
        let store = self.store.take().expect(ERROR_IMPOSSIBLE);
        tokio::task::spawn_blocking(move || Self::drop_off_runtime(store))
            .await
            .expect(ERROR_TOKIO);
        Ok(())
    }
}

fn decode_secret(secret: &str, service: &str, name: &str) -> Result<Vec<u8>, SecretsError> {
    decode_base58_multibase(secret)
        .map_err(|err| SecretsError::Corrupt(format!("{service}/{name}: {err}")))
}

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

impl Drop for SecretStore {
    fn drop(&mut self) {
        if let Some(store) = self.store.take() {
            Self::spawn_drop_thread(store);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct AssertDroppedOffRuntime;

    impl Drop for AssertDroppedOffRuntime {
        fn drop(&mut self) {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "keyring store was dropped on a tokio runtime thread"
            );
        }
    }

    #[test]
    fn drop_helper_runs_off_runtime() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            SecretStore::drop_off_runtime(AssertDroppedOffRuntime);
        });
    }

    async fn test_store() -> SecretStore {
        SecretStore::boot().await.expect("mock boot")
    }

    #[tokio::test]
    async fn secret_is_deterministic_per_entry() -> Res<()> {
        let store = test_store().await;
        let first = store
            .get_or_create_secret("tests", "deterministic", 32)
            .await?;
        let second = store
            .get_or_create_secret("tests", "deterministic", 32)
            .await?;
        assert_eq!(first, second);
        Ok(())
    }

    #[tokio::test]
    async fn a_deleted_secret_is_gone_and_deleting_twice_is_fine() -> Res<()> {
        let store = test_store().await;
        store.get_or_create_secret("tests", "doomed", 32).await?;
        assert!(store.delete_secret("tests", "doomed").await?);
        assert!(store.get_secret("tests", "doomed").await?.is_none());
        assert!(!store.delete_secret("tests", "doomed").await?);
        Ok(())
    }

    #[tokio::test]
    async fn reading_missing_secret_does_not_create_one() -> Res<()> {
        let store = test_store().await;
        assert!(store.get_secret("tests", "read-only").await?.is_none());
        let expected = store.get_or_create_secret("tests", "read-only", 32).await?;
        assert_eq!(
            store.get_secret("tests", "read-only").await?,
            Some(expected)
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_names_are_rejected() {
        let store = test_store().await;
        let error = store
            .get_or_create_secret("bad/name", "key", 32)
            .await
            .unwrap_err();
        assert!(matches!(error, SecretsError::InvalidName(_)));
    }
}
