//! The operating-system keyring store of opaque byte secrets.

use std::sync::Arc;

use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::expect_tags::ERROR_TOKIO;
use utils_rs::hash::decode_base58_multibase;
use utils_rs::hash::encode_base58_multibase;
use utils_rs::prelude::eyre;

use crate::Res;
use crate::SecretsError;
use crate::validate_name;

#[cfg(target_os = "linux")]
use crate::systemd_credentials;

/// Durable Linux keyrings only. Neither the session keyring nor the test mock can be pinned.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinuxBackend {
    SecretService,
    SystemdCreds,
}

#[cfg(target_os = "linux")]
impl std::fmt::Display for LinuxBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::SecretService => "secret-service",
            Self::SystemdCreds => "systemd-creds",
        })
    }
}

#[cfg(target_os = "linux")]
impl std::str::FromStr for LinuxBackend {
    type Err = &'static str;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "secret-service" => Ok(Self::SecretService),
            "systemd-creds" => Ok(Self::SystemdCreds),
            _ => Err(
                "expected a persistent Linux credential backend: secret-service or systemd-creds",
            ),
        }
    }
}

#[cfg(target_os = "linux")]
impl LinuxBackend {
    /// The backend's store, or the in-memory mock [`SecretStore::boot`] gives a test. The mock
    /// stands in for Secret Service; systemd-creds is then unavailable, so a test can see that a
    /// pin to it never falls back.
    fn connect(self) -> Res<Arc<keyring_core::CredentialStore>> {
        if !SecretStore::MOCKED {
            return self.connect_platform();
        }
        match self {
            Self::SecretService => Ok(SecretStore::mock_store()),
            Self::SystemdCreds => eyre::bail!("a test build keeps its secrets in memory"),
        }
    }

    fn connect_platform(self) -> Res<Arc<keyring_core::CredentialStore>> {
        match self {
            Self::SecretService => Ok(zbus_secret_service_keyring_store::Store::new()?),
            Self::SystemdCreds => Ok(systemd_credentials::Store::new(
                systemd_credentials::default_root()?,
            )?),
        }
    }

    fn resolve(
        pinned: Option<Self>,
        mut open: impl FnMut(Self) -> Res<Arc<keyring_core::CredentialStore>>,
    ) -> Res<(Self, Arc<keyring_core::CredentialStore>)> {
        if let Some(backend) = pinned {
            return open(backend)
                .map(|store| (backend, store))
                .map_err(|error| {
                    error.wrap_err(format!("credential backend {backend} unavailable"))
                });
        }
        match open(Self::SecretService) {
            Ok(store) => Ok((Self::SecretService, store)),
            Err(first) => open(Self::SystemdCreds)
                .map(|store| (Self::SystemdCreds, store))
                .map_err(|error| error.wrap_err(format!("no persistent credential backend available (secret-service: {first:#}; systemd-creds failed)"))),
        }
    }

    /// Choose once for a new identity. Persist the returned backend with its public id.
    pub async fn select() -> Res<(Self, SecretStore)> {
        let (backend, store) = tokio::task::spawn_blocking(|| Self::resolve(None, Self::connect))
            .await
            .expect(ERROR_TOKIO)?;
        Ok((backend, SecretStore { store: Some(store) }))
    }

    /// Open exactly this backend, even if a different backend is now preferred or available.
    pub async fn open(self) -> Res<SecretStore> {
        self.open_with(Self::connect).await
    }

    /// Open exactly this backend of the platform even where [`Self::open`] would select the
    /// in-memory mock (see [`SecretStore::boot_platform`]).
    pub async fn open_platform(self) -> Res<SecretStore> {
        self.open_with(Self::connect_platform).await
    }

    async fn open_with(
        self,
        connect: fn(Self) -> Res<Arc<keyring_core::CredentialStore>>,
    ) -> Res<SecretStore> {
        let (_, store) = tokio::task::spawn_blocking(move || Self::resolve(Some(self), connect))
            .await
            .expect(ERROR_TOKIO)?;
        Ok(SecretStore { store: Some(store) })
    }
}

/// Standalone storage for opaque byte secrets in an operating-system keyring.
pub struct SecretStore {
    store: Option<Arc<keyring_core::CredentialStore>>,
}

impl SecretStore {
    const MOCKED: bool = cfg!(test) || cfg!(feature = "test-support");

    /// The one in-memory store every test in this process shares.
    fn mock_store() -> Arc<keyring_core::CredentialStore> {
        static TEST_STORE: std::sync::LazyLock<Arc<keyring_core::mock::Store>> =
            std::sync::LazyLock::new(|| {
                keyring_core::mock::Store::new().expect("the in-memory keyring opens")
            });
        tracing::warn!("using in-memory keyring store");
        Arc::clone(&TEST_STORE) as _
    }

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
        if Self::MOCKED {
            Ok(Self::mock_store())
        } else {
            Self::open_platform_store().await
        }
    }

    #[cfg(target_os = "linux")]
    fn platform_store() -> Res<Arc<keyring_core::CredentialStore>> {
        // Generic callers only. Persistent nodes use LinuxBackend directly, never this fallback.
        match LinuxBackend::resolve(None, LinuxBackend::connect_platform) {
            Ok((backend, store)) => {
                tracing::info!(%backend, "using Linux keyring store");
                Ok(store)
            }
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "using kernel keyring store; secrets will not survive a reboot"
                );
                linux_keyutils_keyring_store::Store::new()
                    .map(|store| store as Arc<keyring_core::CredentialStore>)
                    .map_err(|error| eyre::eyre!(error).wrap_err("kernel keyring unavailable"))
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

    #[cfg(target_os = "linux")]
    #[test]
    fn credential_backend_selection_is_only_for_new_nodes() -> Res<()> {
        use LinuxBackend::*;
        let mut attempts = Vec::new();
        let mut open = |backend| {
            attempts.push(backend);
            match backend {
                SecretService => eyre::bail!("no session bus"),
                SystemdCreds => {
                    Ok(keyring_core::mock::Store::new()? as Arc<keyring_core::CredentialStore>)
                }
            }
        };
        let (backend, _) = LinuxBackend::resolve(None, &mut open)?;
        assert_eq!(backend, SystemdCreds);
        let (backend, _) = LinuxBackend::resolve(Some(backend), &mut open)?;
        assert_eq!(backend, SystemdCreds);
        let error = LinuxBackend::resolve(Some(SecretService), &mut open).unwrap_err();
        assert!(format!("{error:#}").contains("secret-service"));
        assert_eq!(
            attempts,
            [SecretService, SystemdCreds, SystemdCreds, SecretService]
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn credential_backend_never_selects_a_session_store() {
        let error = LinuxBackend::resolve(None, |_| eyre::bail!("offline")).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("secret-service") && message.contains("systemd-creds"));
        assert!("kernel".parse::<LinuxBackend>().is_err());
        assert!("mock".parse::<LinuxBackend>().is_err());
    }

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
