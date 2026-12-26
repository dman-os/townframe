# Public API of `secret_utils_rs`

Written by `cargo x guardrails api --package secret_utils_rs --bless`.

External crates in signatures: `keyring_core`.

## secret_utils_rs

```rust
pub use kek::Algorithm;
pub use kek::Envelope;
pub use kek::KekError;
pub use kek::KekProvider;
pub use kek::MemoryKek;
pub use kek::SecretBytes;
pub use kek::WebCryptoKek;

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinuxBackend {
    SecretService,
    SystemdCreds,
}
#[cfg(target_os = "linux")]
impl LinuxBackend {
    pub async fn select() -> Res<(Self, SecretStore)>;
    pub async fn open(self) -> Res<SecretStore>;
    pub async fn open_platform(self) -> Res<SecretStore>;
}
#[cfg(target_os = "linux")]
impl std::fmt::Display for LinuxBackend;
#[cfg(target_os = "linux")]
impl std::str::FromStr for LinuxBackend;

pub type Res<T> = utils_rs::prelude::eyre::Result<T>;

pub struct SecretStore { /* private fields */ }
pub struct SecretStore { /* private fields */ }
impl SecretStore {
    pub async fn boot() -> Res<Self>;
    pub async fn boot_platform() -> Res<Self>;
    pub async fn boot_with_store(
        store: Arc<keyring_core::CredentialStore>,
    ) -> Res<Self>;
    pub async fn get_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>, SecretsError>;
    pub async fn set_secret(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<(), SecretsError>;
    pub async fn delete_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<bool, SecretsError>;
    pub async fn get_or_create_secret(
        &self,
        service: &str,
        name: &str,
        len: usize,
    ) -> Result<Vec<u8>, SecretsError>;
    pub async fn stop(mut self) -> Res<()>;
    pub async fn open(db: WebDb, kek: WebCryptoKek) -> Result<Self, SecretsError>;
    pub async fn get_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>, SecretsError>;
    pub async fn set_secret(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<(), SecretsError>;
    pub async fn delete_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<bool, SecretsError>;
    pub async fn get_or_create_secret(
        &self,
        service: &str,
        name: &str,
        len: usize,
    ) -> Result<Vec<u8>, SecretsError>;
    pub async fn stop(self) -> Res<()>;
}
impl Drop for SecretStore;

#[derive(Debug, thiserror::Error)]
pub enum SecretsError {
    InvalidName(String),
    #[cfg(not(target_arch = "wasm32"))]
    Keyring(keyring_core::Error),
    Corrupt(String),
    Missing(String),
    Storage(String),
    Crypto(String),
}

pub fn decrypt_blob(
    key: &[u8; 32],
    aad: &[u8],
    ciphertext: &[u8],
    nonce: &[u8; 12],
) -> Result<Vec<u8>, SecretsError>;
pub fn encrypt_blob(
    key: &[u8; 32],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; 12]), SecretsError>;
```

## secret_utils_rs::kek

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algorithm {
    Aes256Gcm = 1,
    ChaCha20Poly1305 = 2,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope { /* private fields */ }
impl Envelope {
    pub fn new(
        algorithm: Algorithm,
        kek_version: u32,
        nonce: [u8; NONCE_LEN],
        sealed: Vec<u8>,
    ) -> Self;
    pub fn algorithm(&self) -> Algorithm;
    pub fn kek_version(&self) -> u32;
    pub fn nonce(&self) -> &[u8; NONCE_LEN];
    pub fn sealed(&self) -> &[u8];
    pub fn associated_data(
        algorithm: Algorithm,
        kek_version: u32,
        context: &[u8],
    ) -> Vec<u8>;
    pub fn to_bytes(&self) -> Vec<u8>;
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, KekError>;
}

#[derive(Debug, thiserror::Error)]
pub enum KekError {
    Malformed(&'static str),
    UnknownVersion(u32),
    WrongAlgorithm { expected: Algorithm, found: Algorithm },
    Refused,
    Backend(String),
}

pub trait KekProvider {
    fn current_version(&self) -> u32;
    async fn wrap(&self, context: &[u8], secret: &[u8]) -> Result<Envelope, KekError>;
    async fn unwrap(
        &self,
        context: &[u8],
        envelope: &Envelope,
    ) -> Result<SecretBytes, KekError>;
    async fn rotate(&self) -> Result<u32, KekError>;
    async fn rewrap(
        &self,
        context: &[u8],
        envelope: &Envelope,
    ) -> Result<Envelope, KekError> { .. }
}

pub struct MemoryKek { /* private fields */ }
impl MemoryKek {
    pub fn generate() -> Self;
    pub fn retire(&self, version: u32);
}
impl KekProvider for MemoryKek;

pub struct SecretBytes(_);
impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self;
    pub fn expose(&self) -> &[u8];
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}
impl fmt::Debug for SecretBytes;

pub struct WebCryptoKek { /* private fields */ }
impl WebCryptoKek {
    pub async fn open(database: &str) -> Result<Self, KekError>;
}
impl KekProvider for WebCryptoKek;
```
