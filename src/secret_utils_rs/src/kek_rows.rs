//! Opaque byte secrets kept as KEK envelopes in rows of a SQLite table: the logic of the browser's
//! `SecretStore`, generic over the database and the key-encryption key so a native test can run it
//! over `sqlite_rs::Database` and [`MemoryKek`](crate::MemoryKek).
//!
//! Each secret is one row `(service, name, envelope)`, where the envelope is the secret sealed by
//! the KEK and bound to its own `(service, name)` (the envelope's context). A row copied to
//! another name therefore refuses to open, and the table by itself holds nothing readable. The
//! statements are generated from `kek_rows/sqlite`.

use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;

use crate::Envelope;
use crate::KekProvider;
use crate::SecretsError;
use crate::validate_name;

include!("kek_rows/sqlite/gen.rs");

pub(crate) struct KekStore<D, K> {
    db: D,
    kek: K,
}

/// What an envelope is bound to: its row's address. A name holds no `/` (see `validate_name`), so
/// two addresses never share a context.
fn context(service: &str, name: &str) -> Vec<u8> {
    format!("secret_utils_rs/kek_secret/{service}/{name}").into_bytes()
}

fn storage(error: SqlError) -> SecretsError {
    SecretsError::Storage(error.to_string())
}

impl<D: SqliteDb, K: KekProvider> KekStore<D, K> {
    /// The database must already hold [`MIGRATIONS`] under [`MIGRATION_TABLE`].
    pub(crate) fn new(db: D, kek: K) -> Self {
        Self { db, kek }
    }

    pub(crate) async fn get_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>, SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let (row_service, row_name) = (service.to_owned(), name.to_owned());
        let sealed = self
            .db
            .read(|snapshot| {
                Box::pin(async move { get_envelope(snapshot, row_service, row_name).await })
            })
            .await
            .map_err(storage)?;
        let Some(sealed) = sealed else {
            return Ok(None);
        };
        let envelope = Envelope::from_bytes(&sealed)
            .map_err(|err| SecretsError::Corrupt(format!("{service}/{name}: {err}")))?;
        let secret = self
            .kek
            .unwrap(&context(service, name), &envelope)
            .await
            .map_err(|err| SecretsError::Crypto(format!("{service}/{name}: {err}")))?;
        Ok(Some(secret.expose().to_vec()))
    }

    pub(crate) async fn set_secret(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<(), SecretsError> {
        let sealed = self.seal(service, name, secret).await?;
        let (row_service, row_name) = (service.to_owned(), name.to_owned());
        self.db
            .write(|tx| {
                Box::pin(async move {
                    put_envelope(tx, row_service, row_name, sealed).await?;
                    Ok::<_, SqlError>(())
                })
            })
            .await
            .map_err(storage)
    }

    pub(crate) async fn delete_secret(
        &self,
        service: &str,
        name: &str,
    ) -> Result<bool, SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let (row_service, row_name) = (service.to_owned(), name.to_owned());
        self.db
            .write(|tx| {
                Box::pin(async move {
                    let done = delete_envelope(tx, row_service, row_name).await?;
                    Ok::<_, SqlError>(done.rows_affected > 0)
                })
            })
            .await
            .map_err(storage)
    }

    /// Two callers racing on an absent entry both seal a fresh secret and the first insert wins;
    /// both then read the winner back, so they agree on one value.
    pub(crate) async fn get_or_create_secret(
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
        let mut fresh = zeroize::Zeroizing::new(vec![0u8; len]);
        getrandom::fill(&mut fresh).expect("the platform has entropy");
        let sealed = self.seal(service, name, &fresh).await?;
        let (row_service, row_name) = (service.to_owned(), name.to_owned());
        self.db
            .write(|tx| {
                Box::pin(async move {
                    put_envelope_if_absent(tx, row_service, row_name, sealed).await?;
                    Ok::<_, SqlError>(())
                })
            })
            .await
            .map_err(storage)?;
        Ok(self
            .get_secret(service, name)
            .await?
            .expect("the entry was inserted above and nothing deletes it here"))
    }

    async fn seal(
        &self,
        service: &str,
        name: &str,
        secret: &[u8],
    ) -> Result<Vec<u8>, SecretsError> {
        validate_name(service)?;
        validate_name(name)?;
        let envelope = self
            .kek
            .wrap(&context(service, name), secret)
            .await
            .map_err(|err| SecretsError::Crypto(format!("{service}/{name}: {err}")))?;
        Ok(envelope.to_bytes())
    }
}

#[cfg(test)]
mod tests {
    use sqlite_rs::test_support::TestDb;

    use super::*;
    use crate::MemoryKek;

    async fn store() -> (TestDb, KekStore<sqlite_rs::Database, MemoryKek>) {
        let db = sqlite_rs::test_support::db(&[]).expect("the test database opens");
        db.apply_migrations(MIGRATION_TABLE, MIGRATIONS)
            .await
            .expect("the secret rows' schema applies");
        let store = KekStore::new((*db).clone(), MemoryKek::generate());
        (db, store)
    }

    #[tokio::test]
    async fn a_secret_round_trips_and_overwrites() {
        let (_db, store) = store().await;
        assert_eq!(store.get_secret("svc", "a").await.unwrap(), None);
        store.set_secret("svc", "a", b"one").await.unwrap();
        assert_eq!(store.get_secret("svc", "a").await.unwrap().unwrap(), b"one");
        store.set_secret("svc", "a", b"two").await.unwrap();
        assert_eq!(store.get_secret("svc", "a").await.unwrap().unwrap(), b"two");
        assert_eq!(store.get_secret("svc", "b").await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_table_holds_no_plaintext() {
        let (db, store) = store().await;
        store
            .set_secret("svc", "a", b"plainly-visible-marker")
            .await
            .unwrap();
        let sealed = db
            .read(|snapshot| {
                Box::pin(async move { get_envelope(snapshot, "svc".into(), "a".into()).await })
            })
            .await
            .unwrap()
            .unwrap();
        assert!(
            !sealed
                .windows(b"plainly-visible-marker".len())
                .any(|window| window == b"plainly-visible-marker")
        );
    }

    #[tokio::test]
    async fn a_row_moved_to_another_address_refuses_to_open() {
        let (db, store) = store().await;
        store.set_secret("svc", "a", b"one").await.unwrap();
        let sealed = db
            .read(|snapshot| {
                Box::pin(async move { get_envelope(snapshot, "svc".into(), "a".into()).await })
            })
            .await
            .unwrap()
            .unwrap();
        db.write(|tx| {
            Box::pin(async move {
                put_envelope(tx, "svc".into(), "b".into(), sealed).await?;
                Ok::<_, SqlError>(())
            })
        })
        .await
        .unwrap();
        assert!(matches!(
            store.get_secret("svc", "b").await,
            Err(SecretsError::Crypto(_))
        ));
    }

    #[tokio::test]
    async fn delete_reports_presence_and_is_repeatable() {
        let (_db, store) = store().await;
        store.set_secret("svc", "a", b"one").await.unwrap();
        assert!(store.delete_secret("svc", "a").await.unwrap());
        assert_eq!(store.get_secret("svc", "a").await.unwrap(), None);
        assert!(!store.delete_secret("svc", "a").await.unwrap());
    }

    #[tokio::test]
    async fn get_or_create_is_stable_and_reading_never_creates() {
        let (_db, store) = store().await;
        assert_eq!(store.get_secret("svc", "k").await.unwrap(), None);
        let first = store.get_or_create_secret("svc", "k", 32).await.unwrap();
        assert_eq!(first.len(), 32);
        assert_eq!(
            store.get_or_create_secret("svc", "k", 32).await.unwrap(),
            first
        );
        assert_eq!(store.get_secret("svc", "k").await.unwrap().unwrap(), first);
        assert!(store.get_or_create_secret("svc", "z", 0).await.is_err());
    }

    #[tokio::test]
    async fn names_are_validated_like_the_native_store() {
        let (_db, store) = store().await;
        for bad in ["", "a/b", "sp ace"] {
            assert!(matches!(
                store.get_secret(bad, "n").await,
                Err(SecretsError::InvalidName(_))
            ));
            assert!(matches!(
                store.set_secret("s", bad, b"x").await,
                Err(SecretsError::InvalidName(_))
            ));
        }
    }
}
