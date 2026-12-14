//! Local, non-replicated buckets. Only the host constructs a namespace; the guest opens a
//! handle from the component's fixed set and supplies only keys and values thereafter.
use crate::sqlite;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::RoutineUse;
use sqlite_rs::Database;
use std::collections::BTreeMap;
use std::sync::Arc;
use wasm_rt::kv::Bucket;
use wasm_rt::kv::Error;
use wasm_rt::kv::Scope;

const PAGE: usize = 128;
const MAX_KEY: usize = 1024;
const MAX_VALUE: usize = 1024 * 1024;

pub(crate) fn bind(db: &Database, id: &CartridgeId, rights: BTreeMap<&str, &RoutineUse>) -> Scope {
    Scope(Arc::new(
        rights
            .into_iter()
            .map(|(name, access)| {
                let bucket = Local {
                    db: db.clone(),
                    id: id.to_string(),
                    name: name.to_owned(),
                    read: access.read,
                    write: access.write,
                };
                (name.to_owned(), Arc::new(bucket) as Arc<dyn Bucket>)
            })
            .collect(),
    ))
}

struct Local {
    db: Database,
    id: String,
    name: String,
    read: bool,
    write: bool,
}

fn authorize(allowed: bool, key: &str) -> Result<(), Error> {
    if !allowed {
        return Err(Error::Denied);
    }
    if key.len() > MAX_KEY {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn storage(error: sqlite_rs::SqlError) -> Error {
    tracing::error!(%error,"local KV storage failure");
    Error::Unavailable
}

#[async_trait::async_trait]
impl Bucket for Local {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        authorize(self.read, key)?;
        sqlite::kv_get(&self.db, self.id.clone(), self.name.clone(), key.to_owned())
            .await
            .map_err(storage)
    }
    async fn set(&self, key: &str, value: Vec<u8>, if_absent: bool) -> Result<bool, Error> {
        authorize(self.write, key)?;
        if value.len() > MAX_VALUE {
            return Err(Error::Invalid);
        }
        let result = sqlite::kv_set(
            &self.db,
            self.id.clone(),
            self.name.clone(),
            key.to_owned(),
            value,
            !if_absent,
        )
        .await
        .map_err(storage)?;
        Ok(result.rows_affected == 1)
    }
    async fn exists(&self, key: &str) -> Result<bool, Error> {
        authorize(self.read, key)?;
        Ok(
            sqlite::kv_exists(&self.db, self.id.clone(), self.name.clone(), key.to_owned())
                .await
                .map_err(storage)?
                .is_some(),
        )
    }
    async fn delete(&self, key: &str) -> Result<(), Error> {
        authorize(self.write, key)?;
        sqlite::kv_delete(&self.db, self.id.clone(), self.name.clone(), key.to_owned())
            .await
            .map_err(storage)?;
        Ok(())
    }
    async fn list(&self, cursor: Option<u64>) -> Result<(Vec<String>, Option<u64>), Error> {
        if !self.read {
            return Err(Error::Denied);
        }
        let after = cursor
            .unwrap_or_default()
            .try_into()
            .map_err(|_| Error::Invalid)?;
        let mut rows = sqlite::kv_list(
            &self.db,
            self.id.clone(),
            self.name.clone(),
            after,
            (PAGE + 1) as i64,
        )
        .await
        .map_err(storage)?;
        let next = (rows.len() > PAGE).then(|| rows[PAGE - 1].sequence as u64);
        rows.truncate(PAGE);
        Ok((rows.into_iter().map(|r| r.key).collect(), next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use big_cartridges_core::example_cartridge;
    use sqlite_rs::SqliteRuntime;

    fn scope(db: &Database, id: &str, read: bool, write: bool) -> Scope {
        let rights = RoutineUse {
            read,
            write,
            ..Default::default()
        };
        bind(
            db,
            &id.parse().unwrap(),
            BTreeMap::from([("preferences", &rights)]),
        )
    }

    #[tokio::test]
    async fn private_and_durable() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            SqliteRuntime::new(Default::default()).database(
                dir.path().join("test.sqlite"),
                &[],
                "_test",
            )
        };
        let id = example_cartridge!("left");
        {
            let db = open();
            crate::store::migrate(&db).await.unwrap();
            let left = scope(&db, id, true, true);
            assert!(matches!(left.open("credentials"), Err(Error::Denied)));
            let a = left.open("preferences").unwrap();
            let b = scope(&db, example_cartridge!("right"), true, true)
                .open("preferences")
                .unwrap();
            a.set("k", vec![0, 255], false).await.unwrap();
            assert_eq!(b.get("k").await.unwrap(), None);
            b.set("k", vec![], false).await.unwrap();
            assert_eq!(b.get("k").await.unwrap(), Some(vec![]));
            for _ in 0..2 {
                b.delete("k").await.unwrap();
            }
            assert!(!b.exists("k").await.unwrap());
            let r = scope(&db, id, true, false).open("preferences").unwrap();
            assert!(r.exists("k").await.unwrap());
            assert_eq!(r.set("k", vec![], false).await, Err(Error::Denied));
            assert_eq!(r.delete("k").await, Err(Error::Denied));
            let w = scope(&db, id, false, true).open("preferences").unwrap();
            w.set("other", vec![], false).await.unwrap();
            assert_eq!(w.get("k").await, Err(Error::Denied));
            assert_eq!(w.exists("k").await, Err(Error::Denied));
            assert!(matches!(w.list(None).await, Err(Error::Denied)));
        }
        let db = open();
        crate::store::migrate(&db).await.unwrap();
        let a = scope(&db, id, true, true).open("preferences").unwrap();
        assert_eq!(a.get("k").await.unwrap(), Some(vec![0, 255]));
    }

    #[tokio::test]
    async fn conditional_insert_and_bounded_pages() {
        let db = sqlite_rs::test_support::db(crate::sqlite::MIGRATIONS).unwrap();
        let bucket = scope(&db, example_cartridge!("test"), true, true)
            .open("preferences")
            .unwrap();
        let (a, b) = tokio::join!(
            bucket.set("first", vec![1], true),
            bucket.set("first", vec![2], true)
        );
        assert_ne!(a.unwrap(), b.unwrap());
        assert_eq!(
            bucket.get("first").await.unwrap(),
            Some(vec![if a.unwrap() { 1 } else { 2 }])
        );
        assert!(
            bucket
                .set("large", vec![0; MAX_VALUE + 1], false)
                .await
                .is_err()
        );
        assert!(
            bucket
                .set(&"k".repeat(MAX_KEY + 1), vec![], false)
                .await
                .is_err()
        );
        for i in 0..PAGE {
            bucket.set(&i.to_string(), vec![], false).await.unwrap();
        }
        let (keys, cursor) = bucket.list(None).await.unwrap();
        assert_eq!(keys.len(), PAGE);
        bucket.delete("first").await.unwrap();
        assert_eq!(
            bucket.list(Some(cursor.unwrap())).await.unwrap(),
            (vec![(PAGE - 1).to_string()], None)
        );
    }
}
