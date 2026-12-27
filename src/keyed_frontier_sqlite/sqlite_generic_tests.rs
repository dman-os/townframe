use big_sync_core::keyed_frontier::FrontierReadLimits;

use super::*;
use crate::open_sqlite_reader_with_byte_budget;

#[derive(Clone)]
struct Bytes;
impl SqliteFrontierCodec for Bytes {
    type Key = String;
    type Value = String;
    fn encode_key(&self, value: &String) -> Vec<u8> {
        value.as_bytes().to_vec()
    }
    fn decode_key(&self, value: &[u8]) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(String::from_utf8(value.to_vec())?)
    }
    fn encode_value(&self, value: &String) -> Vec<u8> {
        value.as_bytes().to_vec()
    }
    fn decode_value(
        &self,
        value: &[u8],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(String::from_utf8(value.to_vec())?)
    }
}

#[derive(Clone)]
struct Namespaced;
impl SqliteFrontierCodec for Namespaced {
    type Key = String;
    type Value = String;
    fn encode_key(&self, value: &String) -> Vec<u8> {
        value.as_bytes().to_vec()
    }
    fn decode_key(&self, value: &[u8]) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(String::from_utf8(value.to_vec())?)
    }
    fn encode_value(&self, value: &String) -> Vec<u8> {
        value.as_bytes().to_vec()
    }
    fn decode_value(
        &self,
        value: &[u8],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(String::from_utf8(value.to_vec())?)
    }
    fn namespace(&self, key: &String) -> Option<Vec<u8>> {
        Some(key.as_bytes()[..1].to_vec())
    }
}

#[tokio::test]
async fn transaction_roundtrip_and_rollback() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier = SqliteKeyedFrontier::new(sql, "test", Bytes, Arc::new(Notify::new())).await?;
    let mut tx = frontier.begin().await?;
    tx.put("a".into(), "one".into()).await?;
    let revision = tx.commit().await?;
    assert_eq!(revision, 1);
    let mut tx = frontier.begin().await?;
    assert_eq!(tx.get(&"a".into()).await?, Some("one".into()));
    tx.delete("a".into()).await?;
    tx.rollback().await?;
    let mut tx = frontier.begin().await?;
    assert_eq!(tx.get(&"a".into()).await?, Some("one".into()));
    Ok(())
}

#[tokio::test]
async fn replay_boundary_precedes_live_entries() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier = SqliteKeyedFrontier::new(sql, "replay", Bytes, Arc::new(Notify::new())).await?;
    let mut reader = frontier
        .open(SqliteFrontierSelector::All { after: 0 })
        .await?;
    assert!(matches!(
        reader.next(FrontierReadLimits::default()).await?,
        big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { .. }
    ));
    let mut tx = frontier.begin().await?;
    tx.put("live".into(), "value".into()).await?;
    tx.commit().await?;
    let read = reader.next(FrontierReadLimits::default()).await?;
    assert!(
        matches!(read, big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } if entries.len() == 1)
    );
    Ok(())
}

#[tokio::test]
async fn exact_key_and_empty_selectors_are_isolated() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier =
        SqliteKeyedFrontier::new(sql, "selectors", Bytes, Arc::new(Notify::new())).await?;
    let mut tx = frontier.begin().await?;
    tx.put("a".into(), "A".into()).await?;
    tx.put("b".into(), "B".into()).await?;
    tx.commit().await?;
    let mut keys = BTreeMap::new();
    keys.insert("a".to_string(), 0);
    let mut reader = frontier.open(SqliteFrontierSelector::Keys(keys)).await?;
    assert!(
        matches!(reader.next(FrontierReadLimits::default()).await?, big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } if entries.iter().all(|entry| entry.key == "a"))
    );
    let mut empty = frontier
        .open(SqliteFrontierSelector::Keys(BTreeMap::new()))
        .await?;
    let mut replay_complete = false;
    for _ in 0..2 {
        match empty.next(FrontierReadLimits::default()).await? {
            big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } => {
                assert!(entries.is_empty());
            }
            big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { .. } => {
                replay_complete = true;
                break;
            }
        }
    }
    assert!(replay_complete);
    Ok(())
}

#[tokio::test]
async fn namespace_selector_honors_lower_bound_and_empty() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier =
        SqliteKeyedFrontier::new(sql, "namespaces", Namespaced, Arc::new(Notify::new())).await?;
    let mut tx = frontier.begin().await?;
    tx.put("a1".into(), "A".into()).await?;
    tx.put("b1".into(), "B".into()).await?;
    tx.commit().await?;
    let mut tx = frontier.begin().await?;
    tx.put("a2".into(), "A2".into()).await?;
    tx.commit().await?;
    let mut namespaces = BTreeMap::new();
    namespaces.insert(vec![b'a'], 1);
    let mut reader = frontier
        .open(SqliteFrontierSelector::Namespaces(namespaces))
        .await?;
    assert!(
        matches!(reader.next(FrontierReadLimits::default()).await?, big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } if entries.iter().all(|entry| entry.key == "a2"))
    );
    let mut empty = frontier
        .open(SqliteFrontierSelector::Namespaces(BTreeMap::new()))
        .await?;
    let mut replay_complete = false;
    for _ in 0..2 {
        match empty.next(FrontierReadLimits::default()).await? {
            big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } => {
                assert!(entries.is_empty());
            }
            big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { .. } => {
                replay_complete = true;
                break;
            }
        }
    }
    assert!(replay_complete);
    Ok(())
}

#[tokio::test]
async fn caller_transaction_and_empty_progress_are_atomic() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier =
        SqliteKeyedFrontier::new(sql.clone(), "atomic", Bytes, Arc::new(Notify::new())).await?;
    Sql::new("CREATE TABLE side (key TEXT PRIMARY KEY)")
        .execute(&sql)
        .await
        .map_err(backend)?;
    let mut tx = frontier.begin().await?;
    {
        let context = tx.context_mut();
        let mut insert = Sql::new("INSERT INTO side(key) VALUES (");
        insert.bind("ok").push(")");
        insert.execute(context).await.map_err(backend)?;
    }
    tx.put("ok".into(), "value".into()).await?;
    tx.commit().await?;
    assert_eq!(
        Sql::new("SELECT key FROM side")
            .query(&sql)
            .await
            .and_then(sqlite_rs::ResultSet::one::<String>)
            .map_err(backend)?,
        "ok"
    );
    let mut reader = frontier
        .open(SqliteFrontierSelector::All { after: 0 })
        .await?;
    assert!(matches!(
        reader.next(FrontierReadLimits::default()).await?,
        big_sync_core::keyed_frontier::FrontierRead::Entries { entries, through }
            if through == 1 && entries.len() == 1 && entries[0].key == "ok"
    ));
    assert!(matches!(
        reader.next(FrontierReadLimits::default()).await?,
        big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { through: 1 }
    ));
    let mut empty = frontier.begin().await?;
    let reserved_revision = empty.revision().await?;
    assert_eq!(reserved_revision, 2);
    assert_eq!(empty.commit().await?, reserved_revision);
    match reader.next(FrontierReadLimits::default()).await? {
        big_sync_core::keyed_frontier::FrontierRead::Entries { entries, through } => {
            assert!(entries.is_empty());
            assert_eq!(through, reserved_revision);
        }
        big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { .. } => {
            panic!("replay boundary emitted more than once")
        }
    }
    Ok(())
}

#[tokio::test]
async fn arbitrary_cursor_reads_do_not_advance_frontier() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier = SqliteKeyedFrontier::new(sql, "cursor", Bytes, Arc::new(Notify::new())).await?;
    let mut tx = frontier.begin().await?;
    tx.put("a".into(), "one".into()).await?;
    assert_eq!(tx.commit().await?, 1);
    let mut reader = frontier
        .open(SqliteFrontierSelector::All { after: 1 })
        .await?;
    assert!(matches!(
        reader.next(FrontierReadLimits::default()).await?,
        big_sync_core::keyed_frontier::FrontierRead::ReplayComplete { through: 1 }
    ));
    let mut tx = frontier.begin().await?;
    assert_eq!(tx.revision().await?, 2);
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn replacement_then_delete_keeps_other_keys_intact() -> KeyedFrontierResult<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier =
        SqliteKeyedFrontier::new(sql, "collapse", Bytes, Arc::new(Notify::new())).await?;
    let mut tx = frontier.begin().await?;
    tx.put("a".into(), "old".into()).await?;
    tx.put("b".into(), "keep".into()).await?;
    tx.commit().await?;
    let mut tx = frontier.begin().await?;
    tx.put("a".into(), "new".into()).await?;
    tx.delete("a".into()).await?;
    tx.commit().await?;
    let mut reader = frontier
        .open(SqliteFrontierSelector::All { after: 0 })
        .await?;
    let read = reader.next(FrontierReadLimits::default()).await?;
    assert!(
        matches!(read, big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. }
        if entries.iter().any(|entry| entry.key == "a" && entry.value.is_none())
            && entries.iter().any(|entry| entry.key == "b" && entry.value.as_deref() == Some("keep")))
    );
    Ok(())
}

/// The byte budget bounds the page rather than being dropped, and the first entry is
/// taken even when it alone exceeds it.
#[tokio::test]
async fn a_byte_budget_bounds_the_page_and_always_takes_the_first_entry() -> KeyedFrontierResult<()>
{
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let frontier = SqliteKeyedFrontier::new(sql, "budget", Bytes, Arc::new(Notify::new())).await?;
    // One entry per revision, each with 100 bytes of payload. `row_byte_cost` charges 32
    // bytes of header plus the key and payload, so every entry costs 133 bytes.
    for key in ["a", "b", "c"] {
        let mut tx = frontier.begin().await?;
        tx.put(key.into(), "x".repeat(100)).await?;
        tx.commit().await?;
    }
    let limits = FrontierReadLimits {
        max_entries: std::num::NonZeroUsize::new(8).expect("literal is non-zero"),
    };

    // Larger than one entry, smaller than two: the page stops at the second.
    let mut reader = open_sqlite_reader_with_byte_budget(
        frontier.clone(),
        SqliteFrontierSelector::All { after: 0 },
        Some(200),
    )
    .await?;
    let page = reader.next(limits).await?;
    let big_sync_core::keyed_frontier::FrontierRead::Entries { entries, through } = page else {
        panic!("a page over existing rows is not a replay-complete read");
    };
    assert_eq!(
        through, 2,
        "the page ends at the revision the budget landed on"
    );
    assert_eq!(
        entries.len(),
        2,
        "the budget stops the page before the third entry"
    );

    // A budget the first entry alone exceeds still takes that entry: a page that returns
    // nothing while rows still match loses the walk's position.
    let mut reader = open_sqlite_reader_with_byte_budget(
        frontier.clone(),
        SqliteFrontierSelector::All { after: 0 },
        Some(1),
    )
    .await?;
    let page = reader.next(limits).await?;
    let big_sync_core::keyed_frontier::FrontierRead::Entries { entries, through } = page else {
        panic!("a page over existing rows is not a replay-complete read");
    };
    assert_eq!(through, 1);
    assert_eq!(entries.len(), 1, "the first entry is always taken");

    // The same rows without a budget come back as one page, so the bound above is the
    // budget's doing rather than an entry limit that was going to stop there anyway.
    let mut reader = frontier
        .open(SqliteFrontierSelector::All { after: 0 })
        .await?;
    let page = reader.next(limits).await?;
    let big_sync_core::keyed_frontier::FrontierRead::Entries { entries, .. } = page else {
        panic!("a page over existing rows is not a replay-complete read");
    };
    assert_eq!(entries.len(), 3);
    Ok(())
}
