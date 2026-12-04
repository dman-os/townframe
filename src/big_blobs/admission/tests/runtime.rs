use super::*;
use automerge::transaction::Transactable;
use big_cabinet_core::authority::AuthorityMessage;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::dmeta::Uuid7;
use futures::future::BoxFuture;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::InlineRoute;
use service_client_core_rs::transport::Transport;
use service_utils_rs::CallOrigin;

struct UnusedAuthority;

impl InlineRoute<AuthorityProtocol> for UnusedAuthority {
    fn route_inline(self: Arc<Self>, _: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async { panic!("inventory runtime does not mint client capabilities") })
    }
}

#[tokio::test]
async fn runtime_drains_257_dirty_pairs_from_one_coalesced_notification() -> Res<()> {
    let runtime = Arc::new(sqlite_rs::SqliteRuntime::new(Default::default()));
    let hive = crate::test_hive::TestHive::open(&runtime, 124).await;
    let sql = hive.sql.clone();
    let (blobs, blobs_stop) = crate::boot(crate::Config {
        upload_hold_grace: None,
        storage: crate::Storage::memory().unwrap(),
        sql: sql.clone(),
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([125; 16]),
        },
    })
    .await?;
    let inventory = hive.create_doc().await;
    State::new(sql.clone()).await?.register(&inventory).await?;
    let parts = hive.parts().await;
    let queue = crate::work_queue::WorkQueue::new(sql.clone()).await?;
    let (mirrors, mirrors_stop) =
        InventoryMirrors::boot(
            sql.clone(),
            blobs.service,
            parts.clone(),
            Arc::clone(&hive.hive),
            hive.acting.clone(),
            queue,
        )
        .await?;
    let mut progress = mirrors.progress.subscribe();
    progress.wait_for(|revision| *revision >= 2).await?;
    assert_eq!(*progress.borrow(), 2);
    assert!(mirrors.admission.dirty().await?.is_empty());

    let pins: BTreeMap<_, _> = (0_u64..257)
        .map(|index| {
            (
                BlobId::new(*blake3::hash(&index.to_le_bytes()).as_bytes()),
                42,
            )
        })
        .collect();
    let part = crate::workers::inventory_part(&inventory);
    let mut tx = parts.begin().await?;
    for digest in pins.keys() {
        parts
            .publish(
                &mut tx,
                (*digest).into(),
                serde_json::json!({"lengthOctets": 42}),
                part.clone(),
            )
            .await?;
    }
    tx.commit().await?;
    assert_eq!(parts.member_count(&part).await?, 257);
    mirrors.admission.pins(&inventory, 1, &pins, true).await?;
    progress.wait_for(|revision| *revision >= 5).await?;
    assert_eq!(*progress.borrow(), 5);
    assert!(mirrors.admission.dirty().await?.is_empty());
    assert_eq!(parts.member_count(&part).await?, 0);
    assert_eq!(
        sql.query(
            "SELECT COUNT(*)
                  , SUM(dirty)
                  , MIN(generation)
                  , MAX(generation)
                  , SUM(bytes)
                  , COUNT(attempt)
               FROM big_blobs_admission_pairs
              WHERE inventory_id = ?",
            (inventory.to_string(),),
        )
        .await?
        .all::<(u64, u64, u64, u64, u64, u64)>()?,
        vec![(257, 0, 1, 1, 0, 0)]
    );
    for digest in pins.keys() {
        assert!(parts.obj_parts((*digest).into()).await?.is_empty());
    }
    mirrors_stop.stop().await;
    blobs_stop.stop().await;
    hive.shutdown().await;
    Ok(())
}
