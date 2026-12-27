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

use super::*;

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
    let (mirrors, mirrors_stop) = InventoryMirrors::boot(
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
    assert!(
        mirrors
            .pin_reservation(&inventory, 256, 257 * 42)
            .await?
            .is_none()
    );
    assert!(
        mirrors
            .pin_reservation(&inventory, 257, 257 * 42 - 1)
            .await?
            .is_none()
    );
    let reserved = mirrors
        .pin_reservation(&inventory, 257, 257 * 42)
        .await?
        .unwrap();
    assert_eq!(reserved.bytes(), 257 * 42);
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

/// Discovery holds an interest in each selected inventory, and an interest wakes for every move of
/// the hive's Hub, whatever document it is about. An inventory is enqueued when its interest is
/// taken. A wake that finds it as ready as it was must not enqueue it again, or the worker's read
/// of it (a move of the Hub) is its own next wake and the node reads the inventory in a loop; and
/// neither must one that finds it ready again with nothing new in it, which is what a document
/// whose machine starts again looks like.
#[tokio::test(flavor = "multi_thread")]
async fn a_selected_inventory_is_enqueued_once_while_nothing_in_it_moves() -> Res<()> {
    let runtime = Arc::new(sqlite_rs::SqliteRuntime::new(Default::default()));
    let hive = crate::test_hive::TestHive::open(&runtime, 122).await;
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
            capability: CapId::from_bytes([123; 16]),
        },
    })
    .await?;
    let inventory = hive.create_doc().await;
    // ready before discovery sees it, so that it never becomes ready under the test
    let held = hive
        .hive
        .get_doc(
            &big_cabinet::hive::document_id(&inventory)?,
            big_hive::OpenOptions::default(),
        )
        .await?;
    held.ready().await.expect("the hive is running");
    let queue = crate::work_queue::WorkQueue::new(sql.clone()).await?;
    let (mirrors, mirrors_stop) = InventoryMirrors::boot(
        sql.clone(),
        blobs.service,
        hive.parts().await,
        Arc::clone(&hive.hive),
        hive.acting.clone(),
        queue.clone(),
    )
    .await?;
    let datum_set = Arc::new(
        big_cabinet::index::DatumSetStore::new(
            runtime.ephemeral(&[])?,
            Arc::new(big_cabinet::SchemaRepo::open(Vec::new()).expect("the core schemas open")),
        )
        .await?,
    );
    let (policy, policy_changes) = watch::channel(0);
    let (stop, tasks) = service_utils_rs::StopToken::new();
    mirrors.start_discovery(&tasks, datum_set, sql.clone(), policy_changes);
    let mut wakes = mirrors.discovery_wakes.subscribe();
    mirrors
        .select_inventory(inventory.clone(), "test".into())
        .await?;

    // The selection enqueued the inventory once and discovery enqueues it again when it takes its
    // interest: the second generation is the interest being held.
    loop {
        let changed = queue.changed.notified();
        if matches!(queue.next().await?, Some((_, generation)) if generation >= 2) {
            break;
        }
        changed.await;
    }
    // Taking the interest starts a catch-up of the inventory: it is not ready until that ends,
    // and is ready again with nothing new in it. Nothing touches the inventory after that, so it
    // stays ready. Each move of the Hub below is waited for, so the wake of every one but the
    // last has been handled when the loop ends: discovery has seen the inventory become ready
    // again, and then as ready as it was.
    held.ready().await.expect("the hive is running");
    for _ in 0..4 {
        hive.create_doc().await;
        wakes.changed().await?;
    }
    assert_eq!(
        queue.next().await?,
        Some((inventory.clone(), 2)),
        "an inventory with nothing new in it was enqueued again"
    );

    drop(held);
    stop.stop().await;
    mirrors_stop.stop().await;
    blobs_stop.stop().await;
    drop(policy);
    hive.shutdown().await;
    Ok(())
}
