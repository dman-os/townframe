use super::*;
use automerge::transaction::Transactable;
use big_automata::driver::ObjJob;
use big_automata::driver::SyncBackend as _;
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
use service_utils_rs::StopToken;
use sqlite_rs::SqliteRuntime;

struct UnusedAuthority;

impl InlineRoute<AuthorityProtocol> for UnusedAuthority {
    fn route_inline(self: Arc<Self>, _: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async { panic!("internal blob admission does not use client authority") })
    }
}

pub(super) struct Harness {
    pub backend: BlobSyncBackend,
    pub endpoint: iroh::Endpoint,
    pub mirrors: InventoryMirrors,
    pub stop: StopToken,
    pub hive: crate::test_hive::TestHive,
}

impl Harness {
    pub async fn new() -> Res<Self> {
        Self::boot(None, 101).await
    }

    pub async fn new_with_seed(seed: u8) -> Res<Self> {
        Self::boot(None, seed).await
    }

    pub async fn reopen(path: &std::path::Path) -> Res<Self> {
        Self::boot(Some(path), 101).await
    }

    async fn boot(path: Option<&std::path::Path>, seed: u8) -> Res<Self> {
        // A panic in any task (an iroh protocol handler, a worker) must fail the test, not leave it
        // waiting on a notification the dead task would have sent.
        utils_rs::testing::setup_tracing_once();
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let hive = match path {
            Some(path) => {
                let db = runtime.database(path.join("hive.sqlite"), &[], "fixture_hive_migrations");
                crate::test_hive::TestHive::open_in(db, &[seed]).await
            }
            None => crate::test_hive::TestHive::open(&runtime, seed).await,
        };
        let sql = match path {
            Some(path) => {
                runtime.database(path.join("blob-state.sqlite"), &[], "fixture_migrations")
            }
            None => runtime.ephemeral(&[])?,
        };
        let parts = match path {
            Some(path) => {
                let db = runtime.database(
                    path.join("blob-parts.sqlite"),
                    &[],
                    "fixture_part_migrations",
                );
                hive.parts_in(db, sql.clone()).await
            }
            None => hive.parts(&runtime, sql.clone()).await,
        };
        let (blobs, blob_stop) = crate::boot(crate::Config {
            upload_hold_grace: None,
            storage: match path {
                Some(path) => crate::service::tests::filesystem_storage(path.join("blobs")).await?,
                None => crate::Storage::memory()?,
            },
            sql: sql.clone(),
            authority: Client::new(Transport::direct(
                Arc::new(UnusedAuthority),
                CallOrigin::LocalNode,
            )),
            namespace: Namespace {
                namespace_id: Uuid7::new(),
                capability: CapId::from_bytes([102; 16]),
            },
        })
        .await?;
        let queue = crate::work_queue::WorkQueue::new(sql.clone()).await?;
        let (mirrors, mirror_stop) =
            InventoryMirrors::boot(
                sql,
                blobs.service,
                parts,
                Arc::clone(&hive.hive),
                hive.acting.clone(),
                queue,
            )
            .await?;
        let lookup = iroh::address_lookup::MemoryLookup::default();
        let endpoint_builder = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
            .address_lookup(lookup.clone())
            .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))?
            .relay_mode(iroh::RelayMode::Disabled);
        let endpoint = endpoint_builder.bind().await?;
        let backend = BlobSyncBackend::new(mirrors.clone(), endpoint.clone(), lookup);
        Ok(Self {
            backend,
            endpoint,
            mirrors,
            stop: mirror_stop.then(blob_stop),
            hive,
        })
    }

    pub async fn inventory(&self) -> Res<big_cabinet_core::DocId> {
        let inventory = self.hive.create_doc().await;
        self.mirrors.admission.register(&inventory).await?;
        Ok(inventory)
    }

    pub async fn pin(
        &self,
        inventory: &big_cabinet_core::DocId,
        digest: BlobId,
        length: u64,
    ) -> Res<()> {
        self.mirrors.refresh_authorization(inventory).await?;
        self.mirrors
            .admission
            .pins(inventory, 1, &BTreeMap::from([(digest, length)]), true)
            .await
    }

    pub async fn observe(
        &self,
        inventory: &big_cabinet_core::DocId,
        digest: BlobId,
        _revision: u64,
        present: bool,
    ) -> Res<()> {
        let parts = vec![crate::workers::inventory_part(inventory)];
        if present {
            self.backend
                .for_peer(PeerKey::new(&[103; 32]))
                .record(ObjJob {
                    obj: digest.into(),
                    add: parts,
                    remove: Vec::new(),
                    payload: Some(serde_json::json!({"lengthOctets": 0})),
                })
                .await?;
        } else {
            self.backend
                .for_peer(PeerKey::new(&[103; 32]))
                .record(ObjJob {
                    obj: digest.into(),
                    add: Vec::new(),
                    remove: parts,
                    payload: None,
                })
                .await?;
        }
        Ok(())
    }

    pub async fn wait_membership(
        &self,
        inventory: &big_cabinet_core::DocId,
        digest: BlobId,
        present: bool,
    ) -> Res<()> {
        let parts = &self.mirrors.projection.parts;
        let part = crate::workers::inventory_part(inventory);
        let mut seen = 0;
        loop {
            if parts.obj_parts(digest.into()).await?.contains(&part) == present {
                return Ok(());
            }
            seen = parts.wait_past(seen).await;
        }
    }

    pub async fn shutdown(self) -> Res<()> {
        let Self {
            backend,
            endpoint,
            mirrors,
            stop,
            hive,
        } = self;
        stop.stop().await;
        endpoint.close().await;
        drop((backend, mirrors));
        hive.stop().await;
        Ok(())
    }
}

#[tokio::test]
async fn observations_are_durable_candidates_not_hash_only_admission() -> Res<()> {
    let harness = Harness::new_with_seed(101).await?;
    let first = harness.inventory().await?;
    let second = harness.inventory().await?;
    let bytes = b"a source observation cannot unlock a different inventory";
    let digest = BlobId::new(*iroh_blobs::Hash::new(bytes).as_bytes());
    let guard = harness
        .mirrors
        .projection
        .service
        .store()
        .blobs()
        .add_bytes(bytes.as_slice())
        .temp_tag()
        .await?;
    harness
        .mirrors
        .select_inventory(first.clone(), "root".into())
        .await?;
    harness
        .mirrors
        .select_inventory(second.clone(), "root".into())
        .await?;
    harness.pin(&first, digest, bytes.len() as u64).await?;
    harness.pin(&second, digest, bytes.len() as u64).await?;
    harness.observe(&first, digest, 10, true).await?;
    harness.wait_membership(&first, digest, true).await?;
    assert_eq!(
        harness
            .mirrors
            .projection
            .parts
            .obj_parts(digest.into())
            .await?,
        vec![crate::workers::inventory_part(&first)]
    );
    assert!(
        !harness
            .mirrors
            .admission
            .state(&second, digest)
            .await?
            .unwrap()
            .advertisable()
    );
    harness.observe(&first, digest, 20, false).await?;
    harness.wait_membership(&first, digest, false).await?;
    harness.observe(&first, digest, 10, true).await?;
    assert!(
        harness
            .mirrors
            .admission
            .state(&first, digest)
            .await?
            .unwrap()
            .observed
    );
    drop(guard);
    harness.shutdown().await
}

#[tokio::test]
async fn unknown_parts_and_non_digest_objects_are_rejected_without_side_effects() -> Res<()> {
    let harness = Harness::new().await?;
    let digest = BlobId::new([104; 32]);
    let part = big_automata_rpc_core::PartKey::new(&[105; 32]);
    for object in [ObjKey::from(digest), ObjKey::new(b"/not/a/blob/digest")] {
        assert!(
            harness
                .backend
                .for_peer(PeerKey::new(&[103; 32]))
                .record(ObjJob {
                    obj: object.clone(),
                    add: vec![part.clone()],
                    remove: Vec::new(),
                    payload: None,
                })
                .await
                .is_err()
        );
        assert!(
            harness
                .backend
                .for_peer(PeerKey::new(&[103; 32]))
                .record(ObjJob {
                    obj: object.clone(),
                    add: Vec::new(),
                    remove: vec![part.clone()],
                    payload: None,
                })
                .await
                .is_err()
        );
        assert!(
            harness
                .mirrors
                .projection
                .parts
                .obj_parts(object)
                .await?
                .is_empty()
        );
    }
    assert!(harness.mirrors.admission.inventories().await?.is_empty());
    harness.shutdown().await
}

#[tokio::test]
async fn peer_registration_is_shared_and_revocable() -> Res<()> {
    let harness = Harness::new().await?;
    let peer = PeerKey::new(&[103; 32]);
    let backend = harness.backend.clone();
    backend.register_peer_addr(peer.clone(), iroh::EndpointAddr::new(harness.endpoint.id()));
    assert_eq!(harness.backend.active_peer_ids(), vec![peer.clone()]);
    harness.backend.unregister_peer_addr(peer.clone());
    harness.backend.unregister_peer_addr(peer);
    assert!(backend.active_peer_ids().is_empty());
    drop(backend);
    harness.shutdown().await
}
