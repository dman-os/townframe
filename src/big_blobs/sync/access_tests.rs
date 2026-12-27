use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bao_tree::ChunkRanges;
use bao_tree::io::outboard::PreOrderMemOutboard;
use big_automata::driver::ObjJob;
use big_automata_rpc_core::PeerKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::AuthorityMessage;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::dmeta::Uuid7;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use iroh::protocol::AcceptError;
use iroh::protocol::ProtocolHandler;
use iroh::protocol::Router;
use iroh_blobs::Hash;
use iroh_blobs::protocol::GetRequest;
use iroh_blobs::protocol::Request;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::InlineRoute;
use service_client_core_rs::transport::Transport;
use service_utils_rs::CallOrigin;
use service_utils_rs::StopToken;
use sqlite_rs::SqliteRuntime;
use tokio::sync::Notify;

use super::*;

#[derive(Debug)]
struct Response {
    hash: Hash,
    bytes: Bytes,
    started: Arc<Notify>,
    finish: Arc<Notify>,
    requests: Arc<AtomicUsize>,
}

impl ProtocolHandler for Response {
    async fn accept(&self, connection: iroh::endpoint::Connection) -> Result<(), AcceptError> {
        let (mut send, mut recv) = connection.accept_bi().await?;
        let (request, _) = Request::read_async(&mut recv).await?;
        self.requests.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request, Request::Get(GetRequest::blob(self.hash)));
        let last = self.bytes.len() - 1;
        tokio::io::AsyncWriteExt::write_all(&mut send, &self.bytes[..last]).await?;
        self.started.notify_one();
        self.finish.notified().await;
        tokio::io::AsyncWriteExt::write_all(&mut send, &self.bytes[last..]).await?;
        send.finish()?;
        connection.closed().await;
        Ok(())
    }
}

/// The owner's node: an iroh endpoint that serves the blob's bytes. Its keyhive standing is the
/// owner individual of the receiver's hive (a hive serves several individuals, which stands in
/// for the keyhive reconciliation between two nodes a transport would carry).
struct Peer {
    router: Router,
    lookup: iroh::address_lookup::MemoryLookup,
}

impl Peer {
    async fn boot(seed: u8, response: Option<Response>) -> Res<Self> {
        let lookup = iroh::address_lookup::MemoryLookup::default();
        let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
            .address_lookup(lookup.clone())
            .clear_ip_transports()
            .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))?
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await?;
        let router = Router::builder(endpoint);
        let router = match response {
            Some(response) => router.accept(iroh_blobs::ALPN, response),
            None => router,
        }
        .spawn();
        Ok(Self { router, lookup })
    }

    async fn shutdown(self) -> Res<()> {
        self.router.shutdown().await?;
        Ok(())
    }
}

struct UnusedAuthority;

impl InlineRoute<AuthorityProtocol> for UnusedAuthority {
    fn route_inline(self: Arc<Self>, _: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async { panic!("internal blob admission does not use client authority") })
    }
}

struct Fixture {
    owner: Peer,
    owner_hive: crate::test_hive::TestHive,
    owner_serving: big_hive::ServingNode<sqlite_rs::Database>,
    /// The receiver node: its own hive serves only the receiver individual.
    hive: crate::test_hive::TestHive,
    receiver_serving: big_hive::ServingNode<sqlite_rs::Database>,
    receiver_endpoint: iroh::Endpoint,
    /// Kept for the lifetime of the fixture: it is the address lookup the receiver endpoint was
    /// built with, so the fixture owns the registration the endpoint looks through.
    #[expect(dead_code, reason = "held for the fixture's lifetime, never read")]
    receiver_lookup: iroh::address_lookup::MemoryLookup,
    mirrors: InventoryMirrors,
    backend: BlobSyncBackend,
    stop: StopToken,
    started: Arc<Notify>,
    finish: Arc<Notify>,
    requests: Arc<AtomicUsize>,
}

impl Fixture {
    async fn boot(bytes: &[u8]) -> Res<Self> {
        let outboard = PreOrderMemOutboard::create(bytes, iroh_blobs::store::IROH_BLOCK_SIZE);
        let mut encoded = (bytes.len() as u64).to_le_bytes().to_vec();
        bao_tree::io::sync::encode_ranges_validated(
            bytes,
            &outboard,
            &ChunkRanges::all(),
            &mut encoded,
        )?;
        let started = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let requests = Arc::new(AtomicUsize::new(0));
        let owner = Peer::boot(
            111,
            Some(Response {
                hash: Hash::from(outboard.root),
                bytes: Bytes::from(encoded),
                started: Arc::clone(&started),
                finish: Arc::clone(&finish),
                requests: Arc::clone(&requests),
            }),
        )
        .await?;
        let receiver = Peer::boot(112, None).await?;
        let runtime = SqliteRuntime::new(Default::default());
        let owner_hive = crate::test_hive::TestHive::open(&runtime, 111).await;
        let hive = crate::test_hive::TestHive::open(&runtime, 112).await;
        let owner_serving = owner_hive.hive.serve(owner_hive.who).await?;
        let receiver_serving = hive.hive.serve(hive.who).await?;
        big_hive::connect_in_memory(&receiver_serving, &owner_serving).await;
        let sql = hive.sql.clone();
        let parts = hive.parts().await;
        let (blobs, blob_stop) = crate::boot(crate::Config {
            upload_hold_grace: None,
            storage: crate::Storage::memory().unwrap(),
            sql: sql.clone(),
            authority: Client::new(Transport::direct(
                Arc::new(UnusedAuthority),
                CallOrigin::LocalNode,
            )),
            namespace: Namespace {
                namespace_id: Uuid7::new(),
                capability: CapId::from_bytes([113; 16]),
            },
        })
        .await?;
        crate::retention::Retention::migrate(&sql).await?;
        let queue = crate::work_queue::WorkQueue::new(sql.clone()).await?;
        let (mirrors, mirror_stop) = InventoryMirrors::boot(
            sql,
            blobs.service,
            parts,
            Arc::clone(&hive.hive),
            hive.acting.clone(),
            queue,
        )
        .await?;
        let receiver_endpoint = receiver.router.endpoint().clone();
        let receiver_lookup = receiver.lookup.clone();
        let backend = BlobSyncBackend::new(
            mirrors.clone(),
            receiver_endpoint.clone(),
            receiver_lookup.clone(),
        );
        backend.register_peer_addr(
            PeerKey::new(owner_hive.who.as_bytes()),
            owner.router.endpoint().addr(),
        );
        Ok(Self {
            owner,
            owner_hive,
            owner_serving,
            hive,
            receiver_serving,
            receiver_endpoint,
            receiver_lookup,
            mirrors,
            backend,
            stop: mirror_stop.then(blob_stop),
            started,
            finish,
            requests,
        })
    }

    fn owner(&self) -> IndividualId {
        self.owner_hive.who
    }

    async fn receiver_access(&self, inventory: &DocId) -> Res<Option<Power>> {
        Ok(self
            .hive
            .hive
            .agent_access_on(
                Identifier::from(self.hive.who),
                Identifier::from_bytes(inventory.to_bytes32()?)?,
            )
            .await)
    }

    async fn observe(&self, inventory: &DocId, digest: BlobId, _revision: u64) -> Res<()> {
        self.backend
            .for_peer(PeerKey::new(self.owner().as_bytes()))
            .record(ObjJob {
                obj: digest.into(),
                add: vec![crate::workers::inventory_part(inventory)],
                remove: Vec::new(),
                payload: Some(serde_json::json!({"lengthOctets": 0})),
            })
            .await?;
        Ok(())
    }

    async fn assert_revoked(&self, inventory: &DocId, digest: BlobId) -> Res<()> {
        let state = self
            .mirrors
            .admission
            .state(inventory, digest)
            .await?
            .unwrap();
        assert!(state.selected && state.pinned && state.observed);
        assert!(!state.writer);
        assert!(!state.readable);
        assert!(!state.fetching);
        assert!(!state.fetch_eligible());
        assert!(!state.advertisable());
        assert!(
            self.mirrors
                .projection
                .parts
                .obj_parts(digest.into())
                .await?
                .is_empty(),
            "revoked inventory must not advertise late or newly observed bytes"
        );
        assert!(
            self.mirrors
                .projection
                .parts
                .obj_payload(digest.into())
                .await?
                .is_none(),
            "revoked inventory must not publish an object payload"
        );
        Ok(())
    }

    async fn shutdown(self) -> Res<()> {
        self.stop.stop().await;
        self.receiver_serving.shutdown().await;
        self.owner_serving.shutdown().await;
        self.hive.shutdown().await;
        self.owner_hive.shutdown().await;
        self.receiver_endpoint.close().await;
        self.owner.shutdown().await
    }
}

#[tokio::test]
async fn in_flight_keyhive_revocation_rejects_late_completion_and_new_admission() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let bytes = vec![21; 200_000];
    let digest = BlobId::new(*Hash::new(&bytes).as_bytes());
    let fixture = Fixture::boot(&bytes).await?;
    let result = std::panic::AssertUnwindSafe(async {
        assert_ne!(fixture.hive.who, fixture.owner());
        let inventory = fixture.owner_hive.create_doc().await;
        assert_eq!(fixture.receiver_access(&inventory).await?, None);
        let receiver = Identifier::from(fixture.hive.who);
        fixture
            .owner_hive
            .hive
            .grant_doc_access(
                fixture.owner(),
                big_cabinet::hive::document_id(&inventory)?,
                receiver,
                Power::Read,
            )
            .await?;
        fixture
            .receiver_serving
            .sync_keyhive_with_peer(Identifier::from(fixture.owner()))
            .await?;
        assert_eq!(
            fixture.receiver_access(&inventory).await?,
            Some(Power::Read)
        );
        fixture
            .mirrors
            .select_inventory(inventory.clone(), "revocation-root".into())
            .await?;
        fixture
            .mirrors
            .reconcile(
                &inventory,
                1,
                &BTreeMap::from([(digest, bytes.len() as u64)]),
                true,
            )
            .await?;
        let mut completed = fixture.mirrors.completions.subscribe();
        assert_eq!(*completed.borrow_and_update(), 0);
        fixture.observe(&inventory, digest, 10).await?;
        fixture.started.notified().await;
        let before = fixture
            .mirrors
            .admission
            .state(&inventory, digest)
            .await?
            .unwrap();
        assert!(before.selected && before.pinned && before.observed && before.readable);
        assert!(before.fetch_eligible() && before.fetching);
        assert!(!before.writer && !before.bytes && !before.advertisable());
        assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
        assert!(
            fixture
                .mirrors
                .projection
                .parts
                .obj_parts(digest.into())
                .await?
                .is_empty()
        );
        assert!(
            fixture
                .mirrors
                .projection
                .service
                .stat(&digest)
                .await?
                .is_none()
        );
        fixture
            .owner_hive
            .hive
            .revoke_doc_access(
                fixture.owner(),
                big_cabinet::hive::document_id(&inventory)?,
                receiver,
            )
            .await?;
        fixture
            .receiver_serving
            .sync_keyhive_with_peer(Identifier::from(fixture.owner()))
            .await?;
        assert_eq!(fixture.receiver_access(&inventory).await?, None);
        assert!(!fixture.mirrors.projection.readable(&inventory).await?);
        assert!(
            fixture
                .mirrors
                .admission
                .state(&inventory, digest)
                .await?
                .unwrap()
                .fetching
        );
        assert!(!completed.has_changed()?);
        assert_eq!(*completed.borrow_and_update(), 0);
        fixture.finish.notify_one();
        completed.changed().await?;
        assert_eq!(*completed.borrow_and_update(), 1);
        fixture.assert_revoked(&inventory, digest).await?;
        let state = fixture
            .mirrors
            .admission
            .state(&inventory, digest)
            .await?
            .unwrap();
        assert!(state.authorization > before.authorization);
        assert!(state.bytes);
        assert_eq!(
            fixture
                .mirrors
                .projection
                .service
                .store()
                .blobs()
                .get_bytes(Hash::from(digest.to_bytes32()))
                .await?
                .as_ref(),
            bytes
        );
        assert_eq!(
            fixture
                .mirrors
                .projection
                .service
                .ownership
                .contains(&digest)
                .await?,
            state.retains_bytes()
        );
        let candidate = b"post-revocation candidate";
        let next = BlobId::new(*Hash::new(candidate).as_bytes());
        let mut progress = fixture.mirrors.progress.subscribe();
        fixture
            .mirrors
            .reconcile(
                &inventory,
                2,
                &BTreeMap::from([(digest, bytes.len() as u64), (next, candidate.len() as u64)]),
                true,
            )
            .await?;
        fixture.observe(&inventory, next, 20).await?;
        loop {
            progress.borrow_and_update();
            if fixture.mirrors.admission.dirty().await?.is_empty() {
                break;
            }
            progress.changed().await?;
        }
        fixture.assert_revoked(&inventory, digest).await?;
        fixture.assert_revoked(&inventory, next).await?;
        assert!(
            !fixture
                .mirrors
                .admission
                .state(&inventory, next)
                .await?
                .unwrap()
                .bytes
        );
        assert!(
            !fixture
                .mirrors
                .projection
                .service
                .ownership
                .contains(&next)
                .await?
        );
        assert!(
            fixture
                .mirrors
                .projection
                .service
                .stat(&next)
                .await?
                .is_none()
        );
        assert!(!completed.has_changed()?);
        assert_eq!(*completed.borrow(), 1);
        assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
        eyre::Ok(())
    })
    .catch_unwind()
    .await;
    let shutdown = fixture.shutdown().await;
    match result {
        Ok(result) => {
            result?;
            shutdown
        }
        Err(panic) => {
            shutdown.unwrap();
            std::panic::resume_unwind(panic)
        }
    }
}
