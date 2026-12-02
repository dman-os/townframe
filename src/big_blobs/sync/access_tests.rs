use super::*;
use automerge::transaction::Transactable;
use bao_tree::ChunkRanges;
use bao_tree::io::outboard::PreOrderMemOutboard;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::AuthorityMessage;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::dmeta::Uuid7;
use big_automata::driver::ObjJob;
use big_automata::driver::SyncBackend as _;
use big_automata_rpc_core::PeerKey;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use big_hive_iroh::IrohConnection;
use big_hive_iroh::testing::Peer as Link;
use big_hive_iroh::testing::until;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use iroh::protocol::AcceptError;
use iroh::protocol::ProtocolHandler;
use iroh::protocol::Router;
use iroh_blobs::Hash;
use iroh_blobs::protocol::GetRequest;
use iroh_blobs::protocol::Request;
use service_client_native_rs::Client;
use service_client_native_rs::InlineRoute;
use service_client_native_rs::Transport;
use service_utils_rs::CallOrigin;
use service_utils_rs::StopToken;
use sqlite_rs::SqliteRuntime;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::sync::Notify;
use tokio::sync::mpsc;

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
    /// The receiver node: its hive serves the receiver individual (which acts) and the owner.
    hive: crate::test_hive::TestHive,
    receiver_endpoint: iroh::Endpoint,
    receiver_lookup: iroh::address_lookup::MemoryLookup,
    mirrors: InventoryMirrors,
    backend: BlobSyncBackend,
    stop: StopToken,
    started: Arc<Notify>,
    finish: Arc<Notify>,
    requests: Arc<AtomicUsize>,
    /// Set when the owner is a hive of its own, linked to the receiver's over iroh.
    linked: Option<Linked>,
}

/// The owner's hive and the two ends of its iroh link with the receiver's.
struct Linked {
    owner: crate::test_hive::TestHive,
    /// The owner's blob part store and the node database that records its inventories: what the
    /// owner serves to a peer that asks for an inventory's part.
    owner_parts: crate::parts::Parts,
    owner_sql: sqlite_rs::Database,
    owner_end: Link<sqlite_rs::Database>,
    receiver_end: Link<sqlite_rs::Database>,
    _connection: IrohConnection,
}

impl Fixture {
    /// The owner is the receiver's own hive's second individual, standing in for a peer.
    async fn boot(bytes: &[u8]) -> Res<Self> {
        Self::boot_as(bytes, false).await
    }

    /// The owner is a hive of its own, linked to the receiver's over iroh: grants and revocations
    /// reach the receiver through the keyhive reconciliation of the link.
    async fn boot_linked(bytes: &[u8]) -> Res<Self> {
        Self::boot_as(bytes, true).await
    }

    async fn boot_as(bytes: &[u8], linked: bool) -> Res<Self> {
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
        let hive = if linked {
            crate::test_hive::TestHive::open(&runtime, 112).await
        } else {
            crate::test_hive::TestHive::open_as(&runtime, &[112, 111]).await
        };
        let linked = if linked {
            let owner = crate::test_hive::TestHive::open(&runtime, 111).await;
            let owner_end = Link::serve(
                Arc::clone(&owner.hive),
                owner.hive.serve(owner.who).await.expect("the owner serves"),
                211,
            )
            .await;
            let receiver_end = Link::serve(
                Arc::clone(&hive.hive),
                hive.hive.serve(hive.who).await.expect("the receiver serves"),
                212,
            )
            .await;
            let owner_sql = runtime.ephemeral(&[])?;
            owner_sql
                .apply_migrations(
                    "big_blobs_admission_migrations",
                    crate::admission::sqlite::queries::MIGRATIONS,
                )
                .await?;
            let owner_parts = owner.parts(&runtime, owner_sql.clone()).await;
            let connection = receiver_end.link(&owner_end).await;
            Some(Linked {
                owner,
                owner_parts,
                owner_sql,
                owner_end,
                receiver_end,
                _connection: connection,
            })
        } else {
            None
        };
        let sql = runtime.ephemeral(&[])?;
        let parts = hive.parts(&runtime, sql.clone()).await;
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
        let (mirrors, mirror_stop) =
            InventoryMirrors::boot(
                sql,
                blobs.service,
                parts,
                Arc::clone(&hive.hive),
                hive.acting,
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
            PeerKey::new(
                linked
                    .as_ref()
                    .map_or_else(|| hive.individuals[1], |linked| linked.owner.who)
                    .as_bytes(),
            ),
            owner.router.endpoint().addr(),
        );
        Ok(Self {
            owner,
            hive,
            receiver_endpoint,
            receiver_lookup,
            mirrors,
            backend,
            stop: mirror_stop.then(blob_stop),
            started,
            finish,
            requests,
            linked,
        })
    }

    fn owner(&self) -> IndividualId {
        self.linked.as_ref().map_or_else(|| self.hive.individuals[1], |linked| linked.owner.who)
    }

    /// The hive the owner acts in.
    fn owner_hive(&self) -> &crate::test_hive::TestHive {
        self.linked.as_ref().map_or(&self.hive, |linked| &linked.owner)
    }

    /// Found the inventory as the owner.
    async fn found_inventory(&self) -> DocId {
        self.owner_hive().create_doc_as(self.owner()).await
    }

    /// Grant the receiver read on `inventory` as the owner.
    async fn grant_receiver(&self, inventory: &DocId) -> Res<()> {
        self.owner_hive()
            .hive
            .grant_doc_access(
                self.owner(),
                big_cabinet::hive::document_id(inventory)?,
                Identifier::from(self.hive.who),
                Power::Read,
            )
            .await?;
        Ok(())
    }

    /// Take the receiver's access to `inventory` away as the owner.
    async fn revoke_receiver(&self, inventory: &DocId) -> Res<()> {
        self.owner_hive()
            .hive
            .revoke_doc_access(
                self.owner(),
                big_cabinet::hive::document_id(inventory)?,
                Identifier::from(self.hive.who),
            )
            .await?;
        Ok(())
    }

    /// Have the owner's part store hold `inventory`'s part with one object in it, as a node that
    /// published the inventory does.
    async fn owner_publishes(&self, inventory: &DocId, digest: BlobId) -> Res<()> {
        let linked = self.linked.as_ref().expect("the owner serves from its own hive");
        crate::admission::sqlite::queries::register_inventory(
            &linked.owner_sql,
            inventory.to_string(),
            crate::workers::inventory_part(inventory).as_bytes().to_vec(),
        )
        .await?;
        linked
            .owner_parts
            .publish(
                digest.into(),
                serde_json::json!({"lengthOctets": 0}),
                crate::workers::inventory_part(inventory),
            )
            .await
    }

    // TODO(blob_boot): once big_node's blob_boot registers blobs' part store as the second router
    // service of the endpoint, this check moves onto iroh: the receiver calls the owner's store over
    // the link instead of the responder in process.
    /// Whether the owner answers the receiver's part-store summary call for `inventory`'s part: the
    /// call a peer's driver opens a sync with, which the owner's store refuses (by leaving the part
    /// out, so the refusal never confirms the part exists) to a peer without standing.
    async fn owner_serves_receiver(&self, inventory: &DocId) -> Res<bool> {
        let linked = self.linked.as_ref().expect("the owner serves from its own hive");
        let part = crate::workers::inventory_part(inventory);
        let answer = big_automata::sync::rpc::responder::RpcResponder::new(linked.owner_parts.store().clone())
            .part_summaries(
                &PeerKey::new(self.hive.who.as_bytes()),
                big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest {
                    parts: [(part.clone(), 0)].into_iter().collect(),
                },
            )
            .await?
            .expect("the request is within the cap");
        Ok(answer.summaries.contains_key(&part))
    }

    /// Wait for the receiver's standing over `inventory` to be `expected`: at once when the owner
    /// shares the receiver's hive, once the keyhive reconciliation of the link has delivered it
    /// when the owner is a hive of its own.
    async fn receiver_standing(&self, inventory: &DocId, expected: Option<Power>) -> Res<()> {
        if self.linked.is_none() {
            assert_eq!(self.receiver_access(inventory).await?, expected);
            return Ok(());
        }
        let mut standing = None;
        until("the receiver's standing over the inventory", async || {
            standing = self.receiver_access(inventory).await.unwrap();
            standing == expected
        })
        .await;
        Ok(())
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
        if let Some(linked) = self.linked {
            linked.receiver_end.stop().await;
            linked.owner_end.stop().await;
            linked.owner.shutdown().await;
        }
        self.hive.shutdown().await;
        self.receiver_endpoint.close().await;
        self.owner.shutdown().await
    }
}

#[tokio::test]
async fn in_flight_keyhive_revocation_rejects_late_completion_and_new_admission() -> Res<()> {
    in_flight_revocation(Fixture::boot).await
}

/// The same revocation with the owner a hive of its own: what the receiver knows of its standing
/// is what the keyhive reconciliation over the iroh link carried, which is also what a revoked
/// peer stops being served inventory parts by.
#[tokio::test(flavor = "multi_thread")]
async fn in_flight_keyhive_revocation_reaches_the_receiver_over_a_two_hive_link() -> Res<()> {
    in_flight_revocation(Fixture::boot_linked).await
}

async fn in_flight_revocation<Boot: AsyncFnOnce(&[u8]) -> Res<Fixture>>(boot: Boot) -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let bytes = vec![21; 200_000];
    let digest = BlobId::new(*Hash::new(&bytes).as_bytes());
    let fixture = boot(&bytes).await?;
    let result = std::panic::AssertUnwindSafe(async {
        assert_ne!(fixture.hive.who, fixture.owner());
        let inventory = fixture.found_inventory().await;
        assert_eq!(fixture.receiver_access(&inventory).await?, None);
        fixture.grant_receiver(&inventory).await?;
        fixture
            .receiver_standing(&inventory, Some(Power::Read))
            .await?;
        if fixture.linked.is_some() {
            // the owner serves the inventory's part to the receiver while it stands
            fixture.owner_publishes(&inventory, digest).await?;
            assert!(fixture.owner_serves_receiver(&inventory).await?);
        }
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
        fixture.revoke_receiver(&inventory).await?;
        fixture.receiver_standing(&inventory, None).await?;
        if fixture.linked.is_some() {
            // and refuses the revoked receiver the same call
            assert!(!fixture.owner_serves_receiver(&inventory).await?);
        }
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
