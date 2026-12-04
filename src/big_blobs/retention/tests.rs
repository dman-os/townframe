use super::*;
use crate::parts::Parts;
use crate::test_hive::TestHive;
use automerge::ChangeHash;
use big_cabinet_core::authority::AuthorityMessage;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsMessage;
use big_cabinet_core::doc::WriteReceipt;
use futures::future::BoxFuture;
use service_client_core_rs::transport::InlineRoute;
use service_client_core_rs::transport::Transport;
use service_utils_rs::CallOrigin;
use service_utils_rs::StopToken;
use sqlite_rs::SqliteRuntime;
use std::sync::Mutex;

#[derive(Default)]
struct State {
    documents: BTreeMap<DocId, DatumsRead>,
    read_errors: BTreeMap<DocId, DocsError>,
    write_errors: BTreeMap<DocId, DocsError>,
    writes: Vec<WriteDatums>,
    capabilities: std::collections::HashMap<CapId, (DocId, bool)>,
    mint_errors: BTreeMap<(DocId, bool), DocsError>,
    /// Inventories this node's keyhive standing cannot commit to.
    read_only: BTreeSet<DocId>,
    /// The drawer whose descriptor names each inventory (a descriptor never un-names one).
    inventory_drawers: BTreeMap<DocId, DocId>,
}

#[derive(Default)]
struct DocsStub(Mutex<State>);

impl DocsStub {
    fn metadata(self: &Arc<Self>) -> MetadataCapabilities {
        let docs = Arc::clone(self);
        let (_, policy) = tokio::sync::watch::channel(0);
        MetadataCapabilities::new(
            Arc::new(move |scope: DocScope| {
                let document = scope
                    .read
                    .keys()
                    .next()
                    .expect("metadata scope reads one document")
                    .clone();
                let write = scope.write.contains_key(&document);
                assert_eq!(
                    scope,
                    DocScope {
                        read: DocScope::read_all([document.clone()]),
                        write: if write {
                            std::collections::BTreeMap::from([(
                                document.clone(),
                                big_cabinet_core::doc::DatumKinds::All,
                            )])
                        } else {
                            std::collections::BTreeMap::new()
                        },
                        ..Default::default()
                    }
                );
                let docs = Arc::clone(&docs);
                Box::pin(async move {
                    let mut state = docs.0.lock().unwrap();
                    if let Some(error) = state.mint_errors.get(&(document.clone(), write)) {
                        return Err(ClientError::Method(error.clone()));
                    }
                    let capability =
                        CapId::from_bytes((state.capabilities.len() as u128 + 1).to_be_bytes());
                    assert!(
                        state
                            .capabilities
                            .insert(capability, (document, write))
                            .is_none()
                    );
                    Ok(capability)
                })
            }),
            policy,
        )
    }

    fn writable(self: &Arc<Self>) -> InventoryWriteAccess {
        let docs = Arc::clone(self);
        Arc::new(move |inventory: DocId| {
            let writable = !docs.0.lock().unwrap().read_only.contains(&inventory);
            Box::pin(async move { Ok(writable) })
        })
    }

    fn inventory_drawer(self: &Arc<Self>) -> crate::retention::InventoryDrawer {
        let docs = Arc::clone(self);
        Arc::new(move |inventory: DocId| {
            let drawer = docs
                .0
                .lock()
                .unwrap()
                .inventory_drawers
                .get(&inventory)
                .cloned();
            Box::pin(async move {
                drawer
                    .map(|drawer| {
                        Ok(big_cabinet_core::drawer::node::DrawerId::new(
                            big_cabinet_core::drawer::GroupKey(drawer.to_bytes32()?),
                        ))
                    })
                    .transpose()
            })
        })
    }

    fn assert_scope(state: &State, capability: CapId, document: &DocId, write: bool) {
        assert_eq!(state.capabilities[&capability], (document.clone(), write));
    }

    fn datum(&self, document: &DocId, key: DatumKey, datum: DatumRead) {
        self.0
            .lock()
            .unwrap()
            .documents
            .entry(document.clone())
            .or_insert_with(|| DatumsRead {
                heads: vec![ChangeHash([1; 32])],
                datums: BTreeMap::new(),
            })
            .datums
            .insert(key, datum);
    }

    fn pin(&self, inventory: &DocId, id: BlobId) -> Option<BlobPin> {
        let state = self.0.lock().unwrap();
        match state
            .documents
            .get(inventory)?
            .datums
            .get(&DatumKey::from_text(BlobPin::ID, id.digest_str()).unwrap())?
        {
            DatumRead::Accepted { value, .. } => {
                Some(serde_json::from_value(value.clone()).unwrap())
            }
            _ => None,
        }
    }

    fn read(&self, request: ReadDatums) -> Result<DatumsRead, DocsError> {
        assert!(!request.optimistic);
        assert_eq!(request.at, At::Current);
        let state = self.0.lock().unwrap();
        Self::assert_scope(&state, request.capability, &request.doc_id, false);
        if let Some(error) = state.read_errors.get(&request.doc_id) {
            return Err(error.clone());
        }
        let mut read =
            state
                .documents
                .get(&request.doc_id)
                .cloned()
                .ok_or(DocsError::DocNotFound {
                    doc_id: big_cabinet_core::dmeta::DocId::new([0; 32]),
                })?;
        if let Some(keys) = request.datums {
            read.datums.retain(|key, _| keys.contains(key));
            for key in keys {
                read.datums.entry(key).or_insert_with(|| DatumRead::Absent {
                    version: DatumVersion::default(),
                });
            }
        }
        Ok(read)
    }

    fn write(&self, request: WriteDatums) -> Result<WriteReceipt, DocsError> {
        let mut state = self.0.lock().unwrap();
        Self::assert_scope(&state, request.capability, &request.doc_id, true);
        state.writes.push(request.clone());
        if let Some(error) = state.write_errors.get(&request.doc_id) {
            return Err(error.clone());
        }
        let document = state
            .documents
            .get_mut(&request.doc_id)
            .ok_or(DocsError::DocNotFound {
                doc_id: big_cabinet_core::dmeta::DocId::new([0; 32]),
            })?;
        let WriteMode::IfDocUnchanged { heads } = request.mode else {
            panic!("writer pins require CAS");
        };
        if document.heads != heads {
            return Err(DocsError::Conflict {
                heads: document.heads.clone(),
                datums: BTreeMap::new(),
            });
        }
        for (key, value) in request.set {
            document.datums.insert(key, accepted(value));
        }
        for key in request.remove {
            document.datums.insert(key, absent());
        }
        Ok(WriteReceipt {
            doc_id: request.doc_id,
            heads: document.heads.clone(),
        })
    }
}

impl InlineRoute<DocsProtocol> for DocsStub {
    fn route_inline(self: Arc<Self>, message: DocsMessage) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            match message {
                DocsMessage::ReadDatums(message) => message
                    .tx
                    .send(self.read(message.inner.params).map(Into::into))
                    .await
                    .unwrap(),
                DocsMessage::WriteDatums(message) => message
                    .tx
                    .send(self.write(message.inner.params).map(Into::into))
                    .await
                    .unwrap(),
                _ => panic!("writer distribution only reads and writes signed datums"),
            }
        })
    }
}

struct UnusedAuthority;

impl InlineRoute<AuthorityProtocol> for UnusedAuthority {
    fn route_inline(self: Arc<Self>, _: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async {
            panic!("internal retention does not invoke the public blob API");
        })
    }
}

fn capability() -> CapId {
    CapId::from_bytes([7; 16])
}
fn id(byte: u8) -> DocId {
    DocId::new([byte; 32])
}
fn accepted(value: serde_json::Value) -> DatumRead {
    DatumRead::Accepted {
        value,
        version: DatumVersion {
            heads: vec![ChangeHash([1; 32])],
            clock: 1,
        },
        authors: Vec::new(),
    }
}
fn absent() -> DatumRead {
    DatumRead::Absent {
        version: DatumVersion {
            heads: vec![ChangeHash([2; 32])],
            clock: 2,
        },
    }
}
struct Harness {
    sql: Database,
    docs: Arc<DocsStub>,
    service: Arc<BlobService>,
    parts: Parts,
    _hive: TestHive,
    stop: StopToken,
}

impl Harness {
    async fn new() -> Res<Self> {
        let runtime = SqliteRuntime::new(Default::default());
        let hive = TestHive::open(&runtime, 31).await;
        let sql = hive.sql.clone();
        let (blobs, stop) = crate::boot(crate::Config {
            upload_hold_grace: None,
            storage: crate::Storage::memory().unwrap(),
            sql: sql.clone(),
            authority: Client::new(Transport::direct(
                Arc::new(UnusedAuthority),
                CallOrigin::LocalNode,
            )),
            namespace: Namespace {
                namespace_id: Uuid7::new(),
                capability: capability(),
            },
        })
        .await?;
        let parts = hive.parts().await;
        Ok(Self {
            sql,
            docs: Arc::new(DocsStub::default()),
            service: blobs.service,
            parts,
            _hive: hive,
            stop,
        })
    }

    async fn retention(&self) -> Res<Retention> {
        Retention::new(
            self.sql.clone(),
            Arc::clone(&self.service),
            Client::new(Transport::direct(
                Arc::clone(&self.docs),
                CallOrigin::LocalNode,
            )),
            self.docs.metadata(),
            self.docs.writable(),
            self.docs.inventory_drawer(),
            self.parts.clone(),
        )
        .await
    }

    /// The drawer lists `document`, in the mirror the follower keeps ([`crate::drawers`]).
    async fn drawer(&self, drawer: &DocId, document: &DocId) -> Res<()> {
        self.sql
            .execute(
                "INSERT OR IGNORE INTO big_blobs_drawers (drawer_id) VALUES (?)",
                (drawer.to_string(),),
            )
            .await?;
        self.sql
            .execute(
                "INSERT OR IGNORE INTO big_blobs_drawer_docs (drawer_id, doc_id) VALUES (?, ?)",
                (drawer.to_string(), document.to_string()),
            )
            .await?;
        Ok(())
    }

    /// The drawer's descriptor names `inventory` as `name`.
    async fn target(&self, drawer: &DocId, name: &str, inventory: &DocId) -> Res<()> {
        self.docs
            .0
            .lock()
            .unwrap()
            .inventory_drawers
            .insert(inventory.clone(), drawer.clone());
        self.sql
            .execute(
                "INSERT OR REPLACE INTO big_blobs_drawer_inventories (drawer_id, name, doc_id) VALUES (?, ?, ?)",
                (drawer.to_string(), name, inventory.to_string()),
            )
            .await?;
        self.docs
            .0
            .lock()
            .unwrap()
            .documents
            .entry(inventory.clone())
            .or_insert_with(|| DatumsRead {
                heads: vec![ChangeHash([1; 32])],
                datums: BTreeMap::new(),
            });
        Ok(())
    }

    async fn pair(&self) -> Res<(RetainedRepresentation, [crate::service::ImportedBlob; 2])> {
        let plain = self
            .service
            .import_stream(futures::stream::iter([Ok(bytes::Bytes::from_static(
                b"writer plaintext",
            ))]))
            .await?;
        let cipher = self
            .service
            .import_stream(futures::stream::iter([Ok(bytes::Bytes::from_static(
                b"opaque encrypted representation with framing",
            ))]))
            .await?;
        Ok((
            RetainedRepresentation {
                blob_key: DatumKey::from_text(big_blobs_core::Blob::ID, "main")?,
                cipher_key: DatumKey::from_text(big_blobs_core::CipherBlob::ID, "main")?,
                plaintext: plain.info.blob_id,
                ciphertext: cipher.info.blob_id,
                length_octets: cipher.info.length_octets,
            },
            [plain, cipher],
        ))
    }

    async fn assert_parts(&self, id: BlobId, inventories: &[DocId]) -> Res<()> {
        let actual: BTreeSet<_> = self.parts.obj_parts(id.into()).await?.into_iter().collect();
        let expected: BTreeSet<_> = inventories
            .iter()
            .map(crate::workers::inventory_part)
            .collect();
        assert_eq!(actual, expected);
        Ok(())
    }
}

#[tokio::test]
async fn named_inventories_hold_only_the_ciphertext_and_distribute_it_idempotently() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document) = (id(1), id(3));
    h.drawer(&drawer, &document).await?;
    let (a, b) = (id(4), id(5));
    h.target(&drawer, "plaintext", &a).await?;
    h.target(&drawer, "backup", &b).await?;
    let (pair, _) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([a.clone(), b.clone()])
    );
    h.assert_parts(pair.ciphertext, &[a.clone(), b.clone()])
        .await?;
    // A drawer's inventories sit on its Meta node, relay-readable, so only the ciphertext is pinned.
    h.assert_parts(pair.plaintext, &[]).await?;
    for inventory in [&a, &b] {
        assert_eq!(
            h.docs
                .pin(inventory, pair.ciphertext)
                .unwrap()
                .length_octets,
            pair.length_octets
        );
        assert!(h.docs.pin(inventory, pair.plaintext).is_none());
    }
    let writes = h.docs.0.lock().unwrap().writes.len();
    retention
        .replace(&document, &[pair], BTreeMap::new(), false)
        .await?;
    assert!(retention.flush().await?.is_empty());
    assert_eq!(h.docs.0.lock().unwrap().writes.len(), writes);
    h.stop.stop().await;
    Ok(())
}

/// Two names of one drawer may name the same inventory doc: the pin stays while any name does.
#[tokio::test]
async fn names_sharing_an_inventory_keep_its_pin_until_the_last_is_gone() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, inventory) = (id(1), id(3), id(4));
    h.drawer(&drawer, &document).await?;
    for name in ["public", "backup"] {
        h.target(&drawer, name, &inventory).await?;
    }
    let (pair, _) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([inventory.clone()])
    );
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&inventory))
        .await?;
    assert_eq!(
        h.sql
            .query("SELECT count(*) FROM big_blobs_writer_claims", ())
            .await?
            .one::<u64>()?,
        2
    );
    for name in ["public", "backup"] {
        h.sql
            .execute(
                "DELETE FROM big_blobs_drawer_inventories WHERE drawer_id = ? AND name = ?",
                (drawer.to_string(), name),
            )
            .await?;
        retention.refresh_targets(&document).await?;
        retention.flush().await?;
        assert_eq!(
            h.docs.pin(&inventory, pair.ciphertext).is_some(),
            name == "public"
        );
    }
    h.assert_parts(pair.ciphertext, &[]).await?;
    assert!(h.service.stat(&pair.ciphertext).await?.is_some());
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn inventory_removal_and_replacement_leave_other_inventory_claims_intact() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, a, b, c) = (id(1), id(3), id(4), id(5), id(6));
    h.drawer(&drawer, &document).await?;
    h.target(&drawer, "a", &a).await?;
    h.target(&drawer, "b", &b).await?;
    let (pair, _) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    retention.flush().await?;
    h.sql
        .execute(
            "DELETE FROM big_blobs_drawer_inventories WHERE name = 'a'",
            (),
        )
        .await?;
    retention.refresh_targets(&document).await?;
    retention.flush().await?;
    assert!(h.docs.pin(&a, pair.ciphertext).is_none());
    assert!(h.docs.pin(&b, pair.ciphertext).is_some());
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&b))
        .await?;
    h.target(&drawer, "b", &c).await?;
    retention.refresh_targets(&document).await?;
    retention.flush().await?;
    assert!(h.docs.pin(&b, pair.ciphertext).is_none());
    assert!(h.docs.pin(&c, pair.ciphertext).is_some());
    h.assert_parts(pair.ciphertext, &[c]).await?;
    h.stop.stop().await;
    Ok(())
}

/// A doc entered into this node's drawer from a peer's drawer is a candidate for the peer's
/// inventory too, where the node holds only keyhive Read. Retention must not stage pins there:
/// the metadata capability would authorize the write (the operator is a cabinet superuser) and
/// keyhive would refuse it at commit. A grant later makes the target claimable; losing write
/// keeps what was claimed, as a denied write does.
#[tokio::test]
async fn retention_claims_only_inventories_this_node_can_write() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (own, document, own_inventory) = (id(1), id(3), id(4));
    let (peer, peer_inventory) = (id(5), id(7));
    h.drawer(&own, &document).await?;
    h.drawer(&peer, &document).await?;
    h.target(&own, "node", &own_inventory).await?;
    h.target(&peer, "node", &peer_inventory).await?;
    h.docs
        .0
        .lock()
        .unwrap()
        .read_only
        .insert(peer_inventory.clone());
    let (pair, _) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([own_inventory.clone()])
    );
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&own_inventory))
        .await?;
    assert!(h.docs.pin(&peer_inventory, pair.ciphertext).is_none());
    assert!(
        h.docs
            .0
            .lock()
            .unwrap()
            .writes
            .iter()
            .all(|write| write.doc_id != peer_inventory),
        "no write is attempted on an inventory the node cannot write"
    );
    assert_eq!(
        h.sql
            .query("SELECT inventory_id FROM big_blobs_writer_claims", ())
            .await?
            .all::<String>()?,
        vec![own_inventory.to_string()]
    );

    h.docs.0.lock().unwrap().read_only.clear();
    retention.refresh_targets(&document).await?;
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([peer_inventory.clone()])
    );
    h.assert_parts(
        pair.ciphertext,
        &[own_inventory.clone(), peer_inventory.clone()],
    )
    .await?;

    h.docs
        .0
        .lock()
        .unwrap()
        .read_only
        .insert(peer_inventory.clone());
    let writes = h.docs.0.lock().unwrap().writes.len();
    retention
        .replace(&document, &[], BTreeMap::new(), false)
        .await?;
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([own_inventory.clone()])
    );
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&peer_inventory))
        .await?;
    assert!(h.docs.pin(&peer_inventory, pair.ciphertext).is_some());
    assert!(
        h.docs.0.lock().unwrap().writes[writes..]
            .iter()
            .all(|write| write.doc_id != peer_inventory),
        "losing write keeps the claim instead of removing the pin"
    );
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn denied_writer_effects_survive_restart_and_pin_uncertainty() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, inventory) = (id(1), id(3), id(4));
    h.drawer(&drawer, &document).await?;
    h.target(&drawer, "node", &inventory).await?;
    let (pair, _) = h.pair().await?;
    h.docs
        .0
        .lock()
        .unwrap()
        .write_errors
        .insert(inventory.clone(), DocsError::Denied);
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    assert!(retention.flush().await?.is_empty());
    h.assert_parts(pair.ciphertext, &[]).await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_none());
    drop(retention);
    let (_, _, path) = h
        .sql
        .query("PRAGMA database_list", ())
        .await?
        .one::<(i64, String, String)>()?;
    let runtime = SqliteRuntime::new(Default::default());
    let sql = runtime.database(path, &[], "_reopened_retention");
    let mut retention = Retention::new(
        sql,
        Arc::clone(&h.service),
        Client::new(Transport::direct(
            Arc::clone(&h.docs),
            CallOrigin::LocalNode,
        )),
        h.docs.metadata(),
        h.docs.writable(),
        h.docs.inventory_drawer(),
        h.parts.clone(),
    )
    .await?;
    h.docs.0.lock().unwrap().write_errors.clear();
    let key = DatumKey::from_text(BlobPin::ID, pair.ciphertext.digest_str())?;
    h.docs.datum(
        &inventory,
        key.clone(),
        DatumRead::Pending {
            reason: "signature pending".into(),
            version: DatumVersion::default(),
            value: None,
        },
    );
    assert!(retention.flush().await?.is_empty());
    h.assert_parts(pair.ciphertext, &[]).await?;
    h.docs.datum(&inventory, key, absent());
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([inventory.clone()])
    );
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&inventory))
        .await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn denied_removal_retains_bytes_until_inventory_write_is_authorized() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, inventory) = (id(1), id(3), id(4));
    h.drawer(&drawer, &document).await?;
    h.target(&drawer, "node", &inventory).await?;
    let (pair, uploads) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    retention.flush().await?;
    for upload in &uploads {
        h.service.adopt_import(upload, &document).await?;
    }
    h.sql
        .execute("DELETE FROM big_blobs_drawer_inventories", ())
        .await?;
    h.docs
        .0
        .lock()
        .unwrap()
        .write_errors
        .insert(inventory.clone(), DocsError::Denied);
    retention
        .replace(&document, &[], BTreeMap::new(), false)
        .await?;
    assert!(retention.flush().await?.is_empty());
    drop(retention);
    let mut retention = h.retention().await?;
    assert!(retention.flush().await?.is_empty());
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&inventory))
        .await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    assert!(h.service.ownership.contains(&pair.ciphertext).await?);
    assert_eq!(
        h.sql
            .query(
                "SELECT owner FROM big_blobs_byte_owners WHERE digest = ?",
                (pair.ciphertext.to_string(),),
            )
            .await?
            .all::<String>()?,
        vec![format!("writer:retention:effect:{inventory}")]
    );
    let hash = iroh_blobs::Hash::from(pair.ciphertext.to_bytes32());
    assert!(
        h.service
            .store()
            .tags()
            .get(format!("pin:{hash}"))
            .await?
            .is_some()
    );
    assert_eq!(
        h.sql
            .query(
                "SELECT inventory_id, digest FROM big_blobs_writer_effects",
                ()
            )
            .await?
            .all::<(String, String)>()?,
        vec![(inventory.to_string(), pair.ciphertext.to_string())]
    );
    h.docs.0.lock().unwrap().write_errors.clear();
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([inventory.clone()])
    );
    h.assert_parts(pair.ciphertext, &[]).await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_none());
    assert!(!h.service.ownership.contains(&pair.ciphertext).await?);
    assert!(
        h.service
            .store()
            .tags()
            .get(format!("pin:{hash}"))
            .await?
            .is_none()
    );
    assert!(
        h.sql
            .query(
                "SELECT inventory_id, digest FROM big_blobs_writer_effects",
                ()
            )
            .await?
            .all::<(String, String)>()?
            .is_empty()
    );
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn metadata_mint_denials_preserve_claims_and_writer_effects() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, inventory) = (id(1), id(3), id(4));
    h.drawer(&drawer, &document).await?;
    h.target(&drawer, "node", &inventory).await?;
    let (pair, _) = h.pair().await?;
    retention
        .replace(
            &document,
            std::slice::from_ref(&pair),
            BTreeMap::new(),
            false,
        )
        .await?;
    retention.flush().await?;
    // A fresh retention holds no minted capability, so the denial below is asked.
    drop(retention);
    let mut retention = h.retention().await?;
    h.sql
        .execute("DELETE FROM big_blobs_drawer_inventories", ())
        .await?;
    retention.refresh_targets(&document).await?;
    h.docs
        .0
        .lock()
        .unwrap()
        .mint_errors
        .insert((inventory.clone(), true), DocsError::Denied);
    assert!(retention.flush().await?.is_empty());
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&inventory))
        .await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    assert_eq!(
        h.sql
            .query("SELECT inventory_id FROM big_blobs_writer_effects", ())
            .await?
            .all::<String>()?,
        vec![inventory.to_string()]
    );
    h.docs.0.lock().unwrap().mint_errors.clear();
    assert_eq!(
        retention.flush().await?,
        BTreeSet::from([inventory.clone()])
    );
    h.assert_parts(pair.ciphertext, &[]).await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_none());
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn all_direct_drawers_and_shared_source_claims_reconcile_independently() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let (drawer, document, inventory) = (id(1), id(3), id(4));
    let (other_drawer, other_inventory) = (id(5), id(7));
    let (shared_drawer, shared_document) = (id(8), id(10));
    h.drawer(&drawer, &document).await?;
    h.drawer(&other_drawer, &document).await?;
    h.drawer(&shared_drawer, &shared_document).await?;
    h.target(&drawer, "node", &inventory).await?;
    h.target(&other_drawer, "node", &other_inventory).await?;
    h.target(&shared_drawer, "node", &inventory).await?;
    let (pair, _) = h.pair().await?;
    for source in [&document, &shared_document] {
        retention
            .replace(source, std::slice::from_ref(&pair), BTreeMap::new(), false)
            .await?;
    }
    retention.flush().await?;
    h.assert_parts(
        pair.ciphertext,
        &[inventory.clone(), other_inventory.clone()],
    )
    .await?;
    h.sql
        .execute(
            "DELETE FROM big_blobs_drawer_docs WHERE drawer_id = ?",
            (drawer.to_string(),),
        )
        .await?;
    retention.refresh_targets(&document).await?;
    retention.flush().await?;
    h.assert_parts(
        pair.ciphertext,
        &[inventory.clone(), other_inventory.clone()],
    )
    .await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    retention
        .replace(&document, &[], BTreeMap::new(), false)
        .await?;
    retention.flush().await?;
    h.assert_parts(pair.ciphertext, std::slice::from_ref(&inventory))
        .await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_some());
    assert!(h.docs.pin(&other_inventory, pair.ciphertext).is_none());
    retention
        .replace(&shared_document, &[], BTreeMap::new(), false)
        .await?;
    retention.flush().await?;
    h.assert_parts(pair.ciphertext, &[]).await?;
    assert!(h.docs.pin(&inventory, pair.ciphertext).is_none());
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn retention_releases_every_upload_hold_on_the_digests_it_retains() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let import =
        |bytes: &'static [u8]| futures::stream::iter([Ok(bytes::Bytes::from_static(bytes))]);
    let first = h.service.import_stream(import(b"shared upload")).await?;
    let other = h.service.import_stream(import(b"other upload")).await?;
    let second = h.service.import_stream(import(b"shared upload")).await?;
    let a = first.info.blob_id;
    let b = other.info.blob_id;
    assert_eq!(second.info, first.info);
    // Adoption names a document claim that is committed; none is yet.
    assert!(h.service.adopt_import(&first, &id(20)).await.is_err());
    let uploads = async |digest: BlobId| {
        h.sql
            .query(
                "SELECT COUNT(*) FROM big_blobs_byte_owners WHERE digest = ? AND owner GLOB 'upload:*'",
                (digest.to_string(),),
            )
            .await
            .unwrap()
            .all::<i64>()
            .unwrap()[0]
    };
    assert_eq!((uploads(a).await, uploads(b).await), (2, 1));
    retention
        .replace(&id(20), &[], BTreeMap::from([(a, 13), (b, 12)]), false)
        .await?;
    retention.flush().await?;
    // The document claim carries the bytes now, so the holds that kept them until something
    // referenced them are all released: both of `a`'s independent uploads, not just one.
    assert_eq!((uploads(a).await, uploads(b).await), (0, 0));
    assert!(h.service.ownership.contains(&a).await?);
    assert!(h.service.ownership.contains(&b).await?);
    // Adopting or releasing an already released import is a no-op.
    h.service.adopt_import(&first, &id(20)).await?;
    h.service.release_import(&first).await?;
    h.service.release_import(&second).await?;
    h.service.release_import(&other).await?;
    assert!(h.service.ownership.contains(&a).await?);
    assert!(h.service.ownership.contains(&b).await?);
    retention
        .replace(&id(20), &[], BTreeMap::from([(b, 12)]), false)
        .await?;
    retention.flush().await?;
    assert!(!h.service.ownership.contains(&a).await?);
    assert!(
        h.service
            .store()
            .tags()
            .get(format!("held:{}", iroh_blobs::Hash::from(a.to_bytes32())))
            .await?
            .is_none()
    );
    assert!(h.service.ownership.contains(&b).await?);
    retention
        .replace(&id(20), &[], BTreeMap::new(), false)
        .await?;
    retention.flush().await?;
    assert!(!h.service.ownership.contains(&b).await?);
    h.stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn metadata_pins_without_bytes_are_not_byte_owners() -> Res<()> {
    let h = Harness::new().await?;
    let mut retention = h.retention().await?;
    let missing = BlobId::new([91; 32]);
    retention
        .replace(&id(21), &[], BTreeMap::from([(missing, 100)]), false)
        .await?;
    retention.flush().await?;
    assert!(!h.service.ownership.contains(&missing).await?);
    let hash = iroh_blobs::Hash::from(missing.to_bytes32());
    for prefix in ["owned", "pin"] {
        assert!(
            h.service
                .store()
                .tags()
                .get(format!("{prefix}:{hash}"))
                .await?
                .is_none()
        );
    }
    let mut restarted = h.retention().await?;
    restarted.flush().await?;
    assert!(!h.service.ownership.contains(&missing).await?);
    h.stop.stop().await;
    Ok(())
}
