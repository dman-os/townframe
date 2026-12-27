use big_blobs_core::BlobId;
use big_blobs_core::BlobInfo;
use big_blobs_core::BlobsError;
use big_blobs_core::BlobsProtocol;
use big_blobs_core::BlobsScope;
use big_blobs_core::MintBlobsCapability;
use big_blobs_core::PutBlob;
use big_blobs_core::ReadBlob;
use big_blobs_core::StatBlob;
use big_cabinet_core::authority::RetractCapability;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerAccess;
use method_core::ByteBody;
use method_core::ByteRange;
use method_core::Method;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_client_native_rs::XrpcClient;
use service_utils_rs::ClientError;

use super::blob_caps::put_bytes;
use super::blob_caps::put_cap;
use super::blob_caps::read_cap;
use super::cartridges::operator;
use super::*;

mod nodule_artifacts;
pub(super) mod transfer;

pub(super) async fn all_datums(node: &BigNode, document: &DocId) -> DatumsRead {
    super::blob_caps::all_datums(node, document).await
}

/// The number of unreleased upload holds on `digest`, and of byte owners of each kind.
async fn holds(sql: &Database, digest: &BlobId) -> (i64, i64, i64) {
    let count = async |query: &str| {
        sql.query(query, (digest.to_string(),))
            .await
            .unwrap()
            .all::<i64>()
            .unwrap()[0]
    };
    (
        count("SELECT COUNT(*) FROM big_blobs_upload_receipts WHERE released = 0 AND digest = ?")
            .await,
        count("SELECT COUNT(*) FROM big_blobs_byte_owners WHERE digest = ? AND owner GLOB 'upload:*'")
            .await,
        count(
            "SELECT COUNT(*) FROM big_blobs_byte_owners WHERE digest = ? AND owner GLOB 'document:retention:*'",
        )
        .await,
    )
}

#[tokio::test]
async fn put_blob_keeps_independent_durable_standalone_holds() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql.clone()))
        .await
        .unwrap();
    let first: BlobInfo = put_bytes(&node, b"independent protocol uploads").await;
    let second: BlobInfo = put_bytes(&node, b"independent protocol uploads").await;
    assert_eq!(first, second);
    // Two puts of the same bytes are two holds, neither released by the other.
    assert_eq!(holds(&sql, &first.blob_id).await, (2, 2, 0));

    // A put nothing references keeps its holds, durably. (Expiring an abandoned upload is a
    // separate, unbuilt concern.)
    shutdown(node, stop).await;
    assert_eq!(holds(&sql, &first.blob_id).await, (2, 2, 0));
}

#[tokio::test]
async fn a_document_retaining_a_put_blobs_bytes_releases_its_upload_holds() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql.clone()))
        .await
        .unwrap();
    let first: BlobInfo = put_bytes(&node, b"independent protocol uploads").await;
    put_bytes(&node, b"independent protocol uploads").await;
    assert_eq!(holds(&sql, &first.blob_id).await, (2, 2, 0));
    let placement = format!("drawer {}", default_drawer(&node).await);
    let document = node
        .core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: capability(
                    &node,
                    DocScope {
                        create: BTreeSet::from([placement.clone()]),
                        ..Default::default()
                    },
                )
                .await,
                command: "reference-the-upload".to_owned().try_into().unwrap(),
                placement,
                datums: BTreeMap::from([(
                    DatumKey::from_text(big_blobs_core::Blob::ID, "main").unwrap(),
                    json!({
                        "mime": "application/octet-stream",
                        "digest": first.blob_id.digest_str(),
                        "lengthOctets": first.length_octets,
                    }),
                )]),
            },
        )
        .await
        .unwrap();
    // The document worker retains the bytes under the document's claim, and in that same step
    // releases every upload hold on the digest: the holds only kept the bytes until a document
    // referenced them.
    while holds(&sql, &first.blob_id).await.0 != 0 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(holds(&sql, &first.blob_id).await, (0, 0, 1));
    assert_eq!(
        sql.query(
            "SELECT owner FROM big_blobs_byte_owners WHERE digest = ? AND owner GLOB 'document:retention:*'",
            (first.blob_id.to_string(),)
        )
        .await
        .unwrap()
        .all::<String>()
        .unwrap(),
        vec![format!("document:retention:{}", document.doc_id)]
    );
    assert_eq!(
        node.core.blobs.service.stat(&first.blob_id).await.unwrap(),
        Some(first)
    );
    shutdown(node, stop).await;
}

#[tokio::test]
async fn blob_capabilities_bound_ranges_and_revocation() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql))
        .await
        .unwrap();
    let put = put_cap(&node).await;
    let info = node
        .core
        .blobs
        .put(
            RequestContext::root(),
            put,
            ByteBody::from_bytes(b"bounded blob bytes".to_vec()),
        )
        .await
        .unwrap();
    let read = read_cap(&node, &info.blob_id).await;
    let denied = node
        .core
        .blobs
        .client
        .call(
            RequestContext::root(),
            StatBlob {
                capability: put,
                blob_id: info.blob_id,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(denied, ClientError::Method(BlobsError::Denied)));
    // A range is part of the request, not of the call's parameters: it selects the octets the
    // stream yields and says where they sit in the whole.
    let part = node
        .core
        .blobs
        .read(
            RequestContext::root(),
            read,
            info.blob_id,
            Some(ByteRange::Between { start: 8, end: 11 }),
        )
        .await
        .unwrap();
    assert_eq!(
        part.span,
        Some(method_core::ByteSpan {
            start: 8,
            total: 18
        })
    );
    assert_eq!(part.collect(4).await.unwrap().as_ref(), b"blob");
    let whole = node
        .core
        .blobs
        .read(RequestContext::root(), read, info.blob_id, None)
        .await
        .unwrap();
    assert_eq!(whole.length, Some(18));
    assert_eq!(
        whole.collect(18).await.unwrap().as_ref(),
        b"bounded blob bytes"
    );
    let unsatisfiable = node
        .core
        .blobs
        .read(
            RequestContext::root(),
            read,
            info.blob_id,
            Some(ByteRange::From(18)),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        unsatisfiable,
        ClientError::Method(BlobsError::RangeNotSatisfiable { total_octets: 18 })
    ));
    node.core
        .authority
        .client
        .call(
            RequestContext::root(),
            RetractCapability {
                via: node.core.blobs_namespace.capability,
                capability: read,
            },
        )
        .await
        .unwrap();
    let denied = node
        .core
        .blobs
        .client
        .call(
            RequestContext::root(),
            StatBlob {
                capability: read,
                blob_id: info.blob_id,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(denied, ClientError::Method(BlobsError::Denied)));
    shutdown(node, stop).await;
}

#[tokio::test]
async fn filesystem_store_has_one_owner_and_reopens_with_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.database(
        directory.path().join("cabinet.sqlite"),
        &[],
        "_sqlite_rs_migrations",
    );
    let mut cfg = config(Arc::clone(&secrets), sql.clone());
    cfg.blob_storage = big_blobs_native::filesystem(directory.path().join("blobs"))
        .await
        .unwrap();
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    let put = put_cap(&node).await;
    let info = node
        .core
        .blobs
        .put(
            RequestContext::root(),
            put,
            ByteBody::from_bytes(b"persistent bytes".to_vec()),
        )
        .await
        .unwrap();
    // The owner lock is taken when the store is opened, so a second open fails before any
    // service is booted on it.
    let duplicate = big_blobs_native::filesystem(directory.path().join("blobs")).await;
    assert!(
        duplicate
            .err()
            .unwrap()
            .to_string()
            .contains("already has an owner")
    );
    shutdown(node, stop).await;
    let mut cfg = config(Arc::clone(&secrets), sql);
    cfg.blob_storage = big_blobs_native::filesystem(directory.path().join("blobs"))
        .await
        .unwrap();
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    assert_eq!(
        node.core.blobs.service.stat(&info.blob_id).await.unwrap(),
        Some(info)
    );
    shutdown(node, stop).await;
}

/// A host client stores a file over the node's socket: the operator reaches the blobs service as
/// itself (no token), mints its own put and read handles from the `Authorization` credential, and
/// the bytes travel as the raw body of the request and of the response (ADR 042), with the
/// capability and the blob id as query parameters. A file well past the 8 MiB a JSON value forced
/// is put whole; a `Range` reads part of it back as `206 Partial Content`; and what the node
/// returns is authoritative: the id it hashed, the same one every time.
#[tokio::test]
async fn the_operator_stores_and_reads_a_file_over_the_socket_as_raw_bytes() {
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("run/node.sock");
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let mut cfg = config(Arc::clone(&secrets), runtime.ephemeral(&[]).unwrap());
    cfg.listeners = super::listeners::unix(&socket);
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    let client = XrpcClient::unix(&socket, 2 << 20).unwrap();
    let blobs = Client::new(Transport::<BlobsProtocol>::remote(client.clone()));
    // A capability id is a query parameter's text.
    let mint = async |scope: BlobsScope| {
        let id = blobs
            .call_with(
                RequestContext::root(),
                operator(&node).metadata(),
                MintBlobsCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id;
        serde_json::to_value(id)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    };
    let put = mint(BlobsScope {
        put: true,
        ..Default::default()
    })
    .await;
    let url = |nsid: &str, query: &[(&str, &str)]| {
        let mut url = client.base_url().join(&format!("xrpc/{nsid}")).unwrap();
        url.query_pairs_mut().extend_pairs(query);
        url
    };

    // 24 MiB: three times the old cap, and over the 16 MiB a JSON body may be.
    let file: Vec<u8> = (0..24 * 1024 * 1024)
        .map(|at| (at * 31 % 251) as u8)
        .collect();
    let put_file = async || {
        let response = client
            .http_client()
            .post(url(PutBlob::XRPC.nsid, &[("capability", &put)]))
            .header("content-type", "application/octet-stream")
            .body(file.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        response.json::<BlobInfo>().await.unwrap()
    };
    let info = put_file().await;
    assert_eq!(info.length_octets, file.len() as u64);
    // Putting what the node holds returns the same answer, with nothing asked first.
    assert_eq!(put_file().await, info);

    let read = mint(BlobsScope {
        read: BTreeSet::from([info.blob_id]),
        ..Default::default()
    })
    .await;
    let blob_id = info.blob_id.to_string();
    let read_url = url(
        ReadBlob::XRPC.nsid,
        &[("capability", &read), ("blobId", &blob_id)],
    );
    let whole = client
        .http_client()
        .get(read_url.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(whole.status().as_u16(), 200);
    assert_eq!(whole.headers()["accept-ranges"], "bytes");
    assert_eq!(whole.headers()["content-length"], file.len().to_string());
    assert!(
        whole.bytes().await.unwrap() == file,
        "the file read back differs from the file put"
    );
    let part = client
        .http_client()
        .get(read_url.clone())
        .header("range", "bytes=1000-1999")
        .send()
        .await
        .unwrap();
    assert_eq!(part.status().as_u16(), 206);
    assert_eq!(
        part.headers()["content-range"],
        format!("bytes 1000-1999/{}", file.len())
    );
    assert_eq!(part.bytes().await.unwrap().as_ref(), &file[1000..2000]);

    // The capability still rules: a read handle cannot put, and the put handle cannot read.
    let (status, body) = {
        let response = client
            .http_client()
            .post(url(PutBlob::XRPC.nsid, &[("capability", &read)]))
            .body(vec![1, 2, 3])
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.json::<Value>().await.unwrap(),
        )
    };
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error"], "Denied", "{body}");
    shutdown(node, stop).await;
}

#[tokio::test]
async fn a_blobs_handle_presented_by_an_actor_it_is_not_bound_to_cannot_mint() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = BigNode::boot(config(
        Arc::clone(&secrets),
        runtime.ephemeral(&[]).unwrap(),
    ))
    .await
    .unwrap();
    // A handle that may mint, bound to the operator that minted it.
    let held = node
        .core
        .blobs
        .client
        .call_with(
            RequestContext::root(),
            operator(&node).metadata(),
            MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    put: true,
                    ..Default::default()
                },
                rights: Rights::USE | Rights::NARROW,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let mint_as = async |signer: CapId| {
        node.core
            .blobs
            .client
            .call_with(
                RequestContext::root(),
                Authorization {
                    authority: held,
                    signer,
                }
                .metadata(),
                MintBlobsCapability {
                    capability: None,
                    scope: BlobsScope {
                        put: true,
                        ..Default::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
    };
    mint_as(operator(&node).signer).await.unwrap();
    // Another actor presenting the same id under its own signer is refused.
    let stolen = super::cartridges::bystander(&node).await.signer;
    assert!(matches!(
        mint_as(stolen).await,
        Err(ClientError::Method(BlobsError::Denied))
    ));
    shutdown(node, stop).await;
}

/// A blobs handle named in the body is the mint's parent: its holder narrows it, and a wider
/// scope or another actor naming it is refused.
#[tokio::test]
async fn a_blobs_handle_named_in_the_body_narrows_and_never_widens() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = BigNode::boot(config(
        Arc::clone(&secrets),
        runtime.ephemeral(&[]).unwrap(),
    ))
    .await
    .unwrap();
    let held = node
        .core
        .blobs
        .client
        .call_with(
            RequestContext::root(),
            operator(&node).metadata(),
            MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    put: true,
                    ..Default::default()
                },
                rights: Rights::USE | Rights::NARROW,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let mint_from_body = async |signer: CapId, scope: BlobsScope| {
        node.core
            .blobs
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(signer).metadata(),
                MintBlobsCapability {
                    capability: Some(held),
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
    };
    let put = BlobsScope {
        put: true,
        ..Default::default()
    };
    mint_from_body(operator(&node).signer, put.clone())
        .await
        .unwrap();
    assert!(matches!(
        mint_from_body(
            operator(&node).signer,
            BlobsScope {
                put: true,
                read: std::collections::BTreeSet::from([big_blobs_core::BlobId::new([1; 32])]),
                ..Default::default()
            }
        )
        .await,
        Err(ClientError::Method(BlobsError::Denied))
    ));
    let stolen = super::cartridges::bystander(&node).await.signer;
    assert!(matches!(
        mint_from_body(stolen, put).await,
        Err(ClientError::Method(BlobsError::Denied))
    ));
    shutdown(node, stop).await;
}

#[tokio::test]
async fn blobs_handles_are_minted_by_the_operator_and_a_handle_only_narrows() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = BigNode::boot(config(
        Arc::clone(&secrets),
        runtime.ephemeral(&[]).unwrap(),
    ))
    .await
    .unwrap();
    let mint = |authorization: Authorization, scope: BlobsScope, rights: Rights| {
        let node = &node;
        async move {
            node.core
                .blobs
                .client
                .call_with(
                    RequestContext::root(),
                    authorization.metadata(),
                    MintBlobsCapability {
                        capability: None,
                        scope,
                        rights,
                        subject: None,
                    },
                )
                .await
                .map(|capability| Authorization {
                    authority: capability.capability_id,
                    signer: authorization.signer,
                })
        }
    };
    let denied = |result: Result<Authorization, ClientError<BlobsError>>| {
        assert!(
            matches!(result, Err(ClientError::Method(BlobsError::Denied))),
            "{result:?}"
        );
    };
    let put_only = BlobsScope {
        put: true,
        ..Default::default()
    };
    let reading = |blobs: &[BlobId]| BlobsScope {
        read: blobs.iter().copied().collect(),
        ..Default::default()
    };
    let operator = operator(&node);

    // The operator puts through a handle it minted, and reads the result through another.
    let put = mint(operator, put_only.clone(), Rights::USE).await.unwrap();
    let put_bytes = async |bytes: &[u8]| {
        node.core
            .blobs
            .put(
                RequestContext::root(),
                put.authority,
                ByteBody::from_bytes(bytes.to_vec()),
            )
            .await
            .unwrap()
            .blob_id
    };
    let (a, b) = (put_bytes(b"a").await, put_bytes(b"b").await);
    let c = BlobId::new([9; 32]);
    let stat = async |handle: Authorization, blob: BlobId| {
        node.core
            .blobs
            .client
            .call(
                RequestContext::root(),
                StatBlob {
                    capability: handle.authority,
                    blob_id: blob,
                },
            )
            .await
    };
    let read_a = mint(operator, reading(&[a]), Rights::USE | Rights::NARROW)
        .await
        .unwrap();
    assert_eq!(
        stat(read_a, a).await.unwrap().info.unwrap().length_octets,
        1
    );

    // A handle's scope bounds what it mints. A read handle cannot mint a put handle or a read of
    // another blob, and a right it lacks is not something it can hand on.
    denied(mint(read_a, put_only.clone(), Rights::USE).await);
    denied(mint(read_a, reading(&[b]), Rights::USE).await);
    denied(mint(read_a, reading(&[a]), Rights::USE | Rights::DELEGATE).await);
    // A handle without the NARROW right mints nothing, however narrow the request.
    denied(mint(put, put_only.clone(), Rights::USE).await);

    // Narrowing succeeds, and the narrowed handle reaches exactly its own scope.
    let wide = mint(
        operator,
        BlobsScope {
            put: true,
            read: BTreeSet::from([a, b]),
            ..Default::default()
        },
        Rights::USE | Rights::NARROW,
    )
    .await
    .unwrap();
    let narrowed = mint(wide, reading(&[a]), Rights::USE).await.unwrap();
    assert!(stat(narrowed, a).await.unwrap().info.is_some());
    assert!(matches!(
        stat(narrowed, b).await,
        Err(ClientError::Method(BlobsError::Denied))
    ));
    denied(
        mint(
            wide,
            BlobsScope {
                put: true,
                read: BTreeSet::from([a, b, c]),
                ..Default::default()
            },
            Rights::USE,
        )
        .await,
    );

    // Only the operator's root capability mints from nothing: another actor's identity is refused, and
    // a request with no credential is unauthenticated.
    denied(
        mint(
            Authorization::identity(node.core.drawers_actor.capability),
            put_only.clone(),
            Rights::USE,
        )
        .await,
    );
    let anonymous = node
        .core
        .blobs
        .client
        .call(
            RequestContext::root(),
            MintBlobsCapability {
                capability: None,
                scope: put_only,
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            anonymous,
            ClientError::Method(BlobsError::Context(
                method_core::ContextError::Unauthenticated
            ))
        ),
        "{anonymous:?}"
    );
    shutdown(node, stop).await;
}

/// A handle reaching a drawer reads the blobs its inventories pin (the ciphertext of a document's
/// blobs; the plaintext waits for a sensitive inventory), through real handles: the
/// operator mints the reach, a narrower handle can only be minted for a drawer it holds at no more
/// than its own access, and a blob the drawer does not pin is refused.
#[tokio::test]
async fn a_blobs_handle_reaching_a_drawer_reads_what_the_drawer_inventories_pin() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql.clone()))
        .await
        .unwrap();
    let drawer = default_drawer(&node).await;
    let unheld = DocId::new([9; 32]);
    let info = put_bytes(&node, b"a blob a drawer inventories").await;
    let loose = put_bytes(&node, b"a blob no drawer inventories").await;
    let placement = format!("drawer {drawer}");
    let created = node
        .core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: capability(
                    &node,
                    DocScope {
                        create: BTreeSet::from([placement.clone()]),
                        ..Default::default()
                    },
                )
                .await,
                command: "drawer-reach-content".to_owned().try_into().unwrap(),
                placement,
                datums: BTreeMap::from([(
                    DatumKey::from_text(big_blobs_core::Blob::ID, "main").unwrap(),
                    json!({
                        "mime": "application/octet-stream",
                        "digest": info.blob_id.digest_str(),
                        "lengthOctets": info.length_octets,
                    }),
                )]),
            },
        )
        .await
        .unwrap();

    let mint = async |authorization: Authorization, drawers: &[(&DocId, DrawerAccess)], rights| {
        node.core
            .blobs
            .client
            .call_with(
                RequestContext::root(),
                authorization.metadata(),
                MintBlobsCapability {
                    capability: None,
                    scope: BlobsScope {
                        drawers: drawers
                            .iter()
                            .map(|(drawer, access)| ((*drawer).clone(), *access))
                            .collect(),
                        ..Default::default()
                    },
                    rights,
                    subject: None,
                },
            )
            .await
            .map(|capability| Authorization {
                authority: capability.capability_id,
                signer: authorization.signer,
            })
    };
    let operator = operator(&node);
    let reading = mint(
        operator,
        &[(&drawer, DrawerAccess::Read)],
        Rights::USE | Rights::NARROW,
    )
    .await
    .unwrap();
    let unheld_reach = mint(operator, &[(&unheld, DrawerAccess::Read)], Rights::USE)
        .await
        .unwrap();
    let read = async |handle: Authorization, blob: BlobId| {
        let body = node
            .core
            .blobs
            .read(RequestContext::root(), handle.authority, blob, None)
            .await?;
        Ok::<_, ClientError<BlobsError>>(body.collect(1 << 20).await.unwrap())
    };
    // The drawer's public inventory pins what the blob workers retain for the document: the
    // ciphertext of its blob, which is what a drawer handle reads (the plaintext is pinned by no
    // inventory until a sensitive one exists). The document's retention row links the two.
    let cipher: BlobId = loop {
        let rows: Vec<(String,)> = sql
            .query(
                "SELECT digest FROM big_blobs_retention WHERE doc_id = ? AND plaintext = ?",
                (created.doc_id.to_string(), info.blob_id.to_string()),
            )
            .await
            .unwrap()
            .all()
            .unwrap();
        if let Some((digest,)) = rows.into_iter().next() {
            break digest.parse().unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    // The pin is authorized before the ciphertext's bytes are all in the store (an announced blob is
    // read once it is complete), so a read that starts early is retried.
    let read_cipher = loop {
        let body = match node
            .core
            .blobs
            .read(RequestContext::root(), reading.authority, cipher, None)
            .await
        {
            Ok(body) => body,
            Err(ClientError::Method(BlobsError::Denied)) => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                continue;
            }
            Err(error) => panic!("{error:?}"),
        };
        match body.collect(1 << 20).await {
            Ok(bytes) => break bytes,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    };
    assert!(
        read_cipher.len() > info.length_octets as usize,
        "a ciphertext carries its overhead"
    );
    // The plaintext is no inventory's pin, so a drawer reach does not read it.
    for (handle, blob) in [
        (reading, info.blob_id),
        (reading, loose.blob_id),
        (unheld_reach, cipher),
    ] {
        assert!(
            matches!(
                read(handle, blob).await,
                Err(ClientError::Method(BlobsError::Denied))
            ),
            "{blob}"
        );
    }
    // A handle mints only drawer reaches it holds, at no more than the access it holds.
    mint(reading, &[(&drawer, DrawerAccess::Read)], Rights::USE)
        .await
        .unwrap();
    for refused in [
        mint(reading, &[(&drawer, DrawerAccess::Write)], Rights::USE).await,
        mint(reading, &[(&unheld, DrawerAccess::Read)], Rights::USE).await,
    ] {
        assert!(
            matches!(refused, Err(ClientError::Method(BlobsError::Denied))),
            "{refused:?}"
        );
    }
    shutdown(node, stop).await;
}
