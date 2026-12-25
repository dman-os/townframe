//! The page's side of the port: typed clients of the node it shares a browser with, over the
//! message-port transport (`service_port_rs`), including [`PageClient`] ([`open_page_client`]) for
//! multi-context drawer/document sync and [`page_scenario`] for end-to-end docs, blobs, and nodule
//! verification.
//!
//! The page holds typed clients (`Client<DrawersProtocol>`, `Client<DocsProtocol>`,
//! `Client<BlobsProtocol>`, `Client<CartridgesProtocol>`, `Client<NodulesProtocol>`) over
//! [`MessagePortTransport`](service_port_rs::MessagePortTransport): the service protocol a native
//! client speaks over a socket, with no browser-specific API.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_blobs_core::BlobInfo;
use big_blobs_core::BlobsProtocol;
use big_blobs_core::BlobsScope;
use big_blobs_core::ImportFile;
use big_blobs_core::MintBlobsCapability;
use big_blobs_core::PutBlob;
use big_blobs_core::ReadBlob;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumPin;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Nsid;
use big_cabinet_core::dmeta::DocId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::DrawersProtocol;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::PrepareAdmission;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::reference::Location;
use big_cartridges_core::Cartridge;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Component as ManifestComponent;
use big_cartridges_core::ComponentExport;
use big_cartridges_core::Digest;
use big_cartridges_core::MicroContribution;
use big_cartridges_core::Necessity;
use big_cartridges_core::Nodule;
use big_cartridges_core::Permbind;
use big_cartridges_core::PermbindDatum;
use big_cartridges_core::PermbindMethod;
use big_cartridges_core::PermbindNet;
use big_cartridges_core::Routine;
use big_cartridges_core::RoutineImpl;
use big_cartridges_core::RoutineUse;
use big_cartridges_core::Version;
use big_cartridges_core::WasmComponent;
use big_cartridges_core::config::Component as CartridgeComponent;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::config::NetTarget;
use big_cartridges_core::protocol::CartridgesProtocol;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::GetPublisher;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::SetCartridgeGrant;
use big_cartridges_core::protocol::StageCartridgeVersion;
use big_cartridges_core::registry::version_pin;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::MintDispatchCapability;
use big_dispatch_core::Readiness;
use big_node_core::GetNodeInfo;
use big_node_core::NodeInfo;
use big_nodule_core::protocol::GetNodule;
use big_nodule_core::protocol::NodulesProtocol;
use daytxt_views::Note;
use method_core::ByteBody;
use method_core::Method;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_client_core_rs::xrpc::HttpTransport as _;
use service_client_core_rs::xrpc::Xrpc;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::encode_request;
use service_client_core_rs::xrpc::write_context_headers;
use service_core_rs::Body;
use service_core_rs::Envelope;
use service_core_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

const TEST_AUTHORITY: &str = "org.example.test";
const TEST_ECHO: &str = "org.example.test.echo";
const TEST_CONFIG: &str = "org.example.test.config";
const TEST_RELAY: &str = "org.example.test.relay";
const TEST_FETCH: &str = "org.example.test.fetch";
const TEST_NET: &str = "net";
const TEST_SETTINGS: &str = "org.example.test.settings";
const PEER_AUTHORITY: &str = "org.example.echo";
const PEER_ECHO: &str = "org.example.echo.echo";
const MICROS_HANDLES: &str = "org.example.daybook.micros.handles";

fn failure(error: impl std::fmt::Debug) -> JsError {
    JsError::new(&format!("{error:?}"))
}

fn procedure_lexicon(nsid: &str) -> Value {
    json!({
        "lexicon": 1,
        "id": nsid,
        "defs": { "main": {
            "type": "procedure",
            "input": {
                "encoding": "application/json",
                "schema": { "type": "object", "properties": {} }
            },
            "output": {
                "encoding": "application/json",
                "schema": { "type": "object", "properties": {} }
            }
        }}
    })
}

fn setting_lexicon(nsid: &str) -> Value {
    json!({
        "lexicon": 1,
        "id": nsid,
        "defs": {
            "main": {
                "type": "object",
                "properties": {}
            }
        }
    })
}

struct PortClients {
    transport: service_port_rs::MessagePortTransport,
    docs: Client<DocsProtocol>,
    drawers: Client<DrawersProtocol>,
    blobs: Client<BlobsProtocol>,
    dispatch: Client<DispatchProtocol>,
    cartridges: Client<CartridgesProtocol>,
    nodules: Client<NodulesProtocol>,
}

impl PortClients {
    fn open(port: web_sys::MessagePort) -> Self {
        let (sink, stream) = service_port_rs::web::page_end(port);
        let (transport, driver) = service_port_rs::client(sink, stream);
        wasm_bindgen_futures::spawn_local(driver);
        Self {
            docs: Client::new(Transport::remote(transport.clone())),
            drawers: Client::new(Transport::remote(transport.clone())),
            blobs: Client::new(Transport::remote(transport.clone())),
            dispatch: Client::new(Transport::remote(transport.clone())),
            cartridges: Client::new(Transport::remote(transport.clone())),
            nodules: Client::new(Transport::remote(transport.clone())),
            transport,
        }
    }

    /// One procedure as the operator, returning its status and parsed JSON body even when the
    /// operation answered an error envelope.
    async fn procedure_response(
        &self,
        nsid: &str,
        input: Value,
    ) -> Result<(http::StatusCode, Value), JsError> {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        write_context_headers(
            &mut headers,
            &RequestContext::root(),
            &HttpMetadata::default(),
        )
        .map_err(failure)?;
        let response = self
            .transport
            .send(XrpcRequest {
                method: http::Method::POST,
                path: format!("xrpc/{nsid}"),
                headers,
                body: XrpcBody::Json(serde_json::to_vec(&input).map_err(failure)?),
            })
            .await
            .map_err(failure)?;
        let XrpcBody::Json(body) = response.body else {
            return Err(failure(format!("{nsid} answered with a byte body")));
        };
        let body = serde_json::from_slice(&body).map_err(failure)?;
        Ok((response.status, body))
    }

    async fn call_procedure_json(&self, nsid: &str, input: Value) -> Result<Value, JsError> {
        let (status, body) = self.procedure_response(nsid, input).await?;
        if !status.is_success() {
            return Err(failure(format!("{nsid} answered {status}: {body}")));
        }
        Ok(body)
    }

    async fn xrpc_status(&self, request: XrpcRequest) -> Result<Value, JsError> {
        let response = self.transport.send(request).await.map_err(failure)?;
        let XrpcBody::Json(body) = response.body else {
            return Err(failure("status probe answered with a byte body"));
        };
        let body: Value = serde_json::from_slice(&body).map_err(failure)?;
        Ok(json!({
            "status": response.status.as_u16(),
            "error": body.get("error").and_then(Value::as_str),
        }))
    }

    async fn mint_doc(&self, scope: DocScope) -> Result<CapId, JsError> {
        self.docs
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map(|minted| minted.capability_id)
            .map_err(failure)
    }

    async fn node_info(&self) -> Result<NodeInfo, JsError> {
        // The node's facts are a query with no protocol behind them (see `big_node_core::info`), so
        // the page asks it as raw XRPC, which is what every client does for it.
        let response = self
            .transport
            .send(
                encode_request(
                    <GetNodeInfo as Method>::XRPC,
                    &RequestContext::root(),
                    &HttpMetadata::default(),
                    &GetNodeInfo {},
                )
                .map_err(failure)?,
            )
            .await
            .map_err(failure)?;
        let XrpcBody::Json(body) = response.body else {
            return Err(failure("node info answered with a byte body"));
        };
        if !response.status.is_success() {
            return Err(failure(format!(
                "node info answered {}: {}",
                response.status,
                String::from_utf8_lossy(&body)
            )));
        }
        serde_json::from_slice(&body).map_err(failure)
    }

    async fn exercise_docs(&self, info: &NodeInfo, steps: &mut Vec<String>) -> Result<(), JsError> {
        let placement = format!("drawer {}", info.default_drawer.drawer);
        let writer = self
            .mint_doc(DocScope {
                create: BTreeSet::from([placement.clone()]),
                ..DocScope::default()
            })
            .await?;
        let key: DatumKey = format!("{}/main", Note::ID).parse().map_err(failure)?;
        let created = self
            .docs
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability: writer,
                    command: CommandId::try_from("page-note".to_owned()).map_err(failure)?,
                    placement,
                    datums: BTreeMap::from([(
                        key.clone(),
                        json!({"$type": Note::ID, "value": "written by the page"}),
                    )]),
                },
            )
            .await
            .map_err(failure)?;
        steps.push("the page created a document in the default drawer".to_owned());

        let reader = self
            .mint_doc(DocScope {
                read: DocScope::read_all([created.doc_id.clone()]),
                ..DocScope::default()
            })
            .await?;
        let read = self
            .docs
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: reader,
                    doc_id: created.doc_id,
                    at: At::Current,
                    datums: Some(BTreeSet::from([key.clone()])),
                    optimistic: false,
                },
            )
            .await
            .map_err(failure)?;
        let datum =
            serde_json::to_string(read.datums.get(&key).ok_or_else(|| failure("no datum"))?)
                .map_err(failure)?;
        if !datum.contains("written by the page") {
            return Err(failure(format!("the document read back as {datum}")));
        }
        steps.push("the page read the document back".to_owned());
        Ok(())
    }

    async fn exercise_blobs(
        &self,
        test_guest: &[u8],
        steps: &mut Vec<String>,
    ) -> Result<(), JsError> {
        let put_cap = self
            .blobs
            .call(
                RequestContext::root(),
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
            .map_err(failure)?
            .capability_id;
        // A byte-input call has no request without its stream, so it travels as the envelope
        // that carries one through the generic HTTP adapter; the `Transport` wrapper refuses it.
        let uploaded: BlobInfo = service_client_core_rs::Client::new(Xrpc(self.transport.clone()))
            .call_with_metadata(
                Envelope::new(
                    RequestContext::root(),
                    PutBlob {
                        capability: put_cap,
                    },
                )
                .with_body(Body::Bytes(ByteBody::from_bytes(test_guest.to_vec()))),
            )
            .await
            .map_err(failure)?
            .output;
        if uploaded.length_octets != test_guest.len() as u64 {
            return Err(failure(format!(
                "uploaded blob length {} != {}",
                uploaded.length_octets,
                test_guest.len()
            )));
        }
        let read_cap = self
            .blobs
            .call(
                RequestContext::root(),
                MintBlobsCapability {
                    capability: None,
                    scope: BlobsScope {
                        read: BTreeSet::from([uploaded.blob_id]),
                        ..Default::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map_err(failure)?
            .capability_id;
        let read_request = encode_request(
            <ReadBlob as Method>::XRPC,
            &RequestContext::root(),
            &HttpMetadata::default(),
            &ReadBlob {
                capability: read_cap,
                blob_id: uploaded.blob_id,
            },
        )
        .map_err(failure)?;
        let read_response = self.transport.send(read_request).await.map_err(failure)?;
        if !read_response.status.is_success() {
            return Err(failure(format!(
                "blobs.read answered {}",
                read_response.status
            )));
        }
        let XrpcBody::Bytes(stream) = read_response.body else {
            return Err(failure("blobs.read answered with a JSON body"));
        };
        let roundtrip = stream
            .collect((test_guest.len() + 1) as u64)
            .await
            .map_err(failure)?;
        if roundtrip.as_ref() != test_guest {
            return Err(failure("blob read-back bytes differed from uploaded guest"));
        }
        steps.push("the page uploaded and read back the nodule component blob".to_owned());
        Ok(())
    }

    async fn install_published(&self, id: &CartridgeId, version: &Version) -> Result<(), JsError> {
        let doc_id: DocId = self
            .cartridges
            .call(RequestContext::root(), GetCartridge { id: id.clone() })
            .await
            .map_err(failure)?
            .doc_id;
        let reader = self
            .mint_doc(DocScope {
                read: DocScope::read_all([doc_id.clone()]),
                ..DocScope::default()
            })
            .await?;
        let heads = self
            .docs
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: reader,
                    doc_id: doc_id.clone(),
                    at: At::Current,
                    datums: Some(BTreeSet::new()),
                    optimistic: false,
                },
            )
            .await
            .map_err(failure)?
            .heads;
        self.nodules
            .call(
                RequestContext::root(),
                InstallCartridge {
                    cartridge: version_pin(doc_id, version, heads),
                },
            )
            .await
            .map(|_| ())
            .map_err(failure)
    }

    async fn publish_peer_echo(
        &self,
        publisher: &str,
        version: &Version,
        components: BTreeMap<String, ManifestComponent>,
    ) -> Result<(), JsError> {
        // Publish, install and enable `<publisher>/echo` as the target of `relay` (a cartridge only
        // requests methods outside its own authority).
        let peer_id = CartridgeId::new(publisher, "echo").map_err(failure)?;
        let staged = self
            .cartridges
            .call(
                RequestContext::root(),
                StageCartridgeVersion {
                    id: peer_id.clone(),
                    version: version.clone(),
                    lexicons: BTreeMap::from([(
                        PEER_ECHO.parse().map_err(failure)?,
                        serde_json::from_value(procedure_lexicon(PEER_ECHO)).map_err(failure)?,
                    )]),
                    sidecars: BTreeMap::new(),
                    components,
                },
            )
            .await
            .map_err(failure)?;
        let mut nodule = Nodule::default();
        nodule.routines.insert(
            "echo".to_owned(),
            Routine {
                r#impl: RoutineImpl::ComponentExport(ComponentExport {
                    component: "handler".to_owned(),
                    export: "handle".to_owned(),
                    extra: Default::default(),
                }),
                implements: PEER_ECHO.parse().map_err(failure)?,
                uses: BTreeMap::new(),
                extra: Default::default(),
            },
        );
        let mut envelope = Cartridge::new(peer_id.clone(), version.clone());
        envelope.authority = Some(PEER_AUTHORITY.to_owned());
        envelope.nodule = Some(nodule);
        envelope.lexicons = staged.lexicons;
        envelope.sidecars = staged.sidecars;
        envelope.components = staged.components;
        self.cartridges
            .call(RequestContext::root(), PublishCartridgeVersion { envelope })
            .await
            .map_err(failure)?;
        self.install_published(&peer_id, version).await?;
        self.nodules
            .call(
                RequestContext::root(),
                SetCartridgeEnabled {
                    cartridge_id: peer_id,
                    component: CartridgeComponent::Nodule,
                    enabled: true,
                },
            )
            .await
            .map(|_| ())
            .map_err(failure)
    }

    async fn publish_test_cartridge(
        &self,
        publisher: &str,
        version: &Version,
        components: BTreeMap<String, ManifestComponent>,
        net_host: &str,
        net_port: u16,
    ) -> Result<CartridgeId, JsError> {
        let cartridge_id = CartridgeId::new(publisher, "test").map_err(failure)?;
        let mut lexicons = BTreeMap::new();
        for (nsid, file) in [
            (TEST_ECHO, procedure_lexicon(TEST_ECHO)),
            (TEST_CONFIG, procedure_lexicon(TEST_CONFIG)),
            (TEST_RELAY, procedure_lexicon(TEST_RELAY)),
            (TEST_FETCH, procedure_lexicon(TEST_FETCH)),
            (TEST_SETTINGS, setting_lexicon(TEST_SETTINGS)),
        ] {
            let parsed: Nsid = nsid.parse().map_err(failure)?;
            lexicons.insert(parsed, serde_json::from_value(file).map_err(failure)?);
        }
        let staged = self
            .cartridges
            .call(
                RequestContext::root(),
                StageCartridgeVersion {
                    id: cartridge_id.clone(),
                    version: version.clone(),
                    lexicons,
                    sidecars: BTreeMap::new(),
                    components,
                },
            )
            .await
            .map_err(failure)?;

        let uses = BTreeMap::from([
            (
                TEST_SETTINGS.to_owned(),
                RoutineUse {
                    read: true,
                    write: true,
                    ..Default::default()
                },
            ),
            (PEER_ECHO.to_owned(), RoutineUse::default()),
            (TEST_NET.to_owned(), RoutineUse::default()),
        ]);
        let mut nodule = Nodule::default();
        for (key, nsid) in [
            ("echo", TEST_ECHO),
            ("config", TEST_CONFIG),
            ("relay", TEST_RELAY),
            ("fetch", TEST_FETCH),
        ] {
            nodule.routines.insert(
                key.to_owned(),
                Routine {
                    r#impl: RoutineImpl::ComponentExport(ComponentExport {
                        component: "handler".to_owned(),
                        export: "handle".to_owned(),
                        extra: Default::default(),
                    }),
                    implements: nsid.parse().map_err(failure)?,
                    uses: uses.clone(),
                    extra: Default::default(),
                },
            );
        }

        let mut envelope = Cartridge::new(cartridge_id.clone(), version.clone());
        envelope.authority = Some(TEST_AUTHORITY.to_owned());
        envelope
            .settings
            .insert(TEST_SETTINGS.parse().map_err(failure)?);
        envelope.permbinds.insert(
            TEST_SETTINGS.to_owned(),
            Permbind::Datum(PermbindDatum {
                nsid: TEST_SETTINGS.parse().map_err(failure)?,
                description: TEST_SETTINGS.to_owned(),
                read: Some(Necessity::Required),
                write: Some(Necessity::Required),
                create: None,
                delete: None,
                extra: Default::default(),
            }),
        );
        envelope.permbinds.insert(
            PEER_ECHO.to_owned(),
            Permbind::Method(PermbindMethod {
                nsid: PEER_ECHO.parse().map_err(failure)?,
                description: PEER_ECHO.to_owned(),
                necessity: Necessity::Optional,
                min_revision: None,
                extra: Default::default(),
            }),
        );
        // The one `#net` permbind: browser-workable, since this node has no client but the page's
        // `fetch`, and naming the HTTPS fixture the host script serves at `net_host:net_port`. A
        // public name: admission refuses a permbind that names this machine or a private network.
        envelope.permbinds.insert(
            TEST_NET.to_owned(),
            Permbind::Net(PermbindNet {
                host: net_host.to_owned(),
                port: Some(net_port),
                methods: None,
                browser: true,
                description: "the HTTPS fixture".to_owned(),
                extra: Default::default(),
            }),
        );
        envelope.nodule = Some(nodule);
        envelope.micro = Some(MicroContribution {
            uses: Default::default(),
            component: "handler".to_owned(),
            schema: "org.example.clay.micro.manifest".to_owned(),
            description: Default::default(),
            extra: Default::default(),
        });
        envelope.lexicons = staged.lexicons;
        envelope.sidecars = staged.sidecars;
        envelope.components = staged.components;
        self.cartridges
            .call(RequestContext::root(), PublishCartridgeVersion { envelope })
            .await
            .map_err(failure)?;
        self.install_published(&cartridge_id, version).await?;
        Ok(cartridge_id)
    }

    /// What the test nodule's `fetch` routine answers for a request of `method` with `headers` to
    /// `url`: `{ status, body }`, the status being the destination's or the host's refusal.
    async fn fetch(
        &self,
        url: &str,
        method: &str,
        headers: Value,
    ) -> Result<(u16, Value), JsError> {
        let fetched = self
            .call_procedure_json(
                TEST_FETCH,
                json!({ "url": url, "method": method, "headers": headers }),
            )
            .await?;
        let status = fetched["status"]
            .as_u64()
            .ok_or_else(|| failure(format!("fetch answered no status: {fetched}")))?;
        Ok((
            u16::try_from(status).map_err(failure)?,
            fetched["body"].clone(),
        ))
    }

    /// The test nodule's `#net` requests, through the page's `fetch` to the host script's HTTPS
    /// fixture at `net_host:net_port`.
    async fn exercise_net(
        &self,
        cartridge_id: &CartridgeId,
        net_host: &str,
        net_port: u16,
    ) -> Result<(), JsError> {
        // A browser-workable permbind reaches HTTPS only, so this is the form its requests take.
        let net_origin = format!("https://{net_host}:{net_port}");
        let thing = format!("{net_origin}/thing");
        // A `#net` request is the node's to allow: declared but ungranted it is the cartridge's
        // `MissingAuthority`, and nothing leaves the worker for it.
        let (code, body) = self.fetch(&thing, "GET", json!({})).await?;
        if code != 403 || body["error"] != "MissingAuthority" {
            return Err(failure(format!(
                "an ungranted #net request answered {code}: {body}"
            )));
        }
        self.nodules
            .call(
                RequestContext::root(),
                SetCartridgeGrant {
                    cartridge_id: cartridge_id.clone(),
                    grant: GrantKey::Net(
                        NetTarget::new(net_host, Some(net_port))
                            .map_err(|error| failure(format!("{error:?}")))?,
                    ),
                    value: Some(GrantBody::present()),
                },
            )
            .await
            .map_err(failure)?;

        // Granted, the worker's `fetch` performs it: the destination sees the guest's own
        // header and never the routine's capability, which is the node's.
        let (code, body) = self
            .fetch(&thing, "GET", json!({ "x-trace": "from-the-guest" }))
            .await?;
        if code != 200
            || body["path"] != "/thing"
            || body["seen"]["x-trace"] != "from-the-guest"
            || !body["seen"]["x-nodule-capability"].is_null()
            || !body["seen"]["cookie"].is_null()
        {
            return Err(failure(format!(
                "a granted #net request answered {code}: {body}"
            )));
        }
        // A redirect is followed by the browser, never shown to the guest, and each place it
        // lands is authorized: the same host answers, another one is refused.
        let (code, body) = self
            .fetch(&format!("{net_origin}/redirect"), "GET", json!({}))
            .await?;
        if code != 200 || body["path"] != "/thing" || body["search"] != "?followed=yes" {
            return Err(failure(format!(
                "a followed #net redirect answered {code}: {body}"
            )));
        }
        for (url, why) in [
            (
                format!("{net_origin}/elsewhere"),
                "a redirect to another host",
            ),
            (thing.replace("https://", "http://"), "plain HTTP"),
        ] {
            let (code, body) = self.fetch(&url, "GET", json!({})).await?;
            if code != 403 || body["error"] != "Denied" {
                return Err(failure(format!("{why} answered {code}: {body}")));
            }
        }
        let (code, body) = self
            .fetch(&thing, "GET", json!({ "cookie": "session=the-page's" }))
            .await?;
        if code != 403 || body["error"] != "Denied" {
            return Err(failure(format!(
                "a forbidden header answered {code}: {body}"
            )));
        }
        Ok(())
    }

    async fn exercise_nodules(
        &self,
        cartridge_id: &CartridgeId,
        steps: &mut Vec<String>,
    ) -> Result<(), JsError> {
        self.nodules
            .call(
                RequestContext::root(),
                SetCartridgeEnabled {
                    cartridge_id: cartridge_id.clone(),
                    component: CartridgeComponent::Micro,
                    enabled: true,
                },
            )
            .await
            .map_err(failure)?;
        let handles = self
            .call_procedure_json(
                MICROS_HANDLES,
                json!({ "cartridgeId": cartridge_id.to_string() }),
            )
            .await?;
        let expected_micro = format!("{cartridge_id}/micro/main");
        if handles["micros"][0]["micro"].as_str() != Some(expected_micro.as_str())
            || handles["micros"][0]["handles"]["dispatch"]
                .as_str()
                .is_none()
        {
            return Err(failure(format!(
                "unexpected micros.handles output: {handles}"
            )));
        }
        steps.push("the core micros nodule minted handles for the installed micro".to_owned());

        self.nodules
            .call(
                RequestContext::root(),
                SetCartridgeEnabled {
                    cartridge_id: cartridge_id.clone(),
                    component: CartridgeComponent::Nodule,
                    enabled: true,
                },
            )
            .await
            .map_err(failure)?;
        self.nodules
            .call(
                RequestContext::root(),
                SetCartridgeGrant {
                    cartridge_id: cartridge_id.clone(),
                    grant: GrantKey::Method(PEER_ECHO.to_owned()),
                    value: Some(GrantBody::present()),
                },
            )
            .await
            .map_err(failure)?;
        let status = self
            .nodules
            .call(
                RequestContext::root(),
                GetNodule {
                    cartridge_id: cartridge_id.clone(),
                },
            )
            .await
            .map_err(failure)?;
        if status.readiness != Readiness::Ready {
            return Err(failure(format!("test nodule not ready: {status:?}")));
        }

        let echoed = self
            .call_procedure_json(TEST_ECHO, json!({ "hello": "browser" }))
            .await?;
        if echoed["input"] != json!({ "hello": "browser" })
            || echoed["noduleCapability"].as_str().is_none()
            || echoed["actorCapability"].as_str().is_none()
        {
            return Err(failure(format!("unexpected echo output: {echoed}")));
        }

        self.call_procedure_json(
            TEST_CONFIG,
            json!({
                "action": "write",
                "tag": TEST_SETTINGS,
                "slot": "main",
                "value": { "enabled": true },
            }),
        )
        .await?;
        let config_read = self
            .call_procedure_json(TEST_CONFIG, json!({ "action": "read" }))
            .await?;
        if config_read.get("org.example.test.settings/main").is_none() {
            return Err(failure(format!(
                "nodule config write was not readable: {config_read}"
            )));
        }

        let relayed = self
            .call_procedure_json(
                TEST_RELAY,
                json!({
                    "operation": PEER_ECHO,
                    "input": { "hop": 2 },
                }),
            )
            .await?;
        if relayed["status"] != 200 || relayed["body"]["input"] != json!({ "hop": 2 }) {
            return Err(failure(format!("unexpected relay output: {relayed}")));
        }
        steps.push("the test nodule answered echo, config and relay over the port".to_owned());
        Ok(())
    }
}

/// Runs the page's scenario against the node at the other end of `port` and returns the steps it
/// passed as a JSON array of strings: node info, document write/read, blob put/read, core `micros`
/// nodule invocation, publishing/installing/enabling/invoking `test_nodule_guest.wasm`, and its
/// `#net` requests through the page's `fetch` to `net_host:net_port` (the HTTPS fixture the host
/// script serves).
#[wasm_bindgen]
pub async fn page_scenario(
    port: web_sys::MessagePort,
    test_guest: Vec<u8>,
    net_host: String,
    net_port: u16,
) -> Result<String, JsError> {
    let clients = PortClients::open(port);
    let mut steps = Vec::new();
    let info = clients.node_info().await?;
    steps.push(format!(
        "the page asked node info over the port: node {}",
        info.node_id
    ));
    clients.exercise_docs(&info, &mut steps).await?;
    clients.exercise_blobs(&test_guest, &mut steps).await?;

    let publisher = clients
        .cartridges
        .call(RequestContext::root(), GetPublisher {})
        .await
        .map_err(failure)?
        .publisher;
    let version: Version = "1.0.0".parse().map_err(failure)?;
    let placeholder =
        DatumPin::new(Location::parse("dtxt:datum:self/handler/main").map_err(failure)?);
    let components = BTreeMap::from([(
        "handler".to_owned(),
        ManifestComponent::Wasm(WasmComponent {
            bytes: placeholder,
            digest: Digest::of(&test_guest),
            size: test_guest.len() as u64,
            media_type: "application/wasm".to_owned(),
            extra: Default::default(),
        }),
    )]);

    clients
        .publish_peer_echo(&publisher, &version, components.clone())
        .await?;
    let cartridge_id = clients
        .publish_test_cartridge(&publisher, &version, components, &net_host, net_port)
        .await?;
    clients.exercise_nodules(&cartridge_id, &mut steps).await?;
    clients
        .exercise_net(&cartridge_id, &net_host, net_port)
        .await?;
    steps.push(
        "the test nodule reached #net through the page's fetch once granted, followed a redirect, \
         and was refused another host, plain HTTP and a forbidden header"
            .to_owned(),
    );

    Ok(serde_json::to_string(&steps).expect("strings serialize"))
}

/// The page acts as operator of an ephemeral node. Both the live and intercepted runs install
/// the production service. Only the intercepted run asks for a second read after a simulated push.
#[wasm_bindgen]
pub async fn forges_scenario(
    port: web_sys::MessagePort,
    component: Vec<u8>,
    recipe: Vec<u8>,
    expect_push: bool,
) -> Result<String, JsError> {
    const LIST: &str = "org.example.forges.listPullRequests";
    const GET: &str = "org.example.forges.getPullRequest";
    let clients = PortClients::open(port);
    let composition =
        clay_node::RemoteComposition::open(clients.transport.clone(), clients.transport.clone());
    let operator = composition.operator();
    let result = async {
        let id = operator
            .install_service(&recipe, component)
            .await
            .map_err(|error| JsError::new(&format!("{error:#}")))?;
        let net = NetTarget::new("api.github.com", Some(443)).map_err(failure)?;
        let access = operator
            .access()
            .await
            .map_err(|error| JsError::new(&format!("{error:#}")))?;
        let service = access
            .iter()
            .find(|access| access.cartridge_id == id)
            .ok_or_else(|| failure("the installed forge service is absent from node access"))?;
        if !service.permbinds.contains_key("github") || !service.grants.is_empty() {
            return Err(failure(format!(
                "unexpected forge access before grant: {service:?}"
            )));
        }
        let repo =
            json!({"forge": "github", "instance": "github.com", "path": "dman-os/townframe"});
        let list = json!({"repo": repo, "state": "open", "page": {"perPage": 1}});
        let denied = async || {
            // A refusal inside the JS method is its domain error, not an HTTP 403 from dispatch.
            let (status, body) = clients.procedure_response(LIST, list.clone()).await?;
            let refusal = &body["operationError"]["Context"]["MissingAuthority"];
            if status != http::StatusCode::BAD_REQUEST
                || body["error"] != "MissingAuthority"
                || refusal["cartridge"] != json!(id)
                || refusal["permbind"] != "github"
            {
                return Err(failure(format!(
                    "expected network refusal, got {status}: {body}"
                )));
            }
            Ok(())
        };
        let set_grant = async |value| {
            operator
                .call(SetCartridgeGrant {
                    cartridge_id: id.clone(),
                    grant: GrantKey::Net(net.clone()),
                    value,
                })
                .await
                .map_err(failure)
        };
        denied().await?;
        set_grant(Some(GrantBody::present())).await?;
        let page = clients.call_procedure_json(LIST, list.clone()).await?;
        if !page["items"][0]["number"].is_u64() || page["items"][0]["state"] != "open" {
            return Err(failure("expected an open pull request"));
        }

        let read = clients
            .call_procedure_json(
                GET,
                json!({
                    "repo": repo,
                    "number": 563,
                    "commits": {"perPage": 2},
                    "files": {"perPage": 2},
                }),
            )
            .await?;
        let pull = &read["pullRequest"];
        let head = &pull["head"]["sha"];
        let moved = if expect_push {
            let (status, body) = clients
                .procedure_response(
                    GET,
                    json!({
                        "repo": repo, "number": 563, "head": head,
                    }),
                )
                .await?;
            if status != http::StatusCode::BAD_REQUEST
                || body["error"] != "Moved"
                || body.get("files").is_some()
                || body.get("commits").is_some()
            {
                return Err(failure(format!("expected Moved, got {status}: {body}")));
            }
            body["operationError"]["Moved"]["head"].clone()
        } else {
            Value::Null
        };
        set_grant(None).await?;
        denied().await?;
        let file = &read["files"]["items"][0];
        Ok(json!({
            "id": id, "number": pull["number"], "repo": pull["repo"]["id"],
            "state": pull["state"], "base": pull["base"]["sha"], "head": head,
            "commit": read["commits"]["items"][0]["sha"], "path": file["path"],
            "patch": file["patch"], "moved": moved,
        })
        .to_string())
    }
    .await;
    composition.stop().await;
    result
}

/// Interactive XRPC client over a page `MessagePort`, used by multi-context browser specs to drive
/// node info, shared drawers, realm admissions, and document sync through the same port protocol.
#[wasm_bindgen]
pub struct PageClient(PortClients);

#[wasm_bindgen]
pub fn open_page_client(port: web_sys::MessagePort) -> PageClient {
    PageClient(PortClients::open(port))
}

/// Opens the same typed page client over a guest port. Unlike the operator port, the serving edge
/// admits no anonymous caller and stamps authorized calls remote.
#[wasm_bindgen]
pub fn open_guest_client(port: web_sys::MessagePort) -> PageClient {
    open_page_client(port)
}

/// Exercises the guest edge through existing operations and returns only HTTP statuses and error
/// names. The capabilities minted by the operator stay in this page scenario.
#[wasm_bindgen]
pub async fn guest_port_scenario(
    operator_port: web_sys::MessagePort,
    guest_port: web_sys::MessagePort,
) -> Result<String, JsError> {
    let operator = open_page_client(operator_port);
    let guest = open_guest_client(guest_port);
    let anonymous = guest
        .0
        .xrpc_status(
            encode_request(
                <GetNodeInfo as Method>::XRPC,
                &RequestContext::root(),
                &HttpMetadata::default(),
                &GetNodeInfo {},
            )
            .map_err(failure)?,
        )
        .await?;
    let blobs_capability = operator
        .0
        .blobs
        .call(
            RequestContext::root(),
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
        .map_err(failure)?
        .capability_id;
    let dispatch_capability = operator
        .0
        .dispatch
        .call(
            RequestContext::root(),
            MintDispatchCapability {
                capability: None,
                scope: DispatchScope {
                    operations: BTreeSet::from([<ImportFile as Method>::XRPC.nsid.to_owned()]),
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .map_err(failure)?
        .capability_id;
    let authorized = guest
        .0
        .xrpc_status(
            // The typed encoder refuses a descriptor-input call over HTTP, so the probe writes
            // the request itself: the guest port must refuse it before anything reads its body.
            XrpcRequest {
                method: http::Method::POST,
                path: format!("xrpc/{}", <ImportFile as Method>::XRPC.nsid),
                headers: {
                    let mut headers = http::HeaderMap::new();
                    write_context_headers(
                        &mut headers,
                        &RequestContext::root(),
                        &Authorization::identity(dispatch_capability).metadata(),
                    )
                    .map_err(failure)?;
                    headers.insert(
                        http::header::CONTENT_TYPE,
                        http::HeaderValue::from_static("application/json"),
                    );
                    headers
                },
                body: XrpcBody::json(
                    serde_json::to_vec(&ImportFile {
                        capability: blobs_capability,
                    })
                    .map_err(failure)?,
                ),
            },
        )
        .await?;
    Ok(json!({
        "anonymous": anonymous,
        "authorized": authorized,
    })
    .to_string())
}

#[wasm_bindgen]
impl PageClient {
    pub async fn node_info(&self) -> Result<String, JsError> {
        let info = self.0.node_info().await?;
        serde_json::to_string(&info).map_err(failure)
    }

    pub async fn create_shared_drawer(&self) -> Result<String, JsError> {
        let reference = self
            .0
            .drawers
            .call(
                RequestContext::root(),
                CreateDrawer {
                    command: CommandId::try_from(big_cabinet_core::dmeta::Uuid7::new().to_string())
                        .map_err(failure)?,
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map_err(failure)?;
        serde_json::to_string(&reference).map_err(failure)
    }

    /// Issues an invite from an [`IssueInvite`] request, answering the issued references and link.
    /// The drawer service runs over the page port, so the page never receives a proxy proof or a
    /// manager's custody record to pass to a peer.
    pub async fn issue_invite(&self, request: &str) -> Result<String, JsError> {
        let request: IssueInvite = serde_json::from_str(request).map_err(failure)?;
        let issued = self
            .0
            .drawers
            .call(RequestContext::root(), request)
            .await
            .map_err(failure)?;
        serde_json::to_string(&issued).map_err(failure)
    }

    pub async fn open_invite(&self, invite_link: String) -> Result<String, JsError> {
        let opened = self
            .0
            .drawers
            .call(
                RequestContext::root(),
                OpenInvite {
                    capability: None,
                    invite_link,
                },
            )
            .await
            .map_err(failure)?;
        serde_json::to_string(&opened).map_err(failure)
    }

    pub async fn submit_invite_bid(
        &self,
        invite_link: String,
        display_name: String,
    ) -> Result<String, JsError> {
        let submitted = self
            .0
            .drawers
            .call(
                RequestContext::root(),
                SubmitInviteBid {
                    capability: None,
                    invite_link,
                    display_name: Some(display_name),
                    identity: None,
                },
            )
            .await
            .map_err(failure)?;
        serde_json::to_string(&submitted).map_err(failure)
    }

    pub async fn list_invites(&self, reference: &str) -> Result<String, JsError> {
        let request = ListInvites {
            capability: None,
            drawer: serde_json::from_str(reference).map_err(failure)?,
        };
        let listed = self
            .0
            .drawers
            .call(RequestContext::root(), request)
            .await
            .map_err(failure)?;
        serde_json::to_string(&listed.invites).map_err(failure)
    }

    pub async fn manage_invite(&self, request: &str) -> Result<(), JsError> {
        let request: ManageInvite = serde_json::from_str(request).map_err(failure)?;
        self.0
            .drawers
            .call(RequestContext::root(), request)
            .await
            .map_err(failure)
    }

    pub async fn list_members(&self, reference: &str) -> Result<String, JsError> {
        let request = ListMembers {
            capability: None,
            drawer: serde_json::from_str(reference).map_err(failure)?,
        };
        let roster = self
            .0
            .drawers
            .call(RequestContext::root(), request)
            .await
            .map_err(failure)?;
        serde_json::to_string(&roster).map_err(failure)
    }

    pub async fn request_anchoring(&self, body_json: &str) -> Result<String, JsError> {
        let input: Value = serde_json::from_str(body_json).map_err(failure)?;
        let out = self
            .0
            .call_procedure_json(big_node_core::REQUEST_ANCHORING, input)
            .await?;
        serde_json::to_string(&out).map_err(failure)
    }

    pub async fn get_anchorship(&self, body_json: &str) -> Result<String, JsError> {
        let input: Value = serde_json::from_str(body_json).map_err(failure)?;
        let out = self
            .0
            .call_procedure_json(big_node_core::GET_ANCHORSHIP, input)
            .await?;
        serde_json::to_string(&out).map_err(failure)
    }

    pub async fn list_anchorships(&self) -> Result<String, JsError> {
        let response = self
            .0
            .transport
            .send(XrpcRequest {
                method: http::Method::GET,
                path: format!("xrpc/{}", big_node_core::LIST_ANCHORSHIPS),
                headers: {
                    let mut headers = http::HeaderMap::new();
                    write_context_headers(
                        &mut headers,
                        &RequestContext::root(),
                        &HttpMetadata::default(),
                    )
                    .map_err(failure)?;
                    headers
                },
                body: XrpcBody::json(Vec::new()),
            })
            .await
            .map_err(failure)?;
        let XrpcBody::Json(body) = response.body else {
            return Err(failure("listAnchorships answered with a byte body"));
        };
        if !response.status.is_success() {
            return Err(failure(format!(
                "listAnchorships answered {}: {}",
                response.status,
                String::from_utf8_lossy(&body)
            )));
        }
        String::from_utf8(body).map_err(failure)
    }

    pub async fn prepare_drawer_admission(&self, drawer_ref_json: &str) -> Result<String, JsError> {
        let drawer: DrawerRef = serde_json::from_str(drawer_ref_json).map_err(failure)?;
        let prepared = self
            .0
            .drawers
            .call(
                RequestContext::root(),
                PrepareAdmission {
                    capability: None,
                    drawer,
                },
            )
            .await
            .map_err(failure)?;
        serde_json::to_string(&prepared).map_err(failure)
    }

    pub async fn admit_drawer_member(
        &self,
        drawer_ref_json: &str,
        group_json: &str,
    ) -> Result<bool, JsError> {
        let drawer: DrawerRef = serde_json::from_str(drawer_ref_json).map_err(failure)?;
        let who: GroupKey = serde_json::from_str(group_json).map_err(failure)?;
        let capability = self
            .0
            .drawers
            .call(
                RequestContext::root(),
                MintHostCapability {
                    capability: None,
                    scope: HostScope {
                        drawer_steward: false,
                        drawers: BTreeMap::from([(drawer.drawer, DrawerAccess::Admin)]),
                        create: false,
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map_err(failure)?
            .capability_id;
        match self
            .0
            .drawers
            .call(
                RequestContext::root(),
                ChangeMembers {
                    capability,
                    drawer,
                    change: MemberChange::AddMember {
                        who,
                        level: MemberLevel::Edit,
                    },
                },
            )
            .await
        {
            Ok(()) => Ok(true),
            Err(service_utils_rs::ClientError::Method(DrawersError::Failed(_))) => Ok(false),
            Err(error) => Err(failure(error)),
        }
    }

    pub async fn holds_drawer(&self, drawer_id: &str) -> Result<bool, JsError> {
        let target: DrawerId = drawer_id.parse().map_err(failure)?;
        let views = self
            .0
            .drawers
            .call(RequestContext::root(), ListDrawers { capability: None })
            .await
            .map_err(failure)?;
        Ok(views
            .drawers
            .iter()
            .any(|view| view.drawer.drawer == target))
    }

    pub async fn create_note_in_drawer(
        &self,
        drawer_id: &str,
        command_id: &str,
        text: &str,
    ) -> Result<Option<String>, JsError> {
        let placement = format!("drawer {drawer_id}");
        let capability = match self
            .0
            .docs
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    scope: DocScope {
                        create: BTreeSet::from([placement.clone()]),
                        ..DocScope::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
        {
            Ok(minted) => minted.capability_id,
            Err(service_utils_rs::ClientError::Method(DocsError::Denied)) => return Ok(None),
            Err(error) => return Err(failure(error)),
        };
        let key: DatumKey = format!("{}/main", Note::ID).parse().map_err(failure)?;
        match self
            .0
            .docs
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability,
                    command: CommandId::try_from(command_id.to_owned()).map_err(failure)?,
                    placement,
                    datums: BTreeMap::from([(key, json!({"$type": Note::ID, "value": text}))]),
                },
            )
            .await
        {
            Ok(receipt) => Ok(Some(receipt.doc_id.to_string())),
            Err(service_utils_rs::ClientError::Method(DocsError::Denied)) => Ok(None),
            Err(error) => Err(failure(error)),
        }
    }

    pub async fn read_note(&self, doc_id: &str) -> Result<Option<String>, JsError> {
        let doc_id: DocId =
            serde_json::from_value(Value::String(doc_id.to_owned())).map_err(failure)?;
        let capability = match self
            .0
            .docs
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    scope: DocScope {
                        read: DocScope::read_all([doc_id.clone()]),
                        ..DocScope::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
        {
            Ok(minted) => minted.capability_id,
            Err(service_utils_rs::ClientError::Method(DocsError::Denied)) => return Ok(None),
            Err(error) => return Err(failure(error)),
        };
        let key: DatumKey = format!("{}/main", Note::ID).parse().map_err(failure)?;
        let read = match self
            .0
            .docs
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id,
                    at: At::Current,
                    datums: Some(BTreeSet::from([key.clone()])),
                    optimistic: false,
                },
            )
            .await
        {
            Ok(read) => read,
            Err(service_utils_rs::ClientError::Method(
                DocsError::DocNotFound { .. } | DocsError::Pending { .. },
            )) => return Ok(None),
            Err(error) => return Err(failure(error)),
        };
        match read.datums.get(&key) {
            Some(DatumRead::Accepted { value, .. }) => {
                Ok(value["value"].as_str().map(str::to_owned))
            }
            Some(DatumRead::Pending { .. } | DatumRead::Absent { .. }) | None => Ok(None),
            Some(other) => Err(failure(format!("unexpected datum state: {other:?}"))),
        }
    }
}
