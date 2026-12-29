//! Exercise the cartridge mount and its live grant follower, not an operator's drawer listing.

use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::BranchDoc;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::GetDocAvailability;
use big_cabinet_core::doc::InspectDatumClaims;
use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::doc::MergeDoc;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::doc::QueryDatumRefs;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::UnsafeInspectDatum;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::drawer::DrawerId;
use big_cabinet_core::drawer::service::AddInventory;
use big_cabinet_core::drawer::service::ChangeLinks;
use big_cabinet_core::drawer::service::ChangeListing;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::ChangeProfile;
use big_cabinet_core::drawer::service::ChangeText;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DescribeDrawer;
use big_cabinet_core::drawer::service::DescribeProfile;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::DrawersProtocol;
use big_cabinet_core::drawer::service::FetchProfile;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::ListSubmittedBids;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::PrepareAdmission;
use big_cabinet_core::drawer::service::PresentProfile;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cartridges_core::Nodule;
use big_cartridges_core::PermbindUnstableDrawerSteward;
use big_cartridges_core::RoutineUse;
use big_cartridges_core::config::Component as CartridgeComponent;
use big_cartridges_core::protocol::GrantRequestState;
use big_cartridges_core::protocol::RequestCartridgeGrant;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use futures::StreamExt;
use method_core::ByteBody;
use method_core::ContextError;
use method_core::HttpInput;
use method_core::XrpcMethod;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use service_client_core_rs::xrpc::decode_response;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::ClientError;
use tower::ServiceExt;

use super::*;
use crate::RemoteComposition;

// Use the same XRPC encoder, response decoder and ClientError conversion as the guest's
// Context::call. Only wasi:http is replaced: deliver its request straight to the mounted egress.
async fn list(
    egress: &dyn DispatchEgress,
    cx: RequestContext,
    query: &str,
) -> (
    http::StatusCode,
    Result<DrawerViews, ClientError<DrawersError>>,
) {
    let wire = encode_request(ListDrawers::XRPC, &cx, &Default::default(), &json!({})).unwrap();
    let mut request = http::Request::builder()
        .method(wire.method)
        .uri(format!("http://dispatch.local/{}{query}", wire.path));
    *request.headers_mut().unwrap() = wire.headers;
    let XrpcBody::Json(body) = wire.body else {
        panic!("a list query has an empty JSON body")
    };
    let response = egress
        .send(
            request
                .body(
                    Full::new(Bytes::from(body))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap(),
        )
        .await;
    let (parts, body) = response.into_parts();
    let body = XrpcBody::json(body.collect().await.unwrap().to_bytes());
    (
        parts.status,
        decode_response(
            ListDrawers::XRPC,
            cx.request_id,
            parts.status,
            &parts.headers,
            &body,
        )
        .map(|ok| ok.output)
        .map_err(ClientError::from),
    )
}

async fn send_guest_raw(
    egress: &dyn DispatchEgress,
    method: http::Method,
    uri: &str,
    auth: Option<&str>,
    content_type: Option<&str>,
    payload: Vec<u8>,
) -> (u16, Value) {
    let mut builder = http::Request::builder().method(method).uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(http::header::AUTHORIZATION, auth);
    }
    if let Some(ct) = content_type {
        builder = builder.header(http::header::CONTENT_TYPE, ct);
    }
    let response = egress
        .send(
            builder
                .body(
                    Full::new(Bytes::from(payload))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap(),
        )
        .await;
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn send_guest(
    egress: &dyn DispatchEgress,
    method: http::Method,
    uri: &str,
    auth: Option<&str>,
    body: Option<&Value>,
) -> (u16, Value) {
    match body {
        Some(value) => {
            send_guest_raw(
                egress,
                method,
                uri,
                auth,
                Some("application/json"),
                serde_json::to_vec(value).unwrap(),
            )
            .await
        }
        None => send_guest_raw(egress, method, uri, auth, None, Vec::new()).await,
    }
}

/// Sends `params` as the method's client does: in the query string of a query, else as a JSON body.
async fn send_guest_call(
    egress: &dyn DispatchEgress,
    method: XrpcMethod,
    auth: Option<&str>,
    params: &Value,
) -> (u16, Value) {
    let wire =
        encode_request(method, &RequestContext::root(), &Default::default(), params).unwrap();
    let XrpcBody::Json(body) = wire.body else {
        panic!("{} takes no JSON", method.nsid)
    };
    send_guest_raw(
        egress,
        wire.method,
        &format!("http://dispatch.local/{}", wire.path),
        auth,
        (method.input == HttpInput::JsonBody).then_some("application/json"),
        body,
    )
    .await
}

async fn assert_rejects_guest_capabilities(
    egress: &dyn DispatchEgress,
    methods: &[XrpcMethod],
    real_cap: CapId,
    operator_header: &str,
    extra_query: &str,
) {
    let cap_text = Authorization::id_text(real_cap);
    for method in methods {
        if method.input == HttpInput::Query {
            let mut queries = vec![
                format!("?capability={cap_text}"),
                format!("?%63apability={cap_text}"),
            ];
            if !extra_query.is_empty() {
                queries.push(format!("?{extra_query}&capability={cap_text}"));
                queries.push(format!("?{extra_query}&%63apability={cap_text}"));
            }
            for query in queries {
                let (status, err) = send_guest(
                    egress,
                    http::Method::GET,
                    &format!("http://dispatch.local/xrpc/{}{query}", method.nsid),
                    Some(operator_header),
                    None,
                )
                .await;
                assert_eq!(status, 400, "{} accepted {query}: {err}", method.nsid);
                assert_eq!(err["error"], "InvalidRequest", "{}: {err}", method.nsid);
                assert!(
                    err.get("operationError").is_none(),
                    "{} reached domain provider instead of egress rejection: {err}",
                    method.nsid
                );
            }
        } else {
            for payload in [json!({"capability": cap_text}), json!({"capability": null})] {
                let (status, err) = send_guest(
                    egress,
                    http::Method::POST,
                    &format!("http://dispatch.local/xrpc/{}", method.nsid),
                    Some(operator_header),
                    Some(&payload),
                )
                .await;
                assert_eq!(status, 400, "{} accepted {payload}: {err}", method.nsid);
                assert_eq!(err["error"], "InvalidRequest", "{}: {err}", method.nsid);
                assert!(
                    err.get("operationError").is_none(),
                    "{} reached domain provider instead of egress rejection: {err}",
                    method.nsid
                );
            }
            // Content-Type smuggling attempt (`text/plain` raw bytes) is rejected before
            // big_dispatch's raw-bytes JSON fallback can run.
            let (status, err) = send_guest_raw(
                egress,
                http::Method::POST,
                &format!("http://dispatch.local/xrpc/{}", method.nsid),
                Some(operator_header),
                Some("text/plain"),
                serde_json::to_vec(&json!({"capability": cap_text})).unwrap(),
            )
            .await;
            assert_eq!(status, 415, "{} accepted text/plain: {err}", method.nsid);
            assert_eq!(err["error"], "InvalidRequest", "{}: {err}", method.nsid);
            assert!(
                err.get("operationError").is_none(),
                "{}: {err}",
                method.nsid
            );
        }
    }
}

async fn boot_note_node() -> (tempfile::TempDir, NodeComposition) {
    let dir = tempfile::tempdir().unwrap();
    let composition = NodeComposition::boot(NodeConfig {
        root: dir.path().to_owned(),
        bootstrap: vec![],
        schemas: note_schemas(),
        installs: vec![],
        serve: false,
    })
    .await
    .unwrap();
    (dir, composition)
}

/// Guest-origin XRPC transport matching `WebNode::serve_guest_port`: anonymous calls are refused
/// and every call is stamped `Origin::Remote`.
#[derive(Clone)]
struct GuestRouterTransport {
    router: axum::Router,
}

impl GuestRouterTransport {
    fn of(composition: &NodeComposition) -> Self {
        Self {
            router: big_dispatch::xrpc_router(
                composition.node().core.dispatch.client.clone(),
                big_dispatch::Anonymous::Refused,
                big_dispatch::Edge::Tcp,
            )
            .into_router(),
        }
    }
}

impl RemoteXrpc for GuestRouterTransport {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> futures::future::BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        let router = self.router.clone();
        Box::pin(async move {
            let mut builder = http::Request::builder()
                .method(request.method)
                .uri(format!("/{}", request.path.trim_start_matches('/')));
            *builder.headers_mut().unwrap() = request.headers;
            let body = match request.body {
                XrpcBody::Json(bytes) => axum::body::Body::from(bytes),
                XrpcBody::Bytes(stream) => axum::body::Body::from_stream(stream),
            };
            let response = router
                .oneshot(builder.body(body).unwrap())
                .await
                .unwrap_or_else(|never| match never {});
            let (parts, body) = response.into_parts();
            let is_json = parts
                .headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(method_core::is_json_content_type);
            let body = if is_json {
                XrpcBody::json(axum::body::to_bytes(body, 16 * 1024 * 1024).await.unwrap())
            } else {
                XrpcBody::Bytes(ByteBody::new(
                    body.into_data_stream()
                        .map(|chunk| chunk.map_err(std::io::Error::other)),
                ))
            };
            Ok(XrpcResponse {
                status: parts.status,
                headers: parts.headers,
                body,
            })
        })
    }
}

#[tokio::test]
async fn a_micro_without_published_handles_cannot_list_drawers() {
    let (_dir, mut composition) = boot_with_test_methods().await;
    let operator = Operator::of(&composition);
    let id = operator
        .install_micro(micro_cartridge(
            "not-granted",
            [("list", method_permbind(ListDrawers::XRPC.nsid))],
            [("list", RoutineUse::default())],
        ))
        .await;
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let egress = composition.egress(&id.to_string()).unwrap();
    let (_, answer) = list(egress.as_ref(), RequestContext::root(), "").await;
    assert!(
        matches!(answer, Err(ClientError::Method(DrawersError::Denied))),
        "{answer:?}"
    );
    composition.stop().await.unwrap();
}

#[tokio::test]
async fn the_drawer_query_binds_only_the_mounted_cartridges_live_handles() {
    let (_dir, mut composition) = boot_with_test_methods().await;
    let first = create_drawer(composition.node(), "first").await;
    let second = create_drawer(composition.node(), "second").await;
    let operator = Operator::of(&composition);
    let id = operator
        .install_micro(micro_cartridge(
            "drawer-browser",
            [
                ("list", method_permbind(ListDrawers::XRPC.nsid)),
                (
                    "drawers",
                    Permbind::Drawers(PermbindDrawers {
                        description: "Drawers to browse".to_owned(),
                        resolution: Default::default(),
                        read: Some(Necessity::Required),
                        write: None,
                        create: None,
                        delete: None,
                        extra: Default::default(),
                    }),
                ),
            ],
            [("list", RoutineUse::default()), ("drawers", uses_read())],
        ))
        .await;
    let method = GrantKey::Method(ListDrawers::XRPC.nsid.into());
    let read = || Some(GrantBody::access(EntryAccess::Read));
    operator
        .grant(&id, method.clone(), Some(GrantBody::present()))
        .await;
    operator
        .grant(&id, GrantKey::Drawer(first.clone()), read())
        .await;
    let micro = id.to_string();
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let egress = composition.egress(&micro).unwrap();
    let mut changes = composition.handles_changed(&micro).unwrap();
    let ids = |answer: DrawerViews| {
        answer
            .drawers
            .into_iter()
            .map(|row| DrawerId::new(row.drawer.node().0))
            .collect::<Vec<_>>()
    };
    let query = async || list(egress.as_ref(), RequestContext::root(), "").await.1;
    let denied = async || {
        matches!(
            query().await,
            Err(ClientError::Method(DrawersError::Denied))
        )
    };
    let missing = async |expected_permbind: Option<&str>| match query().await {
        Err(ClientError::Method(DrawersError::Context(ContextError::MissingAuthority {
            cartridge,
            permbind,
            ..
        }))) => cartridge == micro && expected_permbind.is_none_or(|expected| permbind == expected),
        other => panic!("expected MissingAuthority({expected_permbind:?}), got {other:?}"),
    };
    assert_eq!(
        ids(query().await.expect("first mount has both handles")),
        std::slice::from_ref(&first),
        "the second drawer exists but is not granted"
    );
    assert!(
        matches!(
            list(egress.as_ref(), RequestContext::root(), "?capability=guest").await,
            (
                http::StatusCode::BAD_REQUEST,
                Err(ClientError::Transport { .. })
            )
        ),
        "a malformed query is not a denial and cannot supply a capability"
    );

    let expired = RequestContext::root().with_time_budget(std::time::Duration::ZERO);
    let timeout = list(egress.as_ref(), expired, "").await;
    assert!(
        matches!(
            timeout,
            (
                http::StatusCode::GATEWAY_TIMEOUT,
                Err(ClientError::Transport { .. })
            )
        ),
        "a dispatch timeout is unavailable, not denied: {timeout:?}"
    );

    // Each single grant change below starts from the observed previous mount. Wait for the
    // rebind before checking a refusal, not a transient response from the retiring handles.
    // Method only, then both again, with a different resource scope on the very same egress.
    operator.grant(&id, GrantKey::Drawer(first), None).await;
    changes.changed().await.unwrap();
    assert!(
        missing(Some("drawers")).await,
        "removing the drawer grant leaves the declared drawers permbind missing"
    );
    operator
        .grant(&id, GrantKey::Drawer(second.clone()), read())
        .await;
    changes.changed().await.unwrap();
    let answer = query().await.unwrap();
    assert_eq!(ids(answer), std::slice::from_ref(&second));

    // The node still publishes a drawer handle but dispatch now refuses the method. The guest
    // must get MissingAuthority naming the declared method permbind.
    operator.grant(&id, method.clone(), None).await;
    changes.changed().await.unwrap();
    assert!(
        missing(Some("list")).await,
        "a drawer grant without the method grant reports the method permbind missing"
    );
    operator
        .grant(&id, GrantKey::Drawer(second.clone()), None)
        .await;
    changes.changed().await.unwrap();
    assert!(missing(None).await, "neither grant remains");

    // Restore access before removing the mount, so a retained egress going dead is observable.
    operator
        .grant(&id, method, Some(GrantBody::present()))
        .await;
    operator
        .grant(&id, GrantKey::Drawer(second.clone()), read())
        .await;
    let answer = once_bound(&mut changes, async || query().await.ok()).await;
    assert_eq!(ids(answer), [second]);
    operator.set_micro_enabled(&id, false).await;
    assert!(
        composition
            .sync_cartridge_micros()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        denied().await,
        "dropping the mount unbinds even a previously cloned egress"
    );
    composition.stop().await.unwrap();
}

const ALL_DRAWERS_METHODS: [XrpcMethod; 23] = [
    CreateDrawer::XRPC,
    DefaultDrawer::XRPC,
    ListDrawers::XRPC,
    ListMembers::XRPC,
    DescribeDrawer::XRPC,
    PrepareAdmission::XRPC,
    DismissDrawer::XRPC,
    PutDoc::XRPC,
    ChangeMembers::XRPC,
    ChangeLinks::XRPC,
    ChangeListing::XRPC,
    ChangeText::XRPC,
    AddInventory::XRPC,
    IssueInvite::XRPC,
    ListInvites::XRPC,
    ManageInvite::XRPC,
    OpenInvite::XRPC,
    SubmitInviteBid::XRPC,
    ListSubmittedBids::XRPC,
    DescribeProfile::XRPC,
    ChangeProfile::XRPC,
    FetchProfile::XRPC,
    PresentProfile::XRPC,
];

const ALL_DOCS_METHODS: [XrpcMethod; 11] = [
    CreateDoc::XRPC,
    WriteDatums::XRPC,
    BranchDoc::XRPC,
    MergeDoc::XRPC,
    ReadDatums::XRPC,
    ListDatums::XRPC,
    PollDatums::XRPC,
    QueryDatumRefs::XRPC,
    UnsafeInspectDatum::XRPC,
    InspectDatumClaims::XRPC,
    GetDocAvailability::XRPC,
];

async fn install_all_drawers_micro(
    composition: &mut NodeComposition,
    granted_drawers: &[&DrawerId],
) -> CartridgeId {
    let operator = Operator::of(composition);
    let mut permbinds = vec![
        (
            "drawers".to_owned(),
            Permbind::Drawers(PermbindDrawers {
                description: "All drawer ops".to_owned(),
                resolution: Default::default(),
                read: Some(Necessity::Optional),
                write: Some(Necessity::Optional),
                create: Some(Necessity::Optional),
                delete: Some(Necessity::Optional),
                extra: Default::default(),
            }),
        ),
        (
            "steward".to_owned(),
            Permbind::UnstableDrawerSteward(PermbindUnstableDrawerSteward {
                description: "Whole-cartridge drawer steward".to_owned(),
                extra: Default::default(),
            }),
        ),
    ];
    let mut uses = vec![
        (
            "drawers".to_owned(),
            RoutineUse {
                read: true,
                write: true,
                create: true,
                delete: true,
                ..Default::default()
            },
        ),
        ("steward".to_owned(), RoutineUse::default()),
    ];
    for (idx, method) in ALL_DRAWERS_METHODS.iter().enumerate() {
        let key = format!("m{idx}");
        permbinds.push((key.clone(), method_permbind(method.nsid)));
        uses.push((key, RoutineUse::default()));
    }
    let mut fixture = micro_cartridge("drawers-all", [], []);
    fixture.resolved.cartridge.permbinds = permbinds.into_iter().collect();
    fixture.resolved.cartridge.micro.as_mut().unwrap().uses = uses.into_iter().collect();

    let id = operator.install_micro(fixture).await;
    for method in ALL_DRAWERS_METHODS {
        operator
            .grant(
                &id,
                GrantKey::Method(method.nsid.to_owned()),
                Some(GrantBody::present()),
            )
            .await;
    }
    for granted_drawer in granted_drawers {
        operator
            .grant(
                &id,
                GrantKey::Drawer((*granted_drawer).clone()),
                Some(GrantBody::access(EntryAccess::Admin)),
            )
            .await;
    }
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    id
}

#[tokio::test]
async fn every_drawers_operation_receives_the_live_handle_and_rejects_guest_capabilities() {
    assert_eq!(
        ALL_DRAWERS_METHODS.len(),
        DrawersProtocol::METHODS.unary.len() - 1
    );
    let (_dir, mut composition) = boot_note_node().await;
    let granted_drawer = create_drawer(composition.node(), "granted").await;
    let ungranted_drawer = create_drawer(composition.node(), "ungranted").await;
    let (_foreign_dir, foreign_node) = boot_note_node().await;
    let foreign = foreign_node
        .node()
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(foreign_node.node().core.authority.root).metadata(),
            CreateDrawer {
                command: CommandId::try_from("foreign".to_owned()).unwrap(),
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap();
    // An admission is prepared for a drawer this node has never seen, so it names the descriptor.
    let foreign_ref = foreign_node
        .node()
        .core
        .drawers
        .drawers
        .reference_of(foreign.drawer)
        .await
        .unwrap();
    let foreign_drawer = DrawerId::new(foreign.drawer.node().0);
    foreign_node.stop().await.unwrap();
    let root_cap = composition.node().core.authority.root;
    let operator_header = Authorization::identity(root_cap).header_value();

    let id = install_all_drawers_micro(&mut composition, &[&granted_drawer, &foreign_drawer]).await;
    let egress = composition.egress(&id.to_string()).unwrap();

    // Every Drawers query and procedure rejects guest-supplied `capability` (including a real
    // root CapId, percent-encoded `%63apability`, JSON null, or text/plain smuggling).
    assert_rejects_guest_capabilities(
        egress.as_ref(),
        &ALL_DRAWERS_METHODS,
        root_cap,
        &operator_header,
        "",
    )
    .await;

    // Minting a host capability from a guest is unconditionally forbidden.
    let (status, mint_denied) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!(
            "http://dispatch.local/xrpc/{}",
            MintHostCapability::XRPC.nsid
        ),
        Some(&operator_header),
        Some(&json!({})),
    )
    .await;
    assert_eq!(status, 403, "mintHostCapability: {mint_denied}");

    // Even when the guest forges the node operator's Authorization header, MicroEgress strips it
    // and injects the micro's scoped drawers handle, so ungranted_drawer remains invisible.
    let (status, listed) = send_guest(
        egress.as_ref(),
        http::Method::GET,
        &format!("http://dispatch.local/xrpc/{}", ListDrawers::XRPC.nsid),
        Some(&operator_header),
        None,
    )
    .await;
    assert_eq!(status, 200, "{listed}");
    let views: DrawerViews = serde_json::from_value(listed).unwrap();
    assert_eq!(views.drawers.len(), 1);
    let drawer = views.drawers[0].drawer;
    assert_eq!(DrawerId::new(drawer.node().0), granted_drawer);
    assert_ne!(DrawerId::new(drawer.node().0), ungranted_drawer);

    for (method, payload) in [
        (CreateDrawer::XRPC, json!({"command": "guest-drawer"})),
        (DefaultDrawer::XRPC, json!({})),
        (DescribeDrawer::XRPC, json!({"drawer": drawer})),
        (ListMembers::XRPC, json!({"drawer": drawer})),
        (PrepareAdmission::XRPC, json!({"drawer": foreign_ref})),
    ] {
        let (status, out) =
            send_guest_call(egress.as_ref(), method, Some(&operator_header), &payload).await;
        assert_eq!(status, 200, "{}: {out}", method.nsid);
    }

    // Per-drawer `#drawers` lowers to `DrawerAccess::Write`, so `AddInventory`, `ChangeText` and
    // `FetchProfile` (which require `DrawerAccess::Admin`) are refused by `DrawersService` until
    // `#unstableDrawerSteward` is granted. So is everything that shows or changes who the node's
    // own person is, because that is not a matter of one drawer.
    for (nsid, payload) in [
        (
            AddInventory::XRPC.nsid,
            json!({"drawer": drawer, "name": "attachments"}),
        ),
        (
            ChangeText::XRPC.nsid,
            json!({"drawer": drawer, "title": "Mine now"}),
        ),
        (
            FetchProfile::XRPC.nsid,
            json!({"drawer": drawer, "proxy": drawer}),
        ),
        (ChangeProfile::XRPC.nsid, json!({"displayName": "Me"})),
        (
            PresentProfile::XRPC.nsid,
            json!({"drawer": drawer, "present": {"as": "ownProfile"}}),
        ),
        (
            SubmitInviteBid::XRPC.nsid,
            json!({"inviteLink": "not-an-invite-link", "presentProfile": true}),
        ),
    ] {
        let (status, denied) = send_guest(
            egress.as_ref(),
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            Some(&operator_header),
            Some(&payload),
        )
        .await;
        assert_eq!(
            (
                status,
                serde_json::from_value::<DrawersError>(denied["operationError"].clone()).ok()
            ),
            (400, Some(DrawersError::Denied)),
            "{nsid} under #drawers: {denied}"
        );
    }
    for nsid in [DescribeProfile::XRPC.nsid, ListSubmittedBids::XRPC.nsid] {
        let (status, denied) = send_guest(
            egress.as_ref(),
            http::Method::GET,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            Some(&operator_header),
            None,
        )
        .await;
        assert_eq!(status, 400, "{nsid}: {denied}");
        assert_eq!(
            serde_json::from_value::<DrawersError>(denied["operationError"].clone()).unwrap(),
            DrawersError::Denied
        );
    }

    let added_doc = create_note(composition.node(), &granted_drawer, "already here").await;
    let (status, put_out) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", PutDoc::XRPC.nsid),
        None,
        Some(&json!({"drawer": drawer, "doc": added_doc})),
    )
    .await;
    assert_eq!(status, 200, "putDoc: {put_out}");
    assert_eq!(put_out["doc"], json!(added_doc));

    // Operations whose domain payload names an ungranted drawer, an already-held drawer, or a
    // bogus invite link reach the drawers service with a valid injected capability (returning 200
    // or a typed DrawersError rather than a 400 Lexicon `missing capability` error). Forged
    // operator Authorization headers on ungranted_drawer are stripped and refused with Denied.
    for (nsid, payload) in [
        (
            DismissDrawer::XRPC.nsid,
            json!({"drawer": ungranted_drawer}),
        ),
        (
            PrepareAdmission::XRPC.nsid,
            json!({"drawer": {"drawer": ungranted_drawer, "descriptor": added_doc}}),
        ),
        (
            ChangeMembers::XRPC.nsid,
            json!({
                "drawer": ungranted_drawer,
                "change": "removeRelay",
                "who": drawer,
            }),
        ),
    ] {
        let (status, body) = send_guest(
            egress.as_ref(),
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            Some(&operator_header),
            Some(&payload),
        )
        .await;
        assert_eq!(
            (
                status,
                serde_json::from_value::<DrawersError>(body["operationError"].clone()).ok()
            ),
            (400, Some(DrawersError::Denied)),
            "{nsid}: {body}"
        );
    }

    for (nsid, payload) in [
        (
            ChangeLinks::XRPC.nsid,
            json!({"drawer": drawer, "change": "enableManagedLinks"}),
        ),
        (
            OpenInvite::XRPC.nsid,
            json!({"inviteLink": "not-an-invite-link"}),
        ),
        (
            SubmitInviteBid::XRPC.nsid,
            json!({"inviteLink": "not-an-invite-link"}),
        ),
    ] {
        let (status, body) = send_guest(
            egress.as_ref(),
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            None,
            Some(&payload),
        )
        .await;
        assert!(
            status == 200
                || serde_json::from_value::<DrawersError>(body["operationError"].clone()).is_ok(),
            "{nsid} did not reach drawers provider with injected capability ({status}): {body}"
        );
    }

    exercise_steward_drawers_ops(&composition, &id, egress.as_ref(), drawer, &added_doc).await;

    composition.stop().await.unwrap();
}

async fn exercise_steward_drawers_ops(
    composition: &NodeComposition,
    id: &CartridgeId,
    egress: &dyn DispatchEgress,
    drawer: big_cabinet_core::drawer::node::DrawerId,
    added_doc: &DocId,
) {
    let mut changes = composition.handles_changed(&id.to_string()).unwrap();
    Operator::of(composition)
        .grant(
            id,
            GrantKey::UnstableDrawerSteward,
            Some(GrantBody::present()),
        )
        .await;
    let added_inventory = once_bound(&mut changes, async || {
        let (status, out) = send_guest(
            egress,
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{}", AddInventory::XRPC.nsid),
            None,
            Some(&json!({"drawer": drawer, "name": "attachments"})),
        )
        .await;
        (status == 200).then_some(out)
    })
    .await;
    assert!(added_inventory.get("doc").is_some(), "{added_inventory}");

    let (status, listing_out) = send_guest(
        egress,
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", ChangeListing::XRPC.nsid),
        None,
        Some(&json!({"drawer": drawer, "change": "delist", "doc": added_doc})),
    )
    .await;
    assert_eq!(status, 200, "changeListing: {listing_out}");

    let (status, issued) = send_guest(
        egress,
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", IssueInvite::XRPC.nsid),
        None,
        Some(&json!({
            "drawer": drawer,
            "grantRole": "memberRead",
            "notice": {"tier": "minimal"},
        })),
    )
    .await;
    assert_eq!(status, 200, "issueInvite: {issued}");
    let invite_drawer = issued["inviteDrawer"].as_str().unwrap();

    let list_invites_wire = encode_request(
        ListInvites::XRPC,
        &RequestContext::root(),
        &Default::default(),
        &ListInvites {
            capability: None,
            drawer,
        },
    )
    .unwrap();
    let (status, invites_out) = send_guest(
        egress,
        http::Method::GET,
        &format!("http://dispatch.local/{}", list_invites_wire.path),
        None,
        None,
    )
    .await;
    assert_eq!(status, 200, "listInvites: {invites_out}");
    assert_eq!(invites_out["invites"].as_array().unwrap().len(), 1);

    let (status, managed) = send_guest(
        egress,
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", ManageInvite::XRPC.nsid),
        None,
        Some(&json!({
            "drawer": drawer,
            "action": "close",
            "inviteDrawer": invite_drawer,
        })),
    )
    .await;
    assert_eq!(status, 200, "manageInvite: {managed}");
}

async fn install_all_docs_micro(
    composition: &mut NodeComposition,
    first_drawer: &DrawerId,
) -> CartridgeId {
    let operator = Operator::of(composition);
    let mut permbinds = vec![
        (
            "drawers".to_owned(),
            Permbind::Drawers(PermbindDrawers {
                description: "Docs drawers".to_owned(),
                resolution: Default::default(),
                read: Some(Necessity::Required),
                write: Some(Necessity::Required),
                create: None,
                delete: None,
                extra: Default::default(),
            }),
        ),
        (
            "notes".to_owned(),
            Permbind::Datum(PermbindDatum {
                nsid: NOTE.parse().unwrap(),
                description: "Notes".to_owned(),
                read: Some(Necessity::Required),
                write: Some(Necessity::Required),
                create: Some(Necessity::Required),
                delete: Some(Necessity::Required),
                extra: Default::default(),
            }),
        ),
        (
            "steward".to_owned(),
            Permbind::UnstableDrawerSteward(PermbindUnstableDrawerSteward {
                description: "Whole-cartridge drawer steward".to_owned(),
                extra: Default::default(),
            }),
        ),
    ];
    let mut uses = vec![
        (
            "drawers".to_owned(),
            RoutineUse {
                read: true,
                write: true,
                ..Default::default()
            },
        ),
        (
            "notes".to_owned(),
            RoutineUse {
                read: true,
                write: true,
                create: true,
                delete: true,
                ..Default::default()
            },
        ),
        ("steward".to_owned(), RoutineUse::default()),
    ];
    for (idx, method) in ALL_DOCS_METHODS.iter().enumerate() {
        let key = format!("d{idx}");
        permbinds.push((key.clone(), method_permbind(method.nsid)));
        uses.push((key, RoutineUse::default()));
    }
    let mut fixture = micro_cartridge("docs-all", [], []);
    fixture.resolved.cartridge.permbinds = permbinds.into_iter().collect();
    fixture.resolved.cartridge.micro.as_mut().unwrap().uses = uses.into_iter().collect();

    let id = operator.install_micro(fixture).await;
    for method in ALL_DOCS_METHODS {
        operator
            .grant(
                &id,
                GrantKey::Method(method.nsid.to_owned()),
                Some(GrantBody::present()),
            )
            .await;
    }
    operator
        .grant(
            &id,
            GrantKey::Drawer(first_drawer.clone()),
            Some(GrantBody::access(EntryAccess::Write)),
        )
        .await;
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    id
}

#[tokio::test]
async fn every_docs_operation_receives_the_live_handle_and_follows_grant_changes() {
    assert_eq!(
        ALL_DOCS_METHODS.len(),
        DocsProtocol::METHODS.unary.len() - 1
    );
    let (_dir, mut composition) = boot_note_node().await;
    let first_drawer = create_drawer(composition.node(), "first").await;
    let second_drawer = create_drawer(composition.node(), "second").await;
    let first_doc = create_note(composition.node(), &first_drawer, "alpha").await;
    let second_doc = create_note(composition.node(), &second_drawer, "beta").await;
    let root_cap = composition.node().core.authority.root;
    let operator_header = Authorization::identity(root_cap).header_value();
    let operator = Operator::of(&composition);

    let id = install_all_docs_micro(&mut composition, &first_drawer).await;
    let micro = id.to_string();
    let egress = composition.egress(&micro).unwrap();
    let mut changes = composition.handles_changed(&micro).unwrap();
    let real_doc_cap = composition.doc_capability(&micro).unwrap();

    // Every Docs query and procedure rejects guest-supplied `capability` (even the micro's own
    // live `doc_capability`, percent-encoded `%63apability`, JSON null, or text/plain smuggling).
    assert_rejects_guest_capabilities(
        egress.as_ref(),
        &ALL_DOCS_METHODS,
        real_doc_cap,
        &operator_header,
        &format!("docId={first_doc}"),
    )
    .await;

    let (status, mint_denied) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!(
            "http://dispatch.local/xrpc/{}",
            MintDocCapability::XRPC.nsid
        ),
        Some(&operator_header),
        Some(&json!({})),
    )
    .await;
    assert_eq!(status, 403, "mintDocCapability: {mint_denied}");

    // Exercise all 11 Docs operations without guest capability, including forged operator header.
    let (status, avail) = send_guest(
        egress.as_ref(),
        http::Method::GET,
        &format!(
            "http://dispatch.local/xrpc/{}?docId={first_doc}",
            GetDocAvailability::XRPC.nsid
        ),
        Some(&operator_header),
        None,
    )
    .await;
    assert_eq!(status, 200, "getDocAvailability: {avail}");

    // Forged operator Authorization header does NOT unlock second_doc.
    let (status, denied_avail) = send_guest(
        egress.as_ref(),
        http::Method::GET,
        &format!(
            "http://dispatch.local/xrpc/{}?docId={second_doc}",
            GetDocAvailability::XRPC.nsid
        ),
        Some(&operator_header),
        None,
    )
    .await;
    assert_eq!(
        (status, denied_avail["error"].as_str()),
        (400, Some("Denied"))
    );

    let (status, created) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDoc::XRPC.nsid),
        Some(&operator_header),
        Some(&json!({
            "command": "cmd-create-1",
            "placement": format!("drawer {first_drawer}"),
            "datums": {format!("{NOTE}/main"): {"$type": NOTE, "value": "created"}},
        })),
    )
    .await;
    assert_eq!(status, 200, "createDoc: {created}");

    let (status, written) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", WriteDatums::XRPC.nsid),
        None,
        Some(&json!({
            "command": "cmd-write-1",
            "drawer": first_drawer,
            "docId": first_doc,
            "mode": {"mode": "atCurrent"},
            "set": {format!("{NOTE}/main"): {"$type": NOTE, "value": "alpha-updated"}},
        })),
    )
    .await;
    assert_eq!(status, 200, "writeDatums: {written}");
    let heads = written["heads"].clone();

    let (status, read_out) = read_datums(&egress, &first_doc).await;
    assert_eq!(status, 200, "readDatums: {read_out}");
    assert!(read_out.to_string().contains("alpha-updated"));

    exercise_scoped_docs_queries(
        egress.as_ref(),
        &operator_header,
        &first_drawer,
        &second_drawer,
        &first_doc,
        &second_doc,
        &heads,
    )
    .await;

    // Rotate the drawer grant from first_drawer to second_drawer: the live injected `handles.docs`
    // follows. The new drawer is granted at `Write` because the cartridge's `drawers` permbind
    // declares write as required: granted less than that, the node answers `MissingAuthority`
    // for the micro's `readDatums` rather than a narrower handle.
    operator
        .grant(&id, GrantKey::Drawer(first_drawer.clone()), None)
        .await;
    operator
        .grant(
            &id,
            GrantKey::Drawer(second_drawer),
            Some(GrantBody::access(EntryAccess::Write)),
        )
        .await;
    let second_read = once_bound(&mut changes, async || {
        let (status, body) = read_datums(&egress, &second_doc).await;
        (status == 200).then_some(body)
    })
    .await;
    assert!(second_read.to_string().contains("beta"));
    let (status, old_denied) = read_datums(&egress, &first_doc).await;
    assert_eq!(
        (status, old_denied["error"].as_str()),
        (400, Some("Denied"))
    );

    // Granting `#unstableDrawerSteward` rebinds `handles.docs` to `DatumKinds::All` across all
    // drawers, allowing `BranchDoc` and `MergeDoc` to succeed.
    operator
        .grant(
            &id,
            GrantKey::UnstableDrawerSteward,
            Some(GrantBody::present()),
        )
        .await;
    let branched = once_bound(&mut changes, async || {
        let (status, out) = send_guest(
            egress.as_ref(),
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{}", BranchDoc::XRPC.nsid),
            None,
            Some(&json!({
                "command": "cmd-branch-1",
                "docId": first_doc,
                "at": {"at": "current"},
                "path": "draft",
                "placement": format!("drawer {first_drawer}"),
            })),
        )
        .await;
        (status == 200).then_some(out)
    })
    .await;
    let branch_id: DocId = serde_json::from_value(branched["docId"].clone()).unwrap();

    let (status, merged) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", MergeDoc::XRPC.nsid),
        None,
        Some(&json!({
            "command": "cmd-merge-1",
            "drawer": first_drawer,
            "sourceId": branch_id,
            "at": {"at": "current"},
            "targetId": first_doc,
        })),
    )
    .await;
    assert_eq!(status, 200, "mergeDoc: {merged}");

    composition.stop().await.unwrap();
}

async fn exercise_scoped_docs_queries(
    egress: &dyn DispatchEgress,
    operator_header: &str,
    first_drawer: &DrawerId,
    second_drawer: &DrawerId,
    first_doc: &DocId,
    second_doc: &DocId,
    heads: &Value,
) {
    for (nsid, payload) in [
        (
            ListDatums::XRPC.nsid,
            json!({"docId": first_doc, "at": {"at": "current"}}),
        ),
        (
            PollDatums::XRPC.nsid,
            json!({
                "predicate": {
                    "clause": "inDrawer",
                    "drawerId": first_drawer,
                    "atLeast": "Read",
                },
                "datums": {"selection": "of", "tags": [NOTE]},
            }),
        ),
        (
            PollDatums::XRPC.nsid,
            json!({
                "predicate": {
                    "clause": "and",
                    "clauses": [
                        {
                            "clause": "inDrawer",
                            "drawerId": first_drawer,
                            "atLeast": "Read",
                        },
                        {
                            "clause": "hasTag",
                            "tag": NOTE,
                        },
                    ],
                },
                "datums": {"selection": "of", "tags": [NOTE]},
            }),
        ),
        (
            QueryDatumRefs::XRPC.nsid,
            json!({
                "drawerId": first_drawer,
                "selector": {"by": "origin", "docId": first_doc},
            }),
        ),
        (
            MergeDoc::XRPC.nsid,
            json!({
                "command": "cmd-merge-noop",
                "drawer": first_drawer,
                "sourceId": first_doc,
                "at": {"at": "current"},
                "targetId": first_doc,
            }),
        ),
    ] {
        let (status, out) = send_guest(
            egress,
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            None,
            Some(&payload),
        )
        .await;
        assert_eq!(status, 200, "{nsid}: {out}");
    }

    // `UnsafeInspectDatum` and `InspectDatumClaims` still receive the injected `handles.docs`
    // capability, which reaches `DocsService::inspected` and is rejected as `DocsError::Denied`
    // because `handles.docs` is a `MintDocCapability` handle rather than an inspection capability.
    // Under `#drawers` + `#datum`, `BranchDoc` (which requires `DatumKinds::All`) and `MergeDoc`
    // targeting an ungranted document (even with a forged operator Authorization header) are
    // likewise refused as `DocsError::Denied`.
    for (nsid, payload) in [
        (
            UnsafeInspectDatum::XRPC.nsid,
            json!({
                "docId": first_doc,
                "datumKey": format!("{NOTE}/main"),
                "heads": heads,
            }),
        ),
        (
            InspectDatumClaims::XRPC.nsid,
            json!({
                "docId": first_doc,
                "datumKey": format!("{NOTE}/main"),
                "heads": heads,
            }),
        ),
        (
            BranchDoc::XRPC.nsid,
            json!({
                "command": "cmd-branch-denied",
                "docId": first_doc,
                "at": {"at": "current"},
                "path": "draft",
                "placement": format!("drawer {first_drawer}"),
            }),
        ),
        (
            MergeDoc::XRPC.nsid,
            json!({
                "command": "cmd-merge-denied",
                "drawer": first_drawer,
                "sourceId": second_doc,
                "at": {"at": "current"},
                "targetId": first_doc,
            }),
        ),
        (
            PollDatums::XRPC.nsid,
            json!({
                "predicate": {
                    "clause": "and",
                    "clauses": [
                        {
                            "clause": "inDrawer",
                            "drawerId": first_drawer,
                            "atLeast": "Read",
                        },
                        {
                            "clause": "hasTag",
                            "tag": "org.example.private",
                        },
                    ],
                },
                "datums": {"selection": "of", "tags": [NOTE]},
            }),
        ),
        (
            PollDatums::XRPC.nsid,
            json!({
                "predicate": {
                    "clause": "and",
                    "clauses": [
                        {
                            "clause": "inDrawer",
                            "drawerId": first_drawer,
                            "atLeast": "Read",
                        },
                        {
                            "clause": "or",
                            "clauses": [
                                {"clause": "hasTag", "tag": NOTE},
                                {
                                    "clause": "inDrawer",
                                    "drawerId": second_drawer,
                                    "atLeast": "Read",
                                },
                            ],
                        },
                    ],
                },
                "datums": {"selection": "of", "tags": [NOTE]},
            }),
        ),
        (
            PollDatums::XRPC.nsid,
            json!({
                "predicate": {
                    "clause": "and",
                    "clauses": [
                        {
                            "clause": "inDrawer",
                            "drawerId": first_drawer,
                            "atLeast": "Read",
                        },
                        {
                            "clause": "hasReferenceTo",
                            "targetTag": NOTE,
                            "targetDoc": second_doc,
                        },
                    ],
                },
                "datums": {"selection": "of", "tags": [NOTE]},
            }),
        ),
    ] {
        let (status, out) = send_guest(
            egress,
            http::Method::POST,
            &format!("http://dispatch.local/xrpc/{nsid}"),
            Some(operator_header),
            Some(&payload),
        )
        .await;
        assert_eq!(
            (status, out["operationError"].as_str()),
            (400, Some("Denied")),
            "{nsid}: {out}"
        );
    }
}

async fn file_pending_grant_request_as_nodule(
    composition: &NodeComposition,
    cartridge_id: &CartridgeId,
    permbind: &str,
) -> String {
    let root = composition.node().core.authority.root;
    composition
        .node()
        .core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(root).metadata(),
            SetCartridgeEnabled {
                cartridge_id: cartridge_id.clone(),
                component: CartridgeComponent::Nodule,
                enabled: true,
            },
        )
        .await
        .unwrap();
    let authority = &composition.node().core.authority.client;
    let nodules = authority
        .call(
            RequestContext::root(),
            OpenActor {
                parent: root,
                path: "nodules".to_owned(),
                rights: Rights::all(),
            },
        )
        .await
        .unwrap();
    let segment = big_nodule_core::actor_segment(&cartridge_id.name, &cartridge_id.to_string());
    let nodule_actor = authority
        .call(
            RequestContext::root(),
            OpenActor {
                parent: nodules.capability,
                path: format!("nodules/{segment}"),
                rights: Rights::USE,
            },
        )
        .await
        .unwrap();
    let filed = composition
        .node()
        .core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(nodule_actor.capability).metadata(),
            RequestCartridgeGrant {
                permbind: permbind.to_owned(),
                drawer: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(filed.state, GrantRequestState::Pending);
    filed.request.expect("pending request id").to_string()
}

#[tokio::test]
async fn missing_live_handles_distinguish_missing_authority_from_denied() {
    let (_dir, mut composition) = boot_note_node().await;
    let drawer = create_drawer(composition.node(), "target").await;
    let doc = create_note(composition.node(), &drawer, "secret").await;
    let operator = Operator::of(&composition);

    // 1. Declared `#drawers` + `#datum` without a drawer grant produces `MissingAuthority`
    //    naming `"drawers"`, and after filing `requestGrant` carries `request: Some(id)`.
    let mut missing_fixture = micro_cartridge(
        "docs-missing-auth",
        [
            (
                "drawers",
                Permbind::Drawers(PermbindDrawers {
                    description: "Notes drawer".to_owned(),
                    resolution: Default::default(),
                    read: Some(Necessity::Required),
                    write: None,
                    create: None,
                    delete: None,
                    extra: Default::default(),
                }),
            ),
            (
                "notes",
                Permbind::Datum(PermbindDatum {
                    nsid: NOTE.parse().unwrap(),
                    description: "Notes".to_owned(),
                    read: Some(Necessity::Required),
                    write: None,
                    create: None,
                    delete: None,
                    extra: Default::default(),
                }),
            ),
        ],
        [("drawers", uses_read()), ("notes", uses_read())],
    );
    missing_fixture.resolved.cartridge.nodule = Some(Nodule::default());
    let id = operator.install_micro(missing_fixture).await;
    let micro = id.to_string();
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let egress = composition.egress(&micro).unwrap();

    let (status, missing) = read_datums(&egress, &doc).await;
    assert_eq!(status, 403, "{missing}");
    let err: DocsError = serde_json::from_value(missing["operationError"].clone()).unwrap();
    assert_eq!(
        err,
        DocsError::Context(ContextError::MissingAuthority {
            cartridge: micro.clone(),
            permbind: "drawers".to_owned(),
            request: None,
        })
    );

    // Filing a runtime grant request populates `request` on subsequent MissingAuthority refusals.
    let req_id = file_pending_grant_request_as_nodule(&composition, &id, "drawers").await;
    let (status, missing_with_req) = read_datums(&egress, &doc).await;
    assert_eq!(status, 403, "{missing_with_req}");
    let err: DocsError =
        serde_json::from_value(missing_with_req["operationError"].clone()).unwrap();
    assert_eq!(
        err,
        DocsError::Context(ContextError::MissingAuthority {
            cartridge: micro.clone(),
            permbind: "drawers".to_owned(),
            request: Some(req_id),
        })
    );

    // Calling an undeclared Docs operation (`listDatums` was never in `uses`) is `Denied`, not
    // `MissingAuthority`, even though `"drawers"` is ungranted.
    let (status, undeclared_op) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", ListDatums::XRPC.nsid),
        None,
        Some(&json!({"docId": doc, "at": {"at": "current"}})),
    )
    .await;
    assert_eq!(status, 403, "{undeclared_op}");
    let err: DocsError = serde_json::from_value(undeclared_op["operationError"].clone()).unwrap();
    assert_eq!(err, DocsError::Denied);

    // 2. A micro that declares `readDatums` method permbind without `#drawers`/`#datum` domain
    //    reach gets typed `DocsError::Denied` (no grant could ever mint it a docs handle).
    let no_domain = operator
        .install_micro(micro_cartridge(
            "docs-no-domain",
            [("read", method_permbind(ReadDatums::XRPC.nsid))],
            [("read", RoutineUse::default())],
        ))
        .await;
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let no_domain_egress = composition.egress(&no_domain.to_string()).unwrap();
    let (status, denied) = read_datums(&no_domain_egress, &doc).await;
    assert_eq!(status, 403, "{denied}");
    let err: DocsError = serde_json::from_value(denied["operationError"].clone()).unwrap();
    assert_eq!(err, DocsError::Denied);

    composition.stop().await.unwrap();
}

#[tokio::test]
async fn creating_a_drawer_grants_admin_and_rebinds_before_answering() {
    let (_dir, mut composition) = boot_note_node().await;
    let operator = Operator::of(&composition);
    let id = operator
        .install_micro(micro_cartridge(
            "drawer-creator",
            [
                (
                    "drawers",
                    Permbind::Drawers(PermbindDrawers {
                        description: "Created notebooks".to_owned(),
                        resolution: Default::default(),
                        read: Some(Necessity::Optional),
                        write: Some(Necessity::Optional),
                        create: Some(Necessity::Required),
                        delete: None,
                        extra: Default::default(),
                    }),
                ),
                (
                    "notes",
                    Permbind::Datum(PermbindDatum {
                        nsid: NOTE.parse().unwrap(),
                        description: "Notes".to_owned(),
                        read: Some(Necessity::Optional),
                        write: Some(Necessity::Optional),
                        create: Some(Necessity::Optional),
                        delete: None,
                        extra: Default::default(),
                    }),
                ),
                ("createDrawer", method_permbind(CreateDrawer::XRPC.nsid)),
                ("listDrawers", method_permbind(ListDrawers::XRPC.nsid)),
                ("putDoc", method_permbind(PutDoc::XRPC.nsid)),
                ("createDoc", method_permbind(CreateDoc::XRPC.nsid)),
            ],
            [
                (
                    "drawers",
                    RoutineUse {
                        read: true,
                        write: true,
                        create: true,
                        delete: false,
                        ..Default::default()
                    },
                ),
                (
                    "notes",
                    RoutineUse {
                        read: true,
                        write: true,
                        create: true,
                        delete: false,
                        ..Default::default()
                    },
                ),
                ("createDrawer", RoutineUse::default()),
                ("listDrawers", RoutineUse::default()),
                ("putDoc", RoutineUse::default()),
                ("createDoc", RoutineUse::default()),
            ],
        ))
        .await;
    for nsid in [
        CreateDrawer::XRPC.nsid,
        ListDrawers::XRPC.nsid,
        PutDoc::XRPC.nsid,
        CreateDoc::XRPC.nsid,
    ] {
        operator
            .grant(
                &id,
                GrantKey::Method(nsid.to_owned()),
                Some(GrantBody::present()),
            )
            .await;
    }
    let micro = id.to_string();
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let egress = composition.egress(&micro).unwrap();

    // Create a drawer, naming no capability. Before `createDrawer` returns,
    // `AuthorityHost::drawer_created` grants Admin and waits for the re-minted handles to bind.
    let (status, created) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDrawer::XRPC.nsid),
        None,
        Some(&json!({"command": "guest-drawer"})),
    )
    .await;
    assert_eq!(status, 200, "createDrawer: {created}");
    let created: DrawerHandle = serde_json::from_value(created).unwrap();
    let created_id = DrawerId::new(created.drawer.node().0);

    // Without waiting on `handles_changed`, the micro's very next calls see the new drawer in both
    // `handles.drawers` and `handles.docs`.
    let (_, listed) = list(egress.as_ref(), RequestContext::root(), "").await;
    let listed = listed.expect("listDrawers immediately succeeds");
    assert_eq!(listed.drawers.len(), 1);
    assert_eq!(listed.drawers[0].drawer, created.drawer);

    let (status, doc_receipt) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDoc::XRPC.nsid),
        None,
        Some(&json!({
            "command": "creator-doc-1",
            "placement": format!("drawer {created_id}"),
            "datums": {format!("{NOTE}/main"): {"$type": NOTE, "value": "owned-note"}},
        })),
    )
    .await;
    assert_eq!(
        status, 200,
        "createDoc in newly created drawer: {doc_receipt}"
    );
    let doc_id: DocId = serde_json::from_value(doc_receipt["docId"].clone()).unwrap();

    let (status, read_back) = read_datums(&egress, &doc_id).await;
    assert_eq!(
        status, 200,
        "readDatums in newly created drawer: {read_back}"
    );
    assert!(read_back.to_string().contains("owned-note"));

    composition.stop().await.unwrap();
}

#[tokio::test]
async fn remote_composition_drives_cartridge_micros_over_operator_and_guest_ports() {
    let (_dir, composition) = boot_note_node().await;
    let hidden_drawer = create_drawer(composition.node(), "hidden").await;
    let hidden_doc = create_note(composition.node(), &hidden_drawer, "top-secret").await;
    let operator_header =
        Authorization::identity(composition.node().core.authority.root).header_value();
    let operator = Operator::of(&composition);

    let id = operator
        .install_micro(micro_cartridge(
            "remote-micro",
            [
                (
                    "drawers",
                    Permbind::Drawers(PermbindDrawers {
                        description: "Remote notebooks".to_owned(),
                        resolution: Default::default(),
                        read: Some(Necessity::Optional),
                        write: Some(Necessity::Optional),
                        create: Some(Necessity::Required),
                        delete: None,
                        extra: Default::default(),
                    }),
                ),
                (
                    "notes",
                    Permbind::Datum(PermbindDatum {
                        nsid: NOTE.parse().unwrap(),
                        description: "Notes".to_owned(),
                        read: Some(Necessity::Optional),
                        write: Some(Necessity::Optional),
                        create: Some(Necessity::Optional),
                        delete: None,
                        extra: Default::default(),
                    }),
                ),
                ("createDrawer", method_permbind(CreateDrawer::XRPC.nsid)),
                ("listDrawers", method_permbind(ListDrawers::XRPC.nsid)),
                ("createDoc", method_permbind(CreateDoc::XRPC.nsid)),
            ],
            [
                (
                    "drawers",
                    RoutineUse {
                        read: true,
                        write: true,
                        create: true,
                        delete: false,
                        ..Default::default()
                    },
                ),
                (
                    "notes",
                    RoutineUse {
                        read: true,
                        write: true,
                        create: true,
                        delete: false,
                        ..Default::default()
                    },
                ),
                ("createDrawer", RoutineUse::default()),
                ("listDrawers", RoutineUse::default()),
                ("createDoc", RoutineUse::default()),
            ],
        ))
        .await;

    let mut remote = RemoteComposition::open(
        composition.operator_transport(),
        GuestRouterTransport::of(&composition),
    );
    let loaded = remote.sync_cartridge_micros().await.unwrap();
    let [Ok(loaded)] = loaded.as_slice() else {
        panic!("expected one loaded cartridge micro, got {loaded:?}");
    };
    let micro = id.to_string();
    assert_eq!(loaded.micro, micro);
    assert_eq!(loaded.component, MICRO_WASM);

    let egress = remote.egress(&micro).unwrap();
    let mut changes = remote.handles_changed(&micro).unwrap();

    // Before `listDrawers` is granted, the remote guest router refuses with HTTP 403 `Forbidden`,
    // which RemoteComposition refines to `MissingAuthority(permbind: "listDrawers")`.
    let (_, before_grant) = list(egress.as_ref(), RequestContext::root(), "").await;
    assert!(
        matches!(
            before_grant,
            Err(ClientError::Method(DrawersError::Context(
                ContextError::MissingAuthority { ref permbind, .. }
            ))) if permbind == "listDrawers"
        ),
        "expected MissingAuthority(listDrawers), got {before_grant:?}"
    );

    for nsid in [
        CreateDrawer::XRPC.nsid,
        ListDrawers::XRPC.nsid,
        CreateDoc::XRPC.nsid,
    ] {
        operator
            .grant(
                &id,
                GrantKey::Method(nsid.to_owned()),
                Some(GrantBody::present()),
            )
            .await;
    }
    let initial = once_bound(&mut changes, async || {
        list(egress.as_ref(), RequestContext::root(), "")
            .await
            .1
            .ok()
    })
    .await;
    assert!(initial.drawers.is_empty());

    // Forged operator Authorization header is stripped on remote egress too.
    let (status, denied_hidden) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", ReadDatums::XRPC.nsid),
        Some(&operator_header),
        Some(&json!({"docId": hidden_doc, "at": {"at": "current"}})),
    )
    .await;
    assert_eq!(status, 403, "{denied_hidden}");

    // Creating a drawer over RemoteComposition triggers AuthorityHost::drawer_created over the
    // operator transport and awaits the remote HandlesFollower rebind before answering.
    let (status, created) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDrawer::XRPC.nsid),
        Some(&operator_header),
        Some(&json!({"command": "guest-drawer"})),
    )
    .await;
    assert_eq!(status, 200, "remote createDrawer: {created}");
    let created: DrawerHandle = serde_json::from_value(created).unwrap();
    let created_id = DrawerId::new(created.drawer.node().0);

    let (_, after_create) = list(egress.as_ref(), RequestContext::root(), "").await;
    assert_eq!(after_create.unwrap().drawers.len(), 1);
    assert!(remote.doc_capability(&micro).is_some());

    let (status, doc_receipt) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDoc::XRPC.nsid),
        None,
        Some(&json!({
            "command": "remote-doc-1",
            "placement": format!("drawer {created_id}"),
            "datums": {format!("{NOTE}/main"): {"$type": NOTE, "value": "remote-note"}},
        })),
    )
    .await;
    assert_eq!(status, 200, "remote createDoc: {doc_receipt}");
    let doc_id: DocId = serde_json::from_value(doc_receipt["docId"].clone()).unwrap();

    let (status, read_out) = read_datums(&egress, &doc_id).await;
    assert_eq!(status, 200, "remote readDatums: {read_out}");
    assert!(read_out.to_string().contains("remote-note"));

    remote.stop().await;
    composition.stop().await.unwrap();
}

#[tokio::test]
async fn publishing_a_manifest_v2_link_succeeds_and_legacy_dollar_link_is_rejected() {
    let (_dir, mut composition) = boot_with_test_methods().await;
    let operator = Operator::of(&composition);

    let make_manifest = |link: Value| {
        json!({
            "entrypoints": {
                "initialize": "townframe:dayframe/micro-lifecycle@0.1.0",
                "presentation": "townframe:dayframe/presentation-events@0.1.0",
                "installer": null
            },
            "endpoints": {
                "view": { "$type": "org.example.clay.micro.manifestV2#viewEndpoint" }
            },
            "requires": [],
            "configuration_requests": [],
            "collection_contracts": [],
            "collection_requests": [{
                "binding": "layout-panel",
                "contract": "org.example.dayframe.layout.panels#panels",
                "access": "write"
            }],
            "contributions": [{
                "id": "dayframe.lab",
                "binding": "layout-panel",
                "key": "dayframe.lab",
                "value": { "title": "Lab", "content": link },
                "links": [{ "index": 0, "endpoint": "view" }]
            }]
        })
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    };

    let mut legacy = micro_cartridge("legacy-link", [], []);
    legacy
        .resolved
        .cartridge
        .micro
        .as_mut()
        .unwrap()
        .description = make_manifest(json!({ "$link": 0 }));
    let rejected = operator
        .try_publish_micro(legacy)
        .await
        .expect_err("registry must reject legacy `$link` integer inside micro description");
    assert!(
        rejected.to_string().contains("ATProto data model"),
        "expected ATProto data-model rejection, got: {rejected}"
    );

    let mut v2 = micro_cartridge("manifest-v2-link", [], []);
    v2.resolved.cartridge.micro.as_mut().unwrap().description = make_manifest(json!({
        "$type": "org.example.clay.micro.manifestV2#link",
        "index": 0
    }));
    let id = operator.install_micro(v2).await;
    let loaded = composition.sync_cartridge_micros().await.unwrap();
    let [loaded] = loaded.as_slice() else {
        panic!("one cartridge micro is installed: {loaded:?}");
    };
    let loaded = loaded.as_ref().unwrap();
    assert_eq!(loaded.micro, id.to_string());
    let sidecar: Value = serde_json::from_slice(&loaded.manifest_json).unwrap();
    assert_eq!(
        sidecar["contributions"][0]["value"]["content"],
        json!({
            "$type": "org.example.clay.micro.manifestV2#link",
            "index": 0
        })
    );
    composition.stop().await.unwrap();
}

/// Installing the same bundled version again changes nothing; a bumped `package_version`
/// upgrades the install while keeping its enablement and grants, and reports the new version.
#[tokio::test]
async fn an_operator_upgrade_keeps_enablement_and_grants() {
    use big_cartridges_core::Version;
    use big_cartridges_core::protocol::ListCartridgeInstalls;
    use big_cartridges_core::protocol::SetCartridgeGrant;

    let (_dir, composition) = boot_note_node().await;
    let operator = composition.operator();
    let sidecar = serde_json::to_value(micro_lab_manifest::sidecar()).unwrap();
    let version = sidecar["package_version"].as_u64().unwrap() as u32;
    let manifest = serde_json::to_vec(&sidecar).unwrap();
    let declared = micro_lab_manifest::node_access();
    let id = operator
        .install_package(
            &manifest,
            MICRO_WASM.to_vec(),
            declared.permbinds.clone(),
            declared.uses.clone(),
        )
        .await
        .unwrap();
    let expected = |major: u32| -> Version { format!("{major}.0.0").parse().unwrap() };
    assert_eq!(
        operator
            .installed_version(micro_lab_manifest::ID)
            .await
            .unwrap(),
        Some(expected(version))
    );
    let installs = operator
        .call(ListCartridgeInstalls {})
        .await
        .unwrap()
        .installs;
    let installed = |installs: &[big_cartridges_core::protocol::CartridgeInstallRecord]| {
        installs
            .iter()
            .find(|record| record.cartridge_id == id)
            .unwrap()
            .install
            .micro
            .clone()
            .unwrap()
    };
    assert!(installed(&installs).enabled, "a new install starts enabled");

    let method = declared
        .permbinds
        .values()
        .find_map(|permbind| match permbind {
            Permbind::Method(method) => Some(GrantKey::Method(method.nsid.to_string())),
            _ => None,
        })
        .unwrap();
    operator
        .call(SetCartridgeGrant {
            cartridge_id: id.clone(),
            grant: method,
            value: Some(GrantBody::present()),
        })
        .await
        .unwrap();
    operator
        .call(SetCartridgeEnabled {
            cartridge_id: id.clone(),
            component: CartridgeComponent::Micro,
            enabled: false,
        })
        .await
        .unwrap();
    let access = operator.access().await.unwrap();

    let mut bumped = sidecar.clone();
    bumped["package_version"] = json!(version + 1);
    let bumped_manifest = serde_json::to_vec(&bumped).unwrap();
    assert_eq!(
        operator
            .install_package(
                &bumped_manifest,
                MICRO_WASM.to_vec(),
                declared.permbinds.clone(),
                declared.uses.clone(),
            )
            .await
            .unwrap(),
        id
    );
    assert_eq!(
        operator
            .installed_version(micro_lab_manifest::ID)
            .await
            .unwrap(),
        Some(expected(version + 1))
    );
    let installs = operator
        .call(ListCartridgeInstalls {})
        .await
        .unwrap()
        .installs;
    assert!(
        !installed(&installs).enabled,
        "an upgrade keeps the stored disablement instead of re-enabling"
    );
    assert_eq!(
        operator.access().await.unwrap(),
        access,
        "an upgrade keeps the cartridge's config document and grants"
    );

    // The same bumped version again is a no-op.
    assert_eq!(
        operator
            .install_package(
                &bumped_manifest,
                MICRO_WASM.to_vec(),
                declared.permbinds.clone(),
                declared.uses.clone(),
            )
            .await
            .unwrap(),
        id
    );
    composition.stop().await.unwrap();
}

/// The Lab's own declaration (`micro_lab_manifest::node_access`), installed the way a host
/// installs the Lab it bundles, reaches nothing until the operator grants it, and with the
/// steward and its declared methods granted it carries the drawer experiment's owner path:
/// create a drawer, put a note document in it, write the note, read it back, follow it and
/// issue an invite.
#[tokio::test]
async fn an_operator_installs_the_bundled_lab_and_its_grants_drive_the_drawer_experiment() {
    use big_cartridges_core::protocol::SetCartridgeGrant;

    let (_dir, mut composition) = boot_note_node().await;
    let operator = composition.operator();
    let sidecar = serde_json::to_value(micro_lab_manifest::sidecar()).unwrap();
    let manifest = serde_json::to_vec(&sidecar).unwrap();
    let declared = micro_lab_manifest::node_access();
    let install = async || {
        operator
            .install_package(
                &manifest,
                MICRO_WASM.to_vec(),
                declared.permbinds.clone(),
                declared.uses.clone(),
            )
            .await
            .unwrap()
    };
    let id = install().await;
    assert_eq!(id.name, micro_lab_manifest::ID);
    // A host installs on every start: the second call finds the install and changes nothing.
    assert_eq!(install().await, id);

    let loaded = composition.sync_cartridge_micros().await.unwrap();
    let [Ok(loaded)] = loaded.as_slice() else {
        panic!("expected the Lab as the one cartridge micro, got {loaded:?}");
    };
    let micro = id.to_string();
    assert_eq!(loaded.micro, micro);
    assert_eq!(loaded.component, MICRO_WASM);
    assert_eq!(
        serde_json::from_slice::<Value>(&loaded.manifest_json).unwrap(),
        sidecar,
        "the catalog hands the host the sidecar the package was installed from"
    );
    assert_eq!(
        operator.access().await.unwrap(),
        [crate::CartridgeAccess {
            cartridge_id: id.clone(),
            permbinds: declared.permbinds.clone(),
            grants: vec![],
        }],
        "installing grants nothing"
    );

    let egress = composition.egress(&micro).unwrap();
    let mut changes = composition.handles_changed(&micro).unwrap();
    let (_, ungranted) = list(egress.as_ref(), RequestContext::root(), "").await;
    assert!(
        matches!(
            ungranted,
            Err(ClientError::Method(DrawersError::Context(
                ContextError::MissingAuthority { ref permbind, .. }
            ))) if permbind == "listDrawers"
        ),
        "expected MissingAuthority(listDrawers), got {ungranted:?}"
    );

    let mut consent = vec![GrantKey::UnstableDrawerSteward];
    consent.extend(
        declared
            .permbinds
            .values()
            .filter_map(|permbind| match permbind {
                Permbind::Method(method) => Some(GrantKey::Method(method.nsid.to_string())),
                _ => None,
            }),
    );
    for grant in &consent {
        operator
            .call(SetCartridgeGrant {
                cartridge_id: id.clone(),
                grant: grant.clone(),
                value: Some(GrantBody::present()),
            })
            .await
            .unwrap();
    }
    // The steward is every drawer the node holds, so the Lab already lists the ones the node
    // keeps for itself.
    let before = once_bound(&mut changes, async || {
        list(egress.as_ref(), RequestContext::root(), "")
            .await
            .1
            .ok()
    })
    .await;

    let call = async |method: XrpcMethod, params: Value| {
        once_bound(&mut changes.clone(), async || {
            let (status, out) = send_guest_call(egress.as_ref(), method, None, &params).await;
            // The grants land one at a time and the node re-mints the handles as they do, so a
            // call may still meet a missing method or a handle that was just retracted. Neither
            // is this call's answer: the next binding carries it.
            (status == 200).then_some(out)
        })
        .await
    };
    let created = call(CreateDrawer::XRPC, json!({"command": "lab-drawer"})).await;
    let DrawerHandle { drawer } = serde_json::from_value(created).unwrap();
    // The docs service and a drawer grant name the drawer by its node key as a document id.
    let drawer_doc = DrawerId::new(drawer.node().0);
    let founded = call(
        CreateDoc::XRPC,
        json!({
            "command": "lab-note",
            "placement": format!("owned {drawer_doc}"),
            "datums": {micro_lab_manifest::NOTE_KEY: {"$type": micro_lab_manifest::NOTE, "value": ""}},
        }),
    )
    .await;
    let doc: DocId = serde_json::from_value(founded["docId"].clone()).unwrap();
    let note = json!({"$type": micro_lab_manifest::NOTE, "value": "from the lab"});
    call(
        WriteDatums::XRPC,
        json!({
            "drawer": drawer,
            "docId": doc,
            "mode": {"mode": "atCurrent"},
            "set": {micro_lab_manifest::NOTE_KEY: note},
        }),
    )
    .await;
    let read = call(
        ReadDatums::XRPC,
        json!({"docId": doc, "at": {"at": "current"}}),
    )
    .await;
    assert_eq!(
        read["datums"][micro_lab_manifest::NOTE_KEY]["value"],
        note,
        "{read}"
    );
    let members = call(ListMembers::XRPC, json!({"drawer": drawer})).await;
    assert!(members["members"].is_array(), "{members}");
    let polled = call(
        PollDatums::XRPC,
        json!({
            "predicate": {"clause": "inDrawer", "drawerId": drawer_doc, "atLeast": "Read"},
            "datums": {"selection": "of", "tags": [micro_lab_manifest::NOTE]},
        }),
    )
    .await;
    assert!(polled.to_string().contains(&doc.to_string()), "{polled}");
    let issued = call(
        IssueInvite::XRPC,
        json!({
            "drawer": drawer,
            "grantRole": "memberEdit",
            "notice": {"tier": "minimal"},
        }),
    )
    .await;
    assert!(issued["inviteLink"].is_string(), "{issued}");

    let listed = list(egress.as_ref(), RequestContext::root(), "")
        .await
        .1
        .unwrap();
    assert_eq!(listed.drawers.len(), before.drawers.len() + 1);
    let view = listed
        .drawers
        .iter()
        .find(|view| view.drawer == drawer)
        .unwrap_or_else(|| panic!("the Lab lists the drawer it created: {listed:?}"));
    assert_eq!(
        view.standing,
        big_cabinet_core::drawer::views::Standing::Owner
    );
    assert!(
        view.docs.iter().any(|listed| listed.doc == doc
            && listed.kind == big_cabinet_core::drawer::views::EntryKind::Owned),
        "the owner's new note is a document of the drawer's own: {view:?}"
    );

    // The consent surface reads back what was granted, and the drawer the Lab created, which
    // the composition granted it as it was made.
    let [access] = <[_; 1]>::try_from(operator.access().await.unwrap()).unwrap();
    let granted: BTreeSet<GrantKey> = access.grants.into_iter().map(|grant| grant.grant).collect();
    consent.push(GrantKey::Drawer(drawer_doc));
    assert_eq!(granted, consent.into_iter().collect());

    composition.stop().await.unwrap();
}

/// Even on a cartridge that declares `#unstableDrawerSteward` beside `#drawers` and `#datum`
/// (`micro_lab_manifest::node_access`), granting one drawer under `#drawers` without the steward
/// reaches only that drawer at `Write`, leaves a second drawer unlisted and unreadable, survives
/// granting and withdrawing the steward, and answers `MissingAuthority` (never an empty drawer
/// list) once the last drawer grant is withdrawn.
#[tokio::test]
async fn per_drawer_consent_on_the_bundled_lab_reaches_only_the_granted_drawer_until_withdrawn() {
    use big_cartridges_core::protocol::SetCartridgeGrant;

    let (_dir, mut composition) = boot_note_node().await;
    let first = create_drawer(composition.node(), "first").await;
    let second = create_drawer(composition.node(), "second").await;
    let first_doc = create_note(composition.node(), &first, "in first").await;
    let second_doc = create_note(composition.node(), &second, "in second").await;

    let operator = composition.operator();
    let manifest = serde_json::to_vec(&micro_lab_manifest::sidecar()).unwrap();
    let declared = micro_lab_manifest::node_access();
    let id = operator
        .install_package(
            &manifest,
            MICRO_WASM.to_vec(),
            declared.permbinds.clone(),
            declared.uses.clone(),
        )
        .await
        .unwrap();
    for loaded in composition.sync_cartridge_micros().await.unwrap() {
        loaded.unwrap();
    }
    let micro = id.to_string();
    let egress = composition.egress(&micro).unwrap();
    let mut changes = composition.handles_changed(&micro).unwrap();

    for permbind in declared.permbinds.values() {
        if let Permbind::Method(method) = permbind {
            operator
                .call(SetCartridgeGrant {
                    cartridge_id: id.clone(),
                    grant: GrantKey::Method(method.nsid.to_string()),
                    value: Some(GrantBody::present()),
                })
                .await
                .unwrap();
        }
    }
    operator
        .call(SetCartridgeGrant {
            cartridge_id: id.clone(),
            grant: GrantKey::Drawer(first.clone()),
            value: Some(GrantBody::access(EntryAccess::Write)),
        })
        .await
        .unwrap();

    let listed_only_first = once_bound(&mut changes, async || {
        let views = list(egress.as_ref(), RequestContext::root(), "")
            .await
            .1
            .ok()?;
        (views.drawers.len() == 1
            && DrawerId::new(views.drawers[0].drawer.node().0) == first
            && composition.doc_capability(&micro).is_some())
        .then_some(views.drawers[0].drawer)
    })
    .await;

    let (status, first_read) = read_datums(&egress, &first_doc).await;
    assert_eq!(status, 200, "granted drawer note read: {first_read}");
    assert!(first_read.to_string().contains("in first"), "{first_read}");

    let (status, first_write) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", WriteDatums::XRPC.nsid),
        None,
        Some(&json!({
            "drawer": listed_only_first,
            "docId": first_doc,
            "mode": {"mode": "atCurrent"},
            "set": {
                micro_lab_manifest::NOTE_KEY: {
                    "$type": micro_lab_manifest::NOTE,
                    "value": "in first, edited",
                }
            },
        })),
    )
    .await;
    assert_eq!(status, 200, "granted drawer note write: {first_write}");

    let (status, second_read) = read_datums(&egress, &second_doc).await;
    assert_eq!(
        (status, second_read["operationError"].as_str()),
        (400, Some("Denied")),
        "ungranted drawer note must not be readable: {second_read}"
    );
    let (status, second_write) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", WriteDatums::XRPC.nsid),
        None,
        Some(&json!({
            "drawer": second,
            "docId": second_doc,
            "mode": {"mode": "atCurrent"},
            "set": {
                micro_lab_manifest::NOTE_KEY: {
                    "$type": micro_lab_manifest::NOTE,
                    "value": "forged",
                }
            },
        })),
    )
    .await;
    assert_eq!(
        (status, second_write["operationError"].as_str()),
        (400, Some("Denied")),
        "ungranted drawer note must not be writable: {second_write}"
    );

    // Steward-only operations (`createDrawer`, `listInvites`) stay denied under `#drawers`.
    let (status, create_denied) = send_guest(
        egress.as_ref(),
        http::Method::POST,
        &format!("http://dispatch.local/xrpc/{}", CreateDrawer::XRPC.nsid),
        None,
        Some(&json!({"command": "guest-drawer"})),
    )
    .await;
    assert_eq!(
        (status, create_denied["operationError"].as_str()),
        (400, Some("Denied")),
        "createDrawer without steward: {create_denied}"
    );
    let list_invites_wire = encode_request(
        ListInvites::XRPC,
        &RequestContext::root(),
        &Default::default(),
        &ListInvites {
            capability: None,
            drawer: listed_only_first,
        },
    )
    .unwrap();
    let (status, invites_denied) = send_guest(
        egress.as_ref(),
        http::Method::GET,
        &format!("http://dispatch.local/{}", list_invites_wire.path),
        None,
        None,
    )
    .await;
    assert_eq!(
        (status, invites_denied["operationError"].as_str()),
        (400, Some("Denied")),
        "listInvites without steward: {invites_denied}"
    );

    // Granting and then withdrawing `#unstableDrawerSteward` restores single-drawer `#drawers`
    // narrowing without leaking the second drawer.
    operator
        .call(SetCartridgeGrant {
            cartridge_id: id.clone(),
            grant: GrantKey::UnstableDrawerSteward,
            value: Some(GrantBody::present()),
        })
        .await
        .unwrap();
    let steward_read = once_bound(&mut changes, async || {
        let views = list(egress.as_ref(), RequestContext::root(), "")
            .await
            .1
            .ok()?;
        let ids: BTreeSet<_> = views
            .drawers
            .iter()
            .map(|row| DrawerId::new(row.drawer.node().0))
            .collect();
        if !ids.contains(&first) || !ids.contains(&second) {
            return None;
        }
        let (status, body) = read_datums(&egress, &second_doc).await;
        (status == 200).then_some(body)
    })
    .await;
    assert!(steward_read.to_string().contains("in second"));

    operator
        .call(SetCartridgeGrant {
            cartridge_id: id.clone(),
            grant: GrantKey::UnstableDrawerSteward,
            value: None,
        })
        .await
        .unwrap();
    once_bound(&mut changes, async || {
        let views = list(egress.as_ref(), RequestContext::root(), "")
            .await
            .1
            .ok()?;
        (views.drawers.len() == 1 && DrawerId::new(views.drawers[0].drawer.node().0) == first)
            .then_some(())
    })
    .await;
    let (status, second_again) = read_datums(&egress, &second_doc).await;
    assert_eq!(
        (status, second_again["operationError"].as_str()),
        (400, Some("Denied")),
        "withdrawing steward hides the second drawer again: {second_again}"
    );

    // Withdrawing the remaining drawer grant removes both domain handles, so listing and reading
    // report `MissingAuthority` on `"drawers"` rather than an empty drawer list.
    operator
        .call(SetCartridgeGrant {
            cartridge_id: id,
            grant: GrantKey::Drawer(first),
            value: None,
        })
        .await
        .unwrap();
    let missing_list = once_bound(&mut changes, async || {
        match list(egress.as_ref(), RequestContext::root(), "").await.1 {
            Err(ClientError::Method(DrawersError::Context(ContextError::MissingAuthority {
                cartridge,
                permbind,
                ..
            }))) => Some((cartridge, permbind)),
            _ => None,
        }
    })
    .await;
    assert_eq!(missing_list, (micro.clone(), "drawers".to_owned()));
    assert!(composition.doc_capability(&micro).is_none());

    let (status, missing_read) = read_datums(&egress, &first_doc).await;
    assert_eq!(status, 403, "{missing_read}");
    let err: DocsError = serde_json::from_value(missing_read["operationError"].clone()).unwrap();
    assert!(
        matches!(
            err,
            DocsError::Context(ContextError::MissingAuthority {
                ref cartridge,
                ref permbind,
                ..
            }) if cartridge == &micro && permbind == "drawers"
        ),
        "expected MissingAuthority(drawers), got {err:?}"
    );

    composition.stop().await.unwrap();
}
