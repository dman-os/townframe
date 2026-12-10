//! Exercise the cartridge mount and its live grant follower, not an operator's drawer listing.

use super::*;
use big_cabinet_core::drawer::DrawerId;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::ListDrawers;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::decode_response;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::ClientError;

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
            .map(|row| DrawerId::new(row.drawer.drawer.node().0))
            .collect::<Vec<_>>()
    };
    let query = async || list(egress.as_ref(), RequestContext::root(), "").await.1;
    let denied = async || {
        matches!(
            query().await,
            Err(ClientError::Method(DrawersError::Denied))
        )
    };
    assert_eq!(
        ids(query().await.expect("first mount has both handles")),
        [first.clone()],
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
    // rebind before checking a denial, not a transient response from the retiring handles.
    // Method only, then both again, with a different resource scope on the very same egress.
    operator.grant(&id, GrantKey::Drawer(first), None).await;
    changes.changed().await.unwrap();
    assert!(
        denied().await,
        "removing the drawer grant must give a typed denial"
    );
    operator
        .grant(&id, GrantKey::Drawer(second.clone()), read())
        .await;
    changes.changed().await.unwrap();
    let answer = query().await.unwrap();
    assert_eq!(ids(answer), [second.clone()]);

    // The node still publishes a drawer handle but dispatch now refuses the method. The guest
    // must get a method denial here too, not an unavailable/transport error.
    operator.grant(&id, method.clone(), None).await;
    changes.changed().await.unwrap();
    assert!(
        denied().await,
        "a drawer grant alone must give a typed denial"
    );
    operator
        .grant(&id, GrantKey::Drawer(second.clone()), None)
        .await;
    changes.changed().await.unwrap();
    assert!(denied().await, "neither grant remains");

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
