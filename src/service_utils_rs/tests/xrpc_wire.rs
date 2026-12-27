//! What is specific to reaching the sample over HTTP: the wire shape of a
//! typed domain error, which of its methods are served at all, and how transport
//! loss is classified per operation kind. The HTTP server and client themselves
//! are tested in `xrpc::tests`.

use std::sync::Arc;

use axum::http::StatusCode;
use hyper::service::Service as _;
use hyper_util::service::TowerToHyperService;
use method_core::Method;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_client_native_rs::XrpcClient;
use url::Url;

use super::SampleBinding;
use super::Stack;
use crate::ClientError;
use crate::RequestContext;
use crate::Route;
use crate::ServerBinding;
use crate::XrpcRouter;
use crate::sample::GetValue;
use crate::sample::PutValue;
use crate::sample::SampleError;
use crate::sample::SampleProtocol;
use crate::sample::SubscribeEvents;
use crate::xrpc::DOMAIN_ERROR_FIELD;
use crate::xrpc::DOMAIN_ERROR_STATUS;
use crate::xrpc::XrpcFallbackHandler;
use crate::xrpc::XrpcFallbackResponse;

#[tokio::test]
async fn domain_errors_travel_in_the_standard_envelope_with_a_typed_detail() {
    let stack = Stack::boot(2, 1).await;
    let response = reqwest::Client::new()
        .post(
            stack
                .http_base
                .join("xrpc/org.example.sample.putValue")
                .expect("procedure URL"),
        )
        .json(&PutValue {
            value: String::new(),
        })
        .send()
        .await
        .expect("HTTP response");
    assert_eq!(response.status(), DOMAIN_ERROR_STATUS);
    let body: serde_json::Value = response.json().await.expect("JSON envelope");
    assert_eq!(body["error"], "InvalidValue");
    assert!(body["message"].is_string());
    let detail: SampleError =
        serde_json::from_value(body[DOMAIN_ERROR_FIELD].clone()).expect("typed detail");
    assert!(matches!(detail, SampleError::InvalidValue { .. }));
    stack.shutdown().await;
}

#[tokio::test]
async fn connection_loss_is_outcome_unknown_only_for_procedures() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve a port");
    let address = listener.local_addr().expect("address");
    drop(listener);
    let client = Client::new(Transport::<SampleProtocol>::remote(
        XrpcClient::new(
            Url::parse(&format!("http://{address}/")).expect("base URL"),
            1024,
        )
        .expect("client"),
    ));

    let query = client.call(RequestContext::root(), GetValue {}).await;
    let procedure = client
        .call(RequestContext::root(), PutValue { value: "x".into() })
        .await;
    assert!(matches!(
        query,
        Err(ClientError::Transport {
            outcome_unknown: false,
            ..
        })
    ));
    assert!(matches!(
        procedure,
        Err(ClientError::Transport {
            outcome_unknown: true,
            ..
        })
    ));
}

/// XRPC carries no event stream, so mounting a protocol serves its unary methods and leaves its
/// stream method out: a call to it is answered exactly as one to an NSID nobody declared, by the
/// router or by its fallback, whichever macro generated the mount.
#[tokio::test]
async fn mounting_a_protocol_leaves_its_stream_methods_unserved() {
    async fn get(router: &XrpcRouter, nsid: &str) -> (StatusCode, serde_json::Value) {
        let response = TowerToHyperService::new(router.clone().into_router())
            .call(
                axum::http::Request::get(format!("/xrpc/{nsid}?after_source_revision=0"))
                    .body(axum::body::Body::empty())
                    .expect("request"),
            )
            .await
            .expect("the router answers");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("response body");
        (status, serde_json::from_slice(&body).expect("JSON body"))
    }

    const UNDECLARED: &str = "org.example.sample.undeclared";
    let (sample, stop) = crate::sample::boot("initial");
    let mut by_route = XrpcRouter::new(4096);
    SampleProtocol::mount(&mut by_route, Arc::clone(&sample.host)).expect("mount by route");
    let mut by_binding = XrpcRouter::new(4096);
    SampleBinding::mount(
        &mut by_binding,
        SampleBinding::new(Arc::clone(&sample.host)),
    )
    .expect("mount by binding");

    for mut router in [by_route, by_binding] {
        let (status, state) = get(&router, crate::sample::ReadState::XRPC.nsid).await;
        assert_eq!(status, StatusCode::OK, "{state}");
        assert_eq!(state["snapshot"]["value"], "initial");

        let refused = get(&router, SubscribeEvents::XRPC.nsid).await;
        assert_eq!(refused.0, StatusCode::NOT_FOUND);
        assert_eq!(refused.1["error"], "UnknownMethod");
        assert_eq!(refused, get(&router, UNDECLARED).await);

        router
            .register_fallback(XrpcFallbackHandler::new(|request| async move {
                Ok(XrpcFallbackResponse::Json(crate::ResponseEnvelope::from(
                    serde_json::json!({ "fallback": request.nsid }),
                )))
            }))
            .expect("register the fallback");
        for nsid in [SubscribeEvents::XRPC.nsid, UNDECLARED] {
            assert_eq!(
                get(&router, nsid).await,
                (StatusCode::OK, serde_json::json!({ "fallback": nsid }))
            );
        }
    }
    stop.stop().await;
}
