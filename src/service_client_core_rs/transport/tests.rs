use super::*;
use futures::future::BoxFuture;
use method_core::ContextError;
use method_core::Method;
use serde::Deserialize;
use serde::Serialize;
use service_core_rs::CallOrigin;
use service_core_rs::HttpMetadata;
use service_core_rs::RequestContext;
use service_core_rs::ResponseMetadata;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SampleEvent {
    value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SubscribeEvents {}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Echo {
    value: String,
}

service_core_rs::service_method!(SubscribeEvents => stream SampleEvent, ContextError, "org.example.client.subscribeEvents");
service_core_rs::service_method!(Echo => String, ContextError, query("org.example.client.echo"));

service_core_rs::declare_service_protocol! {
    enum Protocol => Message {
        unary { Echo(Echo) }
        stream { SubscribeEvents(SubscribeEvents) }
    }
}

struct Route;
impl InlineRoute<Protocol> for Route {
    fn route_inline(self: Arc<Self>, message: Message) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            match message {
                Message::Echo(message) => {
                    drop(
                        message
                            .tx
                            .send(Ok(ResponseEnvelope {
                                output: message.inner.params.value,
                                metadata: ResponseMetadata {
                                    etag: Some("client-only".into()),
                                    ..ResponseMetadata::default()
                                },
                            }))
                            .await,
                    );
                }
                Message::SubscribeEvents(message) => {
                    message
                        .tx
                        .send(Ok(EventFrame::Open(ResponseMetadata::default())))
                        .await
                        .unwrap();
                    message
                        .tx
                        .send(Ok(EventFrame::Event(SampleEvent {
                            value: "client-only".into(),
                        })))
                        .await
                        .unwrap();
                    message.tx.send(Ok(EventFrame::End)).await.unwrap();
                }
            }
        })
    }
}

#[tokio::test]
async fn protocol_and_direct_client_need_no_server_dependencies() {
    let client = Client::<Protocol>::new(Transport::direct(Arc::new(Route), CallOrigin::LocalNode));
    assert_eq!(Protocol::METHODS.unary, &[Echo::XRPC]);
    assert_eq!(Protocol::METHODS.stream, &[SubscribeEvents::XRPC]);
    assert_eq!(Echo::XRPC.output_schema, "String");
    assert_eq!(SubscribeEvents::XRPC.output_schema, "SampleEvent");
    assert_eq!(
        client
            .call_with_metadata(Envelope::with_metadata(
                RequestContext::root(),
                HttpMetadata::default(),
                Echo {
                    value: "typed".into()
                }
            ))
            .await
            .unwrap(),
        ResponseEnvelope {
            output: "typed".to_owned(),
            metadata: ResponseMetadata {
                etag: Some("client-only".into()),
                ..ResponseMetadata::default()
            },
        }
    );
    let mut events = client
        .subscribe(RequestContext::root(), SubscribeEvents {})
        .await
        .unwrap();
    assert_eq!(
        events.recv().await.unwrap(),
        Some(SampleEvent {
            value: "client-only".into()
        })
    );
    assert_eq!(events.recv().await.unwrap(), None);
}

/// Takes every request and never answers, so only the transport's deadline can end a call.
struct Silent;
impl InlineRoute<Protocol> for Silent {
    fn route_inline(self: Arc<Self>, message: Message) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let _held = message;
            std::future::pending::<()>().await;
        })
    }
}

#[tokio::test(start_paused = true)]
async fn the_transport_enforces_the_deadline_the_client_does_not() {
    let client =
        Client::<Protocol>::new(Transport::direct(Arc::new(Silent), CallOrigin::LocalNode));
    let context = RequestContext::root().with_time_budget(std::time::Duration::from_secs(5));
    let started = tokio::time::Instant::now();
    let error = client
        .call(
            context.clone(),
            Echo {
                value: "never".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ClientError::Method(ContextError::DeadlineExceeded)
    ));
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(5));

    let error = client
        .subscribe(context, SubscribeEvents {})
        .await
        .expect_err("a spent budget fails the open");
    assert!(matches!(
        error,
        ClientError::Method(ContextError::DeadlineExceeded)
    ));
}

/// A remote that must stay unused.
struct Unreachable;
impl RemoteXrpc for Unreachable {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        panic!("a refused subscription was sent: {request:?}")
    }
}

#[tokio::test]
async fn subscribing_over_a_remote_transport_is_refused_before_anything_is_sent() {
    let client = Client::<Protocol>::new(Transport::remote(Unreachable));
    let error = client
        .subscribe(RequestContext::root(), SubscribeEvents {})
        .await
        .expect_err("a remote transport carries no event stream");
    assert!(
        matches!(
            &error,
            ClientError::Transport { message, outcome_unknown: false }
                if message.contains(SubscribeEvents::XRPC.nsid)
        ),
        "{error:?}"
    );
}
