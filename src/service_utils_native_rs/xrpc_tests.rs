//! Transport tests for the HTTP router, client, and TCP server. Shared
//! fixtures live at the top; the Iroh wire reuses them from `iroh_wire`.

use crate::serve::AcceptFuture;
use crate::serve::ConnectionAcceptor;
use crate::serve::serve_with_acceptor;
use crate::*;
use axum::http::StatusCode;
use std::collections::BTreeMap;
use service_utils_rs::xrpc::*;
use service_utils_rs::context::HttpMetadata;
use service_utils_rs::context::RequestContext;
use axum::http::HeaderMap;
use axum::http::HeaderValue;
use axum::http::header;
use futures::future::BoxFuture;
use method_core::ByteBody;
use method_core::ByteSpan;
use method_core::HttpInput;
use method_core::HttpMethod;
use method_core::MethodKind;
use method_core::XrpcMethod;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::xrpc::XrpcClientError;
use service_client_native_rs::XrpcClient;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use url::Url;

#[cfg(feature = "iroh-http")]
mod iroh_wire;

const QUERY_OPERATION: XrpcMethod = XrpcMethod {
    nsid: "org.example.test.echo",
    kind: MethodKind::Query,
    method: HttpMethod::Get,
    input: HttpInput::Query,
    output_schema: "EchoOutput",
    long_poll: false,
    privileged: false,
    input_encoding: method_core::Encoding::Json,
    output_encoding: method_core::Encoding::Json,
    local_only: false,
    handle: None,
    stability: method_core::Stability::UNANNOTATED,
};
const PROCEDURE_OPERATION: XrpcMethod = XrpcMethod {
    nsid: "org.example.test.write",
    kind: MethodKind::Procedure,
    method: HttpMethod::Post,
    input: HttpInput::JsonBody,
    output_schema: "WriteOutput",
    long_poll: false,
    privileged: false,
    input_encoding: method_core::Encoding::Json,
    output_encoding: method_core::Encoding::Json,
    local_only: false,
    handle: None,
    stability: method_core::Stability::UNANNOTATED,
};
const NUMERIC_QUERY_OPERATION: XrpcMethod = XrpcMethod {
    nsid: "org.example.test.numeric",
    kind: MethodKind::Query,
    method: HttpMethod::Get,
    input: HttpInput::Query,
    output_schema: "NumericOutput",
    long_poll: false,
    privileged: false,
    input_encoding: method_core::Encoding::Json,
    output_encoding: method_core::Encoding::Json,
    local_only: false,
    handle: None,
    stability: method_core::Stability::UNANNOTATED,
};
const LONG_POLL_OPERATION: XrpcMethod = XrpcMethod::query("org.example.test.poll").long_poll();

fn query_request(operation: XrpcMethod, value: &str) -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder()
        .method("GET")
        .uri(format!("/xrpc/{}?value={value}", operation.nsid))
        .body(axum::body::Body::empty())
        .expect("request")
}

fn holding_handler(
    started: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    release: Arc<tokio::sync::Notify>,
) -> impl Fn(
    RequestContext,
    HttpMetadata,
    EchoParams,
) -> BoxFuture<'static, Result<Value, XrpcHandlerError>>
+ Send
+ Sync
+ 'static {
    move |_context, _metadata, _params| {
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        Box::pin(async move {
            if let Some(sender) = started.lock().expect("started lock").take() {
                sender.send(()).expect("started receiver");
            }
            release.notified().await;
            Ok(json!({"value": "released"}))
        })
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct EchoParams {
    value: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct NumericParams {
    count: u64,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct NumericOutput {
    doubled: u64,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Output {
    value: String,
    request_id: uuid::Uuid,
    authorization: Option<String>,
    idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct TestError {
    error: String,
    message: String,
}

#[derive(Debug, Deserialize)]
struct OptionalTestError {
    error: String,
    message: Option<String>,
    field: String,
}

struct ScriptedAcceptor {
    listener: TcpListener,
    calls: Arc<AtomicUsize>,
    first_accepted: Option<oneshot::Sender<()>>,
    failure: Option<oneshot::Receiver<()>>,
}

impl ConnectionAcceptor for ScriptedAcceptor {
    type Stream = tokio::net::TcpStream;
    type Peer = std::net::SocketAddr;

    fn accept(&mut self) -> AcceptFuture<'_, Self::Stream, Self::Peer> {
        let call = self.calls.fetch_add(1, Ordering::AcqRel);
        if call == 0 {
            let listener = &mut self.listener;
            let first_accepted = self.first_accepted.take();
            Box::pin(async move {
                let accepted = listener.accept().await?;
                if let Some(sender) = first_accepted {
                    sender.send(()).expect("first accept receiver");
                }
                Ok(accepted)
            })
        } else if let Some(failure) = self.failure.take() {
            Box::pin(async move {
                failure.await.map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::Interrupted, "accept script cancelled")
                })?;
                Err(std::io::Error::other("scripted listener failure"))
            })
        } else {
            Box::pin(async { Err(std::io::Error::other("unexpected scripted accept")) })
        }
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct StreamDrop(Option<oneshot::Sender<()>>);

impl Drop for StreamDrop {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            sender.send(()).expect("stream drop receiver");
        }
    }
}

async fn test_server() -> (
    XrpcClient,
    tokio::task::JoinHandle<Result<(), std::io::Error>>,
    oneshot::Sender<()>,
) {
    let mut router = XrpcRouter::new(1024);
    router
        .register(XrpcMethodHandler::typed(
            QUERY_OPERATION,
            |context, metadata, params: EchoParams| async move {
                Ok(Output {
                    value: params.value,
                    request_id: context.request_id,
                    authorization: metadata.authorization,
                    idempotency_key: metadata.idempotency_key,
                })
            },
        ))
        .expect("query registration");
    router
        .register(XrpcMethodHandler::typed(
            PROCEDURE_OPERATION,
            |context, metadata, params: EchoParams| async move {
                if params.value == "pending" {
                    return std::future::pending::<Result<Output, XrpcHandlerError>>().await;
                } else if params.value == "bad" {
                    return Err(XrpcHandlerError::domain(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "InvalidValue",
                        "bad value",
                    ));
                }
                Ok(Output {
                    value: params.value,
                    request_id: context.request_id,
                    authorization: metadata.authorization,
                    idempotency_key: metadata.idempotency_key,
                })
            },
        ))
        .expect("procedure registration");
    router
        .register(XrpcMethodHandler::typed(
            NUMERIC_QUERY_OPERATION,
            |_context, _metadata, params: NumericParams| async move {
                Ok(NumericOutput {
                    doubled: params.count * 2,
                })
            },
        ))
        .expect("numeric query registration");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve(listener, router.into_router())
        .await
        .expect("start HTTP server");
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    (client, task, shutdown)
}

#[tokio::test]
async fn loopback_query_and_procedure_map_http_and_context() {
    let (client, task, shutdown) = test_server().await;
    assert_eq!(QUERY_OPERATION.kind, MethodKind::Query);
    assert_eq!(QUERY_OPERATION.input, HttpInput::Query);
    assert_eq!(PROCEDURE_OPERATION.method, HttpMethod::Post);
    let context = RequestContext::root();
    let metadata = HttpMetadata {
        authorization: Some("Capability test".to_owned()),
        idempotency_key: Some("command-1".to_owned()),
        range: None,
    };
    let query: Output = client
        .execute::<EchoParams, Output, TestError>(
            QUERY_OPERATION,
            context.clone(),
            &metadata,
            &EchoParams {
                value: "hello world".to_owned(),
            },
        )
        .await
        .expect("query response");
    assert_eq!(query.value, "hello world");
    assert_eq!(query.request_id, context.request_id);
    assert_eq!(query.authorization, metadata.authorization);
    assert_eq!(query.idempotency_key, metadata.idempotency_key);
    let numeric: NumericOutput = client
        .execute::<NumericParams, NumericOutput, TestError>(
            NUMERIC_QUERY_OPERATION,
            context.clone(),
            &HttpMetadata::default(),
            &NumericParams { count: 17 },
        )
        .await
        .expect("numeric query response");
    assert_eq!(numeric, NumericOutput { doubled: 34 });
    let procedure: Output = client
        .execute::<EchoParams, Output, TestError>(
            PROCEDURE_OPERATION,
            context.clone(),
            &metadata,
            &EchoParams {
                value: "written".to_owned(),
            },
        )
        .await
        .expect("procedure response");
    assert_eq!(procedure.value, "written");
    assert_eq!(procedure.request_id, context.request_id);
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn optional_error_message_decodes_on_public_client_path() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    for (body, expected_message, malformed) in [
        (r#"{"error":"NotReady","field":"queued"}"#, None, false),
        (
            r#"{"error":"NotReady","message":"try later","field":"queued"}"#,
            Some("try later"),
            false,
        ),
        (
            r#"{"error":"NotReady","message":7,"field":"queued"}"#,
            None,
            true,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let address = listener.local_addr().expect("listener address");
        let body = body.to_owned();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept client");
            let mut request = [0_u8; 4096];
            let _bytes_read = stream.read(&mut request).await.expect("read request");
            let response = format!(
                "HTTP/1.1 409 Conflict\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write response");
            Ok::<(), std::io::Error>(())
        });
        let client = XrpcClient::new(
            Url::parse(&format!("http://{address}/")).expect("base URL"),
            1024,
        )
        .expect("client");
        let result: Result<Value, XrpcClientError<OptionalTestError>> = client
            .execute(
                QUERY_OPERATION,
                RequestContext::root(),
                &HttpMetadata::default(),
                &EchoParams {
                    value: "query".to_owned(),
                },
            )
            .await;
        if malformed {
            assert!(matches!(
                result,
                Err(XrpcClientError::Protocol {
                    outcome_unknown: false,
                    ..
                })
            ));
        } else {
            match result {
                Err(XrpcClientError::Domain {
                    error,
                    outcome_unknown: false,
                    ..
                }) => {
                    assert_eq!(error.message.as_deref(), expected_message);
                    assert_eq!(error.error, "NotReady");
                    assert_eq!(error.field, "queued");
                }
                other => panic!("unexpected optional-message result: {other:?}"),
            }
        }
        task.await
            .expect("connection task join")
            .expect("connection task");
    }
}

#[tokio::test]
async fn domain_errors_are_typed_and_malformed_query_is_rejected() {
    let (client, task, shutdown) = test_server().await;
    let error: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            PROCEDURE_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "bad".to_owned(),
            },
        )
        .await;
    assert!(matches!(
        error,
        Err(XrpcClientError::Domain {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            error: TestError { message, .. },
            ..
        }) if message == "bad value"
    ));
    let malformed = client
        .http_client()
        .get(
            client
                .base_url()
                .join("xrpc/org.example.test.echo")
                .expect("URL"),
        )
        .send()
        .await
        .expect("malformed query response");
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn response_body_limit_is_enforced() {
    let (client, task, shutdown) = test_server().await;
    let limited =
        XrpcClient::with_client(client.http_client().clone(), client.base_url().clone(), 2)
            .expect("limited client");
    let result: Result<Output, XrpcClientError<TestError>> = limited
        .execute(
            QUERY_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "large".to_owned(),
            },
        )
        .await;
    assert!(matches!(result, Err(XrpcClientError::Protocol { .. })));
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn loopback_connection_loss_marks_only_procedures_ambiguous() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        stream.shutdown().await.expect("close response connection");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let query: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            QUERY_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "query".to_owned(),
            },
        )
        .await;
    let procedure: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            PROCEDURE_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "procedure".to_owned(),
            },
        )
        .await;
    assert!(matches!(
        query,
        Err(XrpcClientError::Transport {
            outcome_unknown: false,
            ..
        })
    ));
    assert!(matches!(
        procedure,
        Err(XrpcClientError::Transport {
            outcome_unknown: true,
            ..
        })
    ));
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn malformed_procedure_error_body_is_ambiguous_protocol_failure() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        stream
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 9\r\nContent-Type: application/json\r\n\r\nnot-json",
                )
                .await
                .expect("write malformed response");
        stream.shutdown().await.expect("close response connection");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let result: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            PROCEDURE_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "procedure".to_owned(),
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(XrpcClientError::Protocol {
            outcome_unknown: true,
            ..
        })
    ));
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn method_body_and_request_body_limits_are_explicit() {
    let (client, task, shutdown) = test_server().await;
    let wrong_method = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.echo")
                .expect("URL"),
        )
        .body("{}")
        .send()
        .await
        .expect("method response");
    assert_eq!(wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    let missing_media_type = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .body("{}")
        .send()
        .await
        .expect("media type response");
    assert_eq!(
        missing_media_type.status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let parameterized_body = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "Application/JSON; charset=utf-8")
        .body(r#"{"value":"parameterized"}"#)
        .send()
        .await
        .expect("parameterized media type response");
    assert_eq!(parameterized_body.status(), StatusCode::OK);
    let suffix_body = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "application/jsonp")
        .body("{}")
        .send()
        .await
        .expect("suffix media type response");
    assert_eq!(suffix_body.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let mut duplicate_headers = HeaderMap::new();
    duplicate_headers.append(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    duplicate_headers.append(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let duplicate_parameter = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(
            header::CONTENT_TYPE,
            "application/json; charset=utf-8; charset=utf-8",
        )
        .body("{}")
        .send()
        .await
        .expect("duplicate parameter response");
    assert_eq!(
        duplicate_parameter.status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let duplicate_body = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .headers(duplicate_headers)
        .body("{}")
        .send()
        .await
        .expect("duplicate media type response");
    assert_eq!(duplicate_body.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let malformed_media_type = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "application/json; charset")
        .body("{}")
        .send()
        .await
        .expect("malformed media type response");
    assert_eq!(
        malformed_media_type.status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let malformed_body = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "application/json")
        .body("not json")
        .send()
        .await
        .expect("body response");
    assert_eq!(malformed_body.status(), StatusCode::BAD_REQUEST);
    let oversized_body = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "application/json")
        .body("x".repeat(2048))
        .send()
        .await
        .expect("oversized body response");
    assert_eq!(oversized_body.status(), StatusCode::PAYLOAD_TOO_LARGE);
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn server_timeout_stops_handler_before_it_can_complete() {
    let (client, task, shutdown) = test_server().await;
    let response = client
        .http_client()
        .post(
            client
                .base_url()
                .join("xrpc/org.example.test.write")
                .expect("URL"),
        )
        .header(header::CONTENT_TYPE, "application/json")
        .header(TIMEOUT_HEADER, "0")
        .json(&EchoParams {
            value: "pending".to_owned(),
        })
        .send()
        .await
        .expect("deadline response");
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let envelope: XrpcErrorEnvelope = response.json().await.expect("error envelope");
    assert_eq!(
        envelope,
        XrpcErrorEnvelope::new(
            "DeadlineExceeded".to_owned(),
            Some("XRPC operation exceeded its time budget".to_owned()),
            BTreeMap::new(),
        )
        .unwrap()
    );
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn chunked_request_and_response_limits_are_exact() {
    use futures::stream;
    let (client, task, shutdown) = test_server().await;
    let endpoint = client
        .base_url()
        .join("xrpc/org.example.test.write")
        .expect("URL");
    let exact_body = "x".repeat(1024);
    let exact_response = client
        .http_client()
        .post(endpoint.clone())
        .header(header::CONTENT_TYPE, "application/json")
        .body(reqwest::Body::wrap_stream(stream::iter(vec![Ok::<
            _,
            std::io::Error,
        >(
            exact_body
        )])))
        .send()
        .await
        .expect("exact chunked request response");
    assert_ne!(exact_response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let oversized_body = "x".repeat(1025);
    let oversized_response = client
        .http_client()
        .post(endpoint)
        .header(header::CONTENT_TYPE, "application/json")
        .body(reqwest::Body::wrap_stream(stream::iter(vec![Ok::<
            _,
            std::io::Error,
        >(
            oversized_body,
        )])))
        .send()
        .await
        .expect("oversized chunked request response");
    assert_eq!(oversized_response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");

    for (chunks, expected) in [
        (vec!["{".to_owned(), "}".to_owned()], Ok(())),
        (vec!["{".to_owned(), "} ".to_owned()], Err(())),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let address = listener.local_addr().expect("listener address");
        let context = RequestContext::root();
        let request_id = context.request_id;
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept client");
            use tokio::io::AsyncReadExt;
            use tokio::io::AsyncWriteExt;
            let mut request = [0_u8; 4096];
            let _bytes_read = stream.read(&mut request).await.expect("read request");
            let headers = format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\nx-request-id: {request_id}\r\n\r\n"
            );
            stream
                .write_all(headers.as_bytes())
                .await
                .expect("write headers");
            for chunk in chunks {
                let frame = format!("{:x}\r\n{chunk}\r\n", chunk.len());
                stream
                    .write_all(frame.as_bytes())
                    .await
                    .expect("write chunk");
            }
            stream.write_all(b"0\r\n\r\n").await.expect("write end");
            Ok::<(), std::io::Error>(())
        });
        let client = XrpcClient::new(
            Url::parse(&format!("http://{address}/")).expect("base URL"),
            2,
        )
        .expect("client");
        let result: Result<Value, XrpcClientError<TestError>> = client
            .execute(
                QUERY_OPERATION,
                context,
                &HttpMetadata::default(),
                &EchoParams {
                    value: "chunked".to_owned(),
                },
            )
            .await;
        match expected {
            Ok(()) => assert_eq!(result.expect("exact response"), json!({})),
            Err(()) => assert!(matches!(result, Err(XrpcClientError::Protocol { .. }))),
        }
        task.await
            .expect("connection task join")
            .expect("connection task");
    }
}

#[tokio::test]
async fn fragmented_request_exact_boundary_and_overflow_are_bounded() {
    use futures::stream;
    use tokio::sync::mpsc;
    let (client, task, shutdown) = test_server().await;
    let endpoint = client
        .base_url()
        .join("xrpc/org.example.test.write")
        .expect("URL");
    for (chunks, oversized) in [
        (
            vec!["x".repeat(300), "x".repeat(300), "x".repeat(424)],
            false,
        ),
        (
            vec!["x".repeat(300), "x".repeat(300), "x".repeat(425)],
            true,
        ),
    ] {
        let (chunk_sender, chunk_receiver) = mpsc::channel::<Result<String, std::io::Error>>(1);
        let (first_polled_sender, first_polled_receiver) = oneshot::channel();
        let (resume_sender, resume_receiver) = oneshot::channel();
        let body_stream = stream::unfold(
            (
                chunk_receiver,
                Some(first_polled_sender),
                Some(resume_receiver),
            ),
            |(mut chunk_receiver, first_polled, mut resume)| async move {
                if first_polled.is_none()
                    && let Some(resume_receiver) = resume.take()
                {
                    resume_receiver.await.expect("body resume sender");
                }
                chunk_receiver.recv().await.map(|chunk| {
                    let next_resume = if first_polled.is_some() { resume } else { None };
                    if let Some(sender) = first_polled {
                        sender.send(()).expect("first body chunk receiver");
                    }
                    (chunk, (chunk_receiver, None, next_resume))
                })
            },
        );
        let request = client
            .http_client()
            .post(endpoint.clone())
            .header(header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::wrap_stream(body_stream));
        let request_task = tokio::spawn(request.send());
        let mut chunks = chunks.into_iter();
        chunk_sender
            .send(Ok(chunks.next().expect("first body chunk")))
            .await
            .expect("body consumer");
        first_polled_receiver
            .await
            .expect("first body chunk polled");
        resume_sender.send(()).expect("body resume receiver");
        for chunk in chunks {
            chunk_sender.send(Ok(chunk)).await.expect("body consumer");
        }
        drop(chunk_sender);
        let response = request_task
            .await
            .expect("request join")
            .expect("request response");
        if oversized {
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        } else {
            assert_ne!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        }
    }
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn fragmented_response_pauses_between_wire_chunks() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let context = RequestContext::root();
    let request_id = context.request_id;
    let (first_sender, first_receiver) = oneshot::channel();
    let (continue_sender, continue_receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        let headers = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\nx-request-id: {request_id}\r\n\r\n"
        );
        stream
            .write_all(headers.as_bytes())
            .await
            .expect("write headers");
        stream
            .write_all(b"1\r\n{\r\n")
            .await
            .expect("write first chunk");
        first_sender.send(()).expect("first chunk receiver");
        continue_receiver.await.expect("continue receiver");
        stream
            .write_all(b"1\r\n}\r\n0\r\n\r\n")
            .await
            .expect("write final chunk");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        2,
    )
    .expect("client");
    let request = tokio::spawn(async move {
        client
            .execute::<EchoParams, Value, TestError>(
                QUERY_OPERATION,
                context,
                &HttpMetadata::default(),
                &EchoParams {
                    value: "fragmented".to_owned(),
                },
            )
            .await
    });
    first_receiver.await.expect("first chunk sent");
    continue_sender.send(()).expect("continue sender");
    assert_eq!(
        request.await.expect("request join").expect("response"),
        json!({})
    );
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn blocked_fragmented_request_drops_on_shutdown_before_handler() {
    use futures::stream;
    use tokio::sync::mpsc;
    let invoked = Arc::new(AtomicBool::new(false));
    let body_dropped = Arc::new(AtomicBool::new(false));
    let mut router = XrpcRouter::new(1024);
    router.observe_body_drop(Arc::clone(&body_dropped));
    let handler_invoked = Arc::clone(&invoked);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            handler_invoked.store(true, Ordering::Release);
            async { Ok(json!({"value":"late"})) }
        }))
        .expect("procedure registration");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve(listener, router.into_router())
        .await
        .expect("start server");
    let (chunk_sender, chunk_receiver) = mpsc::channel::<Result<String, std::io::Error>>(1);
    let (polled_sender, polled_receiver) = oneshot::channel();
    let (dropped_sender, dropped_receiver) = oneshot::channel();
    let body_stream = stream::unfold(
        (
            chunk_receiver,
            Some(polled_sender),
            StreamDrop(Some(dropped_sender)),
        ),
        move |(mut chunk_receiver, polled, drop_guard)| async move {
            chunk_receiver.recv().await.map(|chunk| {
                if let Some(sender) = polled {
                    sender.send(()).expect("body polled receiver");
                }
                (chunk, (chunk_receiver, None, drop_guard))
            })
        },
    );
    let request = tokio::spawn(
        reqwest::Client::new()
            .post(format!(
                "http://{address}/xrpc/{}",
                PROCEDURE_OPERATION.nsid
            ))
            .header(header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::wrap_stream(body_stream))
            .send(),
    );
    chunk_sender
        .send(Ok(r#"{"value":"#.to_owned()))
        .await
        .expect("body consumer");
    polled_receiver.await.expect("body was polled");
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
    assert!(body_dropped.load(Ordering::Acquire));
    drop(chunk_sender);
    dropped_receiver.await.expect("body stream dropped");
    assert!(!invoked.load(Ordering::Acquire));
    assert!(request.await.expect("request join").is_err());
}

#[tokio::test]
async fn peer_disconnect_drops_blocked_body_and_recovers_capacity() {
    use tokio::io::AsyncWriteExt;
    let invoked = Arc::new(AtomicBool::new(false));
    let body_dropped = Arc::new(tokio::sync::Notify::new());
    let mut router = XrpcRouter::with_limits(1024, 1);
    router.observe_body_drop(Arc::new(AtomicBool::new(false)));
    router.observe_body_drop_notify(Arc::clone(&body_dropped));
    let handler_invoked = Arc::clone(&invoked);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            handler_invoked.store(true, Ordering::Release);
            async { Ok(json!({"value":"complete"})) }
        }))
        .expect("procedure registration");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve(listener, router.into_router())
        .await
        .expect("start server");

    let mut peer = TcpStream::connect(address).await.expect("connect peer");
    let server_drop = body_dropped.notified();
    peer.write_all(
            format!(
                "POST /xrpc/{} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nA\r\n{{\"value\":\"\r\n",
                PROCEDURE_OPERATION.nsid
            )
            .as_bytes(),
        )
        .await
        .expect("write incomplete chunk");
    peer.shutdown().await.expect("disconnect peer");
    server_drop.await;
    assert!(!invoked.load(Ordering::Acquire));
    let response = reqwest::Client::new()
        .post(format!(
            "http://{address}/xrpc/{}",
            PROCEDURE_OPERATION.nsid
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .body(r#"{"value":"recovery"}"#)
        .send()
        .await
        .expect("recovery response");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(invoked.load(Ordering::Acquire));
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test(start_paused = true)]
async fn body_deadline_drops_incomplete_upload_and_recovers_capacity() {
    use futures::StreamExt;
    use futures::stream;
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    let invoked = Arc::new(AtomicBool::new(false));
    let body_dropped = Arc::new(AtomicBool::new(false));
    let mut router = XrpcRouter::with_limits(1024, 1);
    router.observe_body_drop(Arc::clone(&body_dropped));
    let handler_invoked = Arc::clone(&invoked);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            handler_invoked.store(true, Ordering::Release);
            async { Ok(json!({"value":"complete"})) }
        }))
        .unwrap();
    let service = TowerToHyperService::new(router.into_router());
    let (polled_sender, polled_receiver) = oneshot::channel();
    let (dropped_sender, dropped_receiver) = oneshot::channel();
    let body = stream::iter([Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
        b"{\"value\":",
    ))])
    .chain(stream::once(async move {
        let _guard = StreamDrop(Some(dropped_sender));
        polled_sender.send(()).unwrap();
        std::future::pending::<Result<axum::body::Bytes, std::io::Error>>().await
    }));
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/xrpc/{}", PROCEDURE_OPERATION.nsid))
        .header(header::CONTENT_TYPE, "application/json")
        .header(TIMEOUT_HEADER, "5000")
        .body(axum::body::Body::from_stream(body))
        .unwrap();
    let response = tokio::spawn({
        let service = service.clone();
        async move { service.call(request).await.unwrap() }
    });
    polled_receiver.await.unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    let response = response.await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    let error: TestError = serde_json::from_slice(&body).unwrap();
    assert_eq!(error.error, "DeadlineExceeded");
    dropped_receiver.await.unwrap();
    assert!(body_dropped.load(Ordering::Acquire));
    assert!(!invoked.load(Ordering::Acquire));

    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/xrpc/{}", PROCEDURE_OPERATION.nsid))
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(r#"{"value":"recovery"}"#))
        .unwrap();
    assert_eq!(
        service.call(request).await.unwrap().status(),
        StatusCode::OK
    );
    assert!(invoked.load(Ordering::Acquire));
}

#[tokio::test(start_paused = true)]
async fn handler_timeout_drops_guard_before_receipt() {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    let active = Arc::new(AtomicBool::new(false));
    let started = Arc::new(Mutex::new(None));
    let (started_sender, started_receiver) = oneshot::channel();
    *started.lock().expect("started lock") = Some(started_sender);
    let handler_active = Arc::clone(&active);
    let handler_started = Arc::clone(&started);
    let mut router = XrpcRouter::new(1024);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            let active = Arc::clone(&handler_active);
            let started = Arc::clone(&handler_started);
            async move {
                active.store(true, Ordering::Release);
                let _drop_flag = DropFlag(active);
                started
                    .lock()
                    .expect("started lock")
                    .take()
                    .unwrap()
                    .send(())
                    .expect("started receiver");
                std::future::pending::<Result<Value, XrpcHandlerError>>().await
            }
        }))
        .expect("procedure registration");
    let service = TowerToHyperService::new(router.into_router());
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/xrpc/{}", PROCEDURE_OPERATION.nsid))
        .header(header::CONTENT_TYPE, "application/json")
        .header(TIMEOUT_HEADER, "5000")
        .body(axum::body::Body::from(r#"{"value":"pending"}"#))
        .unwrap();
    let response = tokio::spawn(async move { service.call(request).await.unwrap() });
    started_receiver.await.expect("handler started");
    assert!(active.load(Ordering::Acquire));
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(
        response.await.unwrap().status(),
        StatusCode::GATEWAY_TIMEOUT
    );
    assert!(!active.load(Ordering::Acquire));
}

#[tokio::test]
async fn procedure_timeout_domain_error_remains_ambiguous() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let context = RequestContext::root();
    let response_request_id = context.request_id;
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        let response = format!(
            "HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 50\r\nContent-Type: application/json\r\nx-request-id: {response_request_id}\r\n\r\n{{\"error\":\"DeadlineExceeded\",\"message\":\"timed out\"}}"
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("write response");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let result: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            PROCEDURE_OPERATION,
            context,
            &HttpMetadata::default(),
            &EchoParams {
                value: "procedure".to_owned(),
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(XrpcClientError::Domain {
            status: StatusCode::GATEWAY_TIMEOUT,
            outcome_unknown: true,
            error: TestError { error, .. },
        }) if error == "DeadlineExceeded"
    ));
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn procedure_server_error_after_effect_remains_ambiguous() {
    use std::sync::atomic::AtomicBool;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let effect = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let context = RequestContext::root();
    let request_id = context.request_id;
    let handler_effect = Arc::clone(&effect);
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        handler_effect.store(true, Ordering::Release);
        let response = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 52\r\nContent-Type: application/json\r\nx-request-id: {request_id}\r\n\r\n{{\"error\":\"InternalError\",\"message\":\"effect applied\"}}"
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("write response");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let result: Result<Output, XrpcClientError<TestError>> = client
        .execute(
            PROCEDURE_OPERATION,
            context,
            &HttpMetadata::default(),
            &EchoParams {
                value: "effect".to_owned(),
            },
        )
        .await;
    assert!(effect.load(Ordering::Acquire));
    assert!(matches!(
        result,
        Err(XrpcClientError::Domain {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            outcome_unknown: true,
            error: TestError { message, .. },
        }) if message == "effect applied"
    ));
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn shutdown_cancels_and_joins_pending_connection() {
    let started = Arc::new(Mutex::new(None));
    let (started_sender, started_receiver) = oneshot::channel();
    *started.lock().expect("started lock") = Some(started_sender);
    let completed = Arc::new(AtomicBool::new(false));
    let mut router = XrpcRouter::with_limits(1024, 1);
    let handler_completed = Arc::clone(&completed);
    let handler_started = Arc::clone(&started);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            if let Some(sender) = handler_started.lock().expect("started lock").take() {
                sender.send(()).expect("started receiver");
            }
            let completed = Arc::clone(&handler_completed);
            async move {
                tokio::time::sleep(Duration::from_secs(60)).await;
                completed.store(true, Ordering::Release);
                Ok(json!({"value":"completed"}))
            }
        }))
        .expect("procedure registration");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve(listener, router.into_router())
        .await
        .expect("start server");
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let request = tokio::spawn(async move {
        client
            .execute::<EchoParams, Value, TestError>(
                PROCEDURE_OPERATION,
                RequestContext::root(),
                &HttpMetadata::default(),
                &EchoParams {
                    value: "pending".to_owned(),
                },
            )
            .await
    });
    started_receiver.await.expect("handler started");
    let rejected = reqwest::Client::new()
        .post(format!(
            "http://{address}/xrpc/{}",
            PROCEDURE_OPERATION.nsid
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            REQUEST_ID_HEADER,
            RequestContext::root().request_id.to_string(),
        )
        .body(r#"{"value":"rejected"}"#)
        .send()
        .await
        .expect("admission response");
    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
    shutdown.send(()).expect("server shutdown receiver");
    task.await.expect("server task join").expect("server task");
    assert!(!completed.load(Ordering::Acquire));
    assert!(request.await.expect("request join").is_err());
}

#[tokio::test]
async fn response_request_id_must_correlate() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\nx-request-id: 00000000-0000-0000-0000-000000000000\r\n\r\n{}")
                .await
                .expect("write response");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let result: Result<Value, XrpcClientError<TestError>> = client
        .execute(
            QUERY_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "query".to_owned(),
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(XrpcClientError::Protocol {
            outcome_unknown: false,
            ..
        })
    ));
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn response_without_request_id_remains_compatible() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept client");
        let mut request = [0_u8; 4096];
        let _bytes_read = stream.read(&mut request).await.expect("read request");
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\n\r\n{}",
            )
            .await
            .expect("write response");
        Ok::<(), std::io::Error>(())
    });
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let result: Result<Value, XrpcClientError<TestError>> = client
        .execute(
            QUERY_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &EchoParams {
                value: "query".to_owned(),
            },
        )
        .await;
    assert_eq!(
        result.expect("response without optional request ID"),
        json!({})
    );
    task.await
        .expect("connection task join")
        .expect("connection task");
}

#[tokio::test]
async fn domain_error_details_remain_in_standard_envelope() {
    let mut details = BTreeMap::new();
    details.insert("retry_after_ms".to_owned(), json!(250));
    let error = XrpcHandlerError::domain_with_details(
        StatusCode::TOO_MANY_REQUESTS,
        "RateLimited",
        "try again later",
        details.clone(),
    )
    .expect("non-reserved domain details");
    let XrpcHandlerError::Domain { body, .. } = error else {
        panic!("expected domain error")
    };
    assert_eq!(body.error(), "RateLimited");
    assert_eq!(body.details(), &details);
    assert_eq!(
        serde_json::to_value(body).expect("serialize envelope")["message"],
        "try again later"
    );
    let mut reserved = BTreeMap::new();
    reserved.insert("message".to_owned(), json!("collision"));
    assert!(matches!(
        XrpcHandlerError::domain_with_details(
            StatusCode::BAD_REQUEST,
            "Invalid",
            "message",
            reserved,
        ),
        Err(XrpcDomainDetailsError::ReservedField("message")),
    ));
    assert!(serde_json::from_str::<XrpcErrorEnvelope>("null").is_err());
    assert!(
        serde_json::from_str::<XrpcErrorEnvelope>(r#"{"error":12,"message":"invalid"}"#).is_err()
    );
}

#[tokio::test]
async fn listener_failure_aborts_and_joins_active_connection() {
    let accepted_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = accepted_listener.local_addr().expect("listener address");
    let calls = Arc::new(AtomicUsize::new(0));
    let (accepted_sender, accepted_receiver) = oneshot::channel();
    let (failure_sender, failure_receiver) = oneshot::channel();
    let acceptor = ScriptedAcceptor {
        listener: accepted_listener,
        calls: Arc::clone(&calls),
        first_accepted: Some(accepted_sender),
        failure: Some(failure_receiver),
    };
    let started = Arc::new(Mutex::new(None));
    let (started_sender, started_receiver) = oneshot::channel();
    *started.lock().expect("started lock") = Some(started_sender);
    let active = Arc::new(AtomicBool::new(false));
    let handler_active = Arc::clone(&active);
    let handler_started = Arc::clone(&started);
    let mut router = XrpcRouter::new(1024);
    router
        .register(XrpcMethodHandler::new(PROCEDURE_OPERATION, move |_| {
            if let Some(sender) = handler_started.lock().expect("started lock").take() {
                sender.send(()).expect("started receiver");
            }
            handler_active.store(true, Ordering::Release);
            let active = Arc::clone(&handler_active);
            async move {
                let _drop_flag = DropFlag(active);
                std::future::pending::<Result<Value, XrpcHandlerError>>().await
            }
        }))
        .expect("procedure registration");
    let router = router.into_router();
    let (task, _shutdown) = serve_with_acceptor(acceptor, router, 2)
        .await
        .expect("start server");
    let client = XrpcClient::new(
        Url::parse(&format!("http://{address}/")).expect("base URL"),
        1024,
    )
    .expect("client");
    let request = tokio::spawn(async move {
        client
            .execute::<EchoParams, Value, TestError>(
                PROCEDURE_OPERATION,
                RequestContext::root(),
                &HttpMetadata::default(),
                &EchoParams {
                    value: "pending".to_owned(),
                },
            )
            .await
    });
    accepted_receiver.await.expect("first connection accepted");
    started_receiver.await.expect("handler started");
    failure_sender.send(()).expect("failure receiver");
    let result = task.await.expect("server task join");
    assert!(result.is_err());
    assert!(!active.load(Ordering::Acquire));
    assert_eq!(calls.load(Ordering::Acquire), 2);
    assert!(request.await.expect("request join").is_err());
}

#[tokio::test]
async fn connection_capacity_waits_before_accepting_more_peers() {
    let accepted_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = accepted_listener.local_addr().expect("listener address");
    let calls = Arc::new(AtomicUsize::new(0));
    let (accepted_sender, accepted_receiver) = oneshot::channel();
    let acceptor = ScriptedAcceptor {
        listener: accepted_listener,
        calls: Arc::clone(&calls),
        first_accepted: Some(accepted_sender),
        failure: None,
    };
    let router = XrpcRouter::new(1024).into_router();
    let (task, shutdown) = serve_with_acceptor(acceptor, router, 1)
        .await
        .expect("start server");
    let first = tokio::net::TcpStream::connect(address)
        .await
        .expect("first peer");
    accepted_receiver.await.expect("first connection accepted");
    let second = tokio::net::TcpStream::connect(address)
        .await
        .expect("second peer queued by listener");
    assert_eq!(calls.load(Ordering::Acquire), 1);
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
    drop(second);
    drop(first);
}

#[tokio::test]
async fn repeated_normal_connections_complete_under_connection_bound() {
    let mut router = XrpcRouter::new(1024);
    router
            .register(XrpcMethodHandler::typed(
                QUERY_OPERATION,
                |_context, _metadata, params: EchoParams| async move {
                    Ok(json!({"value": params.value}))
                },
            ))
            .expect("query registration");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve_with_connection_limit(listener, router.into_router(), 2)
        .await
        .expect("start server");
    let client = reqwest::Client::new();
    for value in ["one", "two", "three", "four", "five"] {
        let response = client
            .get(format!(
                "http://{address}/xrpc/{}?value={value}",
                QUERY_OPERATION.nsid
            ))
            .header("connection", "close")
            .send()
            .await
            .expect("normal response");
        assert_eq!(response.status(), StatusCode::OK);
    }
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
}

#[tokio::test]
async fn exhausted_long_poll_pool_still_admits_ordinary_requests() {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    let (started_sender, started_receiver) = oneshot::channel();
    let started = Arc::new(Mutex::new(Some(started_sender)));
    let release = Arc::new(tokio::sync::Notify::new());
    let mut router = XrpcRouter::with_admission_limits(1024, 1, 1);
    router
        .register(XrpcMethodHandler::typed(
            LONG_POLL_OPERATION,
            holding_handler(Arc::clone(&started), Arc::clone(&release)),
        ))
        .expect("long-poll registration");
    router
        .register(XrpcMethodHandler::typed(
            QUERY_OPERATION,
            |_context, _metadata, params: EchoParams| async move {
                Ok(json!({"value": params.value}))
            },
        ))
        .expect("query registration");
    let service = TowerToHyperService::new(router.into_router());

    let held = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .call(query_request(LONG_POLL_OPERATION, "held"))
                .await
                .expect("long-poll call")
        }
    });
    started_receiver.await.expect("long poll started");
    let ordinary = service
        .call(query_request(QUERY_OPERATION, "ordinary"))
        .await
        .expect("ordinary call");
    assert_eq!(ordinary.status(), StatusCode::OK);
    release.notify_one();
    assert_eq!(held.await.expect("held join").status(), StatusCode::OK);
}

#[tokio::test]
async fn exhausted_ordinary_requests_still_admit_long_polls() {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    let (started_sender, started_receiver) = oneshot::channel();
    let started = Arc::new(Mutex::new(Some(started_sender)));
    let release = Arc::new(tokio::sync::Notify::new());
    let mut router = XrpcRouter::with_admission_limits(1024, 1, 1);
    router
        .register(XrpcMethodHandler::typed(
            QUERY_OPERATION,
            holding_handler(Arc::clone(&started), Arc::clone(&release)),
        ))
        .expect("query registration");
    router
        .register(XrpcMethodHandler::typed(
            LONG_POLL_OPERATION,
            |_context, _metadata, _params: EchoParams| async move {
                Ok(json!({"value": "polled"}))
            },
        ))
        .expect("long-poll registration");
    let service = TowerToHyperService::new(router.into_router());

    let held = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .call(query_request(QUERY_OPERATION, "held"))
                .await
                .expect("ordinary call")
        }
    });
    started_receiver.await.expect("ordinary request started");
    let long_poll = service
        .call(query_request(LONG_POLL_OPERATION, "poll"))
        .await
        .expect("long-poll call");
    assert_eq!(long_poll.status(), StatusCode::OK);
    release.notify_one();
    assert_eq!(held.await.expect("held join").status(), StatusCode::OK);
}

#[tokio::test]
async fn each_admission_class_refuses_when_its_own_pool_is_exhausted() {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    let (ordinary_started_sender, ordinary_started_receiver) = oneshot::channel();
    let ordinary_started = Arc::new(Mutex::new(Some(ordinary_started_sender)));
    let ordinary_release = Arc::new(tokio::sync::Notify::new());
    let (long_poll_started_sender, long_poll_started_receiver) = oneshot::channel();
    let long_poll_started = Arc::new(Mutex::new(Some(long_poll_started_sender)));
    let long_poll_release = Arc::new(tokio::sync::Notify::new());
    let mut router = XrpcRouter::with_admission_limits(1024, 1, 1);
    router
        .register(XrpcMethodHandler::typed(
            QUERY_OPERATION,
            holding_handler(Arc::clone(&ordinary_started), Arc::clone(&ordinary_release)),
        ))
        .expect("query registration");
    router
        .register(XrpcMethodHandler::typed(
            LONG_POLL_OPERATION,
            holding_handler(
                Arc::clone(&long_poll_started),
                Arc::clone(&long_poll_release),
            ),
        ))
        .expect("long-poll registration");
    let service = TowerToHyperService::new(router.into_router());

    let ordinary_held = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .call(query_request(QUERY_OPERATION, "held"))
                .await
                .expect("ordinary call")
        }
    });
    ordinary_started_receiver
        .await
        .expect("ordinary request started");
    let long_poll_held = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .call(query_request(LONG_POLL_OPERATION, "held"))
                .await
                .expect("long-poll call")
        }
    });
    long_poll_started_receiver.await.expect("long poll started");

    let ordinary_refused = service
        .call(query_request(QUERY_OPERATION, "again"))
        .await
        .expect("ordinary refusal");
    assert_eq!(ordinary_refused.status(), StatusCode::TOO_MANY_REQUESTS);
    let long_poll_refused = service
        .call(query_request(LONG_POLL_OPERATION, "again"))
        .await
        .expect("long-poll refusal");
    assert_eq!(long_poll_refused.status(), StatusCode::TOO_MANY_REQUESTS);

    ordinary_release.notify_one();
    long_poll_release.notify_one();
    assert_eq!(
        ordinary_held.await.expect("ordinary join").status(),
        StatusCode::OK
    );
    assert_eq!(
        long_poll_held.await.expect("long-poll join").status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn unsupported_subscription_is_explicit() {
    let subscription = XrpcMethod {
        nsid: "org.example.test.events",
        kind: MethodKind::Subscription,
        method: HttpMethod::Get,
        input: HttpInput::Query,
        output_schema: "Event",
        long_poll: false,
        privileged: false,
        input_encoding: method_core::Encoding::Json,
        output_encoding: method_core::Encoding::Json,
        local_only: false,
        handle: None,
        stability: method_core::Stability::UNANNOTATED,
    };
    let mut router = XrpcRouter::new(1024);
    assert_eq!(
        router
            .register(XrpcMethodHandler::new(subscription, |_| async {
                Ok(json!({}))
            }))
            .expect_err("subscription must be rejected"),
        XrpcRegistrationError::SubscriptionUnsupported
    );
}

#[tokio::test]
async fn websocket_subscription_streams_hosted_events() {
    use service_utils_rs::Route;
    use service_utils_rs::sample::PutValue;
    use service_utils_rs::sample::SampleProtocol;
    use service_utils_rs::sample::SubscribeEvents;
    use futures::StreamExt;
    use service_client_native_rs::Client;
    use service_client_native_rs::Transport;
    let (sample, stop) = service_utils_rs::sample::boot("initial");
    let mut router = XrpcRouter::new(1024);
    SampleProtocol::mount(&mut router, Arc::clone(&sample.host)).expect("mount sample protocol");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let address = listener.local_addr().expect("listener address");
    let (task, shutdown) = serve(listener, router.into_router())
        .await
        .expect("start server");
    let client = Client::new(Transport::<SampleProtocol>::xrpc(
        XrpcClient::new(
            Url::parse(&format!("http://{address}")).expect("base url"),
            1024 * 1024,
        )
        .expect("xrpc client"),
    ));
    let mut events = client
        .subscribe(
            RequestContext::root(),
            SubscribeEvents {
                after_source_revision: 0,
            },
        )
        .await
        .expect("open websocket subscription");
    client
        .call(
            RequestContext::root(),
            PutValue {
                value: "next".into(),
            },
        )
        .await
        .expect("put value");
    let event = events.next().await.expect("event stream").expect("event");
    assert_eq!(event.value, "next");
    drop(events);
    drop(client);
    shutdown.send(()).expect("shutdown receiver");
    task.await.expect("server task join").expect("server task");
    stop.stop().await;
}

/// A fallback serves every NSID nothing is registered for, and learns which from the request and
/// with which verb (a GET hands over its raw query string, a POST its body unread); a registered
/// operation still wins and keeps its own verb.
#[tokio::test]
async fn the_fallback_serves_unregistered_nsids_and_registered_operations_win() {
    let mut router = XrpcRouter::new(1024);
    router
        .register(XrpcMethodHandler::typed(
            PROCEDURE_OPERATION,
            |_context, _metadata, _params: Value| async move { Ok(json!("registered")) },
        ))
        .unwrap();
    let fallback = || {
        XrpcFallbackHandler::new(|request: XrpcFallbackRequest| async move {
            let input = match request.body {
                Some(body) => {
                    serde_json::from_slice::<Value>(&body.collect(1024).await.unwrap()).unwrap()
                }
                None => Value::Null,
            };
            Ok::<_, XrpcHandlerError>(XrpcFallbackResponse::Json(
                json!({
                    "nsid": request.nsid,
                    "verb": format!("{:?}", request.verb),
                    "input": input,
                    "rawQuery": request.raw_query,
                })
                .into(),
            ))
        })
    };
    router.register_fallback(fallback()).unwrap();
    assert_eq!(
        router.register_fallback(fallback()).unwrap_err(),
        XrpcRegistrationError::DuplicateFallback
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (task, shutdown) = serve(listener, router.into_router()).await.unwrap();
    let client = reqwest::Client::new();
    let post = |nsid: &'static str| {
        let client = client.clone();
        async move {
            client
                .post(format!("http://{address}/xrpc/{nsid}"))
                .json(&json!({ "n": 1 }))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    assert_eq!(post("org.example.test.write").await, json!("registered"));
    assert_eq!(
        post("org.example.anything.at.all").await,
        json!({
            "nsid": "org.example.anything.at.all",
            "verb": "Post",
            "input": { "n": 1 },
            "rawQuery": null,
        })
    );
    // A GET to the fallback reaches the handler with the query string as sent, repeats intact.
    let got = client
        .get(format!(
            "http://{address}/xrpc/org.example.anything.get?a=1&a=2&b=x"
        ))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        got,
        json!({
            "nsid": "org.example.anything.get",
            "verb": "Get",
            "input": null,
            "rawQuery": "a=1&a=2&b=x",
        })
    );
    // A registered procedure still refuses a GET.
    let refused = client
        .get(format!("http://{address}/xrpc/org.example.test.write"))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 405);
    shutdown.send(()).unwrap();
    task.await.unwrap().unwrap();
}

/// A byte body crosses the HTTP surface as the raw request and response body (ADR 042 §2): the
/// request's `Content-Type` and `Content-Length` reach the handler as the stream's mime and
/// length, a byte answer is sent with its own, and a ranged answer is `206 Partial Content` with
/// the `Content-Range` that places it in the whole; a request without a `Range` gets everything.
#[tokio::test]
async fn a_fallback_carries_byte_bodies_both_ways_and_answers_ranges() {
    const WHOLE: u64 = 100;
    let mut router = XrpcRouter::new(1024);
    router
        .register_fallback(XrpcFallbackHandler::new(
            |request: XrpcFallbackRequest| async move {
                let body = match request.body {
                    // Echoes the upload, chunk by chunk, under the mime it arrived with.
                    Some(body) => body,
                    None => {
                        let whole: Vec<u8> = (0..WHOLE as u8).collect();
                        match request
                            .metadata
                            .range
                            .and_then(|range| range.resolve(WHOLE))
                        {
                            Some((start, length)) => ByteBody::from_bytes(
                                whole[start as usize..][..length as usize].to_vec(),
                            )
                            .with_span(ByteSpan {
                                start,
                                total: WHOLE,
                            }),
                            None => ByteBody::from_bytes(whole),
                        }
                        .with_mime("application/x-test")
                    }
                };
                Ok::<_, XrpcHandlerError>(XrpcFallbackResponse::Bytes {
                    metadata: Default::default(),
                    body,
                })
            },
        ))
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (task, shutdown) = serve(listener, router.into_router()).await.unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://{address}/xrpc/org.example.test.bytes");

    // A body far past the router's own limit streams through, and comes back as it went.
    let upload: Vec<u8> = (0..64 * 1024).map(|at| (at % 251) as u8).collect();
    let echoed = client
        .post(&url)
        .header(header::CONTENT_TYPE, "image/png")
        .body(upload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(echoed.status().as_u16(), 200);
    assert_eq!(echoed.headers()[header::CONTENT_TYPE], "image/png");
    assert_eq!(echoed.bytes().await.unwrap(), upload);

    let whole = client.get(&url).send().await.unwrap();
    assert_eq!(whole.status().as_u16(), 200);
    assert_eq!(whole.headers()[header::ACCEPT_RANGES], "bytes");
    assert_eq!(whole.headers()[header::CONTENT_TYPE], "application/x-test");
    assert_eq!(whole.bytes().await.unwrap().len(), WHOLE as usize);

    let ranged = client
        .get(&url)
        .header(header::RANGE, "bytes=10-19")
        .send()
        .await
        .unwrap();
    assert_eq!(ranged.status().as_u16(), 206);
    assert_eq!(ranged.headers()[header::CONTENT_RANGE], "bytes 10-19/100");
    assert_eq!(ranged.headers()[header::CONTENT_LENGTH], "10");
    assert_eq!(
        ranged.bytes().await.unwrap().as_ref(),
        (10..20).collect::<Vec<u8>>()
    );

    let tail = client
        .get(&url)
        .header(header::RANGE, "bytes=-5")
        .send()
        .await
        .unwrap();
    assert_eq!(tail.headers()[header::CONTENT_RANGE], "bytes 95-99/100");

    // A `Range` the server cannot make sense of is ignored, as HTTP allows: the whole body.
    let ignored = client
        .get(&url)
        .header(header::RANGE, "items=1-2")
        .send()
        .await
        .unwrap();
    assert_eq!(ignored.status().as_u16(), 200);
    shutdown.send(()).unwrap();
    task.await.unwrap().unwrap();
}

/// The Unix transport end to end: the acceptor reports the kernel's credentials for the peer,
/// every request of the connection can read them, and an `XrpcClient` reaches the server over
/// the socket.
#[cfg(unix)]
#[tokio::test]
async fn the_unix_acceptor_reports_peer_credentials_to_the_handlers() {
    use std::os::unix::fs::MetadataExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("server.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let mut router = XrpcRouter::new(1024);
    router
        .register(XrpcMethodHandler::new(
            PROCEDURE_OPERATION,
            |_request| async move { Ok::<_, XrpcHandlerError>(json!("ok")) },
        ))
        .unwrap();
    let seen = Arc::new(Mutex::new(None));
    let observed = Arc::clone(&seen);
    let router = router.into_router().layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let observed = Arc::clone(&observed);
            async move {
                *observed.lock().unwrap() = request.extensions().get::<PeerCredentials>().copied();
                next.run(request).await
            }
        },
    ));
    let (task, shutdown) = serve_with_acceptor(UnixConnectionAcceptor::new(listener), router, 4)
        .await
        .unwrap();
    let client = XrpcClient::unix(&path, 1024).unwrap();
    let output: Value = client
        .execute::<_, Value, Value>(
            PROCEDURE_OPERATION,
            RequestContext::root(),
            &HttpMetadata::default(),
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(output, json!("ok"));
    // The socket file was created by this process, so its owner is the peer's uid.
    let credentials = seen.lock().unwrap().expect("the handler saw the peer");
    assert_eq!(credentials.uid, std::fs::metadata(&path).unwrap().uid());
    assert_eq!(credentials.pid, Some(std::process::id() as i32));
    shutdown.send(()).unwrap();
    task.await.unwrap().unwrap();
}
