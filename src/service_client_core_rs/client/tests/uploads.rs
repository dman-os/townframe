use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use method_core::ByteBody;
use method_core::Encoding;
use method_core::XrpcMethod;
use service_core_rs::Body;

use super::*;

#[derive(Serialize, Deserialize)]
struct Upload<const TYPED: bool> {
    capability: String,
}

impl<const TYPED: bool> method_core::Method for Upload<TYPED> {
    type Output = String;
    type Error = ContextError;
    const XRPC: XrpcMethod = XrpcMethod {
        input_encoding: Encoding::Bytes {
            mime: if TYPED {
                Some("application/wasm")
            } else {
                None
            },
        },
        ..XrpcMethod::procedure("org.example.client.upload").bytes_input()
    };
}

#[derive(Serialize, Deserialize)]
struct Import {}
service_core_rs::service_method!(Import => String, ContextError, procedure("org.example.client.import"), descriptors_input);

fn http() -> Recorded {
    Recorded {
        requests: Mutex::new(Vec::new()),
        status: StatusCode::OK,
        body: "\"stored\"",
    }
}

fn upload<const TYPED: bool>() -> Envelope<Upload<TYPED>> {
    Envelope::with_metadata(
        RequestContext::root(),
        HttpMetadata {
            authorization: Some("Bearer token".into()),
            ..Default::default()
        },
        Upload {
            capability: "a b".into(),
        },
    )
}

#[tokio::test]
async fn xrpc_upload_moves_the_stream_unread_with_its_query_mime_and_metadata() {
    let http = http();
    let polls = Arc::new(AtomicUsize::new(0));
    let chunks = futures::stream::iter([
        Ok(b"\0asm".as_slice().into()),
        Ok(b"\xff".as_slice().into()),
    ]);
    let stream = ByteBody::new(chunks.inspect({
        let polls = Arc::clone(&polls);
        move |_| {
            polls.fetch_add(1, Ordering::Relaxed);
        }
    }))
    .with_mime("Application/Wasm; version=1")
    .with_length(5);
    let request = upload::<true>().with_body(Body::Bytes(stream));
    let id = request.context.request_id.to_string();
    assert_eq!(
        Client::new(Xrpc(&http))
            .call_with_metadata(request)
            .await
            .unwrap()
            .output,
        "stored"
    );
    let request = http.requests.into_inner().unwrap().pop().unwrap();
    let XrpcBody::Bytes(mut stream) = request.body else {
        panic!("upload was sent without its byte stream");
    };
    assert_eq!(polls.load(Ordering::Relaxed), 0);
    assert_eq!(request.method, Method::POST);
    assert_eq!(
        request.path,
        "xrpc/org.example.client.upload?capability=a+b"
    );
    assert_eq!(request.headers["authorization"], "Bearer token");
    assert_eq!(request.headers["x-request-id"], id);
    assert_eq!(
        request.headers["content-type"],
        "Application/Wasm; version=1"
    );
    assert_eq!(request.headers["content-length"], "5");
    assert_eq!(&stream.next().await.unwrap().unwrap()[..], b"\0asm");
    assert_eq!(&stream.next().await.unwrap().unwrap()[..], b"\xff");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn xrpc_upload_without_sender_mime_uses_declared_type_or_octet_stream() {
    let http = http();
    let client = Client::new(Xrpc(&http));
    let empty = || Body::Bytes(ByteBody::new(futures::stream::empty()));
    client
        .call_with_metadata(upload::<true>().with_body(empty()))
        .await
        .unwrap();
    client
        .call_with_metadata(upload::<false>().with_body(empty()))
        .await
        .unwrap();
    let requests = http.requests.into_inner().unwrap();
    for (request, mime) in requests
        .iter()
        .zip(["application/wasm", "application/octet-stream"])
    {
        assert_eq!(request.headers["content-type"], mime);
        assert!(!request.headers.contains_key("content-length"));
        assert!(matches!(request.body, XrpcBody::Bytes(_)));
    }
}

#[tokio::test]
async fn xrpc_rejects_missing_mismatched_and_descriptor_input_before_send() {
    let http = http();
    let client = Client::new(Xrpc(&http));
    let empty = || ByteBody::new(futures::stream::empty());
    for request in [
        upload::<true>(),
        upload::<true>().with_body(Body::Json(serde_json::json!(null))),
        #[cfg(unix)]
        upload::<true>().with_body(Body::Descriptors(
            service_core_rs::descriptor::DescriptorBody::from_fds(Vec::new()),
        )),
        upload::<true>().with_body(Body::Bytes(empty().with_mime("text/plain"))),
        upload::<true>().with_body(Body::Bytes(empty().with_mime("application/wasm;\n"))),
    ] {
        assert!(matches!(
            client.call_with_metadata(request).await,
            Err(ClientError::Transport {
                outcome_unknown: false,
                ..
            })
        ));
    }
    let json = Envelope::new(RequestContext::root(), Record { value: "x".into() });
    assert!(matches!(
        client
            .call_with_metadata(json.with_body(Body::Bytes(empty())))
            .await,
        Err(ClientError::Transport {
            outcome_unknown: false,
            ..
        })
    ));
    assert!(matches!(
        client.call(RequestContext::root(), Import {}).await,
        Err(ClientError::Transport {
            outcome_unknown: false,
            ..
        })
    ));
    assert!(http.requests.into_inner().unwrap().is_empty());
}
