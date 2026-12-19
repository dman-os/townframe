//! The client and the listener over an in-memory channel pair, against a real `XrpcRouter`:
//! a JSON call, a byte body each way with acks, and a cancel that reaches the handler.

use super::*;
use futures::channel::mpsc;
use method_core::ByteBody;
use serde_json::json;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_core_rs::ResponseMetadata;
use service_port_rs::MessagePortTransport;
use service_utils_rs::xrpc::XrpcFallbackHandler;
use service_utils_rs::xrpc::XrpcFallbackResponse;
use service_utils_rs::xrpc::XrpcRouter;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

/// Sets the flag when the handler's future is dropped, which is what a cancel does to it.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A transport wired to a listener serving `router`.
fn connect(router: axum::Router) -> MessagePortTransport {
    let (up_tx, up_rx) = mpsc::unbounded::<Up>();
    let (down_tx, down_rx) = mpsc::unbounded::<Down>();
    let (transport, driver) = service_port_rs::client(up_tx, down_rx);
    tokio::spawn(driver);
    tokio::spawn(serve_port(down_tx, up_rx, router));
    transport
}

fn router(cancelled: Arc<AtomicBool>) -> axum::Router {
    let mut router = XrpcRouter::new(usize::MAX);
    router
        .register_fallback(XrpcFallbackHandler::new(move |request| {
            let cancelled = Arc::clone(&cancelled);
            async move {
                match request.nsid.as_str() {
                    "org.example.json" => Ok(XrpcFallbackResponse::Json(
                        json!({ "nsid": request.nsid }).into(),
                    )),
                    
                    "org.example.bytes" => {
                        // Reads the whole request, then answers it in chunks of 4096.
                        let body: Vec<u8> = request
                            .body
                            .expect("a POST has a body")
                            .map(|chunk| chunk.unwrap().to_vec())
                            .concat()
                            .await;
                        let chunks = body
                            .chunks(4096)
                            .map(|chunk| Ok::<_, io::Error>(Bytes::copy_from_slice(chunk)))
                            .collect::<Vec<_>>();
                        Ok(XrpcFallbackResponse::Bytes {
                            metadata: ResponseMetadata::default(),
                            body: ByteBody::new(futures::stream::iter(chunks))
                                .with_mime("application/octet-stream"),
                        })
                    }
                    "org.example.hang" => {
                        let _dropped = Dropped(cancelled);
                        std::future::pending().await
                    }
                    other => panic!("an unexpected operation {other}"),
                }
            }
        }))
        .unwrap();
    router.into_router()
}

fn post(nsid: &str, body: XrpcBody) -> XrpcRequest {
    XrpcRequest {
        method: http::Method::POST,
        path: format!("xrpc/{nsid}"),
        headers: http::HeaderMap::new(),
        body,
    }
}

#[tokio::test]
async fn a_json_call_is_answered_through_the_router() {
    let transport = connect(router(Arc::default()));
    let response = transport
        .send(post("org.example.json", XrpcBody::json(b"{}".to_vec())))
        .await
        .unwrap();
    assert!(response.status.is_success());
    let XrpcBody::Json(body) = response.body else {
        panic!("a JSON answer")
    };
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        json!({ "nsid": "org.example.json" })
    );
}

#[tokio::test]
async fn a_byte_body_goes_up_and_comes_back_in_acked_chunks() {
    let transport = connect(router(Arc::default()));
    let chunks = [vec![1u8; 4096], vec![2u8; 4096], vec![3u8; 10]];
    let body = ByteBody::new(futures::stream::iter(
        chunks
            .clone()
            .into_iter()
            .map(|chunk| Ok::<_, io::Error>(Bytes::from(chunk))),
    ))
    .with_mime("application/octet-stream");
    let mut request = post("org.example.bytes", XrpcBody::Bytes(body));
    request.headers.insert(
        http::header::CONTENT_TYPE,
        "application/octet-stream".parse().unwrap(),
    );
    let response = transport.send(request).await.unwrap();
    let XrpcBody::Bytes(mut body) = response.body else {
        panic!("a byte answer")
    };
    let mut received = Vec::new();
    while let Some(chunk) = body.next().await {
        received.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(received, chunks.concat());
}

#[tokio::test]
async fn dropping_a_call_cancels_its_handler_on_the_node() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let transport = connect(router(Arc::clone(&cancelled)));
    let call = transport.send(post("org.example.hang", XrpcBody::json(b"{}".to_vec())));
    // Polled until the request is on its way and the handler runs, then dropped.
    tokio::select! {
        _ = call => panic!("the handler never answers"),
        () = async {
            while !Arc::strong_count(&cancelled).gt(&1) {
                tokio::task::yield_now().await;
            }
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    while !cancelled.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
}

/// A typed `Client<Proto>` over `Transport::remote(port)` calls a real mounted service method:
/// the page's client goes through the same seam as a native `XrpcClient`.
#[tokio::test]
async fn a_typed_client_over_the_port_calls_a_mounted_service() {
    use service_client_core_rs::transport::Client;
    use service_client_core_rs::transport::Transport;
    use service_core_rs::RequestContext;
    use service_utils_rs::Route as _;
    use service_utils_rs::sample::GetValue;
    use service_utils_rs::sample::PutValue;
    use service_utils_rs::sample::SampleProtocol;
    let (sample, _stop) = service_utils_rs::sample::boot("initial");
    let mut xrpc = XrpcRouter::new(1024 * 1024);
    SampleProtocol::mount(&mut xrpc, Arc::clone(&sample.host)).expect("mount sample protocol");
    let client = Client::new(Transport::<SampleProtocol>::remote(connect(xrpc.into_router())));
    let put = client
        .call(
            RequestContext::root(),
            PutValue {
                value: "over-the-port".into(),
            },
        )
        .await
        .expect("put value");
    assert_eq!(put.snapshot.value, "over-the-port");
    let got = client
        .call(RequestContext::root(), GetValue {})
        .await
        .expect("get value");
    assert_eq!(got.snapshot.value, "over-the-port");
}
