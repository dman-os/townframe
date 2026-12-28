use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;

use bytes::Bytes;
use clay_guest_session::capabilities::Contract;
use clay_guest_session::capabilities::DeclaredPublication;
use clay_guest_session::egress::DISPATCH_AUTHORITY;
use clay_guest_session::egress::DispatchEgress;
use clay_guest_session::egress::EgressBody;
use clay_host::ComponentRef;
use clay_host::Host;
use clay_host::MicroId;
use clay_rt_wcmp::InitialContext;
use clay_surface::Mutation;
use clay_surface::PresentationError;
use clay_surface::SurfaceSink;
use http_body_util::BodyExt;
use http_body_util::Full;

use super::WcmpPackage;
use super::WcmpRuntime;

const ECHO: &str = "org.example.clay.test.dispatch.echo";
const REVEAL: &str = "org.example.clay.test.dispatch.reveal";
const BLOB: &str = "org.example.clay.test.dispatch.blob";
const BLOB_OCTETS: usize = 1 << 20;

fn blob_pattern(offset: usize) -> u8 {
    (offset % 251) as u8
}

/// Collects the text the guest renders, and wakes a waiter on each batch.
struct TextSink(Mutex<Vec<String>>, tokio::sync::Notify);

impl SurfaceSink<clay_surface::MountTarget<ComponentRef>> for TextSink {
    fn is_live(&self) -> bool {
        true
    }

    fn apply(
        &self,
        edits: &[Mutation<clay_surface::MountTarget<ComponentRef>>],
    ) -> Result<u64, PresentationError> {
        self.0
            .lock()
            .unwrap()
            .extend(edits.iter().filter_map(|edit| match edit {
                Mutation::CreateText(text) => Some(text.clone()),
                _ => None,
            }));
        self.1.notify_one();
        Ok(0)
    }

    fn withdraw(&self) {}
}

async fn run_dispatch_fixture(
    egress: Option<Arc<dyn DispatchEgress>>,
    wait_for: &[&str],
) -> BTreeMap<String, String> {
    let package = WcmpPackage::from_env(&crate::engine().unwrap(), "dispatch")
        .await
        .expect("the prepared dispatch component links");
    let host = Host::new();
    let owner = host.start("dispatch-fixture");
    let context = InitialContext {
        publications: BTreeMap::from([(
            "view".to_owned(),
            DeclaredPublication {
                props_schema: None,
                contract: Contract::Presentation,
            },
        )]),
        micro: Some(MicroId::new("dispatch-fixture")),
        egress,
        ..InitialContext::default()
    };
    let (runtime, driver) =
        WcmpRuntime::initialize(&host, owner.clone(), package.as_shared(), context)
            .await
            .unwrap_or_else(|error| panic!("the fixture activates: {error}"));
    let sink = Arc::new(TextSink(Mutex::new(Vec::new()), tokio::sync::Notify::new()));
    let session = runtime
        .mount("view", Arc::clone(&sink) as _, None)
        .unwrap_or_else(|error| {
            panic!(
                "the fixture mounts: {error:?}, fault {:?}",
                host.fault(&owner)
            )
        });
    // The view's `use_resource` lines render once their calls answer, which takes the driver.
    let mut driver = Box::pin(driver);
    let rendered = async {
        loop {
            let notified = sink.1.notified();
            let texts = sink.0.lock().unwrap().clone();
            if wait_for
                .iter()
                .all(|prefix| texts.iter().any(|text| text.starts_with(prefix)))
            {
                return texts;
            }
            notified.await;
        }
    };
    let texts = tokio::select! {
        texts = rendered => texts,
        () = driver.as_mut() => panic!(
            "the incarnation ended before the view's calls answered, fault {:?}",
            host.fault(&owner)
        ),
    };
    let attempts = texts
        .iter()
        .flat_map(|text| text.lines())
        .map(|line| {
            let (name, outcome) = line.split_once('=').expect("name=outcome");
            (name.to_owned(), outcome.to_owned())
        })
        .collect();
    drop(session);
    drop(driver);
    host.close();
    attempts
}

#[derive(Debug, PartialEq, Eq)]
struct SeenRequest {
    method: http::Method,
    authority: Option<String>,
    path: String,
    had_authorization: bool,
}

#[derive(Default)]
struct TestDispatchEgress {
    seen: Mutex<Vec<SeenRequest>>,
    /// Answer on a later poll than the first, as an egress whose node is across a message port
    /// or a socket does.
    answers_later: bool,
}

impl DispatchEgress for TestDispatchEgress {
    fn send(
        &self,
        request: http::Request<EgressBody>,
    ) -> Pin<Box<dyn Future<Output = http::Response<EgressBody>> + Send>> {
        let had_authorization = request.headers().get(http::header::AUTHORIZATION).is_some();
        assert!(
            !had_authorization,
            "clay_rt_wcmp must strip any guest authorization header before DispatchEgress::send"
        );
        let authority = request
            .uri()
            .authority()
            .map(|authority| authority.as_str().to_owned());
        assert_eq!(
            authority.as_deref(),
            Some(DISPATCH_AUTHORITY),
            "non-dispatch origins must be denied before DispatchEgress::send"
        );
        self.seen.lock().unwrap().push(SeenRequest {
            method: request.method().clone(),
            authority,
            path: request.uri().path().to_owned(),
            had_authorization,
        });
        let (parts, body) = request.into_parts();
        let answers_later = self.answers_later;
        Box::pin(async move {
            if answers_later {
                // Pending once, and woken through the waker the future was polled with.
                tokio::task::yield_now().await;
            }
            let request_bytes = body
                .collect()
                .await
                .expect("guest request body collects")
                .to_bytes();
            let full = |bytes: Vec<u8>| -> EgressBody {
                Full::new(Bytes::from(bytes))
                    .map_err(|never| match never {})
                    .boxed_unsync()
            };
            let json_response = |status: http::StatusCode, payload: serde_json::Value| {
                let encoded = serde_json::to_vec(&payload).expect("JSON response serializes");
                http::Response::builder()
                    .status(status)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .header(http::header::CONTENT_LENGTH, encoded.len())
                    .body(full(encoded))
                    .expect("valid JSON response")
            };
            assert_eq!(parts.method, http::Method::POST);
            match parts.uri.path() {
                path if path == format!("/xrpc/{ECHO}") => {
                    let input: serde_json::Value =
                        serde_json::from_slice(&request_bytes).expect("echo input is JSON");
                    json_response(
                        http::StatusCode::OK,
                        serde_json::json!({
                            "operation": ECHO,
                            "echo": input["text"],
                        }),
                    )
                }
                path if path == format!("/xrpc/{REVEAL}") => json_response(
                    http::StatusCode::FORBIDDEN,
                    serde_json::json!({
                        "error": "Denied",
                        "message": "method not granted",
                    }),
                ),
                path if path == format!("/xrpc/{BLOB}") => {
                    let octets: Vec<u8> = (0..BLOB_OCTETS).map(blob_pattern).collect();
                    http::Response::builder()
                        .status(http::StatusCode::OK)
                        .header(http::header::CONTENT_TYPE, "application/octet-stream")
                        .header(http::header::CONTENT_LENGTH, BLOB_OCTETS)
                        .body(full(octets))
                        .expect("valid blob response")
                }
                other => panic!("unexpected dispatch.local path: {other}"),
            }
        })
    }
}

/// A micro given no `dispatch.local` egress has every outgoing request refused the way the
/// Wasmtime runtime refuses a micro it gave no egress, and the guest still loads: the `dispatch`
/// fixture imports `wasi:http` (its node calls and its raw request to another origin go through
/// `client.send`). Each attempt, activation and view alike, must come back as `HttpRequestDenied`.
#[tokio::test]
async fn every_outgoing_http_request_is_refused_as_denied() {
    let attempts = run_dispatch_fixture(None, &["resource="]).await;
    for name in ["granted", "ungranted", "forged", "refused", "resource"] {
        let outcome = &attempts[name];
        assert!(
            outcome.starts_with("err(") && outcome.contains("HttpRequestDenied"),
            "{name} is refused as a denied request: {outcome}"
        );
    }
}

/// With a `DispatchEgress` attached, requests addressed to `dispatch.local` reach the egress with
/// any guest-supplied `authorization` header stripped beforehand, streaming byte bodies arrive
/// intact, XRPC refusals return to the guest's typed client, and requests to any other authority
/// are denied by the runtime without ever invoking `DispatchEgress::send`.
#[tokio::test]
async fn dispatch_local_requests_reach_egress_without_guest_authorization() {
    let egress = Arc::new(TestDispatchEgress::default());
    let attempts = run_dispatch_fixture(
        Some(Arc::clone(&egress) as Arc<dyn DispatchEgress>),
        &["resource=", "bytes="],
    )
    .await;

    let answer = |name: &str| -> serde_json::Value {
        let outcome = &attempts[name];
        let body = outcome
            .strip_prefix("ok(")
            .and_then(|rest| rest.strip_suffix(')'))
            .unwrap_or_else(|| panic!("{name} should answer: {outcome}"));
        serde_json::from_str(body).expect("the fixture prints the answer as JSON")
    };
    for (name, echoed) in [
        ("granted", "ping"),
        ("forged", "forged"),
        ("resource", "resource"),
    ] {
        assert_eq!(
            answer(name),
            serde_json::json!({
                "operation": ECHO,
                "echo": echoed,
            }),
            "{name}"
        );
    }

    let bytes = &attempts["bytes"];
    let chunks: usize = bytes
        .strip_prefix(&format!("ok(octets={BLOB_OCTETS},chunks="))
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("the whole blob should arrive in order: {bytes}"))
        .parse()
        .expect("a chunk count");
    assert!(chunks >= 1, "the blob body arrived: {bytes}");

    let ungranted = &attempts["ungranted"];
    assert!(
        ungranted.starts_with("err(") && ungranted.contains("403") && ungranted.contains("Denied"),
        "an ungranted method returns the 403 XRPC refusal: {ungranted}"
    );

    let refused = &attempts["refused"];
    assert!(
        refused.starts_with("err(") && refused.contains("HttpRequestDenied"),
        "an origin other than dispatch.local is refused: {refused}"
    );

    let seen = egress.seen.lock().unwrap();
    assert_eq!(
        seen.len(),
        5,
        "only the 5 dispatch.local calls reach DispatchEgress::send (never example.com): {seen:?}"
    );
    assert!(
        seen.iter().all(|req| {
            !req.had_authorization
                && req.authority.as_deref() == Some(DISPATCH_AUTHORITY)
                && req.method == http::Method::POST
        }),
        "every forwarded request targets dispatch.local with authorization stripped: {seen:?}"
    );
    let echo_path = format!("/xrpc/{ECHO}");
    let reveal_path = format!("/xrpc/{REVEAL}");
    let blob_path = format!("/xrpc/{BLOB}");
    assert_eq!(seen[0].path, echo_path);
    assert_eq!(seen[1].path, reveal_path);
    assert_eq!(seen[2].path, echo_path);
    let view_paths: BTreeSet<&str> = seen[3..].iter().map(|req| req.path.as_str()).collect();
    assert_eq!(
        view_paths,
        BTreeSet::from([echo_path.as_str(), blob_path.as_str()])
    );
}

/// An egress that is still pending when the guest's request is first polled answers from
/// outside the store, and the store's own waker is a no-op: the wake has to reach the
/// incarnation's driver or the guest's call is never resumed. The view's calls are the ones
/// that depend on it (the driver ticks them); nothing else in this fixture wakes the driver.
#[tokio::test]
async fn an_egress_that_answers_on_a_later_poll_resumes_the_guests_call() {
    let egress = Arc::new(TestDispatchEgress {
        answers_later: true,
        ..TestDispatchEgress::default()
    });
    let attempts = run_dispatch_fixture(
        Some(Arc::clone(&egress) as Arc<dyn DispatchEgress>),
        &["resource=", "bytes="],
    )
    .await;
    assert_eq!(
        attempts["resource"],
        format!(
            "ok({})",
            serde_json::json!({"operation": ECHO, "echo": "resource"})
        ),
    );
    assert!(
        attempts["bytes"].starts_with(&format!("ok(octets={BLOB_OCTETS},")),
        "{}",
        attempts["bytes"]
    );
}

struct OversizedEgress;

impl DispatchEgress for OversizedEgress {
    fn send(
        &self,
        _request: http::Request<EgressBody>,
    ) -> Pin<Box<dyn Future<Output = http::Response<EgressBody>> + Send>> {
        Box::pin(async {
            let body: EgressBody = Full::new(Bytes::from(vec![0_u8; (4 * 1024 * 1024) + 1]))
                .map_err(|never| match never {})
                .boxed_unsync();
            http::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "application/octet-stream")
                .body(body)
                .expect("valid oversized response")
        })
    }
}

/// An answer body over `clay_rt_wcmp`'s 4 MiB cap is rejected as `wasi:http` `InternalError`
/// rather than buffered unboundedly, while non-dispatch origins remain `HttpRequestDenied`.
#[tokio::test]
async fn oversized_egress_response_body_is_refused_as_internal_error() {
    let attempts =
        run_dispatch_fixture(Some(Arc::new(OversizedEgress)), &["resource=", "bytes="]).await;
    for name in ["granted", "ungranted", "forged", "resource", "bytes"] {
        let outcome = &attempts[name];
        assert!(
            outcome.starts_with("err(") && outcome.contains("InternalError"),
            "{name} fails with InternalError when the response exceeds 4 MiB: {outcome}"
        );
    }
    let refused = &attempts["refused"];
    assert!(
        refused.starts_with("err(") && refused.contains("HttpRequestDenied"),
        "non-dispatch origin is still refused as HttpRequestDenied: {refused}"
    );
}
