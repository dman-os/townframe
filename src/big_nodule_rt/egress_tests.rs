//! A `#net` request through the workload egress, with a scripted destination in place of the
//! client: what each hop is sent as, and which hops are never sent.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Mutex;

use big_cabinet_core::authority::CapId;
use big_cartridges_core::PermbindNet;
use big_cartridges_core::example_cartridge;
use big_nodule_exec::MissingAuthorityLookup;
use big_nodule_exec::authority::NetUse;
use big_nodule_exec::authority::RoutineUses;
use big_nodule_exec::egress::NetPlatform;
use http::HeaderValue;
use service_core_rs::xrpc::NODULE_CAPABILITY_HEADER;

use super::*;

/// One `#net` permbind a routine takes: every port of `host`, `methods` when given, granted or not.
fn net(host: &str, methods: Option<&[&str]>, browser: bool, granted: bool) -> NetUse {
    let permbind = PermbindNet {
        host: host.to_owned(),
        port: None,
        methods: methods.map(|methods| methods.iter().map(|method| method.to_string()).collect()),
        browser,
        description: "a host".to_owned(),
        extra: Default::default(),
    };
    let target = permbind.target().expect("a host a permbind may name");
    NetUse {
        binding: host.to_owned(),
        permbind,
        target,
        granted,
    }
}

/// A caller whose one routine takes `nets`, and the dispatch handle its requests name.
fn routine_taking(nets: Vec<NetUse>) -> (WorkloadCaller, CapId) {
    let capability = CapId::new_random();
    let lookup = MissingAuthorityLookup::detached(
        example_cartridge!("wcmp-test")
            .parse()
            .expect("an example cartridge id"),
    );
    lookup.set(HashMap::from([(
        capability,
        RoutineUses {
            ungranted: BTreeMap::new(),
            nets,
        },
    )]));
    (
        WorkloadCaller {
            signer: CapId::new_random(),
            missing_authority: Some(lookup),
        },
        capability,
    )
}

/// What the scripted destination answers the next request with.
enum Answer {
    /// `status`, with `Location: location` and a `Set-Cookie` the guest may or may not be shown.
    Redirect(StatusCode, &'static str),
    /// `200`, answered from `reached` when the client follows redirects itself.
    Ok(Option<&'static str>),
    Fail(&'static str),
}

/// A `#net` destination that answers each request from the script, in order, and records every
/// request it was asked for.
struct Scripted {
    script: Mutex<VecDeque<Answer>>,
    received: Mutex<Vec<(Method, http::Uri, HeaderMap, Bytes)>>,
    follows: bool,
}

impl Scripted {
    fn following(script: Vec<Answer>) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(script.into()),
            received: Mutex::default(),
            follows: true,
        })
    }

    fn answering(script: Vec<Answer>) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(script.into()),
            received: Mutex::default(),
            follows: false,
        })
    }

    fn received(&self) -> Vec<(Method, http::Uri, HeaderMap, Bytes)> {
        self.received.lock().unwrap().clone()
    }
}

#[async_trait]
impl NetTransport for Scripted {
    fn follows_redirects(&self) -> bool {
        self.follows
    }

    async fn send(
        &self,
        request: http::Request<Bytes>,
        _max_body_octets: usize,
    ) -> Result<Sent, NetError> {
        let (mut parts, body) = request.into_parts();
        let answer = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .expect("the script answers every request it is asked for");
        self.received.lock().unwrap().push((
            parts.method.clone(),
            parts.uri.clone(),
            parts.headers.clone(),
            body.clone(),
        ));
        let (status, location, reached) = match answer {
            Answer::Fail(message) => return Err(NetError::Transport(message.to_owned())),
            Answer::Redirect(status, location) => (status, Some(location), None),
            Answer::Ok(reached) => (StatusCode::OK, None, reached),
        };
        if let Some(location) = location {
            parts.headers.insert(
                http::header::LOCATION,
                location
                    .parse::<HeaderValue>()
                    .expect("a URL is a header value"),
            );
        }
        parts
            .headers
            .insert("set-cookie", "session=1".parse().unwrap());
        let mut response = http::Response::new(body);
        *response.status_mut() = status;
        *response.headers_mut() = parts.headers;
        Ok(Sent {
            response,
            reached: reached.map(|url| url.parse().expect("a URL")),
        })
    }
}

/// The workload egress for `caller` on `platform`, with `destination` performing its `#net`
/// requests. It dispatches nowhere: every request here is a `#net` one.
fn workload(
    caller: WorkloadCaller,
    platform: NetPlatform,
    destination: Arc<Scripted>,
) -> WorkloadEgress {
    WorkloadEgress {
        egress: Arc::new(Recording),
        caller,
        platform,
        net: destination,
        mount: None,
    }
}

struct Recording;

#[async_trait]
impl NoduleEgress for Recording {
    async fn call(
        &self,
        _caller: &WorkloadCaller,
        _method: &Method,
        path: &str,
        _headers: &HeaderMap,
        _body: XrpcBody,
    ) -> (StatusCode, XrpcBody) {
        panic!("`{path}` reached dispatch from a `#net` test")
    }
}

/// A `POST` of a JSON body to `url`, as a guest sends one: bearing its routine's capability (the
/// node's, which names who is asking), and an `authorization` of its own for the destination.
fn post(capability: CapId, url: &'static str) -> http::Request<Bytes> {
    let capability = serde_json::to_value(capability).expect("a capability id serializes");
    http::Request::post(url)
        .header(
            NODULE_CAPABILITY_HEADER,
            capability
                .as_str()
                .expect("a capability id is text")
                .parse::<HeaderValue>()
                .expect("a capability id is a header value"),
        )
        .header(http::header::AUTHORIZATION, "Bearer destination-token")
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Bytes::from_static(b"{\"page\":2}"))
        .unwrap()
}

/// A refusal as a guest's typed client reads it: its status and its `error`.
fn refused(response: &http::Response<Bytes>) -> (StatusCode, String) {
    let body: serde_json::Value =
        serde_json::from_slice(response.body()).expect("a refusal is JSON");
    (
        response.status(),
        body["error"].as_str().unwrap().to_owned(),
    )
}

const THINGS: &str = "https://api.example.org/v1/things";

/// A browser-workable permbind's request is followed through its redirects by the host, as a
/// browser follows them: a `307` answering a `POST` keeps its verb, body and body headers, a `302`
/// makes it a `GET` without them, and once it is a `GET` it stays one. The guest never sees a
/// `3xx` or a `Set-Cookie`. What goes to the destination never carries the routine's capability:
/// it is the node's.
#[tokio::test]
async fn a_browser_profile_redirect_becomes_the_request_a_browser_would_send_next() {
    let (caller, capability) = routine_taking(vec![net("api.example.org", None, true, true)]);
    let destination = Scripted::answering(vec![
        Answer::Redirect(StatusCode::TEMPORARY_REDIRECT, "/v2/things"),
        Answer::Redirect(StatusCode::FOUND, "/v3/things/3"),
        Answer::Redirect(StatusCode::TEMPORARY_REDIRECT, "/v4/things"),
        Answer::Ok(None),
    ]);
    let response = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get(http::header::SET_COOKIE).is_none());

    let received = destination.received();
    assert_eq!(received.len(), 4);
    for (_, uri, headers, _) in &received {
        assert!(
            headers.get(NODULE_CAPABILITY_HEADER).is_none(),
            "the routine's capability reached {uri}"
        );
        assert_eq!(
            headers.get(http::header::AUTHORIZATION).unwrap(),
            "Bearer destination-token",
            "the same origin keeps its authorization"
        );
    }
    let body = b"{\"page\":2}";
    for (at, method, uri, body) in [
        (0, Method::POST, THINGS, Some(body)),
        (
            1,
            Method::POST,
            "https://api.example.org/v2/things",
            Some(body),
        ),
        (2, Method::GET, "https://api.example.org/v3/things/3", None),
        (3, Method::GET, "https://api.example.org/v4/things", None),
    ] {
        assert_eq!(received[at].0, method, "hop {at}");
        assert_eq!(
            received[at].1,
            uri.parse::<http::Uri>().unwrap(),
            "hop {at}"
        );
        match body {
            Some(body) => {
                assert_eq!(received[at].3, Bytes::from_static(body), "hop {at}");
                assert_eq!(
                    received[at].2.get(http::header::CONTENT_TYPE).unwrap(),
                    "application/json",
                    "hop {at}"
                );
            }
            None => {
                assert!(received[at].3.is_empty(), "hop {at}");
                assert!(
                    received[at].2.get(http::header::CONTENT_TYPE).is_none(),
                    "hop {at}"
                );
            }
        }
    }
}

/// Every hop is authorized before it is made, as the first request was: one to a host the routine
/// declared but holds no grant for is the cartridge's `MissingAuthority`, one to a host it did not
/// declare and one back to plain HTTP are `Denied`, and none of them is sent. A hop to a second
/// granted host goes out, without the first origin's `authorization`.
#[tokio::test]
async fn a_redirect_is_authorized_before_it_is_made() {
    let nets = vec![
        net("api.example.org", None, true, true),
        net("cdn.example.org", None, true, true),
        net("other.example.org", None, true, false),
    ];
    for (target, error) in [
        ("https://other.example.org/x", "MissingAuthority"),
        ("https://undeclared.example.org/x", "Denied"),
        ("http://api.example.org/x", "Denied"),
    ] {
        let (caller, capability) = routine_taking(nets.clone());
        let destination = Scripted::answering(vec![Answer::Redirect(StatusCode::FOUND, target)]);
        let response = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
            .send(post(capability, THINGS))
            .await
            .unwrap();
        assert_eq!(
            refused(&response),
            (StatusCode::FORBIDDEN, error.to_owned()),
            "{target}"
        );
        assert_eq!(destination.received().len(), 1, "{target} was sent for");
    }

    let (caller, capability) = routine_taking(nets);
    let destination = Scripted::answering(vec![
        Answer::Redirect(StatusCode::FOUND, "https://cdn.example.org/x"),
        Answer::Ok(None),
    ]);
    let response = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let received = destination.received();
    assert_eq!(received.len(), 2);
    assert_eq!(
        received[0].2.get(http::header::AUTHORIZATION).unwrap(),
        "Bearer destination-token"
    );
    assert!(received[1].2.get(http::header::AUTHORIZATION).is_none());
}

/// A redirect chain is bounded as a browser's is: the request fails once it has followed
/// `MAX_REDIRECTS` hops, and each hop was still authorized on its own.
#[tokio::test]
async fn a_redirect_chain_is_bounded() {
    let hop = || Answer::Redirect(StatusCode::FOUND, "/next");
    let (caller, capability) = routine_taking(vec![net("api.example.org", None, true, true)]);
    let destination = Scripted::answering(
        std::iter::repeat_with(hop)
            .take(big_nodule_exec::egress::MAX_REDIRECTS + 1)
            .collect(),
    );
    let error = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap_err();
    assert!(error.contains("redirects"), "{error}");
    assert_eq!(
        destination.received().len(),
        big_nodule_exec::egress::MAX_REDIRECTS + 1
    );

    let (who, capability) = routine_taking(vec![net("api.example.org", None, true, true)]);
    let mut script: Vec<Answer> = std::iter::repeat_with(hop)
        .take(big_nodule_exec::egress::MAX_REDIRECTS)
        .collect();
    script.push(Answer::Ok(None));
    let destination = Scripted::answering(script);
    let response = workload(who, NetPlatform::Browser, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

/// A native-profile permbind's request is whatever the permbind allows, answered as it came: the
/// guest follows a redirect itself and sees every header.
#[tokio::test]
async fn a_native_profile_request_is_answered_as_it_came() {
    let (caller, capability) = routine_taking(vec![net("api.example.org", None, false, true)]);
    let destination = Scripted::answering(vec![Answer::Redirect(
        StatusCode::FOUND,
        "http://api.example.org/v2",
    )]);
    let response = workload(caller, NetPlatform::Native, Arc::clone(&destination))
        .send(post(capability, "http://api.example.org/v1/things"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FOUND);
    assert_eq!(
        response.headers().get(http::header::LOCATION).unwrap(),
        "http://api.example.org/v2"
    );
    assert_eq!(response.headers().get("set-cookie").unwrap(), "session=1");
    assert_eq!(destination.received().len(), 1);
}

/// A client that follows redirects itself, as a browser's `fetch` does, shows no hop to authorize.
/// The URL the answer came from is put through the same authorization instead, under the verb that
/// went out or under `GET` (what a `301`, `302` or `303` answering a `POST` becomes), and the guest
/// is denied the answer when neither is allowed. Such a client cannot perform a native-profile
/// request at all, which promises the guest the redirect itself.
#[tokio::test]
async fn a_client_that_follows_redirects_itself_has_where_the_answer_came_from_authorized() {
    let nets = vec![
        net("api.example.org", Some(&["POST"]), true, true),
        net("cdn.example.org", Some(&["GET"]), true, true),
        net("other.example.org", None, true, false),
    ];
    // The browser's last hop was a `GET` the `cdn` permbind allows, though it went out a `POST`.
    for (reached, error) in [
        ("https://cdn.example.org/final", None),
        ("https://api.example.org/final", None),
        ("https://other.example.org/final", Some("MissingAuthority")),
        ("https://undeclared.example.org/final", Some("Denied")),
        ("http://cdn.example.org/final", Some("Denied")),
    ] {
        let (caller, capability) = routine_taking(nets.clone());
        let destination = Scripted::following(vec![Answer::Ok(Some(reached))]);
        let response = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
            .send(post(capability, THINGS))
            .await
            .unwrap();
        assert!(response.headers().get(http::header::SET_COOKIE).is_none());
        match error {
            None => assert_eq!(response.status(), StatusCode::OK, "{reached}"),
            Some(error) => assert_eq!(
                refused(&response),
                (StatusCode::FORBIDDEN, error.to_owned()),
                "{reached}"
            ),
        }
    }

    let (caller, capability) = routine_taking(vec![net("api.example.org", None, false, true)]);
    let destination = Scripted::following(vec![Answer::Ok(None)]);
    let error = workload(caller, NetPlatform::Native, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap_err();
    assert!(error.contains("follows a redirect"), "{error}");
    assert!(destination.received().is_empty());
}

/// A failure of the client's own is the guest's transport error, on any hop.
#[tokio::test]
async fn a_transport_failure_is_the_guests_error() {
    let (caller, capability) = routine_taking(vec![net("api.example.org", None, true, true)]);
    let destination = Scripted::answering(vec![
        Answer::Redirect(StatusCode::FOUND, "/v2"),
        Answer::Fail("the connection was reset"),
    ]);
    let error = workload(caller, NetPlatform::Browser, Arc::clone(&destination))
        .send(post(capability, THINGS))
        .await
        .unwrap_err();
    assert_eq!(error, "the connection was reset");
}
