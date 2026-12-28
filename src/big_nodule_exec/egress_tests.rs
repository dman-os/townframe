use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use big_cabinet_core::drawer::DrawerId;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::example_cartridge;
use big_nodule_core::protocol::NodulesError;

use super::*;
use crate::authority::AuthorityHost;
use crate::authority::NetUse;
use crate::authority::RoutineUses;

/// An authority host with nothing to say: no request is pending and no drawer is reported.
struct Silent;

#[async_trait::async_trait]
impl AuthorityHost for Silent {
    fn pending_request(&self, _: &CartridgeId, _: &str) -> Option<String> {
        None
    }

    async fn drawer_created(
        &self,
        _: &RequestContext,
        _: &CartridgeId,
        _: DrawerId,
    ) -> Result<bool, NodulesError> {
        Ok(false)
    }
}

/// One `#net` permbind a routine takes, granted or not.
fn net(host: &str, browser: bool, granted: bool) -> NetUse {
    let permbind = PermbindNet {
        host: host.to_owned(),
        port: None,
        methods: None,
        browser,
        description: "a host".to_owned(),
        extra: Default::default(),
    };
    let target = permbind.target().expect("a host a permbind may name");
    NetUse {
        binding: "api".to_owned(),
        permbind,
        target,
        granted,
    }
}

/// A caller whose one routine takes `nets`, and the headers naming its dispatch handle.
fn caller(nets: Vec<NetUse>) -> (WorkloadCaller, HeaderMap) {
    let capability = CapId::new_random();
    let lookup = MissingAuthorityLookup::new(
        example_cartridge!("photos")
            .parse()
            .expect("an example cartridge id"),
        Arc::new(Silent),
    );
    lookup.set(HashMap::from([(
        capability,
        RoutineUses {
            ungranted: BTreeMap::new(),
            nets,
        },
    )]));
    let id = serde_json::to_value(capability).expect("a capability id serializes");
    let mut headers = HeaderMap::new();
    headers.insert(
        NODULE_CAPABILITY_HEADER,
        id.as_str()
            .expect("a capability id is text")
            .parse()
            .expect("a capability id is a header value"),
    );
    (
        WorkloadCaller {
            signer: CapId::new_random(),
            missing_authority: Some(lookup),
        },
        headers,
    )
}

/// [`authorize_net`] with the refusal's body decoded, which is what a guest's typed client
/// reads.
fn authorize(
    caller: &WorkloadCaller,
    platform: NetPlatform,
    method: &Method,
    url: &str,
    headers: &HeaderMap,
) -> Result<NetProfile, (StatusCode, Value)> {
    authorize_net(
        Some(caller),
        platform,
        method,
        &url.parse().expect("a URL"),
        headers,
    )
    .map_err(|(status, body)| {
        let XrpcBody::Json(body) = body else {
            panic!("a refusal is JSON")
        };
        (
            status,
            serde_json::from_slice(&body).expect("a refusal is a JSON object"),
        )
    })
}

/// A browser-workable permbind is held to what a browser's `fetch` can send: HTTPS, a verb a
/// browser allows, and no header the user agent keeps for itself. On the web such a header is
/// dropped without a word, so the node refuses rather than sending something else.
#[test]
fn a_browser_cannot_send_plain_http_a_forbidden_verb_or_a_forbidden_header() {
    let uri = |url: &str| url.parse::<Uri>().expect("a URL");
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Bearer token".parse().unwrap());
    headers.insert("content-type", "application/json".parse().unwrap());
    headers.insert("x-trace", "abc".parse().unwrap());
    assert_eq!(
        browser_cannot_send(&Method::POST, &uri("https://api.example.org/v1"), &headers),
        None
    );
    for url in [
        "http://api.example.org/v1",
        "ftp://api.example.org/v1",
        // A URL's credentials, which `fetch` refuses to make a request of at all.
        "https://user:secret@api.example.org/v1",
    ] {
        assert!(
            browser_cannot_send(&Method::GET, &uri(url), &HeaderMap::new()).is_some(),
            "{url}"
        );
    }
    for method in [
        Method::CONNECT,
        Method::TRACE,
        Method::from_bytes(b"TRACK").unwrap(),
    ] {
        assert!(
            browser_cannot_send(&method, &uri("https://api.example.org/"), &HeaderMap::new())
                .is_some(),
            "{method}"
        );
    }
    for name in [
        "Cookie",
        "Host",
        "Content-Length",
        "Referer",
        "Origin",
        "Sec-Fetch-Mode",
        "Proxy-Authorization",
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(name, "value".parse().unwrap());
        assert!(
            browser_cannot_send(&Method::GET, &uri("https://api.example.org/"), &headers).is_some(),
            "{name}"
        );
    }
    // A method override is refused only when it names a verb a browser never sends.
    let mut headers = HeaderMap::new();
    headers.insert("x-http-method-override", "PUT".parse().unwrap());
    assert_eq!(
        browser_cannot_send(&Method::POST, &uri("https://api.example.org/"), &headers),
        None
    );
    headers.insert("x-http-method-override", "PUT, TRACE".parse().unwrap());
    assert!(
        browser_cannot_send(&Method::POST, &uri("https://api.example.org/"), &headers).is_some()
    );
}

/// The profile comes from the permbind that allows the request: a browser-workable one is held
/// to the browser's rules on every platform, a native one is whatever the permbind allows and
/// is refused on a node whose only client is the page's `fetch`.
#[test]
fn the_profile_comes_from_the_permbind_and_a_browser_node_refuses_a_native_one() {
    let (browser_caller, headers) = caller(vec![net("api.example.org", true, true)]);
    assert_eq!(
        authorize(
            &browser_caller,
            NetPlatform::Native,
            &Method::GET,
            "https://api.example.org/v1",
            &headers
        ),
        Ok(NetProfile::Browser)
    );
    assert_eq!(
        authorize(
            &browser_caller,
            NetPlatform::Browser,
            &Method::GET,
            "https://api.example.org/v1",
            &headers
        ),
        Ok(NetProfile::Browser)
    );
    // Plain HTTP is what a browser-workable permbind does not reach, on either platform.
    for platform in [NetPlatform::Native, NetPlatform::Browser] {
        let (status, body) = authorize(
            &browser_caller,
            platform,
            &Method::GET,
            "http://api.example.org/v1",
            &headers,
        )
        .unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "Denied");
        assert!(
            body["message"].as_str().unwrap().contains("HTTPS"),
            "{body}"
        );
    }

    let (native_caller, headers) = caller(vec![net("api.example.org", false, true)]);
    assert_eq!(
        authorize(
            &native_caller,
            NetPlatform::Native,
            &Method::GET,
            "http://api.example.org/v1",
            &headers
        ),
        Ok(NetProfile::Native)
    );
    let (status, body) = authorize(
        &native_caller,
        NetPlatform::Browser,
        &Method::GET,
        "https://api.example.org/v1",
        &headers,
    )
    .unwrap_err();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "Denied");
    assert!(
        body["message"].as_str().unwrap().contains("browser: false"),
        "{body}"
    );

    // A routine that takes both for the same host is allowed by the native one on a node that
    // can perform it, and by the browser-workable one on a node that cannot: there a native
    // permbind is not a way out at all, so what it declares for the browser still counts.
    let (both, headers) = caller(vec![
        net("api.example.org", true, true),
        net("api.example.org", false, true),
    ]);
    assert_eq!(
        authorize(
            &both,
            NetPlatform::Native,
            &Method::GET,
            "http://api.example.org/v1",
            &headers
        ),
        Ok(NetProfile::Native)
    );
    assert_eq!(
        authorize(
            &both,
            NetPlatform::Browser,
            &Method::GET,
            "https://api.example.org/v1",
            &headers
        ),
        Ok(NetProfile::Browser)
    );
    let (both, headers) = caller(vec![
        net("api.example.org", true, false),
        net("api.example.org", false, true),
    ]);
    let (status, body) = authorize(
        &both,
        NetPlatform::Browser,
        &Method::GET,
        "https://api.example.org/v1",
        &headers,
    )
    .unwrap_err();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "MissingAuthority");

    // A permbind nobody granted is the cartridge's `MissingAuthority` whatever its profile —
    // unless the node could not perform the grant it waits for, in which case it is told so
    // rather than left waiting.
    let (ungranted, headers) = caller(vec![net("api.example.org", true, false)]);
    let (status, body) = authorize(
        &ungranted,
        NetPlatform::Native,
        &Method::GET,
        "https://api.example.org/v1",
        &headers,
    )
    .unwrap_err();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "MissingAuthority");
    let (ungranted, headers) = caller(vec![net("api.example.org", false, false)]);
    let (status, body) = authorize(
        &ungranted,
        NetPlatform::Browser,
        &Method::GET,
        "https://api.example.org/v1",
        &headers,
    )
    .unwrap_err();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "Denied");
    assert!(
        body["message"].as_str().unwrap().contains("browser: false"),
        "{body}"
    );
}

/// A redirect a browser follows becomes the request a browser would send next: a `301` or
/// `302` answering a `POST` and a `303` answering anything but a `GET` or a `HEAD` are a `GET`
/// without the body or its headers, a `307` keeps both, and a hop to another origin loses its
/// `Authorization`.
#[test]
fn a_redirect_becomes_the_request_a_browser_would_send_next() {
    let uri = "https://api.example.org/v1/things?page=2"
        .parse::<Uri>()
        .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Bearer token".parse().unwrap());
    headers.insert("content-type", "application/json".parse().unwrap());
    headers.insert("x-trace", "abc".parse().unwrap());
    let location = |value: &str| Some(HeaderValue::from_str(value).unwrap());

    let hop = redirect_hop(
        &Method::POST,
        &uri,
        &headers,
        StatusCode::MOVED_PERMANENTLY,
        location("/v2/things").as_ref(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(hop.method, Method::GET);
    assert!(!hop.keeps_body);
    assert_eq!(
        hop.uri,
        "https://api.example.org/v2/things".parse::<Uri>().unwrap()
    );
    assert_eq!(hop.headers.get("authorization").unwrap(), "Bearer token");
    assert_eq!(hop.headers.get("x-trace").unwrap(), "abc");
    assert!(hop.headers.get("content-type").is_none());

    let hop = redirect_hop(
        &Method::PUT,
        &uri,
        &headers,
        StatusCode::SEE_OTHER,
        location("https://api.example.org/v1/things/2").as_ref(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(hop.method, Method::GET);
    assert!(!hop.keeps_body);

    let hop = redirect_hop(
        &Method::POST,
        &uri,
        &headers,
        StatusCode::TEMPORARY_REDIRECT,
        location("../v2/things").as_ref(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(hop.method, Method::POST);
    assert!(hop.keeps_body);
    assert_eq!(
        hop.uri,
        "https://api.example.org/v2/things".parse::<Uri>().unwrap()
    );
    assert_eq!(hop.headers.get("content-type").unwrap(), "application/json");

    // Another origin, by host or by port, is the moment `Authorization` goes.
    for target in [
        "https://uploads.example.net/x",
        "https://api.example.org:8443/x",
        "http://api.example.org/x",
    ] {
        let hop = redirect_hop(
            &Method::GET,
            &uri,
            &headers,
            StatusCode::FOUND,
            location(target).as_ref(),
        )
        .unwrap()
        .unwrap();
        assert!(hop.headers.get("authorization").is_none(), "{target}");
        assert_eq!(hop.headers.get("x-trace").unwrap(), "abc", "{target}");
    }

    // An answer that is not a redirect to follow is the answer itself.
    assert_eq!(
        redirect_hop(
            &Method::GET,
            &uri,
            &headers,
            StatusCode::OK,
            location("/x").as_ref()
        )
        .unwrap(),
        None
    );
    assert_eq!(
        redirect_hop(&Method::GET, &uri, &headers, StatusCode::FOUND, None).unwrap(),
        None
    );
}

/// A guest sees of a response what a page's `fetch` would hand it: never `Set-Cookie`.
#[test]
fn a_browser_profile_response_hides_what_a_browser_hides() {
    let mut headers = HeaderMap::new();
    headers.insert("set-cookie", "session=1".parse().unwrap());
    headers.append("set-cookie2", "session=2".parse().unwrap());
    headers.insert("content-type", "text/plain".parse().unwrap());
    hide_browser_response_headers(&mut headers);
    assert!(headers.get("set-cookie").is_none());
    assert!(headers.get("set-cookie2").is_none());
    assert_eq!(headers.get("content-type").unwrap(), "text/plain");
}
