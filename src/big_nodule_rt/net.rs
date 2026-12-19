//! The HTTP client that performs the requests [`big_nodule_exec::egress::authorize_net`] allowed, and
//! the second layer of the `#net` gate: every address a request actually dials is checked.
//!
//! `authorize_net` sees only the name in the URL, and a name a guest controls can resolve
//! anywhere: to `127.0.0.1`, to the cloud metadata address, or to a printer on the LAN. So the
//! client's connector resolves the name itself and hands the HTTP client only the addresses the
//! [`AddressPolicy`] permits. Those are the very addresses it then dials, so there is no second
//! resolution for a rebinding DNS server to answer differently. A runtime's own outgoing
//! handler cannot do this (wash's has no hook between resolving and dialing for `wasi:http`),
//! which is why the check lives here, in the one egress every backend shares, rather than in a
//! backend.
//!
//! The policy is the one wash ships (`deny_special`) with private ranges refused as well:
//! RFC 1918, unique-local and CGNAT, on top of loopback, link-local, the metadata address,
//! unspecified, multicast, broadcast, reserved and documentation ranges, in every spelling
//! (IPv4-mapped IPv6 included). On an end-user device the LAN is as sensitive as localhost. It is
//! reimplemented here because this crate must not depend on wash.
//!
//! The machine's own loopback is the one thing outside that policy a guest can be given, and
//! only by name: `NetTarget::HOST_LOOPBACK` resolves to `127.0.0.1` when the node's switch is
//! on, and a guest's own `127.0.0.1` or `localhost` never does.
//!
//! What crosses the runtime seam is a buffered `http::Request<Bytes>`, so a guest's per-request
//! `wasi:http` timeouts do not reach this client: the head of the response (connect plus first
//! byte) is bounded by `HEAD_TIMEOUT`, which is what wash's two default timeouts add up to,
//! and the body read by `BODY_TIMEOUT` and the executor's body cap. In a browser (`wasm32`),
//! `#net` egress is refused outright.

#[cfg(not(target_arch = "wasm32"))]
use big_cartridges_core::config::NetTarget;
use bytes::Bytes;
#[cfg(not(target_arch = "wasm32"))]
use http_body_util::BodyExt;
#[cfg(not(target_arch = "wasm32"))]
use http_body_util::Full;
#[cfg(not(target_arch = "wasm32"))]
use http_body_util::Limited;
#[cfg(not(target_arch = "wasm32"))]
use hyper_rustls::HttpsConnector;
#[cfg(not(target_arch = "wasm32"))]
use hyper_rustls::HttpsConnectorBuilder;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::client::legacy::Client;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::client::legacy::connect::HttpConnector;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::client::legacy::connect::dns::Name;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::rt::TokioExecutor;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::rt::TokioTimer;
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::io;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
#[cfg(not(target_arch = "wasm32"))]
use std::net::SocketAddr;
#[cfg(not(target_arch = "wasm32"))]
use std::pin::Pin;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::task::Context;
#[cfg(not(target_arch = "wasm32"))]
use std::task::Poll;
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

/// The connect and the response head together: the 600 s wash gives each when a request sets
/// none.
#[cfg(not(target_arch = "wasm32"))]
const HEAD_TIMEOUT: Duration = Duration::from_secs(1200);

/// Reading the response body once its head arrived.
#[cfg(not(target_arch = "wasm32"))]
const BODY_TIMEOUT: Duration = Duration::from_secs(600);

/// How long an idle keep-alive connection is kept, as in wash's pools.
#[cfg(not(target_arch = "wasm32"))]
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// The cloud instance-metadata address over IPv6, which sits inside the unique-local range and is
/// denied on its own account.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
const METADATA_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254);

/// Which addresses a guest's request may dial: the public internet and nothing else.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
#[derive(Debug, Clone, Copy)]
struct AddressPolicy;

#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
impl AddressPolicy {
    /// Whether `addr` may be dialed. Judged in canonical form, so an IPv4-mapped IPv6 address
    /// is the IPv4 address it is.
    fn permits(self, addr: IpAddr) -> bool {
        let addr = addr.to_canonical();
        !Self::is_special(addr) && !Self::is_private(addr)
    }

    /// The machine itself, its link, its metadata service, and what is not unicast.
    fn is_special(addr: IpAddr) -> bool {
        if addr == IpAddr::V6(METADATA_V6) {
            return true;
        }
        match addr {
            IpAddr::V4(v4) => {
                v4.is_loopback()
                    || v4.is_link_local()
                    || v4.is_unspecified()
                    || v4.is_multicast()
                    || v4.is_broadcast()
                    || Self::is_v4_documentation(v4)
                    // 240.0.0.0/4
                    || v4.octets()[0] >= 240
            }
            IpAddr::V6(v6) => {
                v6.is_loopback()
                    || v6.is_unspecified()
                    || v6.is_multicast()
                    // fe80::/10 link-local
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
                    // 2001:db8::/32 documentation
                    || (v6.segments()[0] == 0x2001 && v6.segments()[1] == 0x0db8)
            }
        }
    }

    /// 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24.
    fn is_v4_documentation(v4: Ipv4Addr) -> bool {
        let octets = v4.octets();
        matches!(
            (octets[0], octets[1], octets[2]),
            (192, 0, 2) | (198, 51, 100) | (203, 0, 113)
        )
    }

    /// RFC 1918, CGNAT (100.64.0.0/10) and unique-local (fc00::/7).
    fn is_private(addr: IpAddr) -> bool {
        match addr {
            IpAddr::V4(v4) => {
                v4.is_private() || (v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1]))
            }
            IpAddr::V6(v6) => (v6.segments()[0] & 0xfe00) == 0xfc00,
        }
    }
}

/// The destination a request named resolved only to addresses the policy refuses, or is one.
#[derive(Debug, Clone)]
pub(crate) struct Refused {
    host: String,
    addresses: Vec<IpAddr>,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.addresses.is_empty() {
            write!(f, "the network policy refuses `{}`", self.host)
        } else {
            write!(
                f,
                "the network policy refuses `{}`, which is or resolves only to {:?}",
                self.host, self.addresses
            )
        }
    }
}

impl std::error::Error for Refused {}

/// Why a send did not produce a response.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NetError {
    /// A destination the address policy refuses, which the caller answers as it answers
    /// `authorize_net`'s refusals.
    #[error(transparent)]
    Refused(#[from] Refused),
    /// Anything else: the guest's transport error.
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    #[error("{0}")]
    Transport(String),
}

/// Resolves a name for the HTTP client's connector and keeps only the addresses the policy
/// permits. A name with none left is [`Refused`].
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
struct CheckedResolver {
    policy: AddressPolicy,
    /// Whether [`NetTarget::HOST_LOOPBACK`] resolves to the machine's loopback.
    host_loopback: bool,
}

#[cfg(not(target_arch = "wasm32"))]
impl tower::Service<Name> for CheckedResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let policy = self.policy;
        let host_loopback = self.host_loopback;
        Box::pin(async move {
            // The sentinel never reaches DNS. It is the machine's loopback when the node says so,
            // the one range the policy would refuse, and refused like any other when it does not.
            // `authorize_net` has already required the cartridge's grant for the port.
            if name.as_str() == NetTarget::HOST_LOOPBACK {
                return if host_loopback {
                    Ok(vec![SocketAddr::from(([127, 0, 0, 1], 0))].into_iter())
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        Refused {
                            host: name.as_str().to_owned(),
                            addresses: Vec::new(),
                        },
                    ))
                };
            }
            // The connector replaces the port of every address it is handed.
            let resolved: Vec<SocketAddr> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            if resolved.is_empty() {
                return Err(io::ErrorKind::AddrNotAvailable.into());
            }
            let permitted: Vec<SocketAddr> = resolved
                .iter()
                .copied()
                .filter(|address| policy.permits(address.ip()))
                .collect();
            if permitted.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    Refused {
                        host: name.as_str().to_owned(),
                        addresses: resolved.iter().map(SocketAddr::ip).collect(),
                    },
                ));
            }
            Ok(permitted.into_iter())
        })
    }
}

/// One workload's HTTP client, with a connection pool of its own: connection-scoped server state
/// (cookies tied to a connection, rate-limit attribution) never crosses from one nodule to
/// another. The pool lives as long as the workload's egress, so there is nothing to forget when
/// the workload stops.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct NetClient {
    policy: AddressPolicy,
    client: Client<HttpsConnector<HttpConnector<CheckedResolver>>, Full<Bytes>>,
}

#[cfg(not(target_arch = "wasm32"))]
impl NetClient {
    /// `host_loopback` is the node's switch for [`NetTarget::HOST_LOOPBACK`].
    pub(crate) fn new(host_loopback: bool) -> Self {
        let policy = AddressPolicy;
        let mut http = HttpConnector::new_with_resolver(CheckedResolver {
            policy,
            host_loopback,
        });
        // The HTTPS connector wraps this one and sees https URIs.
        http.enforce_http(false);
        http.set_nodelay(true);
        // The provider is named, not discovered: other crates in the process enable rustls's `ring`
        // as well, and with two providers compiled in rustls refuses to pick a default.
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports the default protocol versions")
        .with_root_certificates(rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.into(),
        })
        .with_no_client_auth();
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
        Self {
            policy,
            client: Client::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .pool_idle_timeout(POOL_IDLE_TIMEOUT)
                .build(connector),
        }
    }

    /// Sends `request`, which `authorize_net` allowed, and reads the response whole, at most
    /// `max_body_octets` of body.
    pub(crate) async fn send(
        &self,
        request: http::Request<Bytes>,
        max_body_octets: usize,
    ) -> Result<http::Response<Bytes>, NetError> {
        // An IP literal is not resolved, so the connector never asks the resolver about it.
        if let Some(host) = request.uri().host() {
            let literal = host.trim_start_matches('[').trim_end_matches(']');
            if let Ok(address) = literal.parse::<IpAddr>()
                && !self.policy.permits(address)
            {
                return Err(Refused {
                    host: host.to_owned(),
                    addresses: vec![address],
                }
                .into());
            }
        }
        let (parts, body) = request.into_parts();
        let sent = tokio::time::timeout(
            HEAD_TIMEOUT,
            self.client
                .request(http::Request::from_parts(parts, Full::new(body))),
        )
        .await;
        let response = match sent {
            Err(_elapsed) => return Err(NetError::Transport("the request timed out".to_owned())),
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                return Err(match refusal(&error) {
                    Some(refused) => refused.into(),
                    None => NetError::Transport(transport_message(&error)),
                });
            }
        };
        let (parts, body) = response.into_parts();
        let body =
            tokio::time::timeout(BODY_TIMEOUT, Limited::new(body, max_body_octets).collect())
                .await
                .map_err(|_elapsed| NetError::Transport("the response body timed out".to_owned()))?
                .map_err(|error| NetError::Transport(format!("the response body failed: {error}")))?
                .to_bytes();
        Ok(http::Response::from_parts(parts, body))
    }
}

/// A browser node performs no `#net` egress: every destination is refused as policy.
#[cfg(target_arch = "wasm32")]
pub(crate) struct NetClient;

#[cfg(target_arch = "wasm32")]
impl NetClient {
    pub(crate) fn new(_host_loopback: bool) -> Self {
        Self
    }

    pub(crate) async fn send(
        &self,
        request: http::Request<Bytes>,
        _max_body_octets: usize,
    ) -> Result<http::Response<Bytes>, NetError> {
        Err(Refused {
            host: request.uri().host().unwrap_or("<unknown>").to_owned(),
            addresses: Vec::new(),
        }
        .into())
    }
}

/// The [`Refused`] a failed send carries, whichever layer of the client wrapped it.
#[cfg(not(target_arch = "wasm32"))]
fn refusal(error: &(dyn std::error::Error + 'static)) -> Option<Refused> {
    let mut current = Some(error);
    while let Some(error) = current {
        let inner = error.downcast_ref::<Refused>().or_else(|| {
            error
                .downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
                .and_then(|inner| inner.downcast_ref::<Refused>())
        });
        if let Some(refused) = inner {
            return Some(refused.clone());
        }
        current = error.source();
    }
    None
}

/// The error and its causes, which is where hyper keeps the useful part.
#[cfg(not(target_arch = "wasm32"))]
fn transport_message(error: &(dyn std::error::Error + 'static)) -> String {
    let mut message = error.to_string();
    let mut current = error.source();
    while let Some(source) = current {
        message.push_str(": ");
        message.push_str(&source.to_string());
        current = source.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(target_arch = "wasm32"))]
    fn request(url: &str) -> http::Request<Bytes> {
        http::Request::get(url).body(Bytes::new()).unwrap()
    }

    /// A destination is refused before anything is dialed, whether the URL names an address or a
    /// name that resolves to one (here `localhost`, with a listener on it that must never see a
    /// connection): the machine, its link and metadata, and every private range.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn a_destination_in_a_refused_range_is_never_dialed() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let client = NetClient::new(false);
        for url in [
            format!("http://localhost:{port}/"),
            format!("http://127.0.0.1:{port}/"),
            format!("http://[::1]:{port}/"),
            format!("http://[::ffff:127.0.0.1]:{port}/"),
            "http://169.254.169.254/latest/meta-data".to_owned(),
            "http://[fd00:ec2::254]/".to_owned(),
            "http://0.0.0.0:80/".to_owned(),
            "http://224.0.0.1/".to_owned(),
            "http://192.0.2.1/".to_owned(),
            // The private ranges, which wash's default policy allows.
            "http://10.0.0.5/".to_owned(),
            "http://172.16.0.1/".to_owned(),
            "http://192.168.1.1:8080/".to_owned(),
            "http://100.64.0.1/".to_owned(),
            "https://[fd12:3456::1]/".to_owned(),
        ] {
            match client.send(request(&url), 1024).await {
                Err(NetError::Refused(_)) => {}
                other => panic!("{url} was not refused: {other:?}"),
            }
        }
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "a refused destination was dialed"
        );
    }

    /// Public addresses pass the policy: only what the policy names is refused.
    #[test]
    fn a_public_address_is_permitted() {
        for address in ["93.184.216.34", "8.8.8.8", "2606:2800:220:1::1"] {
            assert!(AddressPolicy.permits(address.parse().unwrap()), "{address}");
        }
    }

    /// Every range the policy names is refused, in each spelling: the ranges wash's own policy
    /// tests pin, plus the private ones this one adds.
    #[test]
    fn every_special_and_private_range_is_refused() {
        for address in [
            "127.0.0.1",
            "127.255.255.254",
            "0.0.0.0",
            "169.254.169.254",
            "169.254.1.1",
            "224.0.0.1",
            "255.255.255.255",
            "240.0.0.1",
            "192.0.2.10",
            "198.51.100.1",
            "203.0.113.9",
            "10.1.2.3",
            "172.31.255.255",
            "192.168.0.1",
            "100.64.0.1",
            "100.127.255.254",
            "::1",
            "::",
            "ff02::1",
            "fe80::1",
            "2001:db8::1",
            "fd00:ec2::254",
            "fc00::1",
            "fdff::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
        ] {
            assert!(
                !AddressPolicy.permits(address.parse().unwrap()),
                "{address}"
            );
        }
        // The edges just outside the CGNAT and 172.16/12 ranges are public.
        for address in ["100.63.255.255", "100.128.0.1", "172.15.0.1", "172.32.0.1"] {
            assert!(AddressPolicy.permits(address.parse().unwrap()), "{address}");
        }
    }

    /// The host-loopback sentinel resolves to the machine only when the node's switch is on, and
    /// is refused like any other loopback otherwise; neither ever reaches DNS.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn the_host_loopback_sentinel_needs_the_nodes_switch() {
        use std::str::FromStr as _;
        use tower::Service as _;
        let name = || Name::from_str(NetTarget::HOST_LOOPBACK).unwrap();
        let mut on = CheckedResolver {
            policy: AddressPolicy,
            host_loopback: true,
        };
        let mut addresses = on.call(name()).await.unwrap();
        assert_eq!(addresses.next().unwrap().ip(), IpAddr::from([127, 0, 0, 1]));
        let mut off = CheckedResolver {
            policy: AddressPolicy,
            host_loopback: false,
        };
        let error = off.call(name()).await.unwrap_err();
        assert!(refusal(&error).is_some());
    }
}
