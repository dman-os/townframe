//! General node-address scheme `dnode:` (ADR 077 section 4).
//!
//! Transport endpoints and Keyhive identities are distinct keys, so a node address names only how
//! to dial a peer's sync endpoint (`iroh`, `https`, or `wss`) and never embeds a Keyhive contact
//! card. Unknown transport tags are refused at parse: operating code dials only transports it
//! implements, while datum records that must carry future addresses untouched store raw `String`s.

use std::fmt;
use std::net::Ipv6Addr;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

const SCHEME_PREFIX: &str = "dnode:";

/// A validated `dnode:` endpoint address that this build knows how to dial.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DnodeAddress {
    /// `dnode:iroh:<iroh-endpoint-ticket>`
    Iroh(String),
    /// `dnode:https:<host>[:port][/path]`
    Https(String),
    /// `dnode:wss:<host>[:port][/path]`
    Wss(String),
}

/// Why a string is not a valid [`DnodeAddress`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidDnodeAddress {
    #[error("dnode address must begin with `dnode:`")]
    MissingScheme,
    #[error("dnode address must specify `<transport>:<target>` after `dnode:`")]
    MissingTarget,
    #[error("unsupported dnode transport `{0}`")]
    UnknownTransport(String),
    #[error("dnode target must not be empty")]
    EmptyTarget,
    #[error("dnode target contains whitespace, control, or non-ASCII characters")]
    InvalidCharacters,
    #[error(
        "dnode target must not start with `:` or `//` (use `dnode:<transport>:<host>`, not `://`)"
    )]
    LeadingDelimiter,
    #[error("dnode host must not be empty")]
    EmptyHost,
    #[error("invalid dnode host `{0}`")]
    InvalidHost(String),
    #[error("invalid dnode port `{0}`: expected 1..=65535")]
    InvalidPort(String),
}

impl DnodeAddress {
    /// Constructs a `dnode:iroh:<ticket>` address.
    ///
    /// Requires a non-empty ASCII printable ticket with no whitespace or control characters and
    /// not starting with `:`.
    pub fn iroh(ticket: impl Into<String>) -> Result<Self, InvalidDnodeAddress> {
        let ticket = ticket.into();
        validate_printable_token(&ticket)?;
        if ticket.starts_with(':') {
            return Err(InvalidDnodeAddress::LeadingDelimiter);
        }
        Ok(Self::Iroh(ticket))
    }

    /// Constructs a `dnode:https:<host>[:port][/path]` address.
    pub fn https(target: impl Into<String>) -> Result<Self, InvalidDnodeAddress> {
        let target = target.into();
        validate_host_target(&target)?;
        Ok(Self::Https(target))
    }

    /// Constructs a `dnode:wss:<host>[:port][/path]` address.
    pub fn wss(target: impl Into<String>) -> Result<Self, InvalidDnodeAddress> {
        let target = target.into();
        validate_host_target(&target)?;
        Ok(Self::Wss(target))
    }

    /// The transport tag (`"iroh"`, `"https"`, or `"wss"`).
    pub fn transport(&self) -> &'static str {
        match self {
            Self::Iroh(_) => "iroh",
            Self::Https(_) => "https",
            Self::Wss(_) => "wss",
        }
    }

    /// The transport-specific target (`<iroh-endpoint-ticket>` or `<host>[:port][/path]`).
    pub fn target(&self) -> &str {
        match self {
            Self::Iroh(ticket) => ticket,
            Self::Https(target) | Self::Wss(target) => target,
        }
    }
}

fn validate_printable_token(value: &str) -> Result<(), InvalidDnodeAddress> {
    if value.is_empty() {
        return Err(InvalidDnodeAddress::EmptyTarget);
    }
    if !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(InvalidDnodeAddress::InvalidCharacters);
    }
    Ok(())
}

fn validate_host_target(target: &str) -> Result<(), InvalidDnodeAddress> {
    validate_printable_token(target)?;
    if target.starts_with(':') || target.starts_with("//") {
        return Err(InvalidDnodeAddress::LeadingDelimiter);
    }
    let authority = match target.find('/') {
        Some(slash) => &target[..slash],
        None => target,
    };
    if authority.is_empty() {
        return Err(InvalidDnodeAddress::EmptyHost);
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((ipv6, after_bracket)) = rest.split_once(']') else {
            return Err(InvalidDnodeAddress::InvalidHost(authority.to_owned()));
        };
        if ipv6.is_empty() {
            return Err(InvalidDnodeAddress::EmptyHost);
        }
        if ipv6.parse::<Ipv6Addr>().is_err() {
            return Err(InvalidDnodeAddress::InvalidHost(format!("[{ipv6}]")));
        }
        if !after_bracket.is_empty() {
            let Some(port) = after_bracket.strip_prefix(':') else {
                return Err(InvalidDnodeAddress::InvalidHost(authority.to_owned()));
            };
            validate_port(port)?;
        }
        return Ok(());
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if host.is_empty() {
        return Err(InvalidDnodeAddress::EmptyHost);
    }
    if !host
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
        || !host.bytes().any(|byte| byte != b'.')
    {
        return Err(InvalidDnodeAddress::InvalidHost(host.to_owned()));
    }
    if let Some(port) = port {
        validate_port(port)?;
    }
    Ok(())
}

fn validate_port(port: &str) -> Result<(), InvalidDnodeAddress> {
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(InvalidDnodeAddress::InvalidPort(port.to_owned()));
    }
    let parsed: u16 = port
        .parse()
        .map_err(|_| InvalidDnodeAddress::InvalidPort(port.to_owned()))?;
    if parsed == 0 {
        return Err(InvalidDnodeAddress::InvalidPort(port.to_owned()));
    }
    Ok(())
}

impl fmt::Display for DnodeAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "dnode:{}:{}", self.transport(), self.target())
    }
}

impl FromStr for DnodeAddress {
    type Err = InvalidDnodeAddress;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Some(rest) = value.strip_prefix(SCHEME_PREFIX) else {
            return Err(InvalidDnodeAddress::MissingScheme);
        };
        let Some((transport, target)) = rest.split_once(':') else {
            return Err(InvalidDnodeAddress::MissingTarget);
        };
        match transport {
            "iroh" => Self::iroh(target),
            "https" => Self::https(target),
            "wss" => Self::wss(target),
            other => Err(InvalidDnodeAddress::UnknownTransport(other.to_owned())),
        }
    }
}

impl Serialize for DnodeAddress {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DnodeAddress {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DnodeAddress {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DnodeAddress".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::DnodeAddress").into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "string" })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn valid_iroh_https_and_wss_addresses_round_trip() {
        let cases = [
            (
                "dnode:iroh:endpointaaaa1111bbbb2222cccc3333",
                "iroh",
                "endpointaaaa1111bbbb2222cccc3333",
                DnodeAddress::iroh("endpointaaaa1111bbbb2222cccc3333").unwrap(),
            ),
            (
                "dnode:https:relay.example.com",
                "https",
                "relay.example.com",
                DnodeAddress::https("relay.example.com").unwrap(),
            ),
            (
                "dnode:https:127.0.0.1:4433/subduction/v1",
                "https",
                "127.0.0.1:4433/subduction/v1",
                DnodeAddress::https("127.0.0.1:4433/subduction/v1").unwrap(),
            ),
            (
                "dnode:wss:[::1]",
                "wss",
                "[::1]",
                DnodeAddress::wss("[::1]").unwrap(),
            ),
            (
                "dnode:wss:[2001:db8::1]:8443/ws/sync",
                "wss",
                "[2001:db8::1]:8443/ws/sync",
                DnodeAddress::wss("[2001:db8::1]:8443/ws/sync").unwrap(),
            ),
        ];

        for (text, expected_transport, expected_target, constructed) in cases {
            let parsed: DnodeAddress = text.parse().unwrap();
            assert_eq!(parsed, constructed);
            assert_eq!(parsed.transport(), expected_transport);
            assert_eq!(parsed.target(), expected_target);
            assert_eq!(parsed.to_string(), text);

            let wire = serde_json::to_value(&parsed).unwrap();
            assert_eq!(wire, json!(text));
            assert_eq!(
                serde_json::from_value::<DnodeAddress>(wire).unwrap(),
                parsed
            );
        }
    }

    #[test]
    fn unknown_transports_and_malformed_targets_are_refused() {
        assert_eq!(
            "https://relay.example.com".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::MissingScheme)
        );
        assert_eq!(
            "dnode:iroh".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::MissingTarget)
        );
        assert_eq!(
            "dnode:quic:127.0.0.1:4433".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport("quic".into()))
        );
        assert_eq!(
            "dnode::foo".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport(String::new()))
        );

        for bad_iroh in [
            "",
            ":ticket",
            "ticket with space",
            "ticket\n",
            "tick\u{00e9}t",
        ] {
            assert!(
                DnodeAddress::iroh(bad_iroh).is_err(),
                "{bad_iroh:?} should be rejected"
            );
        }

        for bad_target in [
            "",
            "//example.com",
            "://example.com",
            ":4433",
            "/path-without-host",
            "example.com:0",
            "example.com:65536",
            "example.com:+443",
            "example.com:abc",
            "example.com:",
            "example.com:443:80",
            "user@example.com",
            "[]",
            "[not-ipv6]:443",
            "[::1",
            "[::1]extra",
            "[::1]:0",
            "[::1]:99999",
            "example.com/path with space",
            "...",
        ] {
            assert!(
                DnodeAddress::https(bad_target).is_err(),
                "https target {bad_target:?} should be rejected"
            );
            assert!(
                DnodeAddress::wss(bad_target).is_err(),
                "wss target {bad_target:?} should be rejected"
            );
            assert!(
                format!("dnode:https:{bad_target}")
                    .parse::<DnodeAddress>()
                    .is_err(),
                "dnode:https:{bad_target} should be rejected"
            );
        }

        assert!(serde_json::from_value::<DnodeAddress>(json!("dnode:tcp:localhost:80")).is_err());
    }
}
