//! Node-address scheme `dnode:` (ADR 077 section 4).
//!
//! Only transports this build can dial are modelled. Today that is `iroh` alone: the invite
//! adapter dials Iroh endpoints and no HTTPS or WSS sync transport exists. The scheme keeps a
//! transport tag so a future transport is a variant rather than a new scheme; operating code
//! dials only transports it implements, while datum records that must carry future addresses
//! untouched store raw `String`s.

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

const SCHEME_PREFIX: &str = "dnode:";

/// A validated `dnode:` endpoint address that this build knows how to dial.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DnodeAddress {
    /// `dnode:iroh:<iroh-endpoint-ticket>`
    Iroh(String),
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
    #[error("dnode target must not start with `:` or `//`")]
    LeadingDelimiter,
    #[error("dnode target contains whitespace, control, or non-ASCII characters")]
    InvalidCharacters,
}

impl DnodeAddress {
    /// Constructs a `dnode:iroh:<ticket>` address.
    ///
    /// Requires a non-empty ASCII printable ticket with no whitespace or control characters.
    pub fn iroh(ticket: impl Into<String>) -> Result<Self, InvalidDnodeAddress> {
        let ticket = ticket.into();
        validate_printable_token(&ticket)?;
        Ok(Self::Iroh(ticket))
    }

    /// The transport tag (`"iroh"`).
    pub fn transport(&self) -> &'static str {
        match self {
            Self::Iroh(_) => "iroh",
        }
    }

    /// The transport-specific target (the Iroh endpoint ticket).
    pub fn target(&self) -> &str {
        match self {
            Self::Iroh(ticket) => ticket,
        }
    }
}

fn validate_printable_token(value: &str) -> Result<(), InvalidDnodeAddress> {
    if value.is_empty() {
        return Err(InvalidDnodeAddress::EmptyTarget);
    }
    if value.starts_with(':') || value.starts_with("//") {
        return Err(InvalidDnodeAddress::LeadingDelimiter);
    }
    if !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(InvalidDnodeAddress::InvalidCharacters);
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
    use serde_json::json;

    use super::*;

    #[test]
    fn iroh_addresses_round_trip() {
        let text = "dnode:iroh:endpointaaaa1111bbbb2222cccc3333";
        let parsed: DnodeAddress = text.parse().unwrap();
        assert_eq!(
            parsed,
            DnodeAddress::iroh("endpointaaaa1111bbbb2222cccc3333").unwrap()
        );
        assert_eq!(parsed.transport(), "iroh");
        assert_eq!(parsed.target(), "endpointaaaa1111bbbb2222cccc3333");
        assert_eq!(parsed.to_string(), text);

        let wire = serde_json::to_value(&parsed).unwrap();
        assert_eq!(wire, json!(text));
        assert_eq!(
            serde_json::from_value::<DnodeAddress>(wire).unwrap(),
            parsed
        );
    }

    #[test]
    fn unknown_transports_and_malformed_targets_are_refused() {
        assert_eq!(
            "dnode:iroh".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::MissingTarget)
        );
        assert_eq!(
            "https://relay.example.com".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::MissingScheme)
        );
        assert_eq!(
            "dnode:quic:127.0.0.1:4433".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport("quic".into()))
        );
        assert_eq!(
            "dnode::foo".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport(String::new()))
        );
        assert_eq!(
            "dnode:https:relay.example.com".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport("https".into()))
        );
        assert_eq!(
            "dnode:wss:relay.example.com".parse::<DnodeAddress>(),
            Err(InvalidDnodeAddress::UnknownTransport("wss".into()))
        );

        for bad_iroh in [
            "",
            ":ticket",
            "//ticket",
            "ticket with space",
            "ticket\n",
            "tick\u{00e9}t",
        ] {
            assert!(
                DnodeAddress::iroh(bad_iroh).is_err(),
                "{bad_iroh:?} should be rejected"
            );
        }
        assert!(serde_json::from_value::<DnodeAddress>(json!("dnode:tcp:localhost:80")).is_err());
    }
}
