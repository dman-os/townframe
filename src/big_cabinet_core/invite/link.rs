//! Versioned binary envelope and URL/multibase codec for shareable invite links (ADR 077 section 4).

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

use crate::dmeta::DocId;
use crate::dnode::DnodeAddress;
use crate::dnode::InvalidDnodeAddress;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::drawer::node::DrawerRef;

const ENVELOPE_V1: u8 = 1;
const MULTIBASE_BASE64URL: char = 'u';

/// Owned secret byte buffer that redacts [`fmt::Debug`] and zeroizes its memory on [`Drop`].
#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl AsRef<[u8]> for SecretBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for SecretBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl From<&[u8]> for SecretBytes {
    fn from(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretBytes(..)")
    }
}

impl Drop for SecretBytes {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.0);
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for SecretBytes {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SecretBytes".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::SecretBytes").into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <Vec<u8> as schemars::JsonSchema>::json_schema(generator)
    }
}

/// Version 1 bearer invite envelope (ADR 077 section 4).
///
/// Carries the read-only invite drawer reference, invite document ID, the invite reader's secret
/// `PrekeyBundle`, and the serving node endpoint(s) and contact card. Never carries the target
/// drawer ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InviteLinkV1 {
    pub kind: String,
    pub invite_drawer: DrawerRef,
    pub invite_doc: DocId,
    pub reader_bundle: SecretBytes,
    pub addresses: Vec<DnodeAddress>,
    pub node_card: Vec<u8>,
    pub expires_at_ms: Option<u64>,
}

/// Versioned invite link envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InviteLink {
    V1(InviteLinkV1),
}

impl From<InviteLinkV1> for InviteLink {
    fn from(v1: InviteLinkV1) -> Self {
        Self::V1(v1)
    }
}

/// Why an invite link byte envelope or text/URL token was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InviteLinkError {
    #[error("invite link envelope is empty")]
    Empty,
    #[error("invite link token must start with multibase base64url prefix `u`")]
    InvalidMultibase,
    #[error("invite link base64url payload is malformed")]
    InvalidBase64Url,
    #[error("unsupported invite link envelope version {0}")]
    UnsupportedVersion(u8),
    #[error("malformed invite link binary envelope")]
    MalformedEnvelope,
    #[error("invalid dnode address in invite link: {0}")]
    InvalidAddress(#[from] InvalidDnodeAddress),
}

#[derive(Serialize)]
struct WireInviteLinkV1Ref<'a> {
    kind: &'a str,
    invite_drawer: ([u8; 32], [u8; 32]),
    invite_doc: [u8; 32],
    reader_bundle: &'a [u8],
    addresses: Vec<String>,
    node_card: &'a [u8],
    expires_at_ms: Option<u64>,
}

#[derive(Deserialize)]
struct WireInviteLinkV1Owned {
    kind: String,
    invite_drawer: ([u8; 32], [u8; 32]),
    invite_doc: [u8; 32],
    reader_bundle: SecretBytes,
    addresses: Vec<String>,
    node_card: Vec<u8>,
    expires_at_ms: Option<u64>,
}

impl InviteLink {
    /// Encodes this link into its version-prefixed binary envelope (`[version_u8, postcard_v1...]`).
    pub fn to_bytes(&self) -> SecretBytes {
        match self {
            Self::V1(v1) => {
                let descriptor = v1
                    .invite_drawer
                    .descriptor
                    .to_bytes32()
                    .expect("invite drawer descriptor DocId must be 32 bytes");
                let invite_doc = v1
                    .invite_doc
                    .to_bytes32()
                    .expect("invite doc DocId must be 32 bytes");
                let wire = WireInviteLinkV1Ref {
                    kind: &v1.kind,
                    invite_drawer: (v1.invite_drawer.drawer.node().0, descriptor),
                    invite_doc,
                    reader_bundle: v1.reader_bundle.as_slice(),
                    addresses: v1.addresses.iter().map(ToString::to_string).collect(),
                    node_card: &v1.node_card,
                    expires_at_ms: v1.expires_at_ms,
                };
                let payload = SecretBytes::from(
                    postcard::to_allocvec(&wire)
                        .expect("serializing InviteLinkV1 to postcard cannot fail"),
                );
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(ENVELOPE_V1);
                out.extend_from_slice(payload.as_slice());
                drop(payload);
                SecretBytes::from(out)
            }
        }
    }

    /// Decodes a version-prefixed binary envelope.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, InviteLinkError> {
        let Some((&version, rest)) = bytes.split_first() else {
            return Err(InviteLinkError::Empty);
        };
        if version != ENVELOPE_V1 {
            return Err(InviteLinkError::UnsupportedVersion(version));
        }
        let (wire, trailing) = postcard::take_from_bytes::<WireInviteLinkV1Owned>(rest)
            .map_err(|_| InviteLinkError::MalformedEnvelope)?;
        if !trailing.is_empty()
            || wire.kind.is_empty()
            || wire.addresses.is_empty()
            || wire.reader_bundle.is_empty()
            || wire.node_card.is_empty()
        {
            return Err(InviteLinkError::MalformedEnvelope);
        }
        let addresses = wire
            .addresses
            .iter()
            .map(|address| address.parse::<DnodeAddress>())
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self::V1(InviteLinkV1 {
            kind: wire.kind,
            invite_drawer: DrawerRef {
                drawer: DrawerId::new(GroupKey(wire.invite_drawer.0)),
                descriptor: DocId::new(wire.invite_drawer.1),
            },
            invite_doc: DocId::new(wire.invite_doc),
            reader_bundle: wire.reader_bundle,
            addresses,
            node_card: wire.node_card,
            expires_at_ms: wire.expires_at_ms,
        }))
    }

    /// Encodes the binary envelope as a bare multibase base64url token (`u<base64url>`).
    pub fn encode_bare(&self) -> String {
        let bytes = self.to_bytes();
        format!(
            "{MULTIBASE_BASE64URL}{}",
            data_encoding::BASE64URL_NOPAD.encode(bytes.as_slice())
        )
    }

    /// Formats a web invite URL carrying the envelope in the `#` fragment so it is never sent to
    /// HTTP servers. Strips any existing `#...` fragment from `base_url` first.
    pub fn encode_url(&self, base_url: &str) -> String {
        let base = base_url
            .split_once('#')
            .map_or(base_url, |(prefix, _)| prefix);
        format!("{base}#{}", self.encode_bare())
    }

    /// Parses either a bare `u<base64url>` token, `#u<base64url>`, or a full URL
    /// `https://...#u<base64url>`.
    pub fn parse(input: &str) -> Result<Self, InviteLinkError> {
        let trimmed = input.trim();
        let token = match trimmed.split_once('#') {
            Some((_, fragment)) => fragment.trim(),
            None => trimmed,
        };
        if token.is_empty() {
            return Err(InviteLinkError::Empty);
        }
        let Some(encoded) = token.strip_prefix(MULTIBASE_BASE64URL) else {
            return Err(InviteLinkError::InvalidMultibase);
        };
        let raw = SecretBytes::from(
            data_encoding::BASE64URL_NOPAD
                .decode(encoded.as_bytes())
                .map_err(|_| InviteLinkError::InvalidBase64Url)?,
        );
        Self::from_bytes(raw.as_slice())
    }
}

impl fmt::Display for InviteLink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.encode_bare())
    }
}

impl FromStr for InviteLink {
    type Err = InviteLinkError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
