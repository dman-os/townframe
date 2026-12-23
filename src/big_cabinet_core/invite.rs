//! Keyhive-native invite datums, commitment hashes, and versioned invite link envelopes (ADR 077).
//!
//! Invites run on standard Keyline drawers without introducing any authority edge between the
//! target drawer and an invite drawer, invite usher, or invitee bid realm. All datums and string
//! vocabularies here are open (`Extra` + `open_string`): a peer carrying future fields, transports,
//! notice tiers, or invite kinds stores and round-trips them untouched, while operating code
//! switches on the closed `Known*` mirrors via `.known()`.

pub mod link;

pub use link::InviteLink;
pub use link::InviteLinkError;
pub use link::InviteLinkV1;
pub use link::SecretBytes;

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use crate::DatumReference;
use crate::dmeta::DocId;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::drawer::node::DrawerRef;

/// Domain prefix hashed into a drawer invite commitment (`BLAKE3("drawer-invite" || drawer_id || nonce)`).
pub const DRAWER_INVITE_DOMAIN: &[u8] = b"drawer-invite";

/// Domain prefix hashed into a pairing invite commitment (`BLAKE3("pairing-invite" || target_group || nonce)`).
pub const PAIRING_INVITE_DOMAIN: &[u8] = b"pairing-invite";

/// Error decoding base64url binary fields carried in invite datums.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InviteCodecError {
    #[error("invalid unpadded base64url string")]
    InvalidBase64Url,
    #[error("expected 32 bytes after base64url decode, got {actual}")]
    InvalidLength32 { actual: usize },
}

/// Encodes `bytes` as unpadded RFC 4648 base64url text.
pub fn encode_b64url(bytes: &[u8]) -> String {
    data_encoding::BASE64URL_NOPAD.encode(bytes)
}

/// Decodes unpadded RFC 4648 base64url text into raw bytes.
pub fn decode_b64url(encoded: &str) -> Result<Vec<u8>, InviteCodecError> {
    data_encoding::BASE64URL_NOPAD
        .decode(encoded.as_bytes())
        .map_err(|_| InviteCodecError::InvalidBase64Url)
}

/// Decodes unpadded RFC 4648 base64url text into a fixed 32-byte array.
pub fn decode_b64url_32(encoded: &str) -> Result<[u8; 32], InviteCodecError> {
    let bytes = decode_b64url(encoded)?;
    let actual = bytes.len();
    bytes
        .try_into()
        .map_err(|_| InviteCodecError::InvalidLength32 { actual })
}

/// Computes `BLAKE3("drawer-invite" || drawer_id || nonce)` (ADR 077 section 5).
pub fn drawer_invite_commitment(drawer: DrawerId, nonce: &[u8; 32]) -> [u8; 32] {
    *blake3::Hasher::new()
        .update(DRAWER_INVITE_DOMAIN)
        .update(&drawer.node().0)
        .update(nonce)
        .finalize()
        .as_bytes()
}

/// Computes `BLAKE3("pairing-invite" || target_group || nonce)` (ADR 077 section 5).
pub fn pairing_invite_commitment(target_group: GroupKey, nonce: &[u8; 32]) -> [u8; 32] {
    *blake3::Hasher::new()
        .update(PAIRING_INVITE_DOMAIN)
        .update(&target_group.0)
        .update(nonce)
        .finalize()
        .as_bytes()
}

/// Which handshake kind an invite performs. Open so future invite kinds survive round-trips.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteKind {
    #[serde(rename = "drawerInvite")]
    DrawerInvite,
    #[serde(rename = "pairingInvite")]
    PairingInvite,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteKind`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteKind {
    DrawerInvite,
    PairingInvite,
}

impl KnownInviteKind {
    pub const ALL: [Self; 2] = [Self::DrawerInvite, Self::PairingInvite];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::DrawerInvite => "drawerInvite",
            Self::PairingInvite => "pairingInvite",
        }
    }

    /// The kebab-case kind string carried inside [`InviteLinkV1::kind`] (ADR 077 section 4).
    pub fn link_kind(self) -> &'static str {
        match self {
            Self::DrawerInvite => "drawer-invite",
            Self::PairingInvite => "pairing-invite",
        }
    }

    pub fn from_link_kind(kind: &str) -> Option<Self> {
        match kind {
            "drawer-invite" => Some(Self::DrawerInvite),
            "pairing-invite" => Some(Self::PairingInvite),
            _ => None,
        }
    }
}

impl InviteKind {
    pub fn known(&self) -> Option<KnownInviteKind> {
        match self {
            Self::DrawerInvite => Some(KnownInviteKind::DrawerInvite),
            Self::PairingInvite => Some(KnownInviteKind::PairingInvite),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::DrawerInvite => "drawerInvite",
            Self::PairingInvite => "pairingInvite",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteKind> for InviteKind {
    fn from(kind: KnownInviteKind) -> Self {
        match kind {
            KnownInviteKind::DrawerInvite => Self::DrawerInvite,
            KnownInviteKind::PairingInvite => Self::PairingInvite,
        }
    }
}

/// Status published on the read-only [`Invite`] document inside the invite drawer.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteDocStatus {
    #[serde(rename = "open")]
    Open,
    #[serde(rename = "closed")]
    Closed,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteDocStatus`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteDocStatus {
    Open,
    Closed,
}

impl InviteDocStatus {
    pub fn known(&self) -> Option<KnownInviteDocStatus> {
        match self {
            Self::Open => Some(KnownInviteDocStatus::Open),
            Self::Closed => Some(KnownInviteDocStatus::Closed),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteDocStatus> for InviteDocStatus {
    fn from(status: KnownInviteDocStatus) -> Self {
        match status {
            KnownInviteDocStatus::Open => Self::Open,
            KnownInviteDocStatus::Closed => Self::Closed,
        }
    }
}

/// Lifecycle status of an [`InviteRecord`] stored in `ManagerMeta`.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteRecordStatus {
    #[serde(rename = "open")]
    Open,
    #[serde(rename = "closed")]
    Closed,
    #[serde(rename = "expired")]
    Expired,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteRecordStatus`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteRecordStatus {
    Open,
    Closed,
    Expired,
}

impl InviteRecordStatus {
    pub fn known(&self) -> Option<KnownInviteRecordStatus> {
        match self {
            Self::Open => Some(KnownInviteRecordStatus::Open),
            Self::Closed => Some(KnownInviteRecordStatus::Closed),
            Self::Expired => Some(KnownInviteRecordStatus::Expired),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Expired => "expired",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteRecordStatus> for InviteRecordStatus {
    fn from(status: KnownInviteRecordStatus) -> Self {
        match status {
            KnownInviteRecordStatus::Open => Self::Open,
            KnownInviteRecordStatus::Closed => Self::Closed,
            KnownInviteRecordStatus::Expired => Self::Expired,
        }
    }
}

/// Review and decision state of an [`InviteAdmission`] stored in `ManagerMeta`.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteAdmissionStatus {
    #[serde(rename = "pending")]
    Pending,
    #[serde(rename = "admitted")]
    Admitted,
    #[serde(rename = "rejected")]
    Rejected,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteAdmissionStatus`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteAdmissionStatus {
    Pending,
    Admitted,
    Rejected,
}

impl InviteAdmissionStatus {
    pub fn known(&self) -> Option<KnownInviteAdmissionStatus> {
        match self {
            Self::Pending => Some(KnownInviteAdmissionStatus::Pending),
            Self::Admitted => Some(KnownInviteAdmissionStatus::Admitted),
            Self::Rejected => Some(KnownInviteAdmissionStatus::Rejected),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Pending => "pending",
            Self::Admitted => "admitted",
            Self::Rejected => "rejected",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteAdmissionStatus> for InviteAdmissionStatus {
    fn from(status: KnownInviteAdmissionStatus) -> Self {
        match status {
            KnownInviteAdmissionStatus::Pending => Self::Pending,
            KnownInviteAdmissionStatus::Admitted => Self::Admitted,
            KnownInviteAdmissionStatus::Rejected => Self::Rejected,
        }
    }
}

/// Exposure tier chosen by the issuer for the human-readable [`InviteNotice`].
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteNoticeTier {
    #[serde(rename = "minimal")]
    Minimal,
    #[serde(rename = "titled")]
    Titled,
    #[serde(rename = "detailed")]
    Detailed,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteNoticeTier`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteNoticeTier {
    Minimal,
    Titled,
    Detailed,
}

impl InviteNoticeTier {
    pub fn known(&self) -> Option<KnownInviteNoticeTier> {
        match self {
            Self::Minimal => Some(KnownInviteNoticeTier::Minimal),
            Self::Titled => Some(KnownInviteNoticeTier::Titled),
            Self::Detailed => Some(KnownInviteNoticeTier::Detailed),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Minimal => "minimal",
            Self::Titled => "titled",
            Self::Detailed => "detailed",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteNoticeTier> for InviteNoticeTier {
    fn from(tier: KnownInviteNoticeTier) -> Self {
        match tier {
            KnownInviteNoticeTier::Minimal => Self::Minimal,
            KnownInviteNoticeTier::Titled => Self::Titled,
            KnownInviteNoticeTier::Detailed => Self::Detailed,
        }
    }
}

/// Standing in the target drawer that admitting a bid under an [`InviteRecord`] grants.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InviteGrantRole {
    #[serde(rename = "memberRead")]
    MemberRead,
    #[serde(rename = "memberEdit")]
    MemberEdit,
    #[serde(rename = "curator")]
    Curator,
    #[serde(rename = "memberManager")]
    MemberManager,
    /// Grants the drawer's Relays role: the admitted realm is served the drawer's ciphertext and
    /// metadata so it can mirror them, without a key to read the content.
    #[serde(rename = "relay")]
    Relay,
    #[datum(other)]
    Unknown(String),
}

/// Closed operational mirror of [`InviteGrantRole`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnownInviteGrantRole {
    MemberRead,
    MemberEdit,
    Curator,
    MemberManager,
    Relay,
}

impl KnownInviteGrantRole {
    pub const ALL: [Self; 5] = [
        Self::MemberRead,
        Self::MemberEdit,
        Self::Curator,
        Self::MemberManager,
        Self::Relay,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MemberRead => "memberRead",
            Self::MemberEdit => "memberEdit",
            Self::Curator => "curator",
            Self::MemberManager => "memberManager",
            Self::Relay => "relay",
        }
    }
}

impl InviteGrantRole {
    pub fn known(&self) -> Option<KnownInviteGrantRole> {
        match self {
            Self::MemberRead => Some(KnownInviteGrantRole::MemberRead),
            Self::MemberEdit => Some(KnownInviteGrantRole::MemberEdit),
            Self::Curator => Some(KnownInviteGrantRole::Curator),
            Self::MemberManager => Some(KnownInviteGrantRole::MemberManager),
            Self::Relay => Some(KnownInviteGrantRole::Relay),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::MemberRead => "memberRead",
            Self::MemberEdit => "memberEdit",
            Self::Curator => "curator",
            Self::MemberManager => "memberManager",
            Self::Relay => "relay",
            Self::Unknown(value) => value.as_str(),
        }
    }
}

impl From<KnownInviteGrantRole> for InviteGrantRole {
    fn from(role: KnownInviteGrantRole) -> Self {
        match role {
            KnownInviteGrantRole::MemberRead => Self::MemberRead,
            KnownInviteGrantRole::MemberEdit => Self::MemberEdit,
            KnownInviteGrantRole::Curator => Self::Curator,
            KnownInviteGrantRole::MemberManager => Self::MemberManager,
            KnownInviteGrantRole::Relay => Self::Relay,
        }
    }
}

/// Human-readable preview embedded in an [`Invite`] document at the exposure tier chosen by the issuer.
#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteNotice {
    pub tier: InviteNoticeTier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// `org.example.daybook.invite`: the read-only invite document inside an invite drawer (ADR 077 section 5).
#[macros::datum(authority = "org.example.daybook", name = "invite")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Invite {
    pub kind: InviteKind,
    pub status: InviteDocStatus,
    pub notice: InviteNotice,
    /// The usher's `nodeAddress`; the bidder grants Read to this key even when using a host.
    pub usher: DatumReference,
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_group: Option<GroupKey>,
    /// `anchorOffer` references for bid hosting, empty for direct delivery to the usher.
    pub bid_at: Vec<DatumReference>,
    /// Copies of target anchors' `nodeAddress` datums for collecting an admission as `D''`.
    pub collect_at: Vec<DatumReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    pub nonce: String,
    pub target_commitment: String,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

// A bare reference annotation publishes a string even inside Option. Put it on the
// non-null branch so an anonymous bid can store null without losing reference indexing.
#[cfg(feature = "schemars")]
fn nullable_reference(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    use schemars::JsonSchema;
    schemars::json_schema!({"anyOf": [DatumReference::json_schema(generator), {"type": "null"}]})
}

/// `org.example.daybook.invite.bid`: an invitee's bid document inside its per-invitee invite realm (ADR 077 section 6).
#[macros::datum(authority = Invite::ID, name = "bid")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteBid {
    pub kind: InviteKind,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    pub proof: Vec<String>,
    /// The `nodeAddress` carrying the offered group's device card.
    pub node: DatumReference,
    #[cfg_attr(feature = "schemars", schemars(schema_with = "nullable_reference"))]
    pub profile: Option<DatumReference>,
    #[cfg_attr(feature = "schemars", schemars(schema_with = "nullable_reference"))]
    pub identity: Option<DatumReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// A co-hosted invitation can reuse a verified target anchor's transport
/// addresses. Authentication still names the separate invite drawer device.
#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteBootstrap {
    pub via: DatumReference,
    pub contact_card: String,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// `org.example.daybook.invite.record`: manager-only custody and policy record stored in `ManagerMeta` (ADR 077 section 3).
#[macros::datum(authority = Invite::ID, name = "record")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteRecord {
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_drawer: GroupKey,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_descriptor: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_doc: DocId,
    pub kind: InviteKind,
    pub grant_role: InviteGrantRole,
    pub status: InviteRecordStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub created_by: GroupKey,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    pub nonce: String,
    pub target_commitment: String,
    pub usher_bundle: String,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub owner_group: GroupKey,
    pub owner_steward_bundle: String,
    pub owner_device_bundle: String,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub reader_id: GroupKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap: Option<InviteBootstrap>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl InviteRecord {
    /// The [`DrawerRef`] of the invite drawer this record tracks.
    pub fn invite_drawer_ref(&self) -> DrawerRef {
        DrawerRef {
            drawer: DrawerId::new(self.invite_drawer),
            descriptor: self.invite_descriptor.clone(),
        }
    }
}

/// `org.example.daybook.invite.admission`: manager-only record of a reviewed, admitted, or rejected bid in `ManagerMeta` (ADR 077 section 3).
#[macros::datum(authority = Invite::ID, name = "admission")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteAdmission {
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_drawer: GroupKey,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_realm: GroupKey,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub invite_realm_descriptor: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    /// Provisional drawer-owned profile document minted with an admitted decision (ADR 086 §4).
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_doc: Option<DocId>,
    pub device_card: String,
    pub proof: Vec<String>,
    /// Retain the name so a rejected bid remains readable after its bid drawer expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub status: InviteAdmissionStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<GroupKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<Timestamp>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl InviteAdmission {
    /// The [`DrawerRef`] of the invitee's bid drawer (`invite_realm`).
    pub fn invite_realm_ref(&self) -> DrawerRef {
        DrawerRef {
            drawer: DrawerId::new(self.invite_realm),
            descriptor: self.invite_realm_descriptor.clone(),
        }
    }
}

#[cfg(test)]
mod tests;
