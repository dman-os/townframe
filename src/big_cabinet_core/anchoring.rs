//! Private enrollment and participant records, separate from a drawer's public anchor announcement.
use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use crate::DatumReference;
use crate::datum::Extra;
use crate::drawer::Drawer;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;

#[cfg(test)]
#[path = "anchoring_tests.rs"]
pub(crate) mod tests;

// Limits are the same closed, fixed-width terms accepted by the enrollment protocol.
#[macros::datum(closed)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    pub bytes: u64,
    pub objects: u32,
    pub concurrent: u32,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RequestAnchoring {
    pub request: [u8; 16],
    pub drawer: DrawerId,
    pub introducer: [u8; 32],
    pub expires_at_ms: i64,
    pub limits: Limits,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reservation {
    pub id: [u8; 16],
    pub terms: RequestAnchoring,
    pub deadline: i64,
    pub offer: Option<RelayOffer>,
    pub outcome: Outcome,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteAnchoring {
    pub id: [u8; 16],
    /// How long the host may keep the question while the agreement is not settled yet. Devices
    /// from before this field leave it out, and are answered at once.
    #[serde(default)]
    pub wait_ms: u32,
}

/// Who a host will be in the drawer it was asked to store: what its owner needs to let it in as a relay.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayOffer {
    pub group: GroupKey,
    /// Contact card for the realm's device, in lowercase base32. It identifies only this realm.
    pub card: String,
    /// Opaque signed proof of the group, in lowercase base32, for the drawer's owner to verify.
    pub proof: Vec<String>,
}

/// Discovery is a read on the authenticated session, not an enrollment operation.
/// No drawer, agreement or acting principal can be supplied by the client.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverHostedDevices {
    /// How long the host may keep the question while it has no device to name. Devices from
    /// before this field leave it out, and are answered at once.
    #[serde(default)]
    pub wait_ms: u32,
}

/// Only contact cards (lowercase base32), not grants or evidence of holdings.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedDevices {
    pub cards: Vec<String>,
}

/// Agreement state only. Neither this nor the service document attests to holdings.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Outcome {
    Pending,
    Blocked,
    Expired,
    Withdrawn,
    Active {
        id: [u8; 16],
        version: i64,
        terms: RequestAnchoring,
        service: crate::DocId,
    },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum AnchoringError {
    #[error(transparent)]
    Context(#[from] method_core::ContextError),
    #[error("not authorized")]
    Denied,
    #[error("hosting capacity unavailable")]
    Capacity,
    #[error("conflicting request")]
    Conflict,
    #[error("unsupported terms")]
    Terms,
    #[error("hosting service unavailable")]
    Unavailable,
}

method_core::methods! {
    error = AnchoringError, nsid_prefix = "org.example.daybook.anchoring.";
    RequestAnchoring => Reservation, procedure, "requestAnchoring";
    CompleteAnchoring => Outcome, procedure, "completeAnchoring";
    DiscoverHostedDevices => HostedDevices, query, "discoverHostedDevices";
}
service_core_rs::declare_service_protocol! {
    pub enum AnchoringProtocol => AnchoringMessage {
        unary {
            RequestAnchoring(RequestAnchoring),
            CompleteAnchoring(CompleteAnchoring),
            DiscoverHostedDevices(DiscoverHostedDevices)
        }
        stream {}
    }
}

/// Published by a single drawer proxy. A route is not an endorsement or a receipt.
#[macros::datum(authority = Drawer::ID, name = "anchor")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerAnchor {
    pub drawer: DrawerId,
    pub member: GroupKey,
    pub nodes: Vec<DatumReference>,
    pub expires_at: Timestamp,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A node's ticket: the contact card it answers as here and its `dnode:` addresses in preference order.
#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeTicket {
    pub contact_card: String,
    pub addresses: Vec<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Side {
    Requester,
    Host,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Requested,
    Active,
    Ended,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Accepts {
    Anyone,
    #[datum(other)]
    Unknown(String),
}

// Keep the reference annotation on the non-null branch. It must be the only semantic
// keyword at its position for the Lexicon to publish a ref to the node's datumRef def.
#[cfg(feature = "schemars")]
fn nullable_reference(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    use schemars::JsonSchema;
    schemars::json_schema!({"anyOf": [DatumReference::json_schema(generator), {"type": "null"}]})
}

// An enrollment operation must understand every requested limit. Storage instead
// carries unknown fields: a Lexicon cannot close ordinary objects. Reuse the exact
// widths and required fields without changing the protocol's strict schema.
#[cfg(feature = "schemars")]
fn stored_limits(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    use schemars::JsonSchema;
    let mut schema = Limits::json_schema(generator);
    schema.remove("additionalProperties");
    schema
}

/// Each party keeps its own private copy. Only `counterparty` authenticates the other party;
/// changing the contact or nodes does not transfer the agreement.
#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Anchorship {
    pub side: Side,
    #[cfg_attr(feature = "schemars", schemars(schema_with = "nullable_reference"))]
    pub contact: Option<DatumReference>,
    pub nodes: Vec<DatumReference>,
    pub counterparty: GroupKey,
    pub drawer: DrawerId,
    pub member: Option<GroupKey>,
    pub status: Status,
    #[cfg_attr(feature = "schemars", schemars(schema_with = "stored_limits"))]
    pub limits: Limits,
    pub requested_at: Timestamp,
    pub expires_at: Timestamp,
    pub introducer: GroupKey,
    pub device_card: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A user's private petname and links, never referenced by a shared drawer.
#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Contact {
    pub petname: String,
    pub identities: Vec<DatumReference>,
    pub nodes: Vec<DatumReference>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Where one may ask for hosting, not a reservation or a grant.
#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnchorOffer {
    #[cfg_attr(feature = "schemars", schemars(schema_with = "nullable_reference"))]
    pub contact: Option<DatumReference>,
    pub nodes: Vec<DatumReference>,
    pub accepts: Accepts,
    #[cfg_attr(feature = "schemars", schemars(schema_with = "stored_limits"))]
    pub limits: Limits,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
    pub method: IdentityMethod,
    /// Unverified aliases, not grants or authenticated links.
    pub also_known_as: Vec<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum IdentityMethod {
    Did(Did),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

#[macros::datum(authority = Identity::ID)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Did {
    pub did: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberRole {
    MemberRead,
    MemberEdit,
    Curator,
    MemberManager,
    Owner,
    Relay,
    #[datum(other)]
    Unknown(String),
}

/// A record keyed by realm proxy, not a grant. Removal merges independently of role changes.
#[macros::datum(authority = Drawer::ID, name = "member")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerMember {
    pub role: MemberRole,
    /// The participant-controlled member document bound to this membership, if any. A record of the
    /// binding, not a grant: following it verifies the proxy controls the document, has standing,
    /// and the viewer may read it. Cabinet never interprets the document's contents.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<crate::DocId>,
    pub removed_at: Option<Timestamp>,
    #[serde(flatten)]
    pub extra: Extra,
}
