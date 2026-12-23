//! Private enrollment messages and the separate public offer. The only supported selection is
//! this drawer's encrypted history and main inventory, served to authorized peers.
use crate::drawer::node::DrawerRef;
use serde::Deserialize;
use serde::Serialize;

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
    pub allowance: [u8; 16],
    pub request: [u8; 16],
    pub reference: DrawerRef,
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
    pub offer: Option<crate::drawer::service::PreparedAdmission>,
    pub outcome: Outcome,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteAnchoring {
    pub id: [u8; 16],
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
}
service_core_rs::declare_service_protocol! {
    pub enum AnchoringProtocol => AnchoringMessage {
        unary {RequestAnchoring(RequestAnchoring),CompleteAnchoring(CompleteAnchoring)}
        stream {}
    }
}

/// Published by a single drawer proxy. No enrollment, administrative principal or
/// allowance belongs in this document. A route is not an endorsement or a receipt.
#[macros::datum(authority = "org.example.daybook", name = "anchorService")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnchorService {
    pub drawer: crate::drawer::GroupKey,
    pub proxy: crate::drawer::GroupKey,
    pub device_card: String,
    pub routes: Vec<String>,
    pub service: String,
    pub expires_at_ms: i64,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}
