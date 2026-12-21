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
