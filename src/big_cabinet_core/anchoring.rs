//! Private enrollment messages, never drawer datums. The only supported selection is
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
