use serde::Deserialize;
use serde::Serialize;

use super::DocsError;
use crate::authority::CapId;
use crate::dmeta::DocId;

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LocalDocUsability {
    NotObserved,
    NoLocalContent,
    PendingMaterialization,
    Usable,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocAvailability {
    pub doc_id: DocId,
    pub local_usability: LocalDocUsability,
    pub sync_demand: bool,
    /// Whether a passed or unmirrored change has marked this document stale (ADR 2026-12-29).
    pub stale: bool,
    /// The anchor peer that delivered the document's latest content, as a multibase `GroupKey`.
    pub content_source: Option<String>,
    /// When the last full sync round with `content_source` finished for the acting identity, in
    /// milliseconds since the Unix epoch.
    pub last_full_sync_at_ms: Option<i64>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetDocAvailability {
    pub capability: CapId,
    pub doc_id: DocId,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObserveDocAvailability {
    pub capability: CapId,
    pub doc_id: DocId,
}
service_core_rs::service_method!(ObserveDocAvailability => stream DocAvailability, DocsError, "org.example.daybook.docs.observeDocAvailability");
