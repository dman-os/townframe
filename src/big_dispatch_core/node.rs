//! Wire contract of the node built-in. The browser page uses these queries without
//! pulling in the worker runtime, storage or network stack.
use big_cabinet_core::anchoring::AnchoringError;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use method_core::ContextError;
use method_core::Method;
use serde::Deserialize;
use serde::Serialize;

method_core::methods! {
    error = NodeInfoError, nsid_prefix = "org.example.daybook.node.";
    GetNodeInfo => NodeInfo, query, "getNodeInfo";
    ListAnchorships => Anchorships, query, "listAnchorships";
}

method_core::methods! {
    error = AnchoringError, nsid_prefix = "org.example.daybook.node.";
    RequestAnchoringCall => AnchorshipEntry, procedure, "requestAnchoring";
    GetAnchorship => GetAnchorshipOutput, procedure, "getAnchorship";
}

/// The NSID of the node info query. It takes no input.
pub const GET_NODE_INFO: &str = GetNodeInfo::XRPC.nsid;
/// Persists a private hosting intent on this node without dialing directly.
pub const REQUEST_ANCHORING: &str = RequestAnchoringCall::XRPC.nsid;
/// Reads one private requester anchorship by host key and request id.
pub const GET_ANCHORSHIP: &str = GetAnchorship::XRPC.nsid;
/// Lists private anchorship records stored on this node.
pub const LIST_ANCHORSHIPS: &str = ListAnchorships::XRPC.nsid;

/// The node info query ([`GET_NODE_INFO`]). It takes no input. There is no service behind the node's
/// facts, so its methods are not built in to `method_lexicon`, and dispatch does not check them
/// against their Lexicons.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetNodeInfo {}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum NodeInfoError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    /// The peers service answered that it is stopped: the node is coming down under this call.
    #[error("the node is unavailable: {0}")]
    Unavailable(String),
}

/// Request persistent ciphertext hosting for a drawer from the node named by `ticket`.
/// Only records private intent; the requester worker drives enrollment and placement.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestAnchoringCall {
    pub ticket: String,
    pub request: [u8; 16],
    /// A drawer this node holds a realm in: the node names its descriptor to the host itself.
    pub drawer: DrawerId,
    /// Defaults to this node's realm device in `drawer` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub introducer: Option<GroupKey>,
    pub expires_at_ms: i64,
    pub limits: big_cabinet_core::anchoring::Limits,
}

/// One stored private anchorship record and its request id.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnchorshipEntry {
    pub id: [u8; 16],
    pub anchorship: big_cabinet_core::anchoring::Anchorship,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetAnchorship {
    pub host: GroupKey,
    pub id: [u8; 16],
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetAnchorshipOutput {
    pub anchorship: Option<big_cabinet_core::anchoring::Anchorship>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListAnchorships {}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Anchorships {
    pub anchorships: Vec<AnchorshipEntry>,
}

/// What the node says about itself.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeInfo {
    /// The node principal's public ID in lowercase hex.
    pub node_id: String,
    /// The default drawer of the node's own realm: where its loose docs go, and the one drawer a
    /// client needs no search to find (`listDrawers` lists the rest). A drawer reference is a name,
    /// not a capability: it grants nothing.
    pub default_drawer: DrawerRef,
    /// The realm proxies the node holds, one per drawer it holds a direct grant on (ADR 073
    /// section 7), in drawer order. The group is what an inviter admits; the ids name no secret.
    pub realms: Vec<RealmInfo>,
    /// `None` when the node has no peers attachment, so it is neither dialable nor dialing.
    pub peers: Option<PeersInfo>,
    /// Configured default ciphertext-hosting mother node, if active for this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mother: Option<DefaultMotherInfo>,
}

/// Public summary of a node's configured default ciphertext-hosting mother node.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefaultMotherInfo {
    /// The mother node's keyhive individual id (lowercase hex).
    pub node_id: String,
    /// The mother node's dial ticket (`endpoint...~<contact card>`).
    pub ticket: String,
    pub auto_anchor: bool,
    pub connect_on_boot: bool,
}

/// One active peer session, tagged with whether it belongs to the node principal or a drawer realm.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerConnectionInfo {
    /// Lowercase hex id of the local principal holding this session (node id or realm device).
    pub local: String,
    /// Lowercase hex id of the remote principal.
    pub peer: String,
    /// `"incoming"` or `"outgoing"`.
    pub direction: String,
    /// `"node"` for the node principal session, `"realm"` for a drawer realm device session.
    pub scope: String,
    /// The drawer id when `scope == "realm"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drawer: Option<DrawerId>,
}

/// One realm proxy of the node: the public ids of the group every grant in `drawer` names and of
/// the device individual that signs the node's plain writes there.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealmInfo {
    pub drawer: DrawerId,
    pub group: GroupKey,
    pub device: GroupKey,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeersInfo {
    /// This node's dialable address as an `iroh_tickets` endpoint ticket: what another node
    /// puts in its bootstrap list to dial this one. Only complete while [`Self::online`].
    pub address: String,
    /// Whether other nodes can reach this one now. False while a configured relay is not
    /// connected; the node still serves its own documents then.
    pub online: bool,
    /// The ids (lowercase hex) of the peers with a registered connection now, sorted.
    pub connected: Vec<String>,
    /// Configured Iroh transport relay URLs (empty when disabled or using Iroh's built-in defaults).
    #[serde(default)]
    pub relays: Vec<String>,
    /// Active `(local, peer, direction)` sessions, labeled by `"node"` or `"realm"` scope.
    #[serde(default)]
    pub connections: Vec<PeerConnectionInfo>,
}
