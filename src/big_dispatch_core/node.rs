//! Wire contract of the node built-in. The browser page uses these queries without
//! pulling in the worker runtime, storage or network stack.
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use method_core::ContextError;
use method_core::Method;
use method_core::XrpcMethod;
use serde::Deserialize;
use serde::Serialize;

/// The NSID of the node info query. It takes no input.
pub const GET_NODE_INFO: &str = "org.example.daybook.node.getNodeInfo";
/// Persists a private hosting intent on this node without dialing directly.
pub const REQUEST_ANCHORING: &str = "org.example.daybook.node.requestAnchoring";
/// Reads one private requester anchorship by host key and request id.
pub const GET_ANCHORSHIP: &str = "org.example.daybook.node.getAnchorship";
/// Lists private anchorship records stored on this node.
pub const LIST_ANCHORSHIPS: &str = "org.example.daybook.node.listAnchorships";

/// The node info query ([`GET_NODE_INFO`]). It takes no input. The node's facts publish no
/// Lexicon (there is no service behind them), so unlike the hosted services' methods there is no
/// schema projection here; the type exists so a client calls it as any other method.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetNodeInfo {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum NodeInfoError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    /// The peers service answered that it is stopped: the node is coming down under this call.
    #[error("the node is unavailable: {0}")]
    Unavailable(String),
}

impl Method for GetNodeInfo {
    type Output = NodeInfo;
    type Error = NodeInfoError;
    const XRPC: XrpcMethod = XrpcMethod::query(GET_NODE_INFO);
}

/// Request persistent ciphertext hosting for a drawer from the node named by `ticket`.
/// Only records private intent; the requester worker drives enrollment and placement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestAnchoringCall {
    pub ticket: String,
    pub request: [u8; 16],
    pub reference: DrawerRef,
    /// Defaults to this node's realm device for `reference.drawer` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub introducer: Option<GroupKey>,
    pub expires_at_ms: i64,
    pub limits: big_cabinet_core::anchoring::Limits,
}

/// One stored private anchorship record and its request id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnchorshipEntry {
    pub id: [u8; 16],
    pub anchorship: big_cabinet_core::anchoring::Anchorship,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetAnchorship {
    pub host: GroupKey,
    pub id: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetAnchorshipOutput {
    pub anchorship: Option<big_cabinet_core::anchoring::Anchorship>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListAnchorships {}

impl Method for ListAnchorships {
    type Output = Anchorships;
    type Error = NodeInfoError;
    const XRPC: XrpcMethod = XrpcMethod::query(LIST_ANCHORSHIPS);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Anchorships {
    pub anchorships: Vec<AnchorshipEntry>,
}

/// What the node says about itself.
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealmInfo {
    pub drawer: DrawerId,
    pub group: GroupKey,
    pub device: GroupKey,
}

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
