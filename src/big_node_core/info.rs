//! The node's own facts as a built-in operation: who it is and who it is connected to.
//!
//! There is no service behind it (no state to host, no client to hold), so it is a [`Provider`]
//! registered directly in dispatch's router, next to the providers that front the hosted
//! services. It is what lets `day node status` and any other client learn the same facts over a
//! socket that an embedder reads in process through [`crate::BigNode::node_id`] and
//! [`crate::BigNode::peers`].

use crate::peers::Peers;
use async_trait::async_trait;
use big_cabinet::keyline_drawers::anchoring::Error as AnchoringStoreError;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::datum::operation::OperationKind;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_dispatch_core::Body;
use big_dispatch_core::InvocationContext;
use big_dispatch_router::Caller;
use big_dispatch_router::Operation;
use big_dispatch_router::Provider;
use big_dispatch_router::ProviderError;
use big_dispatch_router::ProviderKind;
use big_dispatch_router::ProviderState;
use big_dispatch_router::Router;

use method_core::ContextError;
use method_core::Method;
use method_core::XrpcMethod;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use service_utils_rs::RequestContext;
use std::sync::Arc;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Anchorships {
    pub anchorships: Vec<AnchorshipEntry>,
}

/// What the node says about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeInfo {
    /// [`crate::node_id`]: lowercase hex.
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
}

struct NodeInfoProvider {
    node_id: String,
    default_drawer: DrawerRef,
    drawers: Arc<KeylineDrawers>,
    peers: Option<Peers>,
}

/// Registers the provider as `provider_id`, claiming [`GET_NODE_INFO`].
pub(crate) fn register(
    router: &Router,
    provider_id: &str,
    node_id: String,
    default_drawer: DrawerRef,
    drawers: Arc<KeylineDrawers>,
    peers: Option<Peers>,
) {
    // The node's facts publish no Lexicon (`GetNodeInfo` is a `Method` only for typed clients), so
    // calls are unchecked.
    router
        .register(
            provider_id,
            [
                (
                    GET_NODE_INFO.to_owned(),
                    Operation::unchecked(Some(OperationKind::Query)),
                ),
                (
                    REQUEST_ANCHORING.to_owned(),
                    Operation::unchecked(Some(OperationKind::Procedure)),
                ),
                (
                    GET_ANCHORSHIP.to_owned(),
                    Operation::unchecked(Some(OperationKind::Procedure)),
                ),
                (
                    LIST_ANCHORSHIPS.to_owned(),
                    Operation::unchecked(Some(OperationKind::Query)),
                ),
            ],
            ProviderState::Ready(ProviderKind::BuiltIn(Arc::new(NodeInfoProvider {
                node_id,
                default_drawer,
                drawers,
                peers,
            }))),
        )
        .expect("a provider without a Lexicon compiles nothing");
}

fn require_operator(caller: &Caller) -> Result<(), ProviderError> {
    if caller.scope.is_some() {
        return Err(ProviderError::Failed {
            status: 403,
            body: json!({ "error": "Denied", "message": "anchoring requires operator authority" }),
        });
    }
    Ok(())
}

/// The names are the hosting protocol's own ([`big_cabinet_core::anchoring::AnchoringError`]).
/// `Terms`, `Conflict` and `Denied` need a different request or a change of standing; `Capacity`
/// and `Unavailable` may pass on a plain retry.
fn anchoring_error(error: AnchoringStoreError) -> ProviderError {
    let (status, name) = match &error {
        AnchoringStoreError::Terms => (400, "Terms"),
        AnchoringStoreError::Conflict => (409, "Conflict"),
        AnchoringStoreError::Denied | AnchoringStoreError::Standing => (403, "Denied"),
        AnchoringStoreError::Capacity => (503, "Capacity"),
        AnchoringStoreError::Identity(_)
        | AnchoringStoreError::Host(_)
        | AnchoringStoreError::Storage(_) => (500, "Unavailable"),
    };
    ProviderError::Failed {
        status,
        body: json!({ "error": name, "message": error.to_string() }),
    }
}

#[async_trait]
impl Provider for NodeInfoProvider {
    async fn call(
        &self,
        caller: &Caller,
        operation: &str,
        _request: &RequestContext,
        _context: &InvocationContext,
        input: Value,
        _body: Option<Body>,
    ) -> Result<Body, ProviderError> {
        match operation {
            GET_NODE_INFO => self.get_node_info().await,
            REQUEST_ANCHORING => {
                require_operator(caller)?;
                let params: RequestAnchoringCall = serde_json::from_value(input)
                    .map_err(|error| ProviderError::InvalidInput(error.to_string()))?;
                let ticket = crate::peers::parse_ticket(&params.ticket)
                    .map_err(|error| ProviderError::InvalidInput(format!("{error:#}")))?;
                let address = big_cabinet_core::dnode::DnodeAddress::iroh(
                    iroh_tickets::endpoint::EndpointTicket::from(ticket.addr).to_string(),
                )
                .map_err(|error| ProviderError::InvalidInput(error.to_string()))?;
                let introducer = match params.introducer {
                    Some(key) => key.0,
                    None => self
                        .drawers
                        .realm(params.reference.drawer)
                        .await
                        .map_err(|error| ProviderError::InvalidInput(error.to_string()))?
                        .device
                        .to_bytes(),
                };
                let id = params.request;
                let host = ticket.card.id().to_bytes();
                let request = big_cabinet_core::anchoring::RequestAnchoring {
                    request: id,
                    reference: params.reference,
                    introducer,
                    expires_at_ms: params.expires_at_ms,
                    limits: params.limits,
                };
                let store =
                    big_cabinet::keyline_drawers::anchoring::Store::for_drawers(&self.drawers);
                store
                    .request(&ticket.card, address, request)
                    .await
                    .map_err(anchoring_error)?;
                let anchorship = store
                    .get(id, host, big_cabinet_core::anchoring::Side::Requester)
                    .await
                    .map_err(anchoring_error)?
                    .expect("requested anchorship is readable immediately after write");
                Ok(Body::Json(
                    serde_json::to_value(AnchorshipEntry { id, anchorship })
                        .expect("anchorship entry serializes"),
                ))
            }
            GET_ANCHORSHIP => {
                require_operator(caller)?;
                let params: GetAnchorship = serde_json::from_value(input)
                    .map_err(|error| ProviderError::InvalidInput(error.to_string()))?;
                let anchorship =
                    big_cabinet::keyline_drawers::anchoring::Store::for_drawers(&self.drawers)
                        .get(
                            params.id,
                            params.host.0,
                            big_cabinet_core::anchoring::Side::Requester,
                        )
                        .await
                        .map_err(anchoring_error)?;
                Ok(Body::Json(
                    serde_json::to_value(GetAnchorshipOutput { anchorship })
                        .expect("get anchorship output serializes"),
                ))
            }
            LIST_ANCHORSHIPS => {
                require_operator(caller)?;
                let rows =
                    big_cabinet::keyline_drawers::anchoring::Store::for_drawers(&self.drawers)
                        .records()
                        .await
                        .map_err(anchoring_error)?;
                let anchorships = rows
                    .into_iter()
                    .map(|(id, anchorship)| AnchorshipEntry { id, anchorship })
                    .collect();
                Ok(Body::Json(
                    serde_json::to_value(Anchorships { anchorships })
                        .expect("anchorships output serializes"),
                ))
            }
            other => unreachable!("unexpected operation registered on builtin:node: {other}"),
        }
    }
}

impl NodeInfoProvider {
    async fn get_node_info(&self) -> Result<Body, ProviderError> {
        let peers = match &self.peers {
            None => None,
            Some(peers) => {
                // The service answering "stopped" means the node is coming down under this
                // call; that is the caller's to retry, not an invariant break.
                let connected = peers
                    .connected()
                    .await
                    .map_err(|error| ProviderError::Failed {
                        status: 503,
                        body: json!({ "error": "Unavailable", "message": format!("{error:#}") }),
                    })?;
                let mut connected: Vec<String> = connected
                    .iter()
                    .map(|peer| data_encoding::HEXLOWER.encode(peer.as_bytes()))
                    .collect();
                connected.sort();
                Some(PeersInfo {
                    address: peers.ticket(),
                    online: peers.online(),
                    connected,
                })
            }
        };
        let realms = self
            .drawers
            .realm_entries()
            .await
            .expect("the realm index reads")
            .into_iter()
            .map(|entry| RealmInfo {
                drawer: entry.realm.drawer,
                group: entry.realm.group,
                device: GroupKey(
                    keyhive_crypto::identifier::Identifier::from(entry.realm.device).to_bytes(),
                ),
            })
            .collect();
        Ok(Body::Json(
            serde_json::to_value(NodeInfo {
                realms,
                node_id: self.node_id.clone(),
                default_drawer: self.default_drawer.clone(),
                peers,
            })
            .expect("node info serializes"),
        ))
    }
}
