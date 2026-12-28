//! The node's own facts as a built-in operation: who it is and who it is connected to.
//!
//! There is no service behind it (no state to host, no client to hold), so it is a [`Provider`]
//! registered directly in dispatch's router, next to the providers that front the hosted
//! services. It is what lets `day node status` and any other client learn the same facts over a
//! socket that an embedder reads in process through [`crate::BigNode::node_id`] and
//! [`crate::BigNode::peers`].

use std::sync::Arc;

use async_trait::async_trait;
use big_cabinet::keyline_drawers::anchoring::Error as AnchoringStoreError;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::datum::operation::OperationKind;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_dispatch_core::Body;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::node::*;
use big_dispatch_router::Caller;
use big_dispatch_router::Operation;
use big_dispatch_router::Provider;
use big_dispatch_router::ProviderError;
use big_dispatch_router::ProviderKind;
use big_dispatch_router::ProviderState;
use big_dispatch_router::Router;
use serde_json::Value;
use serde_json::json;
use service_utils_rs::RequestContext;

use crate::peers::Peers;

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
    // The router is given no Lexicon for the node's own operations, so dispatch checks the operation
    // kind and the provider checks operator authority for private records.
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
                let reference = self
                    .drawers
                    .reference_of(params.drawer)
                    .await
                    .map_err(|error| ProviderError::InvalidInput(error.to_string()))?;
                let introducer = match params.introducer {
                    Some(key) => key.0,
                    None => self
                        .drawers
                        .realm(params.drawer)
                        .await
                        .map_err(|error| ProviderError::InvalidInput(error.to_string()))?
                        .device
                        .to_bytes(),
                };
                let id = params.request;
                let host = ticket.card.id().to_bytes();
                let request = big_cabinet_core::anchoring::RequestAnchoring {
                    request: id,
                    reference,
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
        let realm_entries = self
            .drawers
            .realm_entries()
            .await
            .expect("the realm index reads");
        let device_to_drawer: std::collections::HashMap<
            keyhive_crypto::identifier::Identifier,
            DrawerId,
        > = realm_entries
            .iter()
            .map(|entry| {
                (
                    keyhive_crypto::identifier::Identifier::from(entry.realm.device),
                    entry.realm.drawer,
                )
            })
            .collect();
        let (peers, default_mother) = match &self.peers {
            None => (None, None),
            Some(peers) => {
                // The service answering "stopped" means the node is coming down under this
                // call; that is the caller's to retry, not an invariant break.
                let raw_connections = peers.connections().await.map_err(|error| {
                    ProviderError::Failed {
                        status: 503,
                        body: json!({ "error": "Unavailable", "message": format!("{error:#}") }),
                    }
                })?;
                let mut connected: Vec<String> = raw_connections
                    .iter()
                    .map(|conn| data_encoding::HEXLOWER.encode(conn.peer.as_bytes()))
                    .collect();
                connected.sort();
                connected.dedup();
                let connections = raw_connections
                    .into_iter()
                    .map(|conn| {
                        let direction = match conn.direction {
                            crate::peers::Direction::Incoming => "incoming",
                            crate::peers::Direction::Outgoing => "outgoing",
                        };
                        let drawer = device_to_drawer.get(&conn.local).copied();
                        PeerConnectionInfo {
                            local: data_encoding::HEXLOWER.encode(conn.local.as_bytes()),
                            peer: data_encoding::HEXLOWER.encode(conn.peer.as_bytes()),
                            direction: direction.to_owned(),
                            scope: if drawer.is_some() { "realm" } else { "node" }.to_owned(),
                            drawer,
                        }
                    })
                    .collect();
                let default_mother = peers.default_mother().map(|mother| DefaultMotherInfo {
                    node_id: data_encoding::HEXLOWER.encode(mother.ticket.card.id().as_bytes()),
                    ticket: mother.ticket.to_string(),
                    auto_anchor: mother.auto_anchor,
                    connect_on_boot: mother.connect_on_boot,
                });
                (
                    Some(PeersInfo {
                        address: peers.ticket(),
                        online: peers.online(),
                        connected,
                        relays: peers.relays().to_vec(),
                        connections,
                    }),
                    default_mother,
                )
            }
        };
        let realms = realm_entries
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
                default_mother,
            })
            .expect("node info serializes"),
        ))
    }
}
