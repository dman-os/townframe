//! Authenticated administrative methods; only an opted-in host mounts them.
use crate::peers::NodeTicket;
use crate::peers::Peers;

use big_cabinet::keyline_drawers::anchoring::Error;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet_core::anchoring::AnchoringError;
use big_cabinet_core::anchoring::AnchoringMessage;
use big_cabinet_core::anchoring::AnchoringProtocol;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::CompleteAnchoring;
use big_cabinet_core::anchoring::DiscoverHostedDevices;
use big_cabinet_core::anchoring::HostedDevices;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Reservation;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use keyhive_crypto::identifier::Identifier;

use service_client_core_rs::Client;
use service_utils_rs::Envelope;
use service_utils_rs::Handler;
use service_utils_rs::Host;
use service_utils_rs::RequestContext;
use service_utils_rs::ResponseEnvelope;
use service_utils_rs::ServerBinding;
use service_utils_rs::StopToken;
use service_utils_rs::TransportContext;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use utils_rs::prelude::Res;
use utils_rs::prelude::Timestamp;
use utils_rs::prelude::eyre;

mod auto;
pub(crate) use auto::start_auto_anchor;

mod requester;
pub(crate) use requester::start_requester;

mod runtime;

pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

// Keep `DiscoverHostedDevices` responses bounded even on a large beta mother node.
const MAX_HOSTED_DEVICES: usize = 1024;

/// How long a caller lets the host keep a question it cannot answer yet. The grants that decide
/// the answer travel separately from the question, usually behind it, and only the host sees them
/// arrive. Asking again on a backoff instead doubles however long they took.
pub const ANSWER_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Past the wait, the time for the question and its answer to travel.
const ANSWER_TRAVEL: std::time::Duration = std::time::Duration::from_secs(5);

fn wait_ms(wait: std::time::Duration) -> u32 {
    u32::try_from(wait.as_millis()).expect("a wait of seconds")
}

enum Call {
    Discover(
        [u8; 32],
        DiscoverHostedDevices,
        oneshot::Sender<Result<HostedDevices, AnchoringError>>,
    ),
    Reserve(
        [u8; 32],
        RequestAnchoring,
        oneshot::Sender<Result<Reservation, AnchoringError>>,
    ),
    Complete(
        [u8; 32],
        CompleteAnchoring,
        oneshot::Sender<Result<Outcome, AnchoringError>>,
    ),
}

impl Call {
    /// Whether the caller is still there for the answer.
    fn awaited(&self) -> bool {
        !match self {
            Self::Discover(_, _, reply) => reply.is_closed(),
            Self::Reserve(_, _, reply) => reply.is_closed(),
            Self::Complete(_, _, reply) => reply.is_closed(),
        }
    }
}

struct Service(mpsc::Sender<Call>);

macro_rules! handle {
    ($method:ident,$input:ty,$output:ty) => {
        impl Handler<$input> for Service {
            async fn call(
                &self,
                request: Envelope<$input>,
            ) -> Result<ResponseEnvelope<$output>, AnchoringError> {
                let TransportContext::IrohSession { principal, .. } = request.transport() else {
                    return Err(AnchoringError::Denied);
                };
                let (reply, result) = oneshot::channel();
                self.0
                    .try_send(Call::$method(*principal.as_bytes(), request.params, reply))
                    .map_err(|_| AnchoringError::Unavailable)?;
                Ok(result
                    .await
                    .map_err(|_| AnchoringError::Unavailable)??
                    .into())
            }
        }
    };
}
handle!(Reserve, RequestAnchoring, Reservation);
handle!(Complete, CompleteAnchoring, Outcome);
handle!(Discover, DiscoverHostedDevices, HostedDevices);
service_utils_rs::bind_service_protocol! {
    pub struct AnchoringRpc for AnchoringProtocol => AnchoringMessage {
        unary {
            RequestAnchoring(RequestAnchoring),
            CompleteAnchoring(CompleteAnchoring),
            DiscoverHostedDevices(DiscoverHostedDevices)
        }
        stream {}
    }
}

pub(crate) fn mount(
    iroh: &big_hive_iroh::IrohHive<sqlite_rs::Database>,
    node: &crate::peers::Node<'_>,
    peers: &Peers,
) -> StopToken {
    let (tx, rx) = mpsc::channel(16);
    let (host, stop) = Host::new(Service(tx));
    iroh.add_with_services(std::sync::Arc::clone(node.serving), |router| {
        <AnchoringRpc<_> as ServerBinding<AnchoringProtocol>>::mount(
            router,
            AnchoringRpc::new(host),
        )
        .expect("mount anchoring on the node principal");
    });
    stop.then(runtime::start(node, peers.clone(), rx))
}

fn refusal(error: Error) -> AnchoringError {
    match error {
        Error::Denied | Error::Standing => AnchoringError::Denied,
        Error::Conflict => AnchoringError::Conflict,
        Error::Capacity => AnchoringError::Capacity,
        Error::Terms => AnchoringError::Terms,
        Error::Storage(error) => panic!("hosting storage: {error}"),
        Error::Host(_) | Error::Identity(_) => AnchoringError::Unavailable,
    }
}

impl Peers {
    /// Query the admin router on the existing (local, host) session. Neither
    /// endpoint's default principal substitutes for a missing relationship.
    pub async fn discover_hosted_devices(
        &self,
        to: &NodeTicket,
        local: keyhive_core::principal::individual::id::IndividualId,
        wait: std::time::Duration,
    ) -> Res<Vec<keyhive_core::contact_card::ContactCard>> {
        let pair = (Identifier::from(local), Identifier::from(to.card.id()));
        // connect_realm can also acknowledge a dial already in progress.
        eyre::ensure!(
            self.live_pairs()
                .borrow()
                .get(&pair)
                .is_some_and(|(_, session)| !session.is_closed()),
            "host discovery session not ready"
        );
        let wire = big_hive_iroh::session_http(
            self.endpoint.clone(),
            to.addr.clone(),
            pair.0,
            pair.1,
            64 * 1024,
        );
        let devices: HostedDevices = n0_future::time::timeout(
            wait + ANSWER_TRAVEL,
            Client::new(wire).call(
                RequestContext::root(),
                DiscoverHostedDevices {
                    wait_ms: wait_ms(wait),
                },
            ),
        )
        .await??;
        eyre::ensure!(
            devices.cards.len() <= MAX_HOSTED_DEVICES,
            "too many hosted devices"
        );
        let mut cards = std::collections::BTreeMap::new();
        for encoded in devices.cards {
            let card = crate::peers::decode_contact_card(&encoded)?;
            cards.insert(card.id(), card);
        }
        Ok(cards.into_values().collect())
    }

    pub async fn anchor_request(
        &self,
        to: NodeTicket,
        request: RequestAnchoring,
    ) -> Result<Reservation, service_utils_rs::ClientError<AnchoringError>> {
        let wire = big_hive_iroh::session_http(
            self.endpoint.clone(),
            to.addr,
            self.node_ticket().card.id().into(),
            to.card.id().into(),
            256 * 1024,
        );
        Client::new(wire)
            .call(RequestContext::root(), request)
            .await
    }
    pub async fn anchor_complete(
        &self,
        to: NodeTicket,
        id: [u8; 16],
        wait: std::time::Duration,
    ) -> Res<Outcome> {
        let wire = big_hive_iroh::session_http(
            self.endpoint.clone(),
            to.addr,
            self.node_ticket().card.id().into(),
            to.card.id().into(),
            16 * 1024,
        );
        let ask = CompleteAnchoring {
            id,
            wait_ms: wait_ms(wait),
        };
        Ok(n0_future::time::timeout(
            wait + ANSWER_TRAVEL,
            Client::new(wire).call(RequestContext::root(), ask),
        )
        .await??)
    }
}

impl crate::CoreNode {
    /// The only effect is a private edit. A network attachment is not required.
    pub async fn request_anchoring(
        &self,
        ticket: NodeTicket,
        request: RequestAnchoring,
    ) -> Res<()> {
        let address = big_cabinet_core::dnode::DnodeAddress::iroh(
            iroh_tickets::endpoint::EndpointTicket::from(ticket.addr).to_string(),
        )?;
        Store::for_drawers(&self.drawers.drawers)
            .request(&ticket.card, address, request)
            .await?;
        Ok(())
    }

    pub async fn anchorship(&self, host: [u8; 32], id: [u8; 16]) -> Res<Option<Anchorship>> {
        Ok(Store::for_drawers(&self.drawers.drawers)
            .get(id, host, Side::Requester)
            .await?)
    }

    /// Open before reading, so a commit between the snapshot and the wait is
    /// either in the replay or delivered live. Activation is not a receipt.
    pub async fn wait_anchored(&self, host: [u8; 32], id: [u8; 16]) -> Res<Anchorship> {
        use big_sync_core::revisioned_store::RevisionRead;
        use big_sync_core::revisioned_store::RevisionReadLimits;
        use big_sync_core::revisioned_store::RevisionedStoreReader;
        let drawers = &self.drawers.drawers;
        let store = Store::for_drawers(drawers);
        let private = store.document().await?;
        let key = Store::key(id, host, Side::Requester);
        let mut reader = drawers
            .listing()
            .datum_set()
            .open_tags([(key.tag().clone(), 0)])
            .await?;
        loop {
            let current = store
                .get(id, host, Side::Requester)
                .await?
                .ok_or(Error::Denied)?;
            let remaining = current.expires_at.as_millisecond() - now_ms();
            eyre::ensure!(
                remaining > 0 && current.status != Status::Ended,
                "agreement ended"
            );
            if current.status == Status::Active {
                return Ok(current);
            }
            let wait = async {
                loop {
                    let page = reader
                        .next(RevisionReadLimits {
                            max_entries: 64.try_into().unwrap(),
                        })
                        .await?;
                    if let RevisionRead::Entries { entries, .. } = page
                        && entries
                            .iter()
                            .any(|e| e.key.doc_id == private && e.key.datum_key == key)
                    {
                        return eyre::Ok(());
                    }
                }
            };
            n0_future::time::timeout(std::time::Duration::from_millis(remaining as u64), wait)
                .await??;
        }
    }
}
